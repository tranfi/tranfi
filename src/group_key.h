/* Typed equality for in-memory batches and spill runs. The rendered report value
 * is not a key: nulls, strings and field boundaries must remain distinct. */
#ifndef TRANFI_GROUP_KEY_H
#define TRANFI_GROUP_KEY_H

#include "internal.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static inline int key_reserve(char **buf, size_t *cap, size_t len, size_t extra, bool single) {
    size_t need;
    if (tf_size_add(len, extra, &need) != TF_OK) return TF_ERROR;
    if (need <= *cap) return TF_OK;
    if (!single && tf_size_grow_pow2(*cap, need, 64, &need) != TF_OK) return TF_ERROR;
    char *next = tf_reallocarray_checked(*buf, need, 1);
    if (!next) return TF_ERROR;
    *buf = next;
    *cap = need;
    return TF_OK;
}

static inline int key_append(char **buf, size_t *buf_cap, size_t *buf_len,
                             const char *data, size_t data_len) {
    if (data_len == SIZE_MAX || key_reserve(buf, buf_cap, *buf_len, data_len + 1, false)) return TF_ERROR;
    memcpy(*buf + *buf_len, data, data_len);
    *buf_len += data_len;
    (*buf)[*buf_len] = '\0';
    return 0;
}

static inline int key_append_cstr(char **buf, size_t *buf_cap, size_t *buf_len,
                                  const char *s) {
    return key_append(buf, buf_cap, buf_len, s, strlen(s));
}

/* Preserve both byte layouts for Bloom positions and retained-key accounting.
 * Example for two fields, string "a|b" then integer 5
 *   unique       S:3:a|b|I:5
 *   group        S3:a|b|I5|
 * The length prefix keeps embedded separators unambiguous. */
static char *encode_group_key(const tf_batch *b, size_t row, const tf_type *types,
                              const tf_owned_cell_value *cells, const uint8_t *nulls,
                              const int *cols, size_t count, bool unique) {
    char *buf = NULL;
    size_t cap = 0, len = 0;
    for (size_t k = 0; k < count; ++k) {
        int c = cols ? cols[k] : (int)k;
        char tmp[64], tag = 'N';
        const char *value = "";
        size_t n = 0;
        if (c < 0 && unique) continue;
        if (c >= 0 && !(b ? tf_batch_is_null(b, row, c) : nulls[c])) {
            int64_t integer = 0;
            switch (types[c]) {
            case TF_TYPE_STRING:
                tag = 'S';
                value = b ? tf_batch_get_string(b, row, c) : cells[c].str;
                if (!value) value = "";
                break;
            case TF_TYPE_BOOL:
                tag = 'B';
                value = (b ? tf_batch_get_bool(b, row, c) : cells[c].b) ? "1" : "0";
                break;
            case TF_TYPE_INT64:
                tag = 'I';
                integer = b ? tf_batch_get_int64(b, row, c) : cells[c].i64;
                break;
            case TF_TYPE_DATE:
                tag = 'D';
                integer = b ? tf_batch_get_date(b, row, c) : cells[c].date;
                break;
            case TF_TYPE_TIMESTAMP:
                tag = 'T';
                integer = b ? tf_batch_get_timestamp(b, row, c) : cells[c].i64;
                break;
            case TF_TYPE_FLOAT64: {
                double x = b ? tf_batch_get_float64(b, row, c) : cells[c].f64;
                /* Integral floats, including -0, match equivalent integer keys. */
                if (tf_float64_is_int64(x)) {
                    tag = 'I';
                    integer = (int64_t)x;
                } else {
                    tag = 'F';
                    int written = snprintf(tmp, sizeof(tmp), "%.17g", x);
                    if (written < 0 || (size_t)written >= sizeof(tmp)) goto fail;
                    value = tmp;
                }
                break;
            }
            default:
                tag = unique ? 'U' : 'N';
            }
            if (tag == 'I' || tag == 'D' || tag == 'T')
                value = tf_decimal_integer(tmp + sizeof(tmp), integer);
            n = strlen(value);
        }

        char prefix[32], *end = prefix + sizeof(prefix), *at = end;
        if (tag == 'S') {
            /* The cell limit fits in int64. Reuse the terminator as ':'. */
            at = tf_decimal_integer(end, (int64_t)n);
            end[-1] = ':';
        }
        if (unique && tag != 'N' && tag != 'U') *--at = ':';
        *--at = tag;
        if (k) *--at = '|';
        /* Reserve the bounded prefix and cell together, plus room for
         * the group separator and NUL. Single-field keys never grow. */
        size_t p = (size_t)(end - at);
        if (key_reserve(&buf, &cap, len, p + n + 2, count == 1)) goto fail;
        memcpy(buf + len, at, p);
        memcpy(buf + len + p, value, n);
        len += p + n;
    }
    if (buf) {
        if (!unique) buf[len++] = '|';
        buf[len] = '\0';
    }
    return buf ? buf : strdup("");
fail:
    free(buf);
    return NULL;
}

static inline char *build_group_key(const tf_batch *b, size_t row,
                                    const int *cols, size_t count) {
    return encode_group_key(b, row, b->col_types, NULL, NULL, cols, count, false);
}

static inline char *build_spill_group_key(const tf_type *types,
                                          const tf_owned_cell_value *cells,
                                          const uint8_t *nulls,
                                          const int *cols, size_t count) {
    return encode_group_key(NULL, 0, types, cells, nulls, cols, count, false);
}

static inline size_t group_hash(const char *key) {
    uint64_t h = 1469598103934665603ULL;
    for (const unsigned char *p = (const unsigned char *)key; *p; p++) {
        h ^= (uint64_t)*p;
        h *= 1099511628211ULL;
    }
    return (size_t)h;
}

/* A run is sorted within one physical batch. Keep nulls last for both
 * directions and avoid materializing or allocating keys during the sort. */
static inline int tf_compare_batch_key(const tf_batch *b, size_t ra, size_t rb, size_t c,
                                       bool descending) {
    int null_a = tf_batch_is_null(b, ra, c);
    int null_b = tf_batch_is_null(b, rb, c);
    if (null_a || null_b) return null_a - null_b;
    if (descending) {
        size_t tmp = ra;
        ra = rb;
        rb = tmp;
    }
    switch (b->col_types[c]) {
        case TF_TYPE_BOOL: return (int)tf_batch_get_bool(b, ra, c) - (int)tf_batch_get_bool(b, rb, c);
        case TF_TYPE_INT64: {
            int64_t a = tf_batch_get_int64(b, ra, c), v = tf_batch_get_int64(b, rb, c);
            return (a > v) - (a < v);
        }
        case TF_TYPE_FLOAT64: {
            double a = tf_batch_get_float64(b, ra, c), v = tf_batch_get_float64(b, rb, c);
            return (a > v) - (a < v);
        }
        case TF_TYPE_STRING: return strcmp(tf_batch_get_string(b, ra, c), tf_batch_get_string(b, rb, c));
        case TF_TYPE_DATE: {
            int32_t a = tf_batch_get_date(b, ra, c), v = tf_batch_get_date(b, rb, c);
            return (a > v) - (a < v);
        }
        case TF_TYPE_TIMESTAMP: {
            int64_t a = tf_batch_get_timestamp(b, ra, c), v = tf_batch_get_timestamp(b, rb, c);
            return (a > v) - (a < v);
        }
        default: return 0;
    }
}

/* Sorted joins and set operations retain keys past the decoder batch.
 * Spill readers own their cells but use the same ordering. */
typedef struct {
    int valid;
    int is_null;
    tf_type type;
    tf_owned_cell_value v;
} tf_key_value;

static inline void tf_key_value_clear(tf_key_value *v) {
    if (!v) return;
    if (v->valid && !v->is_null && v->type == TF_TYPE_STRING) free(v->v.str);
    memset(v, 0, sizeof(*v));
}

static inline int tf_key_value_set(tf_key_value *dst, const tf_batch *b, size_t row, int col) {
    if (!dst || !b || col < 0) return TF_ERROR;
    tf_key_value_clear(dst);
    dst->valid = 1;
    dst->type = b->col_types[col];
    dst->is_null = tf_batch_is_null(b, row, col) ? 1 : 0;
    if (dst->is_null) return TF_OK;

    switch (dst->type) {
        case TF_TYPE_BOOL:
            dst->v.b = tf_batch_get_bool(b, row, col) ? 1 : 0;
            return TF_OK;
        case TF_TYPE_INT64:
            dst->v.i64 = tf_batch_get_int64(b, row, col);
            return TF_OK;
        case TF_TYPE_FLOAT64:
            dst->v.f64 = tf_batch_get_float64(b, row, col);
            return TF_OK;
        case TF_TYPE_STRING: {
            const char *s = tf_batch_get_string(b, row, col);
            dst->v.str = strdup(s ? s : "");
            return dst->v.str ? TF_OK : TF_ERROR;
        }
        case TF_TYPE_DATE:
            dst->v.date = tf_batch_get_date(b, row, col);
            return TF_OK;
        case TF_TYPE_TIMESTAMP:
            dst->v.i64 = tf_batch_get_timestamp(b, row, col);
            return TF_OK;
        default:
            dst->is_null = 1;
            return TF_OK;
    }
}

static inline int tf_key_value_copy(tf_key_value *dst, const tf_key_value *src) {
    if (!dst || !src || !src->valid) return TF_ERROR;
    tf_key_value_clear(dst);
    *dst = *src;
    if (!src->is_null && src->type == TF_TYPE_STRING) {
        dst->v.str = strdup(src->v.str ? src->v.str : "");
        if (!dst->v.str) { memset(dst, 0, sizeof(*dst)); return TF_ERROR; }
    }
    return TF_OK;
}

static inline bool tf_key_types_compatible(tf_type a, tf_type b) {
    return a == b || (a == TF_TYPE_INT64 && b == TF_TYPE_FLOAT64) ||
                     (a == TF_TYPE_FLOAT64 && b == TF_TYPE_INT64);
}

/* A rounded integer can tie a neighboring float. Break ties in int64,
 * guarding INT64_MAX, which rounds up to the out-of-range value 2^63. */
static inline int tf_compare_integer_float(int64_t i, double f) {
    double d = (double)i;
    if (d != f) return (d > f) - (d < f);
    if (f >= 0x1p63) return -1;
    return (i > (int64_t)f) - (i < (int64_t)f);
}

static inline int tf_compare_key_cells(tf_type ta, int na, const tf_owned_cell_value *a,
                                       tf_type tb, int nb, const tf_owned_cell_value *b) {
    if (na || nb) return na - nb;
    if (ta != tb) {
        if (ta == TF_TYPE_INT64 && tb == TF_TYPE_FLOAT64)
            return tf_compare_integer_float(a->i64, b->f64);
        if (ta == TF_TYPE_FLOAT64 && tb == TF_TYPE_INT64)
            return -tf_compare_integer_float(b->i64, a->f64);
        return (ta > tb) - (ta < tb);
    }
    switch (ta) {
        case TF_TYPE_BOOL: return (int)a->b - (int)b->b;
        case TF_TYPE_INT64:
        case TF_TYPE_TIMESTAMP: return (a->i64 > b->i64) - (a->i64 < b->i64);
        case TF_TYPE_FLOAT64: return (a->f64 > b->f64) - (a->f64 < b->f64);
        case TF_TYPE_STRING: return strcmp(a->str ? a->str : "", b->str ? b->str : "");
        case TF_TYPE_DATE: return (a->date > b->date) - (a->date < b->date);
        default: return 0;
    }
}

static inline int tf_key_value_compare(const tf_key_value *a, const tf_key_value *b, int *cmp) {
    if (!a || !b || !cmp || !a->valid || !b->valid || !tf_key_types_compatible(a->type, b->type))
        return TF_ERROR;
    *cmp = tf_compare_key_cells(a->type, a->is_null, &a->v, b->type, b->is_null, &b->v);
    return TF_OK;
}

#endif
