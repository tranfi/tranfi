/* Typed equality for in-memory batches and spill runs. The rendered report value
 * is not a key: nulls, strings and field boundaries must remain distinct. */
#ifndef TRANFI_GROUP_KEY_H
#define TRANFI_GROUP_KEY_H

#include "internal.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static int key_append(char **buf, size_t *buf_cap, size_t *buf_len,
                      const char *data, size_t data_len) {
    size_t need = 0;
    size_t min_cap = 0;
    if (tf_size_add(*buf_len, data_len, &need) != TF_OK ||
        tf_size_add(need, 1, &min_cap) != TF_OK) {
        return -1;
    }
    if (min_cap > *buf_cap) {
        size_t new_cap = 0;
        if (tf_size_grow_pow2(*buf_cap, min_cap, 256, &new_cap) != TF_OK) return -1;
        char *tmp = tf_reallocarray_checked(*buf, new_cap, sizeof(char));
        if (!tmp) return -1;
        *buf = tmp;
        *buf_cap = new_cap;
    }
    memcpy(*buf + *buf_len, data, data_len);
    *buf_len += data_len;
    (*buf)[*buf_len] = '\0';
    return 0;
}

static int key_append_cstr(char **buf, size_t *buf_cap, size_t *buf_len,
                           const char *s) {
    return key_append(buf, buf_cap, buf_len, s, strlen(s));
}

static int key_append_size(char **buf, size_t *buf_cap, size_t *buf_len,
                           size_t value) {
    char tmp[32];
    int n = snprintf(tmp, sizeof(tmp), "%zu", value);
    if (n < 0 || (size_t)n >= sizeof(tmp)) return -1;
    return key_append(buf, buf_cap, buf_len, tmp, (size_t)n);
}

/* A spill reader holds a single row of owned cells. Use the same key
 * encoding as a batch, including field lengths, nulls and signed zero. */
static char *encode_group_key(const tf_batch *b, size_t row, const tf_type *types,
                              const tf_owned_cell_value *cells, const uint8_t *nulls,
                              const int *col_indices, size_t n_keys) {
    size_t buf_cap = 256;
    char *buf = malloc(buf_cap);
    if (!buf) return NULL;
    size_t buf_len = 0;
    buf[0] = '\0';

    for (size_t k = 0; k < n_keys; k++) {
        int c = col_indices[k];
        char val_buf[64];
        const char *val = "";
        size_t val_len = 0;

        if (c < 0 || (b ? tf_batch_is_null(b, row, c) : nulls[c])) {
            if (key_append_cstr(&buf, &buf_cap, &buf_len, "N|") != 0) {
                free(buf);
                return NULL;
            }
            continue;
        }

        switch (types[c]) {
            case TF_TYPE_STRING:
                val = (b ? tf_batch_get_string(b, row, c) : cells[c].str);
                if (!val) val = "";
                val_len = strlen(val);
                if (key_append_cstr(&buf, &buf_cap, &buf_len, "S") != 0 ||
                    key_append_size(&buf, &buf_cap, &buf_len, val_len) != 0 ||
                    key_append_cstr(&buf, &buf_cap, &buf_len, ":") != 0 ||
                    key_append(&buf, &buf_cap, &buf_len, val, val_len) != 0 ||
                    key_append_cstr(&buf, &buf_cap, &buf_len, "|") != 0) {
                    free(buf);
                    return NULL;
                }
                continue;
            case TF_TYPE_INT64: {
                int n = snprintf(val_buf, sizeof(val_buf), "%lld",
                                 (long long)(b ? tf_batch_get_int64(b, row, c) : cells[c].i64));
                if (n < 0 || (size_t)n >= sizeof(val_buf)) { free(buf); return NULL; }
                val = val_buf;
                val_len = (size_t)n;
                if (key_append_cstr(&buf, &buf_cap, &buf_len, "I") != 0) { free(buf); return NULL; }
                break;
            }
            case TF_TYPE_FLOAT64: {
                /* A decoder can widen int64 keys between batches. Canonicalize
                 * exact integral doubles, including negative zero, to the same key. */
                double x = (b ? tf_batch_get_float64(b, row, c) : cells[c].f64);
                int integral = tf_float64_is_int64(x);
                int n = integral ? snprintf(val_buf, sizeof(val_buf), "%lld", (long long)x)
                                 : snprintf(val_buf, sizeof(val_buf), "%.17g", x);
                if (n < 0 || (size_t)n >= sizeof(val_buf)) { free(buf); return NULL; }
                val = val_buf;
                val_len = (size_t)n;
                if (key_append_cstr(&buf, &buf_cap, &buf_len, integral ? "I" : "F") != 0) { free(buf); return NULL; }
                break;
            }
            case TF_TYPE_BOOL:
                val = (b ? tf_batch_get_bool(b, row, c) : cells[c].b) ? "1" : "0";
                val_len = 1;
                if (key_append_cstr(&buf, &buf_cap, &buf_len, "B") != 0) { free(buf); return NULL; }
                break;
            case TF_TYPE_DATE: {
                int n = snprintf(val_buf, sizeof(val_buf), "%d",
                                 (int)(b ? tf_batch_get_date(b, row, c) : cells[c].date));
                if (n < 0 || (size_t)n >= sizeof(val_buf)) { free(buf); return NULL; }
                val = val_buf;
                val_len = (size_t)n;
                if (key_append_cstr(&buf, &buf_cap, &buf_len, "D") != 0) { free(buf); return NULL; }
                break;
            }
            case TF_TYPE_TIMESTAMP: {
                int n = snprintf(val_buf, sizeof(val_buf), "%lld",
                                 (long long)(b ? tf_batch_get_timestamp(b, row, c) : cells[c].i64));
                if (n < 0 || (size_t)n >= sizeof(val_buf)) { free(buf); return NULL; }
                val = val_buf;
                val_len = (size_t)n;
                if (key_append_cstr(&buf, &buf_cap, &buf_len, "T") != 0) { free(buf); return NULL; }
                break;
            }
            default:
                if (key_append_cstr(&buf, &buf_cap, &buf_len, "N|") != 0) {
                    free(buf);
                    return NULL;
                }
                continue;
        }

        if (key_append(&buf, &buf_cap, &buf_len, val, val_len) != 0 ||
            key_append_cstr(&buf, &buf_cap, &buf_len, "|") != 0) {
            free(buf);
            return NULL;
        }
    }

    return buf;
}

static inline char *build_group_key(const tf_batch *b, size_t row,
                                    const int *cols, size_t count) {
    return encode_group_key(b, row, b->col_types, NULL, NULL, cols, count);
}

static inline char *build_spill_group_key(const tf_type *types,
                                          const tf_owned_cell_value *cells,
                                          const uint8_t *nulls,
                                          const int *cols, size_t count) {
    return encode_group_key(NULL, 0, types, cells, nulls, cols, count);
}

static inline size_t group_hash(const char *key) {
    uint64_t h = 1469598103934665603ULL;
    for (const unsigned char *p = (const unsigned char *)key; *p; p++) {
        h ^= (uint64_t)*p;
        h *= 1099511628211ULL;
    }
    return (size_t)h;
}

#endif
