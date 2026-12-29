/*
 * batch.c — Columnar batch: typed columns with per-cell null tracking.
 */

#include "internal.h"
#include "cJSON.h"
#include "date_utils.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static size_t type_size(tf_type t) {
    switch (t) {
        case TF_TYPE_BOOL:      return sizeof(uint8_t);
        case TF_TYPE_INT64:     return sizeof(int64_t);
        case TF_TYPE_FLOAT64:   return sizeof(double);
        case TF_TYPE_STRING:    return sizeof(char *);
        case TF_TYPE_DATE:      return sizeof(int32_t);
        case TF_TYPE_TIMESTAMP: return sizeof(int64_t);
        default:                return 0;
    }
}

tf_batch *tf_batch_create(size_t n_cols, size_t capacity) {
    if (n_cols > TF_MAX_COLUMNS) {
        char err[256];
        snprintf(err, sizeof(err),
                 "batch: columns exceeds maximum %zu, observed %zu",
                 TF_MAX_COLUMNS, n_cols);
        tf_set_last_error(err);
        return NULL;
    }

    /* A decoder can return many tiny batches from one push. Start those
     * arenas at 4 KiB (about 256 cells) and grow for strings as needed. */
    size_t block = n_cols && capacity && capacity <= 256 / n_cols ? 4096 : 0;
    tf_arena *arena = tf_arena_create(block);
    if (!arena) return NULL;

    tf_batch *b = tf_arena_alloc(arena, sizeof(tf_batch));
    if (!b) { tf_arena_free(arena); return NULL; }

    b->arena = arena;
    b->reusable = false;
    b->n_cols = n_cols;
    b->n_rows = 0;
    b->capacity = capacity;
    b->schema_name_bytes = 0;
    b->declared_text = NULL;
    size_t names_bytes = 0, types_bytes = 0, columns_bytes = 0, nulls_bytes = 0;
    if (tf_size_mul(n_cols, sizeof(char *), &names_bytes) != TF_OK ||
        tf_size_mul(n_cols, sizeof(tf_type), &types_bytes) != TF_OK ||
        tf_size_mul(n_cols, sizeof(void *), &columns_bytes) != TF_OK ||
        tf_size_mul(n_cols, sizeof(uint8_t *), &nulls_bytes) != TF_OK) {
        tf_arena_free(arena);
        return NULL;
    }
    b->col_names = tf_arena_alloc(arena, names_bytes);
    b->col_types = tf_arena_alloc(arena, types_bytes);
    b->columns = tf_arena_alloc(arena, columns_bytes);
    b->nulls = tf_arena_alloc(arena, nulls_bytes);

    if (!b->col_names || !b->col_types || !b->columns || !b->nulls) {
        tf_arena_free(arena);
        return NULL;
    }

    for (size_t i = 0; i < n_cols; i++) {
        b->col_names[i] = NULL;
        b->col_types[i] = TF_TYPE_NULL;
        b->columns[i] = NULL;
        b->nulls[i] = NULL;
    }

    return b;
}

tf_batch *tf_batch_create_reusable(size_t n_cols, size_t capacity) {
    tf_batch *b = tf_batch_create(n_cols, capacity);
    if (b) b->reusable = true;
    return b;
}

/* A failed row copy can own cells beyond n_rows. The null bitmap tracks
 * ownership for every slot, including partially written rows. */
static void release_strings(tf_batch *b, size_t col) {
    if (!b->reusable || b->col_types[col] != TF_TYPE_STRING) return;
    for (size_t r = 0; r < b->capacity; r++) {
        if (!b->nulls[col][r]) free(((char **)b->columns[col])[r]);
    }
}

const char *tf_type_name(tf_type type) {
    switch (type) {
        case TF_TYPE_BOOL: return "bool";
        case TF_TYPE_INT64: return "int";
        case TF_TYPE_FLOAT64: return "float";
        case TF_TYPE_STRING: return "string";
        case TF_TYPE_DATE: return "date";
        case TF_TYPE_TIMESTAMP: return "timestamp";
        case TF_TYPE_NULL: return "null";
        default: return "unknown";
    }
}

static int allocate_column(tf_batch *b, size_t col, tf_type type) {
    void *column = NULL;
    uint8_t *nulls = NULL;
    size_t sz = type_size(type);
    if (sz > 0 && b->capacity > 0) {
        size_t column_bytes = 0;
        if (tf_size_mul(sz, b->capacity, &column_bytes) != TF_OK) return TF_ERROR;
        column = tf_arena_alloc(b->arena, column_bytes);
        nulls = tf_arena_alloc(b->arena, b->capacity);
        if (!column || !nulls) return TF_ERROR;
        memset(nulls, 1, b->capacity); /* all null by default */
    }

    release_strings(b, col);
    b->col_types[col] = type;
    b->columns[col] = column;
    b->nulls[col] = nulls;
    return TF_OK;
}

int tf_retained_type_error(const char *column, tf_type old, tf_type incoming, int frozen) {
    char msg[256];
    snprintf(msg, sizeof(msg), "cannot change retained column '%.128s' from %s to %s%s",
             column, tf_type_name(old), tf_type_name(incoming), frozen ? " after spilling" : "");
    tf_set_last_error(msg);
    return TF_ERROR;
}

/* The arrays have the same element size. Keep the existing null mask and
 * change the effective type of each populated slot with memcpy. */
void tf_batch_int64_to_float64(tf_batch *b, size_t col) {
    const int64_t *ints = b->columns[col];
    for (size_t r = 0; r < b->n_rows; r++) {
        if (tf_batch_is_null(b, r, col)) continue;
        double v = (double)ints[r];
        memcpy((char *)b->columns[col] + r * sizeof(v), &v, sizeof(v));
    }
    b->col_types[col] = TF_TYPE_FLOAT64;
}

/* Retained rows may outlive the decoder batch that established their types.
 * Only order-preserving conversions are safe for already ranked values.
 * The spill reader applies the same check to earlier int64 runs. */
int tf_batch_reconcile_column(tf_batch *b, size_t col, tf_type incoming, int frozen) {
    tf_type old = b->col_types[col];
    if (old == incoming) return TF_OK;
    if (!frozen && old == TF_TYPE_NULL) return allocate_column(b, col, incoming);
    if (old == TF_TYPE_INT64 && incoming == TF_TYPE_FLOAT64) {
        const int64_t *ints = b->columns[col];
        for (size_t r = 0; r < b->n_rows; r++) {
            if (tf_batch_is_null(b, r, col)) continue;
            if (!tf_int64_is_exact_float(ints[r]))
                return tf_retained_type_error(b->col_names[col], old, incoming, frozen);
        }
        tf_batch_int64_to_float64(b, col);
        return TF_OK;
    }
    return tf_retained_type_error(b->col_names[col], old, incoming, frozen);
}

static int check_column_names(const tf_batch *b, const tf_batch *in) {
    if (b->n_cols != in->n_cols) {
        tf_set_last_error("column count changed while retaining rows");
        return TF_ERROR;
    }
    for (size_t c = 0; c < b->n_cols; c++) {
        if (strcmp(b->col_names[c], in->col_names[c]) != 0) {
            tf_set_last_error("column names changed while retaining rows");
            return TF_ERROR;
        }
    }
    return TF_OK;
}

int tf_batch_reconcile_schema(tf_batch *b, const tf_batch *in, int frozen) {
    if (check_column_names(b, in) != TF_OK) return TF_ERROR;
    for (size_t c = 0; c < b->n_cols; c++) {
        if (tf_batch_reconcile_column(b, c, in->col_types[c], frozen) != TF_OK) return TF_ERROR;
    }
    return TF_OK;
}

int tf_batch_set_schema(tf_batch *b, size_t col, const char *name, tf_type type) {
    if (!b || col >= b->n_cols) return TF_ERROR;
    const char *safe_name = name ? name : "";
    size_t name_len = 0, name_bytes = 0, schema_bytes = 0;
    if (tf_string_length_bounded(safe_name, TF_MAX_COLUMN_NAME_BYTES,
                                 &name_len, "batch", "column name") != TF_OK ||
        tf_size_add(name_len, 1, &name_bytes) != TF_OK ||
        tf_size_add(b->schema_name_bytes, name_bytes, &schema_bytes) != TF_OK ||
        tf_check_byte_limit(schema_bytes, TF_MAX_SCHEMA_BYTES,
                            "batch", "schema") != TF_OK)
        return TF_ERROR;
    char *name_copy = tf_arena_alloc(b->arena, name_bytes);
    if (!name_copy) return TF_ERROR;
    memcpy(name_copy, safe_name, name_len);
    name_copy[name_len] = '\0';

    if (allocate_column(b, col, type) != TF_OK) return TF_ERROR;
    b->col_names[col] = name_copy;
    b->schema_name_bytes = schema_bytes;
    return TF_OK;
}

int tf_batch_ensure_capacity(tf_batch *b, size_t min_rows) {
    if (min_rows <= b->capacity) return TF_OK;

    /* We need to reallocate columns — but arena doesn't support realloc.
     * Allocate new larger arrays and copy. */
    size_t new_cap = 0;
    if (tf_size_grow_pow2(b->capacity, min_rows, 16, &new_cap) != TF_OK) return TF_ERROR;

    for (size_t i = 0; i < b->n_cols; i++) {
        size_t sz = type_size(b->col_types[i]);
        if (sz == 0) continue;

        size_t rows = b->reusable && b->col_types[i] == TF_TYPE_STRING ? b->capacity : b->n_rows;
        size_t column_bytes = 0;
        size_t copy_bytes = 0;
        if (tf_size_mul(sz, new_cap, &column_bytes) != TF_OK ||
            tf_size_mul(sz, rows, &copy_bytes) != TF_OK) return TF_ERROR;
        void *new_col = tf_arena_alloc(b->arena, column_bytes);
        uint8_t *new_null = tf_arena_alloc(b->arena, new_cap);
        if (!new_col || !new_null) return TF_ERROR;

        if (b->columns[i] && rows > 0) {
            memcpy(new_col, b->columns[i], copy_bytes);
            memcpy(new_null, b->nulls[i], rows);
        }
        memset(new_null + rows, 1, new_cap - rows);
        b->columns[i] = new_col;
        b->nulls[i] = new_null;
    }
    b->capacity = new_cap;
    return TF_OK;
}

int tf_batch_expose_row(tf_batch *b, size_t row) {
    if (!b) return TF_ERROR;
    size_t next_rows = 0;
    if (tf_size_add(row, 1, &next_rows) != TF_OK) return TF_ERROR;
    if (next_rows > b->capacity) return TF_ERROR;
    b->n_rows = next_rows;
    return TF_OK;
}

/* ---- Setters ---- */

int tf_batch_set_null(tf_batch *b, size_t row, size_t col) {
    if (!b || row >= b->capacity || col >= b->n_cols) return TF_ERROR;
    if (!b->nulls[col]) return TF_OK;
    if (b->reusable && b->col_types[col] == TF_TYPE_STRING && !b->nulls[col][row]) {
        free(((char **)b->columns[col])[row]);
        ((char **)b->columns[col])[row] = NULL;
    }
    b->nulls[col][row] = 1;
    return TF_OK;
}

int tf_batch_set_bool(tf_batch *b, size_t row, size_t col, bool val) {
    if (!b || row >= b->capacity || col >= b->n_cols ||
        b->col_types[col] != TF_TYPE_BOOL || !b->columns[col] || !b->nulls[col]) return TF_ERROR;
    ((uint8_t *)b->columns[col])[row] = val ? 1 : 0;
    b->nulls[col][row] = 0;
    return TF_OK;
}

int tf_batch_set_int64(tf_batch *b, size_t row, size_t col, int64_t val) {
    if (!b || row >= b->capacity || col >= b->n_cols ||
        b->col_types[col] != TF_TYPE_INT64 || !b->columns[col] || !b->nulls[col]) return TF_ERROR;
    ((int64_t *)b->columns[col])[row] = val;
    b->nulls[col][row] = 0;
    return TF_OK;
}

int tf_batch_set_float64(tf_batch *b, size_t row, size_t col, double val) {
    if (!b || row >= b->capacity || col >= b->n_cols ||
        b->col_types[col] != TF_TYPE_FLOAT64 || !b->columns[col] || !b->nulls[col]) return TF_ERROR;
    ((double *)b->columns[col])[row] = val;
    b->nulls[col][row] = 0;
    return TF_OK;
}

int tf_batch_set_string(tf_batch *b, size_t row, size_t col, const char *val) {
    size_t len = 0;
    if (tf_string_length_bounded(val, TF_MAX_CELL_BYTES,
                                 &len, "batch", "cell") != TF_OK)
        return TF_ERROR;
    return tf_batch_set_string_len(b, row, col, val, len);
}

int tf_batch_set_string_len(tf_batch *b, size_t row, size_t col,
                            const char *val, size_t len) {
    if (!b || row >= b->capacity || col >= b->n_cols || !val ||
        b->col_types[col] != TF_TYPE_STRING || !b->columns[col] || !b->nulls[col]) return TF_ERROR;
    if (tf_check_byte_limit(len, TF_MAX_CELL_BYTES, "batch", "cell") != TF_OK)
        return TF_ERROR;
    size_t bytes = 0;
    if (tf_size_add(len, 1, &bytes) != TF_OK) return TF_ERROR;
    char *copy = b->reusable ? malloc(bytes) : tf_arena_alloc(b->arena, bytes);
    if (!copy) return TF_ERROR;
    memcpy(copy, val, len);
    copy[len] = '\0';
    /* Copy first in case the source aliases the slot being replaced. */
    if (b->reusable && !b->nulls[col][row]) free(((char **)b->columns[col])[row]);
    ((char **)b->columns[col])[row] = copy;
    b->nulls[col][row] = 0;
    return TF_OK;
}

int tf_batch_set_date(tf_batch *b, size_t row, size_t col, int32_t val) {
    if (!b || row >= b->capacity || col >= b->n_cols ||
        b->col_types[col] != TF_TYPE_DATE || !b->columns[col] || !b->nulls[col]) return TF_ERROR;
    ((int32_t *)b->columns[col])[row] = val;
    b->nulls[col][row] = 0;
    return TF_OK;
}

int tf_batch_set_timestamp(tf_batch *b, size_t row, size_t col, int64_t val) {
    if (!b || row >= b->capacity || col >= b->n_cols ||
        b->col_types[col] != TF_TYPE_TIMESTAMP || !b->columns[col] || !b->nulls[col]) return TF_ERROR;
    ((int64_t *)b->columns[col])[row] = val;
    b->nulls[col][row] = 0;
    return TF_OK;
}

int tf_batch_set_cell_value(tf_batch *b, size_t row, size_t col,
                            tf_type type, int is_null, const tf_cell_value *value) {
    if (!b || col >= b->n_cols || b->col_types[col] != type) return TF_ERROR;
    if (is_null) return tf_batch_set_null(b, row, col);
    if (!value) return TF_ERROR;

    switch (type) {
        case TF_TYPE_BOOL:
            return tf_batch_set_bool(b, row, col, value->b);
        case TF_TYPE_INT64:
            return tf_batch_set_int64(b, row, col, value->i64);
        case TF_TYPE_FLOAT64:
            return tf_batch_set_float64(b, row, col, value->f64);
        case TF_TYPE_STRING:
            return tf_batch_set_string(b, row, col, value->str ? value->str : "");
        case TF_TYPE_DATE:
            return tf_batch_set_date(b, row, col, value->date);
        case TF_TYPE_TIMESTAMP:
            return tf_batch_set_timestamp(b, row, col, value->i64);
        default:
            return tf_batch_set_null(b, row, col);
    }
}

int tf_batch_set_owned_cell_value(tf_batch *b, size_t row, size_t col,
                                  tf_type type, int is_null,
                                  const tf_owned_cell_value *value) {
    tf_cell_value tmp;
    memset(&tmp, 0, sizeof(tmp));
    if (value) {
        switch (type) {
            case TF_TYPE_BOOL:
                tmp.b = value->b != 0;
                break;
            case TF_TYPE_INT64:
                tmp.i64 = value->i64;
                break;
            case TF_TYPE_FLOAT64:
                tmp.f64 = value->f64;
                break;
            case TF_TYPE_STRING:
                tmp.str = value->str;
                break;
            case TF_TYPE_DATE:
                tmp.date = value->date;
                break;
            case TF_TYPE_TIMESTAMP:
                tmp.i64 = value->i64;
                break;
            default:
                break;
        }
    }
    return tf_batch_set_cell_value(b, row, col, type, is_null, value ? &tmp : NULL);
}

/* ---- Getters ---- */

size_t tf_batch_num_rows(const tf_batch *b) {
    return b ? b->n_rows : 0;
}

size_t tf_batch_num_cols(const tf_batch *b) {
    return b ? b->n_cols : 0;
}

const char *tf_batch_col_name(const tf_batch *b, size_t col) {
    if (!b || col >= b->n_cols) return NULL;
    return b->col_names[col];
}

tf_type tf_batch_col_type(const tf_batch *b, size_t col) {
    if (!b || col >= b->n_cols) return TF_TYPE_NULL;
    return b->col_types[col];
}

bool tf_batch_is_null(const tf_batch *b, size_t row, size_t col) {
    if (!b || row >= b->n_rows || col >= b->n_cols) return true;
    if (!b->nulls[col]) return true;
    return b->nulls[col][row] != 0;
}

bool tf_batch_get_bool(const tf_batch *b, size_t row, size_t col) {
    if (!b || row >= b->n_rows || col >= b->n_cols) return false;
    return ((uint8_t *)b->columns[col])[row] != 0;
}

int64_t tf_batch_get_int64(const tf_batch *b, size_t row, size_t col) {
    if (!b || row >= b->n_rows || col >= b->n_cols) return 0;
    return ((int64_t *)b->columns[col])[row];
}

double tf_batch_get_float64(const tf_batch *b, size_t row, size_t col) {
    if (!b || row >= b->n_rows || col >= b->n_cols) return 0.0;
    return ((double *)b->columns[col])[row];
}

const char *tf_batch_get_string(const tf_batch *b, size_t row, size_t col) {
    if (!b || row >= b->n_rows || col >= b->n_cols) return NULL;
    return ((char **)b->columns[col])[row];
}

int32_t tf_batch_get_date(const tf_batch *b, size_t row, size_t col) {
    if (!b || row >= b->n_rows || col >= b->n_cols) return 0;
    return ((int32_t *)b->columns[col])[row];
}

int64_t tf_batch_get_timestamp(const tf_batch *b, size_t row, size_t col) {
    if (!b || row >= b->n_rows || col >= b->n_cols) return 0;
    return ((int64_t *)b->columns[col])[row];
}

int tf_batch_copy_cell(tf_batch *dst, size_t dst_row, size_t dst_col,
                       const tf_batch *src, size_t src_row, size_t src_col) {
    if (!dst || !src || src_row >= src->n_rows || src_col >= src->n_cols || dst_col >= dst->n_cols)
        return TF_ERROR;

    tf_type type = src->col_types[src_col];
    int is_null = tf_batch_is_null(src, src_row, src_col);
    tf_cell_value value;
    memset(&value, 0, sizeof(value));
    if (!is_null) {
        switch (type) {
            case TF_TYPE_BOOL:
                value.b = tf_batch_get_bool(src, src_row, src_col);
                break;
            case TF_TYPE_INT64:
                value.i64 = tf_batch_get_int64(src, src_row, src_col);
                break;
            case TF_TYPE_FLOAT64:
                value.f64 = tf_batch_get_float64(src, src_row, src_col);
                break;
            case TF_TYPE_STRING:
                value.str = tf_batch_get_string(src, src_row, src_col);
                break;
            case TF_TYPE_DATE:
                value.date = tf_batch_get_date(src, src_row, src_col);
                break;
            case TF_TYPE_TIMESTAMP:
                value.i64 = tf_batch_get_timestamp(src, src_row, src_col);
                break;
            default:
                break;
        }
    }
    return tf_batch_set_cell_value(dst, dst_row, dst_col, type, is_null, &value);
}

int tf_batch_copy_cell_index(tf_batch *dst, size_t dst_row, size_t dst_col,
                             const tf_batch *src, size_t src_row, int src_col) {
    if (src_col < 0) return TF_ERROR;
    return tf_batch_copy_cell(dst, dst_row, dst_col, src, src_row, (size_t)src_col);
}

int tf_batch_format_cell_as_string(const tf_batch *src, size_t src_row, size_t src_col,
                                   tf_cell_string_format format, char *buf, size_t buf_size,
                                   const char **out) {
    if (!src || !buf || buf_size == 0 || !out || src_row >= src->n_rows || src_col >= src->n_cols) {
        return TF_ERROR;
    }
    *out = NULL;
    buf[0] = '\0';
    if (tf_batch_is_null(src, src_row, src_col)) return TF_OK;

    int n = 0;
    switch (src->col_types[src_col]) {
        case TF_TYPE_STRING:
            *out = tf_batch_get_string(src, src_row, src_col);
            return TF_OK;
        case TF_TYPE_INT64:
            n = snprintf(buf, buf_size, "%lld",
                         (long long)tf_batch_get_int64(src, src_row, src_col));
            if (n < 0 || (size_t)n >= buf_size) return TF_ERROR;
            *out = buf;
            return TF_OK;
        case TF_TYPE_FLOAT64:
            if (format == TF_CELL_STRING_HUMAN) {
                n = snprintf(buf, buf_size, "%g", tf_batch_get_float64(src, src_row, src_col));
                if (n < 0 || (size_t)n >= buf_size) return TF_ERROR;
            } else {
                if (tf_format_float64(buf, buf_size,
                                      tf_batch_get_float64(src, src_row, src_col)) != TF_OK) {
                    return TF_ERROR;
                }
            }
            *out = buf;
            return TF_OK;
        case TF_TYPE_BOOL:
            *out = tf_batch_get_bool(src, src_row, src_col) ? "true" : "false";
            return TF_OK;
        case TF_TYPE_DATE:
            if (format == TF_CELL_STRING_NUMERIC_TIME) {
                n = snprintf(buf, buf_size, "%d", (int)tf_batch_get_date(src, src_row, src_col));
                if (n < 0 || (size_t)n >= buf_size) return TF_ERROR;
            } else {
                tf_date_format(tf_batch_get_date(src, src_row, src_col), buf, buf_size);
            }
            *out = buf;
            return TF_OK;
        case TF_TYPE_TIMESTAMP:
            if (format == TF_CELL_STRING_NUMERIC_TIME) {
                n = snprintf(buf, buf_size, "%lld",
                             (long long)tf_batch_get_timestamp(src, src_row, src_col));
                if (n < 0 || (size_t)n >= buf_size) return TF_ERROR;
            } else {
                tf_timestamp_format(tf_batch_get_timestamp(src, src_row, src_col), buf, buf_size);
            }
            *out = buf;
            return TF_OK;
        default:
            return TF_OK;
    }
}

int tf_batch_copy_cell_as_string(tf_batch *dst, size_t dst_row, size_t dst_col,
                                 const tf_batch *src, size_t src_row, size_t src_col) {
    if (!dst || !src || src_row >= src->n_rows || src_col >= src->n_cols ||
        dst_col >= dst->n_cols || dst->col_types[dst_col] != TF_TYPE_STRING) {
        return TF_ERROR;
    }

    char buf[64];
    const char *text = NULL;
    if (tf_batch_format_cell_as_string(src, src_row, src_col, TF_CELL_STRING_ROUNDTRIP,
                                       buf, sizeof(buf), &text) != TF_OK) {
        return TF_ERROR;
    }
    if (!text) {
        return tf_batch_set_null(dst, dst_row, dst_col);
    }
    return tf_batch_set_string(dst, dst_row, dst_col, text);
}

/* A join or union can cross a source batch boundary inside one output batch.
 * All earlier output rows must be exposed before widening the destination. */
int tf_batch_copy_compatible_cell(tf_batch *dst, size_t dr, size_t dc,
                                  const tf_batch *src, size_t sr, int sc) {
    if (sc < 0 || (size_t)sc >= src->n_cols || dc >= dst->n_cols || sr >= src->n_rows)
        return TF_ERROR;
    tf_type from = src->col_types[sc], to = dst->col_types[dc];
    if (from != to) {
        if (from == TF_TYPE_INT64 && to == TF_TYPE_FLOAT64) {
            if (tf_batch_is_null(src, sr, sc)) return tf_batch_set_null(dst, dr, dc);
            int64_t value = tf_batch_get_int64(src, sr, sc);
            if (!tf_int64_is_exact_float(value)) return tf_retained_type_error(dst->col_names[dc], from, to, 0);
            return tf_batch_set_float64(dst, dr, dc, (double)value);
        }
        if (tf_batch_reconcile_column(dst, dc, from, 0) != TF_OK) return TF_ERROR;
    }
    return tf_batch_copy_cell(dst, dr, dc, src, sr, sc);
}

/* Copy an earlier row into the latest schema. String widening is safe
 * for carried values, but not for keys already compared or sorted. */
int tf_batch_copy_retained_cell(tf_batch *dst, size_t dst_row,
                                const tf_batch *src, size_t src_row, size_t col) {
    if (col >= dst->n_cols || col >= src->n_cols || src_row >= src->n_rows ||
        strcmp(dst->col_names[col], src->col_names[col]) != 0) {
        tf_set_last_error("columns changed while retaining rows");
        return TF_ERROR;
    }
    tf_type old = src->col_types[col], incoming = dst->col_types[col];
    if (old == incoming) return tf_batch_copy_cell(dst, dst_row, col, src, src_row, col);
    if (tf_batch_is_null(src, src_row, col)) return tf_batch_set_null(dst, dst_row, col);
    if (incoming == TF_TYPE_STRING)
        return tf_batch_copy_cell_as_string(dst, dst_row, col, src, src_row, col);
    if (old == TF_TYPE_INT64 && incoming == TF_TYPE_FLOAT64)
        return tf_batch_copy_compatible_cell(dst, dst_row, col, src, src_row, (int)col);
    return tf_retained_type_error(dst->col_names[col], old, incoming, 0);
}

/* Keep original types for replay and audit. Coalesce short inputs to avoid
 * an arena per row, but start a new block whenever a column widens. */
int tf_retain_rows(tf_retained_rows *rows, const tf_batch *src,
                   size_t first, size_t count) {
    if (first > src->n_rows || count > src->n_rows - first) return TF_ERROR;
    size_t total;
    if (tf_size_add(rows->n_rows, count, &total) != TF_OK) return TF_ERROR;
    tf_batch *last = rows->n_blocks ? rows->blocks[rows->n_blocks - 1] : NULL;
    if (last && check_column_names(last, src) != TF_OK) return TF_ERROR;
    if (!last || last->n_rows >= 1024 ||
        memcmp(last->col_types, src->col_types, src->n_cols * sizeof(tf_type))) {
        if (rows->n_blocks == rows->capacity) {
            size_t cap;
            if (tf_size_grow_pow2(rows->capacity, rows->n_blocks + 1, 8, &cap) != TF_OK)
                return TF_ERROR;
            tf_batch **tmp = tf_reallocarray_checked(rows->blocks, cap, sizeof(*tmp));
            if (!tmp) return TF_ERROR;
            rows->blocks = tmp;
            rows->capacity = cap;
        }
        if (count == src->n_rows) {
            if (tf_batch_clone(src, &rows->blocks[rows->n_blocks]) != TF_OK) return TF_ERROR;
            ++rows->n_blocks;
            rows->n_rows = total;
            return TF_OK;
        }
        last = tf_batch_create(src->n_cols, count);
        if (!last) return TF_ERROR;
        rows->blocks[rows->n_blocks++] = last;
        if (tf_batch_clone_schema(last, src) != TF_OK) return TF_ERROR;
    }
    for (size_t i = 0; i < count; ++i)
        if (tf_batch_append_row(last, src, first + i) != TF_OK) return TF_ERROR;
    rows->n_rows = total;
    return TF_OK;
}

void tf_retained_clear(tf_retained_rows *rows) {
    tf_batch_array_free(rows->blocks, rows->n_blocks);
    *rows = (tf_retained_rows){0};
}

/* Passthrough steps must own their output after the input batch is freed. */
int tf_batch_clone(const tf_batch *src, tf_batch **out) {
    tf_batch *copy = tf_batch_create(src->n_cols, src->n_rows);
    if (!copy) return TF_ERROR;
    if (tf_batch_clone_schema(copy, src) != TF_OK ||
        tf_batch_copy_selected_columns(copy, src, NULL, src->n_cols) != TF_OK) {
        tf_batch_free(copy);
        return TF_ERROR;
    }
    *out = copy;
    return TF_OK;
}

int tf_batch_clone_schema(tf_batch *dst, const tf_batch *src) {
    if (!dst || !src || dst->n_cols < src->n_cols) return TF_ERROR;
    for (size_t c = 0; c < src->n_cols; c++) {
        if (tf_batch_set_schema(dst, c, src->col_names[c], src->col_types[c]) != TF_OK)
            return TF_ERROR;
    }
    return TF_OK;
}

int tf_batch_clone_with_extra_cols(tf_batch *dst, const tf_batch *src,
                                   const char **names, const tf_type *types,
                                   size_t n_extra) {
    if (!dst || !src) return TF_ERROR;
    size_t needed_cols = 0;
    if (tf_size_add(src->n_cols, n_extra, &needed_cols) != TF_OK || dst->n_cols < needed_cols)
        return TF_ERROR;
    if (n_extra > 0 && (!names || !types)) return TF_ERROR;
    if (tf_batch_clone_schema(dst, src) != TF_OK) return TF_ERROR;
    for (size_t i = 0; i < n_extra; i++) {
        if (tf_batch_set_schema(dst, src->n_cols + i, names[i], types[i]) != TF_OK)
            return TF_ERROR;
    }
    return TF_OK;
}

int tf_batch_clone_with_selected_extra_cols(tf_batch *dst,
                                            const tf_batch *src,
                                            const tf_batch *extra,
                                            const int *extra_cols,
                                            size_t n_extra) {
    if (!dst || !src) return TF_ERROR;
    size_t needed_cols = 0;
    if (tf_size_add(src->n_cols, n_extra, &needed_cols) != TF_OK || dst->n_cols < needed_cols)
        return TF_ERROR;
    if (n_extra > 0 && (!extra || !extra_cols)) return TF_ERROR;
    if (tf_batch_clone_schema(dst, src) != TF_OK) return TF_ERROR;
    for (size_t i = 0; i < n_extra; i++) {
        if (extra_cols[i] < 0 || (size_t)extra_cols[i] >= extra->n_cols)
            return TF_ERROR;
        size_t src_col = (size_t)extra_cols[i];
        if (tf_batch_set_schema(dst, src->n_cols + i,
                                extra->col_names[src_col],
                                extra->col_types[src_col]) != TF_OK)
            return TF_ERROR;
    }
    return TF_OK;
}

int tf_batch_copy_selected_row(tf_batch *dst, size_t dst_row,
                               const tf_batch *src, size_t src_row,
                               const size_t *cols, size_t n_cols) {
    if (!dst || !src || !cols || src_row >= src->n_rows || dst->n_cols < n_cols) return TF_ERROR;
    size_t need_rows = 0;
    if (tf_size_add(dst_row, 1, &need_rows) != TF_OK) return TF_ERROR;
    if (tf_batch_ensure_capacity(dst, need_rows) != TF_OK) return TF_ERROR;
    for (size_t i = 0; i < n_cols; i++) {
        if (cols[i] == SIZE_MAX) {
            if (tf_batch_set_null(dst, dst_row, i) != TF_OK) return TF_ERROR;
            continue;
        }
        if (cols[i] >= src->n_cols) return TF_ERROR;
        if (tf_batch_copy_cell(dst, dst_row, i, src, src_row, cols[i]) != TF_OK)
            return TF_ERROR;
    }
    return TF_OK;
}

int tf_batch_copy_selected_columns(tf_batch *dst,
                                   const tf_batch *src,
                                   const size_t *cols,
                                   size_t n_cols) {
    if (!dst || !src || dst->n_cols < n_cols) return TF_ERROR;
    if (tf_batch_ensure_capacity(dst, src->n_rows) != TF_OK) return TF_ERROR;
    dst->n_rows = 0;

    for (size_t dc = 0; dc < n_cols; dc++) {
        size_t sc = cols ? cols[dc] : dc;
        if (sc == SIZE_MAX) {
            if (dst->nulls[dc] && src->n_rows > 0)
                memset(dst->nulls[dc], 1, src->n_rows);
            continue;
        }
        if (sc >= src->n_cols || dst->col_types[dc] != src->col_types[sc])
            return TF_ERROR;

        if (src->n_rows == 0 || dst->col_types[dc] == TF_TYPE_NULL)
            continue;
        if (!dst->columns[dc] || !dst->nulls[dc] || !src->columns[sc] || !src->nulls[sc])
            return TF_ERROR;

        if (dst->col_types[dc] == TF_TYPE_STRING) {
            char **strings = src->columns[sc];
            for (size_t r = 0; r < src->n_rows; ++r) {
                if (src->nulls[sc][r]) {
                    if (tf_batch_set_null(dst, r, dc) != TF_OK) return TF_ERROR;
                } else if (tf_batch_set_string(dst, r, dc, strings[r] ? strings[r] : "") != TF_OK) {
                    return TF_ERROR;
                }
            }
        } else {
            size_t bytes;
            size_t width = type_size(src->col_types[sc]);
            if (!width || tf_size_mul(src->n_rows, width, &bytes) != TF_OK) return TF_ERROR;
            memcpy(dst->nulls[dc], src->nulls[sc], src->n_rows);
            memcpy(dst->columns[dc], src->columns[sc], bytes);
        }
    }

    if (src->n_rows > 0 && tf_batch_expose_row(dst, src->n_rows - 1) != TF_OK)
        return TF_ERROR;
    return TF_OK;
}

int tf_batch_copy_row(tf_batch *dst, size_t dst_row,
                      const tf_batch *src, size_t src_row) {
    if (!dst || !src || src_row >= src->n_rows || dst->n_cols < src->n_cols) return TF_ERROR;
    size_t need_rows = 0;
    if (tf_size_add(dst_row, 1, &need_rows) != TF_OK) return TF_ERROR;
    if (tf_batch_ensure_capacity(dst, need_rows) != TF_OK) return TF_ERROR;
    for (size_t c = 0; c < src->n_cols; c++) {
        if (tf_batch_copy_cell(dst, dst_row, c, src, src_row, c) != TF_OK)
            return TF_ERROR;
    }
    return TF_OK;
}

int tf_batch_append_row(tf_batch *dst, const tf_batch *src, size_t src_row) {
    if (!dst || !src || dst->n_cols != src->n_cols) return TF_ERROR;
    size_t dst_row = dst->n_rows;
    if (tf_batch_copy_row(dst, dst_row, src, src_row) != TF_OK) return TF_ERROR;
    return tf_batch_expose_row(dst, dst_row);
}

int tf_batch_append_row_with_selected_extra(tf_batch *dst,
                                            const tf_batch *left,
                                            size_t left_row,
                                            const tf_batch *extra,
                                            size_t extra_row,
                                            const int *extra_cols,
                                            size_t n_extra) {
    if (!dst || !left || left_row >= left->n_rows) return TF_ERROR;
    size_t needed_cols = 0;
    if (tf_size_add(left->n_cols, n_extra, &needed_cols) != TF_OK || dst->n_cols < needed_cols)
        return TF_ERROR;
    if (n_extra > 0 && (!extra || !extra_cols || extra_row >= extra->n_rows))
        return TF_ERROR;

    size_t dst_row = dst->n_rows;
    size_t need_rows = 0;
    if (tf_size_add(dst_row, 1, &need_rows) != TF_OK) return TF_ERROR;
    if (tf_batch_ensure_capacity(dst, need_rows) != TF_OK) return TF_ERROR;

    for (size_t c = 0; c < left->n_cols; c++) {
        if (tf_batch_copy_cell(dst, dst_row, c, left, left_row, c) != TF_OK)
            return TF_ERROR;
    }
    for (size_t i = 0; i < n_extra; i++) {
        if (tf_batch_copy_compatible_cell(dst, dst_row, left->n_cols + i,
                                          extra, extra_row, extra_cols[i]) != TF_OK)
            return TF_ERROR;
    }
    return tf_batch_expose_row(dst, dst_row);
}

int tf_batch_append_row_with_null_extra(tf_batch *dst,
                                        const tf_batch *left,
                                        size_t left_row,
                                        size_t n_extra) {
    if (!dst || !left || left_row >= left->n_rows) return TF_ERROR;
    size_t needed_cols = 0;
    if (tf_size_add(left->n_cols, n_extra, &needed_cols) != TF_OK || dst->n_cols < needed_cols)
        return TF_ERROR;

    size_t dst_row = dst->n_rows;
    size_t need_rows = 0;
    if (tf_size_add(dst_row, 1, &need_rows) != TF_OK) return TF_ERROR;
    if (tf_batch_ensure_capacity(dst, need_rows) != TF_OK) return TF_ERROR;

    for (size_t c = 0; c < left->n_cols; c++) {
        if (tf_batch_copy_cell(dst, dst_row, c, left, left_row, c) != TF_OK)
            return TF_ERROR;
    }
    for (size_t i = 0; i < n_extra; i++) {
        if (tf_batch_set_null(dst, dst_row, left->n_cols + i) != TF_OK)
            return TF_ERROR;
    }
    return tf_batch_expose_row(dst, dst_row);
}

int tf_batch_col_index(const tf_batch *b, const char *name) {
    for (size_t i = 0; i < b->n_cols; i++) {
        if (b->col_names[i] && strcmp(b->col_names[i], name) == 0)
            return (int)i;
    }
    return -1;
}


/* ---- Audit / side-channel row serialization helpers ---- */

void tf_audit_options_init(tf_audit_options *opts, int default_include_row) {
    if (!opts) return;
    memset(opts, 0, sizeof(*opts));
    opts->include_row = default_include_row ? 1 : 0;
}

static void audit_string_list_free(char **items, size_t n_items) {
    if (!items) return;
    for (size_t i = 0; i < n_items; i++) free(items[i]);
    free(items);
}

void tf_audit_options_free(tf_audit_options *opts) {
    if (!opts) return;
    audit_string_list_free(opts->columns, opts->n_columns);
    audit_string_list_free(opts->redact_columns, opts->n_redact_columns);
    audit_string_list_free(opts->hash_columns, opts->n_hash_columns);
    memset(opts, 0, sizeof(*opts));
}

static int audit_add_string(char ***items, size_t *n_items, const char *value) {
    if (!items || !n_items || !value || !value[0]) return TF_ERROR;
    char *dup = strdup(value);
    if (!dup) return TF_ERROR;
    size_t next_count = 0;
    if (tf_size_add(*n_items, 1, &next_count) != TF_OK) {
        free(dup);
        return TF_ERROR;
    }
    char **next = tf_reallocarray_checked(*items, next_count, sizeof(char *));
    if (!next) {
        free(dup);
        return TF_ERROR;
    }
    *items = next;
    (*items)[*n_items] = dup;
    (*n_items)++;
    return TF_OK;
}

static char *audit_trim(char *s) {
    while (*s == ' ' || *s == '\t' || *s == '\n' || *s == '\r') s++;
    char *end = s + strlen(s);
    while (end > s && (end[-1] == ' ' || end[-1] == '\t' || end[-1] == '\n' || end[-1] == '\r')) end--;
    *end = '\0';
    return s;
}

static int audit_parse_string_list_value(const cJSON *value, char ***items, size_t *n_items,
                                         const char *context, const char *name) {
    if (!value) return TF_OK;
    if (cJSON_IsArray(value)) {
        int n = cJSON_GetArraySize((cJSON *)value);
        for (int i = 0; i < n; i++) {
            cJSON *item = cJSON_GetArrayItem((cJSON *)value, i);
            if (!cJSON_IsString(item) || !item->valuestring[0]) goto invalid;
            if (audit_add_string(items, n_items, item->valuestring) != TF_OK) return TF_ERROR;
        }
        return TF_OK;
    }
    if (cJSON_IsString(value)) {
        char *copy = strdup(value->valuestring ? value->valuestring : "");
        if (!copy) return TF_ERROR;
        char *save = NULL;
        for (char *tok = strtok_r(copy, ",", &save); tok; tok = strtok_r(NULL, ",", &save)) {
            char *trimmed = audit_trim(tok);
            if (trimmed[0] && audit_add_string(items, n_items, trimmed) != TF_OK) {
                free(copy);
                return TF_ERROR;
            }
        }
        free(copy);
        return TF_OK;
    }
invalid:
    {
        char msg[256];
        snprintf(msg, sizeof(msg), "%s: %s must be a string or string array",
                 context ? context : "audit", name ? name : "audit option");
        tf_set_last_error(msg);
    }
    return TF_ERROR;
}

static const cJSON *audit_get_arg(const cJSON *args, const char *snake, const char *camel) {
    const cJSON *item = args && snake ? cJSON_GetObjectItemCaseSensitive(args, snake) : NULL;
    if (!item && args && camel) item = cJSON_GetObjectItemCaseSensitive(args, camel);
    return item;
}

int tf_audit_options_parse(tf_audit_options *opts, const cJSON *args, const char *context) {
    if (!opts) return TF_ERROR;
    if (!args) return TF_OK;

    const cJSON *include = audit_get_arg(args, "audit_include_row", "auditIncludeRow");
    if (include) {
        if (!cJSON_IsBool(include)) {
            char msg[256];
            snprintf(msg, sizeof(msg), "%s: audit_include_row must be true or false", context ? context : "audit");
            tf_set_last_error(msg);
            return TF_ERROR;
        }
        opts->include_row = cJSON_IsTrue(include) ? 1 : 0;
    }

    if (audit_parse_string_list_value(audit_get_arg(args, "audit_columns", "auditColumns"),
                                      &opts->columns, &opts->n_columns, context, "audit_columns") != TF_OK ||
        audit_parse_string_list_value(audit_get_arg(args, "audit_redact", "auditRedact"),
                                      &opts->redact_columns, &opts->n_redact_columns, context, "audit_redact") != TF_OK ||
        audit_parse_string_list_value(audit_get_arg(args, "audit_hash_columns", "auditHashColumns"),
                                      &opts->hash_columns, &opts->n_hash_columns, context, "audit_hash_columns") != TF_OK) {
        return TF_ERROR;
    }

    if (tf_json_get_size_arg(args, "audit_max_bytes", 0, TF_MAX_ERROR_BYTES, &opts->max_bytes, context) < 0 ||
        tf_json_get_size_arg(args, "auditMaxBytes", 0, TF_MAX_ERROR_BYTES, &opts->max_bytes, context) < 0 ||
        tf_json_get_size_arg(args, "audit_max_cell_bytes", 0, TF_MAX_ERROR_BYTES, &opts->max_cell_bytes, context) < 0 ||
        tf_json_get_size_arg(args, "auditMaxCellBytes", 0, TF_MAX_ERROR_BYTES, &opts->max_cell_bytes, context) < 0) {
        return TF_ERROR;
    }
    return TF_OK;
}

static int audit_name_in_list(char **items, size_t n_items, const char *name) {
    if (!name) return 0;
    for (size_t i = 0; i < n_items; i++) {
        if (items[i] && strcmp(items[i], name) == 0) return 1;
    }
    return 0;
}

int tf_audit_column_is_redacted(const tf_audit_options *opts, const char *column) {
    return opts ? audit_name_in_list(opts->redact_columns, opts->n_redact_columns, column) : 0;
}

int tf_audit_column_is_hashed(const tf_audit_options *opts, const char *column) {
    return opts ? audit_name_in_list(opts->hash_columns, opts->n_hash_columns, column) : 0;
}

int tf_audit_hash_string(const char *value, char *out, size_t out_size) {
    if (!out || out_size < 25) return TF_ERROR;
    uint64_t h = UINT64_C(1469598103934665603);
    const unsigned char *p = (const unsigned char *)(value ? value : "");
    while (*p) {
        h ^= (uint64_t)*p++;
        h *= UINT64_C(1099511628211);
    }
    snprintf(out, out_size, "fnv1a64:%016llx", (unsigned long long)h);
    return TF_OK;
}

const char *tf_audit_format_string_for_column(const tf_audit_options *opts, const char *column,
                                              const char *value, char *buf, size_t buf_size) {
    const char *src = value ? value : "";
    if (!opts || !buf || buf_size == 0) return src;
    if (tf_audit_column_is_redacted(opts, column)) {
        snprintf(buf, buf_size, "[REDACTED]");
        return buf;
    }
    if (tf_audit_column_is_hashed(opts, column)) {
        if (tf_audit_hash_string(src, buf, buf_size) == TF_OK) return buf;
        return "[HASHED]";
    }
    if (opts->max_cell_bytes > 0 && strlen(src) > opts->max_cell_bytes) {
        size_t n = opts->max_cell_bytes;
        if (n + 4 > buf_size) n = buf_size > 4 ? buf_size - 4 : 0;
        if (n > 0) memcpy(buf, src, n);
        snprintf(buf + n, buf_size - n, "...");
        return buf;
    }
    return src;
}

cJSON *tf_audit_string_to_json_for_column(const tf_audit_options *opts, const char *column,
                                          const char *value) {
    char *safe = tf_audit_format_string_dup_for_column(opts, column, value);
    if (!safe) return NULL;
    cJSON *item = cJSON_CreateString(safe);
    free(safe);
    return item;
}

char *tf_audit_format_string_dup_for_column(const tf_audit_options *opts,
                                            const char *column,
                                            const char *value) {
    const char *src = value ? value : "";
    if (!opts) return tf_strdup_checked(src);
    if (tf_audit_column_is_redacted(opts, column)) return tf_strdup_checked("[REDACTED]");
    if (tf_audit_column_is_hashed(opts, column)) {
        char hash[32];
        if (tf_audit_hash_string(src, hash, sizeof(hash)) != TF_OK) return tf_strdup_checked("[HASHED]");
        return tf_strdup_checked(hash);
    }
    if (opts->max_cell_bytes > 0 && strlen(src) > opts->max_cell_bytes) {
        size_t payload_len = opts->max_cell_bytes;
        size_t with_ellipsis = 0;
        size_t alloc_len = 0;
        if (tf_size_add(payload_len, 3, &with_ellipsis) != TF_OK ||
            tf_size_add(with_ellipsis, 1, &alloc_len) != TF_OK) {
            return NULL;
        }
        char *out = tf_mallocarray_checked(alloc_len, sizeof(char));
        if (!out) return NULL;
        if (payload_len > 0) memcpy(out, src, payload_len);
        memcpy(out + payload_len, "...", 3);
        out[with_ellipsis] = '\0';
        return out;
    }
    return tf_strdup_checked(src);
}

int tf_json_add_audit_string(cJSON *obj, const char *name,
                             const tf_audit_options *opts,
                             const char *column, const char *value) {
    cJSON *item = tf_audit_string_to_json_for_column(opts, column, value);
    if (!item) return TF_ERROR;
    return tf_json_add_item(obj, name, item);
}

static cJSON *audit_string_json(const tf_audit_options *opts, const char *column, const char *value) {
    return tf_audit_string_to_json_for_column(opts, column, value);
}

cJSON *tf_audit_cell_to_json(const tf_batch *b, size_t row, size_t col, const tf_audit_options *opts) {
    const char *name = b->col_names[col] ? b->col_names[col] : "";
    if (tf_batch_is_null(b, row, col)) return cJSON_CreateNull();
    if (tf_audit_column_is_redacted(opts, name) || tf_audit_column_is_hashed(opts, name)) {
        char raw[128];
        const char *text = NULL;
        if (tf_batch_format_cell_as_string(b, row, col, TF_CELL_STRING_NUMERIC_TIME,
                                           raw, sizeof(raw), &text) != TF_OK)
            return NULL;
        return audit_string_json(opts, name, text ? text : "");
    }
    switch (b->col_types[col]) {
        case TF_TYPE_BOOL: return cJSON_CreateBool(tf_batch_get_bool(b, row, col));
        case TF_TYPE_INT64: {
            int64_t value = tf_batch_get_int64(b, row, col);
            /* JSON consumers cannot recover int64 values rounded to double. */
            if (value >= -9007199254740991LL && value <= 9007199254740991LL)
                return cJSON_CreateNumber((double)value);
            char raw[32];
            const char *text = NULL;
            if (tf_batch_format_cell_as_string(b, row, col, TF_CELL_STRING_ROUNDTRIP,
                                               raw, sizeof(raw), &text) != TF_OK) return NULL;
            return audit_string_json(opts, name, text);
        }
        case TF_TYPE_FLOAT64: return cJSON_CreateNumber(tf_batch_get_float64(b, row, col));
        case TF_TYPE_STRING: return audit_string_json(opts, name, tf_batch_get_string(b, row, col));
        case TF_TYPE_DATE:
        case TF_TYPE_TIMESTAMP: {
            /* Side-channel rows use the encoder's date representation, not
             * storage units that lose their meaning once type metadata is gone. */
            char raw[40];
            const char *text = NULL;
            if (tf_batch_format_cell_as_string(b, row, col, TF_CELL_STRING_ROUNDTRIP,
                                               raw, sizeof(raw), &text) != TF_OK) return NULL;
            return audit_string_json(opts, name, text);
        }
        default: return cJSON_CreateNull();
    }
}

cJSON *tf_audit_row_to_json(const tf_batch *b, size_t row, const tf_audit_options *opts) {
    if (!b || row >= b->n_rows) return NULL;
    if (opts && !opts->include_row) return NULL;
    cJSON *obj = cJSON_CreateObject();
    if (!obj) return NULL;
    for (size_t c = 0; c < b->n_cols; c++) {
        const char *name = b->col_names[c] ? b->col_names[c] : "";
        if (opts && opts->n_columns > 0 && !audit_name_in_list(opts->columns, opts->n_columns, name)) continue;
        cJSON *value = tf_audit_cell_to_json(b, row, c, opts);
        if (!value || tf_json_add_item(obj, name, value) != TF_OK) {
            cJSON_Delete(obj);
            return NULL;
        }
    }
    if (opts && opts->max_bytes > 0) {
        char *printed = cJSON_PrintUnformatted(obj);
        if (!printed) { cJSON_Delete(obj); return NULL; }
        size_t n = strlen(printed);
        free(printed);
        if (n > opts->max_bytes) {
            cJSON_Delete(obj);
            obj = cJSON_CreateObject();
            if (!obj) return NULL;
            if (tf_json_add_bool(obj, "_audit_truncated", 1) != TF_OK ||
                tf_json_add_number(obj, "max_bytes", (double)opts->max_bytes) != TF_OK) {
                cJSON_Delete(obj);
                return NULL;
            }
        }
    }
    return obj;
}

void tf_batch_free(tf_batch *b) {
    if (!b) return;
    if (b->reusable) {
        for (size_t c = 0; c < b->n_cols; c++) release_strings(b, c);
    }
    tf_arena_free(b->arena);
}

void tf_batch_array_free_items(tf_batch **batches, size_t n_batches) {
    if (!batches) return;
    for (size_t i = 0; i < n_batches; i++) {
        if (batches[i]) tf_batch_free(batches[i]);
    }
}

void tf_batch_array_free(tf_batch **batches, size_t n_batches) {
    tf_batch_array_free_items(batches, n_batches);
    free(batches);
}
