/*
 * op_normalize.c — Min-max or z-score normalization.
 * Aggregate op: buffers all rows, computes stats, then emits normalized.
 *
 * Config: {"columns": ["price", "score"], "method": "minmax"}
 */

#include "internal.h"
#include "op_options.h"
#include "moments.h"
#include "exact_sum.h"
#include "cJSON.h"
#include <stdlib.h>
#include <string.h>
#include <stdio.h>
#include <math.h>

typedef enum {
    NORM_MINMAX,
    NORM_ZSCORE
} norm_method;

typedef struct {
    int     col_idx;
    int     missing_null;
    int     ignored;
    int     type_null;
    size_t  count;
    tf_point min, max;
    tf_moments moments;
    double mean, residual, divisor;
    int exponent;
} col_stats;

typedef struct {
    char       **columns;
    size_t       n_columns;
    norm_method  method;
    tf_missing_policy missing;
    tf_type_policy on_type_error;
    col_stats   *stats;
    tf_exact_sum *sums;
    tf_retained_rows rows;
    size_t       audit_limit;
    size_t       audit_emitted;
    int          audit;
    tf_audit_options audit_opts;
} normalize_state;

static int parse_method(const char *s, norm_method *out) {
    if (!s || strcmp(s, "minmax") == 0) { *out = NORM_MINMAX; return TF_OK; }
    if (strcmp(s, "zscore") == 0) { *out = NORM_ZSCORE; return TF_OK; }
    tf_set_last_error("normalize: method must be minmax or zscore");
    return TF_ERROR;
}

static const char *method_name(norm_method method) {
    return method == NORM_ZSCORE ? "zscore" : "minmax";
}

static int normalize_set_col_error(normalize_state *st, const tf_batch *in, size_t i) {
    if (st->stats[i].col_idx < 0) {
        char msg[256];
        snprintf(msg, sizeof(msg), "normalize: column '%s' not found", st->columns[i]);
        tf_set_last_error(msg);
        return TF_ERROR;
    }
    if (!tf_type_numeric_or_null(in->col_types[st->stats[i].col_idx])) {
        char msg[256];
        snprintf(msg, sizeof(msg), "normalize: column '%s' must be numeric", st->columns[i]);
        tf_set_last_error(msg);
        return TF_ERROR;
    }
    return TF_OK;
}

static bool point_less(tf_point a, tf_point b) {
    return a.value < b.value || (a.value == b.value && a.low < b.low);
}

static void normalize_prepare(norm_method method, col_stats *cs, const tf_exact_sum *sum) {
    if (sum && cs->count) cs->mean = tf_exact_mean(sum, cs->count, 0, 0, 0);
    if (method == NORM_MINMAX) {
        cs->divisor = tf_point_delta(cs->max, cs->min, 0);
        if (!isfinite(cs->divisor)) {
            cs->exponent = 1;
            cs->divisor = tf_point_delta(cs->max, cs->min, 1);
        }
    } else if (cs->count > 1) {
        cs->exponent = cs->moments.exponent;
        cs->divisor = sqrt(cs->moments.m2 / (double)(cs->count - 1));
        /* Adjacent doubles can straddle a mean that rounds to either one.
         * Compute the remainder in the same units as the standard deviation. */
        cs->residual = tf_exact_mean(sum, cs->count, -cs->mean, cs->count, cs->exponent);
    }
}

static double normalize_compute(norm_method method, const col_stats *cs, tf_point x) {
    if (!(cs->divisor > 0)) return 0;
    if (method == NORM_MINMAX)
        return tf_point_delta(x, cs->min, cs->exponent) / cs->divisor;
    double offset = tf_point_delta(x, (tf_point){cs->mean, 0}, cs->exponent);
    return (offset - cs->residual) / cs->divisor;
}

static int normalize_add_audit_number(cJSON *obj, const char *key,
                                      const tf_audit_options *opts,
                                      const char *column, double value) {
    if (opts && (tf_audit_column_is_redacted(opts, column) || tf_audit_column_is_hashed(opts, column))) {
        char raw[128];
        if (tf_format_float64(raw, sizeof(raw), value) != TF_OK) return TF_ERROR;
        return tf_json_add_audit_string(obj, key, opts, column, raw);
    }
    return tf_json_add_number(obj, key, value);
}

static tf_point get_numeric(const tf_batch *b, size_t r, int ci) {
    if (b->col_types[ci] == TF_TYPE_INT64) {
        int64_t v = tf_batch_get_int64(b, r, ci);
        return (tf_point){(double)v, tf_integer_roundoff(v)};
    }
    return (tf_point){tf_batch_get_float64(b, r, ci), 0};
}

static int emit_normalize_audit(normalize_state *st, const tf_batch *before_b,
                                const tf_batch *after_b, size_t before_row,
                                size_t after_row, size_t col, size_t row_no,
                                const col_stats *cs, tf_side_channels *side) {
    if (!st->audit || st->audit_emitted >= st->audit_limit || !side || !side->stats) return TF_OK;
    cJSON *obj = cJSON_CreateObject();
    if (!obj) return TF_ERROR;
    int rc = TF_ERROR;
    if (tf_json_add_string(obj, "type", "audit") != TF_OK ||
        tf_json_add_string(obj, "op", "normalize") != TF_OK ||
        tf_json_add_string(obj, "event", "value_changed") != TF_OK ||
        tf_json_add_string(obj, "reason",
                           st->method == NORM_ZSCORE ? "normalize_zscore" : "normalize_minmax") != TF_OK ||
        tf_json_add_string(obj, "channel", "audit") != TF_OK) {
        goto done;
    }
    const char *column_name = after_b->col_names[col] ? after_b->col_names[col] : "";
    if (tf_json_add_string(obj, "column", column_name) != TF_OK ||
        tf_json_add_string(obj, "method", method_name(st->method)) != TF_OK ||
        tf_json_add_number(obj, "row", (double)row_no) != TF_OK) {
        goto done;
    }
    cJSON *before = tf_audit_cell_to_json(before_b, before_row, col, &st->audit_opts);
    if (!before || tf_json_add_item(obj, "before", before) != TF_OK) goto done;
    cJSON *after = tf_audit_cell_to_json(after_b, after_row, col, &st->audit_opts);
    if (!after || tf_json_add_item(obj, "after", after) != TF_OK) goto done;
    if (tf_json_add_number(obj, "count", (double)cs->count) != TF_OK) goto done;
    const tf_moments *m = &cs->moments;
    double stddev = cs->count > 1 ? scalbn(sqrt(m->m2 / (cs->count - 1)), m->exponent) : 0;
    if (normalize_add_audit_number(obj, "min", &st->audit_opts, column_name, cs->min.value) != TF_OK ||
        normalize_add_audit_number(obj, "max", &st->audit_opts, column_name, cs->max.value) != TF_OK ||
        normalize_add_audit_number(obj, "mean", &st->audit_opts, column_name, cs->mean) != TF_OK ||
        normalize_add_audit_number(obj, "stddev", &st->audit_opts, column_name, stddev) != TF_OK) {
        goto done;
    }
    cJSON *row_obj = tf_audit_row_to_json(after_b, after_row, &st->audit_opts);
    if (row_obj) {
        if (tf_json_add_item(obj, "data", row_obj) != TF_OK) goto done;
    } else if (st->audit_opts.include_row) {
        goto done;
    }
    rc = tf_buffer_write_json_line(side->stats, obj);
done:
    cJSON_Delete(obj);
    if (rc == TF_OK) st->audit_emitted++;
    return rc;
}

static int normalize_resolve_columns(normalize_state *st, const tf_batch *in) {
    for (size_t i = 0; i < st->n_columns; i++) {
        col_stats *cs = &st->stats[i];
        cs->col_idx = tf_batch_col_index(in, st->columns[i]);
        if (cs->col_idx < 0) {
            if (st->missing == TF_NUM_MISSING_ERROR) return normalize_set_col_error(st, in, i);
            if (st->missing == TF_NUM_MISSING_IGNORE) cs->ignored = 1;
            else cs->missing_null = 1;
            continue;
        }
        if (!tf_type_numeric_or_null(in->col_types[cs->col_idx])) {
            if (st->on_type_error == TF_NUM_TYPE_FAIL) return normalize_set_col_error(st, in, i);
            cs->type_null = 1;
        }
    }
    return TF_OK;
}

static int normalize_process(tf_step *self, tf_batch *in, tf_batch **out,
                             tf_side_channels *side) {
    (void)side;
    normalize_state *st = self->state;
    *out = NULL;

    if (tf_retain_rows(&st->rows, in, 0, in->n_rows) != TF_OK) return TF_ERROR;
    if (normalize_resolve_columns(st, in) != TF_OK) return TF_ERROR;

    for (size_t r = 0; r < in->n_rows; r++) {
        for (size_t i = 0; i < st->n_columns; i++) {
            col_stats *cs = &st->stats[i];
            int ci = cs->col_idx;
            if (cs->ignored || cs->missing_null || cs->type_null || ci < 0 || tf_batch_is_null(in, r, (size_t)ci)) continue;

            tf_point x = get_numeric(in, r, ci);
            ++cs->count;
            if (st->sums) {
                tf_exact_sum_add(&st->sums[i], x.value, 0, false, 0);
                if (x.low) tf_exact_sum_add(&st->sums[i], x.low, 0, false, 0);
                tf_moments_push(&cs->moments, cs->count, x, false);
            }
            if (st->method == NORM_MINMAX || st->audit) {
                if (cs->count == 1 || point_less(x, cs->min)) cs->min = x;
                if (cs->count == 1 || point_less(cs->max, x)) cs->max = x;
            }
        }
    }

    return TF_OK;
}

static size_t normalize_missing_null_count(const normalize_state *st) {
    size_t n = 0;
    for (size_t i = 0; i < st->n_columns; i++) {
        if (st->stats[i].missing_null) n++;
    }
    return n;
}

static int normalize_is_output_norm_col(const normalize_state *st, size_t col) {
    for (size_t i = 0; i < st->n_columns; i++) {
        const col_stats *cs = &st->stats[i];
        if (cs->col_idx == (int)col && !cs->ignored) return 1;
    }
    return 0;
}

static int normalize_flush(tf_step *self, tf_batch **out, tf_side_channels *side) {
    normalize_state *st = self->state;
    *out = NULL;

    if (st->rows.n_rows == 0) return TF_OK;

    const tf_batch *schema = st->rows.blocks[st->rows.n_blocks - 1];
    size_t extra_cols = normalize_missing_null_count(st);
    size_t out_cols = 0;
    if (tf_size_add(schema->n_cols, extra_cols, &out_cols) != TF_OK) return TF_ERROR;
    tf_batch *ob = tf_batch_create(out_cols, st->rows.n_rows);
    if (!ob) return TF_ERROR;
    for (size_t c = 0; c < schema->n_cols; c++) {
        tf_type type = schema->col_types[c];
        if (normalize_is_output_norm_col(st, c)) type = TF_TYPE_FLOAT64;
        if (tf_batch_set_schema(ob, c, schema->col_names[c], type) != TF_OK) {
            tf_batch_free(ob);
            return TF_ERROR;
        }
    }
    size_t extra = 0;
    for (size_t i = 0; i < st->n_columns; i++) {
        normalize_prepare(st->method, &st->stats[i], st->sums ? &st->sums[i] : NULL);
        if (!st->stats[i].missing_null) continue;
        if (tf_batch_set_schema(ob, schema->n_cols + extra, st->columns[i], TF_TYPE_FLOAT64) != TF_OK) {
            tf_batch_free(ob);
            return TF_ERROR;
        }
        extra++;
    }

    size_t block = 0, offset = 0;
    for (size_t r = 0; r < st->rows.n_rows; r++) {
        while (r - offset == st->rows.blocks[block]->n_rows)
            offset += st->rows.blocks[block++]->n_rows;
        const tf_batch *rb = st->rows.blocks[block];
        size_t row = r - offset;
        for (size_t c = 0; c < schema->n_cols; c++) {
            if (normalize_is_output_norm_col(st, c)) continue;
            if (tf_batch_copy_retained_cell(ob, r, rb, row, c) != TF_OK) {
                tf_batch_free(ob);
                return TF_ERROR;
            }
        }

        for (size_t i = 0; i < st->n_columns; i++) {
            col_stats *cs = &st->stats[i];
            int ci = cs->col_idx;
            if (cs->ignored || cs->missing_null || ci < 0) continue;
            if (cs->type_null) {
                if (tf_batch_set_null(ob, r, (size_t)ci) != TF_OK) {
                    tf_batch_free(ob);
                    return TF_ERROR;
                }
                continue;
            }
            if (tf_batch_is_null(rb, row, (size_t)ci)) continue;

            double norm = normalize_compute(st->method, cs, get_numeric(rb, row, ci));
            if (tf_batch_set_float64(ob, r, (size_t)ci, norm) != TF_OK) {
                tf_batch_free(ob);
                return TF_ERROR;
            }
        }
        if (tf_batch_expose_row(ob, r) != TF_OK) {
            tf_batch_free(ob);
            return TF_ERROR;
        }

        if (st->audit && st->audit_emitted < st->audit_limit) {
            for (size_t i = 0; i < st->n_columns; i++) {
                col_stats *cs = &st->stats[i];
                int ci = cs->col_idx;
                if (cs->ignored || cs->missing_null || cs->type_null || ci < 0 || tf_batch_is_null(rb, row, (size_t)ci)) continue;

                double val = get_numeric(rb, row, ci).value;
                double norm = tf_batch_get_float64(ob, r, (size_t)ci);
                if (val == norm) continue;
                if (emit_normalize_audit(st, rb, ob, row, r, (size_t)ci, r + 1, cs, side) != TF_OK) {
                    tf_batch_free(ob);
                    return TF_ERROR;
                }
            }
        }
    }

    tf_retained_clear(&st->rows);
    *out = ob;
    return TF_OK;
}

static void normalize_state_free(normalize_state *st) {
    if (!st) return;
    tf_audit_options_free(&st->audit_opts);
    if (st->columns) {
        for (size_t i = 0; i < st->n_columns; i++)
            free(st->columns[i]);
    }
    free(st->columns);
    free(st->stats);
    free(st->sums);
    tf_retained_clear(&st->rows);
    free(st);
}

static void normalize_destroy(tf_step *self) {
    if (self) normalize_state_free(self->state);
    free(self);
}

tf_step *tf_normalize_create(const cJSON *args) {
    if (!args) return NULL;
    cJSON *cols_j = cJSON_GetObjectItemCaseSensitive(args, "columns");
    if (!cols_j || !cJSON_IsArray(cols_j)) {
        tf_set_last_error("normalize: columns are required");
        return NULL;
    }

    int n = cJSON_GetArraySize(cols_j);
    if (n == 0) {
        tf_set_last_error("normalize: columns are required");
        return NULL;
    }

    normalize_state *st = calloc(1, sizeof(normalize_state));
    if (!st) return NULL;
    tf_audit_options_init(&st->audit_opts, 1);

    st->audit_limit = 1000;
    st->n_columns = (size_t)n;
    st->columns = tf_callocarray_checked((size_t)n, sizeof(char *));
    st->stats = tf_callocarray_checked((size_t)n, sizeof(col_stats));
    if (!st->columns || !st->stats) { normalize_state_free(st); return NULL; }
    for (int i = 0; i < n; i++) {
        cJSON *item = cJSON_GetArrayItem(cols_j, i);
        if (!cJSON_IsString(item) || !item->valuestring[0]) {
            tf_set_last_error("normalize: columns must be non-empty strings");
            normalize_state_free(st);
            return NULL;
        }
        st->columns[i] = strdup(item->valuestring);
        if (!st->columns[i]) { normalize_state_free(st); return NULL; }
        st->stats[i].col_idx = -1;
    }

    cJSON *method_j = cJSON_GetObjectItemCaseSensitive(args, "method");
    if (method_j && !cJSON_IsString(method_j)) {
        tf_set_last_error("normalize: method must be minmax or zscore");
        normalize_state_free(st);
        return NULL;
    }
    if (parse_method(cJSON_IsString(method_j) ? method_j->valuestring : NULL, &st->method) != TF_OK ||
        tf_numeric_options(args, "normalize", &st->missing, &st->on_type_error) != TF_OK) {
        normalize_state_free(st);
        return NULL;
    }

    cJSON *audit_j = cJSON_GetObjectItemCaseSensitive(args, "audit");
    st->audit = cJSON_IsTrue(audit_j) ? 1 : 0;
    cJSON *audit_limit_j = cJSON_GetObjectItemCaseSensitive(args, "audit_limit");
    if (!audit_limit_j) audit_limit_j = cJSON_GetObjectItemCaseSensitive(args, "auditLimit");
    if (audit_limit_j) {
        size_t parsed_limit = 0;
        if (tf_json_get_size_arg_any(args, "audit_limit", "auditLimit",
                                     1, TF_MAX_AUDIT_RECORDS,
                                     &parsed_limit, "normalize") < 0) {
            normalize_state_free(st);
            return NULL;
        }
        st->audit_limit = parsed_limit;
    }

    if (tf_audit_options_parse(&st->audit_opts, args, "normalize") != TF_OK) {
        normalize_state_free(st);
        return NULL;
    }

    if (st->method == NORM_ZSCORE || st->audit) {
        st->sums = tf_callocarray_checked(st->n_columns, sizeof(*st->sums));
        if (!st->sums) { normalize_state_free(st); return NULL; }
    }

    tf_step *step = calloc(1, sizeof(tf_step));
    if (!step) { normalize_state_free(st); return NULL; }
    step->process = normalize_process;
    step->flush = normalize_flush;
    step->destroy = normalize_destroy;
    step->state = st;
    return step;
}
