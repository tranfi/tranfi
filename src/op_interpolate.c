/*
 * op_interpolate.c — Fill null values via interpolation.
 * Methods: forward, backward, linear.
 *
 * For backward/linear: buffers rows with null target values and emits
 * them when the next non-null value arrives.
 *
 * Config: {"column": "price", "method": "linear"}
 */

#include "internal.h"
#include "op_options.h"
#include "cJSON.h"
#include <stdlib.h>
#include <string.h>
#include <stdio.h>

typedef enum {
    INTERP_FORWARD,
    INTERP_BACKWARD,
    INTERP_LINEAR
} interp_method;

typedef struct {
    tf_type type;
    tf_cell_value value;
} interp_value;

typedef struct {
    char          *column;
    interp_method  method;
    interp_value   last;
    int            promoted;
    tf_missing_policy missing;
    tf_type_policy on_type_error;
    /* Pending null rows (for backward/linear) */
    tf_retained_rows pending;
    size_t target_col;
} interpolate_state;

static int parse_method(const char *s, interp_method *out) {
    if (!s) { *out = INTERP_LINEAR; return TF_OK; }
    if (strcmp(s, "forward") == 0) { *out = INTERP_FORWARD; return TF_OK; }
    if (strcmp(s, "backward") == 0) { *out = INTERP_BACKWARD; return TF_OK; }
    if (strcmp(s, "linear") == 0) { *out = INTERP_LINEAR; return TF_OK; }
    return TF_ERROR;
}

static interp_value read_number(const tf_batch *b, size_t r, size_t c) {
    interp_value v = {.type = b->col_types[c]};
    if (v.type == TF_TYPE_INT64) v.value.i64 = tf_batch_get_int64(b, r, c);
    else v.value.f64 = tf_batch_get_float64(b, r, c);
    return v;
}

static int as_double(interp_value v, const char *name, double *out) {
    if (v.type == TF_TYPE_INT64 && !tf_int64_is_exact_float(v.value.i64))
        return tf_retained_type_error(name, v.type, TF_TYPE_FLOAT64, 0);
    *out = v.type == TF_TYPE_INT64 ? (double)v.value.i64 : v.value.f64;
    return TF_OK;
}

static int write_number(tf_batch *b, size_t r, size_t c, interp_value v) {
    if (v.type == TF_TYPE_NULL) return tf_batch_set_null(b, r, c);
    if (v.type == b->col_types[c])
        return tf_batch_set_cell_value(b, r, c, v.type, 0, &v.value);
    double x = 0;
    if (as_double(v, b->col_names[c], &x) != TF_OK) return TF_ERROR;
    return tf_batch_set_float64(b, r, c, x);
}

static void interpolate_set_col_error(const char *column, const char *suffix) {
    char msg[512];
    snprintf(msg, sizeof(msg), "interpolate: column '%s' %s", column ? column : "", suffix);
    tf_set_last_error(msg);
}

/* Copy payload using the latest types. The target is written separately
 * because a fractional result can promote an integer column mid-batch. */
static int emit_row(tf_batch *out, const tf_batch *in, size_t r, size_t col,
                    interp_value v) {
    size_t dst = out->n_rows;
    for (size_t c = 0; c < in->n_cols; c++) {
        if (c != col && tf_batch_copy_retained_cell(out, dst, in, r, c) != TF_OK)
            return TF_ERROR;
    }
    if (write_number(out, dst, col, v) != TF_OK) return TF_ERROR;
    return tf_batch_expose_row(out, dst);
}

static int flush_pending(interpolate_state *st, tf_batch *out, size_t col,
                         interp_value end, int interpolate) {
    double a = 0, b = 0;
    if (interpolate && (as_double(st->last, st->column, &a) != TF_OK ||
                        as_double(end, st->column, &b) != TF_OK)) return TF_ERROR;

    size_t block = 0, offset = 0;
    for (size_t i = 0; i < st->pending.n_rows; i++) {
        if (i - offset == st->pending.blocks[block]->n_rows)
            offset += st->pending.blocks[block++]->n_rows;
        const tf_batch *batch = st->pending.blocks[block];
        if (st->target_col != col || batch->n_cols != out->n_cols) {
            tf_set_last_error("interpolate: columns changed while retaining rows");
            return TF_ERROR;
        }
        interp_value v = end;
        if (interpolate) {
            double t = (double)(i + 1) / (double)(st->pending.n_rows + 1);
            /* Opposite signs can overflow b - a even with finite endpoints. */
            double x = (a < 0) != (b < 0) ? (1 - t) * a + t * b : a + t * (b - a);
            if (out->col_types[col] == TF_TYPE_INT64 && tf_float64_is_int64(x)) {
                v.type = TF_TYPE_INT64;
                v.value.i64 = (int64_t)x;
            } else {
                if (tf_batch_reconcile_column(out, col, TF_TYPE_FLOAT64, 0) != TF_OK)
                    return TF_ERROR;
                st->promoted = 1;
                v.type = TF_TYPE_FLOAT64;
                v.value.f64 = x;
            }
        }
        if (emit_row(out, batch, i - offset, col, v) != TF_OK) return TF_ERROR;
    }
    tf_retained_clear(&st->pending);
    return TF_OK;
}

static tf_batch *interpolate_output(const interpolate_state *st, const tf_batch *in,
                                    int ci, size_t capacity) {
    tf_batch *ob = tf_batch_create(in->n_cols + (ci < 0), capacity);
    if (!ob) return NULL;
    if (tf_batch_clone_schema(ob, in) != TF_OK) goto fail;
    if (ci < 0) {
        if (tf_batch_set_schema(ob, in->n_cols, st->column, TF_TYPE_FLOAT64) != TF_OK)
            goto fail;
    } else if (st->promoted && in->col_types[ci] == TF_TYPE_INT64 &&
               tf_batch_reconcile_column(ob, ci, TF_TYPE_FLOAT64, 0) != TF_OK) goto fail;
    return ob;
fail:
    tf_batch_free(ob);
    return NULL;
}

static int interpolate_process(tf_step *self, tf_batch *in, tf_batch **out,
                               tf_side_channels *side) {
    (void)side;
    interpolate_state *st = self->state;
    *out = NULL;
    int ci = tf_batch_col_index(in, st->column);
    if (ci < 0) {
        if (st->missing == TF_NUM_MISSING_ERROR) {
            interpolate_set_col_error(st->column, "not found");
            return TF_ERROR;
        }
        if (st->missing == TF_NUM_MISSING_IGNORE) return tf_batch_clone(in, out);
    } else if (!tf_type_numeric_or_null(in->col_types[ci]) &&
               st->on_type_error == TF_NUM_TYPE_FAIL) {
        interpolate_set_col_error(st->column, "must be numeric");
        return TF_ERROR;
    }
    int force_null = ci < 0 || !tf_type_numeric_or_null(in->col_types[ci]);
    size_t col = ci < 0 ? in->n_cols : (size_t)ci;
    /* A batch entirely inside a gap emits nothing. Don't allocate an
     * ever larger output for each chunk while waiting for the endpoint. */
    if (!force_null && st->method != INTERP_FORWARD && in->n_rows) {
        size_t r = 0;
        while (r < in->n_rows && tf_batch_is_null(in, r, col)) ++r;
        if (r == in->n_rows) {
            st->target_col = col;
            return tf_retain_rows(&st->pending, in, 0, r);
        }
    }
    size_t capacity;
    if (tf_size_add(st->pending.n_rows, in->n_rows, &capacity) != TF_OK) return TF_ERROR;
    tf_batch *ob = interpolate_output(st, in, ci, capacity);
    if (!ob) return TF_ERROR;

    /* An invalid batch breaks a numeric run. Drain older gaps first. */
    if (force_null) {
        st->last.type = TF_TYPE_NULL;
        if (flush_pending(st, ob, col, st->last, 0) != TF_OK) goto fail;
    }
    for (size_t r = 0; r < in->n_rows; r++) {
        if (force_null || tf_batch_is_null(in, r, col)) {
            if (force_null || st->method == INTERP_FORWARD) {
                if (emit_row(ob, in, r, col, st->last) != TF_OK) goto fail;
            } else {
                size_t first = r;
                while (r + 1 < in->n_rows && tf_batch_is_null(in, r + 1, col)) ++r;
                if (tf_retain_rows(&st->pending, in, first, r - first + 1) != TF_OK)
                    goto fail;
                st->target_col = col;
            }
            continue;
        }

        interp_value v = read_number(in, r, col);
        int linear = st->method == INTERP_LINEAR && st->last.type != TF_TYPE_NULL;
        if (st->pending.n_rows && flush_pending(st, ob, col, v, linear) != TF_OK) goto fail;
        if (emit_row(ob, in, r, col, v) != TF_OK) goto fail;
        st->last = v;
    }
    if (ob->n_rows) *out = ob;
    else tf_batch_free(ob);
    return TF_OK;
fail:
    tf_batch_free(ob);
    return TF_ERROR;
}

static int interpolate_flush(tf_step *self, tf_batch **out, tf_side_channels *side) {
    (void)side;
    interpolate_state *st = self->state;
    *out = NULL;
    if (!st->pending.n_rows) return TF_OK;
    /* The final buffered row carries the most recent payload schema. */
    tf_batch *last = st->pending.blocks[st->pending.n_blocks - 1];
    tf_batch *ob = interpolate_output(st, last, (int)st->target_col, st->pending.n_rows);
    if (!ob) return TF_ERROR;
    if (flush_pending(st, ob, st->target_col, st->last, 0) != TF_OK) {
        tf_batch_free(ob);
        return TF_ERROR;
    }
    *out = ob;
    return TF_OK;
}

static void interpolate_destroy(tf_step *self) {
    interpolate_state *st = self->state;
    if (st) {
        tf_retained_clear(&st->pending);
        free(st->column);
        free(st);
    }
    free(self);
}

tf_step *tf_interpolate_create(const cJSON *args) {
    if (!args) return NULL;
    cJSON *col_j = cJSON_GetObjectItemCaseSensitive(args, "column");
    if (!cJSON_IsString(col_j) || !col_j->valuestring[0]) {
        tf_set_last_error("interpolate: column is required");
        return NULL;
    }

    interpolate_state *st = calloc(1, sizeof(interpolate_state));
    if (!st) return NULL;
    st->column = strdup(col_j->valuestring);
    if (!st->column) { free(st); return NULL; }

    cJSON *method_j = cJSON_GetObjectItemCaseSensitive(args, "method");
    if (parse_method(cJSON_IsString(method_j) ? method_j->valuestring : NULL, &st->method) != TF_OK) {
        tf_set_last_error("interpolate: method must be forward, backward, or linear");
        free(st->column);
        free(st);
        return NULL;
    }
    if (tf_numeric_options(args, "interpolate", &st->missing, &st->on_type_error) != TF_OK) {
        free(st->column);
        free(st);
        return NULL;
    }

    tf_step *step = calloc(1, sizeof(tf_step));
    if (!step) { free(st->column); free(st); return NULL; }
    step->process = interpolate_process;
    step->flush = interpolate_flush;
    step->destroy = interpolate_destroy;
    step->state = st;
    return step;
}
