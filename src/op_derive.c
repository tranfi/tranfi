/*
 * op_derive.c — Add computed columns using arithmetic expressions.
 *
 * Config: {"columns": [{"name": "total", "expr": "col(price)*col(qty)"}]}
 * For each row, evaluates each expression and appends the result as a new column.
 */

#include "internal.h"
#include "cJSON.h"
#include <stdlib.h>
#include <string.h>

typedef struct {
    char    *name;
    tf_expr *expr;
    tf_type  type;
} derive_col;

typedef struct {
    derive_col *cols;
    size_t      n_cols;
} derive_state;

/* A null gives no type information. Conditional expressions and a widening
 * input can still introduce a fractional value after an integer prefix. */
static int set_derived_value(derive_col *col, tf_batch *ob, size_t r, size_t c,
                             const tf_eval_result *val) {
    if (val->type == TF_TYPE_NULL) return tf_batch_set_null(ob, r, c);
    if (col->type == TF_TYPE_FLOAT64 && val->type == TF_TYPE_INT64) {
        if (!tf_int64_is_exact_float(val->i))
            return tf_retained_type_error(col->name, val->type, col->type, 0);
        return tf_batch_set_float64(ob, r, c, (double)val->i);
    }
    if (col->type != val->type) {
        if (tf_batch_reconcile_column(ob, c, val->type, 0) != TF_OK) return TF_ERROR;
        col->type = val->type;
    }
    switch (val->type) {
        case TF_TYPE_INT64: return tf_batch_set_int64(ob, r, c, val->i);
        case TF_TYPE_FLOAT64: return tf_batch_set_float64(ob, r, c, val->f);
        case TF_TYPE_STRING: return tf_batch_set_string(ob, r, c, val->s);
        case TF_TYPE_BOOL: return tf_batch_set_bool(ob, r, c, val->b);
        case TF_TYPE_DATE: return tf_batch_set_date(ob, r, c, val->date);
        case TF_TYPE_TIMESTAMP: return tf_batch_set_timestamp(ob, r, c, val->i);
        default: return TF_ERROR;
    }
}

static int derive_process(tf_step *self, tf_batch *in, tf_batch **out,
                          tf_side_channels *side) {
    (void)side;
    derive_state *st = self->state;
    *out = NULL;

    size_t out_n_cols = 0;
    if (tf_size_add(in->n_cols, st->n_cols, &out_n_cols) != TF_OK) return TF_ERROR;

    tf_batch *ob = tf_batch_create(out_n_cols, in->n_rows > 0 ? in->n_rows : 1);
    if (!ob) return TF_ERROR;

    if (tf_batch_clone_schema(ob, in) != TF_OK) goto fail;
    for (size_t d = 0; d < st->n_cols; d++) {
        if (tf_batch_set_schema(ob, in->n_cols + d, st->cols[d].name, st->cols[d].type) != TF_OK)
            goto fail;
    }

    for (size_t r = 0; r < in->n_rows; r++) {
        if (tf_batch_copy_row(ob, r, in, r) != TF_OK) goto fail;

        for (size_t d = 0; d < st->n_cols; d++) {
            size_t col_idx = in->n_cols + d;
            derive_col *col = &st->cols[d];
            tf_eval_result val;
            if (tf_expr_eval_val(col->expr, in, r, &val) != TF_OK) goto fail;
            if (set_derived_value(col, ob, r, col_idx, &val) != TF_OK) goto fail;
        }
        if (tf_batch_expose_row(ob, r) != TF_OK) goto fail;
    }

    if (ob->n_rows > 0) {
        *out = ob;
    } else {
        tf_batch_free(ob);
    }
    return TF_OK;

fail:
    tf_batch_free(ob);
    return TF_ERROR;
}

static int derive_flush(tf_step *self, tf_batch **out, tf_side_channels *side) {
    (void)self; (void)side;
    *out = NULL;
    return TF_OK;
}

static void derive_destroy(tf_step *self) {
    derive_state *st = self->state;
    if (st) {
        for (size_t i = 0; i < st->n_cols; i++) {
            free(st->cols[i].name);
            tf_expr_free(st->cols[i].expr);
        }
        free(st->cols);
        free(st);
    }
    free(self);
}

tf_step *tf_derive_create(const cJSON *args) {
    if (!args) return NULL;
    cJSON *columns = cJSON_GetObjectItemCaseSensitive(args, "columns");
    if (!columns || !cJSON_IsArray(columns)) return NULL;

    int n = cJSON_GetArraySize(columns);
    if (n <= 0) return NULL;

    derive_state *st = calloc(1, sizeof(derive_state));
    if (!st) return NULL;
    st->cols = calloc(n, sizeof(derive_col));
    if (!st->cols) { free(st); return NULL; }
    st->n_cols = n;

    for (int i = 0; i < n; i++) {
        cJSON *item = cJSON_GetArrayItem(columns, i);
        cJSON *name_j = cJSON_GetObjectItemCaseSensitive(item, "name");
        cJSON *expr_j = cJSON_GetObjectItemCaseSensitive(item, "expr");
        if (!cJSON_IsString(name_j) || !cJSON_IsString(expr_j)) goto fail;

        st->cols[i].name = strdup(name_j->valuestring);
        st->cols[i].expr = tf_expr_parse(expr_j->valuestring);
        if (!st->cols[i].name || !st->cols[i].expr) goto fail;
    }

    tf_step *step = calloc(1, sizeof(tf_step));
    if (!step) goto fail;
    step->process = derive_process;
    step->flush = derive_flush;
    step->destroy = derive_destroy;
    step->state = st;
    return step;

fail:
    for (int i = 0; i < n; i++) {
        free(st->cols[i].name);
        tf_expr_free(st->cols[i].expr);
    }
    free(st->cols);
    free(st);
    return NULL;
}
