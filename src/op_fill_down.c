/*
 * op_fill_down.c — Forward-fill nulls with last non-null value.
 *
 * Config: {"columns": ["city", "state"]}
 *   or {} for all columns.
 */

#include "internal.h"
#include "cJSON.h"
#include "date_utils.h"
#include <stdlib.h>
#include <string.h>
#include <stdio.h>

typedef struct {
    char  **cols;
    size_t  n_cols;
    tf_batch *last;
} fill_down_state;

static int fill_down_is_target(const fill_down_state *st, const tf_batch *in, size_t c) {
    if (st->n_cols == 0) return 1;
    for (size_t k = 0; k < st->n_cols; k++) {
        if (strcmp(in->col_names[c], st->cols[k]) == 0) return 1;
    }
    return 0;
}

static int fill_down_process(tf_step *self, tf_batch *in, tf_batch **out,
                             tf_side_channels *side) {
    (void)side;
    fill_down_state *st = self->state;
    *out = NULL;

    tf_batch *ob = tf_batch_create(in->n_cols, in->n_rows);
    if (!ob) return TF_ERROR;
    if (tf_batch_clone_schema(ob, in) != TF_OK) goto fail;

    for (size_t r = 0; r < in->n_rows; r++) {
        if (tf_batch_copy_row(ob, r, in, r) != TF_OK) goto fail;
        const tf_batch *prev = r ? ob : st->last;
        if (prev) {
            for (size_t c = 0; c < in->n_cols; c++) {
                if (!tf_batch_is_null(in, r, c) || !fill_down_is_target(st, in, c)) continue;
                if (tf_batch_copy_retained_cell(ob, r, prev, r ? r - 1 : 0, c) != TF_OK) goto fail;
            }
        }
        if (tf_batch_expose_row(ob, r) != TF_OK) goto fail;
    }

    /* Only the last filled row crosses batches. Replace its arena so old
     * strings are released even in long-running streams. */
    if (ob->n_rows) {
        tf_batch *last = tf_batch_create(ob->n_cols, 1);
        if (!last) goto fail;
        if (tf_batch_clone_schema(last, ob) != TF_OK) {
            tf_batch_free(last);
            goto fail;
        }
        for (size_t c = 0; c < ob->n_cols; c++) {
            if (fill_down_is_target(st, ob, c) &&
                tf_batch_copy_cell(last, 0, c, ob, ob->n_rows - 1, c) != TF_OK) {
                tf_batch_free(last);
                goto fail;
            }
        }
        if (tf_batch_expose_row(last, 0) != TF_OK) {
            tf_batch_free(last);
            goto fail;
        }
        tf_batch_free(st->last);
        st->last = last;
    }
    *out = ob;
    return TF_OK;

fail:
    tf_batch_free(ob);
    return TF_ERROR;
}

static int fill_down_flush(tf_step *self, tf_batch **out, tf_side_channels *side) {
    (void)self; (void)side; *out = NULL; return TF_OK;
}

static void fill_down_state_free(fill_down_state *st) {
    if (st) {
        if (st->cols) {
            for (size_t i = 0; i < st->n_cols; i++) free(st->cols[i]);
        }
        free(st->cols);
        tf_batch_free(st->last);
        free(st);
    }
}

static void fill_down_destroy(tf_step *self) {
    fill_down_state_free(self->state);
    free(self);
}

tf_step *tf_fill_down_create(const cJSON *args) {
    fill_down_state *st = calloc(1, sizeof(fill_down_state));
    if (!st) return NULL;

    if (args) {
        cJSON *columns = cJSON_GetObjectItemCaseSensitive(args, "columns");
        if (columns && cJSON_IsArray(columns)) {
            int n = cJSON_GetArraySize(columns);
            if (n > 0) {
                st->cols = calloc(n, sizeof(char *));
                if (!st->cols) { fill_down_state_free(st); return NULL; }
                st->n_cols = (size_t)n;
                for (int i = 0; i < n; i++) {
                    cJSON *item = cJSON_GetArrayItem(columns, i);
                    if (!cJSON_IsString(item) || !item->valuestring[0]) {
                        fill_down_state_free(st);
                        return NULL;
                    }
                    st->cols[i] = strdup(item->valuestring);
                    if (!st->cols[i]) {
                        fill_down_state_free(st);
                        return NULL;
                    }
                }
            }
        }
    }

    tf_step *step = calloc(1, sizeof(tf_step));
    if (!step) { fill_down_state_free(st); return NULL; }
    step->process = fill_down_process;
    step->flush = fill_down_flush;
    step->destroy = fill_down_destroy;
    step->state = st;
    return step;
}
