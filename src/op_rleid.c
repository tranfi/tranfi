/*
 * op_rleid.c - Consecutive run identifier.
 *
 * Config: {"columns": ["city", "status"], "result": "run_id"}
 *
 * Appends an int64 run id that starts at 1 and increments whenever the
 * selected key changes from the previous row. State retained across batches is
 * only the previous formatted key and the current id.
 */

#include "internal.h"
#include "group_key.h"
#include "cJSON.h"
#include <stdlib.h>
#include <string.h>
#include <stdio.h>
#include <stdint.h>
#include <limits.h>

typedef struct {
    char   **cols;
    size_t   n_cols;
    char    *result;
    char    *prev_key;
    int      seen;
    int64_t  current_id;
} rleid_state;

static int rleid_set_error(tf_side_channels *side, const char *msg) {
    return tf_side_write_error(side, msg);
}

static int resolve_columns(const rleid_state *st, const tf_batch *in, int **out_indices,
                           size_t *out_n, tf_side_channels *side) {
    if (st->n_cols == 0) {
        if (rleid_set_error(side, "rleid: columns must not be empty") != TF_OK) return TF_ERROR;
        return TF_ERROR;
    }
    int *idx = malloc(st->n_cols * sizeof(int));
    if (!idx) return TF_ERROR;
    for (size_t i = 0; i < st->n_cols; i++) {
        idx[i] = tf_batch_col_index(in, st->cols[i]);
        if (idx[i] < 0) {
            char msg[256];
            snprintf(msg, sizeof(msg), "rleid: column '%s' not found", st->cols[i]);
            int err_rc = rleid_set_error(side, msg);
            free(idx);
            if (err_rc != TF_OK) return TF_ERROR;
            return TF_ERROR;
        }
    }
    *out_indices = idx;
    *out_n = st->n_cols;
    return TF_OK;
}

static int rleid_process(tf_step *self, tf_batch *in, tf_batch **out,
                         tf_side_channels *side) {
    rleid_state *st = self->state;
    *out = NULL;

    int *col_indices = NULL;
    size_t n_keys = 0;
    if (resolve_columns(st, in, &col_indices, &n_keys, side) != TF_OK) return TF_ERROR;

    const char *extra_names[1] = {st->result};
    tf_type extra_types[1] = {TF_TYPE_INT64};
    tf_batch *ob = tf_batch_create(in->n_cols + 1, in->n_rows);
    if (!ob) { free(col_indices); return TF_ERROR; }
    if (tf_batch_clone_with_extra_cols(ob, in, extra_names, extra_types, 1) != TF_OK) {
        tf_batch_free(ob);
        free(col_indices);
        return TF_ERROR;
    }

    for (size_t r = 0; r < in->n_rows; r++) {
        char *key = build_group_key(in, r, col_indices, n_keys);
        if (!key) { tf_batch_free(ob); free(col_indices); return TF_ERROR; }
        if (!st->seen || strcmp(key, st->prev_key) != 0) {
            st->current_id++;
            st->seen = 1;
            free(st->prev_key);
            st->prev_key = key;
        } else {
            free(key);
        }
        if (tf_batch_copy_row(ob, r, in, r) != TF_OK) {
            tf_batch_free(ob);
            free(col_indices);
            return TF_ERROR;
        }
        if (tf_batch_set_int64(ob, r, in->n_cols, st->current_id) != TF_OK) {
            tf_batch_free(ob);
            free(col_indices);
            return TF_ERROR;
        }
        if (tf_batch_expose_row(ob, r) != TF_OK) {
            tf_batch_free(ob);
            free(col_indices);
            return TF_ERROR;
        }
    }

    free(col_indices);
    *out = ob;
    return TF_OK;
}

static int rleid_flush(tf_step *self, tf_batch **out, tf_side_channels *side) {
    (void)self;
    (void)side;
    *out = NULL;
    return TF_OK;
}

static void rleid_state_free(rleid_state *st) {
    if (!st) return;
    if (st->cols) {
        for (size_t i = 0; i < st->n_cols; i++) free(st->cols[i]);
    }
    free(st->cols);
    free(st->result);
    free(st->prev_key);
    free(st);
}

static void rleid_destroy(tf_step *self) {
    if (!self) return;
    rleid_state_free(self->state);
    free(self);
}

tf_step *tf_rleid_create(const cJSON *args) {
    if (!args) return NULL;
    cJSON *cols = cJSON_GetObjectItemCaseSensitive(args, "columns");
    if (!cJSON_IsArray(cols) || cJSON_GetArraySize(cols) <= 0) {
        tf_set_last_error("rleid: columns must be a non-empty array");
        return NULL;
    }

    rleid_state *st = calloc(1, sizeof(rleid_state));
    if (!st) return NULL;

    int n = cJSON_GetArraySize(cols);
    st->cols = calloc((size_t)n, sizeof(char *));
    if (!st->cols) { rleid_state_free(st); return NULL; }
    st->n_cols = (size_t)n;
    for (int i = 0; i < n; i++) {
        cJSON *item = cJSON_GetArrayItem(cols, i);
        if (!cJSON_IsString(item) || !item->valuestring || item->valuestring[0] == '\0') {
            tf_set_last_error("rleid: column names must be non-empty strings");
            rleid_state_free(st);
            return NULL;
        }
        st->cols[i] = strdup(item->valuestring);
        if (!st->cols[i]) { rleid_state_free(st); return NULL; }
    }

    cJSON *res = cJSON_GetObjectItemCaseSensitive(args, "result");
    if (cJSON_IsString(res) && (!res->valuestring || res->valuestring[0] == '\0')) {
        tf_set_last_error("rleid: result must be a non-empty string");
        rleid_state_free(st);
        return NULL;
    }
    st->result = strdup(cJSON_IsString(res) && res->valuestring ? res->valuestring : "_rleid");
    if (!st->result) { rleid_state_free(st); return NULL; }

    tf_step *step = calloc(1, sizeof(tf_step));
    if (!step) { rleid_state_free(st); return NULL; }
    step->process = rleid_process;
    step->flush = rleid_flush;
    step->destroy = rleid_destroy;
    step->state = st;
    return step;
}
