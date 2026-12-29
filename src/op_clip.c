/*
 * op_clip.c — Clamp numeric values to [min, max].
 *
 * Config: {"column": "score", "min": 0, "max": 100}
 */

#include "internal.h"
#include "cJSON.h"
#include <stdlib.h>
#include <string.h>

typedef struct {
    char  *column;
    double min_val;
    double max_val;
    int    has_min;
    int    has_max;
} clip_state;

static int clip_process(tf_step *self, tf_batch *in, tf_batch **out,
                        tf_side_channels *side) {
    (void)side;
    clip_state *st = self->state;
    *out = NULL;

    tf_batch *ob;
    if (tf_batch_clone(in, &ob) != TF_OK) return TF_ERROR;
    int ci = tf_batch_col_index(ob, st->column);
    if (ci >= 0 && ob->col_types[ci] == TF_TYPE_INT64 &&
        ((st->has_min && !tf_float64_is_int64(st->min_val)) ||
         (st->has_max && !tf_float64_is_int64(st->max_val)))) {
        /* A fractional limit cannot be applied in integer storage. Use the
         * same checked widening as other operators, before any int cast. */
        if (tf_batch_reconcile_column(ob, ci, TF_TYPE_FLOAT64, 0) != TF_OK) {
            tf_batch_free(ob);
            return TF_ERROR;
        }
    }
    if (ci >= 0 && ob->col_types[ci] == TF_TYPE_INT64) {
        int64_t *v = ob->columns[ci];
        for (size_t r = 0; r < ob->n_rows; r++) {
            if (tf_batch_is_null(ob, r, ci)) continue;
            if (st->has_min && v[r] < (int64_t)st->min_val) v[r] = (int64_t)st->min_val;
            if (st->has_max && v[r] > (int64_t)st->max_val) v[r] = (int64_t)st->max_val;
        }
    } else if (ci >= 0 && ob->col_types[ci] == TF_TYPE_FLOAT64) {
        double *v = ob->columns[ci];
        for (size_t r = 0; r < ob->n_rows; r++) {
            if (tf_batch_is_null(ob, r, ci)) continue;
            if (st->has_min && v[r] < st->min_val) v[r] = st->min_val;
            if (st->has_max && v[r] > st->max_val) v[r] = st->max_val;
        }
    }
    *out = ob;
    return TF_OK;
}

static int clip_flush(tf_step *self, tf_batch **out, tf_side_channels *side) {
    (void)self; (void)side; *out = NULL; return TF_OK;
}

static void clip_destroy(tf_step *self) {
    clip_state *st = self->state;
    if (st) { free(st->column); free(st); }
    free(self);
}

tf_step *tf_clip_create(const cJSON *args) {
    if (!args) return NULL;
    cJSON *col_j = cJSON_GetObjectItemCaseSensitive(args, "column");
    if (!cJSON_IsString(col_j)) return NULL;

    clip_state *st = tf_callocarray_checked(1, sizeof(clip_state));
    if (!st) return NULL;
    st->column = tf_strdup_checked(col_j->valuestring);
    if (!st->column) { free(st); return NULL; }

    cJSON *min_j = cJSON_GetObjectItemCaseSensitive(args, "min");
    if (cJSON_IsNumber(min_j)) { st->min_val = min_j->valuedouble; st->has_min = 1; }
    cJSON *max_j = cJSON_GetObjectItemCaseSensitive(args, "max");
    if (cJSON_IsNumber(max_j)) { st->max_val = max_j->valuedouble; st->has_max = 1; }

    tf_step *step = tf_callocarray_checked(1, sizeof(tf_step));
    if (!step) { free(st->column); free(st); return NULL; }
    step->process = clip_process;
    step->flush = clip_flush;
    step->destroy = clip_destroy;
    step->state = st;
    return step;
}
