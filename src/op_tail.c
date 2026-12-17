/*
 * op_tail.c — Last N rows via circular buffer. Bounded memory.
 *
 * Config: {"n": 5}
 */

#include "internal.h"
#include "cJSON.h"
#include <stdlib.h>
#include <string.h>

typedef struct {
    size_t    limit;
    tf_batch *buf;       /* circular buffer of rows */
    size_t    head;      /* next write position */
    size_t    count;     /* total rows seen */
    int       has_schema;
} tail_state;

static int tail_process(tf_step *self, tf_batch *in, tf_batch **out,
                        tf_side_channels *side) {
    (void)side;
    tail_state *st = self->state;
    *out = NULL;

    if (!st->has_schema) {
        st->buf = tf_batch_create_reusable(in->n_cols, st->limit);
        if (!st->buf) return TF_ERROR;
        if (tf_batch_clone_schema(st->buf, in) != TF_OK) return TF_ERROR;
        st->buf->n_rows = 0;
        st->has_schema = 1;
    } else if (tf_batch_reconcile_schema(st->buf, in, 0) != TF_OK) return TF_ERROR;

    for (size_t r = 0; r < in->n_rows; r++) {
        size_t dst = st->head % st->limit;
        if (tf_batch_copy_row(st->buf, dst, in, r) != TF_OK) return TF_ERROR;
        st->head++;
        st->count++;
        if (st->buf->n_rows < st->limit &&
            tf_batch_expose_row(st->buf, st->buf->n_rows) != TF_OK) return TF_ERROR;
    }

    return TF_OK;
}

static int tail_flush(tf_step *self, tf_batch **out, tf_side_channels *side) {
    (void)side;
    tail_state *st = self->state;
    *out = NULL;

    if (!st->buf || st->buf->n_rows == 0) return TF_OK;

    size_t n = st->buf->n_rows;
    tf_batch *ob = tf_batch_create(st->buf->n_cols, n);
    if (!ob) return TF_ERROR;
    if (tf_batch_clone_schema(ob, st->buf) != TF_OK) {
        tf_batch_free(ob);
        return TF_ERROR;
    }

    /* Read from circular buffer in order */
    size_t start = (st->head >= n) ? (st->head - n) % st->limit : 0;
    for (size_t i = 0; i < n; i++) {
        size_t src = (start + i) % st->limit;
        if (tf_batch_copy_row(ob, i, st->buf, src) != TF_OK) {
            tf_batch_free(ob);
            return TF_ERROR;
        }
        if (tf_batch_expose_row(ob, i) != TF_OK) {
            tf_batch_free(ob);
            return TF_ERROR;
        }
    }

    *out = ob;
    return TF_OK;
}

static void tail_destroy(tf_step *self) {
    tail_state *st = self->state;
    if (st) {
        if (st->buf) tf_batch_free(st->buf);
        free(st);
    }
    free(self);
}

tf_step *tf_tail_create(const cJSON *args) {
    if (!args) return NULL;
    size_t n = 0;
    int has_n = tf_json_get_size_arg(args, "n", 1, TF_MAX_OUTPUT_ROWS_PER_BATCH, &n, "tail");
    if (has_n <= 0) return NULL;

    tail_state *st = calloc(1, sizeof(tail_state));
    if (!st) return NULL;
    st->limit = n;

    tf_step *step = calloc(1, sizeof(tf_step));
    if (!step) { free(st); return NULL; }
    step->process = tail_process;
    step->flush = tail_flush;
    step->destroy = tail_destroy;
    step->state = st;
    return step;
}
