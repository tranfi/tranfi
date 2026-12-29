/*
 * op_sort.c -- Sort rows by column(s).
 *
 * Default mode preserves the historical in-memory/blocking sort. When the
 * args contain spill_dir, the operator writes memory-sized sorted runs to
 * temporary files and merges them at flush in bounded output batches.
 */

#include "group_key.h"
#include "spill.h"
#include "cJSON.h"

#include <errno.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#define SORT_DEFAULT_RUN_ROWS 8192
#define SORT_DEFAULT_OUTPUT_ROWS 1024
#define SORT_MIN_RUN_ROWS 16

/* Sort spec. */
typedef struct {
    char *name;
    int   desc;
} sort_col;

typedef struct {
    tf_batch *buf;
    int       has_schema;
    char    **schema_names;
    tf_type  *schema_types;
    size_t    n_schema_cols;

    sort_col *cols;
    size_t    n_cols;
    int      *col_indices;
    int      *col_desc;

    int       use_spill;
    char     *spill_dir;
    tf_spill_session *spill;
    size_t    spill_memory_bytes;
    size_t    configured_run_rows;
    size_t    run_rows;
    size_t    output_batch_rows;

    tf_spill_runs runs;
    size_t    run_seq;
    size_t    spilled_bytes;
    size_t    spill_runs_created;
    size_t    spill_output_batches;
    size_t    spill_output_rows;

    int       merge_started;
    int       merge_done;
} sort_state;

static tf_batch *create_buffer_from_schema(const sort_state *st, size_t capacity) {
    tf_batch *b = tf_batch_create(st->n_schema_cols, capacity ? capacity : 16);
    if (!b) return NULL;
    for (size_t c = 0; c < st->n_schema_cols; c++) {
        if (tf_batch_set_schema(b, c, st->schema_names[c], st->schema_types[c]) != TF_OK) {
            tf_batch_free(b);
            return NULL;
        }
    }
    return b;
}

static size_t sort_estimated_row_bytes(const sort_state *st) {
    size_t bytes = 32;
    for (size_t c = 0; c < st->n_schema_cols; c++) {
        bytes += 1;
        switch (st->schema_types[c]) {
            case TF_TYPE_BOOL: bytes += 1; break;
            case TF_TYPE_INT64: bytes += sizeof(int64_t); break;
            case TF_TYPE_FLOAT64: bytes += sizeof(double); break;
            case TF_TYPE_STRING: bytes += sizeof(char *) + 64; break;
            case TF_TYPE_DATE: bytes += sizeof(int32_t); break;
            case TF_TYPE_TIMESTAMP: bytes += sizeof(int64_t); break;
            default: break;
        }
    }
    return bytes < 64 ? 64 : bytes;
}

static int resolve_sort_columns(sort_state *st) {
    free(st->col_indices);
    free(st->col_desc);
    st->col_indices = tf_callocarray_checked(st->n_cols ? st->n_cols : 1, sizeof(int));
    st->col_desc = tf_callocarray_checked(st->n_cols ? st->n_cols : 1, sizeof(int));
    if (!st->col_indices || !st->col_desc) return TF_ERROR;
    for (size_t k = 0; k < st->n_cols; k++) {
        int idx = tf_batch_col_index(st->buf, st->cols[k].name);
        if (idx < 0) {
            char msg[256];
            snprintf(msg, sizeof(msg), "sort: column '%s' not found",
                     st->cols[k].name ? st->cols[k].name : "");
            tf_set_last_error(msg);
            return TF_ERROR;
        }
        st->col_indices[k] = idx;
        st->col_desc[k] = st->cols[k].desc;
    }
    return TF_OK;
}

static int init_schema(sort_state *st, const tf_batch *in) {
    if (st->has_schema) {
        if (tf_batch_reconcile_schema(st->buf, in, st->runs.count != 0) != TF_OK) return TF_ERROR;
        memcpy(st->schema_types, in->col_types, in->n_cols * sizeof(tf_type));
        return TF_OK;
    }

    st->n_schema_cols = in->n_cols;
    st->schema_names = tf_callocarray_checked(in->n_cols ? in->n_cols : 1, sizeof(char *));
    st->schema_types = tf_callocarray_checked(in->n_cols ? in->n_cols : 1, sizeof(tf_type));
    if (!st->schema_names || !st->schema_types) return TF_ERROR;
    for (size_t c = 0; c < in->n_cols; c++) {
        st->schema_names[c] = strdup(in->col_names[c] ? in->col_names[c] : "");
        if (!st->schema_names[c]) return TF_ERROR;
        st->schema_types[c] = in->col_types[c];
    }

    size_t initial = in->n_rows > 0 ? in->n_rows : 16;
    if (st->use_spill) {
        if (st->configured_run_rows > 0) {
            st->run_rows = st->configured_run_rows;
        } else if (st->spill_memory_bytes > 0) {
            size_t row_bytes = sort_estimated_row_bytes(st);
            st->run_rows = st->spill_memory_bytes / (row_bytes * 3);
            if (st->run_rows < SORT_MIN_RUN_ROWS) st->run_rows = SORT_MIN_RUN_ROWS;
        } else {
            st->run_rows = SORT_DEFAULT_RUN_ROWS;
        }
        initial = st->run_rows;
    }

    st->buf = create_buffer_from_schema(st, initial);
    if (!st->buf) return TF_ERROR;
    st->has_schema = 1;
    return resolve_sort_columns(st);
}

typedef struct {
    const tf_batch *batch;
    int            *col_indices;
    int            *col_desc;
    size_t          n_sort_cols;
} sort_ctx;

static int sort_compare_rows(const sort_ctx *ctx, size_t ra, size_t rb) {
    const tf_batch *batch = ctx->batch;

    for (size_t k = 0; k < ctx->n_sort_cols; k++) {
        int cmp = tf_compare_batch_key(batch, ra, rb, ctx->col_indices[k], ctx->col_desc[k]);
        if (cmp != 0) return cmp;
    }
    return 0;
}

static int sort_compare_index(const void *ctx, size_t ra, size_t rb) {
    int cmp = sort_compare_rows((const sort_ctx *)ctx, ra, rb);
    if (cmp != 0) return cmp;
    return (ra > rb) - (ra < rb);
}

static size_t *sort_batch_indices(const sort_state *st, const tf_batch *batch) {
    size_t n = batch->n_rows;
    size_t *indices = tf_mallocarray_checked(n ? n : 1, sizeof(size_t));
    if (!indices) return NULL;
    for (size_t i = 0; i < n; i++) indices[i] = i;
    sort_ctx ctx = {
        .batch = batch,
        .col_indices = st->col_indices,
        .col_desc = st->col_desc,
        .n_sort_cols = st->n_cols,
    };
    tf_sort_indices(indices, n, sort_compare_index, &ctx);
    return indices;
}

static int write_spill_run(sort_state *st) {
    if (!st->buf || st->buf->n_rows == 0) return TF_OK;

    size_t *indices = sort_batch_indices(st, st->buf);
    if (!indices) return TF_ERROR;

    int rc = tf_spill_write_run(&st->runs, st->spill, "sort", st->buf, NULL,
                                indices, st->buf->n_rows, &st->spilled_bytes);
    free(indices);
    if (rc != TF_OK) return TF_ERROR;
    st->spill_runs_created++;

    tf_batch_free(st->buf);
    st->buf = create_buffer_from_schema(st, st->run_rows);
    return st->buf ? TF_OK : TF_ERROR;
}

static int compare_spill_rows(const sort_state *st,
                              const tf_spill_row *a,
                              const tf_spill_row *b) {
    for (size_t k = 0; k < st->n_cols; k++) {
        int ci = st->col_indices[k];
        if (ci < 0) continue;
        size_t c = (size_t)ci;
        int cmp = tf_compare_key_cells(st->schema_types[c], a->nulls[c], &a->cells[c],
                                       st->schema_types[c], b->nulls[c], &b->cells[c]);
        if (cmp != 0) {
            if (st->col_desc[k] && !a->nulls[c] && !b->nulls[c]) return cmp < 0 ? 1 : -1;
            return cmp;
        }
    }
    return 0;
}

static int spill_row_to_batch(const sort_state *st, tf_batch *out,
                              size_t dst_row, const tf_spill_row *row) {
    if (tf_batch_ensure_capacity(out, dst_row + 1) != TF_OK) return TF_ERROR;
    for (size_t c = 0; c < st->n_schema_cols; c++) {
        if (tf_batch_set_owned_cell_value(out, dst_row, c, st->schema_types[c],
                                          row->nulls[c], &row->cells[c]) != TF_OK) {
            return TF_ERROR;
        }
    }
    return TF_OK;
}

static int begin_merge(sort_state *st) {
    if (st->merge_started) return TF_OK;
    if (st->buf && st->buf->n_rows > 0 && write_spill_run(st) != TF_OK) return TF_ERROR;
    if (st->buf) {
        tf_batch_free(st->buf);
        st->buf = NULL;
    }

    st->merge_started = 1;
    if (st->runs.count == 0) {
        st->merge_done = 1;
        return TF_OK;
    }

    return tf_spill_open_readers(&st->runs);
}

static int next_best_reader(const sort_state *st) {
    int best = -1;
    for (size_t i = 0; i < st->runs.count; i++) {
        const tf_spill_reader *r = &st->runs.readers[i];
        if (!r->has_row) continue;
        if (best < 0) {
            best = (int)i;
            continue;
        }
        int cmp = compare_spill_rows(st, &r->row, &st->runs.readers[best].row);
        if (cmp < 0 || (cmp == 0 && i < (size_t)best)) best = (int)i;
    }
    return best;
}

static int spill_next_batch(sort_state *st, tf_batch **out) {
    *out = NULL;
    if (begin_merge(st) != TF_OK) return TF_ERROR;
    if (st->merge_done) return TF_OK;

    tf_batch *ob = create_buffer_from_schema(st, st->output_batch_rows);
    if (!ob) return TF_ERROR;

    while (ob->n_rows < st->output_batch_rows) {
        int best = next_best_reader(st);
        if (best < 0) break;
        size_t out_row = ob->n_rows;
        if (spill_row_to_batch(st, ob, out_row, &st->runs.readers[best].row) != TF_OK) {
            tf_batch_free(ob);
            return TF_ERROR;
        }
        if (tf_batch_expose_row(ob, out_row) != TF_OK) {
            tf_batch_free(ob);
            return TF_ERROR;
        }
        int rc = tf_spill_reader_advance(&st->runs.readers[best]);
        if (rc < 0) {
            tf_batch_free(ob);
            return TF_ERROR;
        }
    }

    if (ob->n_rows == 0) {
        tf_batch_free(ob);
        tf_spill_runs_free(&st->runs);
        tf_spill_cleanup(st->spill);
        st->spill = NULL;
        st->merge_done = 1;
        return TF_OK;
    }

    st->spill_output_batches++;
    st->spill_output_rows += ob->n_rows;
    *out = ob;
    return TF_OK;
}

static int sort_process(tf_step *self, tf_batch *in, tf_batch **out,
                        tf_side_channels *side) {
    (void)side;
    sort_state *st = self->state;
    *out = NULL;

    if (init_schema(st, in) != TF_OK) return TF_ERROR;
    for (size_t r = 0; r < in->n_rows; r++) {
        size_t dst_row = st->buf->n_rows;
        if (tf_batch_copy_row(st->buf, dst_row, in, r) != TF_OK) return TF_ERROR;
        if (tf_batch_expose_row(st->buf, dst_row) != TF_OK) return TF_ERROR;
        if (st->use_spill && st->buf->n_rows >= st->run_rows) {
            if (write_spill_run(st) != TF_OK) return TF_ERROR;
        }
    }
    return TF_OK;
}

static int sort_flush_in_memory(tf_step *self, tf_batch **out) {
    sort_state *st = self->state;
    *out = NULL;
    if (!st->buf || st->buf->n_rows == 0) return TF_OK;

    size_t n = st->buf->n_rows;
    size_t *indices = sort_batch_indices(st, st->buf);
    if (!indices) return TF_ERROR;

    tf_batch *ob = create_buffer_from_schema(st, n);
    if (!ob) { free(indices); return TF_ERROR; }
    for (size_t i = 0; i < n; i++) {
        if (tf_batch_copy_row(ob, i, st->buf, indices[i]) != TF_OK) {
            free(indices);
            tf_batch_free(ob);
            return TF_ERROR;
        }
        if (tf_batch_expose_row(ob, i) != TF_OK) {
            free(indices);
            tf_batch_free(ob);
            return TF_ERROR;
        }
    }

    free(indices);
    *out = ob;
    return TF_OK;
}

static int sort_flush(tf_step *self, tf_batch **out, tf_side_channels *side) {
    (void)side;
    sort_state *st = self->state;
    *out = NULL;
    if (!st->use_spill) return sort_flush_in_memory(self, out);
    return spill_next_batch(st, out);
}

static int sort_flush_next(tf_step *self, tf_batch **out, tf_side_channels *side) {
    (void)side;
    sort_state *st = self->state;
    *out = NULL;
    if (!st->use_spill) return TF_OK;
    return spill_next_batch(st, out);
}

static int sort_append_stats(tf_step *self, tf_buffer *out) {
    if (!self || !out) return TF_ERROR;
    sort_state *st = self->state;
    if (!st || !st->use_spill) return TF_OK;

    char buf[256];
    snprintf(buf, sizeof(buf),
             ",\"spill_bytes\":%zu,\"spill_runs\":%zu,"
             "\"spill_output_batches\":%zu,\"spill_output_rows\":%zu",
             st->spilled_bytes, st->spill_runs_created,
             st->spill_output_batches, st->spill_output_rows);
    return tf_buffer_write_str(out, buf);
}

static void sort_state_free(sort_state *st) {
    if (!st) return;
    if (st->buf) tf_batch_free(st->buf);
    tf_spill_runs_free(&st->runs);
    for (size_t i = 0; i < st->n_cols; i++) free(st->cols[i].name);
    for (size_t i = 0; i < st->n_schema_cols; i++) free(st->schema_names ? st->schema_names[i] : NULL);
    free(st->schema_names);
    free(st->schema_types);
    free(st->cols);
    free(st->col_indices);
    free(st->col_desc);
    tf_spill_cleanup(st->spill);
    free(st->spill_dir);
    free(st);
}

static void sort_destroy(tf_step *self) {
    if (self) sort_state_free(self->state);
    free(self);
}

tf_step *tf_sort_create(const cJSON *args) {
    if (!args) return NULL;
    cJSON *columns = cJSON_GetObjectItemCaseSensitive(args, "columns");
    if (!columns || !cJSON_IsArray(columns)) return NULL;

    int n = cJSON_GetArraySize(columns);
    if (n <= 0) return NULL;

    sort_state *st = calloc(1, sizeof(sort_state));
    if (!st) return NULL;
    st->cols = tf_callocarray_checked((size_t)n, sizeof(sort_col));
    if (!st->cols) { free(st); return NULL; }
    st->n_cols = (size_t)n;
    st->output_batch_rows = SORT_DEFAULT_OUTPUT_ROWS;

    for (int i = 0; i < n; i++) {
        cJSON *item = cJSON_GetArrayItem(columns, i);
        cJSON *name_j = cJSON_GetObjectItemCaseSensitive(item, "name");
        cJSON *desc_j = cJSON_GetObjectItemCaseSensitive(item, "desc");
        if (!cJSON_IsString(name_j) || !name_j->valuestring || name_j->valuestring[0] == '\0') {
            tf_set_last_error("sort: column names must be non-empty strings");
            sort_state_free(st);
            return NULL;
        }
        st->cols[i].name = strdup(name_j->valuestring);
        if (!st->cols[i].name) {
            sort_state_free(st);
            return NULL;
        }
        st->cols[i].desc = (desc_j && cJSON_IsBool(desc_j)) ? cJSON_IsTrue(desc_j) : 0;
    }

    cJSON *spill_dir_j = cJSON_GetObjectItemCaseSensitive(args, "spill_dir");
    if (cJSON_IsString(spill_dir_j) && spill_dir_j->valuestring && spill_dir_j->valuestring[0]) {
        st->use_spill = 1;
        st->spill_dir = strdup(spill_dir_j->valuestring);
        if (!st->spill_dir) {
            sort_state_free(st);
            return NULL;
        }
        if (tf_spill_session_create(st->spill_dir, &st->spill) != TF_OK) {
            sort_state_free(st);
            return NULL;
        }
        size_t parsed_size = 0;
        int has_spill_memory = tf_json_get_size_arg(args, "spill_memory_bytes",
                                                    1, TF_MAX_SPILL_MEMORY_BYTES,
                                                    &parsed_size, "sort");
        if (has_spill_memory < 0) { sort_state_free(st); return NULL; }
        if (has_spill_memory > 0) st->spill_memory_bytes = parsed_size;
        int has_spill_rows = tf_json_get_size_arg(args, "spill_run_rows",
                                                  1, TF_MAX_SPILL_RUN_ROWS,
                                                  &parsed_size, "sort");
        if (has_spill_rows < 0) { sort_state_free(st); return NULL; }
        if (has_spill_rows > 0) st->configured_run_rows = parsed_size;
        int has_output_rows = tf_json_get_size_arg(args, "spill_output_rows",
                                                   1, TF_MAX_SPILL_OUTPUT_ROWS,
                                                   &parsed_size, "sort");
        if (has_output_rows < 0) { sort_state_free(st); return NULL; }
        if (has_output_rows > 0) st->output_batch_rows = parsed_size;
    }

    tf_step *step = calloc(1, sizeof(tf_step));
    if (!step) {
        sort_state_free(st);
        return NULL;
    }
    step->process = sort_process;
    step->flush = sort_flush;
    step->flush_next = st->use_spill ? sort_flush_next : NULL;
    step->append_stats = sort_append_stats;
    step->destroy = sort_destroy;
    step->state = st;
    return step;
}
