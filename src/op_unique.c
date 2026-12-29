/*
 * op_unique.c -- Deduplicate rows by key columns.
 *
 * Default mode is a streaming hash set with optional caps. sorted=true is an
 * adjacent-key streaming mode. mode=approx uses a bounded Bloom filter and may
 * drop first occurrences on false positives. spill_dir enables exact external
 * dedup without retaining all keys: rows are sorted by key+ordinal to choose
 * the first row per key, then selected rows are sorted by original ordinal
 * before emission.
 */

#include "internal.h"
#include "spill.h"
#include "group_key.h"
#include "cJSON.h"
#include "date_utils.h"
#include <errno.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#define UNIQUE_DEFAULT_RUN_ROWS 8192
#define UNIQUE_DEFAULT_OUTPUT_ROWS 1024
#define UNIQUE_MIN_RUN_ROWS 16
#define UNIQUE_DEFAULT_BLOOM_BYTES (1024u * 1024u)
#define UNIQUE_DEFAULT_BLOOM_HASHES 7
#define UNIQUE_MAX_BLOOM_HASHES 32

/* ---- Simple hash set for capped in-memory mode ---- */

typedef struct {
    char  **keys;
    size_t  count;
    size_t  cap;
    size_t  key_bytes;
} hash_set;

static int hs_init(hash_set *hs, size_t cap) {
    hs->cap = cap;
    hs->count = 0;
    hs->key_bytes = 0;
    hs->keys = tf_callocarray_checked(cap, sizeof(char *));
    return hs->keys ? 0 : -1;
}

static uint32_t hs_hash(const char *key) {
    uint32_t h = 5381;
    for (const char *p = key; *p; p++)
        h = ((h << 5) + h) ^ (uint32_t)(unsigned char)*p;
    return h;
}

static int hs_grow(hash_set *hs) {
    size_t new_cap = 0;
    if (tf_size_mul(hs->cap, 2, &new_cap) != TF_OK) return -1;
    char **new_keys = tf_callocarray_checked(new_cap, sizeof(char *));
    if (!new_keys) return -1;

    for (size_t i = 0; i < hs->cap; i++) {
        if (hs->keys[i]) {
            uint32_t idx = hs_hash(hs->keys[i]) % new_cap;
            while (new_keys[idx]) idx = (idx + 1) % new_cap;
            new_keys[idx] = hs->keys[i];
        }
    }
    free(hs->keys);
    hs->keys = new_keys;
    hs->cap = new_cap;
    return 0;
}

static int hs_contains(const hash_set *hs, const char *key) {
    if (!hs->keys || hs->cap == 0) return 0;
    uint32_t idx = hs_hash(key) % hs->cap;
    while (hs->keys[idx]) {
        if (strcmp(hs->keys[idx], key) == 0) return 1;
        idx = (idx + 1) % hs->cap;
    }
    return 0;
}

static int hs_insert(hash_set *hs, const char *key) {
    size_t load_count = 0;
    size_t load_limit = 0;
    if (tf_size_mul(hs->count, 4, &load_count) != TF_OK ||
        tf_size_mul(hs->cap, 3, &load_limit) != TF_OK) {
        return -1;
    }
    if (load_count >= load_limit) {
        if (hs_grow(hs) != 0) return -1;
    }
    uint32_t idx = hs_hash(key) % hs->cap;
    while (hs->keys[idx]) {
        if (strcmp(hs->keys[idx], key) == 0) return 0;
        idx = (idx + 1) % hs->cap;
    }
    size_t key_bytes_delta = 0;
    size_t new_key_bytes = 0;
    if (tf_size_add(strlen(key), 1, &key_bytes_delta) != TF_OK ||
        tf_size_add(hs->key_bytes, key_bytes_delta, &new_key_bytes) != TF_OK) {
        return -1;
    }
    hs->keys[idx] = strdup(key);
    if (!hs->keys[idx]) return -1;
    hs->key_bytes = new_key_bytes;
    hs->count++;
    return 1;
}

static void hs_free(hash_set *hs) {
    if (!hs) return;
    if (hs->keys) {
        for (size_t i = 0; i < hs->cap; i++) free(hs->keys[i]);
    }
    free(hs->keys);
    memset(hs, 0, sizeof(*hs));
}

/* ---- Unique transform ---- */

typedef struct {
    char    **key_cols;
    size_t    n_key_cols;
    size_t    max_keys;
    size_t    max_state_bytes;
    int       sorted;
    int       use_spill;
    int       approximate;
    uint8_t  *bloom;
    size_t    bloom_bytes;
    size_t    bloom_bits;
    size_t    bloom_hashes;
    size_t    approx_inserted;
    size_t    approx_filtered;

    char     *prev_key;
    int       have_prev_key;
    hash_set  seen;

    char     *spill_dir;
    tf_spill_session *spill;
    size_t    spill_memory_bytes;
    size_t    configured_run_rows;
    size_t    run_rows;
    size_t    output_batch_rows;

    int       has_schema;
    char    **schema_names;
    tf_type  *schema_types;
    size_t    n_schema_cols;
    int      *key_indices;
    size_t    n_keys;

    tf_batch *buf;
    uint64_t *buf_ordinals;
    size_t    buf_ordinal_cap;
    uint64_t  next_ordinal;

    tf_spill_runs key_runs;
    tf_spill_runs out_runs;
    size_t    run_seq;
    size_t    out_run_seq;

    tf_batch *out_buf;
    uint64_t *out_ordinals;
    size_t    out_ordinal_cap;

    int       key_merge_done;
    int       output_merge_started;
    int       output_merge_done;
    char     *last_spill_key;

    size_t    spilled_bytes;
    size_t    spill_runs_created;
    size_t    spill_output_batches;
    size_t    spill_output_rows;
    size_t    spill_distinct_rows;
    size_t    spill_key_bytes;
} unique_state;

/* ---- Bounded approximate membership for mode=approx ---- */

static uint64_t unique_hash64(const char *key) {
    uint64_t h = UINT64_C(1469598103934665603);
    for (const unsigned char *p = (const unsigned char *)key; *p; p++) {
        h ^= (uint64_t)*p;
        h *= UINT64_C(1099511628211);
    }
    return h;
}

static uint64_t unique_mix64(uint64_t x) {
    x ^= x >> 30;
    x *= UINT64_C(0xbf58476d1ce4e5b9);
    x ^= x >> 27;
    x *= UINT64_C(0x94d049bb133111eb);
    x ^= x >> 31;
    return x;
}

static int bloom_get_bit(const unique_state *st, size_t bit) {
    return (st->bloom[bit >> 3] & (uint8_t)(1u << (bit & 7u))) != 0;
}

static void bloom_set_bit(unique_state *st, size_t bit) {
    st->bloom[bit >> 3] |= (uint8_t)(1u << (bit & 7u));
}

static int unique_bloom_check_add(unique_state *st, const char *key) {
    uint64_t h1 = unique_mix64(unique_hash64(key));
    uint64_t h2 = unique_mix64(h1 ^ UINT64_C(0x9e3779b97f4a7c15));
    if ((h2 & UINT64_C(1)) == 0) h2 |= UINT64_C(1);

    int maybe_seen = 1;
    for (size_t i = 0; i < st->bloom_hashes; i++) {
        size_t bit = (size_t)((h1 + (uint64_t)i * h2) % (uint64_t)st->bloom_bits);
        if (!bloom_get_bit(st, bit)) {
            maybe_seen = 0;
            break;
        }
    }
    for (size_t i = 0; i < st->bloom_hashes; i++) {
        size_t bit = (size_t)((h1 + (uint64_t)i * h2) % (uint64_t)st->bloom_bits);
        bloom_set_bit(st, bit);
    }
    return maybe_seen;
}

static int unique_write_error(tf_side_channels *side, const char *msg) {
    return tf_side_write_error(side, msg);
}

static int unique_limit_error(unique_state *st, tf_side_channels *side) {
    char msg[160];
    snprintf(msg, sizeof(msg),
             "unique: max_keys=%zu exceeded while tracking distinct keys",
             st->max_keys);
    return unique_write_error(side, msg);
}

static tf_batch *create_buffer_from_schema(const unique_state *st, size_t capacity) {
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

static size_t unique_estimated_row_bytes(const unique_state *st) {
    size_t bytes = 40;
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

static int ensure_ordinals(uint64_t **ord, size_t *cap, size_t need) {
    if (*cap >= need) return TF_OK;
    size_t new_cap = 0;
    if (tf_size_grow_pow2(*cap, need, 16, &new_cap) != TF_OK) return TF_ERROR;
    uint64_t *tmp = tf_reallocarray_checked(*ord, new_cap, sizeof(uint64_t));
    if (!tmp) return TF_ERROR;
    *ord = tmp;
    *cap = new_cap;
    return TF_OK;
}

static int init_spill_schema(unique_state *st, const tf_batch *in) {
    if (st->has_schema) {
        /* Both buffers use the same layout as the runs on disk. */
        if (tf_batch_reconcile_schema(st->buf, in, st->key_runs.count != 0) != TF_OK ||
            tf_batch_reconcile_schema(st->out_buf, in, st->key_runs.count != 0) != TF_OK) return TF_ERROR;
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

    if (st->n_key_cols > 0) {
        st->n_keys = st->n_key_cols;
        st->key_indices = tf_callocarray_checked(st->n_keys ? st->n_keys : 1, sizeof(int));
        if (!st->key_indices) return TF_ERROR;
        for (size_t k = 0; k < st->n_keys; k++) {
            int idx = tf_batch_col_index(in, st->key_cols[k]);
            if (idx < 0) {
                char msg[256];
                snprintf(msg, sizeof(msg), "unique: column '%s' not found",
                         st->key_cols[k] ? st->key_cols[k] : "");
                tf_set_last_error(msg);
                return TF_ERROR;
            }
            st->key_indices[k] = idx;
        }
    } else {
        st->n_keys = in->n_cols;
        st->key_indices = tf_callocarray_checked(st->n_keys ? st->n_keys : 1, sizeof(int));
        if (!st->key_indices) return TF_ERROR;
        for (size_t k = 0; k < st->n_keys; k++) st->key_indices[k] = (int)k;
    }

    if (st->configured_run_rows > 0) {
        st->run_rows = st->configured_run_rows;
    } else if (st->spill_memory_bytes > 0) {
        size_t row_bytes = unique_estimated_row_bytes(st);
        st->run_rows = st->spill_memory_bytes / (row_bytes * 4);
        if (st->run_rows < UNIQUE_MIN_RUN_ROWS) st->run_rows = UNIQUE_MIN_RUN_ROWS;
    } else {
        st->run_rows = UNIQUE_DEFAULT_RUN_ROWS;
    }
    st->buf = create_buffer_from_schema(st, st->run_rows);
    st->out_buf = create_buffer_from_schema(st, st->run_rows);
    if (!st->buf || !st->out_buf) return TF_ERROR;
    st->has_schema = 1;
    return TF_OK;
}

static int compare_batch_key_rows(const unique_state *st, const tf_batch *batch, size_t ra, size_t rb) {
    for (size_t k = 0; k < st->n_keys; k++) {
        int ci = st->key_indices[k];
        if (ci < 0) continue;
        int cmp = tf_compare_batch_key(batch, ra, rb, (size_t)ci, false);
        if (cmp != 0) return cmp;
    }
    uint64_t oa = st->buf_ordinals[ra], ob = st->buf_ordinals[rb];
    return (oa > ob) - (oa < ob);
}

typedef struct {
    const unique_state *st;
    int by_ordinal;
} unique_sort_ctx;

static int unique_compare_indices(const void *ctx, size_t a, size_t b) {
    const unique_sort_ctx *sort = (const unique_sort_ctx *)ctx;
    if (!sort->by_ordinal) return compare_batch_key_rows(sort->st, sort->st->buf, a, b);
    uint64_t oa = sort->st->out_ordinals[a];
    uint64_t ob = sort->st->out_ordinals[b];
    return (oa > ob) - (oa < ob);
}

static size_t *sorted_indices(size_t n, int by_ordinal, const unique_state *st) {
    size_t *idx = tf_mallocarray_checked(n ? n : 1, sizeof(size_t));
    if (!idx) return NULL;
    for (size_t i = 0; i < n; i++) idx[i] = i;
    unique_sort_ctx ctx = { .st = st, .by_ordinal = by_ordinal };
    tf_sort_indices(idx, n, unique_compare_indices, &ctx);
    return idx;
}

static int write_key_run(unique_state *st) {
    if (!st->buf || st->buf->n_rows == 0) return TF_OK;
    size_t *idx = sorted_indices(st->buf->n_rows, 0, st);
    if (!idx) return TF_ERROR;
    int rc = tf_spill_write_run(&st->key_runs, st->spill, "unique-key",
                                st->buf, st->buf_ordinals, idx,
                                st->buf->n_rows, &st->spilled_bytes);
    if (rc == TF_OK) st->spill_runs_created++;
    free(idx);
    if (rc != TF_OK) return TF_ERROR;
    tf_batch_free(st->buf);
    st->buf = create_buffer_from_schema(st, st->run_rows);
    st->buf_ordinal_cap = 0;
    free(st->buf_ordinals);
    st->buf_ordinals = NULL;
    return st->buf ? TF_OK : TF_ERROR;
}

static int write_output_run(unique_state *st) {
    if (!st->out_buf || st->out_buf->n_rows == 0) return TF_OK;
    size_t *idx = sorted_indices(st->out_buf->n_rows, 1, st);
    if (!idx) return TF_ERROR;
    int rc = tf_spill_write_run(&st->out_runs, st->spill, "unique-out",
                                st->out_buf, st->out_ordinals, idx,
                                st->out_buf->n_rows, &st->spilled_bytes);
    if (rc == TF_OK) st->spill_runs_created++;
    free(idx);
    if (rc != TF_OK) return TF_ERROR;
    tf_batch_free(st->out_buf);
    st->out_buf = create_buffer_from_schema(st, st->run_rows);
    st->out_ordinal_cap = 0;
    free(st->out_ordinals);
    st->out_ordinals = NULL;
    return st->out_buf ? TF_OK : TF_ERROR;
}

static int compare_spill_key_rows(const unique_state *st, const tf_spill_row *a, const tf_spill_row *b) {
    for (size_t k = 0; k < st->n_keys; k++) {
        int ci = st->key_indices[k];
        if (ci < 0) continue;
        size_t c = (size_t)ci;
        int cmp = tf_compare_key_cells(st->schema_types[c], a->nulls[c], &a->cells[c],
                                       st->schema_types[c], b->nulls[c], &b->cells[c]);
        if (cmp != 0) return cmp;
    }
    return (a->ordinal > b->ordinal) - (a->ordinal < b->ordinal);
}

static int spill_row_to_batch(const unique_state *st, tf_batch *out,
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

static int best_key_reader(const unique_state *st) {
    int best = -1;
    for (size_t i = 0; i < st->key_runs.count; i++) {
        const tf_spill_reader *r = &st->key_runs.readers[i];
        if (!r->has_row) continue;
        if (best < 0) { best = (int)i; continue; }
        int cmp = compare_spill_key_rows(st, &r->row, &st->key_runs.readers[best].row);
        if (cmp < 0 || (cmp == 0 && i < (size_t)best)) best = (int)i;
    }
    return best;
}

static int best_ordinal_reader(const unique_state *st) {
    int best = -1;
    for (size_t i = 0; i < st->out_runs.count; i++) {
        const tf_spill_reader *r = &st->out_runs.readers[i];
        if (!r->has_row) continue;
        if (best < 0) { best = (int)i; continue; }
        uint64_t a = r->row.ordinal;
        uint64_t b = st->out_runs.readers[best].row.ordinal;
        if (a < b || (a == b && i < (size_t)best)) best = (int)i;
    }
    return best;
}

static int append_selected_row(unique_state *st, const tf_spill_row *row) {
    size_t dst = st->out_buf->n_rows;
    if (ensure_ordinals(&st->out_ordinals, &st->out_ordinal_cap, dst + 1) != TF_OK) return TF_ERROR;
    if (spill_row_to_batch(st, st->out_buf, dst, row) != TF_OK) return TF_ERROR;
    st->out_ordinals[dst] = row->ordinal;
    if (tf_batch_expose_row(st->out_buf, dst) != TF_OK) return TF_ERROR;
    st->spill_distinct_rows++;
    if (st->out_buf->n_rows >= st->run_rows) return write_output_run(st);
    return TF_OK;
}

static int produce_output_runs(unique_state *st) {
    if (st->key_merge_done) return TF_OK;
    if (st->buf && st->buf->n_rows > 0 && write_key_run(st) != TF_OK) return TF_ERROR;
    if (st->buf) { tf_batch_free(st->buf); st->buf = NULL; }
    free(st->buf_ordinals); st->buf_ordinals = NULL; st->buf_ordinal_cap = 0;

    if (tf_spill_open_readers(&st->key_runs) != TF_OK) return TF_ERROR;
    for (;;) {
        int best = best_key_reader(st);
        if (best < 0) break;
        tf_spill_reader *reader = &st->key_runs.readers[best];
        char *key = encode_group_key(NULL, 0, st->schema_types, reader->row.cells,
                                     reader->row.nulls, st->key_indices, st->n_keys, true);
        if (!key) return TF_ERROR;
        int keep = !st->last_spill_key || strcmp(st->last_spill_key, key) != 0;
        if (keep) {
            size_t key_bytes_delta = 0;
            size_t new_spill_key_bytes = 0;
            if (tf_size_add(strlen(key), 1, &key_bytes_delta) != TF_OK ||
                tf_size_add(st->spill_key_bytes, key_bytes_delta,
                            &new_spill_key_bytes) != TF_OK) {
                free(key);
                return TF_ERROR;
            }
            free(st->last_spill_key);
            st->last_spill_key = key;
            st->spill_key_bytes = new_spill_key_bytes;
            key = NULL;
            if (append_selected_row(st, &reader->row) != TF_OK) { free(key); return TF_ERROR; }
        }
        free(key);
        int rc = tf_spill_reader_advance(reader);
        if (rc < 0) return TF_ERROR;
    }
    if (st->out_buf && st->out_buf->n_rows > 0 && write_output_run(st) != TF_OK) return TF_ERROR;
    tf_spill_runs_free(&st->key_runs);
    st->key_merge_done = 1;
    return TF_OK;
}

static int begin_output_merge(unique_state *st) {
    if (st->output_merge_started) return TF_OK;
    st->output_merge_started = 1;
    if (st->out_buf) { tf_batch_free(st->out_buf); st->out_buf = NULL; }
    free(st->out_ordinals); st->out_ordinals = NULL; st->out_ordinal_cap = 0;
    if (st->out_runs.count == 0) {
        tf_spill_cleanup(st->spill);
        st->spill = NULL;
        st->output_merge_done = 1;
        return TF_OK;
    }
    return tf_spill_open_readers(&st->out_runs);
}

static int output_next_batch(unique_state *st, tf_batch **out) {
    *out = NULL;
    if (produce_output_runs(st) != TF_OK) return TF_ERROR;
    if (begin_output_merge(st) != TF_OK) return TF_ERROR;
    if (st->output_merge_done) return TF_OK;

    tf_batch *ob = create_buffer_from_schema(st, st->output_batch_rows);
    if (!ob) return TF_ERROR;
    while (ob->n_rows < st->output_batch_rows) {
        int best = best_ordinal_reader(st);
        if (best < 0) break;
        tf_spill_reader *reader = &st->out_runs.readers[best];
        size_t out_row = ob->n_rows;
        if (spill_row_to_batch(st, ob, out_row, &reader->row) != TF_OK) { tf_batch_free(ob); return TF_ERROR; }
        if (tf_batch_expose_row(ob, out_row) != TF_OK) { tf_batch_free(ob); return TF_ERROR; }
        int rc = tf_spill_reader_advance(reader);
        if (rc < 0) { tf_batch_free(ob); return TF_ERROR; }
    }
    if (ob->n_rows == 0) {
        tf_batch_free(ob);
        tf_spill_runs_free(&st->out_runs);
        tf_spill_cleanup(st->spill);
        st->spill = NULL;
        st->output_merge_done = 1;
        return TF_OK;
    }
    st->spill_output_batches++;
    st->spill_output_rows += ob->n_rows;
    *out = ob;
    return TF_OK;
}

static size_t unique_prev_key_bytes(const unique_state *st) {
    return (st && st->have_prev_key && st->prev_key) ? strlen(st->prev_key) + 1 : 0;
}

static size_t unique_retained_state_bytes(const unique_state *st) {
    if (!st) return 0;
    if (st->use_spill) {
        size_t bytes = 0;
        if (st->buf) bytes += st->buf->capacity * (sizeof(uint64_t) + 16);
        if (st->out_buf) bytes += st->out_buf->capacity * (sizeof(uint64_t) + 16);
        bytes += st->key_runs.count * sizeof(tf_spill_reader) + st->out_runs.count * sizeof(tf_spill_reader);
        bytes += st->last_spill_key ? strlen(st->last_spill_key) + 1 : 0;
        return bytes;
    }
    if (st->sorted) return unique_prev_key_bytes(st);
    if (st->approximate) return st->bloom_bytes;
    return st->seen.key_bytes + st->seen.cap * sizeof(char *);
}

static int unique_check_state_bytes(unique_state *st, tf_side_channels *side) {
    if (!st || st->max_state_bytes == 0 || st->use_spill) return 0;
    size_t retained = unique_retained_state_bytes(st);
    if (retained <= st->max_state_bytes) return 0;
    char msg[192];
    snprintf(msg, sizeof(msg),
             "unique: max_state_bytes=%zu exceeded while tracking distinct keys (%zu bytes retained)",
             st->max_state_bytes, retained);
    if (unique_write_error(side, msg) != TF_OK) return -1;
    return -1;
}

static int unique_process_spill(unique_state *st, tf_batch *in) {
    if (init_spill_schema(st, in) != TF_OK) return TF_ERROR;
    for (size_t r = 0; r < in->n_rows; r++) {
        size_t dst = st->buf->n_rows;
        if (ensure_ordinals(&st->buf_ordinals, &st->buf_ordinal_cap, dst + 1) != TF_OK) return TF_ERROR;
        if (tf_batch_copy_row(st->buf, dst, in, r) != TF_OK) return TF_ERROR;
        st->buf_ordinals[dst] = st->next_ordinal++;
        if (tf_batch_expose_row(st->buf, dst) != TF_OK) return TF_ERROR;
        if (st->buf->n_rows >= st->run_rows && write_key_run(st) != TF_OK) return TF_ERROR;
    }
    return TF_OK;
}

static int unique_process(tf_step *self, tf_batch *in, tf_batch **out, tf_side_channels *side) {
    unique_state *st = self->state;
    *out = NULL;

    if (st->use_spill) return unique_process_spill(st, in);

    size_t n_keys;
    int *col_indices;
    if (st->n_key_cols > 0) {
        n_keys = st->n_key_cols;
        col_indices = tf_mallocarray_checked(n_keys, sizeof(int));
        if (!col_indices) return TF_ERROR;
        for (size_t k = 0; k < n_keys; k++) {
            int idx = tf_batch_col_index(in, st->key_cols[k]);
            if (idx < 0) {
                char msg[256];
                snprintf(msg, sizeof(msg), "unique: column '%s' not found",
                         st->key_cols[k] ? st->key_cols[k] : "");
                tf_set_last_error(msg);
                free(col_indices);
                return TF_ERROR;
            }
            col_indices[k] = idx;
        }
    } else {
        n_keys = in->n_cols;
        col_indices = tf_mallocarray_checked(n_keys, sizeof(int));
        if (!col_indices) return TF_ERROR;
        for (size_t k = 0; k < n_keys; k++) col_indices[k] = (int)k;
    }

    tf_batch *ob = tf_batch_create(in->n_cols, in->n_rows);
    if (!ob) { free(col_indices); return TF_ERROR; }
    if (tf_batch_clone_schema(ob, in) != TF_OK) { free(col_indices); tf_batch_free(ob); return TF_ERROR; }

    size_t out_row = 0;
    for (size_t r = 0; r < in->n_rows; r++) {
        char *key = encode_group_key(in, r, in->col_types, NULL, NULL,
                                     col_indices, n_keys, true);
        if (!key) { free(col_indices); tf_batch_free(ob); return TF_ERROR; }
        int emit_row = 0;
        if (st->sorted) {
            if (!st->have_prev_key || strcmp(st->prev_key, key) != 0) {
                free(st->prev_key);
                st->prev_key = key;
                key = NULL;
                st->have_prev_key = 1;
                if (unique_check_state_bytes(st, side) != 0) { free(col_indices); tf_batch_free(ob); return TF_ERROR; }
                emit_row = 1;
            }
        } else if (st->approximate) {
            if (unique_bloom_check_add(st, key)) {
                st->approx_filtered++;
            } else {
                st->approx_inserted++;
                emit_row = 1;
            }
        } else {
            if (!hs_contains(&st->seen, key) && st->max_keys > 0 && st->seen.count >= st->max_keys) {
                if (unique_limit_error(st, side) != TF_OK) {
                    free(key);
                    free(col_indices);
                    tf_batch_free(ob);
                    return TF_ERROR;
                }
                free(key);
                free(col_indices);
                tf_batch_free(ob);
                return TF_ERROR;
            }
            int inserted = hs_insert(&st->seen, key);
            if (inserted < 0) { free(key); free(col_indices); tf_batch_free(ob); return TF_ERROR; }
            if (inserted == 1 && unique_check_state_bytes(st, side) != 0) {
                free(key);
                free(col_indices);
                tf_batch_free(ob);
                return TF_ERROR;
            }
            emit_row = inserted == 1;
        }
        free(key);
        if (!emit_row) continue;
        if (tf_batch_copy_row(ob, out_row, in, r) != TF_OK) { free(col_indices); tf_batch_free(ob); return TF_ERROR; }
        if (tf_batch_expose_row(ob, out_row) != TF_OK) { free(col_indices); tf_batch_free(ob); return TF_ERROR; }
        out_row++;
    }
    free(col_indices);
    if (out_row > 0) *out = ob;
    else tf_batch_free(ob);
    return TF_OK;
}

static int unique_flush(tf_step *self, tf_batch **out, tf_side_channels *side) {
    (void)side;
    unique_state *st = self->state;
    *out = NULL;
    if (!st->use_spill) return TF_OK;
    return output_next_batch(st, out);
}

static int unique_flush_next(tf_step *self, tf_batch **out, tf_side_channels *side) {
    (void)side;
    unique_state *st = self->state;
    *out = NULL;
    if (!st->use_spill) return TF_OK;
    return output_next_batch(st, out);
}

static int unique_append_stats(tf_step *self, tf_buffer *out) {
    if (!self || !self->state || !out) return TF_ERROR;
    unique_state *st = self->state;
    size_t tracked_keys = st->use_spill ? st->spill_distinct_rows : (st->sorted ? (st->have_prev_key ? 1u : 0u) : (st->approximate ? st->approx_inserted : st->seen.count));
    size_t tracked_key_bytes = st->use_spill ? st->spill_key_bytes : (st->sorted ? unique_prev_key_bytes(st) : (st->approximate ? 0u : st->seen.key_bytes));
    size_t retained = unique_retained_state_bytes(st);
    char buf[360];
    snprintf(buf, sizeof(buf),
             ",\"tracked_keys\":%zu,\"tracked_key_bytes\":%zu,"
             "\"retained_state_bytes\":%zu,\"max_state_bytes\":%zu",
             tracked_keys, tracked_key_bytes, retained, st->max_state_bytes);
    if (tf_buffer_write_str(out, buf) != TF_OK) return TF_ERROR;
    if (st->approximate) {
        snprintf(buf, sizeof(buf),
                 ",\"approximate\":true,\"bloom_bytes\":%zu,"
                 "\"bloom_bits\":%zu,\"bloom_hashes\":%zu,"
                 "\"approx_inserted\":%zu,\"approx_filtered\":%zu",
                 st->bloom_bytes, st->bloom_bits, st->bloom_hashes,
                 st->approx_inserted, st->approx_filtered);
        return tf_buffer_write_str(out, buf);
    }
    if (st->use_spill) {
        snprintf(buf, sizeof(buf),
                 ",\"spill_bytes\":%zu,\"spill_runs\":%zu,"
                 "\"spill_output_batches\":%zu,\"spill_output_rows\":%zu,"
                 "\"spill_distinct_rows\":%zu",
                 st->spilled_bytes, st->spill_runs_created,
                 st->spill_output_batches, st->spill_output_rows,
                 st->spill_distinct_rows);
        return tf_buffer_write_str(out, buf);
    }
    return TF_OK;
}

static void unique_state_free(unique_state *st) {
    if (!st) return;
    if (st->key_cols) {
        for (size_t i = 0; i < st->n_key_cols; i++) free(st->key_cols[i]);
    }
    free(st->key_cols);
    free(st->prev_key);
    free(st->last_spill_key);
    free(st->bloom);
    hs_free(&st->seen);
    if (st->buf) tf_batch_free(st->buf);
    if (st->out_buf) tf_batch_free(st->out_buf);
    free(st->buf_ordinals);
    free(st->out_ordinals);
    tf_spill_runs_free(&st->key_runs);
    tf_spill_runs_free(&st->out_runs);
    for (size_t i = 0; i < st->n_schema_cols; i++) free(st->schema_names ? st->schema_names[i] : NULL);
    free(st->schema_names);
    free(st->schema_types);
    free(st->key_indices);
    tf_spill_cleanup(st->spill);
    free(st->spill_dir);
    free(st);
}

static void unique_destroy(tf_step *self) {
    if (self) unique_state_free(self->state);
    free(self);
}

tf_step *tf_unique_create(const cJSON *args) {
    unique_state *st = calloc(1, sizeof(unique_state));
    if (!st) return NULL;
    st->output_batch_rows = UNIQUE_DEFAULT_OUTPUT_ROWS;

    if (args) {
        cJSON *sorted = cJSON_GetObjectItemCaseSensitive(args, "sorted");
        st->sorted = cJSON_IsBool(sorted) && cJSON_IsTrue(sorted);

        int mode_approx = -1;
        cJSON *mode = cJSON_GetObjectItemCaseSensitive(args, "mode");
        if (mode) {
            if (!cJSON_IsString(mode) || !mode->valuestring) {
                tf_set_last_error("unique: mode must be exact or approx");
                unique_state_free(st);
                return NULL;
            }
            if (strcmp(mode->valuestring, "approx") == 0) {
                mode_approx = 1;
            } else if (strcmp(mode->valuestring, "exact") == 0) {
                mode_approx = 0;
            } else {
                tf_set_last_error("unique: mode must be exact or approx");
                unique_state_free(st);
                return NULL;
            }
        }
        cJSON *approx = cJSON_GetObjectItemCaseSensitive(args, "approx");
        if (approx) {
            if (!cJSON_IsBool(approx)) {
                tf_set_last_error("unique: approx must be true or false");
                unique_state_free(st);
                return NULL;
            }
            int approx_value = cJSON_IsTrue(approx) ? 1 : 0;
            if (mode_approx >= 0 && mode_approx != approx_value) {
                tf_set_last_error("unique: mode and approx conflict");
                unique_state_free(st);
                return NULL;
            }
            st->approximate = approx_value;
        } else if (mode_approx >= 0) {
            st->approximate = mode_approx;
        }

        size_t parsed_size = 0;
        int has_max_keys = tf_json_get_size_arg(args, "max_keys",
                                                1, TF_MAX_COUNT_ARG,
                                                &parsed_size, "unique");
        if (has_max_keys < 0) { unique_state_free(st); return NULL; }
        if (has_max_keys > 0) st->max_keys = parsed_size;

        int has_max_state = tf_json_get_size_arg(args, "max_state_bytes",
                                                 1, TF_MAX_STATE_BYTES,
                                                 &parsed_size, "unique");
        if (has_max_state < 0) { unique_state_free(st); return NULL; }
        if (has_max_state > 0) st->max_state_bytes = parsed_size;

        int has_bloom_bytes = tf_json_get_size_arg(args, "bloom_bytes",
                                                   1, TF_MAX_STATE_BYTES,
                                                   &parsed_size, "unique");
        if (has_bloom_bytes < 0) { unique_state_free(st); return NULL; }
        if (has_bloom_bytes > 0) st->bloom_bytes = parsed_size;

        int has_bloom_hashes = tf_json_get_size_arg(args, "bloom_hashes",
                                                    1, UNIQUE_MAX_BLOOM_HASHES,
                                                    &parsed_size, "unique");
        if (has_bloom_hashes < 0) { unique_state_free(st); return NULL; }
        if (has_bloom_hashes > 0) st->bloom_hashes = parsed_size;

        cJSON *spill_dir_j = cJSON_GetObjectItemCaseSensitive(args, "spill_dir");
        if (cJSON_IsString(spill_dir_j) && spill_dir_j->valuestring && spill_dir_j->valuestring[0]) {
            st->use_spill = 1;
            st->spill_dir = strdup(spill_dir_j->valuestring);
            if (!st->spill_dir) { unique_state_free(st); return NULL; }
            if (tf_spill_session_create(st->spill_dir, &st->spill) != TF_OK) { unique_state_free(st); return NULL; }
            int has_spill_memory = tf_json_get_size_arg(args, "spill_memory_bytes",
                                                        1, TF_MAX_SPILL_MEMORY_BYTES,
                                                        &parsed_size, "unique");
            if (has_spill_memory < 0) { unique_state_free(st); return NULL; }
            if (has_spill_memory > 0) st->spill_memory_bytes = parsed_size;
            int has_spill_rows = tf_json_get_size_arg(args, "spill_run_rows",
                                                      1, TF_MAX_SPILL_RUN_ROWS,
                                                      &parsed_size, "unique");
            if (has_spill_rows < 0) { unique_state_free(st); return NULL; }
            if (has_spill_rows > 0) st->configured_run_rows = parsed_size;
            int has_output_rows = tf_json_get_size_arg(args, "spill_output_rows",
                                                       1, TF_MAX_SPILL_OUTPUT_ROWS,
                                                       &parsed_size, "unique");
            if (has_output_rows < 0) { unique_state_free(st); return NULL; }
            if (has_output_rows > 0) st->output_batch_rows = parsed_size;
        }

        cJSON *columns = cJSON_GetObjectItemCaseSensitive(args, "columns");
        if (columns) {
            if (!cJSON_IsArray(columns)) {
                tf_set_last_error("unique: columns must be an array");
                unique_state_free(st);
                return NULL;
            }
            int n = cJSON_GetArraySize(columns);
            if (n > 0) {
                st->key_cols = tf_callocarray_checked((size_t)n, sizeof(char *));
                if (!st->key_cols) { unique_state_free(st); return NULL; }
                st->n_key_cols = (size_t)n;
                for (int i = 0; i < n; i++) {
                    cJSON *item = cJSON_GetArrayItem(columns, i);
                    if (!cJSON_IsString(item) || !item->valuestring || item->valuestring[0] == '\0') {
                        tf_set_last_error("unique: column names must be non-empty strings");
                        unique_state_free(st);
                        return NULL;
                    }
                    st->key_cols[i] = strdup(item->valuestring);
                    if (!st->key_cols[i]) { unique_state_free(st); return NULL; }
                }
            }
        }
    }

    if (st->approximate) {
        if (st->sorted) {
            tf_set_last_error("unique: mode=approx and sorted=true are mutually exclusive");
            unique_state_free(st);
            return NULL;
        }
        if (st->use_spill) {
            tf_set_last_error("unique: mode=approx and spill_dir are mutually exclusive");
            unique_state_free(st);
            return NULL;
        }
        if (st->max_keys > 0 || st->max_state_bytes > 0) {
            tf_set_last_error("unique: mode=approx uses bloom_bytes, not max_keys or max_state_bytes");
            unique_state_free(st);
            return NULL;
        }
        if (st->bloom_bytes == 0) st->bloom_bytes = UNIQUE_DEFAULT_BLOOM_BYTES;
        if (st->bloom_hashes == 0) st->bloom_hashes = UNIQUE_DEFAULT_BLOOM_HASHES;
        if (tf_size_mul(st->bloom_bytes, 8, &st->bloom_bits) != TF_OK ||
            st->bloom_bits == 0) {
            tf_set_last_error("unique: bloom_bytes overflow");
            unique_state_free(st);
            return NULL;
        }
        st->bloom = tf_callocarray_checked(st->bloom_bytes, sizeof(uint8_t));
        if (!st->bloom) { unique_state_free(st); return NULL; }
    } else if (st->bloom_bytes > 0 || st->bloom_hashes > 0) {
        tf_set_last_error("unique: bloom_bytes and bloom_hashes require mode=approx");
        unique_state_free(st);
        return NULL;
    }
    if (st->use_spill && st->sorted) {
        tf_set_last_error("unique: spill_dir and sorted=true are mutually exclusive");
        unique_state_free(st);
        return NULL;
    }
    if (!st->sorted && !st->use_spill && !st->approximate && hs_init(&st->seen, 256) != 0) { unique_state_free(st); return NULL; }

    tf_step *step = calloc(1, sizeof(tf_step));
    if (!step) { unique_state_free(st); return NULL; }
    step->process = unique_process;
    step->flush = unique_flush;
    step->flush_next = st->use_spill ? unique_flush_next : NULL;
    step->append_stats = unique_append_stats;
    step->destroy = unique_destroy;
    step->state = st;
    return step;
}
