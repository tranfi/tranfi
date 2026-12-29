/*
 * op_set.c -- Left-streaming row-set membership operations.
 *
 * intersect file.csv [columns=...] keeps distinct left rows whose key exists
 * in the lookup file. setdiff file.csv [columns=...] keeps distinct left rows
 * whose key does not exist in the lookup file. union file.csv keeps distinct
 * rows across input and file under an emitted-key cap. union-all file.csv
 * appends all rows and streams the file at finish.
 */

#include "group_key.h"
#include "spill.h"
#include "cJSON.h"
#include <stdlib.h>
#include <string.h>
#include <stdio.h>
#include <limits.h>
#include <errno.h>
#include <stdint.h>
#include <unistd.h>

#define SET_DEFAULT_RUN_ROWS 8192
#define SET_DEFAULT_OUTPUT_ROWS 1024
#define SET_MIN_RUN_ROWS 16

typedef struct {
    char *key;
    size_t count;
} set_bucket;

typedef struct {
    tf_key_value *values;
    size_t n;
    int valid;
} set_key_tuple;

typedef struct {
    set_bucket *buckets;
    size_t      n_buckets;
    size_t      count;
    size_t      key_bytes;
} set_hash_map;

typedef struct {
    char   *file;
    char   *validated_file;
    char  **columns;
    size_t  n_columns;
    size_t  max_lookup_rows;
    size_t  max_lookup_keys;
    size_t  max_lookup_bytes;
    size_t  max_output_keys;
    size_t  max_state_bytes;
    int     mode; /* 0=intersect, 1=setdiff, 2=union, 3=union-all, 4=intersect-all, 5=setdiff-all */
    int     sorted;
    int     loaded;
    int     use_spill;

    char   *spill_dir;
    tf_spill_session *spill;
    size_t  spill_memory_bytes;
    size_t  configured_run_rows;
    size_t  run_rows;
    size_t  output_batch_rows;

    int      spill_has_schema;
    char   **spill_schema_names;
    tf_type *spill_schema_types;
    size_t   spill_n_cols;

    tf_batch *spill_left_buf;
    tf_batch *spill_lookup_buf;
    tf_batch *spill_out_buf;
    uint64_t *spill_left_ordinals;
    uint64_t *spill_lookup_ordinals;
    uint64_t *spill_out_ordinals;
    size_t    spill_left_ordinal_cap;
    size_t    spill_lookup_ordinal_cap;
    size_t    spill_out_ordinal_cap;
    uint64_t  spill_next_left_ordinal;
    uint64_t  spill_next_lookup_ordinal;

    tf_spill_runs left_runs;
    tf_spill_runs lookup_runs;
    tf_spill_runs out_runs;
    size_t    spill_left_run_seq;
    size_t    spill_lookup_run_seq;
    size_t    spill_out_run_seq;

    int       spill_lookup_loaded;
    int       spill_key_merge_done;
    int       spill_output_merge_started;
    int       spill_output_merge_done;
    char     *spill_last_lookup_key;
    char     *spill_last_left_key;

    size_t    spill_bytes;
    size_t    spill_runs;
    size_t    spill_output_batches;
    size_t    spill_output_rows;
    size_t    spill_distinct_rows;
    size_t    spill_kept_rows;
    size_t    lookup_rows;
    size_t    spill_lookup_keys;
    size_t    spill_lookup_key_bytes;

    int      union_schema_ready;
    char   **union_col_names;
    tf_type *union_col_types;
    size_t   union_n_cols;
    int     *union_right_cols;
    size_t   union_file_rows;
    tf_batch *union_sorted_right_row;

    int    *left_cols;
    int    *right_cols;
    size_t  n_key_cols;
    char  **key_names;
    tf_type *key_types;

    set_hash_map lookup;
    set_hash_map emitted;

    FILE       *lookup_file;
    tf_decoder *lookup_decoder;
    tf_batch  **lookup_batches;
    size_t      lookup_n_batches;
    size_t      lookup_batch_index;
    tf_batch   *sorted_current;
    size_t      sorted_row;
    int         lookup_flushed;
    int         sorted_have_row;
    int         lookup_exhausted;
    int         lookup_bound;
    size_t      lookup_bytes;
    set_key_tuple prev_lookup_key;
    set_key_tuple current_lookup_key;
    set_key_tuple prev_left_key;
    size_t sorted_current_lookup_count;
    size_t sorted_left_run_count;
} set_state;

static size_t set_map_retained_bytes(const set_hash_map *m);
static size_t set_retained_state_bytes(const set_state *st);
static int set_check_state_bytes(const set_state *st, tf_side_channels *side);
static int set_spill_produce_union_output_runs(set_state *st, tf_side_channels *side);
static int set_next_batch(set_state *st, tf_batch **out, tf_side_channels *side);
static int set_spill_process_union_file_batch(set_state *st, const tf_batch *batch,
                                              tf_side_channels *side);
static void set_close_file(set_state *st);

static void set_key_tuple_clear(set_key_tuple *t) {
    if (!t) return;
    for (size_t i = 0; i < t->n; i++) tf_key_value_clear(&t->values[i]);
    free(t->values);
    memset(t, 0, sizeof(*t));
}

static const char *set_mode_name(int mode) {
    switch (mode) {
        case 0: return "intersect";
        case 1: return "setdiff";
        case 2: return "union";
        case 3: return "union-all";
        case 4: return "intersect-all";
        case 5: return "setdiff-all";
        default: return "set op";
    }
}

static int set_key_tuple_set_from_row(set_key_tuple *dst, const tf_batch *b,
                                      size_t row, const int *cols, size_t n_cols) {
    if (!dst || !b || (!cols && n_cols > 0)) return TF_ERROR;
    set_key_tuple_clear(dst);
    dst->values = tf_callocarray_checked(n_cols ? n_cols : 1, sizeof(tf_key_value));
    if (!dst->values) return TF_ERROR;
    dst->n = n_cols;
    dst->valid = 1;
    for (size_t i = 0; i < n_cols; i++) {
        if (tf_key_value_set(&dst->values[i], b, row, cols[i]) != TF_OK) return TF_ERROR;
    }
    return TF_OK;
}

static int set_key_tuple_copy(set_key_tuple *dst, const set_key_tuple *src) {
    if (!dst || !src || !src->valid) return TF_ERROR;
    set_key_tuple_clear(dst);
    dst->values = tf_callocarray_checked(src->n ? src->n : 1, sizeof(tf_key_value));
    if (!dst->values) return TF_ERROR;
    dst->n = src->n;
    dst->valid = 1;
    for (size_t i = 0; i < src->n; i++) {
        if (tf_key_value_copy(&dst->values[i], &src->values[i]) != TF_OK) return TF_ERROR;
    }
    return TF_OK;
}

static int set_key_tuple_compare(const set_key_tuple *a, const set_key_tuple *b, int *cmp) {
    if (!a || !b || !cmp || !a->valid || !b->valid || a->n != b->n) return TF_ERROR;
    for (size_t i = 0; i < a->n; i++) {
        const tf_key_value *x = &a->values[i], *y = &b->values[i];
        int c = x->is_null - y->is_null;
        if (!x->is_null && !y->is_null && tf_key_value_compare(x, y, &c) != TF_OK) return TF_ERROR;
        if (c != 0) { *cmp = c; return TF_OK; }
    }
    *cmp = 0;
    return TF_OK;
}

static int set_map_init(set_hash_map *m, size_t hint) {
    size_t n = 64;
    size_t target = 0;
    if (tf_size_mul(hint, 2, &target) != TF_OK) return TF_ERROR;
    while (n < target) {
        if (n > SIZE_MAX / 2) return TF_ERROR;
        n *= 2;
    }
    m->buckets = tf_callocarray_checked(n, sizeof(set_bucket));
    if (!m->buckets) return TF_ERROR;
    m->n_buckets = n;
    m->count = 0;
    m->key_bytes = 0;
    return TF_OK;
}

static void set_map_free(set_hash_map *m) {
    if (!m->buckets) return;
    for (size_t i = 0; i < m->n_buckets; i++) free(m->buckets[i].key);
    free(m->buckets);
    m->buckets = NULL;
    m->n_buckets = 0;
    m->count = 0;
    m->key_bytes = 0;
}

static void set_free_string_array(char **items, size_t n) {
    if (!items) return;
    for (size_t i = 0; i < n; i++) free(items[i]);
    free(items);
}

static int set_map_rehash(set_hash_map *m) {
    set_hash_map next = {0};
    if (set_map_init(&next, m->n_buckets) != TF_OK) return TF_ERROR;
    for (size_t i = 0; i < m->n_buckets; i++) {
        char *key = m->buckets[i].key;
        if (!key) continue;
        uint64_t h = group_hash(key);
        size_t idx = h & (next.n_buckets - 1);
        while (next.buckets[idx].key)
            idx = (idx + 1) & (next.n_buckets - 1);
        next.buckets[idx] = m->buckets[i];
        next.count++;
        m->buckets[i].key = NULL;
    }
    next.key_bytes = m->key_bytes;
    set_map_free(m);
    *m = next;
    return TF_OK;
}

/* Half-full at most, so probing always reaches an empty slot. */
static set_bucket *set_map_slot(const set_hash_map *m, const char *key) {
    size_t i = group_hash(key) & (m->n_buckets - 1);
    while (m->buckets[i].key && strcmp(m->buckets[i].key, key))
        i = (i + 1) & (m->n_buckets - 1);
    return &m->buckets[i];
}

TF_WARN_UNUSED static int set_write_error(tf_side_channels *side, const char *msg) {
    return tf_side_write_error(side, msg);
}

TF_WARN_UNUSED static int set_limit_error(tf_side_channels *side, const char *op,
                                          const char *field, size_t limit, size_t actual) {
    char msg[224];
    snprintf(msg, sizeof(msg), "%s: %s=%zu exceeded (%zu)", op, field, limit, actual);
    return set_write_error(side, msg);
}

static int set_map_insert_owned(set_hash_map *m, char *key, size_t max_keys,
                                const char *op, const char *field,
                                tf_side_channels *side, int *inserted) {
    *inserted = 0;
    set_bucket *slot = set_map_slot(m, key);
    if (slot->key) {
        free(key);
        if (slot->count == SIZE_MAX) return TF_ERROR;
        ++slot->count;
        return TF_OK;
    }
    if (max_keys && m->count >= max_keys) {
        free(key);
        if (set_limit_error(side, op, field, max_keys, m->count + 1) != TF_OK) return TF_ERROR;
        return TF_ERROR;
    }
    if (m->count >= m->n_buckets / 2) {
        if (set_map_rehash(m) != TF_OK) { free(key); return TF_ERROR; }
        slot = set_map_slot(m, key);
    }
    size_t key_len = 0;
    size_t new_key_bytes = 0;
    if (tf_size_add(strlen(key), 1, &key_len) != TF_OK ||
        tf_size_add(m->key_bytes, key_len, &new_key_bytes) != TF_OK) {
        free(key);
        return TF_ERROR;
    }
    *slot = (set_bucket){.key = key, .count = 1};
    m->count++;
    m->key_bytes = new_key_bytes;
    *inserted = 1;
    return TF_OK;
}

static int set_map_decrement_if_present(set_hash_map *m, const char *key) {
    set_bucket *bucket = set_map_slot(m, key);
    if (!bucket->count) return 0;
    bucket->count--;
    return 1;
}

static int set_column_error(const set_state *st, tf_side_channels *side,
                            const char *reason, const char *name) {
    char msg[256];
    snprintf(msg, sizeof(msg), "%s: %s '%s'", set_mode_name(st->mode), reason, name);
    if (set_write_error(side, msg) != TF_OK) return TF_ERROR;
    return TF_ERROR;
}

/* A blank CSV sample defaults to string, but supplies no ordering evidence. */
static tf_type set_input_key_type(const tf_batch *b, size_t c) {
    if (b->declared_text && b->declared_text[c]) return TF_TYPE_STRING;
    return b->nulls[c] && memchr(b->nulls[c], 0, b->n_rows) ? b->col_types[c] : TF_TYPE_NULL;
}

/* Bind every key component before comparing rows. In a sorted merge an
 * earlier component can decide every comparison and hide a later mismatch. */
static int set_prepare_keys(set_state *st, const tf_batch *left, tf_side_channels *side) {
    size_t n = st->n_columns ? st->n_columns : left->n_cols;
    st->n_key_cols = n;
    st->left_cols = tf_callocarray_checked(n ? n : 1, sizeof(int));
    st->right_cols = tf_callocarray_checked(n ? n : 1, sizeof(int));
    st->key_names = tf_callocarray_checked(n ? n : 1, sizeof(char *));
    st->key_types = tf_callocarray_checked(n ? n : 1, sizeof(tf_type));
    if (!st->left_cols || !st->right_cols || !st->key_names || !st->key_types) return TF_ERROR;
    for (size_t i = 0; i < n; ++i) {
        const char *name = st->n_columns ? st->columns[i] : left->col_names[i];
        int c = st->n_columns ? tf_batch_col_index(left, name) : (int)i;
        if (c < 0) return set_column_error(st, side, "missing input column", name);
        st->left_cols[i] = c;
        st->key_names[i] = tf_strdup_checked(name);
        if (!st->key_names[i]) return TF_ERROR;
        st->key_types[i] = set_input_key_type(left, (size_t)c);
    }
    return TF_OK;
}

static int set_check_keys(set_state *st, const tf_batch *batch, int lookup,
                          tf_side_channels *side) {
    for (size_t i = 0; i < st->n_key_cols; ++i) {
        const char *name = st->key_names[i];
        if (lookup && !st->lookup_bound) {
            int c = tf_batch_col_index(batch, name);
            if (c < 0) return set_column_error(st, side, "missing lookup column", name);
            st->right_cols[i] = c;
        }
        size_t c = lookup ? st->right_cols[i] : st->left_cols[i];
        if (c >= batch->n_cols || strcmp(batch->col_names[c], name))
            return set_column_error(st, side, "key column changed at", name);
        tf_type type = batch->col_types[c];
        tf_type expected = st->key_types[i];
        /* Spill reads the entire input first and needs the physical lookup
         * type for its runs. A streaming reader may still see either key. */
        if (type != expected && !(lookup && st->use_spill) &&
            set_input_key_type(batch, c) == TF_TYPE_NULL) continue;
        if (type != TF_TYPE_NULL && expected != TF_TYPE_NULL && !tf_key_types_compatible(expected, type))
            return set_column_error(st, side, "input and lookup key types differ for column", name);
        /* Keep the lookup's physical type. Converting a key to the other
         * side's type can round distinct integer IDs to the same float. */
        if (lookup || expected == TF_TYPE_NULL) st->key_types[i] = type;
    }
    if (lookup) st->lookup_bound = 1;
    return TF_OK;
}

static int set_ensure_ordinals(uint64_t **ord, size_t *cap, size_t need) {
    if (*cap >= need) return TF_OK;
    size_t new_cap = 0;
    if (tf_size_grow_pow2(*cap, need, 16, &new_cap) != TF_OK) return TF_ERROR;
    uint64_t *tmp = tf_reallocarray_checked(*ord, new_cap, sizeof(uint64_t));
    if (!tmp) return TF_ERROR;
    *ord = tmp;
    *cap = new_cap;
    return TF_OK;
}

static tf_batch *set_spill_create_batch_from_schema(size_t n_cols, char **names,
                                                    const tf_type *types, size_t rows) {
    tf_batch *b = tf_batch_create(n_cols, rows ? rows : 1);
    if (!b) return NULL;
    for (size_t c = 0; c < n_cols; c++) {
        if (tf_batch_set_schema(b, c, names[c], types[c]) != TF_OK) {
            tf_batch_free(b);
            return NULL;
        }
    }
    return b;
}

static tf_batch *set_spill_create_left_batch(const set_state *st, size_t rows) {
    return set_spill_create_batch_from_schema(st->spill_n_cols, st->spill_schema_names,
                                              st->spill_schema_types, rows);
}

static tf_batch *set_spill_create_lookup_batch(const set_state *st, size_t rows) {
    tf_batch *b = tf_batch_create(st->n_key_cols, rows ? rows : 1);
    if (!b) return NULL;
    for (size_t k = 0; k < st->n_key_cols; k++) {
        if (tf_batch_set_schema(b, k, st->key_names[k], st->key_types[k]) != TF_OK) {
            tf_batch_free(b);
            return NULL;
        }
    }
    return b;
}

static size_t set_spill_estimated_row_bytes_for_types(const tf_type *types, size_t n_cols) {
    size_t bytes = 40;
    for (size_t c = 0; c < n_cols; c++) {
        bytes += 1;
        switch (types[c]) {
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

static int set_spill_init_schema(set_state *st, const tf_batch *in, tf_side_channels *side) {
    if (st->spill_has_schema) {
        int frozen = st->left_runs.count != 0;
        if (tf_batch_reconcile_schema(st->spill_left_buf, in, frozen) != TF_OK ||
            tf_batch_reconcile_schema(st->spill_out_buf, in, frozen) != TF_OK) return TF_ERROR;
        memcpy(st->spill_schema_types, in->col_types, in->n_cols * sizeof(tf_type));
        for (size_t i = 0; i < st->n_key_cols; ++i) {
            tf_type type = set_input_key_type(in, st->left_cols[i]);
            if (type != TF_TYPE_NULL) st->key_types[i] = type;
        }
        return TF_OK;
    }
    if (set_prepare_keys(st, in, side) != TF_OK) return TF_ERROR;
    size_t n_cols = in->n_cols;
    char **schema_names = tf_callocarray_checked(n_cols ? n_cols : 1, sizeof(char *));
    tf_type *schema_types = tf_callocarray_checked(n_cols ? n_cols : 1, sizeof(tf_type));
    tf_batch *left_buf = NULL;
    tf_batch *out_buf = NULL;
    if (!schema_names || !schema_types) goto fail;
    for (size_t c = 0; c < in->n_cols; c++) {
        schema_names[c] = strdup(in->col_names[c] ? in->col_names[c] : "");
        if (!schema_names[c]) goto fail;
        schema_types[c] = in->col_types[c];
    }

    size_t run_rows = SET_DEFAULT_RUN_ROWS;
    if (st->configured_run_rows > 0) {
        run_rows = st->configured_run_rows;
    } else if (st->spill_memory_bytes > 0) {
        size_t row_bytes = set_spill_estimated_row_bytes_for_types(schema_types, n_cols);
        run_rows = st->spill_memory_bytes / (row_bytes * 4);
        if (run_rows < SET_MIN_RUN_ROWS) run_rows = SET_MIN_RUN_ROWS;
    }
    size_t output_batch_rows = st->output_batch_rows == 0 ? SET_DEFAULT_OUTPUT_ROWS : st->output_batch_rows;
    left_buf = set_spill_create_batch_from_schema(n_cols, schema_names, schema_types, run_rows);
    out_buf = set_spill_create_batch_from_schema(n_cols, schema_names, schema_types, run_rows);
    if (!left_buf || !out_buf) goto fail;

    st->spill_n_cols = n_cols;
    st->spill_schema_names = schema_names;
    st->spill_schema_types = schema_types;
    st->run_rows = run_rows;
    st->output_batch_rows = output_batch_rows;
    st->spill_left_buf = left_buf;
    st->spill_out_buf = out_buf;
    st->spill_has_schema = 1;
    return TF_OK;

fail:
    set_free_string_array(schema_names, n_cols);
    free(schema_types);
    if (left_buf) tf_batch_free(left_buf);
    if (out_buf) tf_batch_free(out_buf);
    return TF_ERROR;
}

static int set_spill_compare_batch_key_rows(const set_state *st, const tf_batch *b, size_t ra, size_t rb, int lookup) {
    for (size_t k = 0; k < st->n_key_cols; k++) {
        size_t ca = lookup ? k : (size_t)st->left_cols[k];
        int cmp = tf_compare_batch_key(b, ra, rb, ca, false);
        if (cmp != 0) return cmp;
    }
    return 0;
}

typedef struct {
    const set_state *st;
    const tf_batch *batch;
    const uint64_t *ordinals;
    int kind;
} set_spill_sort_ctx;

static int set_spill_compare_indices(const void *ctx, size_t a, size_t b) {
    const set_spill_sort_ctx *sort = (const set_spill_sort_ctx *)ctx;
    if (sort->kind == 2) {
        uint64_t oa = sort->ordinals[a], ob = sort->ordinals[b];
        return (oa > ob) - (oa < ob);
    }
    int cmp = set_spill_compare_batch_key_rows(sort->st, sort->batch, a, b, sort->kind == 1);
    if (cmp != 0) return cmp;
    uint64_t oa = sort->ordinals[a], ob = sort->ordinals[b];
    return (oa > ob) - (oa < ob);
}

static size_t *set_spill_sorted_indices(const set_state *st, const tf_batch *b,
                                        const uint64_t *ordinals, int kind) {
    size_t *idx = tf_mallocarray_checked(b->n_rows ? b->n_rows : 1, sizeof(size_t));
    if (!idx) return NULL;
    for (size_t i = 0; i < b->n_rows; i++) idx[i] = i;
    set_spill_sort_ctx ctx = { .st = st, .batch = b, .ordinals = ordinals, .kind = kind };
    tf_sort_indices(idx, b->n_rows, set_spill_compare_indices, &ctx);
    return idx;
}

static int set_spill_write_left_run(set_state *st) {
    if (!st->spill_left_buf || st->spill_left_buf->n_rows == 0) return TF_OK;
    size_t *idx = set_spill_sorted_indices(st, st->spill_left_buf, st->spill_left_ordinals, 0);
    if (!idx) return TF_ERROR;
    int rc = tf_spill_write_run(&st->left_runs, st->spill, "set-left",
                                st->spill_left_buf, st->spill_left_ordinals, idx,
                                st->spill_left_buf->n_rows, &st->spill_bytes);
    if (rc == TF_OK) st->spill_runs++;
    free(idx);
    if (rc != TF_OK) return TF_ERROR;
    tf_batch_free(st->spill_left_buf);
    st->spill_left_buf = set_spill_create_left_batch(st, st->run_rows);
    free(st->spill_left_ordinals); st->spill_left_ordinals = NULL; st->spill_left_ordinal_cap = 0;
    return st->spill_left_buf ? TF_OK : TF_ERROR;
}

static int set_spill_write_lookup_run(set_state *st) {
    if (!st->spill_lookup_buf || st->spill_lookup_buf->n_rows == 0) return TF_OK;
    size_t *idx = set_spill_sorted_indices(st, st->spill_lookup_buf, st->spill_lookup_ordinals, 1);
    if (!idx) return TF_ERROR;
    int rc = tf_spill_write_run(&st->lookup_runs, st->spill, "set-lookup",
                                st->spill_lookup_buf, st->spill_lookup_ordinals, idx,
                                st->spill_lookup_buf->n_rows, &st->spill_bytes);
    if (rc == TF_OK) st->spill_runs++;
    free(idx);
    if (rc != TF_OK) return TF_ERROR;
    tf_batch_free(st->spill_lookup_buf);
    st->spill_lookup_buf = set_spill_create_lookup_batch(st, st->run_rows);
    free(st->spill_lookup_ordinals); st->spill_lookup_ordinals = NULL; st->spill_lookup_ordinal_cap = 0;
    return st->spill_lookup_buf ? TF_OK : TF_ERROR;
}

static int set_spill_write_output_run(set_state *st) {
    if (!st->spill_out_buf || st->spill_out_buf->n_rows == 0) return TF_OK;
    size_t *idx = set_spill_sorted_indices(st, st->spill_out_buf, st->spill_out_ordinals, 2);
    if (!idx) return TF_ERROR;
    int rc = tf_spill_write_run(&st->out_runs, st->spill, "set-out",
                                st->spill_out_buf, st->spill_out_ordinals, idx,
                                st->spill_out_buf->n_rows, &st->spill_bytes);
    if (rc == TF_OK) st->spill_runs++;
    free(idx);
    if (rc != TF_OK) return TF_ERROR;
    tf_batch_free(st->spill_out_buf);
    st->spill_out_buf = set_spill_create_left_batch(st, st->run_rows);
    free(st->spill_out_ordinals); st->spill_out_ordinals = NULL; st->spill_out_ordinal_cap = 0;
    return st->spill_out_buf ? TF_OK : TF_ERROR;
}

static int set_spill_compare_key_rows(const set_state *st, const tf_spill_row *a, int kind_a,
                                      const tf_spill_row *b, int kind_b) {
    const tf_type *ta = kind_a == 1 ? st->key_types : st->spill_schema_types;
    const tf_type *tb = kind_b == 1 ? st->key_types : st->spill_schema_types;
    for (size_t k = 0; k < st->n_key_cols; k++) {
        size_t ca = kind_a == 1 ? k : (size_t)st->left_cols[k];
        size_t cb = kind_b == 1 ? k : (size_t)st->left_cols[k];
        int cmp = tf_compare_key_cells(ta[ca], a->nulls[ca], &a->cells[ca],
                                       tb[cb], b->nulls[cb], &b->cells[cb]);
        if (cmp != 0) return cmp;
    }
    return 0;
}

static char *set_spill_build_key(const set_state *st, const tf_spill_row *row, int kind) {
    /* Lookup runs store only the projected keys, in key order. */
    return build_spill_group_key(kind == 1 ? st->key_types : st->spill_schema_types,
                                 row->cells, row->nulls, kind == 1 ? NULL : st->left_cols,
                                 st->n_key_cols);
}

static int set_spill_best_reader(const set_state *st, int kind) {
    tf_spill_reader *readers;
    size_t n_readers;
    if (kind == 0) { readers = st->left_runs.readers; n_readers = st->left_runs.count; }
    else if (kind == 1) { readers = st->lookup_runs.readers; n_readers = st->lookup_runs.count; }
    else { readers = st->out_runs.readers; n_readers = st->out_runs.count; }
    int best = -1;
    for (size_t i = 0; i < n_readers; i++) {
        tf_spill_reader *r = &readers[i];
        if (!r->has_row) continue;
        if (best < 0) { best = (int)i; continue; }
        int cmp;
        if (kind == 2) {
            uint64_t a = r->row.ordinal, b = readers[best].row.ordinal;
            cmp = (a > b) - (a < b);
        } else {
            cmp = set_spill_compare_key_rows(st, &r->row, kind, &readers[best].row, kind);
            if (cmp == 0) cmp = (r->row.ordinal > readers[best].row.ordinal) - (r->row.ordinal < readers[best].row.ordinal);
        }
        if (cmp < 0 || (cmp == 0 && i < (size_t)best)) best = (int)i;
    }
    return best;
}

static int set_spill_row_to_batch(const set_state *st, tf_batch *out, size_t dst_row,
                                  const tf_spill_row *row) {
    if (tf_batch_ensure_capacity(out, dst_row + 1) != TF_OK) return TF_ERROR;
    for (size_t c = 0; c < st->spill_n_cols; c++) {
        if (tf_batch_set_owned_cell_value(out, dst_row, c, st->spill_schema_types[c],
                                          row->nulls[c], &row->cells[c]) != TF_OK)
            return TF_ERROR;
    }
    return TF_OK;
}

static int set_spill_count_lookup_key(set_state *st, const tf_spill_row *row, tf_side_channels *side) {
    char *key = set_spill_build_key(st, row, 1);
    if (!key) return TF_ERROR;
    if (!st->spill_last_lookup_key || strcmp(st->spill_last_lookup_key, key) != 0) {
        if (st->max_lookup_keys > 0 && st->spill_lookup_keys >= st->max_lookup_keys) {
            int err_rc = set_limit_error(side, set_mode_name(st->mode), "max_lookup_keys",
                                         st->max_lookup_keys, st->spill_lookup_keys + 1);
            free(key);
            if (err_rc != TF_OK) return TF_ERROR;
            return TF_ERROR;
        }
        size_t key_bytes_delta = 0;
        size_t new_spill_lookup_key_bytes = 0;
        if (tf_size_add(strlen(key), 1, &key_bytes_delta) != TF_OK ||
            tf_size_add(st->spill_lookup_key_bytes, key_bytes_delta,
                        &new_spill_lookup_key_bytes) != TF_OK) {
            free(key);
            return TF_ERROR;
        }
        free(st->spill_last_lookup_key);
        st->spill_last_lookup_key = key;
        key = NULL;
        st->spill_lookup_keys++;
        st->spill_lookup_key_bytes = new_spill_lookup_key_bytes;
    }
    free(key);
    return TF_OK;
}

static int set_spill_append_selected_row(set_state *st, const tf_spill_row *row) {
    size_t dst = st->spill_out_buf->n_rows;
    if (set_spill_row_to_batch(st, st->spill_out_buf, dst, row) != TF_OK) return TF_ERROR;
    if (set_ensure_ordinals(&st->spill_out_ordinals, &st->spill_out_ordinal_cap, dst + 1) != TF_OK) return TF_ERROR;
    st->spill_out_ordinals[dst] = row->ordinal;
    if (tf_batch_expose_row(st->spill_out_buf, dst) != TF_OK) return TF_ERROR;
    st->spill_kept_rows++;
    if (st->mode != 4 && st->mode != 5) st->spill_distinct_rows++;
    if (st->spill_out_buf->n_rows >= st->run_rows) return set_spill_write_output_run(st);
    return TF_OK;
}

static int set_spill_process_lookup_batch(set_state *st, const tf_batch *batch) {
    if (!st->spill_lookup_buf) {
        st->spill_lookup_buf = set_spill_create_lookup_batch(st, st->run_rows);
        if (!st->spill_lookup_buf) return TF_ERROR;
    } else {
        for (size_t k = 0; k < st->n_key_cols; k++)
            if (tf_batch_reconcile_column(st->spill_lookup_buf, k, st->key_types[k],
                                          st->lookup_runs.count != 0) != TF_OK) return TF_ERROR;
    }
    for (size_t r = 0; r < batch->n_rows; r++) {
        size_t dst = st->spill_lookup_buf->n_rows;
        if (tf_batch_ensure_capacity(st->spill_lookup_buf, dst + 1) != TF_OK) return TF_ERROR;
        for (size_t k = 0; k < st->n_key_cols; k++) {
            int rc = st->right_cols[k];
            if (tf_batch_copy_cell(st->spill_lookup_buf, dst, k, batch, r, (size_t)rc) != TF_OK) {
                return TF_ERROR;
            }
        }
        if (set_ensure_ordinals(&st->spill_lookup_ordinals, &st->spill_lookup_ordinal_cap, dst + 1) != TF_OK) return TF_ERROR;
        st->spill_lookup_ordinals[dst] = st->spill_next_lookup_ordinal++;
        if (tf_batch_expose_row(st->spill_lookup_buf, dst) != TF_OK) return TF_ERROR;
        if (st->spill_lookup_buf->n_rows >= st->run_rows && set_spill_write_lookup_run(st) != TF_OK)
            return TF_ERROR;
    }
    return TF_OK;
}

static int set_spill_load_lookup_runs(set_state *st, tf_side_channels *side) {
    if (st->spill_lookup_loaded) return TF_OK;
    st->spill_lookup_loaded = 1;
    for (;;) {
        tf_batch *batch;
        if (set_next_batch(st, &batch, side) != TF_OK) return TF_ERROR;
        if (!batch) break;
        int rc = st->mode == 2 ? set_spill_process_union_file_batch(st, batch, side)
                               : set_spill_process_lookup_batch(st, batch);
        tf_batch_free(batch);
        if (rc != TF_OK) return TF_ERROR;
    }
    set_close_file(st);
    if (st->spill_lookup_buf && st->spill_lookup_buf->n_rows > 0)
        return set_spill_write_lookup_run(st);
    if (st->spill_lookup_buf) { tf_batch_free(st->spill_lookup_buf); st->spill_lookup_buf = NULL; }
    return TF_OK;
}

static int set_spill_lookup_count_for_left_key(set_state *st, const tf_spill_row *left_row,
                                               size_t *count, tf_side_channels *side) {
    *count = 0;
    for (;;) {
        int lookup_idx = set_spill_best_reader(st, 1);
        if (lookup_idx < 0) return TF_OK;
        tf_spill_reader *lookup = &st->lookup_runs.readers[lookup_idx];
        int cmp = set_spill_compare_key_rows(st, &lookup->row, 1, left_row, 0);
        if (cmp < 0) {
            if (set_spill_count_lookup_key(st, &lookup->row, side) != TF_OK) return TF_ERROR;
            int adv = tf_spill_reader_advance(lookup);
            if (adv < 0) return TF_ERROR;
            continue;
        }
        if (cmp > 0) return TF_OK;

        while (lookup_idx >= 0) {
            lookup = &st->lookup_runs.readers[lookup_idx];
            cmp = set_spill_compare_key_rows(st, &lookup->row, 1, left_row, 0);
            if (cmp != 0) break;
            if (set_spill_count_lookup_key(st, &lookup->row, side) != TF_OK) return TF_ERROR;
            if (*count == SIZE_MAX) return TF_ERROR;
            (*count)++;
            int adv = tf_spill_reader_advance(lookup);
            if (adv < 0) return TF_ERROR;
            lookup_idx = set_spill_best_reader(st, 1);
        }
        return TF_OK;
    }
}

static int set_spill_drain_lookup_stats(set_state *st, tf_side_channels *side) {
    for (;;) {
        int lookup_idx = set_spill_best_reader(st, 1);
        if (lookup_idx < 0) break;
        tf_spill_reader *lookup = &st->lookup_runs.readers[lookup_idx];
        if (set_spill_count_lookup_key(st, &lookup->row, side) != TF_OK) return TF_ERROR;
        int adv = tf_spill_reader_advance(lookup);
        if (adv < 0) return TF_ERROR;
    }
    return TF_OK;
}

static int set_spill_produce_bag_output_runs(set_state *st, tf_side_channels *side) {
    if (st->spill_key_merge_done) return TF_OK;
    if (!st->spill_has_schema) { st->spill_key_merge_done = 1; return TF_OK; }
    if (st->spill_left_buf && st->spill_left_buf->n_rows > 0 && set_spill_write_left_run(st) != TF_OK) return TF_ERROR;
    if (st->spill_left_buf) { tf_batch_free(st->spill_left_buf); st->spill_left_buf = NULL; }
    free(st->spill_left_ordinals); st->spill_left_ordinals = NULL; st->spill_left_ordinal_cap = 0;

    if (set_spill_load_lookup_runs(st, side) != TF_OK) return TF_ERROR;
    if (tf_spill_open_readers(&st->left_runs) != TF_OK) return TF_ERROR;
    if (tf_spill_open_readers(&st->lookup_runs) != TF_OK) return TF_ERROR;

    for (;;) {
        int left_idx = set_spill_best_reader(st, 0);
        if (left_idx < 0) break;
        tf_spill_reader *left = &st->left_runs.readers[left_idx];
        char *run_key = set_spill_build_key(st, &left->row, 0);
        if (!run_key) return TF_ERROR;
        size_t lookup_count = 0;
        if (set_spill_lookup_count_for_left_key(st, &left->row, &lookup_count, side) != TF_OK) {
            free(run_key);
            return TF_ERROR;
        }

        size_t left_count = 0;
        for (;;) {
            left_idx = set_spill_best_reader(st, 0);
            if (left_idx < 0) break;
            left = &st->left_runs.readers[left_idx];
            char *left_key = set_spill_build_key(st, &left->row, 0);
            if (!left_key) { free(run_key); return TF_ERROR; }
            int same_key = strcmp(left_key, run_key) == 0;
            free(left_key);
            if (!same_key) break;

            if (left_count == SIZE_MAX) { free(run_key); return TF_ERROR; }
            left_count++;
            int keep = st->mode == 4 ? (left_count <= lookup_count) : (left_count > lookup_count);
            if (keep && set_spill_append_selected_row(st, &left->row) != TF_OK) {
                free(run_key);
                return TF_ERROR;
            }
            int adv_left = tf_spill_reader_advance(left);
            if (adv_left < 0) { free(run_key); return TF_ERROR; }
        }
        free(run_key);
    }

    if (set_spill_drain_lookup_stats(st, side) != TF_OK) return TF_ERROR;
    if (st->spill_out_buf && st->spill_out_buf->n_rows > 0 && set_spill_write_output_run(st) != TF_OK) return TF_ERROR;
    tf_spill_runs_free(&st->left_runs);
    tf_spill_runs_free(&st->lookup_runs);
    st->spill_key_merge_done = 1;
    return TF_OK;
}

static int set_spill_produce_output_runs(set_state *st, tf_side_channels *side) {
    if (st->mode == 2) return set_spill_produce_union_output_runs(st, side);
    if (st->mode == 4 || st->mode == 5) return set_spill_produce_bag_output_runs(st, side);
    if (st->spill_key_merge_done) return TF_OK;
    if (!st->spill_has_schema) { st->spill_key_merge_done = 1; return TF_OK; }
    if (st->spill_left_buf && st->spill_left_buf->n_rows > 0 && set_spill_write_left_run(st) != TF_OK) return TF_ERROR;
    if (st->spill_left_buf) { tf_batch_free(st->spill_left_buf); st->spill_left_buf = NULL; }
    free(st->spill_left_ordinals); st->spill_left_ordinals = NULL; st->spill_left_ordinal_cap = 0;

    if (set_spill_load_lookup_runs(st, side) != TF_OK) return TF_ERROR;
    if (tf_spill_open_readers(&st->left_runs) != TF_OK) return TF_ERROR;
    if (tf_spill_open_readers(&st->lookup_runs) != TF_OK) return TF_ERROR;

    for (;;) {
        int left_idx = set_spill_best_reader(st, 0);
        if (left_idx < 0) break;
        tf_spill_reader *left = &st->left_runs.readers[left_idx];
        char *left_key = set_spill_build_key(st, &left->row, 0);
        if (!left_key) return TF_ERROR;
        int duplicate_left = st->spill_last_left_key && strcmp(st->spill_last_left_key, left_key) == 0;
        if (duplicate_left) {
            free(left_key);
            int adv_left = tf_spill_reader_advance(left);
            if (adv_left < 0) return TF_ERROR;
            continue;
        }
        free(st->spill_last_left_key);
        st->spill_last_left_key = left_key;
        left_key = NULL;

        int lookup_idx = set_spill_best_reader(st, 1);
        while (lookup_idx >= 0) {
            tf_spill_reader *lookup = &st->lookup_runs.readers[lookup_idx];
            if (set_spill_count_lookup_key(st, &lookup->row, side) != TF_OK) return TF_ERROR;
            int cmp = set_spill_compare_key_rows(st, &lookup->row, 1, &left->row, 0);
            if (cmp >= 0) break;
            int adv = tf_spill_reader_advance(lookup);
            if (adv < 0) return TF_ERROR;
            lookup_idx = set_spill_best_reader(st, 1);
        }
        int in_lookup = 0;
        if (lookup_idx >= 0) {
            tf_spill_reader *lookup = &st->lookup_runs.readers[lookup_idx];
            if (set_spill_count_lookup_key(st, &lookup->row, side) != TF_OK) return TF_ERROR;
            in_lookup = set_spill_compare_key_rows(st, &lookup->row, 1, &left->row, 0) == 0;
        }
        int keep = st->mode == 0 ? in_lookup : !in_lookup;
        if (keep && set_spill_append_selected_row(st, &left->row) != TF_OK) return TF_ERROR;
        int adv_left = tf_spill_reader_advance(left);
        if (adv_left < 0) return TF_ERROR;
    }
    for (;;) {
        int lookup_idx = set_spill_best_reader(st, 1);
        if (lookup_idx < 0) break;
        tf_spill_reader *lookup = &st->lookup_runs.readers[lookup_idx];
        if (set_spill_count_lookup_key(st, &lookup->row, side) != TF_OK) return TF_ERROR;
        int adv = tf_spill_reader_advance(lookup);
        if (adv < 0) return TF_ERROR;
    }
    if (st->spill_out_buf && st->spill_out_buf->n_rows > 0 && set_spill_write_output_run(st) != TF_OK) return TF_ERROR;
    tf_spill_runs_free(&st->left_runs);
    tf_spill_runs_free(&st->lookup_runs);
    st->spill_key_merge_done = 1;
    return TF_OK;
}

static int set_spill_begin_output_merge(set_state *st) {
    if (st->spill_output_merge_started) return TF_OK;
    st->spill_output_merge_started = 1;
    if (st->spill_out_buf) { tf_batch_free(st->spill_out_buf); st->spill_out_buf = NULL; }
    free(st->spill_out_ordinals); st->spill_out_ordinals = NULL; st->spill_out_ordinal_cap = 0;
    if (st->out_runs.count == 0) {
        tf_spill_cleanup(st->spill);
        st->spill = NULL;
        st->spill_output_merge_done = 1;
        return TF_OK;
    }
    return tf_spill_open_readers(&st->out_runs);
}

static int set_spill_output_next_batch(set_state *st, tf_batch **out, tf_side_channels *side) {
    *out = NULL;
    if (set_spill_produce_output_runs(st, side) != TF_OK) return TF_ERROR;
    if (set_spill_begin_output_merge(st) != TF_OK) return TF_ERROR;
    if (st->spill_output_merge_done) return TF_OK;
    tf_batch *ob = set_spill_create_left_batch(st, st->output_batch_rows);
    if (!ob) return TF_ERROR;
    while (ob->n_rows < st->output_batch_rows) {
        int best = set_spill_best_reader(st, 2);
        if (best < 0) break;
        tf_spill_reader *reader = &st->out_runs.readers[best];
        size_t out_row = ob->n_rows;
        if (set_spill_row_to_batch(st, ob, out_row, &reader->row) != TF_OK) { tf_batch_free(ob); return TF_ERROR; }
        if (tf_batch_expose_row(ob, out_row) != TF_OK) { tf_batch_free(ob); return TF_ERROR; }
        int rc = tf_spill_reader_advance(reader);
        if (rc < 0) { tf_batch_free(ob); return TF_ERROR; }
    }
    if (ob->n_rows == 0) {
        tf_batch_free(ob);
        tf_spill_runs_free(&st->out_runs);
        tf_spill_cleanup(st->spill);
        st->spill = NULL;
        st->spill_output_merge_done = 1;
        return TF_OK;
    }
    st->spill_output_batches++;
    st->spill_output_rows += ob->n_rows;
    *out = ob;
    return TF_OK;
}

static int set_process_spill(tf_step *self, tf_batch *in, tf_batch **out, tf_side_channels *side) {
    set_state *st = self->state;
    *out = NULL;
    if (set_spill_init_schema(st, in, side) != TF_OK) return TF_ERROR;
    for (size_t r = 0; r < in->n_rows; r++) {
        size_t dst = st->spill_left_buf->n_rows;
        if (tf_batch_copy_row(st->spill_left_buf, dst, in, r) != TF_OK) return TF_ERROR;
        if (set_ensure_ordinals(&st->spill_left_ordinals, &st->spill_left_ordinal_cap, dst + 1) != TF_OK) return TF_ERROR;
        st->spill_left_ordinals[dst] = st->spill_next_left_ordinal++;
        if (tf_batch_expose_row(st->spill_left_buf, dst) != TF_OK) return TF_ERROR;
        if (st->spill_left_buf->n_rows >= st->run_rows && set_spill_write_left_run(st) != TF_OK) return TF_ERROR;
    }
    return TF_OK;
}

static void set_free_pending_batches(set_state *st) {
    if (!st || !st->lookup_batches) return;
    for (size_t i = st->lookup_batch_index; i < st->lookup_n_batches; i++) {
        if (st->lookup_batches[i]) tf_batch_free(st->lookup_batches[i]);
    }
    free(st->lookup_batches);
    st->lookup_batches = NULL;
    st->lookup_n_batches = 0;
    st->lookup_batch_index = 0;
}

static void set_close_file(set_state *st) {
    if (!st) return;
    if (st->sorted_current) {
        tf_batch_free(st->sorted_current);
        st->sorted_current = NULL;
    }
    set_free_pending_batches(st);
    if (st->lookup_decoder) {
        st->lookup_decoder->destroy(st->lookup_decoder);
        st->lookup_decoder = NULL;
    }
    if (st->lookup_file) {
        fclose(st->lookup_file);
        st->lookup_file = NULL;
    }
    st->sorted_have_row = 0;
    st->lookup_exhausted = 1;
}

static int sorted_set_load_row_if_needed(set_state *st, tf_side_channels *side) {
    if (st->sorted_have_row) return TF_OK;
    for (;;) {
        if (!st->sorted_current || st->sorted_row >= st->sorted_current->n_rows) {
            tf_batch_free(st->sorted_current);
            if (set_next_batch(st, &st->sorted_current, side) != TF_OK) return TF_ERROR;
            if (st->lookup_exhausted) return TF_OK;
            st->sorted_row = 0;
            continue;
        }

        set_key_tuple cur = {0};
        if (set_key_tuple_set_from_row(&cur, st->sorted_current, st->sorted_row,
                                       st->right_cols, st->n_key_cols) != TF_OK) {
            set_key_tuple_clear(&cur);
            return TF_ERROR;
        }
        if (st->prev_lookup_key.valid) {
            int cmp = 0;
            if (set_key_tuple_compare(&st->prev_lookup_key, &cur, &cmp) != TF_OK) {
                set_key_tuple_clear(&cur);
                char msg[192];
                snprintf(msg, sizeof(msg), "%s: %s key types changed", set_mode_name(st->mode),
                         st->mode == 2 ? "file" : "lookup");
                if (set_write_error(side, msg) != TF_OK) return TF_ERROR;
                return TF_ERROR;
            }
            if (cmp > 0) {
                set_key_tuple_clear(&cur);
                char msg[192];
                snprintf(msg, sizeof(msg), "%s: %s side is not sorted by key", set_mode_name(st->mode),
                         st->mode == 2 ? "file" : "lookup");
                if (set_write_error(side, msg) != TF_OK) return TF_ERROR;
                return TF_ERROR;
            }
        }
        if (set_key_tuple_copy(&st->prev_lookup_key, &cur) != TF_OK) {
            set_key_tuple_clear(&cur);
            return TF_ERROR;
        }
        set_key_tuple_clear(&cur);
        st->sorted_have_row = 1;
        return TF_OK;
    }
}

static void sorted_set_consume_row(set_state *st) {
    if (!st || !st->sorted_have_row) return;
    st->sorted_row++;
    st->sorted_have_row = 0;
}

static int sorted_set_load_next_lookup_key(set_state *st, tf_side_channels *side) {
    const char *op = set_mode_name(st->mode);
    set_key_tuple_clear(&st->current_lookup_key);
    st->sorted_current_lookup_count = 0;
    if (sorted_set_load_row_if_needed(st, side) != TF_OK) return TF_ERROR;
    if (st->lookup_exhausted && !st->sorted_have_row) return TF_OK;

    if (set_key_tuple_set_from_row(&st->current_lookup_key, st->sorted_current,
                                   st->sorted_row, st->right_cols, st->n_key_cols) != TF_OK)
        return TF_ERROR;

    while (st->sorted_have_row) {
        set_key_tuple row_key = {0};
        if (set_key_tuple_set_from_row(&row_key, st->sorted_current, st->sorted_row,
                                       st->right_cols, st->n_key_cols) != TF_OK) {
            set_key_tuple_clear(&row_key);
            return TF_ERROR;
        }
        int cmp = 0;
        if (set_key_tuple_compare(&st->current_lookup_key, &row_key, &cmp) != TF_OK) {
            set_key_tuple_clear(&row_key);
            char msg[192];
            snprintf(msg, sizeof(msg), "%s: lookup key types changed", op);
            if (set_write_error(side, msg) != TF_OK) return TF_ERROR;
            return TF_ERROR;
        }
        set_key_tuple_clear(&row_key);
        if (cmp != 0) break;
        if (st->sorted_current_lookup_count == SIZE_MAX) return TF_ERROR;
        st->sorted_current_lookup_count++;
        sorted_set_consume_row(st);
        if (sorted_set_load_row_if_needed(st, side) != TF_OK) return TF_ERROR;
        if (st->lookup_exhausted && !st->sorted_have_row) break;
    }
    return TF_OK;
}

static int sorted_set_ensure_lookup_at_least(set_state *st, const set_key_tuple *left_key,
                                             tf_side_channels *side) {
    if (!st->current_lookup_key.valid && !st->lookup_exhausted) {
        if (sorted_set_load_next_lookup_key(st, side) != TF_OK) return TF_ERROR;
    }
    while (st->current_lookup_key.valid) {
        int cmp = 0;
        if (set_key_tuple_compare(&st->current_lookup_key, left_key, &cmp) != TF_OK) {
            char msg[192];
            snprintf(msg, sizeof(msg), "%s: input and lookup key types differ", set_mode_name(st->mode));
            if (set_write_error(side, msg) != TF_OK) return TF_ERROR;
            return TF_ERROR;
        }
        if (cmp >= 0) return TF_OK;
        if (sorted_set_load_next_lookup_key(st, side) != TF_OK) return TF_ERROR;
    }
    return TF_OK;
}

static int set_process_sorted(tf_step *self, tf_batch *in, tf_batch **out,
                              tf_side_channels *side) {
    set_state *st = self->state;
    const char *op = set_mode_name(st->mode);
    *out = NULL;
    tf_batch *ob = tf_batch_create(in->n_cols, in->n_rows > 0 ? in->n_rows : 16);
    if (!ob) return TF_ERROR;
    for (size_t c = 0; c < in->n_cols; c++) {
        if (tf_batch_set_schema(ob, c, in->col_names[c], in->col_types[c]) != TF_OK) {
            tf_batch_free(ob);
            return TF_ERROR;
        }
    }

    size_t out_row = 0;
    for (size_t r = 0; r < in->n_rows; r++) {
        set_key_tuple left_key = {0};
        if (set_key_tuple_set_from_row(&left_key, in, r, st->left_cols, st->n_key_cols) != TF_OK) {
            set_key_tuple_clear(&left_key);
            tf_batch_free(ob);
            return TF_ERROR;
        }

        int duplicate_left = 0;
        if (st->prev_left_key.valid) {
            int cmp = 0;
            if (set_key_tuple_compare(&st->prev_left_key, &left_key, &cmp) != TF_OK) {
                set_key_tuple_clear(&left_key);
                tf_batch_free(ob);
                char msg[192];
                snprintf(msg, sizeof(msg), "%s: left key types changed", op);
                if (set_write_error(side, msg) != TF_OK) return TF_ERROR;
                return TF_ERROR;
            }
            if (cmp > 0) {
                set_key_tuple_clear(&left_key);
                tf_batch_free(ob);
                char msg[192];
                snprintf(msg, sizeof(msg), "%s: left side is not sorted by key", op);
                if (set_write_error(side, msg) != TF_OK) return TF_ERROR;
                return TF_ERROR;
            }
            duplicate_left = (cmp == 0);
        }
        if (set_key_tuple_copy(&st->prev_left_key, &left_key) != TF_OK) {
            set_key_tuple_clear(&left_key);
            tf_batch_free(ob);
            return TF_ERROR;
        }

        if (st->mode == 4 || st->mode == 5) {
            if (duplicate_left) {
                if (st->sorted_left_run_count == SIZE_MAX) {
                    set_key_tuple_clear(&left_key);
                    tf_batch_free(ob);
                    return TF_ERROR;
                }
                st->sorted_left_run_count++;
            } else {
                st->sorted_left_run_count = 1;
            }
        } else if (duplicate_left) {
            set_key_tuple_clear(&left_key);
            continue;
        }

        if (sorted_set_ensure_lookup_at_least(st, &left_key, side) != TF_OK) {
            set_key_tuple_clear(&left_key);
            tf_batch_free(ob);
            return TF_ERROR;
        }
        int in_lookup = 0;
        size_t lookup_count = 0;
        if (st->current_lookup_key.valid) {
            int cmp = 0;
            if (set_key_tuple_compare(&st->current_lookup_key, &left_key, &cmp) != TF_OK) {
                set_key_tuple_clear(&left_key);
                tf_batch_free(ob);
                char msg[192];
                snprintf(msg, sizeof(msg), "%s: input and lookup key types differ", op);
                if (set_write_error(side, msg) != TF_OK) return TF_ERROR;
                return TF_ERROR;
            }
            in_lookup = (cmp == 0);
            if (in_lookup) lookup_count = st->sorted_current_lookup_count;
        }
        int keep = 0;
        if (st->mode == 4) keep = st->sorted_left_run_count <= lookup_count;
        else if (st->mode == 5) keep = st->sorted_left_run_count > lookup_count;
        else keep = st->mode == 0 ? in_lookup : !in_lookup;
        if (keep) {
            if (tf_batch_copy_row(ob, out_row, in, r) != TF_OK) {
                set_key_tuple_clear(&left_key);
                tf_batch_free(ob);
                return TF_ERROR;
            }
            if (tf_batch_expose_row(ob, out_row) != TF_OK) {
                set_key_tuple_clear(&left_key);
                tf_batch_free(ob);
                return TF_ERROR;
            }
            out_row++;
        }
        set_key_tuple_clear(&left_key);
    }

    if (out_row > 0) *out = ob;
    else tf_batch_free(ob);
    return TF_OK;
}

static int load_lookup(set_state *st, tf_side_channels *side) {
    const char *op = set_mode_name(st->mode);
    if (set_map_init(&st->lookup, 0) != TF_OK) return TF_ERROR;
    if (st->mode < 2 && set_map_init(&st->emitted, st->max_output_keys ? st->max_output_keys : 64) != TF_OK)
        return TF_ERROR;
    for (;;) {
        tf_batch *batch;
        if (set_next_batch(st, &batch, side) != TF_OK) return TF_ERROR;
        if (!batch) break;
        for (size_t r = 0; r < batch->n_rows; ++r) {
            char *key = build_group_key(batch, r, st->right_cols, st->n_key_cols);
            int inserted;
            if (!key || set_map_insert_owned(&st->lookup, key, st->max_lookup_keys,
                                                op, "max_lookup_keys", side, &inserted) != TF_OK ||
                (inserted && set_check_state_bytes(st, side) != TF_OK)) {
                tf_batch_free(batch);
                return TF_ERROR;
            }
        }
        tf_batch_free(batch);
    }
    set_close_file(st);
    return TF_OK;
}

static int set_process(tf_step *self, tf_batch *in, tf_batch **out,
                       tf_side_channels *side) {
    set_state *st = self->state;
    *out = NULL;
    const char *op = set_mode_name(st->mode);

    if (st->use_spill) return set_process_spill(self, in, out, side);
    if (!st->loaded) {
        if (set_prepare_keys(st, in, side) != TF_OK) return TF_ERROR;
        if (!st->sorted && load_lookup(st, side) != TF_OK) return TF_ERROR;
        st->loaded = 1;
    } else if (set_check_keys(st, in, 0, side) != TF_OK) return TF_ERROR;
    if (st->sorted) return set_process_sorted(self, in, out, side);

    tf_batch *ob = tf_batch_create(in->n_cols, in->n_rows > 0 ? in->n_rows : 16);
    if (!ob) return TF_ERROR;
    for (size_t c = 0; c < in->n_cols; c++) {
        if (tf_batch_set_schema(ob, c, in->col_names[c], in->col_types[c]) != TF_OK) {
            tf_batch_free(ob);
            return TF_ERROR;
        }
    }

    size_t out_row = 0;
    for (size_t r = 0; r < in->n_rows; r++) {
        char *key = build_group_key(in, r, st->left_cols, st->n_key_cols);
        if (!key) { tf_batch_free(ob); return TF_ERROR; }
        int keep = 0;
        if (st->mode == 4 || st->mode == 5) {
            int consumed = set_map_decrement_if_present(&st->lookup, key);
            keep = st->mode == 4 ? consumed : !consumed;
            free(key);
        } else {
            int in_lookup = set_map_slot(&st->lookup, key)->key != NULL;
            keep = st->mode == 0 ? in_lookup : !in_lookup;
            if (!keep) { free(key); continue; }
            int inserted = 0;
            if (set_map_insert_owned(&st->emitted, key, st->max_output_keys,
                                     op, "max_output_keys", side, &inserted) != TF_OK) {
                tf_batch_free(ob);
                return TF_ERROR;
            }
            if (inserted && set_check_state_bytes(st, side) != TF_OK) {
                tf_batch_free(ob);
                return TF_ERROR;
            }
            if (!inserted) continue;
        }
        if (!keep) continue;
        if (tf_batch_copy_row(ob, out_row, in, r) != TF_OK) { tf_batch_free(ob); return TF_ERROR; }
        if (tf_batch_expose_row(ob, out_row) != TF_OK) { tf_batch_free(ob); return TF_ERROR; }
        out_row++;
    }

    if (out_row > 0) *out = ob;
    else tf_batch_free(ob);
    return TF_OK;
}

static int union_capture_right_schema(set_state *st, const tf_batch *b,
                                      tf_side_channels *side) {
    const char *op = set_mode_name(st->mode);
    size_t n = st->use_spill ? st->spill_n_cols : st->union_n_cols;
    char **names = st->use_spill ? st->spill_schema_names : st->union_col_names;
    tf_type *types = st->use_spill ? st->spill_schema_types : st->union_col_types;
    if (!st->union_right_cols) {
        st->union_right_cols = tf_callocarray_checked(n ? n : 1, sizeof(int));
        if (!st->union_right_cols) return TF_ERROR;
        for (size_t c = 0; c < n; c++) {
            int rc = tf_batch_col_index(b, names[c]);
            if (rc < 0) {
                char msg[192];
                snprintf(msg, sizeof(msg), "%s: file column '%s' not found", op, names[c]);
                if (set_write_error(side, msg) != TF_OK) return TF_ERROR;
                return TF_ERROR;
            }
            st->union_right_cols[c] = rc;
        }
        for (size_t k = 0; k < st->n_key_cols; k++)
            st->right_cols[k] = st->union_right_cols[st->left_cols[k]];
    }
    for (size_t c = 0; c < n; c++) {
        tf_type type = b->col_types[st->union_right_cols[c]];
        if (!tf_key_types_compatible(types[c], type)) {
            char msg[224];
            snprintf(msg, sizeof(msg), "%s: file column '%s' type does not match input schema",
                     op, names[c]);
            if (set_write_error(side, msg) != TF_OK) return TF_ERROR;
            return TF_ERROR;
        }
        if (types[c] == TF_TYPE_INT64 && type == TF_TYPE_FLOAT64) {
            if (st->use_spill &&
                (tf_batch_reconcile_column(st->spill_left_buf, c, type, st->left_runs.count != 0) != TF_OK ||
                 tf_batch_reconcile_column(st->spill_out_buf, c, type, 0) != TF_OK)) return TF_ERROR;
            types[c] = type;
        }
    }
    return TF_OK;
}

static int union_copy_row(tf_batch *dst, size_t dr, const tf_batch *src, size_t sr,
                          const int *cols) {
    for (size_t c = 0; c < dst->n_cols; ++c) {
        int sc = cols ? cols[c] : (int)c;
        if (tf_batch_copy_compatible_cell(dst, dr, c, src, sr, sc) != TF_OK) return TF_ERROR;
    }
    return tf_batch_expose_row(dst, dr);
}

static int set_spill_process_union_file_batch(set_state *st, const tf_batch *batch,
                                              tf_side_channels *side) {
    const char *op = set_mode_name(st->mode);
    for (size_t r = 0; r < batch->n_rows; r++) {
        if (st->max_lookup_rows > 0 && st->union_file_rows >= st->max_lookup_rows) {
            if (set_limit_error(side, op, "max_lookup_rows", st->max_lookup_rows,
                                st->union_file_rows + 1) != TF_OK)
                return TF_ERROR;
            return TF_ERROR;
        }
        size_t dst = st->spill_left_buf->n_rows;
        if (tf_batch_ensure_capacity(st->spill_left_buf, dst + 1) != TF_OK) return TF_ERROR;
        if (union_copy_row(st->spill_left_buf, dst, batch, r, st->union_right_cols) != TF_OK)
            return TF_ERROR;
        if (set_ensure_ordinals(&st->spill_left_ordinals, &st->spill_left_ordinal_cap, dst + 1) != TF_OK) return TF_ERROR;
        st->spill_left_ordinals[dst] = st->spill_next_left_ordinal++;
        st->union_file_rows++;
        if (st->spill_left_buf->n_rows >= st->run_rows && set_spill_write_left_run(st) != TF_OK)
            return TF_ERROR;
    }
    return TF_OK;
}

static int set_spill_produce_union_output_runs(set_state *st, tf_side_channels *side) {
    if (st->spill_key_merge_done) return TF_OK;
    if (!st->spill_has_schema) { st->spill_key_merge_done = 1; return TF_OK; }

    if (set_spill_load_lookup_runs(st, side) != TF_OK) return TF_ERROR;
    if (st->spill_left_buf && st->spill_left_buf->n_rows > 0 && set_spill_write_left_run(st) != TF_OK) return TF_ERROR;
    if (st->spill_left_buf) { tf_batch_free(st->spill_left_buf); st->spill_left_buf = NULL; }
    free(st->spill_left_ordinals); st->spill_left_ordinals = NULL; st->spill_left_ordinal_cap = 0;

    if (tf_spill_open_readers(&st->left_runs) != TF_OK) return TF_ERROR;
    for (;;) {
        int left_idx = set_spill_best_reader(st, 0);
        if (left_idx < 0) break;
        tf_spill_reader *row = &st->left_runs.readers[left_idx];
        char *key = set_spill_build_key(st, &row->row, 0);
        if (!key) return TF_ERROR;
        int duplicate = st->spill_last_left_key && strcmp(st->spill_last_left_key, key) == 0;
        if (!duplicate) {
            free(st->spill_last_left_key);
            st->spill_last_left_key = key;
            key = NULL;
            if (st->max_output_keys > 0 && st->spill_distinct_rows >= st->max_output_keys) {
                if (set_limit_error(side, "union", "max_output_keys",
                                    st->max_output_keys,
                                    st->spill_distinct_rows + 1) != TF_OK)
                    return TF_ERROR;
                return TF_ERROR;
            }
            if (set_spill_append_selected_row(st, &row->row) != TF_OK) return TF_ERROR;
        }
        free(key);
        int adv = tf_spill_reader_advance(row);
        if (adv < 0) return TF_ERROR;
    }
    if (st->spill_out_buf && st->spill_out_buf->n_rows > 0 && set_spill_write_output_run(st) != TF_OK) return TF_ERROR;
    tf_spill_runs_free(&st->left_runs);
    st->spill_key_merge_done = 1;
    return TF_OK;
}

static tf_batch *set_create_output_like_union_schema(const set_state *st, size_t rows) {
    tf_batch *ob = tf_batch_create(st->union_n_cols, rows > 0 ? rows : 1);
    if (!ob) return NULL;
    for (size_t c = 0; c < st->union_n_cols; c++) {
        if (tf_batch_set_schema(ob, c, st->union_col_names[c], st->union_col_types[c]) != TF_OK) {
            tf_batch_free(ob);
            return NULL;
        }
    }
    return ob;
}

static int union_capture_left_schema(set_state *st, const tf_batch *in,
                                     tf_side_channels *side) {
    if (st->union_schema_ready) {
        if (st->union_n_cols != in->n_cols) return TF_ERROR;
        for (size_t c = 0; c < in->n_cols; ++c) {
            if (!tf_key_types_compatible(st->union_col_types[c], in->col_types[c]))
                return tf_retained_type_error(in->col_names[c], st->union_col_types[c], in->col_types[c], 0);
            if (in->col_types[c] == TF_TYPE_FLOAT64) st->union_col_types[c] = TF_TYPE_FLOAT64;
        }
        return TF_OK;
    }

    size_t union_n_cols = in->n_cols;
    char **union_col_names = tf_callocarray_checked(union_n_cols ? union_n_cols : 1, sizeof(char *));
    tf_type *union_col_types = tf_callocarray_checked(union_n_cols ? union_n_cols : 1, sizeof(tf_type));
    if (!union_col_names || !union_col_types) goto fail;
    for (size_t c = 0; c < union_n_cols; c++) {
        union_col_names[c] = strdup(in->col_names[c] ? in->col_names[c] : "");
        if (!union_col_names[c]) goto fail;
        union_col_types[c] = in->col_types[c];
    }

    if (st->mode == 2 && (set_prepare_keys(st, in, side) != TF_OK ||
        set_map_init(&st->emitted, st->max_output_keys ? st->max_output_keys : 64) != TF_OK)) goto fail;

    st->union_n_cols = union_n_cols;
    st->union_col_names = union_col_names;
    st->union_col_types = union_col_types;
    st->union_schema_ready = 1;
    return TF_OK;

fail:
    set_free_string_array(union_col_names, union_n_cols);
    free(union_col_types);
    return TF_ERROR;
}

static void union_sorted_clear_right_row(set_state *st) {
    if (st && st->union_sorted_right_row) {
        tf_batch_free(st->union_sorted_right_row);
        st->union_sorted_right_row = NULL;
    }
}

static int union_sorted_load_next_right_key(set_state *st, tf_side_channels *side) {
    set_key_tuple_clear(&st->current_lookup_key);
    union_sorted_clear_right_row(st);
    if (sorted_set_load_row_if_needed(st, side) != TF_OK) return TF_ERROR;
    if (st->lookup_exhausted && !st->sorted_have_row) return TF_OK;

    if (set_key_tuple_set_from_row(&st->current_lookup_key, st->sorted_current,
                                   st->sorted_row, st->right_cols, st->n_key_cols) != TF_OK)
        return TF_ERROR;

    st->union_sorted_right_row = set_create_output_like_union_schema(st, 1);
    if (!st->union_sorted_right_row) return TF_ERROR;
    if (union_copy_row(st->union_sorted_right_row, 0, st->sorted_current,
                       st->sorted_row, st->union_right_cols) != TF_OK) return TF_ERROR;

    while (st->sorted_have_row) {
        set_key_tuple row_key = {0};
        if (set_key_tuple_set_from_row(&row_key, st->sorted_current, st->sorted_row,
                                       st->right_cols, st->n_key_cols) != TF_OK) {
            set_key_tuple_clear(&row_key);
            return TF_ERROR;
        }
        int cmp = 0;
        if (set_key_tuple_compare(&st->current_lookup_key, &row_key, &cmp) != TF_OK) {
            set_key_tuple_clear(&row_key);
            if (set_write_error(side, "union: file key types changed") != TF_OK)
                return TF_ERROR;
            return TF_ERROR;
        }
        set_key_tuple_clear(&row_key);
        if (cmp != 0) break;
        st->union_file_rows++;
        if (st->max_lookup_rows > 0 && st->union_file_rows > st->max_lookup_rows) {
            if (set_limit_error(side, "union", "max_lookup_rows",
                                st->max_lookup_rows, st->union_file_rows) != TF_OK)
                return TF_ERROR;
            return TF_ERROR;
        }
        sorted_set_consume_row(st);
        if (sorted_set_load_row_if_needed(st, side) != TF_OK) return TF_ERROR;
        if (st->lookup_exhausted && !st->sorted_have_row) break;
    }
    return TF_OK;
}

static int union_sorted_ensure_right_key(set_state *st, tf_side_channels *side) {
    if (!st->current_lookup_key.valid && !st->lookup_exhausted)
        return union_sorted_load_next_right_key(st, side);
    return TF_OK;
}

static int union_sorted_note_emit(set_state *st, tf_side_channels *side) {
    if (st->max_output_keys > 0 && st->emitted.count >= st->max_output_keys) {
        if (set_limit_error(side, "union", "max_output_keys", st->max_output_keys,
                            st->emitted.count + 1) != TF_OK)
            return TF_ERROR;
        return TF_ERROR;
    }
    st->emitted.count++;
    return TF_OK;
}

static int union_sorted_append(set_state *st, tf_batch *ob, size_t *out_row,
                               const tf_batch *in, size_t row, tf_side_channels *side) {
    if (union_sorted_note_emit(st, side) != TF_OK) return TF_ERROR;
    if (tf_batch_ensure_capacity(ob, *out_row + 1) != TF_OK) return TF_ERROR;
    if (union_copy_row(ob, *out_row, in, row, NULL) != TF_OK) return TF_ERROR;
    (*out_row)++;
    return TF_OK;
}

static int union_process_sorted(tf_step *self, tf_batch *in, tf_batch **out,
                                tf_side_channels *side) {
    set_state *st = self->state;
    *out = NULL;
    if (union_capture_left_schema(st, in, side) != TF_OK) return TF_ERROR;

    tf_batch *ob = set_create_output_like_union_schema(st, in->n_rows > 0 ? in->n_rows : 1);
    if (!ob) return TF_ERROR;
    size_t out_row = 0;

    for (size_t r = 0; r < in->n_rows; r++) {
        set_key_tuple left_key = {0};
        if (set_key_tuple_set_from_row(&left_key, in, r, st->left_cols, st->n_key_cols) != TF_OK) {
            set_key_tuple_clear(&left_key);
            tf_batch_free(ob);
            return TF_ERROR;
        }
        int duplicate_left = 0;
        if (st->prev_left_key.valid) {
            int cmp = 0;
            if (set_key_tuple_compare(&st->prev_left_key, &left_key, &cmp) != TF_OK) {
                set_key_tuple_clear(&left_key);
                tf_batch_free(ob);
                if (set_write_error(side, "union: left key types changed") != TF_OK) return TF_ERROR;
                return TF_ERROR;
            }
            if (cmp > 0) {
                set_key_tuple_clear(&left_key);
                tf_batch_free(ob);
                if (set_write_error(side, "union: left side is not sorted by key") != TF_OK)
                    return TF_ERROR;
                return TF_ERROR;
            }
            duplicate_left = (cmp == 0);
        }
        if (set_key_tuple_copy(&st->prev_left_key, &left_key) != TF_OK) {
            set_key_tuple_clear(&left_key);
            tf_batch_free(ob);
            return TF_ERROR;
        }
        if (duplicate_left) {
            set_key_tuple_clear(&left_key);
            continue;
        }

        if (union_sorted_ensure_right_key(st, side) != TF_OK) {
            set_key_tuple_clear(&left_key);
            tf_batch_free(ob);
            return TF_ERROR;
        }
        while (st->current_lookup_key.valid) {
            int cmp = 0;
            if (set_key_tuple_compare(&st->current_lookup_key, &left_key, &cmp) != TF_OK) {
                set_key_tuple_clear(&left_key);
                tf_batch_free(ob);
                if (set_write_error(side, "union: input and file key types differ") != TF_OK)
                    return TF_ERROR;
                return TF_ERROR;
            }
            if (cmp < 0) {
                if (union_sorted_append(st, ob, &out_row, st->union_sorted_right_row, 0, side) != TF_OK) {
                    set_key_tuple_clear(&left_key);
                    tf_batch_free(ob);
                    return TF_ERROR;
                }
                if (union_sorted_load_next_right_key(st, side) != TF_OK) {
                    set_key_tuple_clear(&left_key);
                    tf_batch_free(ob);
                    return TF_ERROR;
                }
                continue;
            }
            if (cmp == 0) {
                if (union_sorted_append(st, ob, &out_row, in, r, side) != TF_OK) {
                    set_key_tuple_clear(&left_key);
                    tf_batch_free(ob);
                    return TF_ERROR;
                }
                if (union_sorted_load_next_right_key(st, side) != TF_OK) {
                    set_key_tuple_clear(&left_key);
                    tf_batch_free(ob);
                    return TF_ERROR;
                }
                set_key_tuple_clear(&left_key);
                goto next_left_row;
            }
            break;
        }
        if (union_sorted_append(st, ob, &out_row, in, r, side) != TF_OK) {
            set_key_tuple_clear(&left_key);
            tf_batch_free(ob);
            return TF_ERROR;
        }
        set_key_tuple_clear(&left_key);
next_left_row:
        ;
    }

    if (out_row > 0) *out = ob;
    else tf_batch_free(ob);
    return TF_OK;
}

static int union_sorted_flush_next(tf_step *self, tf_batch **out, tf_side_channels *side) {
    set_state *st = self->state;
    *out = NULL;
    if (!st->union_schema_ready) return TF_OK;
    size_t cap = st->output_batch_rows > 0 ? st->output_batch_rows : SET_DEFAULT_OUTPUT_ROWS;
    tf_batch *ob = set_create_output_like_union_schema(st, cap);
    if (!ob) return TF_ERROR;
    size_t out_row = 0;
    while (out_row < cap) {
        if (union_sorted_ensure_right_key(st, side) != TF_OK) {
            tf_batch_free(ob);
            return TF_ERROR;
        }
        if (!st->current_lookup_key.valid) break;
        if (union_sorted_append(st, ob, &out_row, st->union_sorted_right_row, 0, side) != TF_OK) {
            tf_batch_free(ob);
            return TF_ERROR;
        }
        if (union_sorted_load_next_right_key(st, side) != TF_OK) {
            tf_batch_free(ob);
            return TF_ERROR;
        }
    }
    if (out_row > 0) *out = ob;
    else tf_batch_free(ob);
    return TF_OK;
}

static int union_process(tf_step *self, tf_batch *in, tf_batch **out,
                         tf_side_channels *side) {
    set_state *st = self->state;
    const char *op = set_mode_name(st->mode);
    *out = NULL;
    if (st->use_spill) return set_process_spill(self, in, out, side);
    if (st->sorted) return union_process_sorted(self, in, out, side);
    if (union_capture_left_schema(st, in, side) != TF_OK) return TF_ERROR;

    tf_batch *ob = set_create_output_like_union_schema(st, in->n_rows > 0 ? in->n_rows : 1);
    if (!ob) return TF_ERROR;
    size_t out_row = 0;
    for (size_t r = 0; r < in->n_rows; r++) {
        if (st->mode == 2) {
            char *key = build_group_key(in, r, st->left_cols, st->n_key_cols);
            if (!key) { tf_batch_free(ob); return TF_ERROR; }
            int inserted = 0;
            if (set_map_insert_owned(&st->emitted, key, st->max_output_keys,
                                     op, "max_output_keys", side, &inserted) != TF_OK) {
                tf_batch_free(ob);
                return TF_ERROR;
            }
            if (inserted && set_check_state_bytes(st, side) != TF_OK) {
                tf_batch_free(ob);
                return TF_ERROR;
            }
            if (!inserted) continue;
        }
        if (union_copy_row(ob, out_row, in, r, NULL) != TF_OK) {
            tf_batch_free(ob);
            return TF_ERROR;
        }
        out_row++;
    }
    if (out_row > 0) *out = ob;
    else tf_batch_free(ob);
    return TF_OK;
}

static int set_open_file(set_state *st, tf_side_channels *side) {
    const char *op = set_mode_name(st->mode);
    if (st->lookup_file || st->lookup_decoder) return TF_OK;
    st->lookup_file = tf_policy_fopen_read(st->file, st->validated_file);
    if (!st->lookup_file) {
        char msg[160];
        snprintf(msg, sizeof(msg), "%s: cannot open file", op);
        if (set_write_error(side, msg) != TF_OK) return TF_ERROR;
        return TF_ERROR;
    }
    if (st->max_lookup_bytes > 0) {
        if (fseek(st->lookup_file, 0, SEEK_END) == 0) {
            long sz = ftell(st->lookup_file);
            if (sz >= 0 && (size_t)sz > st->max_lookup_bytes) {
                if (set_limit_error(side, op, "max_lookup_bytes", st->max_lookup_bytes,
                                    (size_t)sz) != TF_OK)
                    return TF_ERROR;
                return TF_ERROR;
            }
            if (fseek(st->lookup_file, 0, SEEK_SET) != 0) return TF_ERROR;
        }
    }
    st->lookup_decoder = (st->mode == 2 || st->mode == 3) ? tf_csv_decoder_create(NULL) :
        tf_csv_lookup_decoder(st->key_names, st->key_types, st->n_key_cols);
    if (!st->lookup_decoder) return TF_ERROR;
    return TF_OK;
}

/* Transfer ownership only after the schema and limits have been checked.
 * Unconsumed batches, including a rejected batch, stay owned by the reader. */
static int set_next_batch(set_state *st, tf_batch **out, tf_side_channels *side) {
    const char *op = set_mode_name(st->mode);
    int is_union = st->mode == 2 || st->mode == 3;
    *out = NULL;
    for (;;) {
        if (st->lookup_batch_index < st->lookup_n_batches) {
            tf_batch *b = st->lookup_batches[st->lookup_batch_index];
            if (is_union) {
                if (union_capture_right_schema(st, b, side) != TF_OK) return TF_ERROR;
            } else {
                if (set_check_keys(st, b, 1, side) != TF_OK) return TF_ERROR;
                if (tf_size_add(st->lookup_rows, b->n_rows, &st->lookup_rows) != TF_OK) return TF_ERROR;
                if (st->max_lookup_rows && st->lookup_rows > st->max_lookup_rows) {
                    if (set_limit_error(side, op, "max_lookup_rows", st->max_lookup_rows, st->lookup_rows) != TF_OK)
                        return TF_ERROR;
                    return TF_ERROR;
                }
            }
            st->lookup_batch_index++;
            *out = b;
            return TF_OK;
        }
        set_free_pending_batches(st);
        if (st->lookup_flushed) {
            /* Header-only lookups have names, but no inferred key types. */
            if (!is_union && !st->lookup_bound)
                for (size_t k = 0; k < st->n_key_cols; ++k)
                    if (!tf_csv_decoder_has_column(st->lookup_decoder, st->key_names[k]))
                        return set_column_error(st, side, "missing lookup column", st->key_names[k]);
            st->lookup_exhausted = 1;
            return TF_OK;
        }
        if (set_open_file(st, side) != TF_OK) return TF_ERROR;
        uint8_t buf[64 * 1024];
        size_t n = fread(buf, 1, sizeof(buf), st->lookup_file);
        tf_batch **batches = NULL;
        size_t n_batches = 0;
        int rc = TF_OK;
        if (n > 0) {
            if (st->max_lookup_bytes) {
                if (tf_size_add(st->lookup_bytes, n, &st->lookup_bytes) != TF_OK) return TF_ERROR;
                if (st->lookup_bytes > st->max_lookup_bytes) {
                    if (set_limit_error(side, op, "max_lookup_bytes", st->max_lookup_bytes, st->lookup_bytes) != TF_OK)
                        return TF_ERROR;
                    return TF_ERROR;
                }
            }
            rc = st->lookup_decoder->decode(st->lookup_decoder, buf, n, &batches, &n_batches, side);
        } else {
            if (ferror(st->lookup_file)) {
                char msg[160];
                snprintf(msg, sizeof(msg), "%s: failed reading file", op);
                if (set_write_error(side, msg) != TF_OK) return TF_ERROR;
                return TF_ERROR;
            }
            st->lookup_flushed = 1;
            rc = st->lookup_decoder->flush(st->lookup_decoder, &batches, &n_batches, side);
        }
        if (rc != TF_OK) {
            tf_batch_array_free(batches, n_batches);
            return TF_ERROR;
        }
        st->lookup_batches = batches;
        st->lookup_n_batches = n_batches;
        st->lookup_batch_index = 0;
    }
}

static int union_flush_next(tf_step *self, tf_batch **out, tf_side_channels *side) {
    set_state *st = self->state;
    const char *op = set_mode_name(st->mode);
    *out = NULL;
    if (st->use_spill) return set_spill_output_next_batch(st, out, side);
    if (st->sorted) return union_sorted_flush_next(self, out, side);
    if (!st->union_schema_ready) return TF_OK;

    for (;;) {
        tf_batch *b = NULL;
        if (set_next_batch(st, &b, side) != TF_OK) return TF_ERROR;
        if (!b) return TF_OK;

        tf_batch *ob = set_create_output_like_union_schema(st, b->n_rows > 0 ? b->n_rows : 1);
        if (!ob) { tf_batch_free(b); return TF_ERROR; }
        size_t out_row = 0;
        for (size_t r = 0; r < b->n_rows; r++) {
            st->union_file_rows++;
            if (st->max_lookup_rows > 0 && st->union_file_rows > st->max_lookup_rows) {
                int err_rc = set_limit_error(side, op, "max_lookup_rows",
                                             st->max_lookup_rows, st->union_file_rows);
                tf_batch_free(ob);
                tf_batch_free(b);
                if (err_rc != TF_OK) return TF_ERROR;
                return TF_ERROR;
            }
            if (st->mode == 2) {
                char *key = build_group_key(b, r, st->right_cols, st->n_key_cols);
                if (!key) { tf_batch_free(ob); tf_batch_free(b); return TF_ERROR; }
                int inserted = 0;
                if (set_map_insert_owned(&st->emitted, key, st->max_output_keys,
                                         op, "max_output_keys", side, &inserted) != TF_OK) {
                    tf_batch_free(ob);
                    tf_batch_free(b);
                    return TF_ERROR;
                }
                if (inserted && set_check_state_bytes(st, side) != TF_OK) {
                    tf_batch_free(ob);
                    tf_batch_free(b);
                    return TF_ERROR;
                }
                if (!inserted) continue;
            }
            if (tf_batch_ensure_capacity(ob, out_row + 1) != TF_OK) {
                tf_batch_free(ob);
                tf_batch_free(b);
                return TF_ERROR;
            }
            if (union_copy_row(ob, out_row, b, r, st->union_right_cols) != TF_OK) {
                tf_batch_free(ob);
                tf_batch_free(b);
                return TF_ERROR;
            }
            out_row++;
        }
        tf_batch_free(b);
        if (out_row > 0) { *out = ob; return TF_OK; }
        tf_batch_free(ob);
    }
}

static int union_flush(tf_step *self, tf_batch **out, tf_side_channels *side) {
    return union_flush_next(self, out, side);
}

static size_t set_map_retained_bytes(const set_hash_map *m) {
    if (!m || !m->buckets) return 0;
    return m->key_bytes + m->n_buckets * sizeof(set_bucket);
}

static size_t set_retained_state_bytes(const set_state *st) {
    if (!st) return 0;
    if (st->use_spill) {
        size_t bytes = 0;
        if (st->spill_left_buf) bytes += st->spill_left_buf->capacity * (sizeof(uint64_t) + 16);
        if (st->spill_lookup_buf) bytes += st->spill_lookup_buf->capacity * (sizeof(uint64_t) + 16);
        if (st->spill_out_buf) bytes += st->spill_out_buf->capacity * (sizeof(uint64_t) + 16);
        if (st->left_runs.readers) bytes += st->left_runs.count * sizeof(tf_spill_reader);
        if (st->lookup_runs.readers) bytes += st->lookup_runs.count * sizeof(tf_spill_reader);
        if (st->out_runs.readers) bytes += st->out_runs.count * sizeof(tf_spill_reader);
        bytes += st->spill_last_lookup_key ? strlen(st->spill_last_lookup_key) + 1 : 0;
        bytes += st->spill_last_left_key ? strlen(st->spill_last_left_key) + 1 : 0;
        return bytes;
    }
    return set_map_retained_bytes(&st->lookup) + set_map_retained_bytes(&st->emitted);
}

static int set_check_state_bytes(const set_state *st, tf_side_channels *side) {
    if (!st || st->max_state_bytes == 0 || st->sorted || st->mode == 3 || st->use_spill) return TF_OK;
    size_t retained = set_retained_state_bytes(st);
    if (retained <= st->max_state_bytes) return TF_OK;

    char msg[256];
    snprintf(msg, sizeof(msg),
             "%s: max_state_bytes=%zu exceeded while tracking set keys (%zu bytes retained)",
             set_mode_name(st->mode), st->max_state_bytes, retained);
    if (set_write_error(side, msg) != TF_OK) return TF_ERROR;
    return TF_ERROR;
}

static int set_append_stats(tf_step *self, tf_buffer *out) {
    if (!self || !self->state || !out) return TF_ERROR;
    set_state *st = self->state;
    int bag_mode = st->mode == 4 || st->mode == 5;
    size_t lookup_keys = st->use_spill ? st->spill_lookup_keys : st->lookup.count;
    size_t lookup_key_bytes = st->use_spill ? st->spill_lookup_key_bytes : st->lookup.key_bytes;
    size_t emitted_keys = st->use_spill ? (bag_mode ? 0 : st->spill_distinct_rows) : st->emitted.count;
    size_t emitted_key_bytes = st->use_spill ? 0 : st->emitted.key_bytes;
    size_t retained = set_retained_state_bytes(st);
    char buf[512];
    snprintf(buf, sizeof(buf),
             ",\"lookup_keys\":%zu,\"lookup_key_bytes\":%zu,"
             "\"emitted_keys\":%zu,\"emitted_key_bytes\":%zu,"
             "\"retained_state_bytes\":%zu,\"max_state_bytes\":%zu",
             lookup_keys, lookup_key_bytes, emitted_keys, emitted_key_bytes, retained, st->max_state_bytes);
    if (tf_buffer_write_str(out, buf) != TF_OK) return TF_ERROR;
    if (st->use_spill) {
        snprintf(buf, sizeof(buf),
                 ",\"spill_bytes\":%zu,\"spill_runs\":%zu,"
                 "\"spill_output_batches\":%zu,\"spill_output_rows\":%zu",
                 st->spill_bytes, st->spill_runs,
                 st->spill_output_batches, st->spill_output_rows);
        if (tf_buffer_write_str(out, buf) != TF_OK) return TF_ERROR;
        if (bag_mode) {
            snprintf(buf, sizeof(buf), ",\"spill_kept_rows\":%zu", st->spill_kept_rows);
        } else {
            snprintf(buf, sizeof(buf), ",\"spill_distinct_rows\":%zu", st->spill_distinct_rows);
        }
        if (tf_buffer_write_str(out, buf) != TF_OK) return TF_ERROR;
    }
    return TF_OK;
}

static int set_flush(tf_step *self, tf_batch **out, tf_side_channels *side) {
    set_state *st = self ? self->state : NULL;
    *out = NULL;
    if (!st || !st->use_spill) return TF_OK;
    return set_spill_output_next_batch(st, out, side);
}

static int set_flush_next(tf_step *self, tf_batch **out, tf_side_channels *side) {
    set_state *st = self ? self->state : NULL;
    *out = NULL;
    if (!st || !st->use_spill) return TF_OK;
    return set_spill_output_next_batch(st, out, side);
}

static void set_state_free(set_state *st) {
    if (!st) return;
    set_close_file(st);
    free(st->file);
    free(st->validated_file);
    set_free_string_array(st->columns, st->n_columns);
    set_free_string_array(st->key_names, st->n_key_cols);
    union_sorted_clear_right_row(st);
    set_free_string_array(st->union_col_names, st->union_n_cols);
    free(st->union_col_types);
    free(st->union_right_cols);
    set_free_string_array(st->spill_schema_names, st->spill_n_cols);
    free(st->spill_schema_types);
    free(st->key_types);
    if (st->spill_left_buf) tf_batch_free(st->spill_left_buf);
    if (st->spill_lookup_buf) tf_batch_free(st->spill_lookup_buf);
    if (st->spill_out_buf) tf_batch_free(st->spill_out_buf);
    free(st->spill_left_ordinals);
    free(st->spill_lookup_ordinals);
    free(st->spill_out_ordinals);
    tf_spill_runs_free(&st->left_runs);
    tf_spill_runs_free(&st->lookup_runs);
    tf_spill_runs_free(&st->out_runs);
    free(st->spill_last_lookup_key);
    free(st->spill_last_left_key);
    tf_spill_cleanup(st->spill);
    free(st->spill_dir);
    free(st->left_cols);
    free(st->right_cols);
    set_map_free(&st->lookup);
    set_map_free(&st->emitted);
    set_key_tuple_clear(&st->prev_lookup_key);
    set_key_tuple_clear(&st->current_lookup_key);
    set_key_tuple_clear(&st->prev_left_key);
    free(st);
}

static void set_destroy(tf_step *self) {
    if (self) {
        set_state_free(self->state);
        free(self);
    }
}

static int parse_positive_size_arg(const cJSON *args, const char *name,
                                   size_t max_value,
                                   size_t *out, const char *op_name) {
    return tf_json_get_size_arg(args, name, 1, max_value, out, op_name);
}

static tf_step *set_create_common(const cJSON *args, int mode) {
    if (!args) return NULL;
    const char *op = mode == 0 ? "intersect" : (mode == 1 ? "setdiff" : (mode == 4 ? "intersect-all" : "setdiff-all"));
    cJSON *file_j = cJSON_GetObjectItemCaseSensitive(args, "file");
    if (!cJSON_IsString(file_j) || !file_j->valuestring || !file_j->valuestring[0]) {
        tf_set_last_error("set op: file is required");
        return NULL;
    }

    set_state *st = calloc(1, sizeof(set_state));
    if (!st) return NULL;
    st->mode = mode;
    st->file = strdup(file_j->valuestring);
    if (!st->file) { set_state_free(st); return NULL; }
    const char *validated = tf_policy_validated_path_arg(args, "file");
    if (validated) {
        st->validated_file = strdup(validated);
        if (!st->validated_file) { set_state_free(st); return NULL; }
    }

    cJSON *cols = cJSON_GetObjectItemCaseSensitive(args, "columns");
    if (cols && cJSON_IsArray(cols)) {
        int n = cJSON_GetArraySize(cols);
        st->columns = tf_callocarray_checked(n > 0 ? (size_t)n : 1, sizeof(char *));
        if (!st->columns) { set_state_free(st); return NULL; }
        for (int i = 0; i < n; i++) {
            cJSON *item = cJSON_GetArrayItem(cols, i);
            if (!cJSON_IsString(item) || !item->valuestring || !item->valuestring[0]) {
                tf_set_last_error("set op: columns must be non-empty strings");
                set_state_free(st);
                return NULL;
            }
            st->columns[st->n_columns] = strdup(item->valuestring);
            if (!st->columns[st->n_columns]) { set_state_free(st); return NULL; }
            st->n_columns++;
        }
    }

    cJSON *sorted_j = cJSON_GetObjectItemCaseSensitive(args, "sorted");
    if (sorted_j) {
        if (cJSON_IsTrue(sorted_j)) st->sorted = 1;
        else if (!cJSON_IsFalse(sorted_j)) {
            tf_set_last_error("set op: sorted must be boolean");
            set_state_free(st);
            return NULL;
        }
    }

    if (parse_positive_size_arg(args, "max_lookup_rows", TF_MAX_COUNT_ARG, &st->max_lookup_rows, op) < 0 ||
        parse_positive_size_arg(args, "max_lookup_keys", TF_MAX_COUNT_ARG, &st->max_lookup_keys, op) < 0 ||
        parse_positive_size_arg(args, "max_lookup_bytes", TF_MAX_STATE_BYTES, &st->max_lookup_bytes, op) < 0 ||
        parse_positive_size_arg(args, "max_output_keys", TF_MAX_COUNT_ARG, &st->max_output_keys, op) < 0 ||
        parse_positive_size_arg(args, "max_state_bytes", TF_MAX_STATE_BYTES, &st->max_state_bytes, op) < 0 ||
        parse_positive_size_arg(args, "spill_memory_bytes", TF_MAX_SPILL_MEMORY_BYTES, &st->spill_memory_bytes, op) < 0 ||
        parse_positive_size_arg(args, "spill_run_rows", TF_MAX_SPILL_RUN_ROWS, &st->configured_run_rows, op) < 0 ||
        parse_positive_size_arg(args, "spill_output_rows", TF_MAX_SPILL_OUTPUT_ROWS, &st->output_batch_rows, op) < 0) {
        set_state_free(st);
        return NULL;
    }

    if ((mode == 4 || mode == 5) && st->max_output_keys > 0) {
        tf_set_last_error("set op: max_output_keys is only valid for duplicate-eliminating set ops");
        set_state_free(st);
        return NULL;
    }
    cJSON *spill_j = cJSON_GetObjectItemCaseSensitive(args, "spill_dir");
    if (spill_j) {
        if (!cJSON_IsString(spill_j) || !spill_j->valuestring || !spill_j->valuestring[0]) {
            tf_set_last_error("set op: spill_dir must be a non-empty string");
            set_state_free(st);
            return NULL;
        }
        if (st->sorted) {
            tf_set_last_error("set op: spill_dir is only valid for unsorted set ops");
            set_state_free(st);
            return NULL;
        }
        st->spill_dir = strdup(spill_j->valuestring);
        if (!st->spill_dir) { set_state_free(st); return NULL; }
        if (tf_spill_session_create(st->spill_dir, &st->spill) != TF_OK) { set_state_free(st); return NULL; }
        st->use_spill = 1;
    }

    tf_step *step = calloc(1, sizeof(tf_step));
    if (!step) { set_state_free(st); return NULL; }
    step->process = set_process;
    step->flush = set_flush;
    step->flush_next = st->use_spill ? set_flush_next : NULL;
    step->append_stats = set_append_stats;
    step->destroy = set_destroy;
    step->state = st;
    return step;
}

tf_step *tf_intersect_create(const cJSON *args) {
    return set_create_common(args, 0);
}

tf_step *tf_setdiff_create(const cJSON *args) {
    return set_create_common(args, 1);
}

tf_step *tf_intersect_all_create(const cJSON *args) {
    return set_create_common(args, 4);
}

tf_step *tf_setdiff_all_create(const cJSON *args) {
    return set_create_common(args, 5);
}

static tf_step *union_create_common(const cJSON *args, int all) {
    if (!args) return NULL;
    const char *op = all ? "union-all" : "union";
    cJSON *file_j = cJSON_GetObjectItemCaseSensitive(args, "file");
    if (!cJSON_IsString(file_j) || !file_j->valuestring || !file_j->valuestring[0]) {
        tf_set_last_error("union: file is required");
        return NULL;
    }
    set_state *st = calloc(1, sizeof(set_state));
    if (!st) return NULL;
    st->mode = all ? 3 : 2;
    st->file = strdup(file_j->valuestring);
    if (!st->file) { set_state_free(st); return NULL; }
    const char *validated = tf_policy_validated_path_arg(args, "file");
    if (validated) {
        st->validated_file = strdup(validated);
        if (!st->validated_file) { set_state_free(st); return NULL; }
    }

    cJSON *sorted_j = cJSON_GetObjectItemCaseSensitive(args, "sorted");
    if (sorted_j) {
        if (cJSON_IsTrue(sorted_j)) {
            if (all) {
                tf_set_last_error("union-all: sorted=true is only valid for duplicate-eliminating union");
                set_state_free(st);
                return NULL;
            }
            st->sorted = 1;
        } else if (!cJSON_IsFalse(sorted_j)) {
            tf_set_last_error("union: sorted must be boolean");
            set_state_free(st);
            return NULL;
        }
    }

    cJSON *cols = cJSON_GetObjectItemCaseSensitive(args, "columns");
    if (cols && cJSON_IsArray(cols)) {
        int n = cJSON_GetArraySize(cols);
        st->columns = tf_callocarray_checked(n > 0 ? (size_t)n : 1, sizeof(char *));
        if (!st->columns) { set_state_free(st); return NULL; }
        for (int i = 0; i < n; i++) {
            cJSON *item = cJSON_GetArrayItem(cols, i);
            if (!cJSON_IsString(item) || !item->valuestring || !item->valuestring[0]) {
                tf_set_last_error("union: columns must be non-empty strings");
                set_state_free(st);
                return NULL;
            }
            st->columns[st->n_columns] = strdup(item->valuestring);
            if (!st->columns[st->n_columns]) { set_state_free(st); return NULL; }
            st->n_columns++;
        }
    }

    if (parse_positive_size_arg(args, "max_lookup_rows", TF_MAX_COUNT_ARG, &st->max_lookup_rows, op) < 0 ||
        parse_positive_size_arg(args, "max_lookup_bytes", TF_MAX_STATE_BYTES, &st->max_lookup_bytes, op) < 0 ||
        parse_positive_size_arg(args, "max_output_keys", TF_MAX_COUNT_ARG, &st->max_output_keys, op) < 0 ||
        parse_positive_size_arg(args, "max_state_bytes", TF_MAX_STATE_BYTES, &st->max_state_bytes, op) < 0 ||
        parse_positive_size_arg(args, "spill_memory_bytes", TF_MAX_SPILL_MEMORY_BYTES, &st->spill_memory_bytes, op) < 0 ||
        parse_positive_size_arg(args, "spill_run_rows", TF_MAX_SPILL_RUN_ROWS, &st->configured_run_rows, op) < 0 ||
        parse_positive_size_arg(args, "spill_output_rows", TF_MAX_SPILL_OUTPUT_ROWS, &st->output_batch_rows, op) < 0) {
        set_state_free(st);
        return NULL;
    }
    if (all && st->max_state_bytes > 0) {
        tf_set_last_error("union-all: max_state_bytes is only valid for duplicate-eliminating set ops");
        set_state_free(st);
        return NULL;
    }

    cJSON *spill_j = cJSON_GetObjectItemCaseSensitive(args, "spill_dir");
    if (spill_j) {
        if (!cJSON_IsString(spill_j) || !spill_j->valuestring || !spill_j->valuestring[0]) {
            tf_set_last_error("union: spill_dir must be a non-empty string");
            set_state_free(st);
            return NULL;
        }
        if (all) {
            tf_set_last_error("union-all: spill_dir is only valid for duplicate-eliminating union");
            set_state_free(st);
            return NULL;
        }
        if (st->sorted) {
            tf_set_last_error("union: spill_dir is only valid for unsorted union");
            set_state_free(st);
            return NULL;
        }
        st->spill_dir = strdup(spill_j->valuestring);
        if (!st->spill_dir) { set_state_free(st); return NULL; }
        if (tf_spill_session_create(st->spill_dir, &st->spill) != TF_OK) { set_state_free(st); return NULL; }
        st->use_spill = 1;
    }

    tf_step *step = calloc(1, sizeof(tf_step));
    if (!step) { set_state_free(st); return NULL; }
    step->process = union_process;
    step->flush = union_flush;
    step->flush_next = union_flush_next;
    step->append_stats = set_append_stats;
    step->destroy = set_destroy;
    step->state = st;
    return step;
}

tf_step *tf_union_create(const cJSON *args) {
    return union_create_common(args, 0);
}

tf_step *tf_union_all_create(const cJSON *args) {
    return union_create_common(args, 1);
}
