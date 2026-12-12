/*
 * op_frequency.c — Value counts. Hash map → emit sorted by count desc.
 *
 * Config: {"columns": ["city"]}
 *   or {} for frequency of all columns concatenated.
 */

#include "internal.h"
#include "cJSON.h"
#include "group_key.h"
#include <stdlib.h>
#include <string.h>
#include <stdio.h>

typedef struct {
    char *key;
    char *value;
    size_t count;
    size_t error;
} freq_entry;

typedef struct {
    freq_entry *entries;
    size_t *slots;  /* Entry index + 1, zero for empty. Twice cap, so load <= 1/2. */
    size_t count;
    size_t cap;
    size_t key_bytes;  /* Historical tracked_key_bytes measures the display strings. */
    size_t identity_bytes;
} freq_map;

typedef struct {
    char  **cols;
    size_t  n_cols;
    size_t  max_values;  /* 0 = unlimited */
    size_t  max_state_bytes; /* 0 = unlimited */
    int     approximate;
    int     overflow_other;
    char   *other_label;
    size_t  other_count;
    size_t  approx_replacements;
    size_t  row_index;
    size_t  audit_limit;
    size_t  audit_emitted;
    int     audit;
    tf_audit_options audit_opts;
    freq_map map;
} frequency_state;

static size_t frequency_retained_state_bytes(const frequency_state *st);

static int frequency_limit_error(const frequency_state *st, tf_side_channels *side) {
    char msg[160];
    snprintf(msg, sizeof(msg),
             "frequency: max_values=%zu exceeded while tracking exact counts",
             st->max_values);
    if (tf_side_write_error(side, msg) != TF_OK) return TF_ERROR;
    return TF_ERROR;
}

static int frequency_check_state_bytes(frequency_state *st, tf_side_channels *side) {
    if (!st || st->max_state_bytes == 0) return 0;
    size_t retained = frequency_retained_state_bytes(st);
    if (retained <= st->max_state_bytes) return 0;
    char msg[208];
    snprintf(msg, sizeof(msg),
             "frequency: max_state_bytes=%zu exceeded while tracking %s counts (%zu bytes retained)",
             st->max_state_bytes, st->approximate ? "approximate" : "exact", retained);
    if (tf_side_write_error(side, msg) != TF_OK) return TF_ERROR;
    return TF_ERROR;
}

static char *frequency_value(const tf_batch *b, size_t row, const int *cols, size_t n) {
    size_t cap = 0, len = 0;
    char *buf = NULL;
    for (size_t k = 0; k < n; ++k) {
        size_t c = (size_t)cols[k];
        char tmp[64];
        const char *value;
        if (k && key_append(&buf, &cap, &len, "\x01", 1)) goto fail;
        if (tf_batch_format_cell_as_string(b, row, c, TF_CELL_STRING_NUMERIC_TIME,
                                           tmp, sizeof(tmp), &value) != TF_OK) goto fail;
        if (!value) {
            if (key_append_cstr(&buf, &cap, &len, "\\N")) goto fail;
        } else if (b->col_types[c] == TF_TYPE_BOOL) {
            if (key_append(&buf, &cap, &len, tf_batch_get_bool(b, row, c) ? "T" : "F", 1)) goto fail;
        } else {
            /* Keep the established separator and null spelling. Escape their
             * literal occurrences so displayed tuples can be distinguished. */
            for (;;) {
                size_t plain = strcspn(value, "\\\x01");
                if (key_append(&buf, &cap, &len, value, plain)) goto fail;
                value += plain;
                if (!*value) break;
                if (key_append_cstr(&buf, &cap, &len, *value++ == '\\' ? "\\\\" : "\\x01")) goto fail;
            }
        }
    }
    return buf;
fail:
    free(buf);
    return NULL;
}

static const char *frequency_format_key_for_audit(frequency_state *st, const char *key,
                                                  const tf_batch *b, size_t row,
                                                  char *buf, size_t buf_size) {
    const char *src = key ? key : "";
    if (!st || !buf || buf_size == 0) return src;
    int redact = 0;
    int hash = 0;
    if (b && row < b->n_rows) {
        if (st->n_cols > 0) {
            for (size_t i = 0; i < st->n_cols; i++) {
                int ci = tf_batch_col_index(b, st->cols[i]);
                if (ci < 0) continue;
                const char *name = b->col_names[ci] ? b->col_names[ci] : "";
                if (tf_audit_column_is_redacted(&st->audit_opts, name)) redact = 1;
                if (tf_audit_column_is_hashed(&st->audit_opts, name)) hash = 1;
            }
        } else {
            for (size_t c = 0; c < b->n_cols; c++) {
                const char *name = b->col_names[c] ? b->col_names[c] : "";
                if (tf_audit_column_is_redacted(&st->audit_opts, name)) redact = 1;
                if (tf_audit_column_is_hashed(&st->audit_opts, name)) hash = 1;
            }
        }
    }
    if (redact) {
        snprintf(buf, buf_size, "[REDACTED]");
        return buf;
    }
    if (hash) {
        if (tf_audit_hash_string(src, buf, buf_size) == TF_OK) return buf;
        return "[HASHED]";
    }
    if (st->audit_opts.max_cell_bytes > 0 && strlen(src) > st->audit_opts.max_cell_bytes) {
        size_t n = st->audit_opts.max_cell_bytes;
        if (n + 4 > buf_size) n = buf_size > 4 ? buf_size - 4 : 0;
        if (n > 0) memcpy(buf, src, n);
        snprintf(buf + n, buf_size - n, "...");
        return buf;
    }
    return src;
}

static int emit_frequency_overflow_audit(frequency_state *st, const char *key,
                                         const tf_batch *b, size_t row,
                                         size_t row_no, tf_side_channels *side) {
    if (!st->audit || st->audit_emitted >= st->audit_limit || !side || !side->stats) return TF_OK;
    cJSON *obj = cJSON_CreateObject();
    if (!obj) return TF_ERROR;
    int rc = TF_ERROR;
    if (tf_json_add_string(obj, "type", "audit") != TF_OK ||
        tf_json_add_string(obj, "op", "frequency") != TF_OK ||
        tf_json_add_string(obj, "event", "category_overflow") != TF_OK ||
        tf_json_add_string(obj, "reason", "max_values_overflow") != TF_OK ||
        tf_json_add_string(obj, "channel", "audit") != TF_OK ||
        tf_json_add_string(obj, "action", "other") != TF_OK) {
        goto done;
    }
    char key_buf[256];
    const char *safe_key = frequency_format_key_for_audit(st, key, b, row, key_buf, sizeof(key_buf));
    if (tf_json_add_string(obj, "value", safe_key ? safe_key : "") != TF_OK ||
        tf_json_add_string(obj, "bucket", st->other_label ? st->other_label : "__other__") != TF_OK ||
        tf_json_add_number(obj, "row", (double)row_no) != TF_OK ||
        tf_json_add_number(obj, "max_values", (double)st->max_values) != TF_OK ||
        tf_json_add_number(obj, "tracked_values", (double)st->map.count) != TF_OK) {
        goto done;
    }
    cJSON *row_obj = tf_audit_row_to_json(b, row, &st->audit_opts);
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

static size_t frequency_slot(const freq_map *map, const char *key) {
    size_t mask = 2 * map->cap - 1;
    size_t slot = group_hash(key) & mask;
    while (map->slots[slot] && strcmp(map->entries[map->slots[slot] - 1].key, key))
        slot = (slot + 1) & mask;
    return slot;
}

static void frequency_index(freq_map *map) {
    memset(map->slots, 0, 2 * map->cap * sizeof(size_t));
    for (size_t i = 0; i < map->count; ++i)
        map->slots[frequency_slot(map, map->entries[i].key)] = i + 1;
}

static int frequency_grow(freq_map *map) {
    size_t cap, slots;
    if (tf_size_grow_pow2(map->cap, map->count + 1, 32, &cap) != TF_OK ||
        tf_size_mul(cap, 2, &slots) != TF_OK) return TF_ERROR;
    size_t *index = tf_mallocarray_checked(slots, sizeof(size_t));
    if (!index) return TF_ERROR;
    freq_entry *entries = tf_reallocarray_checked(map->entries, cap, sizeof(freq_entry));
    if (!entries) { free(index); return TF_ERROR; }
    free(map->slots);
    map->slots = index;
    map->entries = entries;
    map->cap = cap;
    frequency_index(map);
    return TF_OK;
}

static int frequency_tiebreak(const freq_entry *a, const freq_entry *b) {
    if (a->error != b->error) return a->error < b->error ? -1 : 1;
    int cmp = strcmp(a->value, b->value);
    return cmp ? cmp : strcmp(a->key, b->key);
}

static int frequency_compare(const void *left, const void *right) {
    const freq_entry *a = left, *b = right;
    if (a->count != b->count) return a->count > b->count ? -1 : 1;
    return frequency_tiebreak(a, b);
}

static void frequency_remove(freq_map *map, const char *key) {
    size_t mask = 2 * map->cap - 1;
    size_t hole = frequency_slot(map, key);
    for (size_t i = (hole + 1) & mask; map->slots[i]; i = (i + 1) & mask) {
        size_t id = map->slots[i];
        size_t home = group_hash(map->entries[id - 1].key) & mask;
        /* Move only keys whose probe path crosses the hole, including wraparound. */
        if (((hole - home) & mask) < ((i - home) & mask)) {
            map->slots[hole] = id;
            hole = i;
        }
    }
    map->slots[hole] = 0;
}

static int frequency_less(const freq_entry *a, const freq_entry *b) {
    return a->count == b->count ? frequency_tiebreak(a, b) < 0 : a->count < b->count;
}

/* After the first eviction, entries themselves form a min-heap. Both hits
 * and replacements only increase counts. No auxiliary retained state. */
static void frequency_sift_down(freq_map *map, size_t i) {
    freq_entry *entries = map->entries;
    while (i < map->count / 2) {
        size_t child = 2 * i + 1;
        if (child + 1 < map->count && frequency_less(&entries[child + 1], &entries[child]))
            child++;
        if (!frequency_less(&entries[child], &entries[i])) break;
        size_t a = frequency_slot(map, entries[i].key);
        size_t b = frequency_slot(map, entries[child].key);
        freq_entry tmp = entries[i];
        entries[i] = entries[child];
        entries[child] = tmp;
        map->slots[a] = child + 1;
        map->slots[b] = i + 1;
        i = child;
    }
}

static int freq_add(frequency_state *st, const char *key, const tf_batch *b,
                    const int *cols, size_t n_cols, size_t row, size_t row_no, tf_side_channels *side) {
    freq_map *map = &st->map;
    if (map->count) {
        size_t id = map->slots[frequency_slot(map, key)];
        if (id) {
            size_t *count = &map->entries[id - 1].count;
            if (tf_size_add(*count, 1, count) != TF_OK) return TF_ERROR;
            if (st->approx_replacements) frequency_sift_down(map, id - 1);
            return TF_OK;
        }
    }
    char *value = frequency_value(b, row, cols, n_cols);
    if (!value) return TF_ERROR;
    int full = st->max_values && map->count >= st->max_values;
    int label = st->overflow_other && !strcmp(value, st->other_label);
    if (label || (full && !st->approximate)) {
        if (!st->overflow_other) {
            free(value);
            return frequency_limit_error(st, side);
        }
        int rc = tf_size_add(st->other_count, 1, &st->other_count);
        if (rc == TF_OK && !label)
            rc = emit_frequency_overflow_audit(st, value, b, row, row_no, side);
        free(value);
        return rc;
    }

    if (!full && map->count == map->cap && frequency_grow(map) != TF_OK) goto fail;
    if (full && !st->approx_replacements) {
        for (size_t i = map->count / 2; i > 0; --i) frequency_sift_down(map, i - 1);
    }
    size_t id = full ? 0 : map->count;
    freq_entry old = full ? map->entries[id] : (freq_entry){0};
    size_t key_bytes = map->key_bytes, identity_bytes = map->identity_bytes;
    if (full) {
        key_bytes -= strlen(old.value) + 1;
        identity_bytes -= strlen(old.key) + 1;
    }
    if (tf_size_add(key_bytes, strlen(value) + 1, &key_bytes) != TF_OK ||
        tf_size_add(identity_bytes, strlen(key) + 1, &identity_bytes) != TF_OK ||
        old.count == SIZE_MAX || (full && st->approx_replacements == SIZE_MAX)) goto fail;
    char *identity = strdup(key);
    char *display = strdup(value);
    if (!identity || !display) { free(identity); free(display); goto fail; }
    free(value);
    if (full) frequency_remove(map, old.key);
    free(old.key);
    free(old.value);
    map->entries[id] = (freq_entry){identity, display, old.count + 1, old.count};
    map->key_bytes = key_bytes;
    map->identity_bytes = identity_bytes;
    map->slots[frequency_slot(map, key)] = id + 1;
    if (full) {
        st->approx_replacements++;
        frequency_sift_down(map, id);
    } else {
        map->count++;
    }
    return frequency_check_state_bytes(st, side);
fail:
    free(value);
    return TF_ERROR;
}

static int frequency_process(tf_step *self, tf_batch *in, tf_batch **out,
                             tf_side_channels *side) {
    frequency_state *st = self->state;
    *out = NULL;

    size_t n_keys = st->n_cols ? st->n_cols : in->n_cols;
    int *col_indices = tf_mallocarray_checked(n_keys ? n_keys : 1, sizeof(int));
    if (!col_indices) return TF_ERROR;
    if (st->n_cols > 0) {
        for (size_t k = 0; k < n_keys; k++) {
            col_indices[k] = tf_batch_col_index(in, st->cols[k]);
            if (col_indices[k] < 0) {
                char msg[256];
                snprintf(msg, sizeof(msg), "frequency: column '%s' not found",
                         st->cols[k] ? st->cols[k] : "");
                free(col_indices);
                if (tf_side_write_error(side, msg) != TF_OK) return TF_ERROR;
                return TF_ERROR;
            }
        }
    } else {
        for (size_t k = 0; k < n_keys; k++) col_indices[k] = (int)k;
    }

    size_t row_base = st->row_index;
    for (size_t r = 0; r < in->n_rows; r++) {
        char *key = build_group_key(in, r, col_indices, n_keys);
        if (!key) { free(col_indices); return TF_ERROR; }
        size_t row_no = 0;
        if (tf_size_add(row_base, r, &row_no) != TF_OK ||
            tf_size_add(row_no, 1, &row_no) != TF_OK ||
            freq_add(st, key, in, col_indices, n_keys, r, row_no, side) != 0) {
            free(key);
            free(col_indices);
            return TF_ERROR;
        }
        free(key);
    }

    if (tf_size_add(st->row_index, in->n_rows, &st->row_index) != TF_OK) {
        free(col_indices);
        return TF_ERROR;
    }
    free(col_indices);
    return TF_OK;
}

static int frequency_flush(tf_step *self, tf_batch **out, tf_side_channels *side) {
    (void)side;
    frequency_state *st = self->state;
    *out = NULL;

    size_t n = 0;
    if (tf_size_add(st->map.count, st->other_count > 0 ? 1u : 0u, &n) != TF_OK) return TF_ERROR;
    if (n == 0) return TF_OK;

    freq_entry *rows = tf_mallocarray_checked(n, sizeof(*rows));
    if (!rows) return TF_ERROR;
    if (st->map.count) memcpy(rows, st->map.entries, st->map.count * sizeof(*rows));
    if (st->other_count)
        rows[st->map.count] = (freq_entry){"", st->other_label, st->other_count, 0};
    qsort(rows, n, sizeof(*rows), frequency_compare);

    tf_batch *ob = tf_batch_create(st->approximate ? 3 : 2, n);
    if (!ob || tf_batch_set_schema(ob, 0, "value", TF_TYPE_STRING) != TF_OK ||
        tf_batch_set_schema(ob, 1, "count", TF_TYPE_INT64) != TF_OK ||
        (st->approximate && tf_batch_set_schema(ob, 2, "error", TF_TYPE_INT64) != TF_OK))
        goto fail;
    for (size_t i = 0; i < n; i++) {
        if (tf_batch_ensure_capacity(ob, i + 1) != TF_OK ||
            tf_batch_set_string(ob, i, 0, rows[i].value) != TF_OK ||
            tf_batch_set_int64(ob, i, 1, (int64_t)rows[i].count) != TF_OK ||
            (st->approximate && tf_batch_set_int64(ob, i, 2, (int64_t)rows[i].error) != TF_OK) ||
            tf_batch_expose_row(ob, i) != TF_OK) goto fail;
    }
    free(rows);
    *out = ob;
    return TF_OK;
fail:
    free(rows);
    tf_batch_free(ob);
    return TF_ERROR;
}

static size_t frequency_retained_state_bytes(const frequency_state *st) {
    if (!st) return 0;
    size_t bytes, slots;
    if (tf_size_mul(st->map.cap, sizeof(freq_entry) + 2 * sizeof(size_t), &slots) != TF_OK ||
        tf_size_add(st->map.key_bytes, st->map.identity_bytes, &bytes) != TF_OK ||
        tf_size_add(bytes, slots, &bytes) != TF_OK) return SIZE_MAX;
    if (st->other_label) {
        size_t label_bytes = 0;
        if (tf_size_add(strlen(st->other_label), 1, &label_bytes) != TF_OK ||
            tf_size_add(bytes, label_bytes, &bytes) != TF_OK) {
            return SIZE_MAX;
        }
    }
    return bytes;
}

static int frequency_append_stats(tf_step *self, tf_buffer *out) {
    if (!self || !self->state || !out) return TF_ERROR;
    frequency_state *st = self->state;
    char buf[420];
    snprintf(buf, sizeof(buf),
             ",\"tracked_values\":%zu,\"tracked_key_bytes\":%zu,"
             "\"overflow_count\":%zu,\"retained_state_bytes\":%zu,\"max_state_bytes\":%zu",
             st->map.count, st->map.key_bytes, st->other_count,
             frequency_retained_state_bytes(st), st->max_state_bytes);
    if (tf_buffer_write_str(out, buf) != TF_OK) return TF_ERROR;
    if (st->approximate) {
        snprintf(buf, sizeof(buf),
                 ",\"approximate\":true,\"approx_replacements\":%zu",
                 st->approx_replacements);
        if (tf_buffer_write_str(out, buf) != TF_OK) return TF_ERROR;
    }
    return TF_OK;
}

static void frequency_state_free(frequency_state *st) {
    if (st) {
        tf_audit_options_free(&st->audit_opts);
        if (st->cols) {
            for (size_t i = 0; i < st->n_cols; i++) free(st->cols[i]);
        }
        free(st->cols);
        free(st->other_label);
        for (size_t i = 0; i < st->map.count; i++) {
            free(st->map.entries[i].key);
            free(st->map.entries[i].value);
        }
        free(st->map.entries);
        free(st->map.slots);
        free(st);
    }
}

static void frequency_destroy(tf_step *self) {
    if (self) frequency_state_free(self->state);
    free(self);
}

tf_step *tf_frequency_create(const cJSON *args) {
    frequency_state *st = calloc(1, sizeof(frequency_state));
    if (!st) return NULL;
    tf_audit_options_init(&st->audit_opts, 1);
    st->audit_limit = 1000;

    if (args) {
        size_t parsed_size = 0;
        int has_max_values = tf_json_get_size_arg(args, "max_values",
                                                  1, TF_MAX_COUNT_ARG,
                                                  &parsed_size, "frequency");
        if (has_max_values < 0) { frequency_state_free(st); return NULL; }
        if (has_max_values > 0) st->max_values = parsed_size;

        int has_max_state = tf_json_get_size_arg(args, "max_state_bytes",
                                                 1, TF_MAX_STATE_BYTES,
                                                 &parsed_size, "frequency");
        if (has_max_state < 0) { frequency_state_free(st); return NULL; }
        if (has_max_state > 0) st->max_state_bytes = parsed_size;

        int mode_approx = -1;
        cJSON *mode = cJSON_GetObjectItemCaseSensitive(args, "mode");
        if (mode) {
            if (!cJSON_IsString(mode) || !mode->valuestring) {
                tf_set_last_error("frequency: mode must be exact or approx");
                frequency_state_free(st);
                return NULL;
            }
            if (strcmp(mode->valuestring, "approx") == 0) {
                mode_approx = 1;
            } else if (strcmp(mode->valuestring, "exact") == 0) {
                mode_approx = 0;
            } else {
                tf_set_last_error("frequency: mode must be exact or approx");
                frequency_state_free(st);
                return NULL;
            }
        }
        cJSON *approx = cJSON_GetObjectItemCaseSensitive(args, "approx");
        if (approx) {
            if (!cJSON_IsBool(approx)) {
                tf_set_last_error("frequency: approx must be true or false");
                frequency_state_free(st);
                return NULL;
            }
            int approx_value = cJSON_IsTrue(approx) ? 1 : 0;
            if (mode_approx >= 0 && mode_approx != approx_value) {
                tf_set_last_error("frequency: mode and approx conflict");
                frequency_state_free(st);
                return NULL;
            }
            st->approximate = approx_value;
        } else if (mode_approx >= 0) {
            st->approximate = mode_approx;
        }

        cJSON *audit_j = cJSON_GetObjectItemCaseSensitive(args, "audit");
        st->audit = cJSON_IsTrue(audit_j) ? 1 : 0;
        cJSON *audit_limit_j = cJSON_GetObjectItemCaseSensitive(args, "audit_limit");
        if (!audit_limit_j) audit_limit_j = cJSON_GetObjectItemCaseSensitive(args, "auditLimit");
        if (audit_limit_j) {
            if (tf_json_get_size_arg_any(args, "audit_limit", "auditLimit",
                                         1, TF_MAX_AUDIT_RECORDS,
                                         &parsed_size, "frequency") < 0) {
                frequency_state_free(st);
                return NULL;
            }
            st->audit_limit = parsed_size;
        }

        if (tf_audit_options_parse(&st->audit_opts, args, "frequency") != TF_OK) {
            frequency_state_free(st);
            return NULL;
        }

        cJSON *overflow = cJSON_GetObjectItemCaseSensitive(args, "overflow");
        if (cJSON_IsString(overflow)) {
            if (strcmp(overflow->valuestring, "other") == 0) {
                st->overflow_other = 1;
            } else if (strcmp(overflow->valuestring, "error") != 0) {
                tf_set_last_error("frequency: overflow must be error or other");
                frequency_state_free(st);
                return NULL;
            }
        }
        cJSON *other = cJSON_GetObjectItemCaseSensitive(args, "other");
        const char *other_label = cJSON_IsString(other) ? other->valuestring : "__other__";
        if (st->approximate) {
            if (st->max_values == 0) {
                tf_set_last_error("frequency: mode=approx requires max_values");
                frequency_state_free(st);
                return NULL;
            }
            if (st->overflow_other) {
                tf_set_last_error("frequency: mode=approx and overflow=other are mutually exclusive");
                frequency_state_free(st);
                return NULL;
            }
        }
        if (st->overflow_other) {
            if (st->max_values == 0) {
                tf_set_last_error("frequency: overflow=other requires max_values");
                frequency_state_free(st);
                return NULL;
            }
            if (!other_label || other_label[0] == '\0') {
                tf_set_last_error("frequency: other label cannot be empty");
                frequency_state_free(st);
                return NULL;
            }
            st->other_label = strdup(other_label);
            if (!st->other_label) { frequency_state_free(st); return NULL; }
        }

        cJSON *columns = cJSON_GetObjectItemCaseSensitive(args, "columns");
        if (columns) {
            if (!cJSON_IsArray(columns)) {
                tf_set_last_error("frequency: columns must be an array");
                frequency_state_free(st);
                return NULL;
            }
            int n = cJSON_GetArraySize(columns);
            if (n > 0) {
                st->cols = tf_callocarray_checked((size_t)n, sizeof(char *));
                if (!st->cols) { frequency_state_free(st); return NULL; }
                st->n_cols = (size_t)n;
                for (int i = 0; i < n; i++) {
                    cJSON *item = cJSON_GetArrayItem(columns, i);
                    if (!cJSON_IsString(item) || !item->valuestring || !item->valuestring[0]) {
                        tf_set_last_error("frequency: column names must be non-empty strings");
                        frequency_state_free(st);
                        return NULL;
                    }
                    st->cols[i] = strdup(item->valuestring);
                    if (!st->cols[i]) { frequency_state_free(st); return NULL; }
                }
            }
        }
    }

    tf_step *step = calloc(1, sizeof(tf_step));
    if (!step) { frequency_state_free(st); return NULL; }
    step->process = frequency_process;
    step->flush = frequency_flush;
    step->append_stats = frequency_append_stats;
    step->destroy = frequency_destroy;
    step->state = st;
    return step;
}
