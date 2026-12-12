/*
 * op_cast.c - Type conversion.
 *
 * Config: {"mapping": {"age": "int", "score": "float", "active": "bool"}}
 */

#include "internal.h"
#include "op_options.h"
#include "date_utils.h"
#include "cJSON.h"
#include <errno.h>
#include <stdlib.h>
#include <string.h>
#include <stdio.h>

/* Cast is row-local. Audit records are opt-in and capped so parse/coercion
 * diagnostics cannot become an unbounded second output stream. */
typedef struct {
    char    **col_names;
    tf_type  *target_types;
    size_t    n;
    size_t    row_index;
    size_t    audit_limit;
    size_t    audit_emitted;
    size_t    coercion_failures;
    size_t    coercion_nulled;
    int       audit;
    cast_error_policy on_error;
    tf_audit_options audit_opts;
} cast_state;

typedef struct {
    size_t col;
    tf_type src_t;
    tf_type dst_t;
    const char *event;
    const char *reason;
} cast_audit_event;

static const char *cast_error_policy_name(cast_error_policy p) {
    switch (p) {
        case CAST_ON_ERROR_COERCE: return "coerce";
        case CAST_ON_ERROR_FAIL: return "fail";
        case CAST_ON_ERROR_NULL: return "null";
        default: return "coerce";
    }
}

static const char *cast_type_name(tf_type t) {
    switch (t) {
        case TF_TYPE_BOOL: return "bool";
        case TF_TYPE_INT64: return "int";
        case TF_TYPE_FLOAT64: return "float";
        case TF_TYPE_STRING: return "string";
        case TF_TYPE_DATE: return "date";
        case TF_TYPE_TIMESTAMP: return "timestamp";
        case TF_TYPE_NULL: return "null";
        default: return "unknown";
    }
}

static int compare_names(const void *a, const void *b) {
    return strcmp(*(const char *const *)a, *(const char *const *)b);
}

static int diagnostic_length(const char *s) {
    size_t n = strnlen(s, 48);
    while (n && ((unsigned char)s[n] & 0xc0) == 0x80) n--;
    return (int)n;
}

int tf_cast_check_options(const cJSON *args, char *error, size_t size) {
    const cJSON *mapping = cJSON_GetObjectItemCaseSensitive(args, "mapping");
    if (!cJSON_IsObject(mapping) || !mapping->child) {
        snprintf(error, size, "cast: mapping must be a nonempty object");
        return TF_ERROR;
    }
    if (tf_cast_policy(args) == CAST_ON_ERROR_INVALID) {
        snprintf(error, size, "cast: on_error must be coerce, fail, or null and specified only once");
        return TF_ERROR;
    }
    size_t count = 0;
    const cJSON *entry;
    cJSON_ArrayForEach(entry, mapping) {
        const char *column = entry->string;
        if (!column || !*column) {
            snprintf(error, size, "cast: column name cannot be empty");
            return TF_ERROR;
        }
        const char *type = cJSON_GetStringValue(entry);
        if (tf_cast_type(type) == TF_TYPE_NULL) {
            if (!type) type = "<non-string>";
            snprintf(error, size, "cast: invalid target '%.*s' for column '%.*s'. Expected "
                     "int/int64, float/float64, string/str, bool/boolean, date, timestamp/datetime",
                     diagnostic_length(type), type, diagnostic_length(column), column);
            return TF_ERROR;
        }
        count++;
    }
    if (count == 1) return TF_OK;

    /* cJSON preserves duplicate keys. Check without reordering the recipe. */
    const char **names = tf_mallocarray_checked(count, sizeof(*names));
    if (!names) {
        snprintf(error, size, "cast: out of memory checking column names");
        return TF_ERROR;
    }
    size_t i = 0;
    cJSON_ArrayForEach(entry, mapping) names[i++] = entry->string;
    qsort(names, count, sizeof(*names), compare_names);
    for (i = 1; i < count; i++) {
        if (!strcmp(names[i - 1], names[i])) {
            snprintf(error, size, "cast: duplicate column '%.*s'", diagnostic_length(names[i]), names[i]);
            free(names);
            return TF_ERROR;
        }
    }
    free(names);
    return TF_OK;
}

static int only_ascii_ws(const char *s) {
    if (!s) return 1;
    while (*s) {
        if (*s != ' ' && *s != '\t' && *s != '\n' && *s != '\r' && *s != '\f' && *s != '\v') return 0;
        s++;
    }
    return 1;
}

static int strict_int_parse_ok(const char *s, const char **reason) {
    char *end = NULL;
    errno = 0;
    (void)strtoll(s ? s : "", &end, 10);
    if (!s || end == s) { if (reason) *reason = "invalid_integer"; return 0; }
    if (errno == ERANGE) { if (reason) *reason = "integer_out_of_range"; return 0; }
    if (!only_ascii_ws(end)) { if (reason) *reason = "trailing_characters"; return 0; }
    return 1;
}

static int strict_float_parse_ok(const char *s, const char **reason) {
    char *end = NULL;
    errno = 0;
    (void)strtod(s ? s : "", &end);
    if (!s || end == s) { if (reason) *reason = "invalid_float"; return 0; }
    if (errno == ERANGE) { if (reason) *reason = "float_out_of_range"; return 0; }
    if (!only_ascii_ws(end)) { if (reason) *reason = "trailing_characters"; return 0; }
    return 1;
}

static int strict_date_parse_ok(const char *s, const char **reason) {
    int y, m, d, nread = 0;
    if (s && sscanf(s, "%d-%d-%d%n", &y, &m, &d, &nread) == 3) {
        if (only_ascii_ws(s + nread)) return 1;
        if (reason) *reason = "trailing_characters";
        return 0;
    }
    if (reason) *reason = "invalid_date";
    return 0;
}

static int strict_timestamp_parse_ok(const char *s, const char **reason) {
    int y, mo, d, h, mi, se, nread = 0;
    if (s && sscanf(s, "%d-%d-%dT%d:%d:%d%n", &y, &mo, &d, &h, &mi, &se, &nread) == 6) {
        if (only_ascii_ws(s + nread)) return 1;
        if (reason) *reason = "trailing_characters";
        return 0;
    }
    nread = 0;
    if (s && sscanf(s, "%d-%d-%d %d:%d:%d%n", &y, &mo, &d, &h, &mi, &se, &nread) == 6) {
        if (only_ascii_ws(s + nread)) return 1;
        if (reason) *reason = "trailing_characters";
        return 0;
    }
    nread = 0;
    if (s && sscanf(s, "%d-%d-%d%n", &y, &mo, &d, &nread) == 3) {
        if (only_ascii_ws(s + nread)) return 1;
        if (reason) *reason = "trailing_characters";
        return 0;
    }
    if (reason) *reason = "invalid_timestamp";
    return 0;
}

static int emit_cast_audit(cast_state *st, const tf_batch *before_b, const tf_batch *after_b,
                           size_t row, size_t col, size_t row_no, tf_type src_t, tf_type dst_t,
                           const char *event, const char *reason, tf_side_channels *side) {
    if (!st->audit || st->audit_emitted >= st->audit_limit || !side || !side->stats) return TF_OK;
    cJSON *obj = cJSON_CreateObject();
    if (!obj) return TF_ERROR;
    int rc = TF_ERROR;
    if (tf_json_add_string(obj, "type", "audit") != TF_OK ||
        tf_json_add_string(obj, "op", "cast") != TF_OK ||
        tf_json_add_string(obj, "event", event ? event : "value_changed") != TF_OK ||
        tf_json_add_string(obj, "reason", reason ? reason : "type_cast") != TF_OK ||
        tf_json_add_string(obj, "channel", "audit") != TF_OK) {
        goto done;
    }
    const char *column_name = before_b->col_names[col] ? before_b->col_names[col] : "";
    if (tf_json_add_string(obj, "column", column_name) != TF_OK ||
        tf_json_add_string(obj, "from_type", cast_type_name(src_t)) != TF_OK ||
        tf_json_add_string(obj, "to_type", cast_type_name(dst_t)) != TF_OK ||
        tf_json_add_string(obj, "expected", cast_type_name(dst_t)) != TF_OK ||
        tf_json_add_string(obj, "on_error", cast_error_policy_name(st->on_error)) != TF_OK) {
        goto done;
    }
    if (src_t == TF_TYPE_STRING && !tf_batch_is_null(before_b, row, col)) {
        if (tf_json_add_audit_string(obj, "actual", &st->audit_opts, column_name,
                                     tf_batch_get_string(before_b, row, col)) != TF_OK)
            goto done;
    }
    if (tf_json_add_string(obj, "action", "cast") != TF_OK ||
        tf_json_add_number(obj, "row", (double)row_no) != TF_OK) {
        goto done;
    }
    cJSON *before = tf_audit_cell_to_json(before_b, row, col, &st->audit_opts);
    if (!before || tf_json_add_item(obj, "before", before) != TF_OK) goto done;
    cJSON *after = tf_audit_cell_to_json(after_b, row, col, &st->audit_opts);
    if (!after || tf_json_add_item(obj, "after", after) != TF_OK) goto done;
    cJSON *row_obj = tf_audit_row_to_json(after_b, row, &st->audit_opts);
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

static int cast_process(tf_step *self, tf_batch *in, tf_batch **out,
                        tf_side_channels *side) {
    cast_state *st = self->state;
    *out = NULL;
    size_t row_base = st->row_index;

    tf_type *out_types = tf_mallocarray_checked(in->n_cols > 0 ? in->n_cols : 1,
                                                sizeof(tf_type));
    if (!out_types) return TF_ERROR;
    for (size_t c = 0; c < in->n_cols; c++) out_types[c] = in->col_types[c];
    for (size_t k = 0; k < st->n; k++) {
        int ci = tf_batch_col_index(in, st->col_names[k]);
        if (ci < 0) {
            char msg[256];
            snprintf(msg, sizeof(msg), "cast: column '%.*s' not found",
                     diagnostic_length(st->col_names[k]), st->col_names[k]);
            tf_set_last_error(msg);
            free(out_types);
            return TF_ERROR;
        }
        out_types[ci] = st->target_types[k];
    }

    cast_audit_event *audit_events = NULL;
    tf_batch *ob = tf_batch_create(in->n_cols, in->n_rows);
    if (!ob) { free(out_types); return TF_ERROR; }
    for (size_t c = 0; c < in->n_cols; c++) {
        if (tf_batch_set_schema(ob, c, in->col_names[c], out_types[c]) != TF_OK) goto fail;
    }
    if (st->audit) {
        audit_events = tf_callocarray_checked(in->n_cols > 0 ? in->n_cols : 1,
                                              sizeof(cast_audit_event));
        if (!audit_events) goto fail;
    }

    for (size_t r = 0; r < in->n_rows; r++) {
        size_t needed_rows = 0;
        if (tf_size_add(r, 1, &needed_rows) != TF_OK ||
            tf_batch_ensure_capacity(ob, needed_rows) != TF_OK) {
            goto fail;
        }
        size_t audit_count = 0;
        int row_failed = 0;
        size_t row_failed_col = 0;
        const char *row_failed_reason = NULL;
        for (size_t c = 0; c < in->n_cols; c++) {
            if (row_failed) {
                if (tf_batch_is_null(in, r, c)) {
                    if (tf_batch_set_null(ob, r, c) != TF_OK) goto fail;
                } else if (in->col_types[c] == out_types[c]) {
                    if (tf_batch_copy_cell(ob, r, c, in, r, c) != TF_OK) goto fail;
                } else if (tf_batch_set_null(ob, r, c) != TF_OK) {
                    goto fail;
                }
                continue;
            }
            if (tf_batch_is_null(in, r, c)) {
                if (tf_batch_set_null(ob, r, c) != TF_OK) goto fail;
                continue;
            }
            tf_type src_t = in->col_types[c];
            tf_type dst_t = out_types[c];
            const char *failure_reason = NULL;
            int write_rc = TF_OK;

            if (src_t == dst_t) {
                if (tf_batch_copy_cell(ob, r, c, in, r, c) != TF_OK) goto fail;
                continue;
            }

            if (dst_t == TF_TYPE_STRING) {
                switch (src_t) {
                    case TF_TYPE_INT64:
                    case TF_TYPE_FLOAT64:
                    case TF_TYPE_BOOL:
                    case TF_TYPE_DATE:
                    case TF_TYPE_TIMESTAMP:
                        write_rc = tf_batch_copy_cell_as_string(ob, r, c, in, r, c);
                        break;
                    default:
                        failure_reason = "unsupported_conversion";
                        write_rc = tf_batch_set_string(ob, r, c, "");
                        break;
                }
            } else if (dst_t == TF_TYPE_INT64) {
                int64_t v = 0;
                if (src_t == TF_TYPE_FLOAT64) v = (int64_t)tf_batch_get_float64(in, r, c);
                else if (src_t == TF_TYPE_STRING) {
                    const char *s = tf_batch_get_string(in, r, c);
                    v = strtoll(s ? s : "", NULL, 10);
                    strict_int_parse_ok(s, &failure_reason);
                } else if (src_t == TF_TYPE_BOOL) v = tf_batch_get_bool(in, r, c) ? 1 : 0;
                else if (src_t == TF_TYPE_TIMESTAMP) v = tf_batch_get_timestamp(in, r, c);
                else failure_reason = "unsupported_conversion";
                write_rc = tf_batch_set_int64(ob, r, c, v);
            } else if (dst_t == TF_TYPE_FLOAT64) {
                double v = 0;
                if (src_t == TF_TYPE_INT64) v = (double)tf_batch_get_int64(in, r, c);
                else if (src_t == TF_TYPE_STRING) {
                    const char *s = tf_batch_get_string(in, r, c);
                    v = strtod(s ? s : "", NULL);
                    strict_float_parse_ok(s, &failure_reason);
                } else if (src_t == TF_TYPE_BOOL) v = tf_batch_get_bool(in, r, c) ? 1.0 : 0.0;
                else failure_reason = "unsupported_conversion";
                write_rc = tf_batch_set_float64(ob, r, c, v);
            } else if (dst_t == TF_TYPE_BOOL) {
                bool v = false;
                if (src_t == TF_TYPE_INT64) v = tf_batch_get_int64(in, r, c) != 0;
                else if (src_t == TF_TYPE_FLOAT64) v = tf_batch_get_float64(in, r, c) != 0.0;
                else if (src_t == TF_TYPE_STRING) {
                    const char *s = tf_batch_get_string(in, r, c);
                    v = s && strlen(s) > 0 && strcmp(s, "false") != 0;
                    if (!s || (strcmp(s, "true") != 0 && strcmp(s, "false") != 0)) failure_reason = "non_canonical_bool";
                } else failure_reason = "unsupported_conversion";
                write_rc = tf_batch_set_bool(ob, r, c, v);
            } else if (dst_t == TF_TYPE_DATE) {
                int32_t v = 0;
                if (src_t == TF_TYPE_STRING) {
                    const char *s = tf_batch_get_string(in, r, c);
                    int y, m, d;
                    if (s && sscanf(s, "%d-%d-%d", &y, &m, &d) == 3)
                        v = tf_date_from_ymd(y, m, d);
                    strict_date_parse_ok(s, &failure_reason);
                } else if (src_t == TF_TYPE_TIMESTAMP) {
                    v = (int32_t)(tf_batch_get_timestamp(in, r, c) / (86400LL * 1000000LL));
                } else failure_reason = "unsupported_conversion";
                write_rc = tf_batch_set_date(ob, r, c, v);
            } else if (dst_t == TF_TYPE_TIMESTAMP) {
                int64_t v = 0;
                if (src_t == TF_TYPE_STRING) {
                    const char *s = tf_batch_get_string(in, r, c);
                    size_t slen = s ? strlen(s) : 0;
                    int32_t dv;
                    if (slen >= 19) {
                        int y, mo, d, h, mi, se;
                        if (sscanf(s, "%d-%d-%dT%d:%d:%d", &y, &mo, &d, &h, &mi, &se) == 6)
                            v = tf_timestamp_from_parts(y, mo, d, h, mi, se, 0);
                        else if (sscanf(s, "%d-%d-%d %d:%d:%d", &y, &mo, &d, &h, &mi, &se) == 6)
                            v = tf_timestamp_from_parts(y, mo, d, h, mi, se, 0);
                    } else if (slen == 10) {
                        int y, m, d;
                        if (sscanf(s, "%d-%d-%d", &y, &m, &d) == 3) {
                            dv = tf_date_from_ymd(y, m, d);
                            v = (int64_t)dv * 86400LL * 1000000LL;
                        }
                    }
                    strict_timestamp_parse_ok(s, &failure_reason);
                } else if (src_t == TF_TYPE_DATE) {
                    v = (int64_t)tf_batch_get_date(in, r, c) * 86400LL * 1000000LL;
                } else if (src_t == TF_TYPE_INT64) {
                    v = tf_batch_get_int64(in, r, c);
                } else failure_reason = "unsupported_conversion";
                write_rc = tf_batch_set_timestamp(ob, r, c, v);
            } else {
                failure_reason = "unsupported_conversion";
                write_rc = tf_batch_set_null(ob, r, c);
            }
            if (write_rc != TF_OK) goto fail;

            if (failure_reason) {
                st->coercion_failures++;
                if (st->on_error == CAST_ON_ERROR_NULL || st->on_error == CAST_ON_ERROR_FAIL) {
                    if (tf_batch_set_null(ob, r, c) != TF_OK) goto fail;
                    if (st->on_error == CAST_ON_ERROR_NULL) st->coercion_nulled++;
                }
            }

            if (st->audit) {
                const char *event = failure_reason ? "coercion_failed" : "value_changed";
                const char *reason = failure_reason ? failure_reason : "type_cast";
                if (st->audit_emitted < st->audit_limit &&
                    audit_count < st->audit_limit - st->audit_emitted) {
                    audit_events[audit_count++] = (cast_audit_event){
                        .col = c,
                        .src_t = src_t,
                        .dst_t = dst_t,
                        .event = event,
                        .reason = reason,
                    };
                }
            }

            if (failure_reason && st->on_error == CAST_ON_ERROR_FAIL) {
                row_failed = 1;
                row_failed_col = c;
                row_failed_reason = failure_reason;
            }
        }
        if (tf_batch_expose_row(ob, r) != TF_OK) goto fail;
        if (audit_count > 0 || row_failed) {
            size_t row_no = 0;
            if (tf_size_add(row_base, r, &row_no) != TF_OK ||
                tf_size_add(row_no, 1, &row_no) != TF_OK) {
                goto fail;
            }
            for (size_t i = 0; i < audit_count; i++) {
                cast_audit_event *ev = &audit_events[i];
                if (emit_cast_audit(st, in, ob, r, ev->col, row_no, ev->src_t,
                                    ev->dst_t, ev->event, ev->reason, side) != TF_OK) {
                    goto fail;
                }
            }
            if (row_failed) {
                char msg[512];
                snprintf(msg, sizeof(msg), "cast failed at row %zu column '%s': %s",
                         row_no,
                         in->col_names[row_failed_col] ? in->col_names[row_failed_col] : "",
                         row_failed_reason ? row_failed_reason : "type_cast");
                tf_set_last_error(msg);
                goto fail;
            }
        }
    }

    if (tf_size_add(st->row_index, in->n_rows, &st->row_index) != TF_OK) goto fail;
    free(audit_events);
    free(out_types);
    *out = ob;
    return TF_OK;

fail:
    free(audit_events);
    tf_batch_free(ob);
    free(out_types);
    return TF_ERROR;
}

static int cast_flush(tf_step *self, tf_batch **out, tf_side_channels *side) {
    (void)self; (void)side; *out = NULL; return TF_OK;
}

static int cast_append_stats(tf_step *self, tf_buffer *out) {
    if (!self || !self->state || !out) return TF_ERROR;
    cast_state *st = (cast_state *)self->state;
    char buf[256];
    snprintf(buf, sizeof(buf),
             ",\"on_error\":\"%s\",\"coercion_failures\":%zu,"
             "\"coercion_nulled\":%zu,\"audit_emitted\":%zu",
             cast_error_policy_name(st->on_error), st->coercion_failures,
             st->coercion_nulled, st->audit_emitted);
    return tf_buffer_write_str(out, buf);
}

static void cast_state_free(cast_state *st) {
    if (!st) return;
    tf_audit_options_free(&st->audit_opts);
    if (st->col_names) {
        for (size_t i = 0; i < st->n; i++) free(st->col_names[i]);
    }
    free(st->col_names);
    free(st->target_types);
    free(st);
}

static void cast_destroy(tf_step *self) {
    if (self) cast_state_free(self->state);
    free(self);
}

tf_step *tf_cast_create(const cJSON *args) {
    char error[256];
    if (tf_cast_check_options(args, error, sizeof(error)) != TF_OK) {
        tf_set_last_error(error);
        return NULL;
    }
    cJSON *mapping = cJSON_GetObjectItemCaseSensitive(args, "mapping");
    int n = cJSON_GetArraySize(mapping);
    cast_state *st = calloc(1, sizeof(cast_state));
    if (!st) return NULL;
    tf_audit_options_init(&st->audit_opts, 1);
    st->col_names = tf_callocarray_checked(n > 0 ? (size_t)n : 1, sizeof(char *));
    st->target_types = tf_callocarray_checked(n > 0 ? (size_t)n : 1, sizeof(tf_type));
    st->n = (size_t)n;
    st->audit_limit = 1000;
    st->on_error = tf_cast_policy(args);
    if (!st->col_names || !st->target_types) { cast_state_free(st); return NULL; }

    int i = 0;
    cJSON *entry = NULL;
    cJSON_ArrayForEach(entry, mapping) {
        st->col_names[i] = tf_strdup_checked(entry->string);
        st->target_types[i] = tf_cast_type(entry->valuestring);
        if (!st->col_names[i]) { cast_state_free(st); return NULL; }
        i++;
    }

    cJSON *audit_j = cJSON_GetObjectItemCaseSensitive(args, "audit");
    st->audit = cJSON_IsTrue(audit_j) ? 1 : 0;
    cJSON *audit_limit_j = cJSON_GetObjectItemCaseSensitive(args, "audit_limit");
    if (!audit_limit_j) audit_limit_j = cJSON_GetObjectItemCaseSensitive(args, "auditLimit");
    if (audit_limit_j) {
        size_t parsed_limit = 0;
        if (tf_json_get_size_arg_any(args, "audit_limit", "auditLimit",
                                     1, TF_MAX_AUDIT_RECORDS,
                                     &parsed_limit, "cast") < 0) {
            cast_state_free(st);
            return NULL;
        }
        st->audit_limit = parsed_limit;
    }

    if (tf_audit_options_parse(&st->audit_opts, args, "cast") != TF_OK) {
        cast_state_free(st);
        return NULL;
    }

    tf_step *step = calloc(1, sizeof(tf_step));
    if (!step) { cast_state_free(st); return NULL; }
    step->process = cast_process;
    step->flush = cast_flush;
    step->destroy = cast_destroy;
    step->append_stats = cast_append_stats;
    step->state = st;
    return step;
}
