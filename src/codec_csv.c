/*
 * codec_csv.c — Optimized streaming CSV decoder and encoder.
 *
 * The decoder reads field slices directly from each record. It buffers the
 * inference batch as text, then parses into typed arrays. An integer column
 * can widen once to float64, including partway through a later batch.
 *
 * Encoder: writes typed batches as RFC 4180 CSV with proper quoting.
 */

#include "internal.h"
#include "aggregate.h"
#include "codec_options.h"
#include "date_utils.h"
#include "utf8.h"
#include "cJSON.h"
#include <stdlib.h>
#include <string.h>
#include <stdio.h>
#include <float.h>
#include <limits.h>
#include <math.h>

#define DEFAULT_BATCH_SIZE      1024
#define DEFAULT_MAX_ERROR_BYTES 4096
#define DEFAULT_MAX_RECORD_BYTES (64 * 1024 * 1024)
#define DEFAULT_MAX_COLUMNS      8192

/* ================================================================
 * Field Slice — zero-copy reference into the line buffer
 * ================================================================ */

typedef struct {
    const char *ptr;   /* points into line buffer (or field_arena for escapes) */
    size_t      len;
    int         quoted;
} field_slice;

/* ================================================================
 * Fast Numeric Parsers
 *
 * These avoid libc strtoll/strtod overhead for common number formats.
 * They take (ptr, len) instead of null-terminated strings, which
 * pairs naturally with the zero-copy field slices.
 * ================================================================ */

/*
 * Fast int64 parser. Handles [-+]digits format only.
 * Rejects decimal points, exponents and values outside the int64 range.
 */
static int fast_int64(const char *s, size_t len, int64_t *out) {
    if (len == 0) return 0;

    size_t i = 0;
    int neg = 0;
    if (s[0] == '-')      { neg = 1; i = 1; }
    else if (s[0] == '+') { i = 1; }

    /* Must have at least one digit */
    if (i >= len || s[i] < '0' || s[i] > '9') return 0;

    /* Max int64 is 19 digits; reject longer numbers to avoid overflow */
    if (len - i > 19) {
        while (i < len && s[i] == '0') ++i;
        if (len - i > 19) return 0;
    }

    uint64_t v = 0;
    for (; i < len; i++) {
        if (s[i] < '0' || s[i] > '9') return 0;
        v = v * 10 + (uint64_t)(s[i] - '0');
    }

    /* Range check against int64 bounds */
    if (neg) {
        /* INT64_MIN magnitude is INT64_MAX + 1 */
        if (v > (uint64_t)INT64_MAX + 1) return 0;
        *out = (v == (uint64_t)INT64_MAX + 1) ? INT64_MIN : -(int64_t)v;
    } else {
        if (v > (uint64_t)INT64_MAX) return 0;
        *out = (int64_t)v;
    }
    return 1;
}

/* A NULL output only checks decimal syntax during inference. Range errors
 * belong to conversion, so overflow cannot turn a numeric column into text.
 * Return 1 on success, 0 on invalid input, TF_ERROR on allocation failure. */
static int fast_double(const char *s, size_t len, double *out) {
    if (len == 0) return 0;

    size_t i = 0;
    int neg = 0;
    if (s[0] == '-')      { neg = 1; i = 1; }
    else if (s[0] == '+') { i = 1; }
    if (i >= len) return 0;

    /* Accumulate mantissa as integer: 123.456 → mantissa=123456, n_frac=3 */
    uint64_t mantissa = 0;
    size_t n_digits = 0, n_frac = 0;

    /* Integer part */
    while (i < len && s[i] >= '0' && s[i] <= '9') {
        mantissa = mantissa * 10 + (uint64_t)(s[i] - '0');
        n_digits++;
        i++;
    }

    /* Fractional part */
    if (i < len && s[i] == '.') {
        i++;
        while (i < len && s[i] >= '0' && s[i] <= '9') {
            mantissa = mantissa * 10 + (uint64_t)(s[i] - '0');
            n_frac++;
            n_digits++;
            i++;
        }
    }

    if (n_digits == 0) return 0;
    if (i < len) {
        if (s[i] != 'e' && s[i] != 'E') return 0;
        size_t e = i + 1;
        if (e < len && (s[e] == '+' || s[e] == '-')) ++e;
        if (e == len) return 0;
        for (; e < len; ++e)
            if (s[e] < '0' || s[e] > '9') return 0;
    }
    if (!out) return 1;

    /* Fast path: no exponent and short mantissas. Longer decimals need strtod's correct rounding. */
    if (i == len && n_digits <= 15) {
        static const double pow10[] = {
            1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9,
            1e10, 1e11, 1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18
        };
        double result = (double)mantissa;
        if (n_frac > 0) result /= pow10[n_frac];
        *out = neg ? -result : result;
        return 1;
    }

    /* Slices may end at a digit delimiter. Give strtod just this field. */
    char local[64], *buf = local;
    if (len >= sizeof(local)) {
        size_t bytes;
        if (tf_size_add(len, 1, &bytes) != TF_OK || !(buf = malloc(bytes))) return TF_ERROR;
    }
    memcpy(buf, s, len);
    buf[len] = '\0';
    char *end;
    bool ok = tf_strtod_in_range(buf, &end, out) && end == buf + len;
    if (buf != local) free(buf);
    return ok;
}

static int ascii_lower_char(int ch) {
    return (ch >= 'A' && ch <= 'Z') ? ch + ('a' - 'A') : ch;
}

static int slice_ieq(const char *s, const char *lit, size_t len) {
    for (size_t i = 0; i < len; i++) {
        if (ascii_lower_char((unsigned char)s[i]) != (unsigned char)lit[i]) return 0;
    }
    return 1;
}

static int fast_bool(const char *s, size_t len, int *out) {
    if (len == 4 && slice_ieq(s, "true", 4)) {
        if (out) *out = 1;
        return 1;
    }
    if (len == 5 && slice_ieq(s, "false", 5)) {
        if (out) *out = 0;
        return 1;
    }
    return 0;
}

/* Null matching has already run. A remaining empty field is literal text. */
static tf_type detect_type_slice(const char *s, size_t len) {
    if (len == 0) return TF_TYPE_STRING;
    int64_t iv;
    int32_t dv;
    if (fast_bool(s, len, NULL)) return TF_TYPE_BOOL;
    if (fast_int64(s, len, &iv)) return TF_TYPE_INT64;
    if (fast_double(s, len, NULL)) return TF_TYPE_FLOAT64;
    if (tf_parse_iso_date(s, len, &dv)) return TF_TYPE_DATE;
    if (tf_parse_iso_timestamp(s, len, &iv)) return TF_TYPE_TIMESTAMP;
    return TF_TYPE_STRING;
}

/* Widen a column type if needed. */
static tf_type widen_type(tf_type current, tf_type incoming) {
    if (current == incoming) return current;
    if (current == TF_TYPE_NULL) return incoming;
    if (incoming == TF_TYPE_NULL) return current;
    if (current == TF_TYPE_INT64 && incoming == TF_TYPE_FLOAT64) return TF_TYPE_FLOAT64;
    if (current == TF_TYPE_FLOAT64 && incoming == TF_TYPE_INT64) return TF_TYPE_FLOAT64;
    if ((current == TF_TYPE_DATE && incoming == TF_TYPE_TIMESTAMP) ||
        (current == TF_TYPE_TIMESTAMP && incoming == TF_TYPE_DATE))
        return TF_TYPE_TIMESTAMP;
    return TF_TYPE_STRING; /* anything else → string */
}

/* ================================================================
 * Zero-Copy Field Parser
 *
 * Parses a CSV line into an array of field_slice structs. For most
 * fields, the slice points directly into the line buffer (zero copy).
 * Only quoted fields with escaped quotes ("") need allocation, which
 * goes into field_arena and is valid until arena reset.
 * ================================================================ */

/*
 * Parse a CSV line into field slices. Returns the number of fields.
 *
 * - Unquoted fields: zero-copy slice into line buffer
 * - Quoted fields without "": zero-copy slice (skipping quotes)
 * - Quoted fields with "": unescaped copy allocated from field_arena
 * - Leading/trailing whitespace is optionally trimmed from unquoted fields
 */
static int parse_csv_fields(const char *line, size_t line_len, char delim,
                            field_slice *fields, size_t max_fields,
                            tf_arena *field_arena, int trim_ws,
                            size_t *out_count) {
    if (!out_count) return TF_ERROR;
    size_t count = 0;
    size_t i = 0;

    while (i <= line_len) {
        if (i == line_len) {
            /* Trailing delimiter -> empty last field */
            if (count > 0 && i > 0 && line[i - 1] == delim) {
                if (count < max_fields) {
                    fields[count].ptr = "";
                    fields[count].len = 0;
                    fields[count].quoted = 0;
                }
                count++;
            }
            break;
        }

        if (line[i] == '"') {
            /* --- Quoted field --- */
            i++; /* skip opening quote */
            size_t start = i;
            int has_escape = 0;

            /* Scan for closing quote, detecting escaped quotes ("") */
            while (i < line_len) {
                if (line[i] == '"') {
                    if (i + 1 < line_len && line[i + 1] == '"') {
                        has_escape = 1;
                        i += 2;
                    } else {
                        break; /* closing quote */
                    }
                } else {
                    i++;
                }
            }
            size_t field_end = i;
            if (i < line_len) i++; /* skip closing quote */
            if (i < line_len && line[i] == delim) i++; /* skip delimiter */

            if (count < max_fields) {
                if (!has_escape) {
                    /* Zero-copy: slice directly into line buffer, past the quotes */
                    fields[count].ptr = line + start;
                    fields[count].len = field_end - start;
                    fields[count].quoted = 1;
                } else {
                    /* Rare path: unescape "" -> " into arena-allocated buffer */
                    size_t max_len = field_end - start; /* unescaped is always shorter */
                    size_t bytes = 0;
                    if (tf_check_byte_limit(max_len, TF_MAX_CELL_BYTES,
                                            "csv", "cell") != TF_OK ||
                        tf_size_add(max_len, 1, &bytes) != TF_OK)
                        return TF_ERROR;
                    char *buf = tf_arena_alloc(field_arena, bytes);
                    if (!buf) return TF_ERROR;
                    size_t out_len = 0;
                    for (size_t j = start; j < field_end; j++) {
                        if (line[j] == '"' && j + 1 < field_end && line[j + 1] == '"') {
                            buf[out_len++] = '"';
                            j++; /* skip second quote */
                        } else {
                            buf[out_len++] = line[j];
                        }
                    }
                    buf[out_len] = '\0';
                    fields[count].ptr = buf;
                    fields[count].len = out_len;
                    fields[count].quoted = 1;
                }
            }
            count++;
        } else {
            /* --- Unquoted field: zero-copy slice with whitespace trimming --- */
            size_t start = i;
            while (i < line_len && line[i] != delim) i++;

            const char *fptr = line + start;
            size_t flen = i - start;

            if (trim_ws) {
                /* Trim trailing ASCII whitespace */
                while (flen > 0 && (fptr[flen - 1] == ' ' || fptr[flen - 1] == '\t'))
                    flen--;
                /* Trim leading ASCII whitespace */
                while (flen > 0 && (*fptr == ' ' || *fptr == '\t'))
                    { fptr++; flen--; }
            }

            if (count < max_fields) {
                fields[count].ptr = fptr;
                fields[count].len = flen;
                fields[count].quoted = 0;
            }
            count++;

            if (i < line_len) i++; /* skip delimiter */
        }
    }

    *out_count = count;
    return TF_OK;
}

/* ================================================================
 * CSV Decoder
 * ================================================================ */

typedef struct {
    size_t row;
    bool exact;
    bool promoted; /* persists across infer_batches resampling */
} csv_wide_integer;

typedef struct {
    char      delimiter;
    int       has_header;
    int       infer;
    int       infer_batches; /* opt-in batch schemas for collecting consumers */
    int       safe_integers; /* reject lossy integer-to-float inference */
    cJSON    *column_nulls;
    cJSON    *infer_columns;
    cJSON    *string_columns; /* explicit lexical identity before inference */
    char *const *key_names;
    const tf_type *key_types;
    size_t    n_keys;
    int       type_errors_fail;
    int       skip_repeated_header;
    int       after_input_boundary;
    int       pending_cr; /* A record-ending CR may be followed by LF in the next push. */
    size_t    batch_size;
    size_t    max_batch_bytes;
    size_t    batch_input_bytes;
    csv_decode_mode mode;
    char    **null_literals;
    size_t    n_null_literals;
    int       quoted_nulls;
    int       trim_ws;
    int       skip_empty_rows;
    size_t    skip_rows;
    size_t    skipped_rows;
    int       limit_rows;
    size_t    n_max;
    size_t    data_rows_read;
    char     *comment;
    size_t    comment_len;
    size_t    max_error_bytes;
    size_t    max_record_bytes;
    size_t    max_columns;
    size_t    audit_limit;
    size_t    audit_emitted;
    int       audit;
    tf_audit_options audit_opts;
    size_t    line_number;
    size_t    byte_offset;

    /* Line accumulator: incoming bytes are appended, complete lines extracted */
    tf_buffer line_buf;

    /* Schema (discovered from first row) */
    char    **col_names;
    tf_type  *col_types;
    csv_wide_integer *wide; /* allocated only for integer prefixes outside the safe range */
    size_t    n_cols;
    int       schema_ready;

    int       direct; /* parse into typed columns after the inference batch */
    tf_batch *batch;

    /* Reusable per-line scratch: field slices array and arena for escapes */
    field_slice *fields;
    size_t       fields_cap;
    tf_arena    *field_arena;
} csv_decoder_state;

static const char *csv_mode_name(csv_decode_mode mode) {
    switch (mode) {
        case CSV_MODE_REPAIR: return "repair";
        case CSV_MODE_STRICT: return "strict";
        case CSV_MODE_PERMISSIVE:
        default: return "permissive";
    }
}

static int csv_line_is_blank(const char *line, size_t line_len) {
    for (size_t i = 0; i < line_len; i++) {
        if (line[i] != ' ' && line[i] != '\t') return 0;
    }
    return 1;
}

static int csv_find_comment(const csv_decoder_state *st, const char *line, size_t line_len,
                            size_t *comment_pos) {
    if (!st->comment || st->comment_len == 0 || st->comment_len > line_len) return 0;
    int in_quotes = 0;
    int at_field_start = 1;
    for (size_t i = 0; i < line_len; i++) {
        if (in_quotes) {
            if (line[i] == '"') {
                if (i + 1 < line_len && line[i + 1] == '"') {
                    i++;
                } else {
                    in_quotes = 0;
                    at_field_start = 0;
                }
            }
            continue;
        }
        if (line[i] == '"' && at_field_start) {
            in_quotes = 1;
            at_field_start = 0;
            continue;
        }
        if (i + st->comment_len <= line_len &&
            memcmp(line + i, st->comment, st->comment_len) == 0) {
            *comment_pos = i;
            return 1;
        }
        if (line[i] == st->delimiter) at_field_start = 1;
        else at_field_start = 0;
    }
    return 0;
}

static char *csv_raw_preview(const csv_decoder_state *st, const char *line, size_t line_len,
                             int *truncated_out) {
    size_t keep = line_len;
    int truncated = 0;
    if (st->max_error_bytes > 0 && keep > st->max_error_bytes) {
        keep = st->max_error_bytes;
        truncated = 1;
    }
    char *raw = malloc(keep + 1);
    if (!raw) return NULL;
    memcpy(raw, line, keep);
    raw[keep] = '\0';
    if (truncated_out) *truncated_out = truncated;
    return raw;
}

static int csv_add_raw_payload(csv_decoder_state *st, cJSON *obj, const char *raw, int truncated) {
    if (st && st->audit_opts.include_row) {
        char *safe_raw = tf_audit_format_string_dup_for_column(&st->audit_opts, "raw", raw);
        if (!safe_raw) return TF_ERROR;
        if (st->audit_opts.max_bytes > 0 && strlen(safe_raw) > st->audit_opts.max_bytes) {
            if (tf_json_add_bool(obj, "_audit_truncated", 1) != TF_OK ||
                tf_json_add_number(obj, "max_bytes", (double)st->audit_opts.max_bytes) != TF_OK) {
                free(safe_raw);
                return TF_ERROR;
            }
        } else {
            if (tf_json_add_string(obj, "raw", safe_raw) != TF_OK) {
                free(safe_raw);
                return TF_ERROR;
            }
        }
        free(safe_raw);
    }
    if (truncated && tf_json_add_bool(obj, "truncated", 1) != TF_OK) return TF_ERROR;
    return TF_OK;
}

static int emit_csv_repair_audit(csv_decoder_state *st, const char *line, size_t line_len,
                                 size_t line_no, size_t byte_offset, size_t n_fields,
                                 const char *message, tf_side_channels *side) {
    if (!st->audit || st->audit_emitted >= st->audit_limit || !side || !side->stats) return TF_OK;
    int truncated = 0;
    char *raw = csv_raw_preview(st, line, line_len, &truncated);
    if (!raw) return TF_ERROR;
    cJSON *obj = cJSON_CreateObject();
    if (!obj) { free(raw); return TF_ERROR; }
    int rc = TF_ERROR;
    if (tf_json_add_string(obj, "type", "audit") != TF_OK ||
        tf_json_add_string(obj, "op", "codec.csv.decode") != TF_OK ||
        tf_json_add_string(obj, "event", "row_repaired") != TF_OK ||
        tf_json_add_string(obj, "reason", "csv_field_count") != TF_OK ||
        tf_json_add_string(obj, "channel", "audit") != TF_OK ||
        tf_json_add_string(obj, "mode", csv_mode_name(st->mode)) != TF_OK ||
        tf_json_add_string(obj, "action", "repair") != TF_OK ||
        tf_json_add_number(obj, "line", (double)line_no) != TF_OK ||
        tf_json_add_number(obj, "byte_offset", (double)byte_offset) != TF_OK ||
        tf_json_add_number(obj, "expected_fields", (double)st->n_cols) != TF_OK ||
        tf_json_add_number(obj, "actual_fields", (double)n_fields) != TF_OK ||
        tf_json_add_string(obj, "message", message ? message : "CSV row field count differs from header") != TF_OK ||
        tf_json_add_number(obj, "raw_bytes", (double)line_len) != TF_OK ||
        csv_add_raw_payload(st, obj, raw, truncated) != TF_OK) {
        goto done;
    }
    rc = tf_buffer_write_json_line(side->stats, obj);
done:
    cJSON_Delete(obj);
    free(raw);
    if (rc == TF_OK) st->audit_emitted++;
    return rc;
}

static int emit_csv_field_count_diagnostic(csv_decoder_state *st, const char *line, size_t line_len,
                                           size_t line_no, size_t byte_offset, size_t n_fields,
                                           const char *action, const char *severity,
                                           const char *message, tf_side_channels *side) {
    if (!side || !side->errors) return TF_OK;

    size_t keep = line_len;
    int truncated = 0;
    if (st->max_error_bytes > 0 && keep > st->max_error_bytes) {
        keep = st->max_error_bytes;
        truncated = 1;
    }

    char *raw = malloc(keep + 1);
    if (!raw) return TF_ERROR;
    memcpy(raw, line, keep);
    raw[keep] = '\0';

    cJSON *obj = cJSON_CreateObject();
    if (!obj) { free(raw); return TF_ERROR; }
    int rc = TF_ERROR;
    if (tf_json_add_string(obj, "type", "csv_field_count") != TF_OK ||
        tf_json_add_string(obj, "op", "codec.csv.decode") != TF_OK ||
        tf_json_add_string(obj, "mode", csv_mode_name(st->mode)) != TF_OK ||
        tf_json_add_string(obj, "action", action) != TF_OK ||
        tf_json_add_string(obj, "severity", severity) != TF_OK ||
        tf_json_add_number(obj, "line", (double)line_no) != TF_OK ||
        tf_json_add_number(obj, "byte_offset", (double)byte_offset) != TF_OK ||
        tf_json_add_number(obj, "expected_fields", (double)st->n_cols) != TF_OK ||
        tf_json_add_number(obj, "actual_fields", (double)n_fields) != TF_OK ||
        tf_json_add_string(obj, "message", message ? message : "CSV row field count differs from header") != TF_OK ||
        tf_json_add_number(obj, "raw_bytes", (double)line_len) != TF_OK ||
        csv_add_raw_payload(st, obj, raw, truncated) != TF_OK) {
        goto done;
    }
    rc = tf_buffer_write_json_line(side->errors, obj);
done:
    cJSON_Delete(obj);
    free(raw);
    return rc;
}

static int emit_csv_column_limit_diagnostic(csv_decoder_state *st, const char *line, size_t line_len,
                                            size_t line_no, size_t byte_offset, size_t n_fields,
                                            tf_side_channels *side) {
    if (!side || !side->errors) return TF_OK;

    size_t keep = line_len;
    int truncated = 0;
    if (st->max_error_bytes > 0 && keep > st->max_error_bytes) {
        keep = st->max_error_bytes;
        truncated = 1;
    }

    char *raw = malloc(keep + 1);
    if (!raw) return TF_ERROR;
    memcpy(raw, line, keep);
    raw[keep] = '\0';

    cJSON *obj = cJSON_CreateObject();
    if (!obj) { free(raw); return TF_ERROR; }
    int rc = TF_ERROR;
    if (tf_json_add_string(obj, "type", "csv_too_many_columns") != TF_OK ||
        tf_json_add_string(obj, "op", "codec.csv.decode") != TF_OK ||
        tf_json_add_string(obj, "mode", csv_mode_name(st->mode)) != TF_OK ||
        tf_json_add_string(obj, "action", "fail") != TF_OK ||
        tf_json_add_string(obj, "severity", "error") != TF_OK ||
        tf_json_add_number(obj, "line", (double)line_no) != TF_OK ||
        tf_json_add_number(obj, "byte_offset", (double)byte_offset) != TF_OK ||
        tf_json_add_number(obj, "max_columns", (double)st->max_columns) != TF_OK ||
        tf_json_add_number(obj, "actual_fields", (double)n_fields) != TF_OK ||
        tf_json_add_string(obj, "message", "CSV record exceeds max_columns") != TF_OK ||
        tf_json_add_number(obj, "raw_bytes", (double)line_len) != TF_OK ||
        csv_add_raw_payload(st, obj, raw, truncated) != TF_OK) {
        goto done;
    }
    rc = tf_buffer_write_json_line(side->errors, obj);
done:
    cJSON_Delete(obj);
    free(raw);
    return rc;
}

static int emit_csv_record_size_diagnostic(csv_decoder_state *st, const char *record, size_t record_len,
                                           size_t line_no, size_t byte_offset, tf_side_channels *side) {
    if (!side || !side->errors) return TF_OK;

    size_t keep = record_len;
    int truncated = 0;
    if (st->max_error_bytes > 0 && keep > st->max_error_bytes) {
        keep = st->max_error_bytes;
        truncated = 1;
    }

    char *raw = malloc(keep + 1);
    if (!raw) return TF_ERROR;
    memcpy(raw, record, keep);
    raw[keep] = '\0';

    cJSON *obj = cJSON_CreateObject();
    if (!obj) { free(raw); return TF_ERROR; }
    int rc = TF_ERROR;
    if (tf_json_add_string(obj, "type", "csv_record_too_large") != TF_OK ||
        tf_json_add_string(obj, "op", "codec.csv.decode") != TF_OK ||
        tf_json_add_string(obj, "action", "fail") != TF_OK ||
        tf_json_add_string(obj, "severity", "error") != TF_OK ||
        tf_json_add_number(obj, "line", (double)line_no) != TF_OK ||
        tf_json_add_number(obj, "byte_offset", (double)byte_offset) != TF_OK ||
        tf_json_add_number(obj, "max_record_bytes", (double)st->max_record_bytes) != TF_OK ||
        tf_json_add_number(obj, "observed_bytes", (double)record_len) != TF_OK ||
        tf_json_add_string(obj, "message", "CSV record exceeds max_record_bytes") != TF_OK ||
        tf_json_add_number(obj, "raw_bytes", (double)record_len) != TF_OK ||
        csv_add_raw_payload(st, obj, raw, truncated) != TF_OK) {
        goto done;
    }
    rc = tf_buffer_write_json_line(side->errors, obj);
done:
    cJSON_Delete(obj);
    free(raw);
    return rc;
}

static int check_csv_record_limit(csv_decoder_state *st, const uint8_t *buf, size_t line_start,
                                  size_t observed_len, size_t line_no, size_t byte_offset,
                                  tf_side_channels *side) {
    if (st->max_record_bytes == 0 || observed_len <= st->max_record_bytes) return TF_OK;
    if (emit_csv_record_size_diagnostic(st, (const char *)buf + line_start, observed_len,
                                        line_no, byte_offset, side) != TF_OK)
        return TF_ERROR;
    char err[256];
    snprintf(err, sizeof(err), "csv record exceeds max_record_bytes at line %zu: max %zu bytes, observed %zu bytes",
             line_no, st->max_record_bytes, observed_len);
    tf_set_last_error(err);
    return TF_ERROR;
}

static int csv_add_null_literal(csv_decoder_state *st, const char *ptr, size_t len) {
    size_t copy_len = 0;
    if (tf_size_add(len, 1, &copy_len) != TF_OK) return TF_ERROR;
    char *copy = tf_mallocarray_checked(copy_len, sizeof(char));
    if (!copy) return TF_ERROR;
    memcpy(copy, ptr, len);
    copy[len] = '\0';
    size_t next_count = 0;
    if (tf_size_add(st->n_null_literals, 1, &next_count) != TF_OK) {
        free(copy);
        return TF_ERROR;
    }
    char **tmp = tf_reallocarray_checked(st->null_literals, next_count, sizeof(char *));
    if (!tmp) {
        free(copy);
        return TF_ERROR;
    }
    st->null_literals = tmp;
    st->null_literals[st->n_null_literals++] = copy;
    return TF_OK;
}

static int csv_add_null_literal_token(csv_decoder_state *st, const char *tok) {
    if (!tok) return TF_OK;
    return csv_add_null_literal(st, tok, strlen(tok));
}

static void csv_free_schema_arrays(char **col_names, tf_type *col_types, size_t n_names) {
    if (col_names) {
        for (size_t i = 0; i < n_names; i++) free(col_names[i]);
    }
    free(col_names);
    free(col_types);
}

static tf_type csv_key_hint(const csv_decoder_state *st, const char *name) {
    for (size_t i = 0; i < st->n_keys; ++i)
        if (!strcmp(st->key_names[i], name)) return st->key_types[i];
    return TF_TYPE_NULL;
}

static tf_type csv_initial_type(const csv_decoder_state *st, const char *name) {
    /* A textual key must retain its spelling before any numeric conversion. */
    if (!st->infer || csv_key_hint(st, name) == TF_TYPE_STRING) return TF_TYPE_STRING;
    tf_type type = st->infer_columns ? TF_TYPE_STRING : TF_TYPE_NULL;
    const cJSON *entry = NULL;
    cJSON_ArrayForEach(entry, st->infer_columns) {
        if (strcmp(entry->valuestring, name) == 0) type = TF_TYPE_NULL;
    }
    cJSON_ArrayForEach(entry, st->string_columns) {
        if (strcmp(entry->valuestring, name) == 0) type = TF_TYPE_STRING;
    }
    return type;
}

static int csv_init_schema(csv_decoder_state *st, const field_slice *fields,
                           size_t n_fields, int synthetic_names) {
    char **col_names = tf_callocarray_checked(n_fields ? n_fields : 1, sizeof(char *));
    tf_type *col_types = tf_callocarray_checked(n_fields ? n_fields : 1, sizeof(tf_type));
    if (!col_names || !col_types) {
        free(col_names);
        free(col_types);
        return TF_ERROR;
    }

    size_t schema_bytes = 0;
    for (size_t i = 0; i < n_fields; i++) {
        char synthetic[64];
        const char *name_ptr = fields[i].ptr;
        size_t name_len = fields[i].len;
        if (synthetic_names) {
            int n = snprintf(synthetic, sizeof(synthetic), "col%zu", i + 1);
            if (n <= 0 || (size_t)n >= sizeof(synthetic)) {
                csv_free_schema_arrays(col_names, col_types, i);
                return TF_ERROR;
            }
            name_ptr = synthetic;
            name_len = (size_t)n;
        }

        size_t name_bytes = 0, next_schema_bytes = 0;
        if (tf_check_byte_limit(name_len, TF_MAX_COLUMN_NAME_BYTES,
                                "csv", "column name") != TF_OK ||
            tf_size_add(name_len, 1, &name_bytes) != TF_OK ||
            tf_size_add(schema_bytes, name_bytes, &next_schema_bytes) != TF_OK ||
            tf_check_byte_limit(next_schema_bytes, TF_MAX_SCHEMA_BYTES,
                                "csv", "schema") != TF_OK) {
            csv_free_schema_arrays(col_names, col_types, i);
            return TF_ERROR;
        }
        char *name = malloc(name_bytes);
        if (!name) {
            csv_free_schema_arrays(col_names, col_types, i);
            return TF_ERROR;
        }
        memcpy(name, name_ptr, name_len);
        name[name_len] = '\0';
        col_names[i] = name;
        col_types[i] = csv_initial_type(st, name);
        schema_bytes = next_schema_bytes;
    }

    st->n_cols = n_fields;
    st->col_names = col_names;
    st->col_types = col_types;
    st->direct = !st->infer;
    st->schema_ready = 1;
    st->after_input_boundary = 0;
    return TF_OK;
}

static int csv_add_null_literal_list(csv_decoder_state *st, const char *list) {
    if (!list) return TF_OK;
    const char *start = list;
    for (const char *p = list; ; p++) {
        if (*p == ',' || *p == '\0') {
            if (csv_add_null_literal(st, start, (size_t)(p - start)) != TF_OK) return TF_ERROR;
            if (*p == '\0') break;
            start = p + 1;
        }
    }
    return TF_OK;
}

static int csv_configure_null_literals(csv_decoder_state *st, const cJSON *args) {
    const cJSON *nulls = cJSON_GetObjectItemCaseSensitive(args, "nulls");
    if (!nulls) nulls = cJSON_GetObjectItemCaseSensitive(args, "na");
    if (!nulls) return TF_OK;

    if (cJSON_IsString(nulls)) {
        return csv_add_null_literal_list(st, nulls->valuestring ? nulls->valuestring : "");
    }
    if (cJSON_IsArray(nulls)) {
        const cJSON *item = NULL;
        cJSON_ArrayForEach(item, nulls) {
            if (cJSON_IsString(item)) {
                if (csv_add_null_literal_token(st, item->valuestring) != TF_OK) return TF_ERROR;
            }
        }
    }
    return TF_OK;
}

static int csv_field_is_null(const csv_decoder_state *st, const field_slice *field, size_t column) {
    if (field->quoted && !st->quoted_nulls) return 0;
    if (field->len == 0) return 1;
    const cJSON *overrides = st->column_nulls
        ? cJSON_GetObjectItemCaseSensitive(st->column_nulls, st->col_names[column]) : NULL;
    if (overrides) {
        const cJSON *literal = NULL;
        cJSON_ArrayForEach(literal, overrides) {
            size_t len = strlen(literal->valuestring);
            if (field->len == len && memcmp(field->ptr, literal->valuestring, len) == 0) return 1;
        }
        return 0;
    }
    for (size_t i = 0; i < st->n_null_literals; i++) {
        const char *lit = st->null_literals[i];
        if (*lit != *field->ptr) continue;
        size_t len = strlen(lit);
        if (field->len == len && memcmp(field->ptr, lit, len) == 0) return 1;
    }
    return 0;
}

static tf_batch *csv_make_batch(const csv_decoder_state *st, size_t capacity, bool raw) {
    tf_batch *b = tf_batch_create(st->n_cols, capacity);
    if (!b) return NULL;
    /* A declared text column can bind a lookup even before its first value.
     * Direct batches after the sample already have a fixed schema. */
    if (!raw && (!st->direct || !st->data_rows_read) &&
        (!st->infer || st->infer_columns || (st->string_columns && st->string_columns->child))) {
        b->declared_text = tf_arena_alloc(b->arena, st->n_cols * sizeof(bool));
        if (!b->declared_text) { tf_batch_free(b); return NULL; }
    }
    for (size_t c = 0; c < st->n_cols; ++c) {
        tf_type type = raw ? TF_TYPE_STRING : st->col_types[c];
        if (b->declared_text)
            b->declared_text[c] = csv_initial_type(st, st->col_names[c]) == TF_TYPE_STRING;
        if (tf_batch_set_schema(b, c, st->col_names[c], type) != TF_OK) {
            tf_batch_free(b);
            return NULL;
        }
    }
    return b;
}

/* Only digit strings can denote identifiers. A decimal point or exponent is
 * evidence for float64 even when the value happens to be integral. */
static bool csv_integer_token(const char *s, size_t len) {
    size_t i = len && (*s == '-' || *s == '+');
    if (i == len) return false;
    for (; i < len; ++i)
        if (s[i] < '0' || s[i] > '9') return false;
    return true;
}

/* Outside int64 compare the complete decimal expansion, not a shortest
 * round-trip spelling. 10^20 is exact, but 10^20 + 1 rounds to it. */
static bool csv_exact_large_integer(const char *s, size_t len, double number) {
    if (*s == '-' || *s == '+') { ++s; --len; }
    while (len && *s == '0') { ++s; --len; }
    char digits[DBL_MAX_10_EXP + 2];
    return len < sizeof(digits) && snprintf(digits, sizeof(digits), "%.0f", fabs(number)) == (int)len &&
           !memcmp(digits, s, len);
}

static int csv_unsafe_integer(const csv_decoder_state *st, size_t col, size_t data_row) {
    char message[512];
    snprintf(message, sizeof(message),
             "csv unsafe integer for float64 at data row %zu, column %zu (%s): "
             "use infer=false to preserve the original text",
             data_row, col + 1, st->col_names[col]);
    tf_set_last_error(message);
    return TF_ERROR;
}

/* Retain the first incompatible row across samples. An exact wide prefix
 * also needs protection if a later integer would collide after widening. */
static int csv_note_wide(csv_decoder_state *st, size_t col, size_t row, bool exact) {
    if (!st->wide) {
        st->wide = tf_callocarray_checked(st->n_cols, sizeof(*st->wide));
        if (!st->wide) return TF_ERROR;
    }
    csv_wide_integer *w = &st->wide[col];
    if (w->promoted && !exact) return csv_unsafe_integer(st, col, row);
    if (!w->row || (w->exact && !exact)) {
        w->row = row;
        w->exact = !st->safe_integers && exact;
    }
    return TF_OK;
}

static int csv_check_promotion(csv_decoder_state *st, size_t col) {
    if (!st->wide || !st->wide[col].row) return TF_OK;
    csv_wide_integer *w = &st->wide[col];
    if (!w->exact) return csv_unsafe_integer(st, col, w->row);
    w->promoted = true;
    return TF_OK;
}

/* Both the buffered inference batch and every later batch must apply the
 * same conversion and report the input row, independent of chunk sizes. */
static int csv_set_cell(tf_batch *b, size_t row, size_t col, const char *s, size_t len,
                        csv_decoder_state *st, size_t data_row) {
    if (!s) return tf_batch_set_null(b, row, col);
    int boolean, parsed;
    int64_t integer;
    double number;
    int32_t date;
    char message[512];
    switch (b->col_types[col]) {
        case TF_TYPE_STRING:
            /* A decimal arriving after wide integers were emitted as text
             * cannot turn the earlier rows back into numeric observations. */
            if (st->direct && st->wide && st->wide[col].row &&
                !csv_integer_token(s, len) && fast_double(s, len, NULL))
                break;
            return tf_batch_set_string_len(b, row, col, s, len);
        case TF_TYPE_BOOL:
            if (fast_bool(s, len, &boolean)) return tf_batch_set_bool(b, row, col, boolean != 0);
            break;
        case TF_TYPE_INT64:
            if (fast_int64(s, len, &integer)) {
                if (!tf_int64_is_safe(integer) &&
                    csv_note_wide(st, col, data_row, tf_int64_is_exact_float(integer)) != TF_OK) return TF_ERROR;
                return tf_batch_set_int64(b, row, col, integer);
            }
            /* A digit-only overflow may be an ID. Only decimal syntax can
             * widen an integer column. Keep signed zero harmless for IDs. */
            if (csv_integer_token(s, len)) break;
            parsed = fast_double(s, len, &number);
            if (parsed == TF_ERROR) return TF_ERROR;
            if (!parsed) break;
            if (number == 0.0) return tf_batch_set_int64(b, row, col, 0);
            if (csv_check_promotion(st, col) != TF_OK) return TF_ERROR;
            tf_batch_int64_to_float64(b, col);
            st->col_types[col] = TF_TYPE_FLOAT64;
            return tf_batch_set_float64(b, row, col, number);
        case TF_TYPE_FLOAT64:
            parsed = fast_double(s, len, &number);
            if (parsed == TF_ERROR) return TF_ERROR;
            if (len >= 16 && (st->safe_integers || (st->wide && st->wide[col].row)) &&
                csv_integer_token(s, len)) {
                bool exact = fast_int64(s, len, &integer)
                    ? (st->safe_integers ? tf_int64_is_safe(integer) : tf_int64_is_exact_float(integer))
                    : (!st->safe_integers && parsed && csv_exact_large_integer(s, len, number));
                if (!exact) return csv_unsafe_integer(st, col, data_row);
            }
            if (parsed) return tf_batch_set_float64(b, row, col, number);
            break;
        case TF_TYPE_DATE:
            if (tf_parse_iso_date(s, len, &date)) return tf_batch_set_date(b, row, col, date);
            break;
        case TF_TYPE_TIMESTAMP:
            if (tf_parse_iso_timestamp(s, len, &integer))
                return tf_batch_set_timestamp(b, row, col, integer);
            if (tf_parse_iso_date(s, len, &date))
                return tf_batch_set_timestamp(b, row, col, (int64_t)date * 86400LL * 1000000LL);
            break;
        default: break;
    }
    if (!st->type_errors_fail) return tf_batch_set_null(b, row, col);
    snprintf(message, sizeof(message), "csv type conflict at data row %zu, column %zu (%s)",
             data_row, col + 1, st->col_names[col]);
    tf_set_last_error(message);
    return TF_ERROR;
}

static int csv_add_row(csv_decoder_state *st) {
    tf_batch *b = st->batch;
    size_t row = b->n_rows, data_row = st->data_rows_read + 1;
    tf_type *sample = st->direct ? NULL : st->col_types;
    bool empty_only = st->quoted_nulls && !st->column_nulls && !st->n_null_literals;
    /* The field-count policy has already padded or truncated this record. */
    for (size_t c = 0; c < st->n_cols; ++c) {
        const field_slice *field = &st->fields[c];
        bool missing = empty_only ? !field->len : csv_field_is_null(st, field, c);
        const char *s = missing ? NULL : field->ptr;
        if (sample && s && sample[c] != TF_TYPE_STRING)
            sample[c] = widen_type(sample[c], detect_type_slice(s, field->len));
        if (csv_set_cell(b, row, c, s, field->len, st, data_row) != TF_OK)
            return TF_ERROR;
    }
    return tf_batch_expose_row(b, row);
}

/* Apply the streaming promotion rule inside the inference batch too. An
 * wide integer prefix can contain identifiers. Preserve their identity
 * even if a decimal and an adjacent integer arrive in different batches. */
static int csv_resolve_numeric_sample(csv_decoder_state *st, size_t col, size_t first) {
    const tf_batch *src = st->batch;
    bool have_integer = st->wide && st->wide[col].row, overflow = false;
    for (size_t r = 0; r < src->n_rows; ++r) {
        if (tf_batch_is_null(src, r, col)) continue;
        const char *s = tf_batch_get_string(src, r, col);
        size_t len = strlen(s);
        if (!csv_integer_token(s, len)) {
            double number;
            if (have_integer && fast_double(s, len, &number) == 1 && number == 0.0) continue;
            return csv_check_promotion(st, col);
        }
        have_integer = true;
        if (len >= 16) {
            int64_t value;
            bool fits = fast_int64(s, len, &value);
            if (fits && tf_int64_is_safe(value)) continue;
            bool exact;
            if (fits) {
                exact = tf_int64_is_exact_float(value);
            } else {
                overflow = true;
                double number;
                int parsed = fast_double(s, len, &number);
                if (parsed == TF_ERROR) return TF_ERROR;
                exact = parsed && csv_exact_large_integer(s, len, number);
            }
            if (csv_note_wide(st, col, first + r, exact) != TF_OK) return TF_ERROR;
        }
    }
    if (overflow) {
        if (st->safe_integers) return csv_unsafe_integer(st, col, st->wide[col].row);
        st->wide[col].exact = false; /* Whole-only sample committed to text. */
    }
    st->col_types[col] = overflow ? TF_TYPE_STRING : TF_TYPE_INT64;
    return TF_OK;
}

static tf_batch *convert_batch_types(csv_decoder_state *st) {
    tf_batch *src = st->batch;
    size_t first = st->data_rows_read - src->n_rows + 1;
    for (size_t c = 0; c < st->n_cols; ++c) {
        if (st->col_types[c] == TF_TYPE_NULL && !st->infer_batches) {
            /* An empty sample supplies no type. Start numeric lookups as
             * integers so a late 64-bit ID never rounds to the input float. */
            tf_type hint = csv_key_hint(st, st->col_names[c]);
            if (hint == TF_TYPE_FLOAT64) hint = TF_TYPE_INT64;
            st->col_types[c] = hint == TF_TYPE_NULL ? TF_TYPE_STRING : hint;
        }
        if (st->col_types[c] == TF_TYPE_FLOAT64 &&
            csv_resolve_numeric_sample(st, c, first) != TF_OK) return NULL;
    }
    tf_batch *dst = csv_make_batch(st, src->n_rows, false);
    if (!dst) return NULL;
    for (size_t c = 0; c < st->n_cols; ++c) {
        for (size_t r = 0; r < src->n_rows; ++r) {
            const char *s = tf_batch_is_null(src, r, c) ? NULL : tf_batch_get_string(src, r, c);
            if (csv_set_cell(dst, r, c, s, s ? strlen(s) : 0, st, first + r) != TF_OK)
                goto fail;
        }
    }
    if (src->n_rows && tf_batch_expose_row(dst, src->n_rows - 1) != TF_OK) goto fail;
    return dst;

fail:
    tf_batch_free(dst);
    return NULL;
}

/*
 * Add a completed batch to the output array.
 */
static int emit_batch(tf_batch *batch, tf_batch ***out, size_t *n_out, size_t *out_cap) {
    if (*n_out >= *out_cap) {
        size_t need = 0;
        size_t new_cap = 0;
        if (tf_size_add(*n_out, 1, &need) != TF_OK ||
            tf_size_grow_pow2(*out_cap, need, 4, &new_cap) != TF_OK) {
            return TF_ERROR;
        }
        tf_batch **tmp = tf_reallocarray_checked(*out, new_cap, sizeof(tf_batch *));
        if (!tmp) return TF_ERROR;
        *out = tmp;
        *out_cap = new_cap;
    }
    (*out)[(*n_out)++] = batch;
    return TF_OK;
}

/* Row limits, byte limits, file boundaries and EOF all commit the same
 * schema. Only explicit per-batch inference starts sampling again. */
static int csv_emit(csv_decoder_state *st, tf_batch ***out, size_t *n_out, size_t *out_cap) {
    if (!st->direct) {
        tf_batch *final = convert_batch_types(st);
        if (!final) return TF_ERROR;
        tf_batch_free(st->batch);
        st->batch = final;
    }
    if (emit_batch(st->batch, out, n_out, out_cap) != TF_OK) return TF_ERROR;
    st->batch = NULL;
    st->batch_input_bytes = 0;
    st->direct = !st->infer_batches || !st->infer;
    if (!st->direct) {
        for (size_t c = 0; c < st->n_cols; ++c)
            st->col_types[c] = csv_initial_type(st, st->col_names[c]);
    }
    return TF_OK;
}

static int csv_fields_match_header(const csv_decoder_state *st, const field_slice *fields, size_t n_fields) {
    if (!st || !st->schema_ready || n_fields != st->n_cols) return 0;
    for (size_t i = 0; i < st->n_cols; i++) {
        const char *name = st->col_names[i] ? st->col_names[i] : "";
        size_t name_len = strlen(name);
        if (fields[i].len != name_len) return 0;
        if (name_len > 0 && memcmp(fields[i].ptr, name, name_len) != 0) return 0;
    }
    return 1;
}

/* Fields are slices or unescaped copies of the record, so a record of nonzero
 * ASCII bytes cannot contain an invalid field. */
static bool csv_plain_ascii(const char *s, size_t len) {
    const uint64_t ones = UINT64_C(0x0101010101010101), high = ones << 7;
    size_t i = 0;
    for (; len - i >= 8; i += 8) {
        uint64_t word;
        memcpy(&word, s + i, 8);
        if ((word | (word - ones)) & high) return false;
    }
    for (; i < len; ++i)
        if (s[i] == 0 || (unsigned char)s[i] >= 128) return false;
    return true;
}

/*
 * Process a single complete CSV line.
 *
 * First line → extract column headers.
 * Subsequent lines → parse fields and add to current batch.
 * When batch is full → emit it and start a new one.
 */
static int process_line(csv_decoder_state *st, const char *line, size_t line_len,
                        size_t line_no, size_t byte_offset, tf_batch ***out,
                        size_t *n_out, size_t *out_cap, tf_side_channels *side) {
    if (st->skipped_rows < st->skip_rows) {
        st->skipped_rows++;
        return TF_OK;
    }

    size_t comment_pos = 0;
    int had_comment = csv_find_comment(st, line, line_len, &comment_pos);
    if (had_comment) line_len = comment_pos;
    if ((had_comment && csv_line_is_blank(line, line_len)) ||
        (st->skip_empty_rows && csv_line_is_blank(line, line_len))) {
        return TF_OK;
    }

    if (st->schema_ready && st->limit_rows && st->data_rows_read >= st->n_max) {
        return TF_OK;
    }

    /* Reset field arena — escaped field data from previous line is discarded */
    tf_arena_reset(st->field_arena);

    /* Parse the line into zero-copy field slices while counting every field. */
    size_t n_fields = 0;
    if (parse_csv_fields(line, line_len, st->delimiter,
                         st->fields, st->fields_cap, st->field_arena,
                         st->trim_ws, &n_fields) != TF_OK) {
        tf_set_last_error("csv: failed to parse fields");
        return TF_ERROR;
    }
    if (n_fields > st->max_columns) {
        if (emit_csv_column_limit_diagnostic(st, line, line_len, line_no, byte_offset,
                                             n_fields, side) != TF_OK)
            return TF_ERROR;
        char err[256];
        snprintf(err, sizeof(err), "csv record exceeds max_columns at line %zu: max %zu columns, observed %zu fields",
                 line_no, st->max_columns, n_fields);
        tf_set_last_error(err);
        return TF_ERROR;
    }

    /* Validate complete, unescaped slices before names, null matching or typed
     * batches use C strings. Chunk-split UTF-8 is complete at this boundary;
     * invalid bytes must never be repaired differently by individual bindings. */
    bool plain = csv_plain_ascii(line, line_len);
    for (size_t column = 0; !plain && column < n_fields; ++column) {
        const field_slice *field = &st->fields[column];
        size_t offset = 0;
        while (offset < field->len) {
            size_t width = tf_utf8_scalar_bytes((const uint8_t *)field->ptr + offset,
                                               field->len - offset);
            if (!width) {
                char message[512];
                const char *reason = field->ptr[offset] == '\0'
                    ? "unsupported NUL" : "invalid UTF-8";
                if (!st->schema_ready && st->has_header) {
                    snprintf(message, sizeof(message),
                             "csv %s at header column %zu (line %zu, field byte %zu)",
                             reason, column + 1, line_no, offset + 1);
                } else {
                    const char *name = st->schema_ready && column < st->n_cols
                        ? st->col_names[column] : "?";
                    snprintf(message, sizeof(message),
                             "csv %s at data row %zu, column %zu (%s), field byte %zu",
                             reason, st->data_rows_read + 1, column + 1, name, offset + 1);
                }
                tf_set_last_error(message);
                return TF_ERROR;
            }
            offset += width;
        }
    }

    if (st->schema_ready && st->has_header && st->skip_repeated_header && st->after_input_boundary) {
        st->after_input_boundary = 0;
        if (csv_fields_match_header(st, st->fields, n_fields)) {
            return TF_OK;
        }
    }

    /* --- First record: extract column headers or synthesize headerless names. --- */
    if (!st->schema_ready) {
        if (csv_init_schema(st, st->fields, n_fields, !st->has_header) != TF_OK) return TF_ERROR;
        if (st->has_header) return TF_OK;
        if (st->limit_rows && st->data_rows_read >= st->n_max) return TF_OK;
    }

    /* --- Empty lines: treat as all-null row --- */
    if (n_fields == 0 && st->n_cols > 0) {
        for (size_t i = 0; i < st->n_cols; i++) {
            st->fields[i].ptr = "";
            st->fields[i].len = 0;
            st->fields[i].quoted = 0;
        }
        n_fields = st->n_cols;
    }

    /* --- Field-count policy: legacy permissive, observable repair, or strict failure. --- */
    if (n_fields != st->n_cols) {
        const char *message = n_fields < st->n_cols
            ? "CSV row has fewer fields than header"
            : "CSV row has more fields than header";
        if (st->mode == CSV_MODE_STRICT) {
            if (emit_csv_field_count_diagnostic(st, line, line_len, line_no, byte_offset, n_fields,
                                                "fail", "error", message, side) != TF_OK)
                return TF_ERROR;
            char err[256];
            snprintf(err, sizeof(err), "csv strict field count mismatch at line %zu: expected %zu fields, got %zu",
                     line_no, st->n_cols, n_fields);
            tf_set_last_error(err);
            return TF_ERROR;
        }
        if (st->mode == CSV_MODE_REPAIR) {
            if (emit_csv_field_count_diagnostic(st, line, line_len, line_no, byte_offset, n_fields,
                                                "repair", "warning", message, side) != TF_OK)
                return TF_ERROR;
            if (emit_csv_repair_audit(st, line, line_len, line_no, byte_offset, n_fields,
                                      message, side) != TF_OK)
                return TF_ERROR;
        }
        if (n_fields < st->n_cols) {
            for (size_t i = n_fields; i < st->n_cols; i++) {
                st->fields[i].ptr = "";
                st->fields[i].len = 0;
                st->fields[i].quoted = 0;
            }
        }
    }

    if (!st->batch) {
        st->batch = csv_make_batch(st, st->batch_size, !st->direct);
        if (!st->batch) return TF_ERROR;
    }
    if (csv_add_row(st) != TF_OK) return TF_ERROR;
    st->data_rows_read++;

    if (tf_size_add(st->batch_input_bytes, line_len, &st->batch_input_bytes) != TF_OK) return TF_ERROR;
    if (st->batch->n_rows >= st->batch_size ||
        (st->max_batch_bytes && st->batch_input_bytes >= st->max_batch_bytes))
        return csv_emit(st, out, n_out, out_cap);
    return TF_OK;
}

/*
 * Main decode entry point: append data, extract complete lines, process them.
 *
 * The line scanner respects quoted fields that may contain newlines.
 * Complete lines are passed to process_line(); any trailing partial
 * line remains in line_buf for the next call.
 */
static int csv_decode(tf_decoder *self, const uint8_t *data, size_t len,
                      tf_batch ***out, size_t *n_out, tf_side_channels *side) {
    csv_decoder_state *st = self->state;
    *out = NULL;
    *n_out = 0;

    /* CRLF is one terminator even across push boundaries. Do not discard
     * genuine blank rows: only the LF immediately following a consumed CR. */
    if (st->pending_cr && len > 0) {
        st->pending_cr = 0;
        if (data[0] == '\n') { data++; len--; st->byte_offset++; }
    }

    /* Append incoming data to line buffer */
    if (tf_buffer_write(&st->line_buf, data, len) != TF_OK) return TF_ERROR;

    /* Scan for complete lines */
    size_t out_cap = 0;
    size_t buf_len = st->line_buf.len - st->line_buf.read_pos;
    /* Zero-length pushes need not allocate the buffer. NULL + 0 is still UB. */
    if (buf_len == 0) return TF_OK;
    uint8_t *buf = st->line_buf.data + st->line_buf.read_pos;

    /* Consume the signature only at byte zero, before quote or delimiter rules.
     * Partial signatures remain in line_buf until the next push. */
    if (!st->byte_offset && buf_len >= 3 && !memcmp(buf, "\xef\xbb\xbf", 3)) {
        st->byte_offset += 3;
        st->line_buf.read_pos += 3;
        buf += 3;
        buf_len -= 3;
    }
    size_t base_offset = st->byte_offset;
    size_t line_start = 0;
    int in_quotes = 0;
    int at_field_start = 1;
    uint8_t special[256] = {0};
    special['"'] = special['\n'] = special['\r'] = special[(uint8_t)st->delimiter] = 1;
    for (size_t i = 0; i < buf_len; i++) {
        /* Skipping ordinary bytes stops where the record limit first fails. */
        size_t stop = buf_len;
        if (st->max_record_bytes && st->max_record_bytes < buf_len - line_start)
            stop = line_start + st->max_record_bytes + 1;
        size_t current_record_len = i - line_start;
        if (check_csv_record_limit(st, buf, line_start, current_record_len,
                                   st->line_number + 1, base_offset + line_start, side) != TF_OK)
            return TF_ERROR;

        if (in_quotes) {
            if (buf[i] == '"') {
                if (i + 1 < buf_len && buf[i + 1] == '"') {
                    i++; /* RFC 4180 escaped quote: doubled quote inside quoted field. */
                } else {
                    in_quotes = 0;
                    at_field_start = 0;
                }
            } else {
                while (i + 1 < stop && buf[i + 1] != '"') i++;
            }
            continue;
        }

        if (buf[i] == '"' && at_field_start) {
            in_quotes = 1;
            at_field_start = 0;
        } else if (buf[i] == st->delimiter) {
            at_field_start = 1;
        } else if (buf[i] == '\n' || buf[i] == '\r') {
            size_t line_len = i - line_start;
            st->pending_cr = buf[i] == '\r' && i + 1 == buf_len;
            /* Handle \r\n */
            if (buf[i] == '\r' && i + 1 < buf_len && buf[i + 1] == '\n') {
                i++;
            }
            size_t line_no = ++st->line_number;
            size_t record_offset = base_offset + line_start;
            if (line_len > 0 || st->schema_ready) {
                if (process_line(st, (const char *)buf + line_start, line_len,
                                 line_no, record_offset, out, n_out, &out_cap, side) != TF_OK)
                    return TF_ERROR;
            }
            line_start = i + 1;
            if (self->first_batch_only && *n_out) { line_start = buf_len; break; }
            at_field_start = 1;
        } else {
            at_field_start = 0;
            while (i + 1 < stop && !special[buf[i + 1]]) i++;
        }
    }

    /* Move unconsumed data to start of buffer */
    st->line_buf.read_pos += line_start;
    st->byte_offset += line_start;
    tf_buffer_compact(&st->line_buf);

    return TF_OK;
}

/*
 * Flush: process any remaining partial line and emit the final batch.
 */
static int csv_flush(tf_decoder *self, tf_batch ***out, size_t *n_out, tf_side_channels *side) {
    csv_decoder_state *st = self->state;
    *out = NULL;
    *n_out = 0;
    size_t out_cap = 0;

    st->pending_cr = 0; /* Input boundaries cannot join terminators across files. */

    /* Process any remaining data as the last line */
    size_t remaining = tf_buffer_readable(&st->line_buf);
    if (remaining > 0) {
        uint8_t *buf = st->line_buf.data + st->line_buf.read_pos;
        size_t line_no = ++st->line_number;
        size_t record_offset = st->byte_offset;
        if (check_csv_record_limit(st, buf, 0, remaining, line_no, record_offset, side) != TF_OK)
            return TF_ERROR;
        if (process_line(st, (const char *)buf, remaining,
                         line_no, record_offset, out, n_out, &out_cap, side) != TF_OK)
            return TF_ERROR;
        st->line_buf.read_pos = st->line_buf.len;
        st->byte_offset += remaining;
    }

    if (st->schema_ready && !st->batch && ((st->limit_rows && st->n_max == 0) ||
        (self->first_batch_only && !st->data_rows_read))) {
        for (size_t c = 0; c < st->n_cols; ++c)
            if (st->col_types[c] == TF_TYPE_NULL) st->col_types[c] = TF_TYPE_STRING;
        st->batch = csv_make_batch(st, 0, false);
        if (!st->batch) return TF_ERROR;
        st->direct = 1;
    }

    if (st->batch && csv_emit(st, out, n_out, &out_cap) != TF_OK) return TF_ERROR;
    st->after_input_boundary = 1;
    return TF_OK;
}

tf_decoder *tf_csv_lookup_decoder(char *const *names, const tf_type *types, size_t count) {
    tf_decoder *decoder = tf_csv_decoder_create(NULL);
    if (!decoder) return NULL;
    csv_decoder_state *st = decoder->state;
    st->key_names = names;
    st->key_types = types;
    st->n_keys = count;
    return decoder;
}

/* Header-only lookup files produce no typed batch. Use the same parsed
 * names as a nonempty file, including quoted names and long headers. */
bool tf_csv_decoder_has_column(const tf_decoder *decoder, const char *name) {
    const csv_decoder_state *st = decoder->state;
    for (size_t i = 0; i < st->n_cols; ++i)
        if (!strcmp(st->col_names[i], name)) return true;
    return false;
}

static void csv_decoder_destroy(tf_decoder *self) {
    csv_decoder_state *st = self->state;
    if (st) {
        tf_buffer_free(&st->line_buf);
        if (st->batch) tf_batch_free(st->batch);
        if (st->field_arena) tf_arena_free(st->field_arena);
        free(st->fields);
        csv_free_schema_arrays(st->col_names, st->col_types, st->n_cols);
        free(st->wide);
        cJSON_Delete(st->string_columns);
        cJSON_Delete(st->infer_columns);
        cJSON_Delete(st->column_nulls);
        for (size_t i = 0; i < st->n_null_literals; i++) free(st->null_literals[i]);
        free(st->null_literals);
        free(st->comment);
        tf_audit_options_free(&st->audit_opts);
        free(st);
    }
    free(self);
}

tf_decoder *tf_csv_decoder_create(const cJSON *args) {
    csv_decoder_state *st = calloc(1, sizeof(csv_decoder_state));
    if (!st) return NULL;

    const cJSON *string_columns = cJSON_GetObjectItemCaseSensitive(args, "string_columns");
    if (string_columns) {
        const cJSON *entry = NULL;
        if (!cJSON_IsArray(string_columns)) {
            tf_set_last_error("csv: string_columns must be an array of names"); free(st); return NULL;
        }
        cJSON_ArrayForEach(entry, string_columns) {
            if (!cJSON_IsString(entry) || !entry->valuestring[0]) {
                tf_set_last_error("csv: string_columns must contain nonempty names"); free(st); return NULL;
            }
        }
    }

    const cJSON *infer_columns = cJSON_GetObjectItemCaseSensitive(args, "infer_columns");
    if (infer_columns) {
        const cJSON *entry = NULL;
        if (!cJSON_IsArray(infer_columns)) {
            tf_set_last_error("csv: infer_columns must be an array of names"); free(st); return NULL;
        }
        cJSON_ArrayForEach(entry, infer_columns) {
            if (!cJSON_IsString(entry) || !entry->valuestring[0]) {
                tf_set_last_error("csv: infer_columns must contain nonempty names"); free(st); return NULL;
            }
        }
    }
    const cJSON *column_nulls = cJSON_GetObjectItemCaseSensitive(args, "column_nulls");
    if (column_nulls) {
        const cJSON *column = NULL, *literal = NULL;
        if (!cJSON_IsObject(column_nulls)) {
            tf_set_last_error("csv: column_nulls must map column names to string arrays"); free(st); return NULL;
        }
        cJSON_ArrayForEach(column, column_nulls) {
            if (!column->string[0] || !cJSON_IsArray(column)) {
                tf_set_last_error("csv: column_nulls must map column names to string arrays"); free(st); return NULL;
            }
            cJSON_ArrayForEach(literal, column) {
                if (!cJSON_IsString(literal)) {
                    tf_set_last_error("csv: column_nulls must contain string literals"); free(st); return NULL;
                }
            }
        }
    }
    st->delimiter = ',';
    st->has_header = 1;
    st->infer = 1;
    st->type_errors_fail = 1;
    st->skip_repeated_header = 0;
    st->after_input_boundary = 0;
    st->batch_size = DEFAULT_BATCH_SIZE;
    st->mode = CSV_MODE_PERMISSIVE;
    st->quoted_nulls = 1;
    st->trim_ws = 1;
    st->skip_empty_rows = 0;
    st->skip_rows = 0;
    st->skipped_rows = 0;
    st->limit_rows = 0;
    st->n_max = 0;
    st->data_rows_read = 0;
    st->max_error_bytes = DEFAULT_MAX_ERROR_BYTES;
    st->max_record_bytes = DEFAULT_MAX_RECORD_BYTES;
    st->max_columns = DEFAULT_MAX_COLUMNS;
    st->audit_limit = 1000;
    tf_audit_options_init(&st->audit_opts, 1);

    if (args) {
        cJSON *d = cJSON_GetObjectItemCaseSensitive(args, "delimiter");
        if (cJSON_IsString(d) && d->valuestring[0])
            st->delimiter = d->valuestring[0];

        cJSON *h = cJSON_GetObjectItemCaseSensitive(args, "header");
        if (cJSON_IsBool(h))
            st->has_header = cJSON_IsTrue(h);

        cJSON *skip_repeated_header = cJSON_GetObjectItemCaseSensitive(args, "skip_repeated_header");
        if (!skip_repeated_header) skip_repeated_header = cJSON_GetObjectItemCaseSensitive(args, "skipRepeatedHeader");
        if (cJSON_IsBool(skip_repeated_header))
            st->skip_repeated_header = cJSON_IsTrue(skip_repeated_header);

        size_t parsed_size = 0;
        int has_batch_size = tf_json_get_size_arg(args, "batch_size", 1, TF_MAX_BATCH_ROWS, &parsed_size, "csv");
        if (has_batch_size < 0) { free(st); return NULL; }
        if (has_batch_size > 0) st->batch_size = parsed_size;

        cJSON *rep = cJSON_GetObjectItemCaseSensitive(args, "repair");
        if (cJSON_IsBool(rep) && cJSON_IsTrue(rep))
            st->mode = CSV_MODE_REPAIR;

        cJSON *mode = cJSON_GetObjectItemCaseSensitive(args, "mode");
        if (mode) {
            if (!cJSON_IsString(mode) || !parse_csv_mode(mode->valuestring, &st->mode)) {
                tf_set_last_error("csv: mode must be permissive, repair, or strict");
                free(st);
                return NULL;
            }
        }

        int has_batch_bytes = tf_json_get_size_arg(args, "max_batch_bytes", 1, SIZE_MAX, &parsed_size, "csv");
        if (has_batch_bytes < 0) { free(st); return NULL; }
        if (has_batch_bytes > 0) st->max_batch_bytes = parsed_size;

        cJSON *infer = cJSON_GetObjectItemCaseSensitive(args, "infer");
        if (infer && !cJSON_IsBool(infer)) {
            tf_set_last_error("csv: infer must be boolean"); free(st); return NULL;
        }
        if (infer) st->infer = cJSON_IsTrue(infer);
        const cJSON *infer_batches = cJSON_GetObjectItemCaseSensitive(args, "infer_batches");
        const cJSON *safe_integers = cJSON_GetObjectItemCaseSensitive(args, "safe_integers");
        if ((infer_batches && !cJSON_IsBool(infer_batches)) || (safe_integers && !cJSON_IsBool(safe_integers))) {
            tf_set_last_error("csv: infer_batches and safe_integers must be boolean"); free(st); return NULL;
        }
        st->infer_batches = cJSON_IsTrue(infer_batches);
        st->safe_integers = cJSON_IsTrue(safe_integers);
        cJSON *type_errors = cJSON_GetObjectItemCaseSensitive(args, "type_errors");
        if (type_errors) {
            if (!valid_csv_type_errors(cJSON_GetStringValue(type_errors))) {
                tf_set_last_error("csv: type_errors must be error or null"); free(st); return NULL;
            }
            st->type_errors_fail = strcmp(type_errors->valuestring, "error") == 0;
        }
        cJSON *strict = cJSON_GetObjectItemCaseSensitive(args, "strict");
        if (cJSON_IsBool(strict) && cJSON_IsTrue(strict))
            st->mode = CSV_MODE_STRICT;

        int has_max_error = tf_json_get_size_arg(args, "max_error_bytes", 0, TF_MAX_ERROR_BYTES, &parsed_size, "csv");
        if (has_max_error < 0) { free(st); return NULL; }
        if (has_max_error > 0) st->max_error_bytes = parsed_size;

        int has_max_record = tf_json_get_size_arg(args, "max_record_bytes", 0, TF_MAX_RECORD_BYTES, &parsed_size, "csv");
        if (has_max_record < 0) { free(st); return NULL; }
        if (has_max_record > 0) st->max_record_bytes = parsed_size;

        int has_max_columns = tf_json_get_size_arg(args, "max_columns", 1, TF_MAX_COLUMNS, &parsed_size, "csv");
        if (has_max_columns < 0) { free(st); return NULL; }
        if (has_max_columns == 0) {
            has_max_columns = tf_json_get_size_arg(args, "maxColumns", 1, TF_MAX_COLUMNS, &parsed_size, "csv");
            if (has_max_columns < 0) { free(st); return NULL; }
        }
        if (has_max_columns > 0) st->max_columns = parsed_size;

        cJSON *audit = cJSON_GetObjectItemCaseSensitive(args, "audit");
        st->audit = cJSON_IsTrue(audit) ? 1 : 0;
        cJSON *audit_limit = cJSON_GetObjectItemCaseSensitive(args, "audit_limit");
        if (!audit_limit) audit_limit = cJSON_GetObjectItemCaseSensitive(args, "auditLimit");
        if (audit_limit) {
            size_t parsed_limit = 0;
            if (tf_json_get_size_arg_any(args, "audit_limit", "auditLimit",
                                         1, TF_MAX_AUDIT_RECORDS,
                                         &parsed_limit, "csv") < 0) {
                for (size_t i = 0; i < st->n_null_literals; i++) free(st->null_literals[i]);
                free(st->null_literals);
                free(st->comment);
                free(st);
                return NULL;
            }
            st->audit_limit = parsed_limit;
            st->audit = 1;
        }

        cJSON *quoted_nulls = cJSON_GetObjectItemCaseSensitive(args, "quoted_nulls");
        if (cJSON_IsBool(quoted_nulls))
            st->quoted_nulls = cJSON_IsTrue(quoted_nulls);

        cJSON *trim_ws = cJSON_GetObjectItemCaseSensitive(args, "trim_ws");
        if (!trim_ws) trim_ws = cJSON_GetObjectItemCaseSensitive(args, "trimWs");
        if (cJSON_IsBool(trim_ws))
            st->trim_ws = cJSON_IsTrue(trim_ws);

        cJSON *skip_empty = cJSON_GetObjectItemCaseSensitive(args, "skip_empty_rows");
        if (!skip_empty) skip_empty = cJSON_GetObjectItemCaseSensitive(args, "skipEmptyRows");
        if (cJSON_IsBool(skip_empty))
            st->skip_empty_rows = cJSON_IsTrue(skip_empty);

        cJSON *skip_rows = cJSON_GetObjectItemCaseSensitive(args, "skip");
        if (!skip_rows) skip_rows = cJSON_GetObjectItemCaseSensitive(args, "skip_rows");
        if (!skip_rows) skip_rows = cJSON_GetObjectItemCaseSensitive(args, "skipRows");
        if (skip_rows) {
            const char *skip_name = cJSON_GetObjectItemCaseSensitive(args, "skip") ? "skip" :
                                    (cJSON_GetObjectItemCaseSensitive(args, "skip_rows") ? "skip_rows" : "skipRows");
            size_t parsed_skip = 0;
            if (tf_json_size_value(skip_rows, skip_name, 0, TF_MAX_COUNT_ARG,
                                   &parsed_skip, "csv") < 0) {
                for (size_t i = 0; i < st->n_null_literals; i++) free(st->null_literals[i]);
                free(st->null_literals);
                free(st->comment);
                free(st);
                return NULL;
            }
            st->skip_rows = parsed_skip;
        }

        cJSON *n_max = cJSON_GetObjectItemCaseSensitive(args, "n_max");
        if (!n_max) n_max = cJSON_GetObjectItemCaseSensitive(args, "nMax");
        if (!n_max) n_max = cJSON_GetObjectItemCaseSensitive(args, "max_rows");
        if (!n_max) n_max = cJSON_GetObjectItemCaseSensitive(args, "maxRows");
        if (n_max) {
            const char *n_max_name = cJSON_GetObjectItemCaseSensitive(args, "n_max") ? "n_max" :
                                     (cJSON_GetObjectItemCaseSensitive(args, "nMax") ? "nMax" :
                                      (cJSON_GetObjectItemCaseSensitive(args, "max_rows") ? "max_rows" : "maxRows"));
            size_t parsed_n_max = 0;
            if (tf_json_size_value(n_max, n_max_name, 0, TF_MAX_COUNT_ARG,
                                   &parsed_n_max, "csv") < 0) {
                for (size_t i = 0; i < st->n_null_literals; i++) free(st->null_literals[i]);
                free(st->null_literals);
                free(st->comment);
                free(st);
                return NULL;
            }
            st->limit_rows = 1;
            st->n_max = parsed_n_max;
        }

        cJSON *comment = cJSON_GetObjectItemCaseSensitive(args, "comment");
        if (cJSON_IsString(comment) && comment->valuestring && comment->valuestring[0]) {
            st->comment = strdup(comment->valuestring);
            if (!st->comment) {
                for (size_t i = 0; i < st->n_null_literals; i++) free(st->null_literals[i]);
                free(st->null_literals);
                free(st->comment);
                free(st);
                return NULL;
            }
            st->comment_len = strlen(st->comment);
        }

        if (csv_configure_null_literals(st, args) != TF_OK) {
            for (size_t i = 0; i < st->n_null_literals; i++) free(st->null_literals[i]);
            free(st->null_literals);
            free(st->comment);
            tf_audit_options_free(&st->audit_opts);
            free(st);
            return NULL;
        }
        if (tf_audit_options_parse(&st->audit_opts, args, "csv") != TF_OK) {
            for (size_t i = 0; i < st->n_null_literals; i++) free(st->null_literals[i]);
            free(st->null_literals);
            free(st->comment);
            tf_audit_options_free(&st->audit_opts);
            free(st);
            return NULL;
        }
    }

    tf_buffer_init(&st->line_buf);

    st->fields_cap = st->max_columns;
    st->fields = tf_callocarray_checked(st->fields_cap, sizeof(field_slice));
    if (!st->fields) {
        for (size_t i = 0; i < st->n_null_literals; i++) free(st->null_literals[i]);
        free(st->null_literals);
        free(st->comment);
        tf_audit_options_free(&st->audit_opts);
        free(st);
        return NULL;
    }

    /* Arena for escaped quoted field data (reset per line, rarely used) */
    st->field_arena = tf_arena_create(4096);
    if (!st->field_arena) {
        for (size_t i = 0; i < st->n_null_literals; i++) free(st->null_literals[i]);
        free(st->null_literals);
        free(st->comment);
        free(st->fields);
        tf_audit_options_free(&st->audit_opts);
        free(st);
        return NULL;
    }

    tf_decoder *dec = calloc(1, sizeof(tf_decoder));
    if (!dec) {
        tf_arena_free(st->field_arena);
        for (size_t i = 0; i < st->n_null_literals; i++) free(st->null_literals[i]);
        free(st->null_literals);
        free(st->comment);
        free(st->fields);
        tf_audit_options_free(&st->audit_opts);
        free(st);
        return NULL;
    }
    dec->state = st;
    if (string_columns) {
        st->string_columns = cJSON_Duplicate(string_columns, 1);
        if (!st->string_columns) { csv_decoder_destroy(dec); return NULL; }
    }
    if (infer_columns) {
        st->infer_columns = cJSON_Duplicate(infer_columns, 1);
        if (!st->infer_columns) { csv_decoder_destroy(dec); return NULL; }
    }
    if (column_nulls) {
        st->column_nulls = cJSON_Duplicate(column_nulls, 1);
        if (!st->column_nulls) { csv_decoder_destroy(dec); return NULL; }
    }
    dec->decode = csv_decode;
    dec->flush = csv_flush;
    dec->destroy = csv_decoder_destroy;
    dec->state = st;
    return dec;
}

/* ================================================================
 * CSV Encoder
 * ================================================================ */

typedef struct {
    char delimiter;
    int  header_written;
    char **names;
    size_t n_cols;
} csv_encoder_state;

static int csv_write_field(tf_buffer *out, const char *s, char delim) {
    size_t len = 0;
    int quote = 0;
    for (; s[len]; ++len)
        quote |= s[len] == delim || s[len] == '"' || s[len] == '\n' || s[len] == '\r';
    if (!quote) return tf_buffer_write(out, (const uint8_t *)s, len);

    if (tf_buffer_write(out, (const uint8_t *)"\"", 1) != TF_OK) return TF_ERROR;
    const char *start = s;
    for (const char *p = s; p < s + len; p++) {
        if (*p != '"') continue;
        /* Include this quote in both adjacent spans to escape it. */
        if (tf_buffer_write(out, (const uint8_t *)start, (size_t)(p + 1 - start)) != TF_OK)
            return TF_ERROR;
        start = p;
    }
    if (tf_buffer_write(out, (const uint8_t *)start, (size_t)(s + len - start)) != TF_OK)
        return TF_ERROR;
    return tf_buffer_write(out, (const uint8_t *)"\"", 1);
}

static int csv_write_delimiter(tf_buffer *out, char delim) {
    return tf_buffer_write(out, (const uint8_t *)&delim, 1);
}

static int csv_encode(tf_encoder *self, tf_batch *in, tf_buffer *out) {
    csv_encoder_state *st = self->state;

    /* CSV is positional even without a header. Reject changing fields
     * before writing any rows from the new batch. Types may widen. */
    if (!st->names) {
        st->n_cols = in->n_cols;
        st->names = tf_callocarray_checked(in->n_cols ? in->n_cols : 1, sizeof(char *));
        if (!st->names) return TF_ERROR;
        for (size_t i = 0; i < in->n_cols; ++i) {
            st->names[i] = tf_strdup_checked(in->col_names[i]);
            if (!st->names[i]) return TF_ERROR;
        }
    } else {
        size_t i = 0;
        while (i < in->n_cols && i < st->n_cols && !strcmp(st->names[i], in->col_names[i])) ++i;
        if (i != st->n_cols || i != in->n_cols) {
            char msg[256];
            snprintf(msg, sizeof(msg), "csv: output columns changed at column %zu ('%.60s' to '%.60s'). "
                     "Select fixed columns or declare onehot categories",
                     i + 1, i < st->n_cols ? st->names[i] : "<absent>",
                     i < in->n_cols ? in->col_names[i] : "<absent>");
            tf_set_last_error(msg);
            return TF_ERROR;
        }
    }

    if (!st->header_written) {
        for (size_t i = 0; i < in->n_cols; i++) {
            if (i > 0 && csv_write_delimiter(out, st->delimiter) != TF_OK) return TF_ERROR;
            if (csv_write_field(out, in->col_names[i], st->delimiter) != TF_OK) return TF_ERROR;
        }
        if (tf_buffer_write(out, (const uint8_t *)"\n", 1) != TF_OK) return TF_ERROR;
        st->header_written = 1;
    }

    /* Write rows */
    char numbuf[64];
    for (size_t r = 0; r < in->n_rows; r++) {
        for (size_t c = 0; c < in->n_cols; c++) {
            if (c > 0 && csv_write_delimiter(out, st->delimiter) != TF_OK) return TF_ERROR;
            if (tf_batch_is_null(in, r, c)) {
                /* empty field for null */
                continue;
            }
            switch (in->col_types[c]) {
                case TF_TYPE_BOOL:
                    if (tf_buffer_write_str(out, tf_batch_get_bool(in, r, c) ? "true" : "false") != TF_OK)
                        return TF_ERROR;
                    break;
                case TF_TYPE_INT64: {
                    char *end = numbuf + sizeof(numbuf);
                    const char *digits = tf_decimal_integer(end, tf_batch_get_int64(in, r, c));
                    if (tf_buffer_write(out, (const uint8_t *)digits, (size_t)(end - digits - 1)) != TF_OK)
                        return TF_ERROR;
                    break;
                }
                case TF_TYPE_FLOAT64: {
                    double v = tf_batch_get_float64(in, r, c);
                    /* Bare -0 infers as int64. Mark a floating zero explicitly. */
                    if (v == 0 && signbit(v)) {
                        if (tf_buffer_write_str(out, "-0.0") != TF_OK) return TF_ERROR;
                    } else if (tf_format_float64(numbuf, sizeof(numbuf), v) != TF_OK ||
                               tf_buffer_write_str(out, numbuf) != TF_OK) return TF_ERROR;
                    break;
                }
                case TF_TYPE_STRING:
                    if (csv_write_field(out, tf_batch_get_string(in, r, c), st->delimiter) != TF_OK)
                        return TF_ERROR;
                    break;
                case TF_TYPE_DATE: {
                    char dbuf[32];
                    tf_date_format(tf_batch_get_date(in, r, c), dbuf, sizeof(dbuf));
                    if (tf_buffer_write_str(out, dbuf) != TF_OK) return TF_ERROR;
                    break;
                }
                case TF_TYPE_TIMESTAMP: {
                    char tsbuf[40];
                    tf_timestamp_format(tf_batch_get_timestamp(in, r, c), tsbuf, sizeof(tsbuf));
                    if (tf_buffer_write_str(out, tsbuf) != TF_OK) return TF_ERROR;
                    break;
                }
                default:
                    break;
            }
        }
        if (tf_buffer_write(out, (const uint8_t *)"\n", 1) != TF_OK) return TF_ERROR;
    }

    return TF_OK;
}

static int csv_encoder_flush(tf_encoder *self, tf_buffer *out) {
    (void)self; (void)out;
    return TF_OK;
}

static void csv_encoder_destroy(tf_encoder *self) {
    csv_encoder_state *st = self->state;
    csv_free_schema_arrays(st->names, NULL, st->n_cols);
    free(st);
    free(self);
}

tf_encoder *tf_csv_encoder_create(const cJSON *args) {
    csv_encoder_state *st = calloc(1, sizeof(csv_encoder_state));
    if (!st) return NULL;

    const cJSON *string_columns = cJSON_GetObjectItemCaseSensitive(args, "string_columns");
    if (string_columns) {
        const cJSON *entry = NULL;
        if (!cJSON_IsArray(string_columns)) {
            tf_set_last_error("csv: string_columns must be an array of names"); free(st); return NULL;
        }
        cJSON_ArrayForEach(entry, string_columns) {
            if (!cJSON_IsString(entry) || !entry->valuestring[0]) {
                tf_set_last_error("csv: string_columns must contain nonempty names"); free(st); return NULL;
            }
        }
    }

    const cJSON *infer_columns = cJSON_GetObjectItemCaseSensitive(args, "infer_columns");
    if (infer_columns) {
        const cJSON *entry = NULL;
        if (!cJSON_IsArray(infer_columns)) {
            tf_set_last_error("csv: infer_columns must be an array of names"); free(st); return NULL;
        }
        cJSON_ArrayForEach(entry, infer_columns) {
            if (!cJSON_IsString(entry) || !entry->valuestring[0]) {
                tf_set_last_error("csv: infer_columns must contain nonempty names"); free(st); return NULL;
            }
        }
    }
    const cJSON *column_nulls = cJSON_GetObjectItemCaseSensitive(args, "column_nulls");
    if (column_nulls) {
        const cJSON *column = NULL, *literal = NULL;
        if (!cJSON_IsObject(column_nulls)) {
            tf_set_last_error("csv: column_nulls must map column names to string arrays"); free(st); return NULL;
        }
        cJSON_ArrayForEach(column, column_nulls) {
            if (!column->string[0] || !cJSON_IsArray(column)) {
                tf_set_last_error("csv: column_nulls must map column names to string arrays"); free(st); return NULL;
            }
            cJSON_ArrayForEach(literal, column) {
                if (!cJSON_IsString(literal)) {
                    tf_set_last_error("csv: column_nulls must contain string literals"); free(st); return NULL;
                }
            }
        }
    }
    st->delimiter = ',';
    st->header_written = 0;

    if (args) {
        st->header_written = cJSON_IsFalse(cJSON_GetObjectItemCaseSensitive(args, "header"));
        cJSON *d = cJSON_GetObjectItemCaseSensitive(args, "delimiter");
        if (cJSON_IsString(d) && d->valuestring[0])
            st->delimiter = d->valuestring[0];
    }

    tf_encoder *enc = malloc(sizeof(tf_encoder));
    if (!enc) { free(st); return NULL; }
    enc->encode = csv_encode;
    enc->flush = csv_encoder_flush;
    enc->destroy = csv_encoder_destroy;
    enc->state = st;
    return enc;
}
