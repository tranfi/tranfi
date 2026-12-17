/*
 * op_datetime.c — Extract date/time components from date strings.
 *
 * Config: {"column": "date", "extract": ["year", "month", "day"]}
 * Supports: YYYY-MM-DD, YYYY-MM-DD HH:MM:SS, epoch seconds.
 * Components: year, month, day, hour, minute, second, weekday, epoch
 */

#include "internal.h"
#include "datetime_options.h"
#include "date_utils.h"
#include "cJSON.h"
#include <stdlib.h>
#include <math.h>
#include <string.h>
#include <stdio.h>

typedef struct {
    char  *column;
    datetime_options options;
} datetime_state;

static int parse_date(const char *s, int *y, int *mo, int *d, int *h, int *mi, int *se) {
    *y = *mo = *d = *h = *mi = *se = 0;

    /* Try epoch (pure number) */
    char *end;
    double epoch = strtod(s, &end);
    if (*end == '\0' && end != s) {
        /* Keep whole seconds, including the day before epoch for negative values. */
        const int64_t limit = INT64_MAX / 1000000;
        if (!isfinite(epoch) || epoch < -limit || epoch > limit) return 0;
        int frac;
        tf_timestamp_to_parts((int64_t)floor(epoch) * 1000000, y, mo, d, h, mi, se, &frac);
        return 1;
    }

    size_t len = strlen(s);
    int32_t days;
    int64_t us;
    int frac;
    if (tf_parse_iso_date(s, len, &days)) tf_date_to_ymd(days, y, mo, d);
    else if (tf_parse_iso_timestamp(s, len, &us))
        tf_timestamp_to_parts(us, y, mo, d, h, mi, se, &frac);
    else return 0;
    return 1;
}

static int datetime_is_temporal_type(tf_type type) {
    return type == TF_TYPE_STRING || type == TF_TYPE_DATE || type == TF_TYPE_TIMESTAMP;
}

static void datetime_set_col_error(const char *column, const char *suffix) {
    char msg[512];
    snprintf(msg, sizeof(msg), "datetime: column '%s' %s", column ? column : "", suffix);
    tf_set_last_error(msg);
}

static int datetime_passthrough(tf_batch *in, tf_batch **out) {
    tf_batch *ob = tf_batch_create(in->n_cols, in->n_rows);
    if (!ob) return TF_ERROR;
    if (tf_batch_clone_schema(ob, in) != TF_OK) {
        tf_batch_free(ob);
        return TF_ERROR;
    }
    for (size_t r = 0; r < in->n_rows; r++) {
        if (tf_batch_copy_row(ob, r, in, r) != TF_OK) {
            tf_batch_free(ob);
            return TF_ERROR;
        }
        if (tf_batch_expose_row(ob, r) != TF_OK) {
            tf_batch_free(ob);
            return TF_ERROR;
        }
    }
    *out = ob;
    return TF_OK;
}

static void datetime_free_extra_names(char **owned_names, size_t n_extra) {
    for (size_t i = 0; i < n_extra; i++) free(owned_names[i]);
}

static int datetime_add_extra_column(const datetime_state *st, const char *suffix,
                                     const char **extra_names, char **owned_names,
                                     tf_type *extra_types, size_t *n_extra) {
    char *name = tf_string_append_suffix_checked(st->column, suffix);
    if (!name) return TF_ERROR;
    owned_names[*n_extra] = name;
    extra_names[*n_extra] = name;
    extra_types[*n_extra] = TF_TYPE_INT64;
    (*n_extra)++;
    return TF_OK;
}

static int datetime_extra_columns(const datetime_state *st, const char **extra_names,
                                  char **owned_names, tf_type *extra_types, size_t *n_extra) {
    *n_extra = 0;
    for (int i = 0; i < DT_COUNT; i++) {
        if (!st->options.parts[i]) continue;
        char suffix[16];
        snprintf(suffix, sizeof(suffix), "_%s", tf_datetime_names[i]);
        if (datetime_add_extra_column(st, suffix, extra_names, owned_names,
                                      extra_types, n_extra) != TF_OK) {
            datetime_free_extra_names(owned_names, *n_extra);
            return TF_ERROR;
        }
    }
    return TF_OK;
}

static int datetime_set_extra_nulls(tf_batch *ob, size_t row, size_t start, size_t n_extra) {
    for (size_t k = start; k < start + n_extra; k++) {
        if (tf_batch_set_null(ob, row, k) != TF_OK) return TF_ERROR;
    }
    return TF_OK;
}

static int datetime_apply_extracts(const datetime_state *st, tf_batch *ob, size_t row,
                                   size_t *ei, int y, int mo, int d, int h, int mi, int se) {
    int32_t days = tf_date_from_ymd(y, mo, d);
    const int64_t values[DT_COUNT] = {
        y, mo, d, h, mi, se, tf_date_weekday(days),
        (int64_t)days * 86400 + h * 3600 + mi * 60 + se
    };
    for (int i = 0; i < DT_COUNT; i++) {
        if (st->options.parts[i] && tf_batch_set_int64(ob, row, (*ei)++, values[i]) != TF_OK)
            return TF_ERROR;
    }
    return TF_OK;
}

static int datetime_process(tf_step *self, tf_batch *in, tf_batch **out,
                            tf_side_channels *side) {
    (void)side;
    datetime_state *st = self->state;
    *out = NULL;

    int ci = tf_batch_col_index(in, st->column);
    int force_null = 0;
    if (ci < 0) {
        if (st->options.missing == DATETIME_MISSING_ERROR) {
            datetime_set_col_error(st->column, "not found");
            return TF_ERROR;
        }
        if (st->options.missing == DATETIME_MISSING_IGNORE) return datetime_passthrough(in, out);
        force_null = 1;
    } else if (!datetime_is_temporal_type(in->col_types[ci])) {
        if (st->options.on_type_error == DATETIME_TYPE_FAIL) {
            datetime_set_col_error(st->column, "must be string, date, or timestamp");
            return TF_ERROR;
        }
        force_null = 1;
    }

    const char *extra_names[DT_COUNT];
    char *owned_extra_names[DT_COUNT] = {0};
    tf_type extra_types[DT_COUNT];
    size_t n_extra = 0;
    if (datetime_extra_columns(st, extra_names, owned_extra_names, extra_types, &n_extra) != TF_OK)
        return TF_ERROR;

    size_t out_cols = 0;
    if (tf_size_add(in->n_cols, n_extra, &out_cols) != TF_OK) {
        datetime_free_extra_names(owned_extra_names, n_extra);
        return TF_ERROR;
    }
    tf_batch *ob = tf_batch_create(out_cols, in->n_rows);
    if (!ob) {
        datetime_free_extra_names(owned_extra_names, n_extra);
        return TF_ERROR;
    }
    if (tf_batch_clone_with_extra_cols(ob, in, extra_names, extra_types, n_extra) != TF_OK) {
        datetime_free_extra_names(owned_extra_names, n_extra);
        tf_batch_free(ob);
        return TF_ERROR;
    }
    datetime_free_extra_names(owned_extra_names, n_extra);

    for (size_t r = 0; r < in->n_rows; r++) {
        if (tf_batch_copy_row(ob, r, in, r) != TF_OK) {
            tf_batch_free(ob);
            return TF_ERROR;
        }

        size_t ei = in->n_cols;
        if (force_null || tf_batch_is_null(in, r, (size_t)ci)) {
            if (datetime_set_extra_nulls(ob, r, in->n_cols, n_extra) != TF_OK) { tf_batch_free(ob); return TF_ERROR; }
            if (tf_batch_expose_row(ob, r) != TF_OK) { tf_batch_free(ob); return TF_ERROR; }
            continue;
        }

        int y = 0, mo = 0, d = 0, h = 0, mi = 0, se = 0;
        int parsed = 0;
        if (in->col_types[ci] == TF_TYPE_STRING) {
            parsed = parse_date(tf_batch_get_string(in, r, ci), &y, &mo, &d, &h, &mi, &se);
        } else if (in->col_types[ci] == TF_TYPE_DATE) {
            tf_date_to_ymd(tf_batch_get_date(in, r, ci), &y, &mo, &d);
            parsed = 1;
        } else if (in->col_types[ci] == TF_TYPE_TIMESTAMP) {
            int frac;
            tf_timestamp_to_parts(tf_batch_get_timestamp(in, r, ci), &y, &mo, &d, &h, &mi, &se, &frac);
            parsed = 1;
        }
        if (parsed) {
            if (datetime_apply_extracts(st, ob, r, &ei, y, mo, d, h, mi, se) != TF_OK) { tf_batch_free(ob); return TF_ERROR; }
        } else if (datetime_set_extra_nulls(ob, r, in->n_cols, n_extra) != TF_OK) {
            tf_batch_free(ob);
            return TF_ERROR;
        }
        if (tf_batch_expose_row(ob, r) != TF_OK) {
            tf_batch_free(ob);
            return TF_ERROR;
        }
    }

    *out = ob;
    return TF_OK;
}

static int datetime_flush(tf_step *self, tf_batch **out, tf_side_channels *side) {
    (void)self; (void)side; *out = NULL; return TF_OK;
}

static void datetime_state_free(datetime_state *st) {
    if (!st) return;
    free(st->column);
    free(st);
}

static void datetime_destroy(tf_step *self) {
    if (self) datetime_state_free(self->state);
    free(self);
}

tf_step *tf_datetime_create(const cJSON *args) {
    if (!args) return NULL;
    cJSON *col_j = cJSON_GetObjectItemCaseSensitive(args, "column");
    if (!cJSON_IsString(col_j) || !col_j->valuestring[0]) {
        tf_set_last_error("datetime: column is required");
        return NULL;
    }

    datetime_state *st = tf_callocarray_checked(1, sizeof(datetime_state));
    if (!st) return NULL;
    st->column = tf_strdup_checked(col_j->valuestring);
    if (!st->column) { free(st); return NULL; }

    const char *error = tf_datetime_options(args, &st->options);
    if (error) {
        tf_set_last_error(error);
        datetime_state_free(st);
        return NULL;
    }

    tf_step *step = tf_callocarray_checked(1, sizeof(tf_step));
    if (!step) { free(st->column); free(st); return NULL; }
    step->process = datetime_process;
    step->flush = datetime_flush;
    step->destroy = datetime_destroy;
    step->state = st;
    return step;
}
