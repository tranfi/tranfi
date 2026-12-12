#ifndef TF_DATETIME_OPTIONS_H
#define TF_DATETIME_OPTIONS_H

#include "cJSON.h"
#include <string.h>

typedef enum {
    DATETIME_MISSING_ERROR,
    DATETIME_MISSING_NULL,
    DATETIME_MISSING_IGNORE,
} datetime_missing_policy;

typedef enum {
    DATETIME_TYPE_FAIL,
    DATETIME_TYPE_NULL,
} datetime_type_policy;

/* Native output always emits selected components once, in this order. */
enum { DT_YEAR, DT_MONTH, DT_DAY, DT_HOUR, DT_MINUTE, DT_SECOND, DT_WEEKDAY, DT_EPOCH, DT_COUNT };
static const char *const tf_datetime_names[DT_COUNT] = {
    "year", "month", "day", "hour", "minute", "second", "weekday", "epoch"
};

typedef struct {
    unsigned char parts[DT_COUNT];
    datetime_missing_policy missing;
    datetime_type_policy on_type_error;
} datetime_options;

static inline int tf_datetime_index(const char *s) {
    if (s) for (int i = 0; i < DT_COUNT; i++)
        if (!strcmp(s, tf_datetime_names[i])) return i;
    return -1;
}

static inline const char *tf_datetime_options(const cJSON *args, datetime_options *opts) {
    const cJSON *extract = cJSON_GetObjectItemCaseSensitive(args, "extract");
    memset(opts->parts, extract ? 0 : 1, sizeof(opts->parts));
    if (extract) {
        if (!cJSON_IsArray(extract) || !extract->child)
            return "datetime: extract must contain at least one component";
        const cJSON *item;
        cJSON_ArrayForEach(item, extract) {
            int i = tf_datetime_index(cJSON_GetStringValue(item));
            if (i < 0) return "datetime: extract must contain year, month, day, hour, minute, second, weekday, or epoch";
            opts->parts[i] = 1;
        }
    }
    const cJSON *missing = cJSON_GetObjectItemCaseSensitive(args, "missing");
    const char *m = missing ? cJSON_GetStringValue(missing) : "error";
    if (m && !strcmp(m, "error")) opts->missing = DATETIME_MISSING_ERROR;
    else if (m && !strcmp(m, "null")) opts->missing = DATETIME_MISSING_NULL;
    else if (m && !strcmp(m, "ignore")) opts->missing = DATETIME_MISSING_IGNORE;
    else return "datetime: missing must be error, null, or ignore";

    const cJSON *policy = cJSON_GetObjectItemCaseSensitive(args, "on_type_error");
    const char *t = policy ? cJSON_GetStringValue(policy) : "fail";
    if (t && !strcmp(t, "fail")) opts->on_type_error = DATETIME_TYPE_FAIL;
    else if (t && !strcmp(t, "null")) opts->on_type_error = DATETIME_TYPE_NULL;
    else return "datetime: on_type_error must be fail or null";
    return NULL;
}

#endif
