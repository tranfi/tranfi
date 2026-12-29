#ifndef TF_OP_OPTIONS_H
#define TF_OP_OPTIONS_H

#include "internal.h"
#include "cJSON.h"
#include <string.h>

typedef enum {
    TF_NUM_MISSING_ERROR,
    TF_NUM_MISSING_NULL,
    TF_NUM_MISSING_IGNORE
} tf_missing_policy;

typedef enum {
    TF_NUM_TYPE_FAIL,
    TF_NUM_TYPE_NULL
} tf_type_policy;

TF_WARN_UNUSED int tf_numeric_options(const cJSON *args, const char *label,
                                      tf_missing_policy *missing, tf_type_policy *on_type_error);

/* Cast and JSON extraction share scalar names but have different aliases
 * and temporal support. TF_TYPE_NULL means an unrecognized name here. */
static inline tf_type tf_scalar_type(const char *s) {
    if (!s) return TF_TYPE_NULL;
    if (!strcmp(s, "int") || !strcmp(s, "int64")) return TF_TYPE_INT64;
    if (!strcmp(s, "float") || !strcmp(s, "float64")) return TF_TYPE_FLOAT64;
    if (!strcmp(s, "string") || !strcmp(s, "str")) return TF_TYPE_STRING;
    if (!strcmp(s, "bool") || !strcmp(s, "boolean")) return TF_TYPE_BOOL;
    return TF_TYPE_NULL;
}

static inline tf_type tf_json_output_type(const char *s) {
    if (s && !strcmp(s, "json")) return TF_TYPE_STRING;
    if (s && !strcmp(s, "number")) return TF_TYPE_FLOAT64;
    return tf_scalar_type(s);
}

static inline tf_type tf_json_field_type(const cJSON *field) {
    const cJSON *type = cJSON_GetObjectItemCaseSensitive(field, "type");
    return type ? tf_json_output_type(cJSON_GetStringValue(type)) : TF_TYPE_STRING;
}

static inline tf_type tf_cast_type(const char *s) {
    if (s && !strcmp(s, "date")) return TF_TYPE_DATE;
    if (s && (!strcmp(s, "timestamp") || !strcmp(s, "datetime"))) return TF_TYPE_TIMESTAMP;
    return tf_scalar_type(s);
}

typedef enum {
    CAST_ON_ERROR_INVALID = -1,
    CAST_ON_ERROR_COERCE = 0,
    CAST_ON_ERROR_FAIL,
    CAST_ON_ERROR_NULL,
} cast_error_policy;

static inline cast_error_policy tf_cast_policy_value(const char *s) {
    if (!s) return CAST_ON_ERROR_INVALID;
    if (!strcmp(s, "coerce") || !strcmp(s, "legacy") || !strcmp(s, "default"))
        return CAST_ON_ERROR_COERCE;
    if (!strcmp(s, "fail") || !strcmp(s, "error") || !strcmp(s, "strict"))
        return CAST_ON_ERROR_FAIL;
    if (!strcmp(s, "null") || !strcmp(s, "nulling")) return CAST_ON_ERROR_NULL;
    return CAST_ON_ERROR_INVALID;
}

static inline int tf_cast_policy_key(const char *key) {
    return !strcmp(key, "on_error") || !strcmp(key, "onError") ||
           !strcmp(key, "on_coercion_error") || !strcmp(key, "onCoercionError");
}

static inline cast_error_policy tf_cast_policy(const cJSON *args) {
    const cJSON *arg, *policy = NULL;
    cJSON_ArrayForEach(arg, args) {
        if (!arg->string || !tf_cast_policy_key(arg->string)) continue;
        if (policy) return CAST_ON_ERROR_INVALID;
        policy = arg;
    }
    return policy ? tf_cast_policy_value(cJSON_GetStringValue(policy)) : CAST_ON_ERROR_COERCE;
}

#if defined(__GNUC__)
__attribute__((visibility("hidden")))
#endif
int tf_cast_check_options(const cJSON *args, char *error, size_t size);

typedef enum {
    PIVOT_INVALID = -1,
    PIVOT_FIRST, PIVOT_SUM, PIVOT_COUNT, PIVOT_AVG, PIVOT_MIN, PIVOT_MAX,
} pivot_agg;

static inline pivot_agg tf_pivot_agg(const cJSON *args) {
    const cJSON *agg = cJSON_GetObjectItemCaseSensitive(args, "agg");
    if (!agg) return PIVOT_FIRST;
    const char *s = cJSON_GetStringValue(agg);
    if (!s) return PIVOT_INVALID;
    if (!strcmp(s, "first")) return PIVOT_FIRST;
    if (!strcmp(s, "sum")) return PIVOT_SUM;
    if (!strcmp(s, "count")) return PIVOT_COUNT;
    if (!strcmp(s, "avg") || !strcmp(s, "mean")) return PIVOT_AVG;
    if (!strcmp(s, "min")) return PIVOT_MIN;
    if (!strcmp(s, "max")) return PIVOT_MAX;
    return PIVOT_INVALID;
}

#endif
