#ifndef TF_CODEC_OPTIONS_H
#define TF_CODEC_OPTIONS_H

#include <string.h>

typedef enum {
    CSV_MODE_PERMISSIVE = 0,
    CSV_MODE_REPAIR,
    CSV_MODE_STRICT,
} csv_decode_mode;

static inline int parse_csv_mode(const char *s, csv_decode_mode *out) {
    if (!s || strcmp(s, "permissive") == 0 || strcmp(s, "lenient") == 0) {
        *out = CSV_MODE_PERMISSIVE;
        return 1;
    }
    if (strcmp(s, "repair") == 0) {
        *out = CSV_MODE_REPAIR;
        return 1;
    }
    if (strcmp(s, "strict") == 0 || strcmp(s, "fail") == 0 || strcmp(s, "error") == 0) {
        *out = CSV_MODE_STRICT;
        return 1;
    }
    return 0;
}

typedef enum {
    JSONL_ERROR_SKIP = 0,
    JSONL_ERROR_FAIL,
    JSONL_ERROR_WARN,
    JSONL_ERROR_QUARANTINE,
} jsonl_error_action;

static inline int parse_jsonl_error_action(const char *s, jsonl_error_action *out) {
    if (!s || strcmp(s, "skip") == 0 || strcmp(s, "ignore") == 0) {
        *out = JSONL_ERROR_SKIP;
        return 1;
    }
    if (strcmp(s, "fail") == 0 || strcmp(s, "error") == 0 || strcmp(s, "stop") == 0) {
        *out = JSONL_ERROR_FAIL;
        return 1;
    }
    if (strcmp(s, "warn") == 0 || strcmp(s, "warning") == 0) {
        *out = JSONL_ERROR_WARN;
        return 1;
    }
    if (strcmp(s, "quarantine") == 0 || strcmp(s, "dead-letter") == 0 || strcmp(s, "dead_letter") == 0) {
        *out = JSONL_ERROR_QUARANTINE;
        return 1;
    }
    return 0;
}

static inline int valid_csv_type_errors(const char *s) {
    return s && (!strcmp(s, "error") || !strcmp(s, "null"));
}

#endif
