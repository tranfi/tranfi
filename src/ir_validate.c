/*
 * ir_validate.c — Validation pass over an IR plan.
 *
 * Checks:
 * 1. At least one node
 * 2. First node must be a decoder
 * 3. Last node must be an encoder
 * 4. All op names exist in the registry
 * 5. Required args are present
 * 6. No multiple decoders or encoders
 */

#include "internal.h"
#include "op_options.h"
#include "codec_options.h"
#include "datetime_options.h"
#include "cJSON.h"
#include <stdlib.h>
#include <string.h>
#include <stdio.h>

static void set_plan_error(tf_ir_plan *plan, const char *msg) {
    free(plan->error);
    plan->error = strdup(msg);
}

static void set_plan_errorf(tf_ir_plan *plan, const char *fmt, const char *detail) {
    free(plan->error);
    char buf[256];
    snprintf(buf, sizeof(buf), fmt, detail);
    plan->error = strdup(buf);
}

static int node_bool_arg_true(const tf_ir_node *node, const char *name) {
    cJSON *item = node && node->args ? cJSON_GetObjectItemCaseSensitive(node->args, name) : NULL;
    return cJSON_IsTrue(item);
}

static int node_array_arg_nonempty(const tf_ir_node *node, const char *name) {
    cJSON *item = node && node->args ? cJSON_GetObjectItemCaseSensitive(node->args, name) : NULL;
    return cJSON_IsArray(item) && cJSON_GetArraySize(item) > 0;
}


#define TF_POLICY_PATH_MAX 4096

static int path_is_absolute(const char *path) {
    if (!path || !path[0]) return 0;
    if (path[0] == '/' || path[0] == '\\') return 1;
    return ((path[0] >= 'A' && path[0] <= 'Z') || (path[0] >= 'a' && path[0] <= 'z')) &&
           path[1] == ':';
}

static int append_char(char *out, size_t out_sz, size_t *len, char ch) {
    if (*len + 1 >= out_sz) return TF_ERROR;
    out[(*len)++] = ch;
    out[*len] = '\0';
    return TF_OK;
}

static int append_segment(char *out, size_t out_sz, size_t *len,
                          const char *seg, size_t seg_len, size_t prefix_len) {
    if (seg_len == 0) return TF_OK;
    if (*len > 0 && out[*len - 1] != '/' &&
        !(*len == prefix_len && prefix_len > 0 && out[prefix_len - 1] == '/')) {
        if (append_char(out, out_sz, len, '/') != TF_OK) return TF_ERROR;
    }
    if (*len + seg_len >= out_sz) return TF_ERROR;
    memcpy(out + *len, seg, seg_len);
    *len += seg_len;
    out[*len] = '\0';
    return TF_OK;
}

static int pop_segment(char *out, size_t *len, size_t prefix_len) {
    if (*len <= prefix_len) return TF_ERROR;
    while (*len > prefix_len && out[*len - 1] != '/') (*len)--;
    if (*len > prefix_len && out[*len - 1] == '/') (*len)--;
    if (*len < prefix_len) *len = prefix_len;
    out[*len] = '\0';
    return TF_OK;
}

static int normalize_path_lexical(const char *in, char *out, size_t out_sz) {
    if (!in || !in[0] || !out || out_sz == 0) return TF_ERROR;
    size_t len = 0;
    size_t prefix_len = 0;
    const char *p = in;

    if (((p[0] >= 'A' && p[0] <= 'Z') || (p[0] >= 'a' && p[0] <= 'z')) && p[1] == ':') {
        if (out_sz < 3) return TF_ERROR;
        out[len++] = p[0];
        out[len++] = ':';
        out[len] = '\0';
        p += 2;
        if (*p == '/' || *p == '\\') {
            if (append_char(out, out_sz, &len, '/') != TF_OK) return TF_ERROR;
            while (*p == '/' || *p == '\\') p++;
        }
        prefix_len = len;
    } else if (*p == '/' || *p == '\\') {
        if (append_char(out, out_sz, &len, '/') != TF_OK) return TF_ERROR;
        while (*p == '/' || *p == '\\') p++;
        prefix_len = len;
    }

    while (*p) {
        while (*p == '/' || *p == '\\') p++;
        const char *seg = p;
        while (*p && *p != '/' && *p != '\\') p++;
        size_t seg_len = (size_t)(p - seg);
        if (seg_len == 0 || (seg_len == 1 && seg[0] == '.')) continue;
        if (seg_len == 2 && seg[0] == '.' && seg[1] == '.') {
            if (pop_segment(out, &len, prefix_len) != TF_OK) return TF_ERROR;
            continue;
        }
        if (append_segment(out, out_sz, &len, seg, seg_len, prefix_len) != TF_OK) return TF_ERROR;
    }

    if (len == 0) {
        if (out_sz < 2) return TF_ERROR;
        out[0] = '.';
        out[1] = '\0';
    }
    return TF_OK;
}

static int path_is_under_root(const char *root, const char *path) {
    size_t n = strlen(root);
    if (strcmp(root, "/") == 0) return path[0] == '/';
    return strcmp(root, path) == 0 || (strncmp(root, path, n) == 0 && path[n] == '/');
}

static int copy_path_checked(const char *src, char *out, size_t out_sz) {
    if (!src || !out || out_sz == 0) return TF_ERROR;
    size_t n = strlen(src);
    if (n + 1 > out_sz) return TF_ERROR;
    memcpy(out, src, n + 1);
    return TF_OK;
}

static int canonicalize_existing_path(const char *path, char *out, size_t out_sz) {
#ifdef _WIN32
    return normalize_path_lexical(path, out, out_sz);
#else
    char *resolved = realpath(path, NULL);
    if (!resolved) return TF_ERROR;
    int rc = copy_path_checked(resolved, out, out_sz);
    free(resolved);
    return rc;
#endif
}

static int resolve_workspace_path(const char *workspace_root, const char *logical,
                                  char *out, size_t out_sz) {
    char root[TF_POLICY_PATH_MAX];
    char joined[TF_POLICY_PATH_MAX];
    char candidate[TF_POLICY_PATH_MAX];
    char resolved[TF_POLICY_PATH_MAX];
    if (canonicalize_existing_path(workspace_root, root, sizeof(root)) != TF_OK) return TF_ERROR;
    if (path_is_absolute(logical)) {
        if (normalize_path_lexical(logical, candidate, sizeof(candidate)) != TF_OK) return TF_ERROR;
    } else {
        int n = snprintf(joined, sizeof(joined), "%s/%s", root, logical);
        if (n < 0 || (size_t)n >= sizeof(joined)) return TF_ERROR;
        if (normalize_path_lexical(joined, candidate, sizeof(candidate)) != TF_OK) return TF_ERROR;
    }
    if (canonicalize_existing_path(candidate, resolved, sizeof(resolved)) != TF_OK) return TF_ERROR;
    if (!path_is_under_root(root, resolved)) return TF_ERROR;
    if (copy_path_checked(resolved, out, out_sz) != TF_OK) return TF_ERROR;
    return TF_OK;
}

static void set_policy_error(tf_ir_plan *plan, const tf_ir_node *node,
                             const char *arg, const char *reason) {
    free(plan->error);
    char buf[384];
    snprintf(buf, sizeof(buf), "capability denied: op '%s' arg '%s' %s",
             node && node->op ? node->op : "unknown", arg ? arg : "?", reason ? reason : "rejected");
    plan->error = strdup(buf);
}

static int policy_rewrite_path_arg(tf_ir_plan *plan, tf_ir_node *node,
                                   const tf_host_policy *policy,
                                   const char *arg, int is_spill, int is_rules_file) {
    cJSON *item = node && node->args ? cJSON_GetObjectItemCaseSensitive(node->args, arg) : NULL;
    if (!cJSON_IsString(item) || !item->valuestring || item->valuestring[0] == '\0') return TF_OK;
    if (!policy) return TF_OK;

    if (!policy->allow_fs) {
        set_policy_error(plan, node, arg, "requires filesystem access (allow_fs=false)");
        return TF_ERROR;
    }
    if (is_spill && !policy->allow_spill) {
        set_policy_error(plan, node, arg, "requires spill access (allow_spill=false)");
        return TF_ERROR;
    }
    if (is_rules_file && !policy->allow_rules_file) {
        set_policy_error(plan, node, arg, "requires rules_file access (allow_rules_file=false)");
        return TF_ERROR;
    }

    if (policy->resolve_path || (policy->workspace_root && policy->workspace_root[0])) {
        char resolved[TF_POLICY_PATH_MAX];
        int rc = policy->resolve_path
            ? policy->resolve_path(item->valuestring, resolved, sizeof(resolved), policy->user)
            : resolve_workspace_path(policy->workspace_root, item->valuestring, resolved, sizeof(resolved));
        if (rc != TF_OK || resolved[0] == '\0') {
            set_policy_error(plan, node, arg, "was rejected by host path resolver");
            return TF_ERROR;
        }
        if (!cJSON_SetValuestring(item, resolved)) {
            set_plan_error(plan, "out of memory while resolving host path");
            return TF_ERROR;
        }
        if (!policy->resolve_path && !is_spill) {
            const char *hidden = NULL;
            if (strcmp(arg, "file") == 0) {
                hidden = TF_POLICY_VALIDATED_FILE_PATH_ARG;
            } else if (strcmp(arg, "rules_file") == 0 || strcmp(arg, "rulesFile") == 0) {
                hidden = TF_POLICY_VALIDATED_RULES_FILE_PATH_ARG;
            }
            if (hidden) {
                cJSON_DeleteItemFromObjectCaseSensitive(node->args, hidden);
                if (tf_json_add_string(node->args, hidden, resolved) != TF_OK) {
                    set_plan_error(plan, "out of memory while recording host path");
                    return TF_ERROR;
                }
            }
        }
    }
    return TF_OK;
}

static int enforce_host_policy(tf_ir_plan *plan, tf_ir_node *node, const tf_host_policy *policy) {
    if (!policy) return TF_OK;
    if (!policy->allow_net && (node->caps & TF_CAP_NET)) {
        set_policy_error(plan, node, "network", "requires network access (allow_net=false)");
        return TF_ERROR;
    }
    if (!policy->allow_blocking && node->memory_class == TF_MEM_BLOCKING) {
        set_policy_error(plan, node, "memory", "is blocking (allow_blocking=false)");
        return TF_ERROR;
    }
    if (policy_rewrite_path_arg(plan, node, policy, "file", 0, 0) != TF_OK) return TF_ERROR;
    if (policy_rewrite_path_arg(plan, node, policy, "spill_dir", 1, 0) != TF_OK) return TF_ERROR;
    if (policy_rewrite_path_arg(plan, node, policy, "rules_file", 0, 1) != TF_OK) return TF_ERROR;
    if (policy_rewrite_path_arg(plan, node, policy, "rulesFile", 0, 1) != TF_OK) return TF_ERROR;
    return TF_OK;
}

static int node_string_arg_nonempty(const tf_ir_node *node, const char *name) {
    cJSON *item = node && node->args ? cJSON_GetObjectItemCaseSensitive(node->args, name) : NULL;
    return cJSON_IsString(item) && item->valuestring && item->valuestring[0] != '\0';
}

static int node_string_arg_equals(const tf_ir_node *node, const char *name, const char *value) {
    cJSON *item = node && node->args ? cJSON_GetObjectItemCaseSensitive(node->args, name) : NULL;
    return cJSON_IsString(item) && item->valuestring && value &&
           strcmp(item->valuestring, value) == 0;
}

static int node_op_is_unique(const tf_ir_node *node) {
    return node && node->op &&
           (strcmp(node->op, "unique") == 0 || strcmp(node->op, "dedup") == 0);
}

static int node_op_is_group_agg(const tf_ir_node *node) {
    return node && node->op && strcmp(node->op, "group-agg") == 0;
}

static int node_array_arg_missing_or_empty(const tf_ir_node *node, const char *name) {
    cJSON *item = node && node->args ? cJSON_GetObjectItemCaseSensitive(node->args, name) : NULL;
    if (!item) return 1;
    if (!cJSON_IsArray(item)) return 0;
    return cJSON_GetArraySize(item) <= 0;
}

static int node_number_arg_positive(const tf_ir_node *node, const char *name) {
    cJSON *item = node && node->args ? cJSON_GetObjectItemCaseSensitive(node->args, name) : NULL;
    return cJSON_IsNumber(item) && item->valuedouble > 0.0;
}

int tf_ir_is_spillable_set(const tf_ir_node *node) {
    return node && node->op &&
           (strcmp(node->op, "intersect") == 0 || strcmp(node->op, "setdiff") == 0 ||
            strcmp(node->op, "intersect-all") == 0 || strcmp(node->op, "setdiff-all") == 0 ||
            strcmp(node->op, "union") == 0);
}

static int node_op_is_filtering_join(const tf_ir_node *node) {
    if (!node || !node->op) return 0;
    if (strcmp(node->op, "semi-join") == 0 || strcmp(node->op, "anti-join") == 0) return 1;
    if (strcmp(node->op, "join") != 0 || !node->args) return 0;
    cJSON *how = cJSON_GetObjectItemCaseSensitive(node->args, "how");
    return cJSON_IsString(how) && how->valuestring &&
           (strcmp(how->valuestring, "semi") == 0 || strcmp(how->valuestring, "anti") == 0);
}

int tf_ir_is_spillable_join(const tf_ir_node *node) {
    if (!node || !node->op) return 0;
    if (strcmp(node->op, "semi-join") == 0 || strcmp(node->op, "anti-join") == 0) return 1;
    if (strcmp(node->op, "join") != 0) return 0;
    if (!node->args) return 1;
    cJSON *how = cJSON_GetObjectItemCaseSensitive(node->args, "how");
    if (!cJSON_IsString(how) || !how->valuestring) return 1;
    return strcmp(how->valuestring, "inner") == 0 || strcmp(how->valuestring, "left") == 0 ||
           strcmp(how->valuestring, "semi") == 0 || strcmp(how->valuestring, "anti") == 0;
}

static void apply_dynamic_contract(tf_ir_node *node) {
    if (!node || !node->op) return;
    if (strcmp(node->op, "validate") == 0 &&
        (node_string_arg_nonempty(node, "rules_file") || node_string_arg_nonempty(node, "rulesFile"))) {
        node->caps |= TF_CAP_FS;
        node->caps &= ~TF_CAP_BROWSER_SAFE;
    }
    if (strcmp(node->op, "pivot") == 0) {
        if (node_string_arg_nonempty(node, "spill_dir")) {
            node->caps |= TF_CAP_STREAMING | TF_CAP_BOUNDED_MEMORY | TF_CAP_FS | TF_CAP_DETERMINISTIC;
            node->caps &= ~TF_CAP_BROWSER_SAFE;
            node->memory_class = TF_MEM_EXTERNAL;
            node->emit_class = TF_EMIT_ON_FLUSH;
            node->schema_class = node_array_arg_nonempty(node, "categories") ?
                                 TF_SCHEMA_PARAMETRIC : TF_SCHEMA_DATA_DEPENDENT;
            node->state_estimate = "O(spill_run_rows * columns + categories) RAM + O(input_rows + output_rows) spill";
        } else if (node_bool_arg_true(node, "sorted") && node_array_arg_nonempty(node, "categories")) {
            node->caps |= TF_CAP_STREAMING | TF_CAP_BOUNDED_MEMORY | TF_CAP_BROWSER_SAFE | TF_CAP_DETERMINISTIC;
            node->memory_class = TF_MEM_BOUNDED_STATE;
            node->emit_class = TF_EMIT_MIXED;
            node->schema_class = TF_SCHEMA_PARAMETRIC;
            node->state_estimate = "O(current_group + categories)";
        } else if (node_array_arg_nonempty(node, "categories")) {
            node->schema_class = TF_SCHEMA_PARAMETRIC;
        }
    }
    if (strcmp(node->op, "rowid") == 0 &&
        (node_array_arg_missing_or_empty(node, "columns") || node_bool_arg_true(node, "sorted"))) {
        node->caps |= TF_CAP_STREAMING | TF_CAP_BOUNDED_MEMORY | TF_CAP_BROWSER_SAFE | TF_CAP_DETERMINISTIC;
        node->memory_class = TF_MEM_BOUNDED_STATE;
        node->emit_class = TF_EMIT_PER_BATCH;
        node->schema_class = TF_SCHEMA_PARAMETRIC;
        node->state_estimate = node_array_arg_missing_or_empty(node, "columns") ?
            "O(1)" : "O(previous_key + counter)";
    }
    if (node_op_is_unique(node)) {
        if (node_string_arg_nonempty(node, "spill_dir")) {
            node->caps |= TF_CAP_STREAMING | TF_CAP_BOUNDED_MEMORY | TF_CAP_FS | TF_CAP_DETERMINISTIC;
            node->caps &= ~TF_CAP_BROWSER_SAFE;
            node->memory_class = TF_MEM_EXTERNAL;
            node->emit_class = TF_EMIT_ON_FLUSH;
            node->schema_class = TF_SCHEMA_STABLE;
            node->state_estimate = "O(spill_run_rows * columns) RAM + O(input_rows) spill";
        } else if (node_string_arg_equals(node, "mode", "approx") || node_bool_arg_true(node, "approx")) {
            node->caps |= TF_CAP_STREAMING | TF_CAP_BOUNDED_MEMORY | TF_CAP_BROWSER_SAFE | TF_CAP_DETERMINISTIC;
            node->memory_class = TF_MEM_BOUNDED_STATE;
            node->emit_class = TF_EMIT_PER_BATCH;
            node->schema_class = TF_SCHEMA_STABLE;
            node->state_estimate = "O(bloom_bytes)";
        } else if (node_bool_arg_true(node, "sorted")) {
            node->caps |= TF_CAP_STREAMING | TF_CAP_BOUNDED_MEMORY | TF_CAP_BROWSER_SAFE | TF_CAP_DETERMINISTIC;
            node->memory_class = TF_MEM_BOUNDED_STATE;
            node->emit_class = TF_EMIT_PER_BATCH;
            node->schema_class = TF_SCHEMA_STABLE;
            node->state_estimate = "O(previous_key)";
        }
    }
    if (node_op_is_group_agg(node)) {
        if (node_string_arg_nonempty(node, "spill_dir")) {
            node->caps |= TF_CAP_STREAMING | TF_CAP_BOUNDED_MEMORY | TF_CAP_FS | TF_CAP_DETERMINISTIC;
            node->caps &= ~TF_CAP_BROWSER_SAFE;
            node->memory_class = TF_MEM_EXTERNAL;
            node->emit_class = TF_EMIT_ON_FLUSH;
            node->schema_class = TF_SCHEMA_PARAMETRIC;
            node->state_estimate = "O(spill_run_rows * columns) RAM + O(input_rows) spill";
        } else if (node_bool_arg_true(node, "sorted")) {
            node->caps |= TF_CAP_STREAMING | TF_CAP_BOUNDED_MEMORY | TF_CAP_BROWSER_SAFE | TF_CAP_DETERMINISTIC;
            node->memory_class = TF_MEM_BOUNDED_STATE;
            node->emit_class = TF_EMIT_MIXED;
            node->schema_class = TF_SCHEMA_PARAMETRIC;
            node->state_estimate = "O(current_group + aggregate_accumulators)";
        }
    }
    if (tf_ir_is_spillable_set(node) && node_bool_arg_true(node, "sorted")) {
        node->caps |= TF_CAP_STREAMING | TF_CAP_BOUNDED_MEMORY | TF_CAP_DETERMINISTIC;
        if (node->caps & (TF_CAP_FS | TF_CAP_NET)) node->caps &= ~TF_CAP_BROWSER_SAFE;
        else node->caps |= TF_CAP_BROWSER_SAFE;
        node->memory_class = TF_MEM_BOUNDED_STATE;
        node->emit_class = strcmp(node->op, "union") == 0 ? TF_EMIT_MIXED : TF_EMIT_PER_BATCH;
        node->schema_class = TF_SCHEMA_STABLE;
        node->state_estimate = strcmp(node->op, "union") == 0
            ? "O(previous_left_key + current_file_key)"
            : ((strcmp(node->op, "intersect-all") == 0 || strcmp(node->op, "setdiff-all") == 0)
                ? "O(current_lookup_run + current_left_run)"
                : "O(previous_left_key + current_lookup_key)");
    }
    if (tf_ir_is_spillable_join(node) && node_bool_arg_true(node, "sorted") &&
        !node_string_arg_nonempty(node, "spill_dir")) {
        int filtering = node_op_is_filtering_join(node);
        node->caps |= TF_CAP_STREAMING | TF_CAP_BOUNDED_MEMORY | TF_CAP_DETERMINISTIC;
        if (node->caps & (TF_CAP_FS | TF_CAP_NET)) node->caps &= ~TF_CAP_BROWSER_SAFE;
        else node->caps |= TF_CAP_BROWSER_SAFE;
        node->memory_class = TF_MEM_BOUNDED_STATE;
        node->emit_class = TF_EMIT_PER_BATCH;
        node->schema_class = filtering ? TF_SCHEMA_STABLE : TF_SCHEMA_DATA_DEPENDENT;
        node->state_estimate = filtering
            ? "O(current_lookup_run)"
            : "O(current_lookup_run + max_matches_per_row)";
    }
    if (tf_ir_is_spillable_join(node) && node_string_arg_nonempty(node, "spill_dir")) {
        int filtering = node_op_is_filtering_join(node);
        node->caps |= TF_CAP_STREAMING | TF_CAP_BOUNDED_MEMORY | TF_CAP_FS | TF_CAP_DETERMINISTIC;
        node->caps &= ~TF_CAP_BROWSER_SAFE;
        node->memory_class = TF_MEM_EXTERNAL;
        node->emit_class = TF_EMIT_ON_FLUSH;
        node->schema_class = filtering ? TF_SCHEMA_STABLE : TF_SCHEMA_DATA_DEPENDENT;
        node->state_estimate = filtering
            ? "O(spill_run_rows * columns) RAM + O(left_rows + lookup_keys) spill"
            : "O(spill_run_rows * columns + max_matches_per_row) RAM + O(left_rows + lookup_rows + output_rows) spill";
    }

    if (strcmp(node->op, "assert") == 0 && node_string_arg_nonempty(node, "aggregate")) {
        node->memory_class = TF_MEM_BOUNDED_STATE;
        node->emit_class = TF_EMIT_MIXED;
        node->schema_class = TF_SCHEMA_STABLE;
        node->state_estimate = "O(1) aggregate counters";
    }
    if (tf_ir_is_spillable_set(node) && node_string_arg_nonempty(node, "spill_dir")) {
        node->caps |= TF_CAP_STREAMING | TF_CAP_BOUNDED_MEMORY | TF_CAP_FS | TF_CAP_DETERMINISTIC;
        node->caps &= ~TF_CAP_BROWSER_SAFE;
        node->memory_class = TF_MEM_EXTERNAL;
        node->emit_class = TF_EMIT_ON_FLUSH;
        node->schema_class = TF_SCHEMA_STABLE;
        node->state_estimate = strcmp(node->op, "union") == 0
            ? "O(spill_run_rows * columns) RAM + O(left_rows + file_rows) spill"
            : ((strcmp(node->op, "intersect-all") == 0 || strcmp(node->op, "setdiff-all") == 0)
                ? "O(spill_run_rows * columns) RAM + O(left_rows + lookup_rows) spill"
                : "O(spill_run_rows * columns) RAM + O(left_rows + lookup_keys) spill");
    }
}

static int valid_flatten_field(const cJSON *field) {
    if (cJSON_IsString(field)) {
        const char *path = field->valuestring;
        const char *name = strchr(path, ':');
        if (!name || name == path || !name[1] || name[1] == ':') return 0;
        const char *type = strchr(name + 1, ':');
        return !type || tf_json_output_type(type + 1) != TF_TYPE_NULL;
    }
    const char *path = cJSON_GetStringValue(cJSON_GetObjectItemCaseSensitive(field, "path"));
    const char *name = cJSON_GetStringValue(cJSON_GetObjectItemCaseSensitive(field, "name"));
    if (!name) name = cJSON_GetStringValue(cJSON_GetObjectItemCaseSensitive(field, "result"));
    return path && *path && name && *name && tf_json_field_type(field) != TF_TYPE_NULL;
}

static const char *check_operator_options(const char *op, const cJSON *args) {
    if (!strcmp(op, "pivot")) {
        if (tf_pivot_agg(args) == PIVOT_INVALID)
            return "pivot: agg must be first, sum, count, avg, mean, min, or max";
        const cJSON *cats = cJSON_GetObjectItemCaseSensitive(args, "categories");
        if (cats && (!cJSON_IsArray(cats) || !cats->child))
            return "pivot: categories must be a non-empty array";
        const cJSON *item;
        cJSON_ArrayForEach(item, cats)
            if (!cJSON_IsString(item) || !*item->valuestring)
                return "pivot: categories must be non-empty strings";
    } else if (!strcmp(op, "datetime")) {
        datetime_options options;
        return tf_datetime_options(args, &options);
    } else if (!strcmp(op, "json-extract")) {
        if (tf_json_field_type(args) == TF_TYPE_NULL)
            return "json-extract: type must be string, int, float, or bool";
    } else if (!strcmp(op, "json-flatten")) {
        const cJSON *fields = cJSON_GetObjectItemCaseSensitive(args, "fields");
        if (!cJSON_IsArray(fields) || !fields->child)
            return "json-flatten: fields must be a non-empty array";
        const cJSON *field;
        cJSON_ArrayForEach(field, fields)
            if (!valid_flatten_field(field))
                return "json-flatten: expected path, name and optional string, int, float, or bool type";
    } else if (!strcmp(op, "codec.csv.decode")) {
        const cJSON *mode = cJSON_GetObjectItemCaseSensitive(args, "mode");
        csv_decode_mode parsed;
        if (mode && (!cJSON_IsString(mode) || !parse_csv_mode(mode->valuestring, &parsed)))
            return "csv: mode must be permissive, repair, or strict";
        const cJSON *policy = cJSON_GetObjectItemCaseSensitive(args, "type_errors");
        if (policy && !valid_csv_type_errors(cJSON_GetStringValue(policy)))
            return "csv: type_errors must be error or null";
    } else if (!strcmp(op, "codec.jsonl.decode")) {
        const cJSON *policy = cJSON_GetObjectItemCaseSensitive(args, "on_error");
        jsonl_error_action parsed;
        if (policy && (!cJSON_IsString(policy) || !parse_jsonl_error_action(policy->valuestring, &parsed)))
            return "jsonl: on_error must be skip, fail, warn, or quarantine";
    }
    return NULL;
}

static int check_expression(const char *op, const cJSON *item, char *error, size_t size) {
    if (!item) return TF_OK;
    tf_expr *expr = tf_expr_parse(cJSON_GetStringValue(item));
    if (!expr) {
        snprintf(error, size, "%s: %s", op, tf_last_error());
        return TF_ERROR;
    }
    tf_expr_free(expr);
    return TF_OK;
}

/* Also used before CLI inference, when the input codec may still be unknown. */
int tf_ir_check_options(const char *op, const cJSON *args, char *error, size_t size) {
    if (!strcmp(op, "filter") || !strcmp(op, "validate") || !strcmp(op, "assert") ||
        !strcmp(op, "quarantine") || !strcmp(op, "tee")) {
        const cJSON *expr = cJSON_GetObjectItemCaseSensitive(args, "expr");
        if (check_expression(op, expr, error, size) != TF_OK) return TF_ERROR;
    }
    if (!strcmp(op, "derive") || !strcmp(op, "validate")) {
        const char *key = !strcmp(op, "derive") ? "columns" : "rules";
        const cJSON *items = cJSON_GetObjectItemCaseSensitive(args, key);
        const cJSON *item;
        cJSON_ArrayForEach(item, items) {
            const cJSON *expr = cJSON_IsString(item) ? item : cJSON_GetObjectItemCaseSensitive(item, "expr");
            if (check_expression(op, expr, error, size) != TF_OK) return TF_ERROR;
        }
    }
    if (!strcmp(op, "stats") || !strcmp(op, "scan")) {
        size_t limit;
        if (tf_stats_exact_limit(args, &limit) < 0) {
            snprintf(error, size, "%s: %s", op, tf_last_error());
            return TF_ERROR;
        }
        const cJSON *stats = cJSON_GetObjectItemCaseSensitive(args, "stats");
        if (stats && (!cJSON_IsArray(stats) || !stats->child)) {
            snprintf(error, size, "%s requires a nonempty statistics list", op);
            return TF_ERROR;
        }
        const cJSON *item;
        cJSON_ArrayForEach(item, stats) {
            if (!cJSON_IsString(item) || !tf_stats_name_valid(item->valuestring)) {
                snprintf(error, size, "unknown statistic '%s'", cJSON_IsString(item) ? item->valuestring : "");
                return TF_ERROR;
            }
        }
    }
    const int cast = !strcmp(op, "cast");
    const int replace = !strcmp(op, "replace");
    if (strncmp(op, "codec.", 6) && !cast && !replace && strcmp(op, "pivot") &&
        strcmp(op, "datetime") && strcmp(op, "json-extract") && strcmp(op, "json-flatten") &&
        strcmp(op, "stats") && strcmp(op, "scan")) return TF_OK;
    if (args && !cJSON_IsObject(args)) {
        snprintf(error, size, "%s arguments must be an object", op);
        return TF_ERROR;
    }
    if (cast && tf_cast_check_options(args, error, size) != TF_OK) return TF_ERROR;
    const char *detail = check_operator_options(op, args);
    if (detail) {
        snprintf(error, size, "%s", detail);
        return TF_ERROR;
    }
    const tf_op_entry *entry = tf_op_registry_find(op);
    if (!entry) return TF_OK;  /* Unknown ops have their own diagnostic. */
    const cJSON *arg;
    cJSON_ArrayForEach(arg, args) {
        const char *key = arg->string;
        if (!key) {
            snprintf(error, size, "%s arguments must be an object", op);
            return TF_ERROR;
        }
        if (cJSON_GetObjectItemCaseSensitive(args, key) != arg) {
            snprintf(error, size, "%s: duplicate option '%s'", op, key);
            return TF_ERROR;
        }
        /* Normalize accepted aliases before checking their declared types. */
        static const struct { const char *alias, *key; } aliases[] = {
            {"maxColumns", "max_columns"}, {"skipRepeatedHeader", "skip_repeated_header"},
            {"trimWs", "trim_ws"}, {"skipEmptyRows", "skip_empty_rows"}, {"skipRows", "skip_rows"},
            {"maxRows", "max_rows"}, {"nMax", "n_max"}, {"auditLimit", "audit_limit"},
            {"auditColumns", "audit_columns"}, {"auditHashColumns", "audit_hash_columns"},
            {"auditIncludeRow", "audit_include_row"}, {"auditMaxBytes", "audit_max_bytes"},
            {"auditMaxCellBytes", "audit_max_cell_bytes"}, {"auditRedact", "audit_redact"}
        };
        if (cast && tf_cast_policy_key(key)) key = "on_error";
        if (!strcmp(op, "codec.csv.decode") || cast || replace) {
            for (size_t j = 0; j < sizeof(aliases) / sizeof(*aliases); j++)
                if (!strcmp(key, aliases[j].alias)) { key = aliases[j].key; break; }
        }
        size_t i = 0;
        while (i < entry->n_args && strcmp(entry->args[i].name, key)) i++;
        if (i == entry->n_args) {
            snprintf(error, size, "%s: unknown option '%s'", op, key);
            return TF_ERROR;
        }
        if (!strcmp(entry->args[i].type, "bool") && !cJSON_IsBool(arg)) {
            snprintf(error, size, "%s: %s must be boolean", op, key);
            return TF_ERROR;
        }
        if (!strcmp(entry->args[i].type, "string") && !cJSON_IsString(arg)) {
            snprintf(error, size, "%s: %s must be a string", op, key);
            return TF_ERROR;
        }
        if (!strcmp(key, "delimiter") && (!cJSON_IsString(arg) || strlen(arg->valuestring) != 1)) {
            snprintf(error, size, "%s: delimiter must be one byte", op);
            return TF_ERROR;
        }
    }
    return TF_OK;
}

static int tf_ir_validate_impl(tf_ir_plan *plan, const tf_host_policy *policy) {
    plan->validated = false;
    free(plan->error);
    plan->error = NULL;

    /* 1. At least one node */
    if (plan->n_nodes == 0) {
        set_plan_error(plan, "plan has no steps");
        return TF_ERROR;
    }

    bool has_decoder = false;
    bool has_encoder = false;

    for (size_t i = 0; i < plan->n_nodes; i++) {
        tf_ir_node *node = &plan->nodes[i];

        /* 4. Op must exist in registry */
        const tf_op_entry *entry = tf_op_registry_find(node->op);
        if (!entry) {
            set_plan_errorf(plan, "unknown op: '%s'", node->op);
            return TF_ERROR;
        }

        /* Populate execution contract metadata from registry. */
        node->caps = entry->caps;
        node->memory_class = entry->memory_class;
        node->emit_class = entry->emit_class;
        node->schema_class = entry->schema_class;
        node->state_estimate = entry->state_estimate ? entry->state_estimate : "unknown";
        apply_dynamic_contract(node);

        /* Check decoder/encoder placement */
        if (entry->kind == TF_OP_DECODER) {
            if (has_decoder) {
                set_plan_error(plan, "multiple decoders not supported");
                return TF_ERROR;
            }
            /* 2. Decoder must be the first node */
            if (i != 0) {
                set_plan_errorf(plan, "decoder '%s' must be the first step", node->op);
                return TF_ERROR;
            }
            has_decoder = true;
        } else if (entry->kind == TF_OP_ENCODER) {
            if (has_encoder) {
                set_plan_error(plan, "multiple encoders not supported");
                return TF_ERROR;
            }
            /* 3. Encoder must be the last node */
            if (i != plan->n_nodes - 1) {
                set_plan_errorf(plan, "encoder '%s' must be the last step", node->op);
                return TF_ERROR;
            }
            has_encoder = true;
        } else {
            /* Transform must not be first or last if we expect decoder/encoder */
        }

        char detail[256];
        if (tf_ir_check_options(node->op, node->args, detail, sizeof(detail)) != TF_OK) {
            set_plan_error(plan, detail);
            return TF_ERROR;
        }
        if (!strcmp(node->op, "codec.view.encode")) {
            size_t rows, width, batch;
            if (i != 1 || !has_decoder ||
                tf_json_get_size_arg(node->args, "rows", 1, TF_VIEW_MAX_ROWS, &rows, "view") != 1 ||
                tf_json_get_size_arg(node->args, "width", TF_VIEW_MIN_WIDTH, TF_VIEW_MAX_WIDTH, &width, "view") != 1 ||
                tf_json_get_size_arg(plan->nodes[0].args, "batch_size", 1, TF_VIEW_MAX_ROWS, &batch, "view") != 1 ||
                rows != batch || cJSON_GetObjectItemCaseSensitive(plan->nodes[0].args, "max_batch_bytes")) {
                set_plan_error(plan, "view requires a single decoder batch matching its row limit and a valid width");
                return TF_ERROR;
            }
        }
        /* 5. Required args present */
        for (size_t a = 0; a < entry->n_args; a++) {
            if (!entry->args[a].required) continue;
            cJSON *val = cJSON_GetObjectItemCaseSensitive(node->args,
                                                          entry->args[a].name);
            if (!val) {
                char buf[256];
                snprintf(buf, sizeof(buf), "op '%s' missing required arg '%s'",
                         node->op, entry->args[a].name);
                set_plan_error(plan, buf);
                return TF_ERROR;
            }
        }
        if (strcmp(node->op, "validate") == 0) {
            cJSON *expr = cJSON_GetObjectItemCaseSensitive(node->args, "expr");
            cJSON *rules = cJSON_GetObjectItemCaseSensitive(node->args, "rules");
            cJSON *rules_file = cJSON_GetObjectItemCaseSensitive(node->args, "rules_file");
            if (!rules_file) rules_file = cJSON_GetObjectItemCaseSensitive(node->args, "rulesFile");
            if (!expr && !rules && !rules_file) {
                set_plan_error(plan, "op 'validate' requires expr, rules, or rules_file");
                return TF_ERROR;
            }
        }
        if (strcmp(node->op, "assert") == 0) {
            cJSON *expr = cJSON_GetObjectItemCaseSensitive(node->args, "expr");
            cJSON *agg = cJSON_GetObjectItemCaseSensitive(node->args, "aggregate");
            if (!agg) agg = cJSON_GetObjectItemCaseSensitive(node->args, "agg");
            if (!expr && !agg) {
                set_plan_error(plan, "op 'assert' requires expr or aggregate");
                return TF_ERROR;
            }
        }
        if (tf_ir_is_spillable_join(node) && !node_op_is_filtering_join(node) &&
            (node_bool_arg_true(node, "sorted") || node_string_arg_nonempty(node, "spill_dir")) &&
            !node_number_arg_positive(node, "max_matches_per_row")) {
            set_plan_error(plan,
                           "op 'join' sorted=true or spill_dir for inner/left joins requires max_matches_per_row");
            return TF_ERROR;
        }
        if (enforce_host_policy(plan, node, policy) != TF_OK) {
            return TF_ERROR;
        }
    }

    if (!has_decoder) {
        set_plan_error(plan, "plan has no decoder (need a codec.*.decode step)");
        return TF_ERROR;
    }
    if (!has_encoder) {
        set_plan_error(plan, "plan has no encoder (need a codec.*.encode step)");
        return TF_ERROR;
    }

    /* Compute plan-level caps (intersection of all node caps) */
    plan->plan_caps = ~(uint32_t)0;
    for (size_t i = 0; i < plan->n_nodes; i++) {
        plan->plan_caps &= plan->nodes[i].caps;
    }

    plan->validated = true;
    return TF_OK;
}


int tf_ir_validate_with_host_policy(tf_ir_plan *plan, const tf_host_policy *policy) {
    if (!plan) return TF_ERROR;
    return tf_ir_validate_impl(plan, policy);
}

int tf_ir_validate(tf_ir_plan *plan) {
    return tf_ir_validate_with_host_policy(plan, NULL);
}
