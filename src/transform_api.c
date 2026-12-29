#define _POSIX_C_SOURCE 200809L
#include "transform_internal.h"
#include "utf8.h"

#include <float.h>
#include <limits.h>
#include <stdlib.h>
#include <string.h>

_Static_assert(sizeof(tf_transform_limits_v1) == 184,
               "tf_transform_limits_v1 ABI drift");
#if SIZE_MAX > UINT32_MAX
_Static_assert(sizeof(tf_transform_runtime_v1) == 64,
               "tf_transform_runtime_v1 LP64 ABI drift");
_Static_assert(sizeof(tf_field_view_v1) == 48, "field view LP64 ABI drift");
_Static_assert(sizeof(tf_schema_view_v1) == 32, "schema view LP64 ABI drift");
_Static_assert(sizeof(tf_column_view_v1) == 64, "column view LP64 ABI drift");
_Static_assert(sizeof(tf_table_view_v1) == 40, "table view LP64 ABI drift");
_Static_assert(sizeof(tf_owned_dense_v1) == 48, "dense view LP64 ABI drift");
#else
_Static_assert(sizeof(tf_transform_runtime_v1) == 40,
               "tf_transform_runtime_v1 ILP32 ABI drift");
_Static_assert(sizeof(tf_field_view_v1) == 32, "field view ILP32 ABI drift");
_Static_assert(sizeof(tf_schema_view_v1) == 20, "schema view ILP32 ABI drift");
_Static_assert(sizeof(tf_column_view_v1) == 36, "column view ILP32 ABI drift");
_Static_assert(sizeof(tf_table_view_v1) == 24, "table view ILP32 ABI drift");
_Static_assert(sizeof(tf_owned_dense_v1) == 32, "dense view ILP32 ABI drift");
#endif

static char *duplicate_bytes(const uint8_t *data, size_t len) {
    char *copy;
    if (!data || len == 0 || len == SIZE_MAX) return NULL;
    copy = (char *)malloc(len + 1);
    if (!copy) return NULL;
    memcpy(copy, data, len);
    copy[len] = '\0';
    return copy;
}

static int valid_utf8_common(
    const uint8_t *data, size_t len,
    const tf_transform_runtime_copy *runtime,
    tf_transform_error **error) {
    size_t i = 0;
    size_t since_poll = 0;
    if (runtime && tf_transform_poll_cancel(runtime, error) != TF_TRANSFORM_OK)
        return -1;
    while (i < len) {
        size_t width = tf_utf8_scalar_bytes(data + i, len - i);
        if (!width) return 0;
        i += width;
        since_poll += width;
        if (since_poll >= TF_TRANSFORM_CANCEL_BYTES_V1) {
            if (runtime
                && tf_transform_poll_cancel(runtime, error) != TF_TRANSFORM_OK)
                return -1;
            since_poll = 0;
        }
    }
    if (runtime && tf_transform_poll_cancel(runtime, error) != TF_TRANSFORM_OK)
        return -1;
    return 1;
}

int tf_transform_valid_utf8(const uint8_t *data, size_t len) {
    return valid_utf8_common(data, len, NULL, NULL) == 1;
}

void tf_transform_clear_error(tf_transform_error **error) {
    if (!error) return;
    tf_transform_error_destroy(error);
}

tf_transform_code tf_transform_set_error(
    tf_transform_error **error, tf_transform_code code, const char *message) {
    tf_transform_error *created;
    size_t len;
    if (!error) return code;
    tf_transform_clear_error(error);
    created = (tf_transform_error *)calloc(1, sizeof(*created));
    if (!created) return code;
    created->code = code;
    if (!message) message = "prepared-transform error";
    len = strlen(message);
    created->message = duplicate_bytes((const uint8_t *)message, len);
    if (!created->message) {
        free(created);
        return code;
    }
    created->message_len = len;
    *error = created;
    return code;
}

void tf_transform_error_destroy(tf_transform_error **error) {
    if (!error || !*error) return;
    free((*error)->message);
    free(*error);
    *error = NULL;
}

tf_transform_code tf_transform_error_get_code(const tf_transform_error *error) {
    return error ? error->code : TF_TRANSFORM_INVALID_ARGUMENT;
}

const uint8_t *tf_transform_error_message(
    const tf_transform_error *error, size_t *len) {
    if (len) *len = error ? error->message_len : 0;
    return error ? (const uint8_t *)error->message : NULL;
}

tf_transform_code tf_transform_limits_init_safe_v1(
    tf_transform_limits_v1 *out, size_t out_size) {
    tf_transform_limits_v1 value;
    if (!out || out_size < sizeof(value)) return TF_TRANSFORM_INVALID_ARGUMENT;
    memset(&value, 0, sizeof(value));
    value.abi_version = 1;
    value.struct_size = (uint32_t)sizeof(value);
    value.max_recipe_bytes = UINT64_C(1048576);
    value.max_plan_bytes = UINT64_C(67108864);
    value.max_json_depth = UINT64_C(64);
    value.max_object_keys = UINT64_C(65536);
    value.max_steps = UINT64_C(256);
    value.max_input_columns = UINT64_C(65536);
    value.max_output_columns = UINT64_C(65536);
    value.max_categories_per_column = UINT64_C(65536);
    value.max_total_categories = UINT64_C(1048576);
    value.max_string_bytes = UINT64_C(1048576);
    value.max_decoded_string_bytes = UINT64_C(67108864);
    value.max_analyzer_rows = UINT64_C(4294967295);
    value.max_analyzer_input_bytes = UINT64_C(68719476736);
    value.max_resident_state_bytes = UINT64_C(536870912);
    value.max_spill_bytes = UINT64_C(68719476736);
    value.max_apply_rows = UINT64_C(4294967295);
    value.max_apply_input_bytes = UINT64_C(68719476736);
    value.max_output_elements_per_call = UINT64_C(134217728);
    value.max_allocation_bytes = UINT64_C(1073741824);
    value.max_allocations_per_session = UINT64_C(1000000);
    value.max_live_handles = UINT64_C(65535);
    value.max_retired_handle_slots = UINT64_C(65535);
    memcpy(out, &value, sizeof(value));
    return TF_TRANSFORM_OK;
}

static int limits_all_nonzero(const tf_transform_limits_v1 *value) {
    uint64_t fields[22];
    memcpy(fields, (const uint8_t *)value + 8, sizeof(fields));
    for (size_t i = 0; i < sizeof(fields) / sizeof(fields[0]); ++i) {
        if (fields[i] == 0) return 0;
    }
    return 1;
}

tf_transform_code tf_transform_copy_limits(
    const tf_transform_limits_v1 *source, tf_transform_limits_v1 *out,
    tf_transform_error **error) {
    if (!out) return tf_transform_set_error(
        error, TF_TRANSFORM_INVALID_ARGUMENT, "limits output is null");
    if (!source) {
        if (tf_transform_limits_init_safe_v1(out, sizeof(*out)) != TF_TRANSFORM_OK)
            return tf_transform_set_error(
                error, TF_TRANSFORM_INTERNAL, "safe limits initialization failed");
        return TF_TRANSFORM_OK;
    }
    if (source->abi_version != 1 || source->struct_size != sizeof(*source)
        || !limits_all_nonzero(source))
        return tf_transform_set_error(
            error, TF_TRANSFORM_INVALID_ARGUMENT, "invalid transform limits V1");
    memcpy(out, source, sizeof(*out));
    return TF_TRANSFORM_OK;
}

tf_transform_code tf_transform_copy_runtime(
    const tf_transform_runtime_v1 *source, tf_transform_runtime_copy *out,
    tf_transform_error **error) {
    tf_transform_code code;
    if (!out) return tf_transform_set_error(
        error, TF_TRANSFORM_INVALID_ARGUMENT, "runtime output is null");
    memset(out, 0, sizeof(*out));
    if (!source) return tf_transform_copy_limits(NULL, &out->limits, error);
    if (source->abi_version != 1 || source->struct_size != sizeof(*source)
        || source->flags != 0 || source->reserved != 0)
        return tf_transform_set_error(
            error, TF_TRANSFORM_INVALID_ARGUMENT, "invalid transform runtime V1");
    if ((source->spill_dir_bytes != 0 && !source->spill_dir_utf8)
        || (source->spill_dir_bytes == 0 && source->spill_dir_utf8))
        return tf_transform_set_error(
            error, TF_TRANSFORM_INVALID_ARGUMENT, "invalid spill directory span");
    if (source->host_policy || source->spill_dir_bytes != 0)
        return tf_transform_set_error(
            error, TF_TRANSFORM_UNSUPPORTED_RUNTIME,
            "prepared transforms do not implement host policy or spill storage");
    code = tf_transform_copy_limits(source->limits, &out->limits, error);
    if (code != TF_TRANSFORM_OK) return code;
    out->cancel = source->cancel;
    out->cancel_user = source->cancel_user;
    return TF_TRANSFORM_OK;
}

tf_transform_code tf_transform_poll_cancel(
    const tf_transform_runtime_copy *runtime, tf_transform_error **error) {
    if (runtime && runtime->cancel && runtime->cancel(runtime->cancel_user))
        return tf_transform_set_error(
            error, TF_TRANSFORM_CANCELLED, "prepared transform cancelled");
    if (runtime && runtime->fp_guard_active)
        return tf_transform_check_runtime_fp(error);
    return TF_TRANSFORM_OK;
}

tf_transform_code tf_transform_copy_bytes_runtime(
    void *destination, const void *source, size_t len,
    const tf_transform_runtime_copy *runtime,
    tf_transform_error **error) {
    size_t offset = 0;
    if (len != 0 && (!destination || !source))
        return tf_transform_set_error(
            error, TF_TRANSFORM_INVALID_ARGUMENT,
            "runtime byte copy span is null");
    while (offset < len) {
        size_t chunk = len - offset;
        tf_transform_code code;
        if (chunk > TF_TRANSFORM_CANCEL_BYTES_V1)
            chunk = TF_TRANSFORM_CANCEL_BYTES_V1;
        code = tf_transform_poll_cancel(runtime, error);
        if (code != TF_TRANSFORM_OK) return code;
        memcpy((uint8_t *)destination + offset,
               (const uint8_t *)source + offset, chunk);
        offset += chunk;
    }
    return tf_transform_poll_cancel(runtime, error);
}

tf_transform_code tf_transform_compare_bytes_runtime(
    const void *left, size_t left_len,
    const void *right, size_t right_len,
    const tf_transform_runtime_copy *runtime,
    int *comparison, tf_transform_error **error) {
    size_t common;
    size_t offset = 0;
    if (!comparison || (left_len != 0 && !left)
        || (right_len != 0 && !right))
        return tf_transform_set_error(
            error, TF_TRANSFORM_INVALID_ARGUMENT,
            "runtime byte comparison span is null");
    common = left_len < right_len ? left_len : right_len;
    while (offset < common) {
        size_t chunk = common - offset;
        int compared;
        tf_transform_code code;
        if (chunk > TF_TRANSFORM_CANCEL_BYTES_V1)
            chunk = TF_TRANSFORM_CANCEL_BYTES_V1;
        code = tf_transform_poll_cancel(runtime, error);
        if (code != TF_TRANSFORM_OK) return code;
        compared = memcmp(
            (const uint8_t *)left + offset,
            (const uint8_t *)right + offset, chunk);
        if (compared != 0) {
            *comparison = compared < 0 ? -1 : 1;
            return TF_TRANSFORM_OK;
        }
        offset += chunk;
    }
    *comparison = left_len < right_len ? -1 : (left_len > right_len ? 1 : 0);
    return tf_transform_poll_cancel(runtime, error);
}

void tf_transform_resource_ledger_init(
    tf_transform_resource_ledger *ledger,
    const tf_transform_runtime_copy *runtime) {
    if (!ledger) return;
    memset(ledger, 0, sizeof(*ledger));
    ledger->runtime = runtime;
    ledger->last_code = TF_TRANSFORM_OK;
}

tf_transform_code tf_transform_resource_reserve(
    tf_transform_resource_ledger *ledger, uint64_t bytes,
    tf_transform_error **error) {
    const tf_transform_limits_v1 *limits;
    tf_transform_code code;
    uint64_t resident;
    if (!ledger || !ledger->runtime) {
        tf_transform_code invalid = tf_transform_set_error(
            error, TF_TRANSFORM_INVALID_ARGUMENT,
            "resource ledger is not initialized");
        if (ledger) ledger->last_code = invalid;
        return invalid;
    }
    limits = &ledger->runtime->limits;
    if (bytes > limits->max_allocation_bytes
        || ledger->allocation_count == UINT64_MAX
        || ledger->allocation_count + 1 > limits->max_allocations_per_session
        || bytes > UINT64_MAX - ledger->resident_bytes
        || ledger->resident_bytes + bytes > limits->max_resident_state_bytes)
    {
        ledger->last_code = tf_transform_set_error(
            error, TF_TRANSFORM_RESOURCE_LIMIT,
            "prepared-transform allocation exceeds resource limits");
        return ledger->last_code;
    }
    code = tf_transform_poll_cancel(ledger->runtime, error);
    if (code != TF_TRANSFORM_OK) {
        ledger->last_code = code;
        return code;
    }
    resident = ledger->resident_bytes + bytes;
    ++ledger->allocation_count;
    ledger->resident_bytes = resident;
    if (resident > ledger->peak_resident_bytes)
        ledger->peak_resident_bytes = resident;
    ledger->last_code = TF_TRANSFORM_OK;
    return TF_TRANSFORM_OK;
}

tf_transform_code tf_transform_resource_charge_batch(
    tf_transform_resource_ledger *ledger, uint64_t allocations,
    uint64_t resident_bytes, uint64_t peak_bytes,
    tf_transform_error **error) {
    const tf_transform_limits_v1 *limits;
    tf_transform_code code;
    uint64_t peak;
    if (!ledger || !ledger->runtime || peak_bytes < resident_bytes) {
        tf_transform_code invalid = tf_transform_set_error(
            error, TF_TRANSFORM_INVALID_ARGUMENT,
            "resource batch metric is invalid");
        if (ledger) ledger->last_code = invalid;
        return invalid;
    }
    limits = &ledger->runtime->limits;
    if (allocations > UINT64_MAX - ledger->allocation_count
        || ledger->allocation_count + allocations
            > limits->max_allocations_per_session
        || resident_bytes > UINT64_MAX - ledger->resident_bytes
        || peak_bytes > UINT64_MAX - ledger->resident_bytes
        || ledger->resident_bytes + peak_bytes
            > limits->max_resident_state_bytes)
    {
        ledger->last_code = tf_transform_set_error(
            error, TF_TRANSFORM_RESOURCE_LIMIT,
            "prepared-transform allocation batch exceeds resource limits");
        return ledger->last_code;
    }
    code = tf_transform_poll_cancel(ledger->runtime, error);
    if (code != TF_TRANSFORM_OK) {
        ledger->last_code = code;
        return code;
    }
    peak = ledger->resident_bytes + peak_bytes;
    ledger->allocation_count += allocations;
    ledger->resident_bytes += resident_bytes;
    if (peak > ledger->peak_resident_bytes)
        ledger->peak_resident_bytes = peak;
    ledger->last_code = TF_TRANSFORM_OK;
    return TF_TRANSFORM_OK;
}

void tf_transform_resource_release(
    tf_transform_resource_ledger *ledger, uint64_t bytes) {
    if (!ledger) return;
    if (bytes <= ledger->resident_bytes) ledger->resident_bytes -= bytes;
}

void *tf_transform_resource_malloc(
    tf_transform_resource_ledger *ledger, size_t bytes,
    tf_transform_error **error) {
    void *result;
    tf_transform_code code = tf_transform_resource_reserve(
        ledger, (uint64_t)bytes, error);
    if (code != TF_TRANSFORM_OK) return NULL;
    result = malloc(bytes);
    if (!result) {
        tf_transform_resource_release(ledger, (uint64_t)bytes);
        ledger->last_code = tf_transform_set_error(
            error, TF_TRANSFORM_ALLOCATION,
            "prepared-transform allocation failed");
    }
    return result;
}

void *tf_transform_resource_calloc(
    tf_transform_resource_ledger *ledger, size_t count, size_t size,
    tf_transform_error **error) {
    void *result;
    size_t bytes;
    if (size != 0 && count > SIZE_MAX / size) {
        if (ledger) ledger->last_code = tf_transform_set_error(
            error, TF_TRANSFORM_RESOURCE_LIMIT,
            "prepared-transform allocation size overflows");
        return NULL;
    }
    bytes = count * size;
    result = tf_transform_resource_malloc(ledger, bytes, error);
    if (result) memset(result, 0, bytes);
    return result;
}

void tf_transform_recipe_retain(tf_transform_recipe *recipe) {
    if (recipe) (void)atomic_fetch_add_explicit(
        &recipe->refcount, 1u, memory_order_relaxed);
}

void tf_transform_recipe_release(tf_transform_recipe *recipe) {
    if (!recipe) return;
    if (atomic_fetch_sub_explicit(&recipe->refcount, 1u, memory_order_acq_rel) != 1u)
        return;
    if (recipe->columns) {
        for (size_t i = 0; i < recipe->column_count; ++i) {
            free(recipe->columns[i].source_id);
            free(recipe->columns[i].categorical_fixed);
        }
    }
    free(recipe->columns);
    free(recipe);
}

void tf_transform_recipe_destroy(tf_transform_recipe **recipe) {
    if (!recipe || !*recipe) return;
    tf_transform_recipe_release(*recipe);
    *recipe = NULL;
}

void tf_transform_schema_clear(tf_transform_schema *schema) {
    if (!schema) return;
    for (size_t i = 0; i < schema->field_count; ++i) {
        free(schema->fields[i].id);
        free(schema->fields[i].name);
        free(schema->fields[i].source_id);
        free(schema->fields[i].category_text);
    }
    free(schema->fields);
    memset(schema, 0, sizeof(*schema));
}

static int span_equal(const char *left, size_t left_len,
                      const uint8_t *right, size_t right_len) {
    return left_len == right_len && memcmp(left, right, left_len) == 0;
}

static tf_transform_code poll_runtime_iteration(
    const tf_transform_runtime_copy *runtime, size_t iteration,
    tf_transform_error **error) {
    if (!runtime || iteration % TF_TRANSFORM_CANCEL_ITERS_V1 != 0)
        return TF_TRANSFORM_OK;
    return tf_transform_poll_cancel(runtime, error);
}

static tf_transform_code schema_field_compare_runtime(
    const tf_transform_schema_field_owned *left,
    const tf_transform_schema_field_owned *right, int by_name,
    const tf_transform_runtime_copy *runtime, int *comparison,
    tf_transform_error **error) {
    const char *a = by_name ? left->name : left->id;
    const char *b = by_name ? right->name : right->id;
    size_t a_len = by_name ? left->name_len : left->id_len;
    size_t b_len = by_name ? right->name_len : right->id_len;
    return tf_transform_compare_bytes_runtime(
        a, a_len, b, b_len, runtime, comparison, error);
}

static tf_transform_code sort_schema_fields(
    tf_transform_schema_field_owned **items, size_t count, int by_name,
    const tf_transform_runtime_copy *runtime,
    tf_transform_error **error) {
    size_t start = count / 2;
    size_t end = count;
    size_t iterations = 0;
    if (runtime) {
        tf_transform_code code = tf_transform_poll_cancel(runtime, error);
        if (code != TF_TRANSFORM_OK) return code;
    }
    while (count > 1) {
        size_t root;
        tf_transform_schema_field_owned *saved;
        tf_transform_code code;
        if (start != 0) {
            --start;
            root = start;
            saved = items[root];
        } else {
            --end;
            if (end == 0) break;
            saved = items[end];
            items[end] = items[0];
            root = 0;
        }
        while (end > 1 && root <= (end - 2) / 2) {
            size_t child = root * 2 + 1;
            int comparison;
            if (child + 1 < end) {
                code = schema_field_compare_runtime(
                    items[child], items[child + 1], by_name,
                    runtime, &comparison, error);
                if (code != TF_TRANSFORM_OK) return code;
                if (comparison < 0) ++child;
            }
            code = poll_runtime_iteration(runtime, ++iterations, error);
            if (code != TF_TRANSFORM_OK) return code;
            code = schema_field_compare_runtime(
                saved, items[child], by_name,
                runtime, &comparison, error);
            if (code != TF_TRANSFORM_OK) return code;
            if (comparison >= 0) break;
            items[root] = items[child];
            root = child;
        }
        items[root] = saved;
    }
    return runtime ? tf_transform_poll_cancel(runtime, error) : TF_TRANSFORM_OK;
}

static tf_transform_code schema_validate_unique(
    tf_transform_schema *schema, const tf_transform_limits_v1 *limits,
    const tf_transform_runtime_copy *runtime,
    tf_transform_resource_ledger *ledger,
    tf_transform_error **error) {
    tf_transform_schema_field_owned **items;
    size_t bytes;
    tf_transform_code code;
    if (schema->field_count > SIZE_MAX / sizeof(*items))
        return tf_transform_set_error(
            error, TF_TRANSFORM_RESOURCE_LIMIT,
            "schema uniqueness index overflows");
    bytes = schema->field_count * sizeof(*items);
    if ((uint64_t)bytes > limits->max_allocation_bytes)
        return tf_transform_set_error(
            error, TF_TRANSFORM_RESOURCE_LIMIT,
            "schema uniqueness index exceeds limits");
    if (runtime) {
        code = tf_transform_poll_cancel(runtime, error);
        if (code != TF_TRANSFORM_OK) return code;
    }
    items = ledger
        ? (tf_transform_schema_field_owned **)tf_transform_resource_malloc(
            ledger, bytes, error)
        : (tf_transform_schema_field_owned **)malloc(bytes);
    if (!items) return ledger && ledger->last_code != TF_TRANSFORM_OK
        ? ledger->last_code : tf_transform_set_error(
            error, TF_TRANSFORM_ALLOCATION,
            "schema uniqueness index allocation failed");
    for (size_t i = 0; i < schema->field_count; ++i) items[i] = &schema->fields[i];
    code = sort_schema_fields(items, schema->field_count, 0, runtime, error);
    if (code == TF_TRANSFORM_OK) {
        for (size_t i = 1; i < schema->field_count; ++i) {
            int comparison;
            code = poll_runtime_iteration(runtime, i, error);
            if (code != TF_TRANSFORM_OK) break;
            code = schema_field_compare_runtime(
                items[i - 1], items[i], 0,
                runtime, &comparison, error);
            if (code != TF_TRANSFORM_OK) break;
            if (comparison == 0) {
                code = tf_transform_set_error(
                    error, TF_TRANSFORM_INVALID_ARGUMENT,
                    "schema IDs must be unique");
                break;
            }
        }
    }
    if (code == TF_TRANSFORM_OK) {
        code = sort_schema_fields(items, schema->field_count, 1, runtime, error);
    }
    if (code == TF_TRANSFORM_OK) {
        for (size_t i = 1; i < schema->field_count; ++i) {
            int comparison;
            code = poll_runtime_iteration(runtime, i, error);
            if (code != TF_TRANSFORM_OK) break;
            code = schema_field_compare_runtime(
                items[i - 1], items[i], 1,
                runtime, &comparison, error);
            if (code != TF_TRANSFORM_OK) break;
            if (comparison == 0) {
                code = tf_transform_set_error(
                    error, TF_TRANSFORM_INVALID_ARGUMENT,
                    "schema names must be unique");
                break;
            }
        }
    }
    free(items);
    if (ledger) tf_transform_resource_release(ledger, (uint64_t)bytes);
    return code;
}

static tf_transform_code schema_copy_common(
    const tf_schema_view_v1 *source, const tf_transform_limits_v1 *limits,
    const tf_transform_runtime_copy *runtime,
    tf_transform_resource_ledger *ledger,
    tf_transform_schema *out, tf_transform_error **error) {
    size_t fields_bytes;
    uint64_t resident_bytes;
    uint64_t allocation_count;
    tf_transform_schema result;
    if (!source || !limits || !out)
        return tf_transform_set_error(
            error, TF_TRANSFORM_INVALID_ARGUMENT, "schema argument is null");
    memset(&result, 0, sizeof(result));
    if (source->abi_version != 1 || source->struct_size != sizeof(*source)
        || source->column_count == 0
        || source->column_count > limits->max_input_columns
        || source->column_count > SIZE_MAX / sizeof(tf_field_view_v1))
        return tf_transform_set_error(
            error, TF_TRANSFORM_INVALID_ARGUMENT, "invalid schema V1 header");
    fields_bytes = source->column_count * sizeof(tf_field_view_v1);
    if (!source->fields || source->fields_bytes != fields_bytes
        || fields_bytes > limits->max_allocation_bytes
        || fields_bytes > limits->max_resident_state_bytes)
        return tf_transform_set_error(
            error, TF_TRANSFORM_RESOURCE_LIMIT, "schema fields exceed limits");
    resident_bytes = (uint64_t)source->column_count
        * sizeof(tf_transform_schema_field_owned);
    allocation_count = 2 + (uint64_t)source->column_count * 2;
    if ((uint64_t)source->column_count * sizeof(void *)
        > UINT64_MAX - resident_bytes)
        return tf_transform_set_error(
            error, TF_TRANSFORM_RESOURCE_LIMIT,
            "schema ownership byte count overflows");
    resident_bytes += (uint64_t)source->column_count * sizeof(void *);
    if (resident_bytes > limits->max_resident_state_bytes
        || resident_bytes > limits->max_allocation_bytes
        || allocation_count > limits->max_allocations_per_session)
        return tf_transform_set_error(
            error, TF_TRANSFORM_RESOURCE_LIMIT,
            "schema ownership exceeds allocation limits");
    if (runtime) {
        tf_transform_code code = tf_transform_poll_cancel(runtime, error);
        if (code != TF_TRANSFORM_OK) return code;
    }
    result.fields = ledger
        ? (tf_transform_schema_field_owned *)tf_transform_resource_calloc(
            ledger, source->column_count, sizeof(*result.fields), error)
        : (tf_transform_schema_field_owned *)calloc(
            source->column_count, sizeof(*result.fields));
    if (!result.fields)
        return ledger && ledger->last_code != TF_TRANSFORM_OK
            ? ledger->last_code : tf_transform_set_error(
            error, TF_TRANSFORM_ALLOCATION, "schema allocation failed");
    result.field_count = source->column_count;
    for (size_t i = 0; i < source->column_count; ++i) {
        const tf_field_view_v1 *field = &source->fields[i];
        tf_transform_code code = poll_runtime_iteration(runtime, i, error);
        int id_valid;
        int name_valid;
        if (code != TF_TRANSFORM_OK) {
            tf_transform_schema_clear(&result);
            return code;
        }
        if (field->abi_version != 1 || field->struct_size != sizeof(*field)
            || field->flags != 0
            || (field->dtype != TF_VIEW_FLOAT32 && field->dtype != TF_VIEW_FLOAT64
                && field->dtype != TF_VIEW_UTF8)
            || !field->id_utf8 || field->id_bytes == 0
            || !field->name_utf8 || field->name_bytes == 0
            || field->id_bytes > limits->max_string_bytes
            || field->name_bytes > limits->max_string_bytes) {
            tf_transform_schema_clear(&result);
            return tf_transform_set_error(
                error, TF_TRANSFORM_INVALID_ARGUMENT,
                "invalid schema field V1");
        }
        id_valid = field->id_utf8
            ? valid_utf8_common(
                field->id_utf8, field->id_bytes, runtime, error) : 0;
        if (id_valid < 0) {
            tf_transform_schema_clear(&result);
            return TF_TRANSFORM_CANCELLED;
        }
        name_valid = field->name_utf8
            ? valid_utf8_common(
                field->name_utf8, field->name_bytes, runtime, error) : 0;
        if (name_valid < 0) {
            tf_transform_schema_clear(&result);
            return TF_TRANSFORM_CANCELLED;
        }
        if (!id_valid || !name_valid) {
            tf_transform_schema_clear(&result);
            return tf_transform_set_error(
                error, TF_TRANSFORM_INVALID_ARGUMENT, "invalid schema field V1");
        }
        if ((uint64_t)field->id_bytes + 1 > UINT64_MAX - resident_bytes
            || (uint64_t)field->name_bytes + 1
                > UINT64_MAX - resident_bytes
                    - ((uint64_t)field->id_bytes + 1)) {
            tf_transform_schema_clear(&result);
            return tf_transform_set_error(
                error, TF_TRANSFORM_RESOURCE_LIMIT,
                "schema string byte count overflows");
        }
        resident_bytes += (uint64_t)field->id_bytes + 1;
        resident_bytes += (uint64_t)field->name_bytes + 1;
        if (resident_bytes > limits->max_resident_state_bytes
            || resident_bytes > limits->max_decoded_string_bytes) {
            tf_transform_schema_clear(&result);
            return tf_transform_set_error(
                error, TF_TRANSFORM_RESOURCE_LIMIT,
                "schema strings exceed resource limits");
        }
        result.fields[i].dtype = field->dtype;
        if (runtime) {
            code = tf_transform_poll_cancel(runtime, error);
            if (code != TF_TRANSFORM_OK) {
                tf_transform_schema_clear(&result);
                return code;
            }
        }
        result.fields[i].id = ledger
            ? (char *)tf_transform_resource_malloc(
                ledger, field->id_bytes + 1, error)
            : (char *)malloc(field->id_bytes + 1);
        result.fields[i].name = ledger
            ? (char *)tf_transform_resource_malloc(
                ledger, field->name_bytes + 1, error)
            : (char *)malloc(field->name_bytes + 1);
        if (!result.fields[i].id || !result.fields[i].name) {
            tf_transform_schema_clear(&result);
            return ledger && ledger->last_code != TF_TRANSFORM_OK
                ? ledger->last_code : tf_transform_set_error(
                error, TF_TRANSFORM_ALLOCATION,
                "schema string allocation failed");
        }
        code = tf_transform_copy_bytes_runtime(
            result.fields[i].id, field->id_utf8, field->id_bytes,
            runtime, error);
        if (code != TF_TRANSFORM_OK) {
            tf_transform_schema_clear(&result);
            return code;
        }
        result.fields[i].id[field->id_bytes] = '\0';
        code = tf_transform_copy_bytes_runtime(
            result.fields[i].name, field->name_utf8, field->name_bytes,
            runtime, error);
        if (code != TF_TRANSFORM_OK) {
            tf_transform_schema_clear(&result);
            return code;
        }
        result.fields[i].name[field->name_bytes] = '\0';
        result.fields[i].id_len = field->id_bytes;
        result.fields[i].name_len = field->name_bytes;
    }
    {
        tf_transform_code code = schema_validate_unique(
            &result, limits, runtime, ledger, error);
        if (code != TF_TRANSFORM_OK) {
            tf_transform_schema_clear(&result);
            return code;
        }
    }
    tf_transform_schema_clear(out);
    *out = result;
    return TF_TRANSFORM_OK;
}

tf_transform_code tf_transform_schema_copy(
    const tf_schema_view_v1 *source, const tf_transform_limits_v1 *limits,
    tf_transform_schema *out, tf_transform_error **error) {
    return schema_copy_common(source, limits, NULL, NULL, out, error);
}

tf_transform_code tf_transform_schema_copy_runtime(
    const tf_schema_view_v1 *source,
    const tf_transform_runtime_copy *runtime,
    tf_transform_schema *out, tf_transform_error **error) {
    if (!runtime) return tf_transform_set_error(
        error, TF_TRANSFORM_INVALID_ARGUMENT, "schema runtime is null");
    return schema_copy_common(
        source, &runtime->limits, runtime, NULL, out, error);
}

tf_transform_code tf_transform_schema_copy_runtime_ledger(
    const tf_schema_view_v1 *source,
    const tf_transform_runtime_copy *runtime,
    tf_transform_resource_ledger *ledger,
    tf_transform_schema *out, tf_transform_error **error) {
    if (!runtime || !ledger || ledger->runtime != runtime)
        return tf_transform_set_error(
            error, TF_TRANSFORM_INVALID_ARGUMENT,
            "schema resource ledger is invalid");
    return schema_copy_common(
        source, &runtime->limits, runtime, ledger, out, error);
}

static tf_transform_code schema_clone_common(
    const tf_transform_schema *source, tf_transform_schema *out,
    const tf_transform_runtime_copy *runtime,
    tf_transform_error **error) {
    tf_transform_schema result;
    if (!source || !out) return tf_transform_set_error(
        error, TF_TRANSFORM_INVALID_ARGUMENT, "schema clone argument is null");
    memset(&result, 0, sizeof(result));
    if (runtime) {
        tf_transform_code code = tf_transform_poll_cancel(runtime, error);
        if (code != TF_TRANSFORM_OK) return code;
    }
    result.fields = (tf_transform_schema_field_owned *)calloc(
        source->field_count, sizeof(*result.fields));
    if (!result.fields) return tf_transform_set_error(
        error, TF_TRANSFORM_ALLOCATION, "schema clone allocation failed");
    result.field_count = source->field_count;
    result.is_output = source->is_output;
    for (size_t i = 0; i < source->field_count; ++i) {
        tf_transform_code code = poll_runtime_iteration(runtime, i, error);
        if (code != TF_TRANSFORM_OK) {
            tf_transform_schema_clear(&result);
            return code;
        }
        result.fields[i].dtype = source->fields[i].dtype;
        result.fields[i].id_len = source->fields[i].id_len;
        result.fields[i].name_len = source->fields[i].name_len;
        result.fields[i].source_id_len = source->fields[i].source_id_len;
        result.fields[i].role = source->fields[i].role;
        result.fields[i].category_kind = source->fields[i].category_kind;
        result.fields[i].category_dtype = source->fields[i].category_dtype;
        result.fields[i].category_bits = source->fields[i].category_bits;
        if (source->fields[i].category_text) {
            result.fields[i].category_text = strdup(source->fields[i].category_text);
            if (!result.fields[i].category_text) {
                tf_transform_schema_clear(&result);
                return tf_transform_set_error(error, TF_TRANSFORM_ALLOCATION, "category clone failed");
            }
        }
        if (runtime) {
            code = tf_transform_poll_cancel(runtime, error);
            if (code != TF_TRANSFORM_OK) {
                tf_transform_schema_clear(&result);
                return code;
            }
        }
        result.fields[i].id = (char *)malloc(source->fields[i].id_len + 1);
        result.fields[i].name = (char *)malloc(source->fields[i].name_len + 1);
        if (source->fields[i].source_id)
            result.fields[i].source_id = (char *)malloc(
                source->fields[i].source_id_len + 1);
        if (!result.fields[i].id || !result.fields[i].name
            || (source->fields[i].source_id && !result.fields[i].source_id)) {
            tf_transform_schema_clear(&result);
            return tf_transform_set_error(
                error, TF_TRANSFORM_ALLOCATION, "schema clone string failed");
        }
        code = tf_transform_copy_bytes_runtime(
            result.fields[i].id, source->fields[i].id,
            source->fields[i].id_len, runtime, error);
        if (code != TF_TRANSFORM_OK) {
            tf_transform_schema_clear(&result);
            return code;
        }
        result.fields[i].id[source->fields[i].id_len] = '\0';
        code = tf_transform_copy_bytes_runtime(
            result.fields[i].name, source->fields[i].name,
            source->fields[i].name_len, runtime, error);
        if (code != TF_TRANSFORM_OK) {
            tf_transform_schema_clear(&result);
            return code;
        }
        result.fields[i].name[source->fields[i].name_len] = '\0';
        if (source->fields[i].source_id) {
            code = tf_transform_copy_bytes_runtime(
                result.fields[i].source_id, source->fields[i].source_id,
                source->fields[i].source_id_len, runtime, error);
            if (code != TF_TRANSFORM_OK) {
                tf_transform_schema_clear(&result);
                return code;
            }
            result.fields[i].source_id[source->fields[i].source_id_len] = '\0';
        }
    }
    tf_transform_schema_clear(out);
    *out = result;
    return TF_TRANSFORM_OK;
}

tf_transform_code tf_transform_schema_clone(
    const tf_transform_schema *source, tf_transform_schema *out,
    tf_transform_error **error) {
    return schema_clone_common(source, out, NULL, error);
}

tf_transform_code tf_transform_schema_clone_runtime(
    const tf_transform_schema *source,
    const tf_transform_runtime_copy *runtime,
    tf_transform_schema *out, tf_transform_error **error) {
    if (!runtime) return tf_transform_set_error(
        error, TF_TRANSFORM_INVALID_ARGUMENT, "schema runtime is null");
    return schema_clone_common(source, out, runtime, error);
}

static int generated_id_byte_is_plain(uint8_t byte) {
    return (byte >= (uint8_t)'A' && byte <= (uint8_t)'Z')
        || (byte >= (uint8_t)'a' && byte <= (uint8_t)'z')
        || (byte >= (uint8_t)'0' && byte <= (uint8_t)'9');
}

static tf_transform_code generated_field_length(
    const char *source, size_t source_len, const char *suffix,
    const tf_transform_runtime_copy *runtime, size_t *out,
    tf_transform_error **error) {
    size_t suffix_len = strlen(suffix);
    size_t length = 0;
    if (!source || !runtime || !out)
        return tf_transform_set_error(
            error, TF_TRANSFORM_INTERNAL,
            "generated field length arguments are invalid");
    for (size_t i = 0; i < source_len; ++i) {
        size_t added = generated_id_byte_is_plain((uint8_t)source[i]) ? 1u : 3u;
        if (i % TF_TRANSFORM_CANCEL_ITERS_V1 == 0) {
            tf_transform_code code = tf_transform_poll_cancel(runtime, error);
            if (code != TF_TRANSFORM_OK) return code;
        }
        if (added > SIZE_MAX - length)
            return tf_transform_set_error(
                error, TF_TRANSFORM_RESOURCE_LIMIT,
                "generated field length overflows");
        length += added;
    }
    if (suffix_len > SIZE_MAX - length)
        return tf_transform_set_error(
            error, TF_TRANSFORM_RESOURCE_LIMIT,
            "generated field length overflows");
    length += suffix_len;
    if ((uint64_t)length > runtime->limits.max_string_bytes
        || (uint64_t)length + 1 > runtime->limits.max_allocation_bytes)
        return tf_transform_set_error(
            error, TF_TRANSFORM_RESOURCE_LIMIT,
            "generated field string exceeds limits");
    *out = length;
    return tf_transform_poll_cancel(runtime, error);
}

static tf_transform_code generated_field_write(
    char *destination, size_t destination_len,
    const char *source, size_t source_len, const char *suffix,
    const tf_transform_runtime_copy *runtime,
    tf_transform_error **error) {
    static const char digits[] = "0123456789ABCDEF";
    size_t suffix_len = strlen(suffix);
    size_t offset = 0;
    if (!destination || !source || !runtime)
        return tf_transform_set_error(
            error, TF_TRANSFORM_INTERNAL,
            "generated field output arguments are invalid");
    for (size_t i = 0; i < source_len; ++i) {
        uint8_t byte = (uint8_t)source[i];
        if (i % TF_TRANSFORM_CANCEL_ITERS_V1 == 0) {
            tf_transform_code code = tf_transform_poll_cancel(runtime, error);
            if (code != TF_TRANSFORM_OK) return code;
        }
        if (generated_id_byte_is_plain(byte)) destination[offset++] = (char)byte;
        else {
            destination[offset++] = '%';
            destination[offset++] = digits[byte >> 4];
            destination[offset++] = digits[byte & 15u];
        }
    }
    if (suffix_len > destination_len - offset)
        return tf_transform_set_error(
            error, TF_TRANSFORM_INTERNAL,
            "generated field output length drifted");
    memcpy(destination + offset, suffix, suffix_len);
    offset += suffix_len;
    if (offset != destination_len)
        return tf_transform_set_error(
            error, TF_TRANSFORM_INTERNAL,
            "generated field output length drifted");
    destination[offset] = '\0';
    return tf_transform_poll_cancel(runtime, error);
}

static tf_transform_code generated_field_matches(
    const char *candidate, size_t candidate_len,
    const char *source, size_t source_len, const char *suffix,
    const tf_transform_runtime_copy *runtime, int *matches,
    tf_transform_error **error) {
    static const char digits[] = "0123456789ABCDEF";
    size_t suffix_len = strlen(suffix);
    size_t expected_len = 0;
    size_t offset = 0;
    tf_transform_code code;
    if (!candidate || !source || !runtime || !matches)
        return tf_transform_set_error(
            error, TF_TRANSFORM_INTERNAL,
            "generated field comparison arguments are invalid");
    *matches = 0;
    code = generated_field_length(
        source, source_len, suffix, runtime, &expected_len, error);
    if (code != TF_TRANSFORM_OK) return code;
    if (candidate_len != expected_len) return TF_TRANSFORM_OK;
    for (size_t i = 0; i < source_len; ++i) {
        uint8_t byte = (uint8_t)source[i];
        if (i % TF_TRANSFORM_CANCEL_ITERS_V1 == 0) {
            code = tf_transform_poll_cancel(runtime, error);
            if (code != TF_TRANSFORM_OK) return code;
        }
        if (generated_id_byte_is_plain(byte)) {
            if ((uint8_t)candidate[offset++] != byte) return TF_TRANSFORM_OK;
        } else {
            if (candidate[offset++] != '%'
                || candidate[offset++] != digits[byte >> 4]
                || candidate[offset++] != digits[byte & 15u])
                return TF_TRANSFORM_OK;
        }
    }
    if (memcmp(candidate + offset, suffix, suffix_len) != 0)
        return TF_TRANSFORM_OK;
    *matches = 1;
    return tf_transform_poll_cancel(runtime, error);
}

static size_t generated_decimal_length(uint64_t value) {
    size_t length = 1;
    while (value >= 10) {
        value /= 10;
        ++length;
    }
    return length;
}

static void generated_decimal_write(char *destination, size_t length, uint64_t value) {
    for (size_t i = length; i > 0; --i) {
        destination[i - 1] = (char)('0' + (value % 10));
        value /= 10;
    }
}

static tf_transform_code generated_onehot_length(
    const char *source, size_t source_len, uint64_t ordinal,
    const tf_transform_runtime_copy *runtime, size_t *out,
    tf_transform_error **error) {
    static const size_t suffix_len = sizeof("%3Aonehot%3A") - 1;
    size_t prefix_len;
    size_t decimal_len = generated_decimal_length(ordinal);
    tf_transform_code code = generated_field_length(
        source, source_len, "", runtime, &prefix_len, error);
    if (code != TF_TRANSFORM_OK) return code;
    if (suffix_len > SIZE_MAX - prefix_len
        || decimal_len > SIZE_MAX - prefix_len - suffix_len)
        return tf_transform_set_error(
            error, TF_TRANSFORM_RESOURCE_LIMIT,
            "generated one-hot length overflows");
    *out = prefix_len + suffix_len + decimal_len;
    if ((uint64_t)*out > runtime->limits.max_string_bytes
        || (uint64_t)*out + 1 > runtime->limits.max_allocation_bytes)
        return tf_transform_set_error(
            error, TF_TRANSFORM_RESOURCE_LIMIT,
            "generated one-hot string exceeds limits");
    return tf_transform_poll_cancel(runtime, error);
}

static tf_transform_code generated_onehot_write(
    char *destination, size_t destination_len,
    const char *source, size_t source_len, uint64_t ordinal,
    const tf_transform_runtime_copy *runtime,
    tf_transform_error **error) {
    static const char digits[] = "0123456789ABCDEF";
    static const char suffix[] = "%3Aonehot%3A";
    size_t decimal_len = generated_decimal_length(ordinal);
    size_t offset = 0;
    if (!destination || !source || !runtime)
        return tf_transform_set_error(
            error, TF_TRANSFORM_INTERNAL,
            "generated one-hot output arguments are invalid");
    for (size_t i = 0; i < source_len; ++i) {
        uint8_t byte = (uint8_t)source[i];
        if (i % TF_TRANSFORM_CANCEL_ITERS_V1 == 0) {
            tf_transform_code code = tf_transform_poll_cancel(runtime, error);
            if (code != TF_TRANSFORM_OK) return code;
        }
        if (generated_id_byte_is_plain(byte)) destination[offset++] = (char)byte;
        else {
            destination[offset++] = '%';
            destination[offset++] = digits[byte >> 4];
            destination[offset++] = digits[byte & 15u];
        }
    }
    if (sizeof(suffix) - 1 > destination_len - offset
        || decimal_len > destination_len - offset - (sizeof(suffix) - 1))
        return tf_transform_set_error(
            error, TF_TRANSFORM_INTERNAL,
            "generated one-hot output length drifted");
    memcpy(destination + offset, suffix, sizeof(suffix) - 1);
    offset += sizeof(suffix) - 1;
    generated_decimal_write(destination + offset, decimal_len, ordinal);
    offset += decimal_len;
    if (offset != destination_len)
        return tf_transform_set_error(
            error, TF_TRANSFORM_INTERNAL,
            "generated one-hot output length drifted");
    destination[offset] = '\0';
    return tf_transform_poll_cancel(runtime, error);
}

static tf_transform_code generated_onehot_matches(
    const char *candidate, size_t candidate_len,
    const char *source, size_t source_len, uint64_t ordinal,
    const tf_transform_runtime_copy *runtime, int *matches,
    tf_transform_error **error) {
    static const char digits[] = "0123456789ABCDEF";
    static const char suffix[] = "%3Aonehot%3A";
    size_t expected_len = 0;
    size_t decimal_len = generated_decimal_length(ordinal);
    size_t offset = 0;
    tf_transform_code code;
    if (!candidate || !source || !runtime || !matches)
        return tf_transform_set_error(
            error, TF_TRANSFORM_INTERNAL,
            "generated one-hot comparison arguments are invalid");
    *matches = 0;
    code = generated_onehot_length(
        source, source_len, ordinal, runtime, &expected_len, error);
    if (code != TF_TRANSFORM_OK || candidate_len != expected_len) return code;
    for (size_t i = 0; i < source_len; ++i) {
        uint8_t byte = (uint8_t)source[i];
        if (i % TF_TRANSFORM_CANCEL_ITERS_V1 == 0) {
            code = tf_transform_poll_cancel(runtime, error);
            if (code != TF_TRANSFORM_OK) return code;
        }
        if (generated_id_byte_is_plain(byte)) {
            if ((uint8_t)candidate[offset++] != byte) return TF_TRANSFORM_OK;
        } else {
            if (candidate[offset++] != '%'
                || candidate[offset++] != digits[byte >> 4]
                || candidate[offset++] != digits[byte & 15u])
                return TF_TRANSFORM_OK;
        }
    }
    if (memcmp(candidate + offset, suffix, sizeof(suffix) - 1) != 0)
        return TF_TRANSFORM_OK;
    offset += sizeof(suffix) - 1;
    for (size_t i = decimal_len; i > 0; --i) {
        if (candidate[offset + i - 1] != (char)('0' + (ordinal % 10)))
            return TF_TRANSFORM_OK;
        ordinal /= 10;
    }
    *matches = 1;
    return tf_transform_poll_cancel(runtime, error);
}

static tf_transform_code effective_column_kind(
    const tf_transform_recipe *recipe,
    const tf_transform_analyzer *analyzer,
    const tf_transform_column_state *states, size_t index,
    tf_transform_column_kind *out, tf_transform_error **error) {
    const tf_transform_recipe_column *column;
    if (!recipe || !out || index >= recipe->column_count)
        return tf_transform_set_error(
            error, TF_TRANSFORM_INTERNAL,
            "effective column-kind arguments are invalid");
    column = &recipe->columns[index];
    if (states) {
        if (states[index].kind != TF_TRANSFORM_KIND_NUMERIC
            && states[index].kind != TF_TRANSFORM_KIND_CATEGORICAL)
            return tf_transform_set_error(
                error, TF_TRANSFORM_INTERNAL,
                "learned column kind is invalid");
        *out = states[index].kind;
        return TF_TRANSFORM_OK;
    }
    if (analyzer)
        return tf_transform_analyzer_resolve_kind(
            analyzer, index, out, error);
    if (column->kind == TF_TRANSFORM_KIND_NUMERIC
        || column->kind == TF_TRANSFORM_KIND_CATEGORICAL) {
        *out = column->kind;
        return TF_TRANSFORM_OK;
    }
    return tf_transform_set_error(
        error, TF_TRANSFORM_INTERNAL,
        "inferred column has no resolved state");
}

static tf_transform_code output_column_width(
    const tf_transform_recipe *recipe,
    const tf_transform_analyzer *analyzer,
    const tf_transform_column_state *states, size_t index,
    uint64_t *width, tf_transform_error **error) {
    const tf_transform_recipe_column *column = &recipe->columns[index];
    tf_transform_column_kind resolved_kind;
    tf_transform_code code = effective_column_kind(
        recipe, analyzer, states, index, &resolved_kind, error);
    if (code != TF_TRANSFORM_OK) return code;
    if (resolved_kind != TF_TRANSFORM_KIND_CATEGORICAL
        || !tf_transform_is_onehot(column->categorical_encode)) {
        *width = 1;
        return TF_TRANSFORM_OK;
    }
    if (states) {
        const tf_transform_column_state *state = &states[index];
        if (state->kind != TF_TRANSFORM_KIND_CATEGORICAL
            || !tf_transform_is_onehot(state->value.categorical.encode)
            || state->value.categorical.category_count == 0)
            return tf_transform_set_error(
                error, TF_TRANSFORM_INTERNAL,
                "one-hot learned state is unavailable");
        *width = tf_transform_encoded_width(column->categorical_encode,
            (uint64_t)state->value.categorical.category_count,
            state->value.categorical.has_other_ordinal);
        return TF_TRANSFORM_OK;
    }
    if (analyzer) {
        uint64_t resident = 0;
        uint64_t allocations = 0;
        code = tf_transform_category_plan_requirements(
            analyzer, index, &resident, &allocations, width, error);
        (void)allocations;
        if (code != TF_TRANSFORM_OK) return code;
        if (column->categorical_unknown != TF_TRANSFORM_UNKNOWN_OTHER)
            *width = tf_transform_encoded_width(column->categorical_encode, *width, 0);
        if (column->categorical_unknown == TF_TRANSFORM_UNKNOWN_OTHER) {
            if (*width == UINT64_MAX)
                return tf_transform_set_error(
                    error, TF_TRANSFORM_RESOURCE_LIMIT,
                    "one-hot output width overflows");
            ++*width;
        }
        return TF_TRANSFORM_OK;
    }
    return tf_transform_set_error(
        error, TF_TRANSFORM_INTERNAL,
        "one-hot output width source is unavailable");
}

tf_transform_code tf_transform_output_schema_requirements(
    const tf_transform_schema *input, const tf_transform_recipe *recipe,
    const tf_transform_analyzer *analyzer,
    const tf_transform_column_state *states,
    const tf_transform_runtime_copy *runtime, uint64_t *field_count,
    uint64_t *resident_bytes, uint64_t *allocation_count,
    uint64_t *collision_bytes, tf_transform_error **error) {
    uint64_t count = 0;
    uint64_t resident;
    uint64_t strings = 0;
    uint64_t allocations = 1;
    uint64_t generated = 0;
    if (!input || !recipe || !runtime || !field_count || !resident_bytes
        || !allocation_count || !collision_bytes
        || input->field_count != recipe->column_count)
        return tf_transform_set_error(
            error, TF_TRANSFORM_INTERNAL,
            "output schema requirement arguments are invalid");
    count = generated = recipe->indicator_count;
    for (size_t i = 0; i < input->field_count; ++i) {
        const tf_transform_recipe_column *column = &recipe->columns[i];
        tf_transform_column_kind resolved_kind;
        uint64_t width = 0;
        tf_transform_code code;
        if (i % TF_TRANSFORM_CANCEL_ITERS_V1 == 0) {
            code = tf_transform_poll_cancel(runtime, error);
            if (code != TF_TRANSFORM_OK) return code;
        }
        code = output_column_width(recipe, analyzer, states, i, &width, error);
        if (code != TF_TRANSFORM_OK) return code;
        code = effective_column_kind(
            recipe, analyzer, states, i, &resolved_kind, error);
        if (code != TF_TRANSFORM_OK) return code;
        if (width > UINT64_MAX - count)
            return tf_transform_set_error(
                error, TF_TRANSFORM_RESOURCE_LIMIT,
                "output schema column count overflows");
        count += width;
        if (resolved_kind == TF_TRANSFORM_KIND_CATEGORICAL
            && column->categorical_encode != TF_TRANSFORM_ENCODE_NONE) {
            if (width > UINT64_MAX - generated)
                return tf_transform_set_error(
                    error, TF_TRANSFORM_RESOURCE_LIMIT,
                    "generated output column count overflows");
            generated += width;
        }
    }
    if (count == 0 || count > recipe->max_output_columns
        || count > runtime->limits.max_output_columns
        || count > SIZE_MAX / sizeof(*input->fields))
        return tf_transform_set_error(
            error, TF_TRANSFORM_RESOURCE_LIMIT,
            "output schema column count exceeds limits");
    resident = count * sizeof(*input->fields);
    if (resident > runtime->limits.max_allocation_bytes)
        return tf_transform_set_error(
            error, TF_TRANSFORM_RESOURCE_LIMIT,
            "output schema fields exceed the allocation limit");
    for (size_t i = 0; i < input->field_count; ++i) {
        const tf_transform_schema_field_owned *source = &input->fields[i];
        const tf_transform_recipe_column *column = &recipe->columns[i];
        tf_transform_column_kind resolved_kind;
        uint64_t width = 0;
        tf_transform_code code = output_column_width(
            recipe, analyzer, states, i, &width, error);
        if (code != TF_TRANSFORM_OK) return code;
        code = effective_column_kind(
            recipe, analyzer, states, i, &resolved_kind, error);
        if (code != TF_TRANSFORM_OK) return code;
        if (source->dtype == TF_VIEW_UTF8 && tf_transform_is_onehot(column->categorical_encode)) {
            uint64_t bytes = 0, extra_allocations = 0, categories = 0;
            if (column->categorical_fixed_count) {
                bytes = column->fixed_text_bytes;
                extra_allocations = column->categorical_fixed_count;
            } else if (analyzer) {
                code = tf_transform_category_plan_requirements(analyzer, i, &bytes, &extra_allocations, &categories, error);
                if (code != TF_TRANSFORM_OK) return code;
                bytes -= categories * sizeof(tf_transform_category_value);
                extra_allocations = categories;
            } else {
                const tf_transform_categorical_state *state = &states[i].value.categorical;
                for (size_t j = 0; j < state->category_count; ++j) {
                    uint64_t length = strlen(state->categories[j].text) + 1;
                    if (bytes > UINT64_MAX - length) return tf_transform_set_error(error,
                        TF_TRANSFORM_RESOURCE_LIMIT, "output category bytes overflow");
                    bytes += length;
                }
                extra_allocations = state->category_count;
            }
            if (strings > UINT64_MAX - bytes || allocations > UINT64_MAX - extra_allocations)
                return tf_transform_set_error(error, TF_TRANSFORM_RESOURCE_LIMIT, "output categories exceed limits");
            strings += bytes;
            allocations += extra_allocations;
        }
        for (uint64_t slot = 0; slot < width + column->missing_indicator; ++slot) {
            int indicator = column->missing_indicator && slot == 0;
            uint64_t ordinal = indicator ? 0 : slot - column->missing_indicator;
            const char *suffix = indicator ? "%3Amissing" : "%3Alabel";
            size_t id_len = source->id_len;
            size_t name_len = source->name_len;
            uint64_t field_strings;
            if (ordinal % TF_TRANSFORM_CANCEL_ITERS_V1 == 0) {
                code = tf_transform_poll_cancel(runtime, error);
                if (code != TF_TRANSFORM_OK) return code;
            }
            if (indicator || (resolved_kind == TF_TRANSFORM_KIND_CATEGORICAL
                && column->categorical_encode == TF_TRANSFORM_ENCODE_LABEL)) {
                code = generated_field_length(
                    source->id, source->id_len, suffix, runtime, &id_len, error);
                if (code != TF_TRANSFORM_OK) return code;
                name_len = id_len;
            } else if (resolved_kind == TF_TRANSFORM_KIND_CATEGORICAL
                       && tf_transform_is_onehot(column->categorical_encode)) {
                code = generated_onehot_length(
                    source->id, source->id_len, ordinal, runtime, &id_len, error);
                if (code != TF_TRANSFORM_OK) return code;
                name_len = id_len;
            }
            if ((uint64_t)id_len > runtime->limits.max_string_bytes
                || (uint64_t)name_len > runtime->limits.max_string_bytes
                || (uint64_t)source->id_len > runtime->limits.max_string_bytes
                || (uint64_t)id_len + 1 > runtime->limits.max_allocation_bytes
                || (uint64_t)name_len + 1 > runtime->limits.max_allocation_bytes
                || (uint64_t)source->id_len + 1
                    > runtime->limits.max_allocation_bytes)
                return tf_transform_set_error(
                    error, TF_TRANSFORM_RESOURCE_LIMIT,
                    "output schema string exceeds limits");
            field_strings = (uint64_t)id_len + 1;
            if ((uint64_t)name_len + 1 > UINT64_MAX - field_strings
                || (uint64_t)source->id_len + 1
                    > UINT64_MAX - field_strings - ((uint64_t)name_len + 1)
                || strings > UINT64_MAX - field_strings
                    - ((uint64_t)name_len + 1)
                    - ((uint64_t)source->id_len + 1))
                return tf_transform_set_error(
                    error, TF_TRANSFORM_RESOURCE_LIMIT,
                    "output schema string bytes overflow");
            strings += field_strings + (uint64_t)name_len + 1
                + (uint64_t)source->id_len + 1;
            if (allocations > UINT64_MAX - 3)
                return tf_transform_set_error(
                    error, TF_TRANSFORM_RESOURCE_LIMIT,
                    "output schema allocation count overflows");
            allocations += 3;
        }
    }
    if (strings > UINT64_MAX - resident
        || resident + strings > runtime->limits.max_resident_state_bytes
        || strings > runtime->limits.max_decoded_string_bytes)
        return tf_transform_set_error(
            error, TF_TRANSFORM_RESOURCE_LIMIT,
            "output schema resident strings exceed limits");
    resident += strings;
    *collision_bytes = 0;
    if (generated != 0) {
        if (generated > UINT64_MAX - (uint64_t)input->field_count
            || generated + (uint64_t)input->field_count
                > SIZE_MAX / sizeof(tf_transform_schema_field_owned *))
            return tf_transform_set_error(
                error, TF_TRANSFORM_RESOURCE_LIMIT,
                "output schema collision index overflows");
        *collision_bytes = (generated + (uint64_t)input->field_count)
            * sizeof(tf_transform_schema_field_owned *);
        if (*collision_bytes > runtime->limits.max_allocation_bytes
            || allocations == UINT64_MAX)
            return tf_transform_set_error(
                error, TF_TRANSFORM_RESOURCE_LIMIT,
                "output schema collision index exceeds limits");
        ++allocations;
    }
    *field_count = count;
    *resident_bytes = resident;
    *allocation_count = allocations;
    return tf_transform_poll_cancel(runtime, error);
}

tf_transform_code tf_transform_output_schema_build(
    const tf_transform_schema *input, const tf_transform_recipe *recipe,
    const tf_transform_analyzer *analyzer,
    const tf_transform_column_state *states,
    const tf_transform_runtime_copy *runtime, tf_transform_schema *out,
    tf_transform_error **error) {
    tf_transform_schema result;
    uint64_t field_count = 0;
    uint64_t resident = 0;
    uint64_t allocations = 0;
    uint64_t collision_bytes = 0;
    size_t output_index = 0;
    tf_transform_code code;
    if (!out) return tf_transform_set_error(
        error, TF_TRANSFORM_INTERNAL, "output schema destination is null");
    memset(&result, 0, sizeof(result));
    code = tf_transform_output_schema_requirements(
        input, recipe, analyzer, states, runtime, &field_count, &resident,
        &allocations, &collision_bytes, error);
    if (code != TF_TRANSFORM_OK) return code;
    (void)resident;
    (void)allocations;
    (void)collision_bytes;
    result.fields = (tf_transform_schema_field_owned *)calloc(
        (size_t)field_count, sizeof(*result.fields));
    if (!result.fields) return tf_transform_set_error(
        error, TF_TRANSFORM_ALLOCATION, "output schema allocation failed");
    result.field_count = (size_t)field_count;
    result.is_output = 1;
    for (size_t i = 0; i < input->field_count; ++i) {
        const tf_transform_schema_field_owned *source = &input->fields[i];
        const tf_transform_recipe_column *column = &recipe->columns[i];
        const tf_transform_categorical_state *categorical = NULL;
        tf_transform_column_kind resolved_kind;
        uint64_t width = 0;
        int label;
        int onehot;
        if (i % TF_TRANSFORM_CANCEL_ITERS_V1 == 0) {
            code = tf_transform_poll_cancel(runtime, error);
            if (code != TF_TRANSFORM_OK) goto failed;
        }
        code = output_column_width(
            recipe, analyzer, states, i, &width, error);
        if (code != TF_TRANSFORM_OK) goto failed;
        code = effective_column_kind(
            recipe, analyzer, states, i, &resolved_kind, error);
        if (code != TF_TRANSFORM_OK) goto failed;
        label = resolved_kind == TF_TRANSFORM_KIND_CATEGORICAL
            && column->categorical_encode == TF_TRANSFORM_ENCODE_LABEL;
        onehot = resolved_kind == TF_TRANSFORM_KIND_CATEGORICAL
            && tf_transform_is_onehot(column->categorical_encode);
        if (onehot) categorical = &states[i].value.categorical;
        for (uint64_t slot = 0; slot < width + column->missing_indicator; ++slot) {
            int indicator = column->missing_indicator && slot == 0;
            uint64_t ordinal = indicator ? 0 : slot - column->missing_indicator;
            const char *suffix = indicator ? "%3Amissing" : "%3Alabel";
            tf_transform_schema_field_owned *field;
            size_t id_len = source->id_len;
            if (output_index >= result.field_count) {
                code = tf_transform_set_error(
                    error, TF_TRANSFORM_INTERNAL,
                    "output schema field count drifted");
                goto failed;
            }
            if (ordinal % TF_TRANSFORM_CANCEL_ITERS_V1 == 0) {
                code = tf_transform_poll_cancel(runtime, error);
                if (code != TF_TRANSFORM_OK) goto failed;
            }
            field = &result.fields[output_index++];
            if (indicator || label) {
                code = generated_field_length(
                    source->id, source->id_len, suffix, runtime, &id_len, error);
                if (code != TF_TRANSFORM_OK) goto failed;
                field->id_len = id_len;
                field->name_len = id_len;
                field->role = indicator ? TF_TRANSFORM_ROLE_MISSING : TF_TRANSFORM_ROLE_LABEL;
            } else if (onehot) {
                code = generated_onehot_length(
                    source->id, source->id_len, ordinal,
                    runtime, &id_len, error);
                if (code != TF_TRANSFORM_OK) goto failed;
                field->id_len = id_len;
                field->name_len = id_len;
                /* A signed contrast is not a one-hot indicator. Its category is
                 * the positive category; the other fitted category maps to -1. */
                field->role = column->categorical_encode == TF_TRANSFORM_ENCODE_ONEHOT_BINARY
                    && categorical->category_count == 2 && !categorical->has_other_ordinal
                    ? TF_TRANSFORM_ROLE_BINARY : TF_TRANSFORM_ROLE_ONEHOT;
                if (ordinal < (uint64_t)categorical->category_count) {
                    field->category_kind = TF_TRANSFORM_SCHEMA_CATEGORY_VALUE;
                    field->category_dtype = categorical->source_dtype;
                    field->category_bits = categorical->categories[ordinal].bits;
                    if (categorical->source_dtype == TF_VIEW_UTF8) {
                        field->category_text = strdup(categorical->categories[ordinal].text);
                        if (!field->category_text) {
                            code = tf_transform_set_error(error, TF_TRANSFORM_ALLOCATION, "output category allocation failed");
                            goto failed;
                        }
                    }
                } else if (categorical->has_other_ordinal
                           && ordinal == categorical->other_ordinal
                           && ordinal
                               == (uint64_t)categorical->category_count) {
                    field->category_kind = TF_TRANSFORM_SCHEMA_CATEGORY_OTHER;
                } else {
                    code = tf_transform_set_error(
                        error, TF_TRANSFORM_INTERNAL,
                        "one-hot output ordinal is inconsistent");
                    goto failed;
                }
            } else {
                field->id_len = source->id_len;
                field->name_len = source->name_len;
                field->role = TF_TRANSFORM_ROLE_VALUE;
            }
            field->dtype = TF_VIEW_FLOAT64;
            field->source_id_len = source->id_len;
            field->id = (char *)malloc(field->id_len + 1);
            field->name = (char *)malloc(field->name_len + 1);
            field->source_id = (char *)malloc(field->source_id_len + 1);
            if (!field->id || !field->name || !field->source_id) {
                code = tf_transform_set_error(
                    error, TF_TRANSFORM_ALLOCATION,
                    "output schema string allocation failed");
                goto failed;
            }
            if (indicator || label) {
                code = generated_field_write(
                    field->id, field->id_len, source->id, source->id_len,
                    suffix, runtime, error);
            } else if (onehot) {
                code = generated_onehot_write(
                    field->id, field->id_len, source->id, source->id_len,
                    ordinal, runtime, error);
            } else {
                code = tf_transform_copy_bytes_runtime(
                    field->id, source->id, source->id_len + 1,
                    runtime, error);
            }
            if (code != TF_TRANSFORM_OK) goto failed;
            if (indicator || label || onehot)
                code = tf_transform_copy_bytes_runtime(
                    field->name, field->id, field->id_len + 1,
                    runtime, error);
            else
                code = tf_transform_copy_bytes_runtime(
                    field->name, source->name, source->name_len + 1,
                    runtime, error);
            if (code != TF_TRANSFORM_OK) goto failed;
            code = tf_transform_copy_bytes_runtime(
                field->source_id, source->id, source->id_len + 1,
                runtime, error);
            if (code != TF_TRANSFORM_OK) goto failed;
        }
    }
    if (output_index != result.field_count) {
        code = tf_transform_set_error(
            error, TF_TRANSFORM_INTERNAL,
            "output schema field count drifted");
        goto failed;
    }
    tf_transform_schema_clear(out);
    *out = result;
    return TF_TRANSFORM_OK;
failed:
    tf_transform_schema_clear(&result);
    return code;
}

tf_transform_code tf_transform_output_schema_validate_collisions(
    const tf_transform_schema *input, const tf_transform_schema *output,
    const tf_transform_runtime_copy *runtime,
    tf_transform_resource_ledger *ledger, tf_transform_code collision_code,
    tf_transform_error **error) {
    tf_transform_schema_field_owned **items = NULL;
    size_t count;
    size_t generated = 0;
    size_t index = 0;
    tf_transform_code code;
    if (!input || !output || !runtime)
        return tf_transform_set_error(
            error, TF_TRANSFORM_INTERNAL,
            "output schema collision arguments are invalid");
    for (size_t i = 0; i < output->field_count; ++i)
        if (output->fields[i].role != TF_TRANSFORM_ROLE_VALUE) ++generated;
    if (generated == 0) return tf_transform_poll_cancel(runtime, error);
    if (generated > SIZE_MAX - input->field_count)
        return tf_transform_set_error(
            error, TF_TRANSFORM_RESOURCE_LIMIT,
            "output schema collision count overflows");
    count = input->field_count + generated;
    if (count > SIZE_MAX / sizeof(*items)
        || (uint64_t)(count * sizeof(*items))
            > runtime->limits.max_allocation_bytes)
        return tf_transform_set_error(
            error, TF_TRANSFORM_RESOURCE_LIMIT,
            "output schema collision index exceeds limits");
    code = tf_transform_poll_cancel(runtime, error);
    if (code != TF_TRANSFORM_OK) return code;
    items = ledger
        ? (tf_transform_schema_field_owned **)tf_transform_resource_malloc(
            ledger, count * sizeof(*items), error)
        : (tf_transform_schema_field_owned **)malloc(count * sizeof(*items));
    if (!items) return tf_transform_set_error(
        error, ledger && ledger->last_code != TF_TRANSFORM_OK
            ? ledger->last_code : TF_TRANSFORM_ALLOCATION,
        "output schema collision index allocation failed");
    for (size_t i = 0; i < input->field_count; ++i)
        items[index++] = &input->fields[i];
    for (size_t i = 0; i < output->field_count; ++i)
        if (output->fields[i].role != TF_TRANSFORM_ROLE_VALUE)
            items[index++] = &output->fields[i];
    if (index != count) {
        code = tf_transform_set_error(
            error, TF_TRANSFORM_INTERNAL,
            "output schema collision count drifted");
        goto done;
    }
    code = sort_schema_fields(items, count, 0, runtime, error);
    if (code == TF_TRANSFORM_OK) {
        for (size_t i = 1; i < count; ++i) {
            int comparison;
            code = poll_runtime_iteration(runtime, i, error);
            if (code != TF_TRANSFORM_OK) break;
            code = schema_field_compare_runtime(
                items[i - 1], items[i], 0, runtime, &comparison, error);
            if (code != TF_TRANSFORM_OK) break;
            if (comparison == 0) {
                code = tf_transform_set_error(
                    error, collision_code, "generated output ID collides");
                break;
            }
        }
    }
    if (code == TF_TRANSFORM_OK)
        code = sort_schema_fields(items, count, 1, runtime, error);
    if (code == TF_TRANSFORM_OK) {
        for (size_t i = 1; i < count; ++i) {
            int comparison;
            code = poll_runtime_iteration(runtime, i, error);
            if (code != TF_TRANSFORM_OK) break;
            code = schema_field_compare_runtime(
                items[i - 1], items[i], 1, runtime, &comparison, error);
            if (code != TF_TRANSFORM_OK) break;
            if (comparison == 0) {
                code = tf_transform_set_error(
                    error, collision_code, "generated output name collides");
                break;
            }
        }
    }
done:
    free(items);
    if (ledger)
        tf_transform_resource_release(
            ledger, (uint64_t)count * sizeof(*items));
    return code;
}

tf_transform_code tf_transform_output_schema_validate_contract(
    const tf_transform_schema *input, const tf_transform_recipe *recipe,
    const tf_transform_analyzer *analyzer,
    const tf_transform_column_state *states,
    const tf_transform_schema *output,
    const tf_transform_runtime_copy *runtime,
    tf_transform_resource_ledger *ledger, tf_transform_code mismatch_code,
    tf_transform_error **error) {
    size_t output_index = 0;
    tf_transform_code code;
    if (!input || !recipe || !output || !runtime
        || input->field_count != recipe->column_count)
        return tf_transform_set_error(
            error, mismatch_code, "output schema shape is inconsistent");
    for (size_t i = 0; i < input->field_count; ++i) {
        const tf_transform_schema_field_owned *source = &input->fields[i];
        const tf_transform_recipe_column *column = &recipe->columns[i];
        const tf_transform_categorical_state *categorical = NULL;
        tf_transform_column_kind resolved_kind;
        uint64_t width = 1;
        int label;
        int onehot;
        if (i % TF_TRANSFORM_CANCEL_ITERS_V1 == 0) {
            code = tf_transform_poll_cancel(runtime, error);
            if (code != TF_TRANSFORM_OK) return code;
        }
        code = effective_column_kind(
            recipe, analyzer, states, i, &resolved_kind, error);
        if (code != TF_TRANSFORM_OK) return code;
        label = resolved_kind == TF_TRANSFORM_KIND_CATEGORICAL
            && column->categorical_encode == TF_TRANSFORM_ENCODE_LABEL;
        onehot = resolved_kind == TF_TRANSFORM_KIND_CATEGORICAL
            && tf_transform_is_onehot(column->categorical_encode);
        if (onehot) {
            if (!states || states[i].kind != TF_TRANSFORM_KIND_CATEGORICAL
                || !tf_transform_is_onehot(states[i].value.categorical.encode)
                || states[i].value.categorical.category_count == 0)
                return tf_transform_set_error(
                    error, mismatch_code,
                    "one-hot learned state is inconsistent");
            categorical = &states[i].value.categorical;
            width = tf_transform_encoded_width(categorical->encode,
                (uint64_t)categorical->category_count, categorical->has_other_ordinal);
            if (width > recipe->max_output_columns)
                return tf_transform_set_error(
                    error, mismatch_code,
                    "one-hot output width exceeds the recipe contract");
        }
        for (uint64_t slot = 0; slot < width + column->missing_indicator; ++slot) {
            int indicator = column->missing_indicator && slot == 0;
            uint64_t ordinal = indicator ? 0 : slot - column->missing_indicator;
            const char *suffix = indicator ? "%3Amissing" : "%3Alabel";
            const tf_transform_schema_field_owned *field;
            int source_equal = 0;
            if (output_index >= output->field_count)
                return tf_transform_set_error(
                    error, mismatch_code,
                    "output schema shape is inconsistent");
            if (ordinal % TF_TRANSFORM_CANCEL_ITERS_V1 == 0) {
                code = tf_transform_poll_cancel(runtime, error);
                if (code != TF_TRANSFORM_OK) return code;
            }
            field = &output->fields[output_index++];
            if (field->dtype != TF_VIEW_FLOAT64 || !field->source_id)
                return tf_transform_set_error(
                    error, mismatch_code,
                    "output schema metadata is inconsistent");
            code = tf_transform_compare_bytes_runtime(
                source->id, source->id_len,
                field->source_id, field->source_id_len,
                runtime, &source_equal, error);
            if (code != TF_TRANSFORM_OK) return code;
            if (source_equal != 0)
                return tf_transform_set_error(
                    error, mismatch_code,
                    "output schema source ID is inconsistent");
            if (indicator || label) {
                int id_matches = 0;
                int name_matches = 0;
                if (field->role != (indicator ? TF_TRANSFORM_ROLE_MISSING : TF_TRANSFORM_ROLE_LABEL)
                    || field->category_kind
                        != TF_TRANSFORM_SCHEMA_CATEGORY_NONE)
                    return tf_transform_set_error(
                        error, mismatch_code,
                        "generated output metadata is inconsistent");
                code = generated_field_matches(
                    field->id, field->id_len, source->id, source->id_len,
                    suffix, runtime, &id_matches, error);
                if (code != TF_TRANSFORM_OK) return code;
                code = generated_field_matches(
                    field->name, field->name_len, source->id, source->id_len,
                    suffix, runtime, &name_matches, error);
                if (code != TF_TRANSFORM_OK) return code;
                if (!id_matches || !name_matches)
                    return tf_transform_set_error(
                        error, mismatch_code,
                        "generated output name is inconsistent");
            } else if (onehot) {
                int id_matches = 0;
                int name_matches = 0;
                tf_transform_output_role expected_role = column->categorical_encode == TF_TRANSFORM_ENCODE_ONEHOT_BINARY
                    && categorical->category_count == 2 && !categorical->has_other_ordinal
                    ? TF_TRANSFORM_ROLE_BINARY : TF_TRANSFORM_ROLE_ONEHOT;
                if (field->role != expected_role)
                    return tf_transform_set_error(
                        error, mismatch_code,
                        "one-hot output role is inconsistent");
                code = generated_onehot_matches(
                    field->id, field->id_len, source->id, source->id_len,
                    ordinal, runtime, &id_matches, error);
                if (code != TF_TRANSFORM_OK) return code;
                code = generated_onehot_matches(
                    field->name, field->name_len, source->id, source->id_len,
                    ordinal, runtime, &name_matches, error);
                if (code != TF_TRANSFORM_OK) return code;
                if (!id_matches || !name_matches)
                    return tf_transform_set_error(
                        error, mismatch_code,
                        "generated one-hot output name is inconsistent");
                if (ordinal < (uint64_t)categorical->category_count) {
                    if (field->category_kind
                            != TF_TRANSFORM_SCHEMA_CATEGORY_VALUE
                        || field->category_dtype != categorical->source_dtype
                        || field->category_bits
                            != categorical->categories[ordinal].bits
                        || (categorical->source_dtype == TF_VIEW_UTF8
                            && (!field->category_text || strcmp(field->category_text,
                                categorical->categories[ordinal].text) != 0)))
                        return tf_transform_set_error(
                            error, mismatch_code,
                            "one-hot output category is inconsistent");
                } else if (!categorical->has_other_ordinal
                           || ordinal != categorical->other_ordinal
                           || ordinal
                               != (uint64_t)categorical->category_count
                           || field->category_kind
                               != TF_TRANSFORM_SCHEMA_CATEGORY_OTHER
                           || field->category_dtype != 0
                           || field->category_bits != 0) {
                    return tf_transform_set_error(
                        error, mismatch_code,
                        "one-hot other output is inconsistent");
                }
            } else {
                int id_comparison = 0;
                int name_comparison = 0;
                if (field->role != TF_TRANSFORM_ROLE_VALUE
                    || field->category_kind
                        != TF_TRANSFORM_SCHEMA_CATEGORY_NONE)
                    return tf_transform_set_error(
                        error, mismatch_code,
                        "value output metadata is inconsistent");
                code = tf_transform_compare_bytes_runtime(
                    source->id, source->id_len, field->id, field->id_len,
                    runtime, &id_comparison, error);
                if (code != TF_TRANSFORM_OK) return code;
                code = tf_transform_compare_bytes_runtime(
                    source->name, source->name_len,
                    field->name, field->name_len,
                    runtime, &name_comparison, error);
                if (code != TF_TRANSFORM_OK) return code;
                if (id_comparison != 0 || name_comparison != 0)
                    return tf_transform_set_error(
                        error, mismatch_code,
                        "pass-through output schema is inconsistent");
            }
        }
    }
    if (output_index != output->field_count)
        return tf_transform_set_error(
            error, mismatch_code, "output schema shape is inconsistent");
    return tf_transform_output_schema_validate_collisions(
        input, output, runtime, ledger, mismatch_code, error);
}

int tf_transform_schema_equal_view(
    const tf_transform_schema *schema, const tf_schema_view_v1 *view) {
    if (!schema || !view || view->abi_version != 1
        || view->struct_size != sizeof(*view)
        || view->column_count != schema->field_count || !view->fields
        || view->column_count > SIZE_MAX / sizeof(tf_field_view_v1)
        || view->fields_bytes != view->column_count * sizeof(tf_field_view_v1))
        return 0;
    for (size_t i = 0; i < schema->field_count; ++i) {
        const tf_field_view_v1 *field = &view->fields[i];
        if (field->abi_version != 1 || field->struct_size != sizeof(*field)
            || field->flags != 0 || field->dtype != schema->fields[i].dtype
            || !field->id_utf8 || !field->name_utf8
            || !span_equal(schema->fields[i].id, schema->fields[i].id_len,
                           field->id_utf8, field->id_bytes)
            || !span_equal(schema->fields[i].name, schema->fields[i].name_len,
                           field->name_utf8, field->name_bytes)) return 0;
    }
    return 1;
}

tf_transform_code tf_transform_schema_equal_view_runtime(
    const tf_transform_schema *schema, const tf_schema_view_v1 *view,
    const tf_transform_runtime_copy *runtime, int *equal,
    tf_transform_error **error) {
    if (equal) *equal = 0;
    if (!runtime || !equal)
        return tf_transform_set_error(
            error, TF_TRANSFORM_INVALID_ARGUMENT,
            "schema comparison runtime or output is null");
    {
        tf_transform_code code = tf_transform_poll_cancel(runtime, error);
        if (code != TF_TRANSFORM_OK) return code;
    }
    if (!schema || !view || view->abi_version != 1
        || view->struct_size != sizeof(*view)
        || view->column_count != schema->field_count || !view->fields
        || view->column_count > SIZE_MAX / sizeof(tf_field_view_v1)
        || view->fields_bytes != view->column_count * sizeof(tf_field_view_v1))
        return TF_TRANSFORM_OK;
    for (size_t i = 0; i < schema->field_count; ++i) {
        const tf_field_view_v1 *field = &view->fields[i];
        int comparison;
        tf_transform_code code = poll_runtime_iteration(runtime, i, error);
        if (code != TF_TRANSFORM_OK) return code;
        if (field->abi_version != 1 || field->struct_size != sizeof(*field)
            || field->flags != 0 || field->dtype != schema->fields[i].dtype
            || !field->id_utf8 || !field->name_utf8)
            return TF_TRANSFORM_OK;
        code = tf_transform_compare_bytes_runtime(
            schema->fields[i].id, schema->fields[i].id_len,
            field->id_utf8, field->id_bytes,
            runtime, &comparison, error);
        if (code != TF_TRANSFORM_OK) return code;
        if (comparison != 0) return TF_TRANSFORM_OK;
        code = tf_transform_compare_bytes_runtime(
            schema->fields[i].name, schema->fields[i].name_len,
            field->name_utf8, field->name_bytes,
            runtime, &comparison, error);
        if (code != TF_TRANSFORM_OK) return code;
        if (comparison != 0) return TF_TRANSFORM_OK;
    }
    *equal = 1;
    return tf_transform_poll_cancel(runtime, error);
}

void tf_transform_plan_retain(tf_transform_plan *plan) {
    if (plan) (void)atomic_fetch_add_explicit(
        &plan->refcount, 1u, memory_order_relaxed);
}

void tf_transform_plan_release(tf_transform_plan *plan) {
    if (!plan) return;
    if (atomic_fetch_sub_explicit(&plan->refcount, 1u, memory_order_acq_rel) != 1u)
        return;
    if (plan->states) {
        for (size_t i = 0; i < plan->input_schema.field_count; ++i)
            if (plan->states[i].kind == TF_TRANSFORM_KIND_CATEGORICAL)
                tf_transform_categorical_state_clear(
                    &plan->states[i].value.categorical);
    }
    tf_transform_recipe_release(plan->recipe);
    tf_transform_schema_clear(&plan->input_schema);
    tf_transform_schema_clear(&plan->output_schema);
    free(plan->states);
    free(plan);
}

void tf_transform_plan_destroy(tf_transform_plan **plan) {
    if (!plan || !*plan) return;
    tf_transform_plan_release(*plan);
    *plan = NULL;
}

void tf_transform_bytes_free(uint8_t **bytes, size_t *len) {
    if (bytes) {
        free(*bytes);
        *bytes = NULL;
    }
    if (len) *len = 0;
}

void tf_owned_dense_free(tf_owned_dense_v1 *dense) {
    if (!dense) return;
    free(dense->data);
    memset(dense, 0, sizeof(*dense));
}

void tf_owned_csr_free(tf_owned_csr_v1 *csr) {
    if (!csr) return;
    free(csr->data);
    free(csr->indices);
    free(csr->indptr);
    memset(csr, 0, sizeof(*csr));
}

int tf_transform_double_is_nan(double value) {
    uint64_t bits = tf_transform_double_bits(value);
    return (bits & UINT64_C(0x7ff0000000000000))
        == UINT64_C(0x7ff0000000000000)
        && (bits & UINT64_C(0x000fffffffffffff)) != 0;
}

int tf_transform_double_is_finite(double value) {
    return (tf_transform_double_bits(value) & UINT64_C(0x7ff0000000000000))
        != UINT64_C(0x7ff0000000000000);
}

uint64_t tf_transform_double_bits(double value) {
    uint64_t bits;
    memcpy(&bits, &value, sizeof(bits));
    return bits;
}

double tf_transform_double_from_bits(uint64_t bits) {
    double value;
    memcpy(&value, &bits, sizeof(value));
    return value;
}

tf_transform_code tf_transform_plan_schema(
    const tf_transform_plan *plan, uint32_t which,
    const tf_transform_schema **out, tf_transform_error **error) {
    if (out) *out = NULL;
    tf_transform_clear_error(error);
    if (!plan || !out)
        return tf_transform_set_error(
            error, TF_TRANSFORM_INVALID_ARGUMENT, "plan schema argument is null");
    if (which == TF_TRANSFORM_SCHEMA_INPUT)
        *out = &plan->input_schema;
    else if (which == TF_TRANSFORM_SCHEMA_OUTPUT)
        *out = &plan->output_schema;
    else return tf_transform_set_error(
        error, TF_TRANSFORM_INVALID_ARGUMENT, "unknown plan schema selector");
    return TF_TRANSFORM_OK;
}

size_t tf_transform_schema_field_count(const tf_transform_schema *schema) {
    return schema ? schema->field_count : 0;
}

tf_transform_code tf_transform_schema_field(
    const tf_transform_schema *schema, size_t index,
    tf_field_view_v1 *out, tf_transform_error **error) {
    tf_field_view_v1 field;
    if (out) memset(out, 0, sizeof(*out));
    tf_transform_clear_error(error);
    if (!schema || !out || index >= schema->field_count)
        return tf_transform_set_error(
            error, TF_TRANSFORM_INVALID_ARGUMENT, "schema field index is invalid");
    memset(&field, 0, sizeof(field));
    field.abi_version = 1;
    field.struct_size = (uint32_t)sizeof(field);
    field.dtype = schema->fields[index].dtype;
    field.id_utf8 = (const uint8_t *)schema->fields[index].id;
    field.id_bytes = schema->fields[index].id_len;
    field.name_utf8 = (const uint8_t *)schema->fields[index].name;
    field.name_bytes = schema->fields[index].name_len;
    memcpy(out, &field, sizeof(field));
    return TF_TRANSFORM_OK;
}

tf_transform_code tf_transform_plan_schema_json(
    const tf_transform_plan *plan, uint32_t which,
    const tf_transform_limits_v1 *limits,
    uint8_t **out, size_t *out_len, tf_transform_error **error) {
    tf_transform_limits_v1 copied;
    const tf_transform_schema *schema;
    cJSON *json = NULL;
    tf_transform_code code;
    if (out) *out = NULL;
    if (out_len) *out_len = 0;
    tf_transform_clear_error(error);
    if (!plan || !out || !out_len)
        return tf_transform_set_error(
            error, TF_TRANSFORM_INVALID_ARGUMENT,
            "plan schema JSON argument is null");
    code = tf_transform_copy_limits(limits, &copied, error);
    if (code != TF_TRANSFORM_OK) return code;
    if (which == TF_TRANSFORM_SCHEMA_INPUT) schema = &plan->input_schema;
    else if (which == TF_TRANSFORM_SCHEMA_OUTPUT) schema = &plan->output_schema;
    else return tf_transform_set_error(
        error, TF_TRANSFORM_INVALID_ARGUMENT, "unknown plan schema selector");
    code = tf_transform_schema_json_preflight(schema, &copied, error);
    if (code != TF_TRANSFORM_OK) return code;
    json = tf_transform_schema_to_json(schema);
    if (!json) return tf_transform_set_error(
        error, TF_TRANSFORM_ALLOCATION, "schema JSON allocation failed");
    code = tf_transform_json_print_canonical(
        json, &copied, out, out_len, error);
    cJSON_Delete(json);
    return code;
}

tf_transform_code tf_transform_plan_recipe_sha256(
    const tf_transform_plan *plan, const tf_transform_limits_v1 *limits,
    uint8_t out_hex[65], tf_transform_error **error) {
    tf_transform_limits_v1 copied;
    char fingerprint[65];
    tf_transform_code code;
    if (out_hex) memset(out_hex, 0, 65);
    tf_transform_clear_error(error);
    if (!plan || !out_hex)
        return tf_transform_set_error(
            error, TF_TRANSFORM_INVALID_ARGUMENT,
            "plan recipe SHA-256 argument is null");
    code = tf_transform_copy_limits(limits, &copied, error);
    if (code != TF_TRANSFORM_OK) return code;
    code = tf_transform_plan_json_preflight(plan, &copied, error);
    if (code != TF_TRANSFORM_OK) return code;
    code = tf_transform_plan_recipe_fingerprint(
        plan, &copied, fingerprint, error);
    if (code != TF_TRANSFORM_OK) return code;
    memcpy(out_hex, fingerprint, sizeof(fingerprint));
    return TF_TRANSFORM_OK;
}

static void write_u16_le(uint8_t *out, uint16_t value) {
    out[0] = (uint8_t)value;
    out[1] = (uint8_t)(value >> 8);
}

static void write_u32_le(uint8_t *out, uint32_t value) {
    for (size_t i = 0; i < 4; ++i) out[i] = (uint8_t)(value >> (i * 8));
}

static void write_u64_le(uint8_t *out, uint64_t value) {
    for (size_t i = 0; i < 8; ++i) out[i] = (uint8_t)(value >> (i * 8));
}

static uint16_t read_u16_le(const uint8_t *in) {
    return (uint16_t)in[0] | ((uint16_t)in[1] << 8);
}

static uint32_t read_u32_le(const uint8_t *in) {
    uint32_t value = 0;
    for (size_t i = 0; i < 4; ++i) value |= (uint32_t)in[i] << (i * 8);
    return value;
}

static uint64_t read_u64_le(const uint8_t *in) {
    uint64_t value = 0;
    for (size_t i = 0; i < 8; ++i) value |= (uint64_t)in[i] << (i * 8);
    return value;
}

static tf_transform_code runtime_bytes_equal(
    const uint8_t *left, const uint8_t *right, size_t len,
    const tf_transform_runtime_copy *runtime, int *equal,
    tf_transform_error **error) {
    size_t offset = 0;
    if (!left || !right || !runtime || !equal)
        return tf_transform_set_error(
            error, TF_TRANSFORM_INVALID_ARGUMENT,
            "runtime byte comparison argument is null");
    while (offset < len) {
        size_t chunk = len - offset;
        tf_transform_code code;
        if (chunk > TF_TRANSFORM_CANCEL_BYTES_V1)
            chunk = TF_TRANSFORM_CANCEL_BYTES_V1;
        code = tf_transform_poll_cancel(runtime, error);
        if (code != TF_TRANSFORM_OK) return code;
        if (memcmp(left + offset, right + offset, chunk) != 0) {
            *equal = 0;
            return TF_TRANSFORM_OK;
        }
        offset += chunk;
    }
    *equal = 1;
    return tf_transform_poll_cancel(runtime, error);
}

tf_transform_code tf_transform_plan_export(
    const tf_transform_plan *plan, const tf_transform_limits_v1 *limits,
    uint8_t **out, size_t *out_len, tf_transform_error **error) {
    tf_transform_limits_v1 copied;
    cJSON *json = NULL;
    uint8_t *payload = NULL;
    size_t payload_len = 0;
    uint8_t *result = NULL;
    size_t result_len;
    uint8_t digest[32];
    tf_transform_code code;
    if (out) *out = NULL;
    if (out_len) *out_len = 0;
    tf_transform_clear_error(error);
    if (!plan || !out || !out_len)
        return tf_transform_set_error(
            error, TF_TRANSFORM_INVALID_ARGUMENT, "plan export argument is null");
    code = tf_transform_copy_limits(limits, &copied, error);
    if (code != TF_TRANSFORM_OK) return code;
    json = tf_transform_plan_to_json(plan, &copied, error);
    if (!json) return error && *error
        ? (*error)->code : TF_TRANSFORM_ALLOCATION;
    code = tf_transform_json_print_canonical(
        json, &copied, &payload, &payload_len, error);
    if (code != TF_TRANSFORM_OK) goto done;
    if (payload_len > SIZE_MAX - 52) {
        code = tf_transform_set_error(
            error, TF_TRANSFORM_RESOURCE_LIMIT, "TFTR byte count overflows");
        goto done;
    }
    result_len = 52 + payload_len;
    if ((uint64_t)result_len > copied.max_plan_bytes
        || (uint64_t)result_len > copied.max_allocation_bytes) {
        code = tf_transform_set_error(
            error, TF_TRANSFORM_RESOURCE_LIMIT, "TFTR exceeds plan byte limits");
        goto done;
    }
    result = (uint8_t *)malloc(result_len);
    if (!result) {
        code = tf_transform_set_error(
            error, TF_TRANSFORM_ALLOCATION, "TFTR allocation failed");
        goto done;
    }
    memcpy(result, "TFTR", 4);
    write_u16_le(result + 4, TF_TRANSFORM_PLAN_FORMAT);
    write_u16_le(result + 6, 0);
    write_u32_le(result + 8, 52);
    write_u64_le(result + 12, (uint64_t)payload_len);
    tf_transform_sha256(payload, payload_len, digest);
    memcpy(result + 20, digest, sizeof(digest));
    memcpy(result + 52, payload, payload_len);
    *out = result;
    *out_len = result_len;
    result = NULL;
    code = TF_TRANSFORM_OK;
done:
    free(result);
    tf_transform_bytes_free(&payload, &payload_len);
    cJSON_Delete(json);
    return code;
}

tf_transform_code tf_transform_plan_import(
    const uint8_t *bytes, size_t len, const tf_transform_runtime_v1 *runtime,
    tf_transform_plan **out, tf_transform_error **error) {
    tf_transform_runtime_copy copied;
    tf_transform_plan *plan = NULL;
    uint8_t *canonical = NULL;
    size_t canonical_len = 0;
    uint8_t digest[32];
    uint64_t payload_u64;
    size_t payload_len;
    tf_transform_fp_guard guard;
    tf_transform_code code;
    int canonical_equal = 0;
    if (out) *out = NULL;
    tf_transform_clear_error(error);
    if (!bytes || !out)
        return tf_transform_set_error(
            error, TF_TRANSFORM_INVALID_ARGUMENT, "plan import argument is null");
    code = tf_transform_copy_runtime(runtime, &copied, error);
    if (code != TF_TRANSFORM_OK) return code;
    if ((uint64_t)len > copied.limits.max_plan_bytes) return tf_transform_set_error(
        error, TF_TRANSFORM_RESOURCE_LIMIT, "TFTR exceeds plan byte limit");
    code = tf_transform_poll_cancel(&copied, error);
    if (code != TF_TRANSFORM_OK) return code;
    if (len < 52 || memcmp(bytes, "TFTR", 4) != 0)
        return tf_transform_set_error(
            error, TF_TRANSFORM_CORRUPT_PLAN, "invalid TFTR envelope");
    if (read_u16_le(bytes + 4) != TF_TRANSFORM_PLAN_FORMAT)
        return tf_transform_set_error(
            error, TF_TRANSFORM_UNSUPPORTED_VERSION,
            "unsupported TFTR format version, refit the transform");
    if (read_u16_le(bytes + 6) != 0)
        return tf_transform_set_error(
            error, TF_TRANSFORM_UNSUPPORTED_VERSION,
            "TFTR envelope flags are unsupported");
    if (read_u32_le(bytes + 8) != 52)
        return tf_transform_set_error(
            error, TF_TRANSFORM_CORRUPT_PLAN, "invalid TFTR header length");
    payload_u64 = read_u64_le(bytes + 12);
    if (payload_u64 > SIZE_MAX || payload_u64 > copied.limits.max_plan_bytes)
        return tf_transform_set_error(
            error, TF_TRANSFORM_CORRUPT_PLAN, "invalid TFTR payload length");
    payload_len = (size_t)payload_u64;
    if (payload_len > SIZE_MAX - 52 || 52 + payload_len != len)
        return tf_transform_set_error(
            error, TF_TRANSFORM_CORRUPT_PLAN, "TFTR length does not match payload");
    code = tf_transform_sha256_runtime(
        bytes + 52, payload_len, &copied, digest, error);
    if (code != TF_TRANSFORM_OK) return code;
    if (memcmp(digest, bytes + 20, sizeof(digest)) != 0)
        return tf_transform_set_error(
            error, TF_TRANSFORM_CORRUPT_PLAN, "TFTR payload hash mismatches");
    code = tf_transform_plan_from_json(
        bytes + 52, payload_len, &copied, &plan,
        &canonical, &canonical_len, error);
    if (code != TF_TRANSFORM_OK) goto done;
    if (canonical_len == payload_len)
        code = runtime_bytes_equal(
            canonical, bytes + 52, payload_len,
            &copied, &canonical_equal, error);
    if (code != TF_TRANSFORM_OK) goto done;
    if (canonical_len != payload_len || !canonical_equal) {
        code = tf_transform_set_error(
            error, TF_TRANSFORM_CORRUPT_PLAN,
            "TFTR payload is not the canonical plan encoding");
        goto done;
    }
    code = tf_transform_fp_begin(&guard, error);
    if (code != TF_TRANSFORM_OK) goto done;
    copied.fp_guard_active = 1;
    code = tf_transform_poll_cancel(&copied, error);
    copied.fp_guard_active = 0;
    tf_transform_fp_end(&guard);
    if (code != TF_TRANSFORM_OK) goto done;
    *out = plan;
    plan = NULL;
done:
    tf_transform_bytes_free(&canonical, &canonical_len);
    tf_transform_plan_release(plan);
    return code;
}
