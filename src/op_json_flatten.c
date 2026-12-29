/*
 * op_json_flatten.c -- json-extract and json-flatten append declared JSON path fields as columns per row.
 *
 * Config: {"column":"_line", "fields":[{"path":"/user/id", "name":"user_id", "type":"int"}]}
 * This is a bounded row-local flatten: output columns must be declared up front.
 */

#include "internal.h"
#include "op_options.h"
#include "cJSON.h"
#include <stdlib.h>
#include <string.h>

typedef struct {
    char   *path;
    char   *name;
    tf_type type;
} json_flatten_field;

typedef struct {
    char               *column;
    json_flatten_field *fields;
    size_t              n_fields;
} json_flatten_state;

static int set_flattened_value(tf_batch *ob, size_t row, size_t col,
                               tf_type type, const cJSON *val) {
    if (!val || cJSON_IsNull(val)) {
        return tf_batch_set_null(ob, row, col);
    }

    if (type == TF_TYPE_STRING) {
        if (cJSON_IsString(val) || (cJSON_IsNumber(val) && val->valuestring))
            return tf_batch_set_string(ob, row, col, val->valuestring);
        char *printed = cJSON_PrintUnformatted(val);
        if (!printed) return TF_ERROR;
        int rc = tf_batch_set_string(ob, row, col, printed);
        cJSON_free(printed);
        return rc;
    }
    int64_t i;
    double d;
    int b;
    if (type == TF_TYPE_INT64 && tf_json_to_int64(val, &i)) return tf_batch_set_int64(ob, row, col, i);
    if (type == TF_TYPE_FLOAT64 && tf_json_to_double(val, &d)) return tf_batch_set_float64(ob, row, col, d);
    if (type == TF_TYPE_BOOL && tf_json_to_bool(val, &b)) return tf_batch_set_bool(ob, row, col, b);
    return tf_batch_set_null(ob, row, col);
}

static int json_flatten_process(tf_step *self, tf_batch *in, tf_batch **out,
                                tf_side_channels *side) {
    (void)side;
    json_flatten_state *st = self->state;
    *out = NULL;

    const char **extra_names = NULL;
    tf_type *extra_types = NULL;
    if (st->n_fields > 0) {
        extra_names = malloc(st->n_fields * sizeof(char *));
        extra_types = malloc(st->n_fields * sizeof(tf_type));
        if (!extra_names || !extra_types) {
            free(extra_names);
            free(extra_types);
            return TF_ERROR;
        }
        for (size_t i = 0; i < st->n_fields; i++) {
            extra_names[i] = st->fields[i].name;
            extra_types[i] = st->fields[i].type;
        }
    }

    tf_batch *ob = tf_batch_create(in->n_cols + st->n_fields, in->n_rows > 0 ? in->n_rows : 1);
    if (!ob) { free(extra_names); free(extra_types); return TF_ERROR; }
    if (tf_batch_clone_with_extra_cols(ob, in, extra_names, extra_types, st->n_fields) != TF_OK) {
        tf_batch_free(ob);
        free(extra_names);
        free(extra_types);
        return TF_ERROR;
    }
    free(extra_names);
    free(extra_types);

    int ci = tf_batch_col_index(in, st->column);
    int can_parse = ci >= 0 && in->col_types[(size_t)ci] == TF_TYPE_STRING;

    for (size_t r = 0; r < in->n_rows; r++) {
        if (tf_batch_copy_row(ob, r, in, r) != TF_OK) goto fail;
        for (size_t i = 0; i < st->n_fields; i++) {
            if (tf_batch_set_null(ob, r, in->n_cols + i) != TF_OK) goto fail;
        }

        cJSON *root = NULL;
        if (can_parse && !tf_batch_is_null(in, r, (size_t)ci)) {
            const char *json = tf_batch_get_string(in, r, (size_t)ci);
            if (json && *json) {
                root = cJSON_ParseData(json, strlen(json));
                if (!root && cJSON_ParseHadAllocationFailure()) goto fail;
            }
        }
        if (root) {
            for (size_t i = 0; i < st->n_fields; i++) {
                const cJSON *val = tf_json_path_resolve(root, st->fields[i].path);
                if (set_flattened_value(ob, r, in->n_cols + i, st->fields[i].type, val) != TF_OK) {
                    cJSON_Delete(root);
                    goto fail;
                }
            }
            cJSON_Delete(root);
        }
        if (tf_batch_expose_row(ob, r) != TF_OK) goto fail;
    }

    if (ob->n_rows > 0) *out = ob;
    else tf_batch_free(ob);
    return TF_OK;

fail:
    tf_batch_free(ob);
    return TF_ERROR;
}

static int json_flatten_flush(tf_step *self, tf_batch **out, tf_side_channels *side) {
    (void)self; (void)side; *out = NULL; return TF_OK;
}

static void json_flatten_field_free(json_flatten_field *f) {
    if (!f) return;
    free(f->path);
    free(f->name);
}

static void json_flatten_state_free(json_flatten_state *st) {
    if (!st) return;
    free(st->column);
    for (size_t i = 0; i < st->n_fields; i++) json_flatten_field_free(&st->fields[i]);
    free(st->fields);
    free(st);
}

static void json_flatten_destroy(tf_step *self) {
    json_flatten_state_free(self ? self->state : NULL);
    free(self);
}

static int parse_field_spec(const char *spec, char **path, char **name, tf_type *type) {
    if (!spec) return 0;
    char *copy = strdup(spec);
    if (!copy) return 0;
    char *first = strchr(copy, ':');
    if (!first) { free(copy); return 0; }
    *first = '\0';
    char *second = strchr(first + 1, ':');
    if (second) *second = '\0';
    const char *type_s = second ? second + 1 : "string";
    tf_type parsed = tf_json_output_type(type_s);
    if (copy[0] == '\0' || first[1] == '\0' || parsed == TF_TYPE_NULL) {
        free(copy);
        return 0;
    }
    if (tf_json_path_validate(copy) != TF_OK) {
        free(copy);
        return 0;
    }
    *path = strdup(copy);
    *name = strdup(first + 1);
    *type = parsed;
    free(copy);
    return *path && *name;
}

static int init_field_from_json(const cJSON *item, json_flatten_field *field, int extract) {
    memset(field, 0, sizeof(*field));
    if (cJSON_IsString(item)) {
        return parse_field_spec(item->valuestring, &field->path, &field->name, &field->type);
    }
    if (!cJSON_IsObject(item)) return 0;
    cJSON *path_j = cJSON_GetObjectItemCaseSensitive(item, "path");
    cJSON *name_j = extract ? NULL : cJSON_GetObjectItemCaseSensitive(item, "name");
    if (!cJSON_IsString(name_j)) name_j = cJSON_GetObjectItemCaseSensitive(item, "result");
    tf_type type = tf_json_field_type(item);
    if (!cJSON_IsString(path_j) || !cJSON_IsString(name_j) ||
        (!extract && !path_j->valuestring[0]) || !name_j->valuestring[0] ||
        type == TF_TYPE_NULL) return 0;
    if (tf_json_path_validate(path_j->valuestring) != TF_OK) return 0;
    field->path = strdup(path_j->valuestring);
    field->name = strdup(name_j->valuestring);
    field->type = type;
    return field->path && field->name;
}

/* json-extract is the single-field form, also accepting the root pointer. */
static tf_step *create_projection(const cJSON *args, int extract) {
    if (!cJSON_IsObject(args)) return NULL;
    const cJSON *fields = cJSON_GetObjectItemCaseSensitive(args, "fields");
    if (!extract && (!cJSON_IsArray(fields) || !fields->child)) return NULL;

    cJSON *column_j = cJSON_GetObjectItemCaseSensitive(args, "column");
    const char *column = cJSON_IsString(column_j) && column_j->valuestring[0] != '\0'
        ? column_j->valuestring : "_line";

    int n_fields = extract ? 1 : cJSON_GetArraySize(fields);
    json_flatten_state *st = calloc(1, sizeof(json_flatten_state));
    if (!st) return NULL;
    st->column = strdup(column);
    st->fields = calloc((size_t)n_fields, sizeof(json_flatten_field));
    if (!st->column || !st->fields) { json_flatten_state_free(st); return NULL; }
    st->n_fields = (size_t)n_fields;

    const cJSON *item = extract ? args : fields->child;
    for (int i = 0; i < n_fields; i++, item = item->next) {
        if (!init_field_from_json(item, &st->fields[i], extract)) {
            json_flatten_state_free(st);
            return NULL;
        }
    }

    tf_step *step = calloc(1, sizeof(tf_step));
    if (!step) { json_flatten_state_free(st); return NULL; }
    step->process = json_flatten_process;
    step->flush = json_flatten_flush;
    step->destroy = json_flatten_destroy;
    step->state = st;
    return step;
}

tf_step *tf_json_extract_create(const cJSON *args) {
    return create_projection(args, 1);
}

tf_step *tf_json_flatten_create(const cJSON *args) {
    return create_projection(args, 0);
}
