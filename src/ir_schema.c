/*
 * ir_schema.c — Forward schema inference pass.
 *
 * Walks nodes in execution order, calling each op's infer_schema callback
 * to propagate schema information forward through the plan.
 * Best-effort and non-fatal — unknown schemas propagate as known=false.
 */

#include "internal.h"
#include "cJSON.h"
#include <stdlib.h>
#include <string.h>

#define TF_OK    0
#define TF_ERROR (-1)

static int infer_from(tf_ir_plan *plan, const tf_schema *seed) {
    if (plan->n_nodes == 0) return TF_OK;

    /* Start with an empty, unknown input schema for the first node (decoder) */
    tf_schema current = {0};
    current.known = false;

    for (size_t i = 0; i < plan->n_nodes; i++) {
        tf_ir_node *node = &plan->nodes[i];
        const tf_op_entry *entry = tf_op_registry_find(node->op);

        /* Copy current schema as this node's input */
        tf_schema_free(&node->input_schema);
        if (tf_schema_copy_checked(&node->input_schema, &current) != TF_OK) {
            tf_schema_free(&current);
            plan->schema_inferred = false;
            return TF_ERROR;
        }

        if (entry && entry->infer_schema) {
            /* Clear old output schema */
            tf_schema_free(&node->output_schema);
            /* A sampled or declared schema describes decoded columns. Only the
             * initial decoder is seeded; every transform uses its own rule. */
            int rc = i == 0 && seed && entry->kind == TF_OP_DECODER
                ? tf_schema_copy_checked(&node->output_schema, seed)
                : entry->infer_schema(node, &current, &node->output_schema);
            if (rc != TF_OK) {
                tf_schema_free(&current);
                plan->schema_inferred = false;
                return TF_ERROR;
            }

            /* Advance current to this node's output */
            tf_schema_free(&current);
            if (tf_schema_copy_checked(&current, &node->output_schema) != TF_OK) {
                plan->schema_inferred = false;
                return TF_ERROR;
            }
        } else {
            /* No schema inference available — propagate unknown */
            tf_schema_free(&node->output_schema);
            node->output_schema.known = false;
            tf_schema_free(&current);
            current.known = false;
        }
    }

    /* Store final schema (schema before encoder, i.e., last transform's output) */
    tf_schema_free(&plan->final_schema);
    if (plan->n_nodes >= 2) {
        /* The schema before the encoder is the second-to-last node's output */
        if (tf_schema_copy_checked(&plan->final_schema,
                                   &plan->nodes[plan->n_nodes - 2].output_schema) != TF_OK) {
            tf_schema_free(&current);
            plan->schema_inferred = false;
            return TF_ERROR;
        }
    } else {
        plan->final_schema.known = false;
    }

    tf_schema_free(&current);
    plan->schema_inferred = true;
    return TF_OK;
}

int tf_ir_infer_schema(tf_ir_plan *plan) {
    return infer_from(plan, NULL);
}

static const char *type_names[] = {
    "unknown", "bool", "int", "float", "string", "date", "timestamp"
};

static cJSON *schema_json(const tf_schema *schema) {
    cJSON *result = cJSON_CreateObject();
    cJSON *columns = cJSON_CreateArray();
    if (!result || !columns) { cJSON_Delete(result); cJSON_Delete(columns); return NULL; }
    if (tf_json_add_item(result, "columns", columns) != TF_OK ||
        tf_json_add_bool(result, "known", schema->known) != TF_OK) goto fail;
    if (schema->known) for (size_t c = 0; c < schema->n_cols; c++) {
        cJSON *column = cJSON_CreateObject();
        if (!column) goto fail;
        if (tf_json_add_string(column, "column", schema->col_names[c]) != TF_OK ||
            tf_json_add_string(column, "type", type_names[schema->col_types[c]]) != TF_OK) {
            cJSON_Delete(column); goto fail;
        }
        if (tf_json_add_array_item(columns, column) != TF_OK) goto fail;
    }
    return result;
fail:
    cJSON_Delete(result);
    return NULL;
}

char *tf_infer_schema(const char *plan_json, size_t plan_len,
                      const char *columns_json, size_t columns_len, char **error) {
    tf_schema seed = {0};
    cJSON *columns = NULL, *result = NULL;
    char *json = NULL;
    const char *failure = "invalid input schema";
    if (error) *error = NULL;
    if (!plan_json || (columns_len && !columns_json)) goto no_plan;
    tf_ir_plan *plan = tf_ir_from_json(plan_json, plan_len, error);
    if (!plan) return NULL;
    if (tf_ir_validate(plan) != TF_OK) {
        failure = plan->error ? plan->error : "invalid plan";
        goto fail;
    }
    if (columns_json) {
        columns = cJSON_ParseWithLength(columns_json, columns_len);
        if (!cJSON_IsArray(columns)) goto fail;
        seed.n_cols = (size_t)cJSON_GetArraySize(columns);
        seed.col_names = calloc(seed.n_cols ? seed.n_cols : 1, sizeof(char *));
        seed.col_types = calloc(seed.n_cols ? seed.n_cols : 1, sizeof(tf_type));
        if (!seed.col_names || !seed.col_types) { failure = "out of memory"; goto fail; }
        for (size_t i = 0; i < seed.n_cols; i++) {
            cJSON *column = cJSON_GetArrayItem(columns, (int)i);
            cJSON *name = cJSON_GetObjectItemCaseSensitive(column, "column");
            cJSON *type = cJSON_GetObjectItemCaseSensitive(column, "type");
            if (!cJSON_IsString(name) || !cJSON_IsString(type)) goto fail;
            int dtype = -1;
            for (int t = 0; t <= TF_TYPE_TIMESTAMP; t++) if (!strcmp(type->valuestring, type_names[t])) dtype = t;
            if (dtype < 0) goto fail;
            for (size_t c = 0; c < i; c++) if (!strcmp(seed.col_names[c], name->valuestring)) goto fail;
            seed.col_names[i] = strdup(name->valuestring);
            if (!seed.col_names[i]) { failure = "out of memory"; goto fail; }
            seed.col_types[i] = (tf_type)dtype;
        }
        seed.known = true;
    }
    tf_set_last_error(NULL);
    if (infer_from(plan, columns_json ? &seed : NULL) != TF_OK) {
        failure = tf_last_error() ? tf_last_error() : "schema inference failed";
        goto fail;
    }
    failure = "out of memory";
    result = cJSON_CreateObject();
    if (!result) goto fail;
    cJSON *steps = cJSON_CreateArray();
    if (tf_json_add_item(result, "steps", steps) != TF_OK) goto fail;
    for (size_t i = 0; i < plan->n_nodes; i++) {
        cJSON *step = cJSON_CreateObject();
        if (!step) goto fail;
        if (tf_json_add_string(step, "op", plan->nodes[i].op) != TF_OK ||
            tf_json_add_item(step, "input", schema_json(&plan->nodes[i].input_schema)) != TF_OK ||
            tf_json_add_item(step, "output", schema_json(&plan->nodes[i].output_schema)) != TF_OK) {
            cJSON_Delete(step); goto fail;
        }
        if (tf_json_add_array_item(steps, step) != TF_OK) goto fail;
    }
    json = cJSON_PrintUnformatted(result);
    if (!json) goto fail;
    goto done;
fail:
    if (error && !*error) *error = strdup(failure);
done:
    cJSON_Delete(columns); cJSON_Delete(result); tf_schema_free(&seed); tf_ir_plan_free(plan);
    return json;
no_plan:
    if (error) *error = strdup("invalid schema inference buffer");
    return NULL;
}
