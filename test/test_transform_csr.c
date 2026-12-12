#include "transform.h"
#include "cJSON.h"

#include <assert.h>
#include <math.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static tf_transform_plan *fit(const char *name, int indicator,
                             const tf_schema_view_v1 *schema,
                             const tf_table_view_v1 *table) {
    FILE *file = fopen("test/vectors/prepared_transform_v1.json", "rb");
    assert(file);
    assert(fseek(file, 0, SEEK_END) == 0);
    long length = ftell(file);
    assert(length > 0 && fseek(file, 0, SEEK_SET) == 0);
    char *bytes = malloc((size_t)length + 1);
    assert(bytes && fread(bytes, 1, (size_t)length, file) == (size_t)length);
    assert(fclose(file) == 0);
    bytes[length] = 0;
    cJSON *vectors = cJSON_Parse(bytes);
    assert(vectors);
    cJSON *spec = cJSON_GetObjectItemCaseSensitive(
        cJSON_GetObjectItemCaseSensitive(vectors, "recipes"), name);
    if (indicator) {
        cJSON *columns = cJSON_GetObjectItemCaseSensitive(spec, "columns");
        assert(cJSON_AddTrueToObject(cJSON_GetArrayItem(columns, 0), "missingIndicator"));
    }
    char *json = cJSON_PrintUnformatted(spec);
    assert(json);
    tf_transform_recipe *recipe = NULL;
    tf_transform_analyzer *analyzer = NULL;
    tf_transform_plan *plan = NULL;
    assert(tf_transform_recipe_from_json((const uint8_t *)json, strlen(json),
                                        NULL, &recipe, NULL) == TF_TRANSFORM_OK);
    assert(tf_transform_analyzer_create(recipe, schema, NULL, &analyzer, NULL) == TF_TRANSFORM_OK);
    assert(tf_transform_analyzer_push(analyzer, table, NULL) == TF_TRANSFORM_OK);
    assert(tf_transform_analyzer_finalize(analyzer, &plan, NULL) == TF_TRANSFORM_OK);
    tf_transform_analyzer_destroy(&analyzer);
    tf_transform_recipe_destroy(&recipe);
    cJSON_Delete(vectors);
    free(json);
    free(bytes);
    return plan;
}

static void compare(const tf_owned_csr_v1 *csr, const tf_owned_dense_v1 *dense) {
    assert(csr->rows == dense->rows && csr->columns == dense->columns);
    double *expanded = calloc(csr->rows * csr->columns, sizeof(double));
    assert(expanded);
    assert(csr->indptr[0] == 0 && (size_t)csr->indptr[csr->rows] == csr->nnz);
    for (size_t row = 0; row < csr->rows; ++row) {
        int32_t previous = -1;
        for (int32_t i = csr->indptr[row]; i < csr->indptr[row + 1]; ++i) {
            assert(csr->indices[i] > previous && (size_t)csr->indices[i] < csr->columns);
            previous = csr->indices[i];
            expanded[row * csr->columns + (size_t)previous] = csr->data[i];
        }
    }
    assert(memcmp(expanded, dense->data, dense->data_bytes) == 0);
    free(expanded);
}

static int cancelled(void *flag) { return *(int *)flag; }

int main(void) {
    tf_field_view_v1 field = {1, sizeof(field), TF_VIEW_FLOAT64, 0,
        (const uint8_t *)"x0", 2, (const uint8_t *)"x0", 2};
    tf_schema_view_v1 schema = {1, sizeof(schema), 1, &field, sizeof(field)};
    double values[2048];
    for (size_t i = 0; i < 2048; ++i) values[i] = (double)(i % 1024);
    tf_column_view_v1 column = {1, sizeof(column), values, sizeof(values),
        sizeof(double), NULL, 0, 0, 0};
    tf_table_view_v1 table = {1, sizeof(table), 2048, 1, &column, sizeof(column)};
    const char *recipes[] = {"categorical_none_onehot_all_zero", "numeric_none_none"};
    for (size_t kind = 0; kind < 2; ++kind) {
        tf_transform_plan *plan = fit(recipes[kind], 0, &schema, &table);
        if (kind == 1) { values[0] = -0.; values[1] = NAN; }
        tf_transform_apply *apply = NULL;
        assert(tf_transform_apply_create(plan, &schema, NULL, &apply, NULL) == TF_TRANSFORM_OK);
        for (size_t repeat = 0; repeat < 20; ++repeat) {
            tf_owned_csr_v1 csr = {0};
            tf_owned_dense_v1 dense = {0};
            assert(tf_transform_apply_run_csr(apply, &table, &csr, NULL) == TF_TRANSFORM_OK);
            assert(tf_transform_apply_run(apply, &table, &dense, NULL) == TF_TRANSFORM_OK);
            compare(&csr, &dense);
            assert(csr.data_bytes + csr.indices_bytes + csr.indptr_bytes <= 32772);
            tf_owned_csr_free(&csr);
            tf_owned_csr_free(&csr);
            tf_owned_dense_free(&dense);
        }
        tf_transform_apply_destroy(&apply);
        /* Force failure after zero, one and two CSR allocations. The whole
         * partially allocated result must be freed and its session terminal. */
        for (uint64_t allocations = 1; allocations <= 3; ++allocations) {
            tf_transform_limits_v1 limits;
            assert(tf_transform_limits_init_safe_v1(&limits, sizeof(limits)) == TF_TRANSFORM_OK);
            limits.max_allocations_per_session = allocations;
            tf_transform_runtime_v1 runtime = {0};
            runtime.abi_version = 1;
            runtime.struct_size = sizeof(runtime);
            runtime.limits = &limits;
            assert(tf_transform_apply_create(plan, &schema, &runtime, &apply, NULL) == TF_TRANSFORM_OK);
            tf_owned_csr_v1 csr;
            assert(tf_transform_apply_run_csr(apply, &table, &csr, NULL) == TF_TRANSFORM_RESOURCE_LIMIT);
            assert(!csr.data && !csr.indices && !csr.indptr);
            assert(tf_transform_apply_run_csr(apply, &table, &csr, NULL) == TF_TRANSFORM_INVALID_STATE);
            tf_transform_apply_destroy(&apply);
        }
        tf_transform_runtime_v1 runtime = {0};
        runtime.abi_version = 1;
        runtime.struct_size = sizeof(runtime);
        assert(tf_transform_apply_create(plan, &schema, &runtime, &apply, NULL) == TF_TRANSFORM_OK);
        tf_owned_csr_v1 empty;
        table.row_count = 0;
        column.data_bytes = 0;
        column.data = NULL;
        assert(tf_transform_apply_run_csr(apply, &table, &empty, NULL) == TF_TRANSFORM_OK);
        assert(empty.nnz == 0 && empty.indptr[0] == 0);
        tf_owned_csr_free(&empty);
        table.row_count = 2048;
        column.data_bytes = sizeof(values);
        column.data = values;
        tf_transform_apply_destroy(&apply);
        int cancel = 0;
        runtime.cancel = cancelled;
        runtime.cancel_user = &cancel;
        assert(tf_transform_apply_create(plan, &schema, &runtime, &apply, NULL) == TF_TRANSFORM_OK);
        cancel = 1;
        assert(tf_transform_apply_run_csr(apply, &table, &empty, NULL) == TF_TRANSFORM_CANCELLED);
        assert(!empty.data && !empty.indices && !empty.indptr);
        assert(tf_transform_apply_run_csr(apply, &table, &empty, NULL) == TF_TRANSFORM_INVALID_STATE);
        tf_transform_apply_destroy(&apply);
        tf_transform_plan_destroy(&plan);
    }
    /* Every missing row emits both the flag and a nonzero imputed value. */
    tf_transform_plan *plan = fit("numeric_median_none", 1, &schema, &table);
    tf_transform_apply *apply = NULL;
    assert(tf_transform_apply_create(plan, &schema, NULL, &apply, NULL) == TF_TRANSFORM_OK);
    for (size_t i = 0; i < table.row_count; ++i) values[i] = NAN;
    tf_owned_csr_v1 sparse;
    tf_owned_dense_v1 dense;
    assert(tf_transform_apply_run_csr(apply, &table, &sparse, NULL) == TF_TRANSFORM_OK);
    assert(tf_transform_apply_run(apply, &table, &dense, NULL) == TF_TRANSFORM_OK);
    assert(sparse.columns == 2 && sparse.nnz == 2 * table.row_count);
    assert(sparse.data[0] == 1 && sparse.data[1] == 512);
    compare(&sparse, &dense);
    tf_owned_csr_free(&sparse);
    tf_owned_dense_free(&dense);
    tf_transform_apply_destroy(&apply);
    tf_transform_plan_destroy(&plan);
    puts("prepared CSR tests: OK");
    return 0;
}
