/*
 * test_oom.c -- allocator-failure regression tests for Tranfi.
 *
 * This binary is linked with GNU ld --wrap hooks for malloc/calloc/realloc/
 * strdup/strndup. It fails one allocation at a time while compiling and running
 * representative pipelines and SQL compile paths. Under ASan/UBSan this catches
 * invalid row counters, use-after-free, double-free, and unchecked allocation/
 * write paths.
 */

#include "tranfi.h"
#include "transform.h"
#include "report.h"
#include <assert.h>
#include <errno.h>
#include <stdarg.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

void *__real_malloc(size_t size);
void *__real_calloc(size_t nmemb, size_t size);
void *__real_realloc(void *ptr, size_t size);
char *__real_strdup(const char *s);
char *__real_strndup(const char *s, size_t n);

static int oom_enabled = 0;
static size_t oom_fail_at = 0;
static size_t oom_alloc_count = 0;
static int oom_failed = 0;

static int oom_should_fail(void) {
    if (!oom_enabled) return 0;
    oom_alloc_count++;
    if (oom_alloc_count == oom_fail_at) {
        oom_failed = 1;
        return 1;
    }
    return 0;
}

static const char *oom_tmp_root(void) {
    const char *root = getenv("TRANFI_TEST_TMPDIR");
    if (root && root[0]) return root;
    root = getenv("TMPDIR");
    return (root && root[0]) ? root : "/tmp";
}

static void ensure_oom_tmp_root(void) {
    const char *root = oom_tmp_root();
    if (strcmp(root, "/tmp") == 0) return;
    if (mkdir(root, 0700) != 0 && errno != EEXIST) {
        assert(!"failed to create OOM temp root");
    }
}

static void make_oom_tmp_path(char *buf, size_t cap,
                              const char *prefix, const char *suffix) {
    ensure_oom_tmp_root();
    int n = snprintf(buf, cap, "%s/%s_%ld%s", oom_tmp_root(), prefix,
                     (long)getpid(), suffix ? suffix : "");
    assert(n > 0 && (size_t)n < cap);
}

static void format_case_dsl(char *buf, size_t cap, const char *fmt, ...) {
    va_list ap;
    va_start(ap, fmt);
    int n = vsnprintf(buf, cap, fmt, ap);
    va_end(ap);
    assert(n > 0 && (size_t)n < cap);
}

void *__wrap_malloc(size_t size) {
    if (oom_should_fail()) return NULL;
    return __real_malloc(size);
}

void *__wrap_calloc(size_t nmemb, size_t size) {
    if (oom_should_fail()) return NULL;
    return __real_calloc(nmemb, size);
}

void *__wrap_realloc(void *ptr, size_t size) {
    if (size != 0 && oom_should_fail()) return NULL;
    return __real_realloc(ptr, size);
}

char *__wrap_strdup(const char *s) {
    if (oom_should_fail()) return NULL;
    return __real_strdup(s);
}

char *__wrap_strndup(const char *s, size_t n) {
    if (oom_should_fail()) return NULL;
    return __real_strndup(s, n);
}

typedef struct oom_case {
    const char *name;
    const char *dsl;
    const char *input;
    size_t max_fail_points;
} oom_case;

typedef struct oom_sql_case {
    const char *name;
    const char *dsl;
    int expect_success;
    size_t max_fail_points;
} oom_sql_case;

static void drain_all(tf_pipeline *p) {
    uint8_t buf[512];
    for (int chan = 0; chan < TF_NUM_CHANNELS; chan++) {
        while (tf_pipeline_pull(p, chan, buf, sizeof(buf)) > 0) {}
    }
}

static int run_case_once(const oom_case *tc) {
    char *error = NULL;
    char *json = tf_compile_dsl(tc->dsl, strlen(tc->dsl), &error);
    if (!json) {
        free(error);
        return TF_ERROR;
    }

    tf_pipeline *p = tf_pipeline_create(json, strlen(json));
    tf_string_free(json);
    if (!p) {
        free(error);
        return TF_ERROR;
    }

    size_t len = strlen(tc->input);
    size_t cut = len > 3 ? 3 : len;
    int rc = TF_OK;
    if (cut > 0 && tf_pipeline_push(p, (const uint8_t *)tc->input, cut) != TF_OK) rc = TF_ERROR;
    if (rc == TF_OK && len > cut &&
        tf_pipeline_push(p, (const uint8_t *)tc->input + cut, len - cut) != TF_OK) {
        rc = TF_ERROR;
    }
    if (rc == TF_OK && tf_pipeline_finish(p) != TF_OK) rc = TF_ERROR;

    drain_all(p);
    tf_pipeline_free(p);
    free(error);
    return rc;
}

static int run_plan_capture_once(const char *json, const char *input, char *main_out,
                                 size_t main_out_cap) {
    if (main_out_cap > 0) main_out[0] = '\0';

    tf_pipeline *p = tf_pipeline_create(json, strlen(json));
    if (!p) return TF_ERROR;

    int rc = TF_OK;
    size_t len = strlen(input);
    if (tf_pipeline_push(p, (const uint8_t *)input, len) != TF_OK) rc = TF_ERROR;
    if (rc == TF_OK && tf_pipeline_finish(p) != TF_OK) rc = TF_ERROR;

    if (main_out_cap > 0) {
        size_t off = 0;
        while (off + 1 < main_out_cap) {
            size_t n = tf_pipeline_pull(p, TF_CHAN_MAIN, (uint8_t *)main_out + off,
                                        main_out_cap - off - 1);
            if (n == 0) break;
            off += n;
        }
        main_out[off] = '\0';
    }
    drain_all(p);
    tf_pipeline_free(p);
    return rc;
}

static int run_capture_once(const char *dsl, const char *input, char *main_out,
                            size_t main_out_cap) {
    char *error = NULL;
    char *json = tf_compile_dsl(dsl, strlen(dsl), &error);
    if (!json) {
        free(error);
        return TF_ERROR;
    }

    int rc = run_plan_capture_once(json, input, main_out, main_out_cap);
    tf_string_free(json);
    free(error);
    return rc;
}

static int run_json_capture_once(const char *json, const char *input, char *main_out,
                                 size_t main_out_cap) {
    return run_plan_capture_once(json, input, main_out, main_out_cap);
}

static size_t count_successful_allocs(const oom_case *tc) {
    oom_enabled = 1;
    oom_fail_at = (size_t)-1;
    oom_alloc_count = 0;
    oom_failed = 0;
    int rc = run_case_once(tc);
    oom_enabled = 0;
    assert(rc == TF_OK);
    assert(!oom_failed);
    return oom_alloc_count;
}

static void run_case_with_oom(const oom_case *tc) {
    size_t allocs = count_successful_allocs(tc);
    size_t limit = allocs;
    if (tc->max_fail_points > 0 && limit > tc->max_fail_points) limit = tc->max_fail_points;
    assert(limit > 0);

    for (size_t fail_at = 1; fail_at <= limit; fail_at++) {
        oom_enabled = 1;
        oom_fail_at = fail_at;
        oom_alloc_count = 0;
        oom_failed = 0;
        (void)run_case_once(tc);
        oom_enabled = 0;
        assert(oom_failed);
    }
}

typedef int (*oom_capture_runner)(const char *spec, const char *input,
                                  char *main_out, size_t main_out_cap);

static void run_no_silent_output_oom_with_runner(const char *name, const char *spec,
                                                 const char *input,
                                                 size_t max_fail_points,
                                                 oom_capture_runner runner) {
    char baseline[65536];
    oom_enabled = 1;
    oom_fail_at = (size_t)-1;
    oom_alloc_count = 0;
    oom_failed = 0;
    int rc = runner(spec, input, baseline, sizeof(baseline));
    oom_enabled = 0;
    if (rc != TF_OK) fprintf(stderr, "%s: baseline failed before fault injection\n", name);
    assert(rc == TF_OK);
    assert(!oom_failed);
    size_t allocs = oom_alloc_count;
    size_t limit = allocs;
    if (max_fail_points > 0 && limit > max_fail_points) limit = max_fail_points;
    assert(limit > 0);

    for (size_t fail_at = 1; fail_at <= limit; fail_at++) {
        char got[65536];
        oom_enabled = 1;
        oom_fail_at = fail_at;
        oom_alloc_count = 0;
        oom_failed = 0;
        rc = runner(spec, input, got, sizeof(got));
        oom_enabled = 0;

        if (oom_failed && rc == TF_OK && strcmp(got, baseline) != 0) {
            fprintf(stderr, "%s: silent output drift at allocation %zu\n", name, fail_at);
            fprintf(stderr, "baseline:\n%s\ngot:\n%s\n", baseline, got);
            assert(!"OOM allocation failure changed successful output");
        }
        assert(oom_failed);
    }
}

static void run_case_no_silent_output_oom(const char *name, const char *dsl,
                                          const char *input,
                                          size_t max_fail_points) {
    run_no_silent_output_oom_with_runner(name, dsl, input, max_fail_points,
                                         run_capture_once);
}

typedef struct oom_channel_capture {
    char bytes[65536];
    int truncated;
} oom_channel_capture;

typedef struct oom_all_channel_capture {
    oom_channel_capture channels[TF_NUM_CHANNELS];
} oom_all_channel_capture;

static void init_all_channel_capture(oom_all_channel_capture *out) {
    for (int chan = 0; chan < TF_NUM_CHANNELS; chan++) {
        out->channels[chan].bytes[0] = '\0';
        out->channels[chan].truncated = 0;
    }
}

static void capture_pipeline_channels(tf_pipeline *p, oom_all_channel_capture *out) {
    for (int chan = 0; chan < TF_NUM_CHANNELS; chan++) {
        size_t off = 0;
        while (off + 1 < sizeof(out->channels[chan].bytes)) {
            size_t n = tf_pipeline_pull(
                p, chan, (uint8_t *)out->channels[chan].bytes + off,
                sizeof(out->channels[chan].bytes) - off - 1);
            if (n == 0) break;
            off += n;
        }
        out->channels[chan].bytes[off] = '\0';
        uint8_t scratch[1];
        if (tf_pipeline_pull(p, chan, scratch, sizeof(scratch)) > 0) {
            out->channels[chan].truncated = 1;
        }
    }
}

static int run_capture_all_channels_once(const char *dsl, const char *input,
                                         oom_all_channel_capture *out) {
    init_all_channel_capture(out);

    char *error = NULL;
    char *json = tf_compile_dsl(dsl, strlen(dsl), &error);
    if (!json) {
        free(error);
        return TF_ERROR;
    }

    tf_pipeline *p = tf_pipeline_create(json, strlen(json));
    tf_string_free(json);
    free(error);
    if (!p) return TF_ERROR;

    int rc = TF_OK;
    size_t len = strlen(input);
    size_t cuts[] = {1, 4, 9, 17, len};
    size_t off = 0;
    for (size_t i = 0; i < sizeof(cuts) / sizeof(cuts[0]) && off < len; i++) {
        size_t n = cuts[i];
        if (n > len - off) n = len - off;
        if (tf_pipeline_push(p, (const uint8_t *)input + off, n) != TF_OK) {
            rc = TF_ERROR;
            break;
        }
        off += n;
    }
    if (rc == TF_OK && off < len &&
        tf_pipeline_push(p, (const uint8_t *)input + off, len - off) != TF_OK) {
        rc = TF_ERROR;
    }
    if (rc == TF_OK && tf_pipeline_finish(p) != TF_OK) rc = TF_ERROR;

    capture_pipeline_channels(p, out);
    tf_pipeline_free(p);
    return rc;
}

static int all_channel_captures_equal(const oom_all_channel_capture *a,
                                      const oom_all_channel_capture *b,
                                      int *diff_channel) {
    for (int chan = 0; chan < TF_NUM_CHANNELS; chan++) {
        if (a->channels[chan].truncated != b->channels[chan].truncated ||
            strcmp(a->channels[chan].bytes, b->channels[chan].bytes) != 0) {
            *diff_channel = chan;
            return 0;
        }
    }
    return 1;
}

static void run_case_no_silent_channel_oom(const char *name, const char *dsl,
                                           const char *input,
                                           size_t max_fail_points) {
    oom_all_channel_capture baseline;
    oom_enabled = 1;
    oom_fail_at = (size_t)-1;
    oom_alloc_count = 0;
    oom_failed = 0;
    int rc = run_capture_all_channels_once(dsl, input, &baseline);
    oom_enabled = 0;
    assert(rc == TF_OK);
    assert(!oom_failed);
    size_t allocs = oom_alloc_count;
    size_t limit = allocs;
    if (max_fail_points > 0 && limit > max_fail_points) limit = max_fail_points;
    assert(limit > 0);

    for (size_t fail_at = 1; fail_at <= limit; fail_at++) {
        oom_all_channel_capture got;
        oom_enabled = 1;
        oom_fail_at = fail_at;
        oom_alloc_count = 0;
        oom_failed = 0;
        rc = run_capture_all_channels_once(dsl, input, &got);
        oom_enabled = 0;

        if (oom_failed && rc == TF_OK) {
            int diff_channel = -1;
            if (!all_channel_captures_equal(&got, &baseline, &diff_channel)) {
                fprintf(stderr, "%s: silent channel drift at allocation %zu channel %d\n",
                        name, fail_at, diff_channel);
                fprintf(stderr, "baseline:\n%s\ngot:\n%s\n",
                        baseline.channels[diff_channel].bytes,
                        got.channels[diff_channel].bytes);
                assert(!"OOM allocation failure changed successful channel output");
            }
        }
        assert(oom_failed);
    }
}

static void run_json_no_silent_output_oom(const char *name, const char *json,
                                          const char *input,
                                          size_t max_fail_points) {
    run_no_silent_output_oom_with_runner(name, json, input, max_fail_points,
                                         run_json_capture_once);
}

static int run_sql_case_once(const oom_sql_case *tc) {
    char *error = NULL;
    char *sql = tf_compile_to_sql(tc->dsl, strlen(tc->dsl), &error);
    int got_success = sql != NULL;
    if (sql) tf_string_free(sql);
    free(error);
    if (tc->expect_success) return got_success ? TF_OK : TF_ERROR;
    return got_success ? TF_ERROR : TF_OK;
}

static size_t count_successful_sql_allocs(const oom_sql_case *tc) {
    oom_enabled = 1;
    oom_fail_at = (size_t)-1;
    oom_alloc_count = 0;
    oom_failed = 0;
    int rc = run_sql_case_once(tc);
    oom_enabled = 0;
    assert(rc == TF_OK);
    assert(!oom_failed);
    return oom_alloc_count;
}

static void run_sql_case_with_oom(const oom_sql_case *tc) {
    size_t allocs = count_successful_sql_allocs(tc);
    size_t limit = allocs;
    if (tc->max_fail_points > 0 && limit > tc->max_fail_points) limit = tc->max_fail_points;
    assert(limit > 0);

    for (size_t fail_at = 1; fail_at <= limit; fail_at++) {
        oom_enabled = 1;
        oom_fail_at = fail_at;
        oom_alloc_count = 0;
        oom_failed = 0;
        (void)run_sql_case_once(tc);
        oom_enabled = 0;
        assert(oom_failed);
    }
}

static char *run_report_format_once(void) {
    static const char stats_csv[] =
        "column,count,avg,min,max,stddev,median,p25,p75,distinct,hist,sample\n"
        "age,3,25,20,30,4.08,25,20,30,3,"
        "\"20:30:1,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,1,0,0,0,0,0,0,0,0,0,0,0,0,0,0,1\","
        "\"20,25,30\"\n"
        "city,3,,,,,,,,2,,\n";
    return tf_report_format(stats_csv, sizeof(stats_csv) - 1, 1);
}

static size_t count_successful_report_allocs(void) {
    oom_enabled = 1;
    oom_fail_at = (size_t)-1;
    oom_alloc_count = 0;
    oom_failed = 0;
    char *baseline = run_report_format_once();
    oom_enabled = 0;
    assert(baseline != NULL);
    free(baseline);
    assert(!oom_failed);
    return oom_alloc_count;
}

static void run_report_format_with_oom(void) {
    char *baseline = run_report_format_once();
    assert(baseline != NULL);
    size_t allocs = count_successful_report_allocs();
    assert(allocs > 0);

    for (size_t fail_at = 1; fail_at <= allocs; fail_at++) {
        oom_enabled = 1;
        oom_fail_at = fail_at;
        oom_alloc_count = 0;
        oom_failed = 0;
        char *out = run_report_format_once();
        oom_enabled = 0;
        assert(oom_failed);
        if (out) {
            assert(strcmp(out, baseline) == 0);
            free(out);
        }
    }
    free(baseline);
}

static tf_transform_code run_fixed_transform_once(int strings) {
    const char *json = "{\"columns\":[{\"categorical\":{\"encode\":{\"categories\":[{\"t\":\"f64\",\"v\":\"0000000000000000\"},{\"t\":\"f64\",\"v\":\"4000000000000000\"},{\"t\":\"f64\",\"v\":\"4014000000000000\"}],\"op\":\"onehot\",\"sentinelLabel\":null,\"unknown\":\"all_zero\"},\"impute\":{\"allMissing\":\"error\",\"constant\":null,\"op\":\"mode\"}},\"kind\":{\"maxCategories\":null,\"op\":\"declared\",\"rule\":null,\"value\":\"categorical\"},\"numeric\":null,\"sourceId\":\"x0\"}],\"format\":\"tranfi.transform-recipe\",\"outputDtype\":\"float64\",\"semanticLimits\":{\"maxOutputColumns\":65536,\"maxOutputElementsPerApply\":134217728},\"version\":1}";
    if (strings) json = "{\"columns\":[{\"categorical\":{\"encode\":{\"categories\":\"discover\",\"op\":\"onehot\",\"sentinelLabel\":null,\"unknown\":\"all_zero\"},\"impute\":{\"allMissing\":\"error\",\"constant\":null,\"op\":\"mode\"}},\"kind\":{\"maxCategories\":null,\"op\":\"declared\",\"rule\":null,\"value\":\"categorical\"},\"numeric\":null,\"sourceId\":\"x0\"}],\"format\":\"tranfi.transform-recipe\",\"outputDtype\":\"float64\",\"semanticLimits\":{\"maxOutputColumns\":65536,\"maxOutputElementsPerApply\":134217728},\"version\":1}";
    const char *text[] = {"B", "B", "C", "A"};
    double values[] = {2, 2, 99, 5};
    tf_field_view_v1 field = {
        .abi_version = 1, .struct_size = sizeof(field), .dtype = strings ? TF_VIEW_UTF8 : TF_VIEW_FLOAT64,
        .id_utf8 = (const uint8_t *)"x0", .id_bytes = 2,
        .name_utf8 = (const uint8_t *)"x0", .name_bytes = 2
    };
    tf_schema_view_v1 schema = {
        .abi_version = 1, .struct_size = sizeof(schema),
        .column_count = 1, .fields = &field, .fields_bytes = sizeof(field)
    };
    tf_column_view_v1 column = {
        .abi_version = 1, .struct_size = sizeof(column),
        .data = strings ? (const void *)text : (const void *)values,
        .data_bytes = strings ? sizeof(text) : sizeof(values),
        .stride_bytes = strings ? sizeof(char *) : sizeof(double)
    };
    tf_table_view_v1 table = {
        .abi_version = 1, .struct_size = sizeof(table), .row_count = 4,
        .column_count = 1, .columns = &column, .columns_bytes = sizeof(column)
    };
    tf_transform_recipe *recipe = NULL;
    tf_transform_analyzer *analyzer = NULL;
    tf_transform_plan *plan = NULL, *restored = NULL;
    tf_transform_apply *apply = NULL;
    tf_transform_error *error = NULL;
    tf_owned_dense_v1 dense = {0};
    uint8_t *bytes = NULL;
    size_t len = 0;
    tf_transform_code code = tf_transform_recipe_from_json(
        (const uint8_t *)json, strlen(json), NULL, &recipe, &error);
    if (code == TF_TRANSFORM_OK) code = tf_transform_analyzer_create(recipe, &schema, NULL, &analyzer, &error);
    if (code == TF_TRANSFORM_OK) code = tf_transform_analyzer_push(analyzer, &table, &error);
    if (code == TF_TRANSFORM_OK) code = tf_transform_analyzer_finalize(analyzer, &plan, &error);
    if (code == TF_TRANSFORM_OK) code = tf_transform_plan_export(plan, NULL, &bytes, &len, &error);
    if (code == TF_TRANSFORM_OK) code = tf_transform_plan_import(bytes, len, NULL, &restored, &error);
    if (code == TF_TRANSFORM_OK) code = tf_transform_apply_create(restored, &schema, NULL, &apply, &error);
    if (code == TF_TRANSFORM_OK) code = tf_transform_apply_run(apply, &table, &dense, &error);
    if (code == TF_TRANSFORM_OK) {
        const double expected[] = {0,1,0, 0,1,0, 0,0,0, 0,0,1};
        assert(dense.rows == 4 && dense.columns == 3 && dense.data_bytes == sizeof(expected));
        const double expected_text[] = {0,1,0, 0,1,0, 0,0,1, 1,0,0};
        assert(memcmp(dense.data, strings ? expected_text : expected, sizeof(expected)) == 0);
    }
    tf_owned_dense_free(&dense);
    tf_transform_apply_destroy(&apply);
    tf_transform_plan_destroy(&restored);
    tf_transform_plan_destroy(&plan);
    tf_transform_analyzer_destroy(&analyzer);
    tf_transform_recipe_destroy(&recipe);
    tf_transform_bytes_free(&bytes, &len);
    tf_transform_error_destroy(&error);
    return code;
}

static void run_fixed_transform_with_oom(int strings) {
    oom_enabled = 1;
    oom_alloc_count = 0;
    oom_fail_at = SIZE_MAX;
    assert(run_fixed_transform_once(strings) == TF_TRANSFORM_OK);
    size_t allocations = oom_alloc_count;
    assert(allocations > 0);
    for (size_t i = 1; i <= allocations; ++i) {
        oom_fail_at = i;
        oom_alloc_count = 0;
        oom_failed = 0;
        (void)run_fixed_transform_once(strings);
        assert(oom_failed);
    }
    oom_enabled = 0;
    printf("%s_dictionary: PASS (%zu allocation failure points)\n", strings ? "string" : "fixed", allocations);
}

int main(void) {
    run_fixed_transform_with_oom(0);
    run_fixed_transform_with_oom(1);
    const char *people =
        "name,age,city,score,tags,x,y,color\n"
        " Alice ,30,NY,10,a|b,1,4,red\n"
        "Bob,25,LA,20,c,2,5,blue\n"
        "Cara,35,NY,30,d|e,3,6,red\n";
    const char *expr_people =
        "id,name,age,city,score,flag\n"
        "1,Alice,30,NY,10,true\n"
        "2,Bob,25,,20,false\n"
        "3,Cara,41,SF,30,true\n"
        "4,Dan,18,LA,7,false\n";
    const char *sorted_people =
        "name,age,city,score,tags,x,y,color\n"
        "Bob,25,LA,20,c,2,5,blue\n"
        " Alice ,30,NY,10,a|b,1,4,red\n"
        "Cara,35,NY,30,d|e,3,6,red\n";
    const char *sorted_people_unmatched =
        "name,age,city,score,tags,x,y,color\n"
        "Bob,25,LA,20,c,2,5,blue\n"
        " Alice ,30,NY,10,a|b,1,4,red\n"
        "Cara,35,SF,30,d|e,3,6,red\n";
    const char *missing_people =
        "name,age,city,score\n"
        "Alice,30,NY,10\n"
        "Bob,25,NA,20\n"
        "Cara,35,LA,30\n";
    const char *series =
        "t,x,y\n"
        "1,1,10\n"
        "2,,20\n"
        "3,,30\n"
        "4,4,40\n";
    const char *dates =
        "name,d,ts,score\n"
        "Alice,2024-03-15,2024-03-15T12:34:56Z,10\n"
        "Bob,2023-12-25,2023-12-25T08:09:10Z,20\n";
    const char *reshape_dates =
        "name,full,d,score,tags,x,y,active\n"
        "Alice,Alice Smith,2024-03-15,10,a|b,1,4,true\n"
        "Bob,Bob Jones,2023-12-25,20,c,2,5,false\n"
        "Cara,Cara Stone,2024-01-02,30,d|e,3,6,true\n";
    const char *selector_people =
        "id,score_math,score_read,name,active,code\n"
        "1,90.2,80.7,Alice,true,OK\n"
        "2,70.4,95.6,Bob,false,BAD\n"
        "3,88.8,91.2,Cara,true,OK\n";
    const char *repair_rows =
        "a,b,c\n"
        "1,2\n"
        "3,4,5,6\n";
    const char *json_schema_side_rows =
        "{\"user\":{\"name\":\"Alice\",\"age\":30}}\n"
        "{\"user\":{\"name\":\"Bob\",\"age\":\"bad\"}}\n"
        "{\"other\":true}\n";
    const char *jsonl_malformed_rows =
        "{\"name\":\"Alice\",\"age\":30}\n"
        "not-json-record-long\n"
        "[1,2]\n"
        "{\"name\":\"Bob\",\"age\":25}\n";
    const char *audit_rows =
        "name,city,note,secret\n"
        "Alice,NY,NA,111\n"
        "Bob,LA,,bad\n"
        "Cara,SF,NA,12x\n";
    const char *no_header_rows =
        "# generated by upstream\n"
        "Alice,30,NY\n"
        "Bob,NA,LA\n"
        "Cara,35,SF # trailing note\n";
    const char *typed_csv_rows =
        "id,score,d,ts,flag,name\n"
        "1,1.5,2024-01-01,2024-01-01T01:02:03.123456Z,true,Alice\n"
        "2,2.25,2024-01-02,2024-01-02,false,Bob\n"
        "bad,,bad,bad,maybe,Charlie\n"
        "4,4.5,2024-01-04,2024-01-04T05:06:07Z,true,Diana\n";

    run_case_no_silent_output_oom(
        "derive_cran_expression_helpers",
        "csv batch_size=1 nulls= | derive "
        "band=case_when(col(score)<10,'low',col(score)<25,'mid','high') "
        "city2=coalesce(col(city),'unknown') "
        "code=case_match(col(city),'NY','east','LA','west','other') "
        "ok=if_all(between(col(age),18,45),inrange(col(score),7,30)) "
        "any=if_any(contains(col(name),'a'),contains(col(city),'N')) | csv",
        expr_people,
        900);
    run_case_no_silent_output_oom(
        "filter_cran_predicate_helpers",
        "csv batch_size=1 nulls= | filter "
        "\"if_any(between(col(age),20,35),contains(col(city),'S'))\" | csv",
        expr_people,
        700);
    run_case_no_silent_output_oom(
        "validate_cran_expression_helpers",
        "csv batch_size=1 nulls= | validate "
        "\"if_all(between(col(age),18,45),coalesce(col(flag),false))\" | csv",
        expr_people,
        900);
    run_case_no_silent_output_oom(
        "csv_typed_post_inference_materialization",
        "csv batch_size=2 type_errors=null | csv",
        typed_csv_rows,
        220);
    run_case_no_silent_output_oom(
        "csv_long_float_inferred_and_frozen",
        "csv batch_size=2 type_errors=null | csv",
        "x\n1.5\n1234567890123456789012345678901234567890123456789012345678901234\n"
        "1234567890123456789012345678901234567890123456789012345678901234\n",
        220);

    run_case_no_silent_output_oom(
        "csv_exact_wide_prefix",
        "csv batch_size=3 | csv",
        "x\n5\n100000000000000000000\n2.5\n",
        220);
    run_case_no_silent_output_oom(
        "csv_late_decimal",
        "csv batch_size=2 safe_integers=true | csv",
        "id,x\n9007199254740993,1\n2,2\n3,3\n4,4.5\n5,5\n",
        220);
    run_case_no_silent_output_oom(
        "csv_wide_identifiers",
        "csv batch_size=1 | csv",
        "x\n123456789012345678901\n123456789012345678902\n",
        220);

    char union_lookup_path[512];
    make_oom_tmp_path(union_lookup_path, sizeof(union_lookup_path),
                      "tranfi_oom_union_lookup", ".csv");
    FILE *union_lookup = fopen(union_lookup_path, "wb");
    assert(union_lookup);
    fputs("name,age,city,score,tags,x,y,color\n"
          "Lookup,40,SF,40,z,7,8,green\n"
          "Dup,99,NY,99,q,9,9,red\n",
          union_lookup);
    assert(fclose(union_lookup) == 0);
    char sorted_lookup_path[512];
    make_oom_tmp_path(sorted_lookup_path, sizeof(sorted_lookup_path),
                      "tranfi_oom_sorted_lookup", ".csv");
    FILE *sorted_lookup = fopen(sorted_lookup_path, "wb");
    assert(sorted_lookup);
    fputs("city\nLA\nNY\n", sorted_lookup);
    assert(fclose(sorted_lookup) == 0);
    char join_lookup_path[512];
    make_oom_tmp_path(join_lookup_path, sizeof(join_lookup_path),
                      "tranfi_oom_join_lookup", ".csv");
    FILE *join_lookup = fopen(join_lookup_path, "wb");
    assert(join_lookup);
    fputs("city,pop,region\n"
          "NY,8000,East\n"
          "NY,8100,East2\n"
          "SF,870,West\n",
          join_lookup);
    assert(fclose(join_lookup) == 0);
    char join_silent_dsl[512];
    int join_silent_n = snprintf(join_silent_dsl, sizeof(join_silent_dsl),
                                 "csv batch_size=1 | join %s on city "
                                 "max_lookup_rows=10 max_lookup_keys=10 "
                                 "max_state_bytes=1048576 max_matches_per_row=2 "
                                 "max_output_rows=10 | csv",
                                 join_lookup_path);
    assert(join_silent_n > 0 && (size_t)join_silent_n < sizeof(join_silent_dsl));
    run_case_no_silent_output_oom(
        "hash_join_left_key_materialization",
        join_silent_dsl,
        "city,name\nNY,Alice\nSF,Cara\n",
        520);
    char join_sorted_lookup_path[512];
    make_oom_tmp_path(join_sorted_lookup_path, sizeof(join_sorted_lookup_path),
                      "tranfi_oom_join_sorted_lookup", ".csv");
    FILE *join_sorted_lookup = fopen(join_sorted_lookup_path, "wb");
    assert(join_sorted_lookup);
    fputs("city,pop,region\n"
          "LA,3900,West\n"
          "NY,8000,East\n"
          "NY,8100,East2\n",
          join_sorted_lookup);
    assert(fclose(join_sorted_lookup) == 0);
    char sorted_silent_dsl[768];
    int sorted_silent_n = snprintf(sorted_silent_dsl, sizeof(sorted_silent_dsl),
                                   "csv batch_size=1 | join %s on city sorted=true "
                                   "max_matches_per_row=2 max_output_rows=16 | csv",
                                   join_sorted_lookup_path);
    assert(sorted_silent_n > 0 && (size_t)sorted_silent_n < sizeof(sorted_silent_dsl));
    run_case_no_silent_output_oom(
        "sorted_join_inner_key_materialization",
        sorted_silent_dsl,
        sorted_people,
        620);
    sorted_silent_n = snprintf(sorted_silent_dsl, sizeof(sorted_silent_dsl),
                               "csv batch_size=1 | join %s on city --left sorted=true "
                               "max_matches_per_row=2 max_output_rows=16 | csv",
                               join_sorted_lookup_path);
    assert(sorted_silent_n > 0 && (size_t)sorted_silent_n < sizeof(sorted_silent_dsl));
    run_case_no_silent_output_oom(
        "sorted_join_left_key_materialization",
        sorted_silent_dsl,
        sorted_people_unmatched,
        620);
    sorted_silent_n = snprintf(sorted_silent_dsl, sizeof(sorted_silent_dsl),
                               "csv batch_size=1 | semi-join %s on city sorted=true | csv",
                               join_sorted_lookup_path);
    assert(sorted_silent_n > 0 && (size_t)sorted_silent_n < sizeof(sorted_silent_dsl));
    run_case_no_silent_output_oom(
        "sorted_join_semi_key_materialization",
        sorted_silent_dsl,
        sorted_people,
        620);
    sorted_silent_n = snprintf(sorted_silent_dsl, sizeof(sorted_silent_dsl),
                               "csv batch_size=1 | anti-join %s on city sorted=true | csv",
                               join_sorted_lookup_path);
    assert(sorted_silent_n > 0 && (size_t)sorted_silent_n < sizeof(sorted_silent_dsl));
    run_case_no_silent_output_oom(
        "sorted_join_anti_key_materialization",
        sorted_silent_dsl,
        sorted_people_unmatched,
        620);
    char bag_lookup_path[512];
    make_oom_tmp_path(bag_lookup_path, sizeof(bag_lookup_path),
                      "tranfi_oom_bag_lookup", ".csv");
    FILE *bag_lookup = fopen(bag_lookup_path, "wb");
    assert(bag_lookup);
    fputs("city\nNY\n", bag_lookup);
    assert(fclose(bag_lookup) == 0);
    char spill_bag_lookup_path[512];
    make_oom_tmp_path(spill_bag_lookup_path, sizeof(spill_bag_lookup_path),
                      "tranfi_oom_spill_bag_lookup", ".csv");
    FILE *spill_bag_lookup = fopen(spill_bag_lookup_path, "wb");
    assert(spill_bag_lookup);
    fputs("city\nNY\nNY\nLA\n", spill_bag_lookup);
    assert(fclose(spill_bag_lookup) == 0);
    char set_silent_dsl[768];
    int set_silent_n = snprintf(set_silent_dsl, sizeof(set_silent_dsl),
                                "csv batch_size=1 | intersect %s columns=city "
                                "max_lookup_rows=10 max_lookup_keys=10 "
                                "max_output_keys=10 max_state_bytes=1048576 | csv",
                                bag_lookup_path);
    assert(set_silent_n > 0 && (size_t)set_silent_n < sizeof(set_silent_dsl));
    run_case_no_silent_output_oom(
        "set_intersect_key_materialization",
        set_silent_dsl,
        people,
        520);
    set_silent_n = snprintf(set_silent_dsl, sizeof(set_silent_dsl),
                            "csv batch_size=1 | setdiff %s columns=city "
                            "max_lookup_rows=10 max_lookup_keys=10 "
                            "max_output_keys=10 max_state_bytes=1048576 | csv",
                            bag_lookup_path);
    assert(set_silent_n > 0 && (size_t)set_silent_n < sizeof(set_silent_dsl));
    run_case_no_silent_output_oom(
        "set_setdiff_key_materialization",
        set_silent_dsl,
        people,
        520);
    set_silent_n = snprintf(set_silent_dsl, sizeof(set_silent_dsl),
                            "csv batch_size=1 | intersect-all %s columns=city "
                            "max_lookup_rows=10 max_lookup_keys=10 "
                            "max_state_bytes=1048576 | csv",
                            bag_lookup_path);
    assert(set_silent_n > 0 && (size_t)set_silent_n < sizeof(set_silent_dsl));
    run_case_no_silent_output_oom(
        "set_intersect_all_key_materialization",
        set_silent_dsl,
        people,
        520);
    set_silent_n = snprintf(set_silent_dsl, sizeof(set_silent_dsl),
                            "csv batch_size=1 | setdiff-all %s columns=city "
                            "max_lookup_rows=10 max_lookup_keys=10 "
                            "max_state_bytes=1048576 | csv",
                            bag_lookup_path);
    assert(set_silent_n > 0 && (size_t)set_silent_n < sizeof(set_silent_dsl));
    run_case_no_silent_output_oom(
        "set_setdiff_all_key_materialization",
        set_silent_dsl,
        people,
        520);
    set_silent_n = snprintf(set_silent_dsl, sizeof(set_silent_dsl),
                            "csv batch_size=1 | union %s columns=city "
                            "max_lookup_rows=10 max_lookup_bytes=4096 "
                            "max_output_keys=10 max_state_bytes=1048576 | csv",
                            union_lookup_path);
    assert(set_silent_n > 0 && (size_t)set_silent_n < sizeof(set_silent_dsl));
    run_case_no_silent_output_oom(
        "set_union_key_materialization",
        set_silent_dsl,
        people,
        520);
    sorted_silent_n = snprintf(sorted_silent_dsl, sizeof(sorted_silent_dsl),
                               "csv batch_size=1 | intersect %s columns=city sorted=true | csv",
                               sorted_lookup_path);
    assert(sorted_silent_n > 0 && (size_t)sorted_silent_n < sizeof(sorted_silent_dsl));
    run_case_no_silent_output_oom(
        "sorted_set_intersect_key_materialization",
        sorted_silent_dsl,
        sorted_people,
        520);
    sorted_silent_n = snprintf(sorted_silent_dsl, sizeof(sorted_silent_dsl),
                               "csv batch_size=1 | setdiff %s columns=city sorted=true | csv",
                               sorted_lookup_path);
    assert(sorted_silent_n > 0 && (size_t)sorted_silent_n < sizeof(sorted_silent_dsl));
    run_case_no_silent_output_oom(
        "sorted_set_setdiff_key_materialization",
        sorted_silent_dsl,
        sorted_people,
        520);
    const char *key_state_silent_rows =
        "id,city,score\n"
        "1,NY,10\n"
        "2,LA,20\n"
        "3,NY,30\n"
        "4,SF,40\n";
    const char *pivot_silent_rows =
        "id,metric,value\n"
        "1,x,10\n"
        "1,y,20\n"
        "2,x,30\n"
        "2,z,40\n";
    run_case_no_silent_output_oom(
        "frequency_key_materialization",
        "csv batch_size=1 | frequency city max_values=8 max_state_bytes=1048576 | csv",
        key_state_silent_rows,
        520);
    run_case_no_silent_output_oom(
        "onehot_category_materialization",
        "csv batch_size=1 | onehot city max_categories=8 max_state_bytes=1048576 | jsonl",
        key_state_silent_rows,
        520);
    run_case_no_silent_output_oom(
        "onehot_fixed_csv_columns",
        "csv batch_size=1 | onehot city categories=NY,LA,SF max_categories=8 max_state_bytes=1048576 | csv",
        key_state_silent_rows,
        520);
    run_case_no_silent_output_oom(
        "label_encode_category_materialization",
        "csv batch_size=1 | label-encode city max_categories=8 max_state_bytes=1048576 | csv",
        key_state_silent_rows,
        520);
    run_case_no_silent_output_oom(
        "rowid_key_materialization",
        "csv batch_size=1 | rowid city max_keys=8 max_state_bytes=1048576 | csv",
        key_state_silent_rows,
        520);
    run_case_no_silent_output_oom(
        "unique_key_materialization",
        "csv batch_size=1 | unique city max_keys=8 max_state_bytes=1048576 | csv",
        key_state_silent_rows,
        520);
    run_case_no_silent_output_oom(
        "group_agg_hash_key_materialization",
        "csv batch_size=1 | group-agg city sum:score:total count:*:rows "
        "max_groups=8 max_state_bytes=1048576 | csv",
        key_state_silent_rows,
        620);
    run_case_no_silent_output_oom(
        "group_agg_sorted_key_materialization",
        "csv batch_size=1 | group-agg city sum:score:total count:*:rows sorted=true | csv",
        sorted_people,
        620);
    run_case_no_silent_output_oom(
        "pivot_capped_materialization",
        "csv batch_size=1 | pivot metric value sum max_categories=4 | csv",
        pivot_silent_rows,
        520);
    run_case_no_silent_output_oom(
        "pivot_sorted_materialization",
        "csv batch_size=1 | pivot metric value sum categories=x,y,z sorted=true | csv",
        pivot_silent_rows,
        520);
    char sorted_union_lookup_path[512];
    make_oom_tmp_path(sorted_union_lookup_path, sizeof(sorted_union_lookup_path),
                      "tranfi_oom_sorted_union_lookup", ".csv");
    FILE *sorted_union_lookup = fopen(sorted_union_lookup_path, "wb");
    assert(sorted_union_lookup);
    fputs("name,age,city,score,tags,x,y,color\n"
          "Liam,21,LA,19,m,8,8,blue\n"
          "Nora,39,NY,33,n,9,9,red\n"
          "Sam,44,SF,41,s,10,10,green\n",
          sorted_union_lookup);
    assert(fclose(sorted_union_lookup) == 0);
    sorted_silent_n = snprintf(sorted_silent_dsl, sizeof(sorted_silent_dsl),
                               "csv batch_size=1 | union %s columns=city sorted=true | csv",
                               sorted_union_lookup_path);
    assert(sorted_silent_n > 0 && (size_t)sorted_silent_n < sizeof(sorted_silent_dsl));
    run_case_no_silent_output_oom(
        "sorted_set_union_key_materialization",
        sorted_silent_dsl,
        sorted_people,
        620);
    char stack_path[512];
    make_oom_tmp_path(stack_path, sizeof(stack_path),
                      "tranfi_oom_stack", ".csv");
    FILE *stack_file = fopen(stack_path, "wb");
    assert(stack_file);
    fputs("name,age,city,score,tags,x,y,color\n", stack_file);
    for (int i = 0; i < 1200; i++) {
        fprintf(stack_file, "Stacked%d,%d,%s,%d,z,%d,%d,%s\n",
                i, 40 + (i % 17),
                (i % 3 == 0) ? "NY" : (i % 3 == 1) ? "LA" : "SF",
                i % 101, i % 11, i % 13,
                (i % 3 == 0) ? "red" : (i % 3 == 1) ? "blue" : "green");
    }
    assert(fclose(stack_file) == 0);
    char stack_silent_dsl[512];
    int stack_silent_n = snprintf(stack_silent_dsl, sizeof(stack_silent_dsl),
                                  "csv batch_size=1 | stack %s --tag src | csv",
                                  stack_path);
    assert(stack_silent_n > 0 && (size_t)stack_silent_n < sizeof(stack_silent_dsl));
    run_case_no_silent_output_oom(
        "stack_append_stream_materialization",
        stack_silent_dsl,
        people,
        900);
    char union_all_silent_dsl[512];
    int union_all_silent_n = snprintf(union_all_silent_dsl, sizeof(union_all_silent_dsl),
                                      "csv batch_size=1 | union-all %s | csv",
                                      union_lookup_path);
    assert(union_all_silent_n > 0 &&
           (size_t)union_all_silent_n < sizeof(union_all_silent_dsl));
    run_case_no_silent_output_oom(
        "union_all_append_stream_materialization",
        union_all_silent_dsl,
        people,
        520);
    run_case_no_silent_output_oom(
        "flush_latent_blocking_materialization",
        "csv batch_size=1 | top 2 score | tail 2 | sample 2 seed=1 | "
        "normalize score | acf score 2 | csv",
        people,
        430);
    run_case_no_silent_output_oom(
        "blocking_data_prep_materialization",
        "csv batch_size=1 | interpolate x linear | normalize x audit audit_limit=2 | "
        "acf y 2 | csv",
        series,
        620);
    run_case_no_silent_output_oom(
        "data_prep_policy_modes_materialization",
        "csv batch_size=1 | interpolate missing forward missing=null | "
        "interpolate name forward on_type_error=null | normalize missing2 missing=null | "
        "normalize name on_type_error=null | csv",
        people,
        700);
    run_case_no_silent_output_oom(
        "normalize_zscore_audit_materialization",
        "csv batch_size=1 | normalize score zscore audit audit_limit=2 "
        "audit_columns=name,score audit_hash_columns=score | csv",
        people,
        620);
    run_case_no_silent_output_oom(
        "scan_profile_materialization",
        "csv batch_size=1 | scan | csv",
        people,
        430);
    run_case_no_silent_output_oom(
        "stats_distinct_hist_sample_materialization",
        "csv batch_size=1 | stats distinct,hist,sample | csv",
        people,
        520);
    /* Cross two growth boundaries in the exact quartile store. */
    char quartile_rows[1031] = "x\n";
    for (size_t i = 0; i < 130; ++i) memcpy(quartile_rows + 2 + i * 2, "1\n", 2);
    run_case_no_silent_output_oom(
        "stats_exact_quartiles", "csv | stats median exact_limit=130 | csv",
        quartile_rows, 520);
    for (size_t i = 130; i < 514; ++i) memcpy(quartile_rows + 2 + i * 2, "1\n", 2);
    run_case_no_silent_output_oom(
        "stats_compacted_quartiles", "csv | stats median | csv",
        quartile_rows, 800);
    char large_audit_cell[401];
    memset(large_audit_cell, 'x', 400);
    large_audit_cell[400] = '\0';
    char large_audit_rows[512];
    int large_audit_n = snprintf(large_audit_rows, sizeof(large_audit_rows),
                                 "note\n%s\n", large_audit_cell);
    assert(large_audit_n > 0 && (size_t)large_audit_n < sizeof(large_audit_rows));
    run_case_no_silent_channel_oom(
        "filter_audit_side_channel_materialization",
        "csv batch_size=1 | filter \"col(age) >= 30\" audit audit_limit=2 | csv",
        people,
        360);
    run_case_no_silent_channel_oom(
        "audit_large_cell_cap_side_channel_materialization",
        "csv batch_size=1 | filter \"false\" audit audit_limit=1 "
        "audit_max_cell_bytes=300 | csv",
        large_audit_rows,
        420);
    run_case_no_silent_channel_oom(
        "quality_side_channel_materialization",
        "csv batch_size=1 | validate \"col(age) > 25\" audit audit_limit=2 | "
        "assert \"col(score) >= 20\" action=warn audit audit_limit=2 | "
        "schema name:string age:int city:string values=city:NY,LA "
        "mode=warn audit audit_limit=2 | csv",
        people,
        760);
    run_case_no_silent_channel_oom(
        "tee_samples_side_channel_materialization",
        "csv batch_size=1 | tee \"col(score) >= 10\" channel=samples "
        "columns=name,city limit=2 audit_columns=name | csv",
        people,
        520);
    run_case_no_silent_channel_oom(
        "quarantine_errors_side_channel_materialization",
        "csv batch_size=1 | quarantine \"col(city) == 'SF'\" name=sf_rows "
        "message=blocked audit audit_limit=2 | csv",
        people,
        440);
    run_case_no_silent_channel_oom(
        "csv_repair_audit_side_channel_materialization",
        "csv batch_size=1 mode=repair max_error_bytes=8 audit audit_limit=2 | csv",
        repair_rows,
        420);
    run_case_no_silent_channel_oom(
        "json_schema_audit_side_channel_materialization",
        "text | json-schema required=user types=user:object mode=filter "
        "audit audit_limit=2 | csv",
        json_schema_side_rows,
        520);
    run_case_no_silent_channel_oom(
        "jsonl_malformed_warn_side_channel_materialization",
        "jsonl batch_size=1 on_error=warn max_error_bytes=8 | csv",
        jsonl_malformed_rows,
        560);
    run_case_no_silent_channel_oom(
        "jsonl_malformed_quarantine_side_channel_materialization",
        "jsonl batch_size=1 on_error=quarantine max_error_bytes=8 | csv",
        jsonl_malformed_rows,
        560);
    run_case_no_silent_channel_oom(
        "frequency_overflow_side_channel_materialization",
        "csv batch_size=1 | frequency city max_values=1 overflow=other "
        "audit audit_limit=2 | csv",
        people,
        560);
    run_case_no_silent_channel_oom(
        "cast_audit_side_channel_materialization",
        "csv batch_size=1 | cast age=int on_error=null audit audit_limit=3 "
        "audit_columns=name,age audit_redact=age | csv",
        people,
        620);
    run_case_no_silent_channel_oom(
        "normalize_audit_side_channel_materialization",
        "csv batch_size=1 | normalize score zscore audit audit_limit=2 "
        "audit_columns=name,score audit_hash_columns=score | csv",
        people,
        620);
    char rules_path[512];
    make_oom_tmp_path(rules_path, sizeof(rules_path),
                      "tranfi_oom_rules", ".json");
    FILE *rules_file = fopen(rules_path, "wb");
    assert(rules_file);
    fputs("{\"name\":\"quality_file\",\"audit\":true,\"audit_limit\":3,"
          "\"warn_failure_rate\":0.25,\"rules\":["
          "{\"name\":\"score_nonnegative\",\"expr\":\"col('score_math') >= 0\","
          "\"message\":\"score must be nonnegative\"},"
          "{\"name\":\"read_under_90\",\"expr\":\"col('score_read') < 90\"}"
          "]}",
          rules_file);
    assert(fclose(rules_file) == 0);
    char spill_root[512];
    make_oom_tmp_path(spill_root, sizeof(spill_root),
                      "tranfi_oom_spill_root", "");
    remove(spill_root);
    if (mkdir(spill_root, 0700) != 0 && errno != EEXIST) {
        assert(!"failed to create OOM spill root");
    }
    char spill_group_agg_dsl[512];
    int spill_group_agg_n = snprintf(
        spill_group_agg_dsl,
        sizeof(spill_group_agg_dsl),
        "csv batch_size=1 | group-agg city sum:score:total count:*:rows "
        "spill_dir=%s spill_run_rows=2 spill_output_rows=2 | csv",
        spill_root);
    assert(spill_group_agg_n > 0 &&
           (size_t)spill_group_agg_n < sizeof(spill_group_agg_dsl));
    run_case_no_silent_output_oom(
        "group_agg_spill_key_materialization",
        spill_group_agg_dsl,
        key_state_silent_rows,
        620);
    char spill_pivot_dsl[512];
    int spill_pivot_n = snprintf(
        spill_pivot_dsl,
        sizeof(spill_pivot_dsl),
        "csv batch_size=1 | pivot metric value sum max_categories=4 "
        "spill_dir=%s spill_run_rows=2 spill_output_rows=2 | csv",
        spill_root);
    assert(spill_pivot_n > 0 &&
           (size_t)spill_pivot_n < sizeof(spill_pivot_dsl));
    run_case_no_silent_output_oom(
        "pivot_spill_materialization",
        spill_pivot_dsl,
        pivot_silent_rows,
        520);
    char spill_join_dsl[768];
    int spill_join_n = snprintf(
        spill_join_dsl,
        sizeof(spill_join_dsl),
        "csv batch_size=1 | join %s on city max_matches_per_row=2 "
        "spill_dir=%s spill_run_rows=2 spill_output_rows=2 | csv",
        join_lookup_path,
        spill_root);
    assert(spill_join_n > 0 && (size_t)spill_join_n < sizeof(spill_join_dsl));
    run_case_no_silent_output_oom(
        "spill_join_inner_key_materialization",
        spill_join_dsl,
        people,
        700);
    spill_join_n = snprintf(
        spill_join_dsl,
        sizeof(spill_join_dsl),
        "csv batch_size=1 | join %s on city --left max_matches_per_row=2 "
        "spill_dir=%s spill_run_rows=2 spill_output_rows=2 | csv",
        join_lookup_path,
        spill_root);
    assert(spill_join_n > 0 && (size_t)spill_join_n < sizeof(spill_join_dsl));
    run_case_no_silent_output_oom(
        "spill_join_left_key_materialization",
        spill_join_dsl,
        people,
        740);
    spill_join_n = snprintf(
        spill_join_dsl,
        sizeof(spill_join_dsl),
        "csv batch_size=1 | semi-join %s on city "
        "spill_dir=%s spill_run_rows=2 spill_output_rows=2 | csv",
        join_lookup_path,
        spill_root);
    assert(spill_join_n > 0 && (size_t)spill_join_n < sizeof(spill_join_dsl));
    run_case_no_silent_output_oom(
        "spill_join_semi_key_materialization",
        spill_join_dsl,
        people,
        640);
    spill_join_n = snprintf(
        spill_join_dsl,
        sizeof(spill_join_dsl),
        "csv batch_size=1 | anti-join %s on city "
        "spill_dir=%s spill_run_rows=2 spill_output_rows=2 | csv",
        join_lookup_path,
        spill_root);
    assert(spill_join_n > 0 && (size_t)spill_join_n < sizeof(spill_join_dsl));
    run_case_no_silent_output_oom(
        "spill_join_anti_key_materialization",
        spill_join_dsl,
        people,
        640);
    char spill_set_dsl[768];
    int spill_set_n = snprintf(
        spill_set_dsl,
        sizeof(spill_set_dsl),
        "csv batch_size=1 | intersect %s columns=city "
        "spill_dir=%s spill_run_rows=2 spill_output_rows=2 | csv",
        spill_bag_lookup_path,
        spill_root);
    assert(spill_set_n > 0 && (size_t)spill_set_n < sizeof(spill_set_dsl));
    run_case_no_silent_output_oom(
        "spill_set_intersect_key_materialization",
        spill_set_dsl,
        people,
        640);
    spill_set_n = snprintf(
        spill_set_dsl,
        sizeof(spill_set_dsl),
        "csv batch_size=1 | setdiff %s columns=city "
        "spill_dir=%s spill_run_rows=2 spill_output_rows=2 | csv",
        spill_bag_lookup_path,
        spill_root);
    assert(spill_set_n > 0 && (size_t)spill_set_n < sizeof(spill_set_dsl));
    run_case_no_silent_output_oom(
        "spill_set_setdiff_key_materialization",
        spill_set_dsl,
        people,
        640);
    spill_set_n = snprintf(
        spill_set_dsl,
        sizeof(spill_set_dsl),
        "csv batch_size=1 | intersect-all %s columns=city "
        "spill_dir=%s spill_run_rows=2 spill_output_rows=2 | csv",
        spill_bag_lookup_path,
        spill_root);
    assert(spill_set_n > 0 && (size_t)spill_set_n < sizeof(spill_set_dsl));
    run_case_no_silent_output_oom(
        "spill_set_intersect_all_key_materialization",
        spill_set_dsl,
        people,
        640);
    spill_set_n = snprintf(
        spill_set_dsl,
        sizeof(spill_set_dsl),
        "csv batch_size=1 | setdiff-all %s columns=city "
        "spill_dir=%s spill_run_rows=2 spill_output_rows=2 | csv",
        spill_bag_lookup_path,
        spill_root);
    assert(spill_set_n > 0 && (size_t)spill_set_n < sizeof(spill_set_dsl));
    run_case_no_silent_output_oom(
        "spill_set_setdiff_all_key_materialization",
        spill_set_dsl,
        people,
        640);
    spill_set_n = snprintf(
        spill_set_dsl,
        sizeof(spill_set_dsl),
        "csv batch_size=1 | union %s columns=city "
        "spill_dir=%s spill_run_rows=2 spill_output_rows=2 | csv",
        union_lookup_path,
        spill_root);
    assert(spill_set_n > 0 && (size_t)spill_set_n < sizeof(spill_set_dsl));
    run_case_no_silent_output_oom(
        "spill_set_union_key_materialization",
        spill_set_dsl,
        people,
        700);
    char spill_sort_plan[1024];
    int spill_sort_n = snprintf(
        spill_sort_plan,
        sizeof(spill_sort_plan),
        "{\"steps\":["
        "{\"op\":\"codec.csv.decode\",\"args\":{\"batch_size\":1}},"
        "{\"op\":\"sort\",\"args\":{\"columns\":[{\"name\":\"score\",\"desc\":false}],"
        "\"spill_dir\":\"%s\",\"spill_run_rows\":2,\"spill_output_rows\":2}},"
        "{\"op\":\"codec.csv.encode\",\"args\":{}}]}",
        spill_root);
    assert(spill_sort_n > 0 && (size_t)spill_sort_n < sizeof(spill_sort_plan));
    run_json_no_silent_output_oom(
        "spill_sort_key_materialization",
        spill_sort_plan,
        sorted_people,
        360);

    char validate_rules_file_dsl[1024];
    format_case_dsl(validate_rules_file_dsl, sizeof(validate_rules_file_dsl),
                    "csv batch_size=1 | validate rules_file=%s | csv",
                    rules_path);
    char stack_file_dsl[1024];
    format_case_dsl(stack_file_dsl, sizeof(stack_file_dsl),
                    "csv batch_size=1 | stack %s --tag src | csv",
                    stack_path);
    char spill_unique_case_dsl[1024];
    format_case_dsl(spill_unique_case_dsl, sizeof(spill_unique_case_dsl),
                    "csv batch_size=1 | unique city spill_dir=%s "
                    "spill_run_rows=2 spill_output_rows=2 | csv",
                    spill_root);
    char spill_group_agg_case_dsl[1024];
    format_case_dsl(spill_group_agg_case_dsl, sizeof(spill_group_agg_case_dsl),
                    "csv batch_size=1 | group-agg city sum:score:total "
                    "count:*:rows spill_dir=%s spill_run_rows=2 "
                    "spill_output_rows=2 | csv",
                    spill_root);
    char spill_pivot_case_dsl[1024];
    format_case_dsl(spill_pivot_case_dsl, sizeof(spill_pivot_case_dsl),
                    "csv batch_size=1 | pivot color score sum categories=red,blue "
                    "max_categories=4 sorted=false spill_dir=%s "
                    "spill_memory_bytes=4096 spill_run_rows=2 "
                    "spill_output_rows=2 | csv",
                    spill_root);
    char spill_filtering_join_case_dsl[1024];
    format_case_dsl(spill_filtering_join_case_dsl,
                    sizeof(spill_filtering_join_case_dsl),
                    "csv batch_size=1 | semi-join %s on city spill_dir=%s "
                    "spill_run_rows=2 spill_output_rows=2 | csv",
                    join_lookup_path, spill_root);
    char spill_anti_join_case_dsl[1024];
    format_case_dsl(spill_anti_join_case_dsl, sizeof(spill_anti_join_case_dsl),
                    "csv batch_size=1 | anti-join %s on city spill_dir=%s "
                    "spill_run_rows=2 spill_output_rows=2 | csv",
                    join_lookup_path, spill_root);
    char spill_mutating_join_case_dsl[1280];
    format_case_dsl(spill_mutating_join_case_dsl,
                    sizeof(spill_mutating_join_case_dsl),
                    "csv batch_size=1 | join %s on city max_matches_per_row=2 "
                    "spill_dir=%s spill_memory_bytes=4096 spill_run_rows=2 "
                    "spill_output_rows=2 | csv",
                    join_lookup_path, spill_root);
    char hash_mutating_join_case_dsl[1280];
    format_case_dsl(hash_mutating_join_case_dsl,
                    sizeof(hash_mutating_join_case_dsl),
                    "csv batch_size=1 | join %s on city max_lookup_rows=8 "
                    "max_lookup_keys=8 max_lookup_bytes=4096 "
                    "max_state_bytes=32768 max_matches_per_row=2 "
                    "max_output_rows=16 | csv",
                    join_lookup_path);
    char hash_filtering_join_case_dsl[1024];
    format_case_dsl(hash_filtering_join_case_dsl,
                    sizeof(hash_filtering_join_case_dsl),
                    "csv batch_size=1 | semi-join %s on city max_lookup_rows=8 "
                    "max_lookup_keys=8 max_lookup_bytes=4096 | csv",
                    join_lookup_path);
    char hash_left_join_nulls_case_dsl[1280];
    format_case_dsl(hash_left_join_nulls_case_dsl,
                    sizeof(hash_left_join_nulls_case_dsl),
                    "csv batch_size=1 | join %s on city --left max_lookup_rows=8 "
                    "max_lookup_keys=8 max_lookup_bytes=4096 "
                    "max_matches_per_row=2 max_output_rows=16 | csv",
                    join_lookup_path);
    char sorted_mutating_join_case_dsl[1024];
    format_case_dsl(sorted_mutating_join_case_dsl,
                    sizeof(sorted_mutating_join_case_dsl),
                    "csv batch_size=1 | join %s on city sorted=true "
                    "max_matches_per_row=2 max_output_rows=16 | csv",
                    join_sorted_lookup_path);
    char sorted_left_join_nulls_case_dsl[1024];
    format_case_dsl(sorted_left_join_nulls_case_dsl,
                    sizeof(sorted_left_join_nulls_case_dsl),
                    "csv batch_size=1 | join %s on city --left sorted=true "
                    "max_matches_per_row=2 max_output_rows=16 | csv",
                    join_sorted_lookup_path);
    char sorted_filtering_joins_case_dsl[1024];
    format_case_dsl(sorted_filtering_joins_case_dsl,
                    sizeof(sorted_filtering_joins_case_dsl),
                    "csv batch_size=1 | semi-join %s on city sorted=true | csv",
                    join_sorted_lookup_path);
    char sorted_anti_join_case_dsl[1024];
    format_case_dsl(sorted_anti_join_case_dsl,
                    sizeof(sorted_anti_join_case_dsl),
                    "csv batch_size=1 | anti-join %s on city sorted=true | csv",
                    join_sorted_lookup_path);
    char hash_set_schema_capture_case_dsl[1280];
    format_case_dsl(hash_set_schema_capture_case_dsl,
                    sizeof(hash_set_schema_capture_case_dsl),
                    "csv batch_size=1 | intersect %s columns=city "
                    "max_lookup_rows=8 max_lookup_keys=8 "
                    "max_lookup_bytes=4096 max_output_keys=8 "
                    "max_state_bytes=32768 | csv",
                    union_lookup_path);
    char sorted_set_schema_capture_case_dsl[1024];
    format_case_dsl(sorted_set_schema_capture_case_dsl,
                    sizeof(sorted_set_schema_capture_case_dsl),
                    "csv batch_size=1 | intersect %s columns=city sorted=true | csv",
                    sorted_lookup_path);
    char hash_bag_set_modes_case_dsl[1280];
    format_case_dsl(hash_bag_set_modes_case_dsl,
                    sizeof(hash_bag_set_modes_case_dsl),
                    "csv batch_size=1 | intersect-all %s columns=city "
                    "max_lookup_keys=8 max_lookup_bytes=4096 | "
                    "setdiff-all %s columns=city max_lookup_keys=8 "
                    "max_lookup_bytes=4096 | csv",
                    bag_lookup_path, bag_lookup_path);
    char hash_setdiff_mode_case_dsl[1024];
    format_case_dsl(hash_setdiff_mode_case_dsl,
                    sizeof(hash_setdiff_mode_case_dsl),
                    "csv batch_size=1 | setdiff %s columns=city "
                    "max_lookup_keys=8 max_output_keys=8 | csv",
                    union_lookup_path);
    char sorted_bag_set_modes_case_dsl[1280];
    format_case_dsl(sorted_bag_set_modes_case_dsl,
                    sizeof(sorted_bag_set_modes_case_dsl),
                    "csv batch_size=1 | intersect-all %s columns=city sorted=true | "
                    "setdiff-all %s columns=city sorted=true | csv",
                    sorted_lookup_path, sorted_lookup_path);
    char sorted_setdiff_mode_case_dsl[1024];
    format_case_dsl(sorted_setdiff_mode_case_dsl,
                    sizeof(sorted_setdiff_mode_case_dsl),
                    "csv batch_size=1 | setdiff %s columns=city sorted=true | csv",
                    sorted_lookup_path);
    char spill_set_schema_capture_case_dsl[1280];
    format_case_dsl(spill_set_schema_capture_case_dsl,
                    sizeof(spill_set_schema_capture_case_dsl),
                    "csv batch_size=1 | intersect %s columns=city spill_dir=%s "
                    "spill_memory_bytes=4096 spill_run_rows=16 "
                    "spill_output_rows=16 | csv",
                    union_lookup_path, spill_root);
    char spill_setdiff_schema_capture_case_dsl[1280];
    format_case_dsl(spill_setdiff_schema_capture_case_dsl,
                    sizeof(spill_setdiff_schema_capture_case_dsl),
                    "csv batch_size=1 | setdiff %s columns=city spill_dir=%s "
                    "spill_run_rows=16 spill_output_rows=16 | csv",
                    union_lookup_path, spill_root);
    char spill_bag_set_schema_capture_case_dsl[1280];
    format_case_dsl(spill_bag_set_schema_capture_case_dsl,
                    sizeof(spill_bag_set_schema_capture_case_dsl),
                    "csv batch_size=1 | intersect-all %s columns=city "
                    "spill_dir=%s spill_run_rows=16 spill_output_rows=16 | csv",
                    bag_lookup_path, spill_root);
    char spill_bag_setdiff_schema_capture_case_dsl[1280];
    format_case_dsl(spill_bag_setdiff_schema_capture_case_dsl,
                    sizeof(spill_bag_setdiff_schema_capture_case_dsl),
                    "csv batch_size=1 | setdiff-all %s columns=city "
                    "spill_dir=%s spill_run_rows=16 spill_output_rows=16 | csv",
                    bag_lookup_path, spill_root);
    char union_schema_capture_case_dsl[1024];
    format_case_dsl(union_schema_capture_case_dsl,
                    sizeof(union_schema_capture_case_dsl),
                    "csv batch_size=1 | union %s columns=city max_output_keys=8 | csv",
                    union_lookup_path);
    char union_all_append_case_dsl[1024];
    format_case_dsl(union_all_append_case_dsl, sizeof(union_all_append_case_dsl),
                    "csv batch_size=1 | union-all %s | csv",
                    union_lookup_path);
    char sorted_union_schema_capture_case_dsl[1024];
    format_case_dsl(sorted_union_schema_capture_case_dsl,
                    sizeof(sorted_union_schema_capture_case_dsl),
                    "csv batch_size=1 | union %s columns=city sorted=true | csv",
                    sorted_union_lookup_path);
    char spill_union_schema_capture_case_dsl[1280];
    format_case_dsl(spill_union_schema_capture_case_dsl,
                    sizeof(spill_union_schema_capture_case_dsl),
                    "csv batch_size=1 | union %s columns=city spill_dir=%s "
                    "spill_run_rows=16 spill_output_rows=16 | csv",
                    union_lookup_path, spill_root);
    char sql_join_rowid_window_dsl[1024];
    format_case_dsl(sql_join_rowid_window_dsl, sizeof(sql_join_rowid_window_dsl),
                    "csv | join %s on city --left | rowid city | "
                    "rolling-mean score 2 mean2 | csv",
                    join_lookup_path);

    const oom_case cases[] = {
        {
            "row_local_audit_select",
            "csv batch_size=1 | filter \"col(age) >= 30\" audit audit_limit=2 | select name,age,city | csv",
            people,
            220
        },
        {
            "row_local_head_rename_split",
            "csv batch_size=1 | rename name=full_name | split full_name \" \" first,last | skip 1 | head 2 | csv",
            people,
            280
        },
        {
            "csv_codec_policies",
            "csv batch_size=1 header=false comment=# skip_empty_rows=true trim_ws=false nulls=NA quoted_nulls=false max_columns=8 n_max=3 | select col1,col2,col3 | csv",
            no_header_rows,
            360
        },
        {
            "dsl_codec_validate_audit_args",
            "csv batch_size=1 audit audit_limit=2 | validate rule=adult:col(age)>=18 audit audit_columns=name,city audit_hash_columns=name max_failure_rate=1 warn_failure_rate=0.5 name=quality_gate message=ok | csv",
            people,
            560
        },
        {
            "dsl_quality_builder_args",
            "csv batch_size=1 | tee \"col(score) >= 10\" channel=stats columns=name,city limit=2 every=1 include_row=false audit_hash_columns=name audit_max_bytes=256 | assert aggregate=missing_rate:score op=<= value=0.5 tolerance=0.01 rel=false action=warn name=score_missing audit audit_columns=name,score audit_redact=score audit_max_cell_bytes=16 | schema columns=name:string,city:string,score:number required=name values=city:NY,LA min=score:0 allow_extra_columns=false mode=annotate result=schema_ok audit audit_include_row=false audit_columns=name,city audit_hash_columns=city max_regex_pattern_bytes=64 max_regex_cell_bytes=128 | quarantine \"col(city) == 'SF'\" name=sf_rows message=blocked audit audit_include_row=false | csv",
            people,
            760
        },
        {
            "dsl_rowlocal_builder_args",
            "csv batch_size=1 | source-name source default=unknown | rename name=full_name,city=town | derive score2=col(score)*2 | across columns=full_name fn=upper replace=false names={col}_{fn} | relocate full_name_upper after=full_name | select source,full_name,full_name_upper,town,score2 | stats count,missing | csv",
            people,
            640
        },
        {
            "dsl_rank_key_builder_args",
            "csv batch_size=1 | sort -score | head 3 | bottom-k 2 age | slice-min score n=2 with_ties=false | slice-max age 2 with_ties=false | unique city,name sorted=false max_keys=8 max_state_bytes=32768 | group-agg city sum:score:total count:*:rows sorted=false max_groups=8 max_state_bytes=32768 | frequency city max_values=2 max_state_bytes=32768 overflow=other other=OTHER audit audit_limit=2 | csv",
            people,
            920
        },
        {
            "dsl_reshape_window_builder_args",
            "csv batch_size=1 | replace --regex name \"^A\" A audit audit_limit=2 | clip score min=0 max=100 | bin score 10 20 30 missing=null on_type_error=null | datetime d extract=year,month missing=null on_type_error=null | explode tags \"|\" max_tokens_per_row=4 max_token_bytes=16 max_output_rows_per_input_row=4 max_output_rows_per_batch=24 | split full \" \" first last | unpivot x y max_output_rows_per_input_row=2 max_output_rows_per_batch=64 | window score 2 sum score_win missing=null on_type_error=null | rolling-any active 2 active_any nulls=propagate | rolling-sum score 2 score_roll missing=null on_type_error=null | step score running-sum score_run | flatten | csv",
            reshape_dates,
            900
        },
        {
            "simple_suffix_constructor_args",
            "csv batch_size=1 | grep -v NOPE name | clip score min=0 max=100 | bin score 15 | lag score 1 | shift score offset=1 type=lead | csv",
            people,
            520
        },
        {
            "generated_suffix_constructor_args",
            "csv batch_size=1 | ewma score 0.5 | anomaly score 2 | diff score | step score running-sum | rolling-sum score 2 | rolling-mean score 2 | rolling-min score 2 | rolling-max score 2 | rolling-any active 2 | label-encode city max_categories=8 | csv",
            people,
            760
        },
        {
            "datetime_group_agg_generated_schema_args",
            "csv batch_size=1 | datetime d extract=year,month missing=null on_type_error=null | group-agg active sum:score max_groups=8 | csv",
            reshape_dates,
            840
        },
        {
            "csv_strict_good_rows",
            "csv batch_size=1 mode=strict max_record_bytes=96 max_columns=16 | csv",
            people,
            320
        },
        {
            "row_selection_aliases",
            "csv batch_size=1 | reorder city,name,score | dedup city max_keys=8 | slice-head n=3 | slice-tail 2 | csv",
            people,
            340
        },
        {
            "row_local_hash",
            "csv batch_size=1 | hash name,city | csv",
            people,
            220
        },
        {
            "selector_across_relocate",
            "csv batch_size=1 | across starts_with(score_) round replace=false names={col}_{fn} | select all_of(id,name),any_of(score_math_round,missing),starts_with(score_) | relocate starts_with(score_) after=name | csv",
            selector_people,
            520
        },
        {
            "derive_cast_replace",
            "csv batch_size=1 nulls=NA | trim name | fill-null city=unknown | cast age=float | clip age min=20 max=40 | replace city LA LosAngeles | derive doubled=col(score)*2 | csv",
            people,
            260
        },
        {
            "cast_fail_policy_valid",
            "csv batch_size=1 | cast age=int on_error=fail audit audit_limit=2 | csv",
            people,
            360
        },
        {
            "regex_replace_audit",
            "csv batch_size=1 | replace --regex name \"A.*e\" X audit audit_limit=2 audit_hash_columns=name | csv",
            people,
            420
        },
        {
            "fill_down_bin",
            "csv batch_size=1 nulls=NA | fill-down city | bin score 15,25 | csv",
            missing_people,
            260
        },
        {
            "bounded_state_time_series",
            "csv batch_size=1 | lag age 1 | lead age 1 | shift age 2 age_next type=lead | rolling-sum age 2 sum2 | rolling-mean score 2 mean2 | rolling-min score 2 min2 | rolling-max score 2 max2 | rolling-any score 2 any_score | ewma score 0.5 | anomaly score 2 | step score running-sum score_run | diff score | csv",
            people,
            520
        },
        {
            "boolean_rolling_aliases",
            "csv batch_size=1 | rolling-all active 2 all_active nulls=false | rolling-any active 2 any_active nulls=propagate | csv",
            selector_people,
            300
        },
        {
            "reshape_expand",
            "csv batch_size=1 | explode tags | unpivot x,y max_output_rows_per_batch=20 | csv",
            people,
            260
        },
        {
            "guarded_reshape_caps",
            "csv batch_size=1 | explode tags \"|\" max_tokens_per_row=4 max_token_bytes=16 max_output_rows_per_input_row=4 max_output_rows_per_batch=24 | unpivot x,y max_output_rows_per_input_row=2 max_output_rows_per_batch=24 | csv",
            people,
            360
        },
        {
            "key_state_ops",
            "csv batch_size=1 | rowid city | unique city max_keys=8 | group-agg city sum:score:total count:*:rows max_groups=8 | csv",
            people,
            320
        },
        {
            "key_state_unique",
            "csv batch_size=1 | unique city max_keys=8 | csv",
            people,
            260
        },
        {
            "key_state_unique_approx",
            "csv batch_size=1 | unique city mode=approx bloom_bytes=4096 bloom_hashes=3 | csv",
            people,
            300
        },
        {
            "key_state_dedup_approx",
            "csv batch_size=1 | dedup city --approx bloom_bytes=4096 bloom_hashes=3 | csv",
            people,
            300
        },
        {
            "key_state_frequency_approx",
            "csv batch_size=1 | frequency city mode=approx max_values=3 | csv",
            people,
            300
        },
        {
            "category_ops",
            "csv batch_size=1 | frequency city max_values=8 | onehot color max_categories=8 | label-encode city city_id max_categories=8 | csv",
            people,
            320
        },
        {
            "state_byte_caps",
            "csv batch_size=1 | rowid city result=city_row max_state_bytes=4096 | frequency city max_state_bytes=4096 | onehot color max_state_bytes=4096 | label-encode city city_code max_state_bytes=4096 | csv",
            people,
            520
        },
        {
            "category_declared_unknowns",
            "csv batch_size=1 | onehot color categories=red,blue unknown=other | label-encode city city_id categories=LA,NY unknown=null | csv",
            people,
            420
        },
        {
            "data_quality_audit",
            "csv batch_size=1 | validate \"col(age) > 25\" audit audit_limit=2 | assert \"col(score) >= 20\" action=filter audit audit_limit=2 | schema name:string age:int city:string non_null=name,age min=age:0 max=age:120 values=city:NY,LA require_values_seen=true mode=filter audit audit_limit=2 | quarantine \"col(city) == 'LA'\" name=city_block message=la | csv",
            people,
            520
        },
        {
            "validate_rate_warning",
            "csv batch_size=1 | validate \"col(score) > 15\" audit audit_limit=1 warn_failure_rate=0.2 max_failure_rate=1 | csv",
            people,
            520
        },
        {
            "assert_quarantine_action",
            "csv batch_size=1 | assert \"col(score) >= 20\" action=quarantine name=score_min audit audit_limit=2 | csv",
            people,
            520
        },
        {
            "data_quality_annotate_schema",
            "csv batch_size=1 | validate \"col(age) > 0\" | assert \"col(score) >= 20\" action=annotate result=score_ok | schema name:string age:int city:string mode=annotate result=schema_ok | csv",
            people,
            560
        },
        {
            "schema_selector_rules",
            "csv batch_size=1 | schema columns=starts_with(score_):number,code:string non_null=starts_with(score_) min=where(number):0 max=starts_with(score_):100 regex=ends_with(code):^[A-Z]+$ max_regex_pattern_bytes=64 max_regex_cell_bytes=16 mode=warn | csv",
            selector_people,
            520
        },
        {
            "schema_quarantine_action",
            "csv batch_size=1 | schema name:string age:int city:string non_null=name,age min=age:0 max=age:120 values=city:NY,LA mode=quarantine name=schema_check message=schema_rule | csv",
            sorted_people_unmatched,
            560
        },
        {
            "validate_rules_file",
            validate_rules_file_dsl,
            selector_people,
            560
        },
        {
            "tee_audit_selectors",
            "csv batch_size=1 | tee \"col(score_math) >= 80\" channel=audit columns=name,score_math limit=2 audit_columns=name audit_redact=name | csv",
            selector_people,
            420
        },
        {
            "csv_repair_audit",
            "csv batch_size=1 mode=repair max_error_bytes=5 audit audit_limit=1 | csv",
            repair_rows,
            360
        },
        {
            "jsonl_malformed_diagnostics",
            "jsonl batch_size=1 on_error=warn max_error_bytes=8 | csv",
            "{\"name\":\"Alice\",\"age\":30}\nnot-json-record-long\n[1,2]\n{\"name\":\"Bob\",\"age\":25}\n",
            520
        },
        {
            "audit_privacy_producers",
            "csv batch_size=1 nulls=NA infer=false | fill-null note=SECRET audit audit_columns=note audit_redact=note | replace secret bad GOOD audit audit_columns=secret audit_redact=secret | cast secret=int on_error=null audit audit_columns=secret audit_redact=secret | frequency city max_values=1 overflow=other audit audit_limit=1 audit_columns=city audit_redact=city | csv",
            audit_rows,
            760
        },
        {
            "aggregate_assert_grep_passthrough",
            "csv batch_size=1 | assert aggregate=sum:score op=>= value=60 action=warn | grep missing invert=true | csv",
            people,
            420
        },
        {
            "aggregate_assert_tolerance",
            "csv batch_size=1 | assert aggregate=count op=>= value=2 tolerance=0.001 rel=false action=warn name=row_count | assert aggregate=missing_rate:score op=<= value=0.25 action=warn name=score_missing_rate | csv",
            people,
            420
        },
        {
            "metadata_time_ops",
            "csv batch_size=1 | source-name src default=oom | rleid name result=name_run | datetime d year,month | date-trunc ts month result=ts_month | relocate src after=name | csv",
            dates,
            420
        },
        {
            "typed_string_materialization",
            "csv batch_size=1 | cast d=string,ts=string | unpivot d,ts max_output_rows_per_batch=8 | csv",
            dates,
            380
        },
        {
            "json_schema_flatten",
            "text | json-schema required=user types=user:object mode=filter audit audit_limit=1 | json-flatten fields=/user/id:user_id:int,$.user.name:name:string | csv",
            "{\"user\":{\"id\":42,\"name\":\"Ada\"}}\n{\"other\":true}\n{\"user\":{\"id\":7,\"name\":\"Ben\"}}\n",
            420
        },
        {
            "json_schema_annotate",
            "text | json-schema required=user types=user:object mode=annotate result=json_ok | csv",
            "{\"user\":{\"id\":42,\"name\":\"Ada\"}}\n{\"other\":true}\n",
            360
        },
        {
            "dsl_json_builder_args",
            "text | json-extract column=_line path=/user/id result=user_id type=int | json-filter column=_line path=/user/name op=starts-with value=A type=string | json-flatten column=_line fields=/user/id:id:int,/user/name:name:string | json-schema schema=true mode=annotate result=json_ok audit audit_limit=1 audit_include_row=false audit_columns=_line audit_hash_columns=_line audit_max_bytes=256 audit_max_cell_bytes=64 | csv",
            "{\"user\":{\"id\":42,\"name\":\"Ada\"}}\n{\"user\":{\"id\":7,\"name\":\"Ben\"}}\n{\"user\":{\"id\":9,\"name\":\"Alice\"}}\n",
            620
        },
        {
            "dsl_key_sequence_builder_args",
            "csv batch_size=1 | grep -rv NOPE name | rowid city result=city_row sorted=false max_keys=8 max_state_bytes=32768 | rleid city result=city_run | shift age offset=1 result=age_prev type=lag | onehot color --drop categories=red,blue,green unknown=other max_categories=4 max_state_bytes=32768 | label-encode city city_id categories=NY,LA,SF unknown=null max_categories=4 max_state_bytes=32768 | ewma score 0.5 score_ewma missing=null on_type_error=null | anomaly score 2 score_anom missing=null on_type_error=null | diff score 1 score_diff | split-data 0.67 --seed 11 split_id | sample 3 seed=7 | csv",
            people,
            980
        },
        {
            "stack_file",
            stack_file_dsl,
            people,
            460
        },
        {
            "flush_report_stats",
            "csv batch_size=1 | scan | csv",
            people,
            360
        },
        {
            "stats_distinct_hist_sample",
            "csv batch_size=1 | stats distinct,hist,sample | csv",
            people,
            420
        },
        {
            "flush_report_schema_infer",
            "csv batch_size=1 | schema infer rows=3 | csv",
            people,
            320
        },
        {
            "schema_infer_sample_limited",
            "csv batch_size=1 | schema infer rows=1 | csv",
            people,
            320
        },
        {
            "bounded_top_flush",
            "csv batch_size=1 | top 2 score | csv",
            people,
            260
        },
        {
            "bounded_rank_aliases",
            "csv batch_size=1 | top-k n=3 score | bottom-k 3 score | slice-min name n=2 with_ties=false | slice-max score 2 with_ties=false | csv",
            people,
            480
        },
        {
            "blocking_sort",
            "csv batch_size=1 | sort score | csv",
            people,
            260
        },
        {
            "blocking_pivot",
            "csv batch_size=1 | pivot color score sum max_categories=4 | csv",
            people,
            420
        },
        {
            "spill_unique",
            spill_unique_case_dsl,
            people,
            520
        },
        {
            "spill_group_agg",
            spill_group_agg_case_dsl,
            people,
            560
        },
        {
            "spill_pivot",
            spill_pivot_case_dsl,
            people,
            640
        },
        {
            "spill_filtering_join",
            spill_filtering_join_case_dsl,
            people,
            560
        },
        {
            "spill_anti_join",
            spill_anti_join_case_dsl,
            people,
            560
        },
        {
            "spill_mutating_join",
            spill_mutating_join_case_dsl,
            people,
            680
        },
        {
            "hash_mutating_join",
            hash_mutating_join_case_dsl,
            people,
            580
        },
        {
            "hash_filtering_join",
            hash_filtering_join_case_dsl,
            people,
            460
        },
        {
            "hash_left_join_nulls",
            hash_left_join_nulls_case_dsl,
            people,
            560
        },
        {
            "sorted_mutating_join",
            sorted_mutating_join_case_dsl,
            sorted_people,
            560
        },
        {
            "sorted_left_join_nulls",
            sorted_left_join_nulls_case_dsl,
            sorted_people_unmatched,
            600
        },
        {
            "sorted_filtering_joins",
            sorted_filtering_joins_case_dsl,
            sorted_people,
            420
        },
        {
            "sorted_anti_join",
            sorted_anti_join_case_dsl,
            sorted_people_unmatched,
            420
        },
        {
            "hash_set_schema_capture",
            hash_set_schema_capture_case_dsl,
            people,
            420
        },
        {
            "sorted_set_schema_capture",
            sorted_set_schema_capture_case_dsl,
            sorted_people,
            340
        },
        {
            "hash_bag_set_modes",
            hash_bag_set_modes_case_dsl,
            people,
            420
        },
        {
            "hash_setdiff_mode",
            hash_setdiff_mode_case_dsl,
            people,
            340
        },
        {
            "sorted_bag_set_modes",
            sorted_bag_set_modes_case_dsl,
            sorted_people,
            420
        },
        {
            "sorted_setdiff_mode",
            sorted_setdiff_mode_case_dsl,
            sorted_people,
            340
        },
        {
            "spill_set_schema_capture",
            spill_set_schema_capture_case_dsl,
            people,
            420
        },
        {
            "spill_setdiff_schema_capture",
            spill_setdiff_schema_capture_case_dsl,
            people,
            380
        },
        {
            "spill_bag_set_schema_capture",
            spill_bag_set_schema_capture_case_dsl,
            people,
            420
        },
        {
            "spill_bag_setdiff_schema_capture",
            spill_bag_setdiff_schema_capture_case_dsl,
            people,
            420
        },
        {
            "union_schema_capture",
            union_schema_capture_case_dsl,
            people,
            320
        },
        {
            "union_all_append",
            union_all_append_case_dsl,
            people,
            360
        },
        {
            "sorted_union_schema_capture",
            sorted_union_schema_capture_case_dsl,
            sorted_people,
            420
        },
        {
            "spill_union_schema_capture",
            spill_union_schema_capture_case_dsl,
            people,
            380
        },
        {
            "sorted_key_state_modes",
            "csv batch_size=1 | unique city sorted=true | group-agg city sum:score:total sorted=true | csv",
            sorted_people,
            360
        },
        {
            "rowid_group_modes",
            "csv batch_size=1 | rowid city result=city_row max_state_bytes=2048 | rowid city result=city_run sorted=true | csv",
            sorted_people,
            360
        },
        {
            "json_record_ops",
            "text | json-extract /user/name user_name | json-extract /user/age user_age type=int | json-filter /user/age >= 30 type=float | csv",
            "{\"user\":{\"name\":\"Alice\",\"age\":30}}\n{\"user\":{\"name\":\"Bob\",\"age\":20}}\n",
            300
        },
        {
            "jsonpath_dot_record_ops",
            "text | json-extract $.user.name user_name | json-filter $.user.age >= 30 type=float | csv",
            "{\"user\":{\"name\":\"Alice\",\"age\":30}}\n{\"user\":{\"name\":\"Bob\",\"age\":20}}\n",
            300
        },
        {
            "json_filter_predicates",
            "text | json-filter /user/name starts-with A type=string | json-filter /tags contains vip type=string | csv",
            "{\"user\":{\"name\":\"Alice\"},\"tags\":\"vip,gold\"}\n{\"user\":{\"name\":\"Ada\"},\"tags\":\"basic\"}\n{\"user\":{\"name\":\"Bob\"},\"tags\":\"vip\"}\n",
            360
        },
        {
            "jsonl_decode_encode",
            "jsonl batch_size=4 | jsonl",
            "{\"name\":\"Alice\",\"age\":30,\"payload\":{\"city\":\"NY\"}}\n{\"name\":\"Bob\",\"age\":25.5,\"payload\":{\"city\":\"LA\"}}\n{\"name\":\"Cara\",\"age\":\"35\",\"payload\":[\"x\",\"y\"]}\n",
            360
        },
        {
            "text_grep",
            "text | grep -r error | head 3 | text",
            "ok\nerror one\nwarn\nerror two\n",
            180
        },
        {
            "text_replace_regex",
            "text batch_size=1 | replace --regex _line \"error .*\" ERR | text",
            "ok\nerror one\nwarn\nerror two\n",
            300
        },
        {
            "text_passthrough",
            "text batch_size=2 | text",
            "alpha\nbeta\ngamma\n",
            220
        },
        {
            "text_no_newline_with_record_cap",
            "text batch_size=1 max_record_bytes=64 | grep alpha | text",
            "alpha beta gamma",
            220
        },
        {
            "table_encode",
            "csv batch_size=1 | table max_rows=3 max_width=12",
            people,
            320
        },
        {
            "flush_latent_blocking",
            "csv batch_size=1 | top 2 score | tail 2 | sample 2 seed=1 | normalize score | acf score 2 | csv",
            people,
            360
        },
        {
            "blocking_data_prep",
            "csv batch_size=1 | interpolate x linear | normalize x audit audit_limit=2 | acf y 2 | csv",
            series,
            520
        },
        {
            "data_prep_policy_modes",
            "csv batch_size=1 | interpolate missing forward missing=null | interpolate name forward on_type_error=null | normalize missing2 missing=null | normalize name on_type_error=null | step missing3 running-sum missing=null | step name running-sum on_type_error=null | diff missing4 missing=null | diff name on_type_error=null | csv",
            people,
            920
        },
        {
            "normalize_zscore_audit",
            "csv batch_size=1 | normalize score zscore audit audit_limit=2 audit_columns=name,score audit_hash_columns=score | csv",
            people,
            520
        },
        {
            "split_data_seeded",
            "csv batch_size=1 | split-data 0.5 result=fold seed=123 | csv",
            people,
            320
        }
    };

    const oom_sql_case sql_cases[] = {
        {
            "sql_filter_derive_sort_head",
            "csv | filter \"col('age') > 20\" | derive total=col('score')+col('age') | select name,total | sort total | head 2 | csv",
            1,
            260
        },
        {
            "sql_grep_trim_literals",
            "csv | grep % name | trim name,city | csv",
            1,
            260
        },
        {
            "sql_frequency_multi",
            "csv | frequency city,color | csv",
            1,
            260
        },
        {
            "sql_join_rowid_window",
            sql_join_rowid_window_dsl,
            1,
            360
        },
        {
            "sql_unique_group",
            "csv | unique city | group-agg city sum:score:total count:*:rows | csv",
            1,
            300
        },
        {
            "sql_reject_sample",
            "csv | sample 2 seed=42 | csv",
            0,
            180
        },
        {
            "sql_reject_stats",
            "csv | stats count,missing,complete_rate | csv",
            0,
            180
        },
        {
            "sql_reject_scan",
            "csv | scan | csv",
            0,
            180
        },
        {
            "sql_reject_trim_all",
            "csv | trim | csv",
            0,
            180
        }
    };

    printf("Tranfi OOM Fault-Injection Tests\n");
    printf("================================\n");
    for (size_t i = 0; i < sizeof(cases) / sizeof(cases[0]); i++) {
        printf("  %-32s", cases[i].name);
        fflush(stdout);
        run_case_with_oom(&cases[i]);
        printf("PASS\n");
    }
    for (size_t i = 0; i < sizeof(sql_cases) / sizeof(sql_cases[0]); i++) {
        printf("  %-32s", sql_cases[i].name);
        fflush(stdout);
        run_sql_case_with_oom(&sql_cases[i]);
        printf("PASS\n");
    }
    printf("  %-32s", "report_format");
    fflush(stdout);
    run_report_format_with_oom();
    printf("PASS\n");
    remove(union_lookup_path);
    remove(sorted_lookup_path);
    remove(join_lookup_path);
    remove(join_sorted_lookup_path);
    remove(bag_lookup_path);
    remove(spill_bag_lookup_path);
    remove(sorted_union_lookup_path);
    remove(stack_path);
    remove(rules_path);
    remove(spill_root);
    return 0;
}
