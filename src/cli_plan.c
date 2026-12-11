/* CLI conveniences end here. Every execution plan still has explicit codecs. */
#include "cli_plan.h"
#include "dsl.h"
#include "recipes.h"
#include "internal.h"
#include "cJSON.h"
#include <ctype.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>

static int same(const char *a, const char *b) { return a && b && !strcmp(a, b); }

static const char *extension(const char *path, int input) {
    if (!path)
        return NULL;
    size_t n = strlen(path);
    if (input && n > 3 && !strcasecmp(path + n - 3, ".gz"))
        n -= 3;
    const struct {
        const char *ext, *format;
    } types[] = {{".csv", "csv"},  {".tsv", "tsv"},  {".jsonl", "jsonl"}, {".ndjson", "jsonl"},
                 {".txt", "text"}, {".log", "text"}, {".md", "table"},    {".json", "json"}};
    for (size_t i = 0; i < sizeof(types) / sizeof(*types); i++) {
        size_t k = strlen(types[i].ext);
        if (n >= k && !strncasecmp(path + n - k, types[i].ext, k)) {
            if (input && same(types[i].format, "table"))
                return NULL;
            return types[i].format;
        }
    }
    return NULL;
}

static int check_format(const char *format, int input, char **error) {
    if (!format || same(format, "csv") || same(format, "tsv") || same(format, "jsonl") ||
        same(format, "text") || (!input && same(format, "table")))
        return 1;
    *error =
        strdup(same(format, "json")           ? "JSON arrays are unsupported; use jsonl"
               : same(format, "undetermined") ? "cannot detect format in 64 KiB; specify --from"
               : input                        ? "unsupported input format"
                                              : "unsupported output format");
    return 0;
}

/* Return NULL while a bounded sample could still change the decision. Delimiters
 * inside quoted fields and newlines inside multiline fields are not evidence. */
const char *tf_cli_sniff(const unsigned char *data, size_t length, int final) {
    size_t start = (length >= 3 && !memcmp(data, "\xef\xbb\xbf", 3)) ? 3 : 0;
    size_t token = start;
    while (token < length && isspace(data[token]))
        ++token;
    int capped = length >= TF_CLI_SAMPLE_LIMIT;
    if (token == length)
        return capped ? "undetermined" : final ? "csv" : NULL;
    if (data[token] == '{' || data[token] == '[') {
        size_t end = token;
        while (end < length && data[end] != '\n' && data[end] != '\r')
            ++end;
        if (end == length && capped)
            return "undetermined";
        if (end == length && !final)
            return NULL;
        const char *parsed = NULL;
        cJSON *item =
            cJSON_ParseWithLengthOpts((const char *)data + token, end - token, &parsed, 0);
        if (item) {
            while (parsed < (const char *)data + end && isspace((unsigned char)*parsed))
                ++parsed;
            int complete = parsed == (const char *)data + end;
            int is_object = cJSON_IsObject(item);
            cJSON_Delete(item);
            if (complete)
                return is_object ? "jsonl" : "json";
        }
        if (data[token] == '[' && (token + 1 == end || data[token + 1] == '{'))
            return "json";
    }
    unsigned first[2] = {0}, fields[2] = {0};
    int quoted = 0, field_start = 1;
    unsigned rows = 0;
    size_t row_start = start;
    for (size_t i = start; i <= length; ++i) {
        if (i == length && (!final || capped || quoted))
            break;
        unsigned char c = i == length ? '\n' : data[i];
        if (c == '"' && (quoted || field_start)) {
            if (quoted && i + 1 < length && data[i + 1] == '"')
                ++i;
            else
                quoted = !quoted;
            field_start = 0;
            continue;
        }
        if (quoted)
            continue;
        if (c == ',' || c == '\t') {
            fields[c == '\t']++;
            field_start = 1;
            continue;
        }
        if (c != '\n' && c != '\r') {
            field_start = 0;
            continue;
        }
        field_start = 1;
        if (i == row_start) {
            row_start = i + 1;
            continue;
        }
        row_start = i + 1;
        if (!rows) {
            if (!fields[0] || !fields[1])
                return fields[1] ? "tsv" : "csv";
            first[0] = fields[0];
            first[1] = fields[1];
        } else {
            if (first[0] != fields[0] && first[1] == fields[1])
                return "tsv";
            if (first[0] == fields[0] && first[1] != fields[1])
                return "csv";
        }
        fields[0] = fields[1] = 0;
        if (++rows == 4)
            break;
    }
    if (!final && rows < 4)
        return NULL;
    if (length >= TF_CLI_SAMPLE_LIMIT && !rows)
        return "undetermined";
    return first[1] > first[0] ? "tsv" : "csv";
}

static const char *node_format(const tf_ir_node *node, int input) {
    const tf_op_entry *entry = tf_op_registry_find(node->op);
    if (!entry || entry->kind != (input ? TF_OP_DECODER : TF_OP_ENCODER))
        return NULL;
    if (!strncmp(node->op, "codec.csv.", 10)) {
        const cJSON *delimiter = cJSON_GetObjectItemCaseSensitive(node->args, "delimiter");
        return cJSON_IsString(delimiter) && same(delimiter->valuestring, "\t") ? "tsv" : "csv";
    }
    if (!strncmp(node->op, "codec.jsonl.", 12))
        return "jsonl";
    if (!strncmp(node->op, "codec.text.", 11))
        return "text";
    return "table";
}

static int add_codec(tf_ir_plan *plan, const char *format, int input, cJSON *delimiter) {
    const char *op = same(format, "jsonl")   ? (input ? "codec.jsonl.decode" : "codec.jsonl.encode")
                     : same(format, "text")  ? (input ? "codec.text.decode" : "codec.text.encode")
                     : same(format, "table") ? "codec.table.encode"
                     : input                 ? "codec.csv.decode"
                                             : "codec.csv.encode";
    cJSON *args = cJSON_CreateObject();
    int rc = -1;
    if (args && (!same(format, "tsv") || tf_json_add_string(args, "delimiter", "\t") == TF_OK) &&
        (!same(format, "csv") || !cJSON_IsString(delimiter) ||
         tf_json_add_string(args, "delimiter", delimiter->valuestring) == TF_OK))
        rc = tf_ir_plan_add_node(plan, op, args);
    cJSON_Delete(args);
    return rc;
}

tf_ir_plan *tf_cli_resolve(size_t argc, const char *const *argv, const char *from, const char *to,
                           const char *input, const char *output, const char *detected,
                           char **error) {
    *error = NULL;
    if (!check_format(from, 1, error) || !check_format(to, 0, error))
        return NULL;
    const char *word = argc ? argv[0] : "";
    while (isspace((unsigned char)*word))
        word++;
    const tf_recipe_entry *recipe = argc == 1 ? tf_recipe_find(word) : NULL;
    tf_ir_plan *body = NULL, *plan = NULL;
    if (!argc)
        body = tf_ir_plan_create();
    else if (argc > 1)
        body = tf_dsl_parse_argv(argc, argv, error);
    else if (word[0] == '{')
        body = tf_ir_from_json(word, strlen(word), error);
    else {
        const char *dsl = recipe ? recipe->dsl : word;
        body = tf_dsl_parse(dsl, strlen(dsl), error);
    }
    if (!body) {
        if (!*error)
            *error = strdup("could not construct CLI plan");
        return NULL;
    }
    size_t start = 0, stop = body->n_nodes;
    int schema = recipe && recipe->formats == TF_RECIPE_SCHEMA;
    if (recipe && recipe->formats != TF_RECIPE_CONVERTER) {
        start++; /* The explicit catalog DSL also serves non-CLI callers. */
        if (recipe->formats != TF_RECIPE_TABLE)
            stop--;
    }
    for (size_t i = start; i < stop; i++) {
        const char *op = body->nodes[i].op;
        if (!tf_op_registry_find(op)) {
            char message[256];
            snprintf(message, sizeof(message), "unknown op: '%s'", op);
            *error = strdup(same(op, "json") ? "JSON arrays are unsupported; use jsonl" : message);
            goto done;
        }
    }
    tf_ir_node *first = start < stop ? &body->nodes[start] : NULL;
    tf_ir_node *last = start < stop ? &body->nodes[stop - 1] : NULL;
    const char *inline_in = first ? node_format(first, 1) : NULL;
    const char *inline_out = last ? node_format(last, 0) : NULL;
    int bare_encoder = 0;
    size_t name_len = strcspn(word, " \t\n\r|");
    int short_codec = (name_len == 3 && (!strncmp(word, "csv", 3) || !strncmp(word, "tsv", 3))) ||
                      (name_len == 4 && !strncmp(word, "text", 4)) ||
                      (name_len == 5 && !strncmp(word, "jsonl", 5));
    if (!recipe && first && first == last && inline_in && short_codec) {
        bare_encoder = 1;
        inline_out = inline_in;
        inline_in = NULL;
    }
    if ((from && inline_in && !same(from, inline_in)) ||
        (to && inline_out && !same(to, inline_out))) {
        *error = strdup("explicit CLI format conflicts with pipeline codec");
        goto done;
    }
    const char *in = inline_in ? inline_in : from ? from : extension(input, 1);
    const char *out = inline_out ? inline_out : to ? to : extension(output, 0);
    if (!in)
        in = detected;
    if (!check_format(in, 1, error) || !check_format(out, 0, error))
        goto done;
    if (!in)
        goto done; /* Host must sample. */
    cJSON *delimiter = NULL;
    if (!out) {
        out = in;
        if (inline_in)
            delimiter = cJSON_GetObjectItemCaseSensitive(first->args, "delimiter");
        if ((schema && !same(in, "tsv")) ||
            (recipe && recipe->formats == TF_RECIPE_REPORT && same(in, "text")))
            out = "csv";
    }
    plan = tf_ir_plan_create();
    if (!plan)
        goto oom;
    if (!inline_in && add_codec(plan, in, 1, NULL) != 0)
        goto oom;
    /* The CSV decoder can describe an input containing just its header. */
    if (schema && (same(in, "csv") || same(in, "tsv")) && (same(out, "csv") || same(out, "tsv")) &&
        !cJSON_AddNumberToObject(plan->nodes[0].args, "n_max", 0))
        goto oom;
    for (size_t i = start; i < stop; i++) {
        const tf_ir_node *node = &body->nodes[i];
        const char *op = node->op;
        if (bare_encoder)
            op = same(out, "jsonl")  ? "codec.jsonl.encode"
                 : same(out, "text") ? "codec.text.encode"
                                     : "codec.csv.encode";
        if (schema && !same(out, "csv") && !same(out, "tsv")) {
            /* A header-only result cannot carry names through a row-oriented sink. */
            if (same(out, "text")) {
                *error = strdup("schema needs a tabular output format");
                goto fail;
            }
            if (tf_ir_plan_add_node(plan, "schema-infer", NULL) != 0)
                goto oom;
        } else if (tf_ir_plan_add_node(plan, op, node->args) != 0)
            goto oom;
    }
    if (!inline_out && add_codec(plan, out, 0, delimiter) != 0)
        goto oom;
    goto done;
oom:
    *error = strdup("out of memory resolving CLI plan");
fail:
    tf_ir_plan_free(plan);
    plan = NULL;
done:
    tf_ir_plan_free(body);
    return plan;
}

static const char *string_field(const cJSON *obj, const char *name) {
    return cJSON_GetStringValue(cJSON_GetObjectItemCaseSensitive(obj, name));
}

/* String adapter shared by ctypes, N-API and WASM. "null" requests one sniff;
 * SQL and JSON targets validate the same explicit IR as native execution. */
char *tf_cli_compile(const char *request, size_t length, char **error) {
    cJSON *obj = cJSON_ParseWithLength(request, length);
    cJSON *args = cJSON_GetObjectItemCaseSensitive(obj, "argv");
    *error = NULL;
    if (!cJSON_IsArray(args)) {
        cJSON_Delete(obj);
        *error = strdup("expected CLI argv");
        return NULL;
    }
    size_t count = (size_t)cJSON_GetArraySize(args);
    const char **argv = calloc(count + 1, sizeof(*argv));
    tf_ir_plan *plan = NULL;
    char *result = NULL;
    if (!argv) {
        *error = strdup("out of memory reading CLI arguments");
        goto done;
    }
    size_t i = 0;
    cJSON *arg;
    cJSON_ArrayForEach(arg, args) {
        if (!cJSON_IsString(arg)) {
            *error = strdup("expected string CLI argument");
            goto done;
        }
        argv[i++] = arg->valuestring;
    }
    plan = tf_cli_resolve(count, argv, string_field(obj, "from"), string_field(obj, "to"),
                          string_field(obj, "input"), string_field(obj, "output"),
                          string_field(obj, "detected"), error);
    if (!plan) {
        if (!*error)
            result = strdup("null");
        goto done;
    }
    if (tf_ir_validate(plan) != TF_OK || tf_ir_infer_schema(plan) != TF_OK) {
        const char *reason = plan->error ? plan->error : tf_last_error();
        *error = strdup(reason ? reason : "invalid CLI pipeline");
        goto done;
    }
    result =
        same(string_field(obj, "target"), "sql") ? tf_ir_to_sql(plan, error) : tf_ir_to_json(plan);
done:
    tf_ir_plan_free(plan);
    free(argv);
    cJSON_Delete(obj);
    return result;
}
