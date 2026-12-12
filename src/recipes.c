/*
 * recipes.c — Built-in named recipes for common ETL pipelines.
 */

#include "recipes.h"
#include <string.h>
#include <ctype.h>

static const tf_recipe_entry recipes[] = {
    /* ---- Data Exploration ---- */
    {"profile",     "csv | stats | csv",
     "Default statistics per column", TF_RECIPE_REPORT},
    {"preview",     "csv | head 10 | csv",
     "Quick preview of first 10 rows", TF_RECIPE_INHERIT},
    {"schema",      "csv | head 0 | csv",
     "Show column names only", TF_RECIPE_SCHEMA},
    {"sniff",       "csv | schema infer rows=1000 | csv",
     "Bounded-memory schema/type/nullability sniff (sample 1000 rows)", TF_RECIPE_REPORT},
    {"summary",     "csv | stats count,min,max,avg,stddev | csv",
     "Summary statistics", TF_RECIPE_REPORT},
    {"count",       "csv | stats count | csv",
     "Non-null count per column", TF_RECIPE_REPORT},
    {"cardinality", "csv | stats count,distinct | csv",
     "Non-null count and estimated distinct values per column", TF_RECIPE_REPORT},
    {"distro",      "csv | stats min,p25,median,p75,max | csv",
     "Five-number summary (quartiles)", TF_RECIPE_REPORT},

    /* ---- Data Quality ---- */
    {"freq",        "csv | frequency | csv",
     "Value frequency distribution", TF_RECIPE_REPORT},
    {"dedup",       "csv | dedup | csv",
     "Remove duplicate rows", TF_RECIPE_INHERIT},
    {"clean",       "csv | trim | csv",
     "Trim whitespace from all columns", TF_RECIPE_INHERIT},

    /* ---- Data Sampling ---- */
    {"sample",      "csv | sample 100 | csv",
     "Random sample of 100 rows", TF_RECIPE_INHERIT},
    {"head",        "csv | head 20 | csv",
     "First 20 rows", TF_RECIPE_INHERIT},
    {"tail",        "csv | tail 20 | csv",
     "Last 20 rows", TF_RECIPE_INHERIT},

    /* ---- Format Conversion ---- */
    {"csv2json",    "csv | jsonl",
     "Convert CSV to JSONL", TF_RECIPE_CONVERTER},
    {"json2csv",    "jsonl | csv",
     "Convert JSONL to CSV", TF_RECIPE_CONVERTER},
    {"tsv2csv",     "csv delimiter=\"\t\" | csv",
     "Convert TSV to CSV", TF_RECIPE_CONVERTER},
    {"csv2tsv",     "csv | csv delimiter=\"\t\"",
     "Convert CSV to TSV", TF_RECIPE_CONVERTER},

    /* ---- Display ---- */
    {"look",        "csv | table",
     "Pretty-print as Markdown table", TF_RECIPE_TABLE},

    /* ---- Analysis ---- */
    {"histogram",   "csv | stats hist | csv",
     "Distribution histograms", TF_RECIPE_REPORT},
    {"hash",        "csv | hash | csv",
     "Add row hash column for change detection", TF_RECIPE_REPORT},
    {"samples",     "csv | stats sample | csv",
     "Show sample values per column", TF_RECIPE_REPORT},
};

#define RECIPE_COUNT (sizeof(recipes) / sizeof(recipes[0]))

size_t tf_recipe_count(void) {
    return RECIPE_COUNT;
}

const char *tf_recipe_name(size_t index) {
    return index < RECIPE_COUNT ? recipes[index].name : NULL;
}

const char *tf_recipe_dsl(size_t index) {
    return index < RECIPE_COUNT ? recipes[index].dsl : NULL;
}

const char *tf_recipe_description(size_t index) {
    return index < RECIPE_COUNT ? recipes[index].description : NULL;
}

const tf_recipe_entry *tf_recipe_find(const char *name) {
    if (!name) return NULL;
    for (size_t i = 0; i < RECIPE_COUNT; i++) {
        /* Case-insensitive comparison */
        const char *a = name;
        const char *b = recipes[i].name;
        while (*a && *b && tolower((unsigned char)*a) == tolower((unsigned char)*b)) {
            a++;
            b++;
        }
        if (*a == '\0' && *b == '\0') return &recipes[i];
    }
    return NULL;
}


const char *tf_recipe_find_dsl(const char *name) {
    const tf_recipe_entry *entry = tf_recipe_find(name);
    return entry ? entry->dsl : NULL;
}
