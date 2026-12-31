# Tranfi for Python

Use Tranfi to filter, combine and summarize CSV, JSON Lines or text. The
[command-line guide](https://github.com/tranfi/tranfi#readme) and the
[JavaScript guide](https://github.com/tranfi/tranfi/tree/main/js) use the same pipeline language.

- **Get started** · [Install](#install) · [Quick start](#quick-start) · [Build a pipeline](#build-a-pipeline) · [CLI](#cli) · [Shell pipes](#shell-pipes-and-quoted-pipelines)
- **Process files** · [Streaming](#running-pipelines) · [Memory and files](#memory-policy)
- **Reuse work** · [Prepared transforms](#prepared-reusable-transforms) · [DuckDB](#duckdb-engine) · [Edit and save pipelines](#edit-and-save-pipelines)
- **API reference** · [Pipelines](#api-reference) · [Codecs](#codecs) · [Operators](#operators) · [Expressions](#expressions) · [Recipes](#recipes) · [Prepared transforms](#prepared-transform-api)

## Install

```bash
pip install tranfi
```

Requires Python 3.9 or newer. On Linux x86-64 with glibc 2.28 or newer, pip
can install a CPython wheel. A source build needs a C compiler and
setuptools 77 or newer. See [Building from source](#building-from-source).

## Quick start

Keep people older than 25. Pass a list of steps to `tf.pipeline`.
`csv()` reads the rows and `csv_encode()` writes the result.

```python
import tranfi as tf

people = b"name,age\nAlice,30\nBob,25\n"
over25 = tf.pipeline([
    tf.codec.csv(),
    tf.ops.filter("age > 25"),
    tf.codec.csv_encode(),
])
result = over25.run(input=people)
print(result.output_text, end="")
```

```text
name,age
Alice,30
```

You can also define `over25` with a single string.

<!-- readme-test: python-api -->
```python
over25 = tf.pipeline('csv | filter "age > 25" | csv')
```

## Build a pipeline

Drop scores below 80. Assign an A to scores of 90 or more and a B to the
rest. Set `limit` to the number of top scores to keep.

```python
import tranfi as tf


def grade_report(limit):
    return tf.pipeline([
        tf.codec.csv(),
        tf.ops.filter("score >= 80"),
        tf.ops.derive({"grade": "if(score >= 90, 'A', 'B')"}),
        tf.ops.top_k(limit, "score"),
        tf.codec.csv_encode(),
    ])


students = b"name,score\nCharlie,85\nBob,78\nAlice,95\nDana,82\n"
report = grade_report(2)
result = report.run(input=students)
print(result.output_text, end="")
```

```text
name,score,grade
Alice,95,A
Charlie,85,B
```

## CLI

The Python package installs the `tranfi` command. The file examples use
a CSV with `name` and `age` columns.

```bash
# Filter and retain the top 100 rows by age
tranfi -q 'csv | filter "age > 25" | top-k 100 age | csv' < data.csv

# Built-in recipe
tranfi profile < data.csv

# File I/O
tranfi -i input.csv -o output.csv 'csv | select name,age | csv'

# List recipes
tranfi -R
```

Put options before a shorthand operation such as `head` or `select`.
Tranfi detects the format from the filename or a sample of piped input.
Use `--from` or `--to` to specify a format.

```bash
tranfi -q head 1 < data.csv | tranfi -q jsonl
tranfi -q -i data.csv -o output.csv select name,age
```

### Shell pipes and quoted pipelines

Find the ten oldest people over 25 and keep only their names and ages.
The shell streams CSV from one process to the next.

```bash
tranfi -q -i data.csv filter 'age > 25' | tranfi -q select name,age | tranfi -q top-k 10 age
```

Put the pipes inside quotes to run all three steps in one process. Tranfi
then parses the CSV once and passes typed rows between steps.

```bash
tranfi -q 'csv | filter "age > 25" | select name,age | top-k 10 age | csv' < data.csv
```

See `tranfi -h` for flags and the [CLI reference](https://github.com/tranfi/tranfi#cli-reference)
for differences between the packaged commands and the standalone C executable.

## Running pipelines

### Stream a file

For `data.csv` with `name` and `age` columns, write one JSON object per row.
`run` collects the main output by default, even with a streaming input.

```python
import tranfi as tf

convert = tf.pipeline("csv | select name,age | jsonl")
with open("out.jsonl", "wb") as out:
    result = convert.run(
        input_file="data.csv", on_output=out.write, collect_output=False
    )
print(result.stats_text)
```

`on_output` receives each chunk as bytes. Setting `collect_output=False`
leaves `result.output` empty. Use `iter_chunks` when the caller drives the loop.

### Combine files

Each file below has the same header. `skip_repeated_header=true` skips a
matching header at the start of each subsequent file. A matching row
inside a file remains data. The `src` column records each row's file path.

```python
import tranfi as tf

shards = tf.pipeline("csv skip_repeated_header=true | csv")
parts = ["part-a.csv", "part-b.csv"]
with open("combined.csv", "wb") as out:
    for chunk in shards.iter_chunks(input_files=parts, source_column="src"):
        out.write(chunk)
```

Tranfi finishes the last record of a file even if it lacks a final newline.
Paths ending in `.gz` are decompressed automatically.

```python
import tranfi as tf

events = tf.pipeline("jsonl | head 10 | jsonl")
preview = events.run(input_file="events.jsonl.gz")
```

## Memory policy

A full sort, an unrestricted pivot, normalization, autocorrelation and
Markdown table output may buffer the entire input. Allow this explicitly
for small files. For keyed operations, a memory budget checks the estimated
state before execution. It does not cap total process memory.

```python
import tranfi as tf

tf.pipeline("csv | sort age | csv").run(input_file="small.csv", allow_blocking=True)
tf.pipeline("csv | unique city max_keys=10000 | csv").run(
    input_file="data.csv", memory="64MB"
)
```

For a large sort or keyed operation, set `spill_dir` to an existing private
directory. Native execution can spill sorts, capped pivots, deduplication,
grouping, joins and set operations. See [Spilling to disk](https://github.com/tranfi/tranfi#spilling-to-disk)
for the supported modes and required caps.

- Use `allow_fs=True` for trusted lookup files in joins, sets and `stack`.
- For `validate rules_file=...`, also set `allow_rules_file=True`.
- Use `workspace_root` to restrict file paths inside a plan. The caller
  supplies `input_file`, `input_files` and `spill_dir` separately.
- With DuckDB, `memory` sets `memory_limit` and `spill_dir` sets `temp_directory`.

## Prepared reusable transforms

Fit a plan when later batches should use the same imputation, scaling or
category mapping. A recipe describes the columns. The analyzer learns from
one or more batches. Finalizing freezes a plan you can save and apply to new
data, including in another binding.

The example fills a missing value with the mean of 1 and 3, then scales
all three values using the population standard deviation. It reloads the
plan and applies it to a new batch. Inputs are `float32`, `float64` or
`utf8` columns.

```python
from array import array
import json
import tranfi as tf

recipe_spec = {
    'format': 'tranfi.transform-recipe',
    'version': 1,
    'outputDtype': 'float64',
    'semanticLimits': {
        'maxOutputColumns': 65536,
        'maxOutputElementsPerApply': 134217728,
    },
    'columns': [{
        'sourceId': 'x0',
        'kind': {
            'op': 'declared', 'value': 'numeric',
            'rule': None, 'maxCategories': None,
        },
        'numeric': {
            'impute': {'op': 'mean', 'constant': None, 'allMissing': 'zero'},
            'normalize': {'op': 'standard', 'ddof': 0},
        },
        'categorical': None,
    }],
}
schema = [{'id': 'x0', 'dtype': 'float64'}]
reference = {
    'rows': 3,
    'columns': [array('d', [1.0, float('nan'), 3.0])],
}

with tf.TransformRecipe.from_json(json.dumps(recipe_spec)) as recipe:
    with recipe.analyzer(schema) as analyzer:
        analyzer.push(reference)
        with analyzer.finalize() as plan:
            plan_bytes = plan.to_bytes()

batch = {"rows": 2, "columns": [array("d", [float("nan"), 3.0])]}
with tf.TransformPlan.from_bytes(plan_bytes) as restored:
    with restored.apply(schema) as apply:
        print(list(apply.run(batch).data))  # [0.0, 1.224744871391589]
```

Tranfi 0.3.0 writes TFTR format 2. Refit plans from earlier versions.
Remove `policyVersion` from older recipes and keep `"version": 1`.

Use `apply.run_csr(table)` for sparse output. Its `CSRResult` contains `rows`,
`columns`, and owned `array` buffers: double `data`, int32 `indices` and `indptr`.
One-hot expansion allocates no dense matrix. Omitted entries are positive zero;
NaN and negative zero remain explicit. Dense and sparse application use the same
TFTR plan and logical output-element limits. Allocation limits apply to each
output buffer. NumPy and SciPy are optional consumers, not dependencies.

<details markdown="1">
<summary>Available methods, missing values and kind inference</summary>

Mean imputation sums the observed values exactly before rounding the mean.
For `[1e16, 1, -1e16]` the fill value is `1/3`. Standard scaling keeps the
part of the center lost to rounding, so population scaling of
`[1e16, 1e16 + 2]` gives `[-1, 1]`. The analyzer counts this extra storage
against its limits only for columns that need a mean or standard scaling.

Recipe fields use the same names in all bindings.

| Recipe field | Choices / behavior |
|--------------|--------------------|
| Column `missingIndicator` | Optional boolean. When enabled, prepend 1 for masked inputs or numeric NaNs and 0 otherwise, before imputation. |
| Numeric `impute.op` | `none`, `zero`, `constant`, `mean`, exact `median` |
| Numeric `normalize.op` | `none`, `standard`, `minmax`, `robust`, `robust_smooth` |
| Categorical `impute.op` | `none` or mode; mode supports `allMissing` of `error` or `zero` |
| Categorical `encode.op` | `none`, `label`, `onehot`, `onehot_binary` |
| Label unknown policy | `error`, `sentinel`, `other` |
| One-hot unknown policy | `error`, `all_zero`, `other` |

**No imputation or encoding:** finite values pass through; missing input becomes
canonical qNaN. This combination needs no learned category dictionary.
Mode imputation with no encoding retains a dictionary and rejects unseen finite
values with error `108`.

**Encoding:** label ordinals are zero-based and sorted; one-hot blocks follow
source order. A label sentinel must be a safe integer outside the known ordinal
range. `other` appends an ordinal or field after known categories. Without
imputation, missing input follows the encoder's unknown policy.

Generated IDs, names and category metadata are deterministic. Collisions fail
with error `102`.

**Kind inference:** configure both numeric and categorical branches, set
`kind.op` to `infer`, `kind.rule` to `finite-integer-cardinality-v1`, and
`kind.maxCategories` to at least `2`. Missing/NaN values are ignored.

| Observed reference values | Selected branch |
|---------------------------|-----------------|
| `2..maxCategories` distinct finite integers | Categorical |
| Zero or one distinct value, any noninteger, or more than `maxCategories` | Numeric |

</details>

<details markdown="1">
<summary>Fixed category dictionaries</summary>

Declare a categorical column and set `encode.categories` to a nonempty
array of unique values matching the input dtype.

- For `float32` or `float64`, sort finite values numerically and use positive
  zero. For example, `{"t":"f64","v":"4000000000000000"}` represents `2`.
- For `utf8`, sort strings by UTF-8 bytes. For example, use
  `[{"t":"str","v":""},{"t":"str","v":"North"},{"t":"str","v":"東京"}]`.
  Matching is exact, with no case folding or Unicode normalization.

Unobserved categories retain their ordinals. Unknown training values follow
the encoder policy and never vote for mode. The `allMissing: "zero"` fallback
requires a dictionary entry for numeric zero or the empty string. With
`impute.op` set to `"none"`, the analyzer can finalize without training rows.
Kind inference requires discovery. Categorical constant imputation is unsupported.

</details>

<details markdown="1">
<summary>Limits, errors and cancellation</summary>

Exact median obeys allocation and resident-state limits. Inference, category
discovery and output expansion also enforce category/output-width limits.
Resource-limit failures use error `104`.

Host-policy and spill settings are reserved. A non-null host policy or nonempty
spill path fails with unsupported-runtime error `113`.

Prepared-transform failures raise `TranfiTransformError`; its numeric `code` is stable across the C and Python APIs. `TransformLimits` starts from the C-owned safe profile and applies explicit overrides.
For cooperative cancellation, create a `TransformCancelToken`, pass it to `recipe.analyzer(..., cancel_token=token)`, `plan.apply(..., cancel_token=token)`, or `TransformPlan.from_bytes(..., cancel_token=token)`, and call `token.request()` from another Python thread. Active analyzer/apply sessions retain the token for their lifetime.

</details>

### Robust scaling and binary encoding

Numeric normalization accepts `robust` (median centering, IQR scaling) and
`robust_smooth` (the same, followed by `z / sqrt(1 + (z/3)^2)`). Quartiles use
linear interpolation after imputation. A zero IQR uses half the fitted range;
constant training columns map to zero. Positive scales are used as fitted,
including very small scales. Imported plans keep their saved scales.
Exact order statistics count toward allocation and resident-state limits.

Categorical `encode.op: "onehot_binary"` compresses exactly two fitted categories
into one signed column: sorted first +1, second -1. With `impute.op: "none"`
and `unknown: "all_zero"`, missing and unseen values map to zero. Other
cardinalities, or an explicit other-category output, use ordinary one-hot columns.
Signed output fields use role `binary`; their category identifies the +1 value.
The recipe, statistics and output schema survive plan export/import.

### String categories

Declare a schema field with `dtype: "utf8"` and a categorical recipe with label,
one-hot or signed binary encoding. Supply its `data` as a list or tuple of strings.
Mark missing cells with `None` and a cleared bit in the validity bitmap.
Empty strings are valid categories. NUL and invalid Unicode are rejected.

The TFTR plan saves the discovered or fixed dictionary, mode and unknown-value
policy. Transform limits bound category counts, string bytes, retained
memory and output width.

## DuckDB engine

Set the engine to `duckdb` to run a CSV pipeline as SQL. DuckDB is the only
supported dialect.

The DuckDB execution adapters accept CSV input and output. They support
`header` and `delimiter` on both ends and `infer=false`, `skip`, and `n_max`
on input. Headerless input uses `col1`, `col2`, and so on. DuckDB controls
batching and type inference and disambiguates duplicate column names.
Other codecs and unsupported CSV options fail
before the adapter opens the input. Standalone SQL expects an existing
`input_data` relation and leaves file handling to the caller.

```bash
pip install 'tranfi[duckdb]'
```

```python
import tranfi as tf

query = tf.pipeline('csv | filter "age > 25" | sort -age | csv', engine="duckdb")
result = query.run(input=b"name,age\nAlice,30\nBob,25\n")
print(result.output_text)
```

### SQL transpilation

To run the query on your own connection, bind a relation named `input_data`.
Generating SQL alone requires no database connection.

```python
import tranfi as tf

sql = tf.compile_to_sql('csv | filter "col(age) > 25" | sort -age | head 10 | csv',
                        dialect='duckdb')
print(sql)
```

## Edit and save pipelines

Use `parse_dsl` to keep individual steps when editing.
Compiling for execution can combine `sort -x | head 2` into `top 2 x`.
Parsing checks syntax without reading the data or checking the input schema.

```python
import json
import tranfi as tf
plan = json.loads(tf.parse_dsl('csv | sort -x | head 2 | csv'))
text = tf.format_dsl(plan)  # also accepts a JSON string
```

Formatting may normalize whitespace and aliases. It fails if the DSL
cannot express a setting or project metadata. Keep the original JSON in
that case.

### Compile and save a recipe

```python
import tranfi as tf

# Compile DSL to JSON plan
json_plan = tf.compile_dsl('csv | filter "col(age) > 25" | sort -age | csv')

# Save / load recipes
tf.save_recipe([tf.codec.csv(), tf.ops.head(10), tf.codec.csv_encode()], 'preview.tranfi')
p = tf.load_recipe('preview.tranfi')
result = p.run(input_file='data.csv')
```

### Load a JSON plan

```python
import tranfi as tf

plan = """
{"steps": [
    {"op": "codec.csv.decode", "args": {}},
    {"op": "head", "args": {"n": 5}},
    {"op": "codec.csv.encode", "args": {}}
]}
"""
p = tf.pipeline(recipe=plan)
```

## Building from source

From the repository root, build the shared library and install the editable
Python package in a virtual environment.

```bash
cmake -S . -B build
cmake --build build
pip install -e py/
```

To select a particular shared library, set `TRANFI_LIB_PATH` to its full
path before importing Tranfi. The wheel includes a native extension.
Windows and macOS builds are untested.

## API reference

### Pipelines

The examples use `import tranfi as tf`. In the tables below, `codec` and
`ops` refer to `tf.codec` and `tf.ops`. All calls are synchronous.

| Call | Result |
|---|---|
| `tf.pipeline(steps=None, *, recipe=None, engine=None)` | `Pipeline` from a DSL string, built-in name, JSON or list of steps. Use `recipe` for a plan path or JSON, `engine="duckdb"` for SQL |
| `tf.Pipeline(steps=None, *, recipe=None, engine=None, dsl=None)` | Direct constructor for a step list or recipe. Use `tf.pipeline` to compile DSL |
| `pipeline.run(**options)` | `PipelineResult` with output and side channels |
| `pipeline.iter_chunks(**options)` | Iterator over main output bytes |
| `tf.expr(text)` | Expression text for a builder |
| `tf.param(name, default=None)` | Parameter reference dictionary. The runner does not substitute parameters |
| `tf.io.read.file(path=None)`, `tf.io.write.stdout()` | Build I/O plan nodes. Pass the actual source and sink to the runner |
| `tf.version()`, `tf.__version__` | Loaded library version and Python package version, respectively |

#### Run options

| Keyword | Meaning |
|---|---|
| `input`, `input_file`, `input_files` | Supply one byte string, file path or iterable of paths |
| `source_column` | Add the source path for file input |
| `chunk_size=65536` | Size in bytes for chunked input |
| `compression='auto'` | Detect `.gz` by path, force `'gzip'` or disable with `'none'` |
| `on_output`, `collect_output=True` | `run` calls the sink with each output chunk. Set `collect_output=False` to avoid keeping a second copy |
| `allow_blocking=False`, `memory`, `spill_dir` | [Memory policy](#memory-policy) and native temporary directory |
| `allow_fs`, `allow_rules_file=False`, `workspace_root` | Permissions for files referenced by the plan. `allow_fs` defaults to whether a spill directory was supplied |

`iter_chunks` takes the same options except `on_output` and `collect_output`.
DuckDB accepts one `input` or `input_file` and collects the result.

#### Side channels

`PipelineResult` has four byte strings. `output` holds the encoded result,
`errors` holds diagnostics and quarantined records, `stats` holds JSON Lines
with run and step statistics, and `samples` receives snapshots from `tee`.
`output_text` and `stats_text` decode UTF-8.

#### Plans and recipes

| Call | Result |
|---|---|
| `tf.parse_dsl(text)` | JSON text preserving the original steps |
| `tf.format_dsl(plan)` | DSL text from plan JSON or a dictionary |
| `tf.compile_dsl(text)` | Optimized JSON plan |
| `tf.compile_to_sql(text, *, dialect='duckdb')` | SQL against `input_data` |
| `tf.load_recipe(source)` | `Pipeline` from a path or JSON string |
| `tf.save_recipe(steps, path)` | Write a JSON plan to disk |
| `tf.recipes()` | List of dictionaries containing `name`, `dsl` and `description` |

### Codecs

Start with a decoder and end with an encoder. The input and output formats
can differ.

| Format | Decoder | Encoder |
|---|---|---|
| CSV | `codec.csv(...)` or `codec.csv_decode(...)` | `codec.csv_encode(delimiter=',')` |
| JSON Lines | `codec.jsonl(...)` or `codec.jsonl_decode(...)` | `codec.jsonl_encode(safe_integers=False)` |
| Text, one `_line` column | `codec.text(...)` or `codec.text_decode(...)` | `codec.text_encode()` |
| Markdown table | Output only | `codec.table_encode(max_width=40, max_rows=0)` |

All decoders accept `batch_size=1024`, `max_record_bytes=67108864` and
`max_error_bytes=4096`. CSV and JSONL also accept `max_columns`. CSV defaults
to `header=True` and `infer=True`. JSONL accepts `on_error` and `strict_schema`.
The short forms `csv`, `jsonl` and `text` accept `encode=True` for output.

CSV headers and values must be valid UTF-8 without embedded NUL. Invalid text
fails with a header/data-row, column and field-byte location in every CSV mode.
Convert other encodings to UTF-8 explicitly before decoding; Tranfi does not
replace malformed bytes or guess an encoding.

**CSV defaults to permissive field-count handling.** Choose `mode='strict'`
(or `strict=True`) to reject width mismatches. Choose `repair=True`
(or `mode='repair'`) to pad/truncate rows and collect diagnostics in `result.errors`.

**Malformed JSONL is skipped by default.** Set `on_error` to `fail` to stop,
`warn` to keep valid rows with diagnostics, or `quarantine` to route bad records
to error diagnostics. Read those diagnostics from `result.errors`.

```python
import tranfi as tf

# CSV in, JSONL out
tf.pipeline([tf.codec.csv(), tf.ops.head(5), tf.codec.jsonl_encode()])

# JSONL in, CSV out
tf.pipeline([tf.codec.jsonl(), tf.ops.sort(['name']), tf.codec.csv_encode()])
```

<details markdown="1">
<summary>CSV options for nulls, row limits and whitespace</summary>

| Need | Option | Behavior |
|------|--------|----------|
| Field separator / header | `delimiter`, `header` | Configure CSV decoding; encoder accepts `delimiter` |
| Add null markers | `nulls=['NA', 'NULL']` | Adds to default unquoted-empty-field null handling |
| Preserve quoted markers | `quoted_nulls=False` | Keeps quoted `"NA"` and `""` as strings |
| Skip a preamble | `skip=2` | Before schema/header discovery; comments are handled afterward |
| Limit rows | `n_max=100` or `max_rows=100` | One shared counter after skip/comment/header handling |
| Keep only the schema | `n_max=0` | Preserves a header-only batch |
| Comments | `comment='#'` | Removes text after unquoted markers and skips comment-only rows; quoted markers remain |
| Preserve spaces/tabs | `trim_ws=False` | Disables default trimming of unquoted values |
| Drop blank rows | `skip_empty_rows=True` | Otherwise blank physical rows after the header become all-null rows |
| Read CSV shards | `skip_repeated_header=True` | Skips matching headers only at explicit file boundaries |

Use `tf.codec.csv(string_columns=['id'])` or `csv string_columns=id` to preserve IDs like
`001` while inferring prices. `setdiff`, `intersect` and their `-all` variants
also read the matching lookup key as text. To specify the price type
explicitly, use `csv infer=false | cast price=float64 | csv`.
The corresponding `cast` step is `tf.ops.cast(price='float64')`. Invalid targets such as
`f64` fail plan validation under every error policy. A missing source column
fails when the input schema becomes known.

</details>

<details markdown="1">
<summary>Decoder limits and repair diagnostics</summary>

All decoder size options are checked integers:

| Option | Range | Behavior |
|--------|-------|----------|
| `batch_size` | `1..65536` | Rows per batch |
| `max_error_bytes` | `0..67108864` | Bounds raw diagnostic previews |
| `max_record_bytes` | `0..1073741824` | Default `67108864` bytes (64 MiB); `0` disables the record guard |
| `max_columns` (CSV) | `1..65536` | Default `8192`; overflow fails with `csv_too_many_columns` |
| `max_columns` (JSONL) | `1..65536` | Default `65536` fields in the initial schema |

Record limits apply before a newline is seen, including CSV, JSONL and text.
CSV record overflow fails with `csv_record_too_large`.

Repair audit/raw payloads accept `audit_include_row, audit_columns, audit_redact, audit_hash_columns, audit_max_bytes, audit_max_cell_bytes`. The raw preview is exposed to
those controls as pseudo-column `raw`. CSV repair also accepts
`audit, audit_limit`.

</details>

<details markdown="1">
<summary>JSONL record and schema rules</summary>

JSONL preserves top-level integer literals through signed 64-bit limits.
Larger finite integer literals become decimal strings. If a batch mixes an
integer outside the JavaScript safe range with a float in the same column,
the column becomes strings. Quote IDs to preserve their spelling.
By default, keys absent from the first record are ignored in later rows.
Use `jsonl strict_schema=true` to reject unexpected keys. The builder option
is `strict_schema`.

Each record must be one complete UTF-8 JSON object. Invalid number syntax,
trailing content, embedded NULs and numbers outside finite float64 range follow
the configured malformed-record policy. The encoder rejects nonfinite values.

The first valid record determines schema order. Repeated keys use their first
value. `max_error_bytes` bounds diagnostic previews, and `max_record_bytes` caps the current line.

</details>

#### CSV identity and integer precision

`codec.csv` and `codec.csv_decode` infer initial types from the first batch.
A decimal such as `12.5` after 1,500 integer prices widens the current and
later batches to float64. Incompatible values such as late text in a numeric
column raise an error with the data row and column by default.
Use `type_errors='null'` to replace ordinary conflicts with nulls.
Use `infer_batches=True` only for consumers that reconcile batch schemas.
The precision check still covers earlier integer batches in this mode.

Integer columns read `-0` as zero. CSV writes floating negative zero as `-0.0`.
An initial sample of only integer tokens containing a value beyond int64
defaults to text. A later decimal conflicts with that type.
A decimal can widen earlier integers to float64 only if every one stays
exact. For example, 9007199254740992 can widen and 9007199254740993
cannot. If the integer prefix contains values outside ±9007199254740991,
later integer tokens must also stay exact. In a decimal-first column
later integers may round. Use `safe_integers=True`
to reject all out-of-safe-range integers in floating columns.
Use `infer=False` for literal identifiers or follow it with
`ops.cast(x='float64', on_error='fail')` to read known measurements as floats.

For a JavaScript consumer, use `tf.codec.jsonl_encode(safe_integers=True)` to
write int64 values outside the safe integer range as decimal strings.

Nested JSON objects and arrays retain their numeric tokens. Extract an ID
as text to preserve its spelling. Use `type=int` in the DSL only for signed
64-bit integer literals.

### Operators

[Filter](#row-filtering) · [Rank and sort](#sorting-and-deduplication) ·
[Columns](#column-operations) · [Aggregate](#aggregation) ·
[Join and compare](#joins-and-set-operations) · [Validate](#validation-and-side-channels) ·
[Windows](#sequential-and-window-operations) · [Preprocess](#numeric-and-categorical-data) ·
[Reshape](#reshape) · [Dates](#date-and-time) · [JSON](#json)

The DSL accepts `mutate` for `derive`, `summarise` or `summarize` for
`group-agg`, `distinct` for `unique` and `arrange` for `sort`.

Each `ops` call builds a step for `pipeline`. The last column lists optional
keyword arguments. For example, `tf.ops.sample(20, seed=7)` sets the seed.
An option without a displayed default takes `None`.

Where the table lists *audit fields*, you can control row inclusion,
column selection, redaction, hashing and payload limits with
`audit_include_row`, `audit_columns`, `audit_redact`, `audit_hash_columns`, `audit_max_bytes`, `audit_max_cell_bytes`.

#### Row filtering

| Call | Effect | Keyword arguments |
|---|---|---|
| `ops.filter(expression)` | Keep rows that satisfy the expression | `audit=False`, `audit_limit`, *audit fields* |
| `ops.grep(pattern)` | Match a substring or regular expression | `invert=False`, `column='_line'`, `regex=False` |
| `ops.head(n)` | Take the first n rows | — |
| `ops.tail(n)` | Keep the last n rows | — |
| `ops.skip(n)` | Drop the first n rows | — |
| `ops.sample(n)` | Reservoir sample with a fixed seed or `'random'` | `seed=0` |

#### Sorting and deduplication

| Call | Effect | Keyword arguments |
|---|---|---|
| `ops.sort(columns)` | Sort by one or more columns. Prefix a name with `-` for descending order | — |
| `ops.top(n, column)` | Rank on a single column | `desc=True` |
| `ops.top_k(n, column)` | Take the n largest values | — |
| `ops.bottom_k(n, column)` | Take the n smallest values | — |
| `ops.slice_head(n)` | Alias for `head` | — |
| `ops.slice_tail(n)` | Alias for `tail` | — |
| `ops.slice_min(column)` | Take the n smallest values | `n=1`, `with_ties=False` |
| `ops.slice_max(column)` | Take the n largest values | `n=1`, `with_ties=False` |
| `ops.unique(columns=None)` | Keep the first row for each key | `max_keys`, `sorted=False`, `max_state_bytes`, `mode`, `approx=False`, `bloom_bytes`, `bloom_hashes` |
| `ops.dedup(columns=None)` | Alias for `unique` | `max_keys`, `sorted=False`, `max_state_bytes`, `mode`, `approx=False`, `bloom_bytes`, `bloom_hashes` |

Ranking keeps input order for ties and returns at most n rows. `with_ties=True` is unsupported.
`sorted` on deduplication or grouping assumes equal keys are consecutive.

#### Column operations

| Call | Effect | Keyword arguments |
|---|---|---|
| `ops.select(columns)` | Keep columns in the requested order | — |
| `ops.reorder(columns)` | Alias for `select` | — |
| `ops.relocate(columns)` | Move columns before or after another column | `before`, `after` |
| `ops.rename(**mapping)` | Map existing names to new names | — |
| `ops.derive(columns)` | Map output names to expressions | — |
| `ops.across(columns)` | Apply functions to selected columns | `functions`, `fn`, `names`, `replace` |
| `ops.source_name()` | Append the current source path or name | `result='_source'`, `default=''` |
| `ops.cast(**mapping)` | Map column names to target types | `audit=False`, `audit_limit`, `on_error`, *audit fields* |
| `ops.trim(columns=None)` | Strip surrounding whitespace | — |
| `ops.fill_null(**mapping)` | Supply a replacement per column | `audit=False`, `audit_limit`, *audit fields* |
| `ops.fill_down(columns=None)` | Carry the last non-null value forward | — |
| `ops.clip(column)` | Clamp values to a range | `min`, `max` |
| `ops.replace(column, pattern, replacement)` | Replace literal or regex matches | `regex=False`, `audit=False`, `audit_limit`, *audit fields* |
| `ops.hash(columns=None)` | Append a DJB2 row hash in `_hash` | — |

`select`, `relocate` and `across` accept exact names, ranges (`id:score`),
`starts_with(score_)`, `ends_with(_id)`, `contains(temp)`, `matches(^score_)`,
`where(numeric)`, strict `all_of(score,name)` and lenient `any_of(optional,score)`.
Exclude with `!name` or `-name`, or combine selectors, for example
`starts_with(score_)&!ends_with(raw)`. Names are case-sensitive. Helpers
ignore case. Ranges follow input order and can be reversed.

`tf.ops.across(['starts_with(score_)'], fn='round')` replaces selected numeric columns per row. `tf.ops.across(['name'], functions=['lower'], replace=False, names='{col}_{fn}')` appends templated columns.

`replace` changes string cells and leaves nulls and non-string cells unchanged.
A missing target column is an error when its input schema is known. Regex mode
uses POSIX extended expressions: `^` refers to the start of the original cell,
so replacing `^1` with `a` turns `111` into `a11`. An empty replacement deletes matches.
Regex matching treats UTF-8 characters as units, including `.` and empty matches.
Native builds need an installed UTF-8 character locale; WASM includes one.

For example, replacing `^|$` with `!` wraps `abc` as `!abc!`.

#### Aggregation

| Call | Effect | Keyword arguments |
|---|---|---|
| `ops.stats(stats_list=None)` | Compute selected statistics per column | `exact_limit` |
| `ops.scan(stats_list=None)` | Profile columns with histogram and distinct count estimates | `exact_limit` |
| `ops.frequency(columns=None)` | Count rows by value or key | `max_values`, `overflow`, `other`, `max_state_bytes`, `mode`, `approx`, `audit=False`, `audit_limit`, *audit fields* |
| `ops.group_agg(group_by, aggs)` | Compute named aggregates for each group | `max_groups`, `sorted=False`, `max_state_bytes` |

`stats` and `scan` accept `count`, `missing`, `complete_rate`, `min`, `max`,
`sum`, `avg`, `stddev`, `var`, `skewness`, `kurtosis`, `median`, `p25`,
`p75`, `distinct`, `hist` and `sample`.

By default `stats` and `scan` compute exact quartiles through 256 numeric
values, then compact sorted groups into weighted samples. Estimates can
depend on row order. Use `ops.stats(['median'], exact_limit=10000)`
for exact binary64 ranks with linear interpolation. A column exceeding the
limit fails the operation. Nulls do not count toward the limit.

For grouped data, use `sum`, `avg` (`mean`), `count`, `min` or `max`.
`count` on `*` counts rows. On a column it counts non-null values.
The default output name is `column_function`. In the DSL, write
`group-agg city price:sum price:avg *:count`.

```python
import tranfi as tf
tf.ops.group_agg(['city'], [
    {'column': 'price', 'func': 'sum', 'name': 'total'},
    {'column': 'price', 'func': 'avg', 'name': 'avg_price'},
    {'column': '*', 'func': 'count', 'name': 'rows'},
])
```

#### Joins and set operations

| Call | Effect | Keyword arguments |
|---|---|---|
| `ops.join(file, on)` | Attach matching lookup columns using an inner or left join | `how='inner'`, `max_lookup_rows`, `max_lookup_keys`, `max_lookup_bytes`, `max_state_bytes`, `max_matches_per_row`, `max_output_rows`, `sorted=False` |
| `ops.semi_join(file, on)` | Keep left rows with a match | `max_lookup_rows`, `max_lookup_keys`, `max_lookup_bytes`, `max_state_bytes`, `max_output_rows`, `sorted=False` |
| `ops.anti_join(file, on)` | Keep left rows without a match | `max_lookup_rows`, `max_lookup_keys`, `max_lookup_bytes`, `max_state_bytes`, `max_output_rows`, `sorted=False` |
| `ops.intersect(file)` | Keep one left row per shared key | `columns`, `max_lookup_rows`, `max_lookup_keys`, `max_lookup_bytes`, `max_output_keys`, `max_state_bytes`, `sorted=False` |
| `ops.setdiff(file)` | Keep one left row per key absent from the lookup | `columns`, `max_lookup_rows`, `max_lookup_keys`, `max_lookup_bytes`, `max_output_keys`, `max_state_bytes`, `sorted=False` |
| `ops.intersect_all(file)` | Keep the smaller of the two counts per key | `columns`, `max_lookup_rows`, `max_lookup_keys`, `max_lookup_bytes`, `max_state_bytes`, `sorted=False` |
| `ops.setdiff_all(file)` | Subtract matching occurrences, down to zero | `columns`, `max_lookup_rows`, `max_lookup_keys`, `max_lookup_bytes`, `max_state_bytes`, `sorted=False` |
| `ops.union(file)` | Append and deduplicate | `columns`, `max_lookup_rows`, `max_lookup_bytes`, `max_output_keys`, `max_state_bytes`, `sorted=False` |
| `ops.union_all(file)` | Append all rows, including duplicates | `max_lookup_rows`, `max_lookup_bytes` |
| `ops.stack(file)` | Append a file with an optional source tag | `tag`, `tag_value` |

Use `allow_fs=True` for a trusted lookup file. For set operations, omitting
`columns` compares all columns. If IDs can contain leading zeros, read the
left key as text. `intersect`, `setdiff` and the two variants that count
duplicates then read the corresponding lookup key as text too.

#### Validation and side channels

| Call | Effect | Keyword arguments |
|---|---|---|
| `ops.validate(expression=None)` | Append `_valid` and optionally check failure limits | `audit=False`, `audit_limit`, `max_failures`, `max_failure_rate`, `warn_failure_rate`, `name`, `message`, `rules`, `rules_file`, *audit fields* |
| `ops.assert_(expression=None)` | Enforce a row condition or an aggregate constraint | `action='fail'`, `name='assert'`, `message=''`, `result='_assert'`, `audit=False`, `audit_limit`, `aggregate`, `op`, `value`, `column`, `tolerance`, `rel`, *audit fields* |
| `ops.quarantine(expression)` | Send matching rows to `errors` and remove them from the main output | `name`, `message`, *audit fields* |
| `ops.schema()` | Check types, nulls, ranges, patterns and allowed values | `columns`, `required`, `non_null`, `nullable`, `values`, `min`, `max`, `regex`, `mode='fail'`, `name='schema'`, `message=''`, `result='_schema'`, `audit=False`, `audit_limit`, `max_regex_pattern_bytes`, `max_regex_cell_bytes`, `baseline`, `allow_extra_columns`, `require_values_seen`, *audit fields* |
| `ops.schema_infer()` | Report types and nullability for up to 10,000 rows by default | `rows` |
| `ops.tee()` | Copy selected rows to a side channel as JSON Lines | `expr`, `channel='samples'`, `columns`, `limit=1000`, `every=1`, `name='tee'`, `include_row=True`, *audit fields* |

#### Sequential and window operations

| Call | Effect | Keyword arguments |
|---|---|---|
| `ops.step(column, func)` | Compute a running sum, average, minimum, maximum or lag | `result`, `missing`, `on_type_error` |
| `ops.window(column, size, func)` | Apply a function over a fixed window | `result`, `missing`, `on_type_error` |
| `ops.rolling_sum(column, size)` | Sum a sliding window | `result`, `missing`, `on_type_error` |
| `ops.rolling_mean(column, size)` | Average a sliding window | `result`, `missing`, `on_type_error` |
| `ops.rolling_min(column, size)` | Minimum in a sliding window | `result`, `missing`, `on_type_error` |
| `ops.rolling_max(column, size)` | Maximum in a sliding window | `result`, `missing`, `on_type_error` |
| `ops.rolling_any(column, size)` | Test whether any value is true | `result`, `nulls='ignore'` |
| `ops.rolling_all(column, size)` | Test whether all values are true | `result`, `nulls='ignore'` |
| `ops.lead(column)` | Read a later row | `offset=1`, `result` |
| `ops.lag(column)` | Read an earlier row | `offset=1`, `result` |
| `ops.shift(column)` | Choose lag or lead by type | `offset=1`, `result`, `type='lag'` |
| `ops.rowid(columns=None)` | Number rows globally or within each key | `result`, `sorted=False`, `max_keys`, `max_state_bytes` |
| `ops.rleid(columns)` | Number consecutive runs of the same key | `result` |

Running functions include `running-sum`, `running-avg`, `running-min`,
`running-max` and `lag`.

#### Numeric and categorical data

| Call | Effect | Keyword arguments |
|---|---|---|
| `ops.bin(column, boundaries)` | Assign intervals by boundary values | `missing`, `on_type_error` |
| `ops.normalize(columns)` | Scale by min-max or z-score over the input | `method='minmax'`, `audit=False`, `audit_limit`, `missing`, `on_type_error`, *audit fields* |
| `ops.onehot(column)` | Create indicator columns | `drop=False`, `categories`, `max_categories`, `unknown`, `max_state_bytes` |
| `ops.label_encode(column)` | Map categories to integers | `result`, `categories`, `max_categories`, `unknown`, `max_state_bytes` |
| `ops.interpolate(column)` | Fill gaps using neighboring values | `method='linear'`, `missing`, `on_type_error` |
| `ops.ewma(column, alpha)` | Compute an exponentially weighted moving average | `result`, `missing`, `on_type_error` |
| `ops.anomaly(column)` | Flag anomalies by streaming z-score | `threshold=3.0`, `result`, `missing`, `on_type_error` |
| `ops.acf(column)` | Compute an autocorrelation table | `lags=20`, `missing`, `on_type_error` |

A full normalization, interpolation or autocorrelation needs permission
to buffer input. For `onehot`, supply `categories` when later batches might
introduce new values. The CSV encoder rejects a change in output columns.

#### Reshape

| Call | Effect | Keyword arguments |
|---|---|---|
| `ops.explode(column)` | Split a field into rows | `delimiter=','`, `max_tokens_per_row`, `max_output_rows_per_input_row`, `max_output_rows_per_batch`, `max_token_bytes` |
| `ops.split(column, names)` | Split a field into named columns | `delimiter=' '` |
| `ops.unpivot(columns)` | Turn selected columns into name and value rows | `max_output_rows_per_input_row`, `max_output_rows_per_batch` |
| `ops.pivot(name_column, value_column)` | Turn categories into columns | `agg`, `categories`, `max_categories`, `sorted=False` |

#### Date and time

| Call | Effect | Keyword arguments |
|---|---|---|
| `ops.datetime(column)` | Extract date or time parts | `extract`, `missing`, `on_type_error` |
| `ops.date_trunc(column, trunc)` | Truncate to year, month, day, hour, minute or second | `result`, `missing`, `on_type_error` |

#### JSON

| Call | Effect | Keyword arguments |
|---|---|---|
| `ops.json_extract(path, result)` | Read a JSON Pointer or simple JSONPath into a column | `column='_line'`, `type='string'` |
| `ops.json_filter(path)` | Test a path or compare its value | `op='exists'`, `value`, `column='_line'`, `type='auto'` |
| `ops.json_schema(schema)` | Check JSON text against the supported JSON Schema subset | `column='_line'`, `mode='annotate'`, `result='_valid'`, `audit=False`, `audit_limit`, *audit fields* |
| `ops.json_flatten(fields)` | Append one column per declared path | `column='_line'` |
| `ops.flatten()` | Pass rows through unchanged. Use `json_flatten` for nested fields | — |

### Expressions

Used in `filter`, `derive`, `validate`, and `assert_`. Reference columns with `col('name')`.

```python
import tranfi as tf

tf.ops.filter(tf.expr("col('age') > 25 and contains(col('name'), 'A')"))
tf.ops.derive({
    'full':  tf.expr("concat(col('first'), ' ', col('last'))"),
    'grade': tf.expr("if(col('score')>=90, 'A', if(col('score')>=80, 'B', 'C'))"),
})
```

#### Available functions

| Category | Functions |
|----------|-----------|
| Arithmetic | `+` `-` `*` `/` |
| Comparison | `>` `>=` `<` `<=` `==` `!=` |
| Logic | `and` `or` `not` |
| String | `upper(s)` `lower(s)` `initcap(s)` `len(s)` `trim(s)` `left(s,n)` `right(s,n)` `concat(a,b,...)` `replace(s,old,new)` `slice(s,start,len)` `pad_left(s,w)` `pad_right(s,w)` |
| Predicates | `starts_with(s,prefix)` `ends_with(s,suffix)` `contains(s,sub)` `between(x,left,right)` `inrange(x,left,right)` |
| Date/time | `year(x)` `month(x)` `day(x)` `hour(x)` `minute(x)` `second(x)` `weekday(x)` `epoch(x)` `date_trunc(x,unit)` |
| Conditional | `if(cond,then,else)` `case_when(cond,value,...,default)` `case_match(value,key,result,...,default)` `if_any(pred,...)` `if_all(pred,...)` `coalesce(a,b,...)` `nullif(a,b)` |
| Math | `abs(x)` `round(x)` `floor(x)` `ceil(x)` `sign(x)` `pow(x,y)` `sqrt(x)` `log(x)` `exp(x)` `mod(a,b)` `greatest(a,b,...)` `least(a,b,...)` |

Aliases: `substr`=`slice`, `length`=`len`, `lpad`=`pad_left`, `rpad`=`pad_right`, `min`=`least`, `max`=`greatest`. Date/time functions are row-local and accept date/timestamp values plus parseable date/timestamp strings; `weekday()` returns `0=Sunday` through `6=Saturday`.

```python
import tranfi as tf

tf.ops.derive({
    'year': tf.expr("year(col('date'))"),
    'month_start': tf.expr("date_trunc(col('date'), 'month')"),
})
```

### Recipes

Pass a built-in name to `pipeline`. The `look` recipe requires blocking permission.

```python
import tranfi as tf

result = tf.pipeline('preview').run(input_file='data.csv')
result = tf.pipeline('freq').run(input_file='data.csv')
```

| Recipe | Pipeline | Description |
|--------|----------|-------------|
| `profile` | `csv \| stats \| csv` | Default per-column statistics |
| `preview` | `csv \| head 10 \| csv` | First 10 rows |
| `schema` | `csv \| head 0 \| csv` | Column names only |
| `sniff` | `csv \| schema infer rows=1000 \| csv` | Bounded-memory schema/type/nullability sniff |
| `summary` | `csv \| stats count,min,max,avg,stddev \| csv` | Summary statistics |
| `count` | `csv \| stats count \| csv` | Non-null count per column |
| `cardinality` | `csv \| stats count,distinct \| csv` | Non-null count and estimated distinct values per column |
| `distro` | `csv \| stats min,p25,median,p75,max \| csv` | Five-number summary |
| `freq` | `csv \| frequency \| csv` | Value frequency |
| `dedup` | `csv \| dedup \| csv` | Remove duplicates |
| `clean` | `csv \| trim \| csv` | Trim whitespace |
| `sample` | `csv \| sample 100 \| csv` | Up to 100 rows, fixed seed |
| `head` | `csv \| head 20 \| csv` | First 20 rows |
| `tail` | `csv \| tail 20 \| csv` | Last 20 rows |
| `csv2json` | `csv \| jsonl` | CSV to JSONL |
| `json2csv` | `jsonl \| csv` | JSONL to CSV |
| `tsv2csv` | `csv delimiter="\t" \| csv` | TSV to CSV |
| `csv2tsv` | `csv \| csv delimiter="\t"` | CSV to TSV |
| `look` | `csv \| table` | Pretty-print table |
| `histogram` | `csv \| stats hist \| csv` | Distribution histograms |
| `hash` | `csv \| hash \| csv` | Row hash for change detection |
| `samples` | `csv \| stats sample \| csv` | Sample values per column |

List recipe names and descriptions at runtime.

```python
import tranfi as tf

for r in tf.recipes():
    print(f"{r['name']:15} {r['description']}")
```

### Prepared transform API

The [fitting example](#prepared-reusable-transforms) shows the shape of the
recipe, input schema and table. Recipe, analyzer, plan and apply handles
are context managers. Outside a `with` block call `close()` on each handle.

| Call | Result |
|---|---|
| `tf.safe_transform_limits()`, `tf.TransformLimits(**overrides)` | Resource bounds. `limits.to_dict()` returns the fields |
| `tf.TransformCancelToken()` | Call `token.request()` to cancel and inspect `token.requested` for status |
| `tf.TransformRecipe.from_json(recipe_json)` | Recipe handle from JSON text or bytes |
| `recipe.sha256(schema)` | Fingerprint of the recipe and input schema |
| `recipe.analyzer(schema)` | `TransformAnalyzer` for reference batches |
| `analyzer.push(table)` | Update learned statistics |
| `analyzer.finalize()` | Fitted `TransformPlan` |
| `plan.to_bytes()`, `tf.TransformPlan.from_bytes(data)` | Export or import TFTR bytes |
| `plan.schema_json(which='output')` | Input or output schema as JSON bytes |
| `plan.recipe_sha256()` | Fitted recipe and input schema fingerprint |
| `plan.apply(schema)` | `TransformApply` for compatible batches |
| `apply.run(table)` | `DenseResult` with `rows`, `columns`, `dtype` and row-major `data` |
| `apply.run_csr(table)` | `CSRResult` with the same shape, `dtype`, sparse `data`, `indices` and `indptr` |

The recipe and plan methods accept `limits=`. Pass `cancel_token=` to
`analyzer`, `from_bytes` or `apply`. Prepared operations report a numeric
`TranfiTransformError.code`.
