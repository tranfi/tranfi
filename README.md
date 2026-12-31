# Tranfi

Tranfi reads CSV, JSON Lines and plain text. The same pipeline runs on the
command line, in [Python](py/), in [Node.js or a browser](js/) and in C.

- **Get started** · [Install](#install) · [Quick start](#quick-start) · [Shell pipes](#shell-pipes-and-quoted-pipelines) · [Examples](#examples)
- **Process data** · [Streaming and memory](#streaming-and-memory) · [Prepared transforms](#prepared-reusable-transforms) · [DuckDB](#duckdb-engine)
- **Develop** · [Build](#build) · [Testing](#testing) · [Benchmarks](#benchmarks)
- **API reference** · [CLI](#cli-reference) · [Pipe DSL](#pipe-dsl) · [Codecs](#codecs) · [Transforms](#transforms) · [Expressions](#expressions) · [C](#c-api)

## Install

Choose one package. Both include the `tranfi` command.

```bash
pip install tranfi
```

```bash
npm install tranfi
```

After a local npm install, use `npx tranfi` in the shell examples. Python
requires 3.9 or newer. On Linux x86-64 with glibc 2.28 or newer, pip offers
a CPython wheel and npm includes a Node-API 8 addon. Building the Python
package from source requires a C compiler. Node can fall back to WebAssembly.
For the standalone C command, see [Build](#build).

## Quick start

Keep people older than 25. The first `csv` reads the header and rows, `filter`
tests each row, and the last `csv` writes the result.

```bash
printf 'name,age\nAlice,30\nBob,25\n' | tranfi -q 'csv | filter "age > 25" | csv'
```

```text
name,age
Alice,30
```

`-q` hides the run statistics that `tranfi` otherwise prints to stderr.

### Python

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

You can also define `over25` with a single string.

<!-- readme-test: python-api -->
```python
over25 = tf.pipeline('csv | filter "age > 25" | csv')
```

### Node.js

Save the example as a `.mjs` file and run it with Node.

```js
import { codec, ops, pipeline } from 'tranfi'

const people = 'name,age\nAlice,30\nBob,25\n'
const over25 = pipeline([
  codec.csv(),
  ops.filter('age > 25'),
  codec.csvEncode()
])
const result = await over25.run({ input: people })
console.log(result.outputText.trimEnd())
```

You can also define `over25` with a single string.

<!-- readme-test: js-api -->
```js
const over25 = pipeline('csv | filter "age > 25" | csv')
```

## Examples

### Files and standard input

These commands assume `data.csv` has the columns used by each pipeline.

For a single operation, pass the operation and its arguments as shell words.
Tranfi reads the format from the filename or samples piped input.

```bash
tranfi -q -i data.csv head 1
tranfi -q head 1 < data.csv | tranfi -q jsonl
tranfi -q --allow-blocking 'head 5 | table' < data.csv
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

### Group, join and convert files

To total sales by city, multiply each price by its quantity before grouping.

```bash
tranfi -q 'csv | derive total=col(price)*col(qty) | group-agg city sum:total:sales | csv' < data.csv
```

In `sum:total:sales`, `sum` is the function, `total` is the input column and
`sales` is the name of the result. Add a lookup or change the output format
by inserting another stage.

```bash
# Keep rows where age > 25, then the 100 oldest
tranfi -q 'csv | filter "age > 25" | top-k 100 age | csv' < data.csv

# Group and aggregate
tranfi -q 'csv | group-agg city sum:price:total avg:price:avg_price count:*:rows | csv' < data.csv

# Count values
tranfi -q 'csv | frequency city | csv' < data.csv

# Join with a lookup file
tranfi -q 'csv | join lookup.csv on city | csv' < data.csv

# Convert CSV to JSON Lines
tranfi -q 'csv | filter "age > 25" | jsonl' < data.csv

# Profile a file with built-in recipes
tranfi profile < data.csv
tranfi sniff < data.csv       # schema, types and null counts in bounded memory

# Read and write files instead of stdin and stdout
tranfi -i input.csv -o output.csv 'csv | select name,age | csv'

# List built-in recipes
tranfi -R
```

### Expressions and time series

These commands read CSV from standard input. Add `< data.csv` to read a file.

```bash
# Row-local date/time columns
tranfi "csv | derive y=year(col(date)) month_start=date_trunc(col(date),'month') | csv"

# Combined pipeline
tranfi 'csv | filter "col(age) > 25" | sort -score | head 10 | csv'

# Running sum + moving average
tranfi 'csv | step price running-sum cumsum | rolling-mean price 3 ma3 | csv'

# Extract date parts
tranfi 'csv | datetime date year,month,day | csv'

# String functions in derive
tranfi 'csv | derive upper_name=upper(col(name)) initials=slice(col(name),0,1) | csv'

# Conditional expressions
tranfi "csv | derive label=if(col(age)>25,'senior','junior') | csv"
tranfi "csv | derive band=case_when(col(age)<18,'minor',col(age)<65,'adult','senior') region=case_match(col(city),'NY','east','LA','west','other') | csv"
tranfi 'csv | filter "if_any(col(score1)>90,col(score2)>90)" | csv'

# Data prep: smoothing, differencing, anomaly detection
tranfi 'csv | ewma price 0.3 | diff price | anomaly price 3.0 | csv'
# Return null for incompatible values or missing columns
tranfi 'csv | ewma price 0.3 on_type_error=null | bin score 10,20,30 missing=null | csv'

# ML preprocessing: encode, normalize, split
tranfi --allow-blocking 'csv | label-encode city city_id categories=NY,LA unknown=other | onehot color categories=red,blue,green unknown=null --drop | normalize score minmax | split-data 0.8 | csv'

# Time series: interpolate nulls, autocorrelation
tranfi --allow-blocking 'csv | interpolate price linear | csv'
tranfi --allow-blocking 'csv | acf price 20 | csv'
```

### Counting distinct values

The default count is exact. Use `mode=approx` for an estimate, `overflow=other`
to group excess values, or `max_state_bytes` to limit retained state.

```bash
tranfi 'csv | frequency city | csv'
tranfi 'csv | frequency city mode=approx max_values=1000 | csv'
tranfi 'csv | frequency city max_values=10000 overflow=other other=REST audit audit_limit=1000 | csv'
tranfi 'csv | frequency city max_state_bytes=33554432 | csv'
```

### Searching logs and replacing text

```bash
tranfi 'text | grep error | text' < server.log
tranfi 'text | grep -v debug | head 100 | text' < app.log
tranfi 'text | grep -r "^error:.*timeout" | text' < server.log
tranfi 'csv | replace --regex name "A.*e" X | csv'
```

## Streaming and memory

`filter` and `derive` process one batch at a time. `unique` and `group-agg`
can retain a key for every distinct value. A full `sort` needs the entire
input before it can return a row. Check the plan before running a large job.
The Python and Node guides also show how to stream the output so the caller
doesn't accumulate it in memory.

```bash
# Print the compiled plan, including what each step keeps in memory
tranfi -j 'csv | head 10 | csv'

# A readable report from the standalone C command (build it with make build-c)
./build/tranfi --explain 'csv | sort -score | head 100 | csv'

# Operations that need the whole input are refused by default
tranfi 'csv | sort -score | csv' # readme-test: rejects-blocking

# Allow them explicitly for inputs you know are small
tranfi --allow-blocking 'csv | sort -score | csv'

# Or set a memory budget; operations with bounded state check their estimate against it
tranfi --memory max:64MB 'csv | unique city max_keys=10000 | csv'
tranfi --memory max:64MB 'csv | unique city max_state_bytes=33554432 | csv'
tranfi --memory max:64MB 'csv | unique city mode=approx bloom_bytes=1048576 | csv'

# Write run statistics to a file
tranfi --stats-json run.ndjson 'csv | filter "col(age) > 25" | csv' < data.csv > out.csv
```

The same options exist in Python and Node.js: pass `allow_blocking=True` /
`allowBlocking: true` or `memory="64MB"` / `memory: "64MB"` to `run()`.

<details markdown="1">
<summary>More examples of bounded operations</summary>

```bash
tranfi -j 'csv | top-k 100 score | csv'
tranfi -j 'csv | slice-min score n=100 | csv'
tranfi -j 'csv | unique city max_keys=100000 | csv'
tranfi -j 'csv | unique city max_state_bytes=33554432 | csv'
tranfi -j 'csv | unique city sorted=true | csv'
tranfi -j 'csv | unique city mode=approx bloom_bytes=1048576 bloom_hashes=7 | csv'
tranfi -j 'csv | rowid city max_state_bytes=33554432 | csv'
tranfi -j 'csv | group-agg city sum:amount:total max_groups=50000 | csv'
tranfi -j 'csv | group-agg city sum:amount:total max_state_bytes=33554432 | csv'
tranfi -j 'csv | group-agg city sum:amount:total sorted=true | csv'
tranfi -j 'csv | frequency city max_values=10000 | csv'
tranfi -j 'csv | frequency city max_state_bytes=33554432 | csv'
tranfi -j 'csv | onehot city max_state_bytes=33554432 | csv'
tranfi -j 'csv | label-encode city max_state_bytes=33554432 | csv'
tranfi -j 'csv | intersect lookup.csv max_lookup_bytes=1048576 max_state_bytes=33554432 | csv'
tranfi -j 'csv | join lookup.csv on city max_lookup_bytes=1048576 max_state_bytes=33554432 | csv'
tranfi -j 'csv | union lookup.csv max_state_bytes=33554432 | csv'
tranfi -j 'csv | frequency city max_values=10000 overflow=other other=REST audit audit_limit=1000 | csv'
tranfi -j 'csv | schema infer rows=10000 | csv'
```

</details>

### Spilling to disk

`sort`, and unsorted `unique`, `group-agg`, `pivot`, joins and set operations,
can spill to a temporary directory instead of keeping everything in memory.
Some of them also need a cap; see the details below. The directory must already
exist, belong to the current user and be private:

```bash
mkdir -m 700 -p /tmp/tranfi-spill
```

```bash
tranfi --spill-dir /tmp/tranfi-spill --memory max:64MB 'csv | sort age | csv' < input.csv > sorted.csv
tranfi --spill-dir /tmp/tranfi-spill --memory max:64MB 'csv | unique city | csv' < input.csv > dedup.csv
tranfi --spill-dir /tmp/tranfi-spill --memory max:64MB 'csv | group-agg city sum:sales:total | csv' < input.csv > grouped.csv
tranfi --spill-dir /tmp/tranfi-spill --memory max:64MB 'csv | pivot metric value sum max_categories=100 | csv' < input.csv > wide.csv
tranfi --spill-dir /tmp/tranfi-spill --memory max:64MB 'csv | anti-join lookup.csv on=city | csv' < input.csv > unmatched.csv
tranfi --spill-dir /tmp/tranfi-spill --memory max:64MB 'csv | intersect lookup.csv columns=city | csv' < input.csv > matched-distinct.csv
tranfi --spill-dir /tmp/tranfi-spill --memory max:64MB 'csv | union lookup.csv columns=city | csv' < input.csv > union-distinct.csv
tranfi --spill-dir /tmp/tranfi-spill --memory max:64MB 'csv | unique city | csv'
```

Spilling works in the CLI, Python and Node.js. The WebAssembly build cannot
spill.

<details markdown="1">
<summary>Spill targets, estimates and explain output</summary>

`--explain` prints the normalized DSL, the execution target (`native`,
`native_spill` or `duckdb_sql`) and the validated plan as `ir_json`. Each
step reports the growth of its state and either a byte estimate or the
reason one cannot be calculated.

For native and Wasm runs the `stats` channel names the `execution_target`
(`native`, `native_spill` or `wasm`). `state_bytes_estimate` is a planning
estimate based on operator limits. Spill counters measure actual runs,
bytes and output.

</details>

### Memory contract

Each step in the compiled plan describes what it retains, when it emits
rows and how it determines output columns.

| Field | Value | Meaning |
|---|---|---|
| `memory_class` | `row_local` | Only the current batch, as in `filter` or `derive` |
| | `bounded_state` | A fixed limit or window, as in `tail`, `top-k` or `rolling-mean` |
| | `key_state` | State grows with distinct keys, as in unsorted `unique` |
| | `blocking` | May buffer the full input or output, as in `sort` or `normalize` |
| | `external` | Uses external storage, such as native spill runs |
| `emit_class` | `per_batch` | Can emit during input |
| | `on_flush` | Emits only at the end, as in `tail` |
| | `mixed` | Can emit during input and at the end or on side channels |
| `schema_class` | `stable` | Input schema determines output columns |
| | `parametric` | Arguments determine output columns |
| | `data_dependent` | Values or external files determine output columns |
| `state_estimate` | `O(...)` | Growth of retained state, for example `O(distinct_keys)` |

<details markdown="1">
<summary>Operator-specific notes</summary>

**Ranking and slicing**

`slice-head` and `slice-tail` are aliases for `head` and `tail`. Only `tail`
waits until the end of input. `slice-min` and `slice-max` accept
`with_ties=false`. They reject `with_ties=true`.

The DSL compiler rewrites a single-column `sort -col | head N` to bounded
`top` and `sort col | head N` to bounded `bottom-k`. Equal values keep their
input order, including at the cutoff. The heap retains up to N rows, one
index and one 64-bit input ordinal per slot. Multi-column sorts stay blocking.

When a numeric CSV or JSONL column widens, or a JSONL column starts with nulls,
ranking, sorting, sampling, tail, lead, lag, fill-down and pivot update
retained values. In `unique`, `rowid`, `rleid`, `group-agg` and pivot
group keys, nulls stay equal across batches and an integer matches the same
value stored as a float. Numeric keys treat both signs of zero as equal,
including in joins and set operations. A change that would lose retained
integer precision or alter an existing spill file's layout stops the
operation with a column error.

**Aggregation and nulls**

Unsorted `group-agg` hashes keys and preserves their types. With `sorted=true`
it holds just the current key and accumulators. It emits each group on a key
change and the last group at the end of the input.

Native `group-agg` preserves int64 minima and maxima. Sums and averages use
compensated floating-point addition in hash, sorted and spill modes. Their
results are still limited to float64 precision.

`count:column:name` counts non-null values. `count:*:name` counts rows.
`sum`, `avg`, `min` and `max` skip nulls and return null for an all-null
group. For a column inferred as text after an empty sample, numeric
aggregation accepts complete numeric strings. Other strings, booleans,
dates and timestamps cause an error.

**Spill requirements and output order**

| Operation | Behavior with native `--spill-dir` |
|---|---|
| `sort` | Stable external merge. `--memory max:SIZE` controls the run size |
| `unique`, `dedup` | First row for each key, in input order |
| `group-agg` | One row per group, in first-seen order |
| `pivot` | First-seen group order. Requires `categories` or `max_categories` to bound the output width |
| Inner or left `join` | Requires `max_matches_per_row`. Preserves left order and lookup order within a key |
| `semi-join`, `anti-join` | Preserve left order and never multiply rows |
| `intersect`, `setdiff` | Preserve the first qualifying left row per key |
| `intersect-all`, `setdiff-all` | Keep the matching or remaining occurrences in left order |
| `union` | Keep the first row for each key, scanning the main input before the file |

Use a directory you own. A world-writable root must have the sticky bit.
Tranfi creates a private `0700` session directory and `0600` run files, then
removes them after the merge or when the pipeline is freed.

**Exact and approximate counts**

- `max_state_bytes` limits retained hash state. Count limits include
  `max_keys`, `max_groups`, `max_values` and `max_categories`. Exceeding a
  limit normally stops the run. With `--memory`, uncapped key state or an
  estimate above the budget fails the preflight check.
- `unique mode=approx` and `dedup mode=approx` use a Bloom filter with
  `bloom_bytes=1048576` and `bloom_hashes=7` by default. A false positive
  drops a first occurrence. This mode excludes `sorted=true`, disk spill,
  `max_keys` and `max_state_bytes`.
- `frequency mode=approx max_values=N` tracks up to N candidate keys.
  It emits `value,count,error`. The lower bound is `count - error`.
- `frequency max_values=N overflow=other other=LABEL` keeps the first N
  exact values and groups later new values under `LABEL`. Reserve that
  label because an actual value equal to it counts in the same bucket.
  Add `audit audit_limit=N` for bounded `category_overflow` records.
- To limit row expansion, use `max_output_rows_per_input_row` and
  `max_output_rows_per_batch` on `explode` or `unpivot`. `explode` also
  accepts `max_tokens_per_row` and `max_token_bytes`.

**Join and set keys**

- Integer `7` matches `7.0`. Integer `9007199254740993` stays distinct
  from `9007199254740992.0`. For sets, null matches null and differs from
  literal `\N`. A column containing only nulls can be compared with a
  populated column. Other incompatible key types raise an error.
- `setdiff`, `intersect` and their `-all` variants read lookup keys as text
  when the main key is text. Subtracting `101, 102` from `101, 102, A7`
  leaves `A7`. To keep `001` distinct from `1`, declare the main key before
  inference, even if the first batch is blank or numeric. For example,
  use `csv string_columns=id | setdiff old.csv columns=id | csv`.
- With `sorted=true`, joins and set operations check that each input is
  nondecreasing. Sort text lexically (`10` before `2`) and put nulls last.
  A sorted inner or left join needs `max_matches_per_row` to bound
  duplicate matches. A sorted `union` prefers the left row on equal keys.
  `union-all` appends the file without keeping a duplicate index.

</details>

### Run statistics

Every run reports what it did as newline-delimited JSON. The CLI prints it to
stderr; hide it with `-q` or write it to a file with `--stats-json FILE`. In
Python and Node.js it is `result.stats_text` / `result.statsText`.

The CLI checks `-o` and `--stats-json` against each other, the primary input,
the recipe and files used by pipeline steps before writing. This includes
hard links and symlinks. Shell redirection opens files before Tranfi starts.
Use a separate destination when redirecting output.

For `csv | unique city | csv` on a three-row file (shortened):

```text
{"rows_in":3,"rows_out":2,"bytes_in":47,"bytes_out":36}
{"type":"step_stats","steps":[{"index":1,"op":"unique","memory_class":"key_state","warnings":["unbounded_state"],"rows_in":3,"rows_out":2,...}]}
```

The first line summarizes the whole run. The second has one entry per step.
`filter` and `grep` also write a short `{"op":...,"rows_in":...,"rows_out":...}`
line before the summary.

| Field | Meaning |
|-------|---------|
| `index`, `op` | Step position and operation name |
| `rows_in`, `rows_out`, `batches_in`, `batches_out` | What went into and came out of the step |
| `memory_class`, `emit_class`, `schema_class`, `state_estimate` | The step's [memory contract](#memory-contract) |
| `state_bytes_estimate`, `state_bytes_reason` | Estimated retained bytes, or why no estimate is possible |
| `execution_target` | `native`, `native_spill` or `wasm` |
| `warnings` | Any of `blocking`, `flush_latent`, `unbounded_state`, `data_dependent_schema` |

Steps that keep state add measured counters such as `tracked_keys` and
`retained_state_bytes`, steps that spill add spill counters, and validation
steps add pass and fail counts.

<details markdown="1">
<summary>Statistics fields by operation</summary>

Spill counters are `spill_bytes`, `spill_runs`, `spill_output_batches` and
`spill_output_rows`.

- `rowid` with key columns: `tracked_keys`, `tracked_key_bytes`,
  `retained_state_bytes`, `max_state_bytes`.
- `unique` / `dedup`: `tracked_keys`, `tracked_key_bytes`,
  `retained_state_bytes`, `max_state_bytes`. With spill: spill counters and
  `spill_distinct_rows`. In approximate mode: `approximate`, `bloom_bytes`,
  `bloom_bits`, `bloom_hashes`, `approx_inserted`, `approx_filtered`.
- `group-agg`: `tracked_groups`, `tracked_key_bytes`, `retained_state_bytes`,
  `max_state_bytes`. With spill: spill counters and `spill_distinct_groups`.
- `pivot`: `tracked_categories`. With spill: spill counters,
  `spill_distinct_groups` and `tracked_key_bytes`.
- `join`, `semi-join`, `anti-join`: `lookup_rows`, `lookup_keys`,
  `lookup_key_bytes`, `lookup_row_refs`, `lookup_batch_bytes`,
  `retained_state_bytes`, `max_state_bytes`. With spill (inner/left joins,
  semi-join, anti-join): spill counters and `spill_kept_rows`.
- `intersect`, `setdiff`, duplicate-eliminating `union`: `lookup_keys`,
  `lookup_key_bytes`, `emitted_keys`, `emitted_key_bytes`,
  `retained_state_bytes`, `max_state_bytes`. With spill: spill counters and
  `spill_distinct_rows`; `intersect-all` / `setdiff-all` report
  `spill_kept_rows` instead.
- `frequency`: `tracked_values`, `tracked_key_bytes`, `overflow_count`,
  `retained_state_bytes`, `max_state_bytes`. In approximate mode:
  `approximate` and `approx_replacements`, and the output columns are
  `value,count,error`.
- `onehot`, `label-encode`: `tracked_categories`, `category_value_bytes`,
  `retained_state_bytes`, `max_state_bytes`; `onehot` also reports
  `category_output_name_bytes`.
- `validate`: `checked_rows`, `passed_rows`, `failed_rows`, `audit_emitted`,
  `rule_count`, and counters for each rule.
- `schema`: `checked_rows`, `passed_rows`, `failed_rows`, `violation_count`,
  `audit_emitted`, and `required_failures`, `type_failures`,
  `nullable_failures`, `values_failures`, `min_failures`, `max_failures`,
  `regex_failures`, `schema_failures`. With a baseline: `baseline_mode`,
  `allow_extra_columns`, `require_values_seen`, `extra_column_failures`,
  `missing_category_failures`.
- Aggregate `assert`: `assert_mode` (`"aggregate"`), `aggregate`,
  `aggregate_column`, `comparison`, `threshold`, `tolerance`,
  `relative_tolerance`, `aggregate_value`, `aggregate_rows`,
  `aggregate_non_null`, `aggregate_missing`, `aggregate_passed`.

Byte counters measure Tranfi's own storage for keys and state, not allocator
overhead. `max_state_bytes` is enforced exactly for `rowid`, `unique`, `dedup`,
`group-agg`, `frequency`, `onehot`, `label-encode`, hash joins, and hash-based
duplicate-eliminating set operations.

</details>

<details markdown="1">
<summary>Audit records</summary>

Some operations can also write one record per affected row when you ask with
`audit=true audit_limit=N`: rows dropped by `filter`, `assert action=filter`,
`schema mode=filter` and `json-schema mode=filter`; `validate` failures;
repaired CSV rows; `tee` snapshots; standalone `quarantine` rows; value changes
from `fill-null`, `replace`, `cast` and `normalize`; and `frequency
overflow=other` overflows. Records are JSON Lines with a stable `event` name,
the source row number, operation details and, optionally, the row itself.

Records go to `stats`, `errors` or `samples`. Use `audit_include_row` for
row inclusion, `audit_columns` for column selection, `audit_redact` and
`audit_hash_columns` to obscure values, and `audit_max_bytes` and
`audit_max_cell_bytes` to limit size.

</details>

### Embedding and host policies

Python and Node collect main output by default. For large results, choose
one of the following interfaces.

| Host | Stream output | Combine files |
|---|---|---|
| [Python](py/#running-pipelines) | `iter_chunks` or `run(input_file=path, on_output=writer.write, collect_output=False)` | `input_files` and `source_column` |
| [Node.js](js/#running-pipelines) | `writeTo`, `toReadable` or `iterChunks` | `inputFiles` and `sourceColumn` |
| [Browser](js/#browsers-and-workers) | `tf.stream` or `tranfi/wasm/worker` | Supply file chunks from the host |
| [C](#c-api) | `tf_pipeline_set_sink`, `tf_pipeline_drain` or `tf_pipeline_pull` | `tf_pipeline_set_source_name` and `tf_pipeline_flush_input` |

Python and Node decompress `.gz` paths by default. Set `compression` to
`none` or `gzip` to override detection. Each file boundary flushes the
last record while keeping the same transforms and output encoder. A short
first file can establish column types. Use `csv skip_repeated_header=true`
to ignore a repeated header at a file boundary.

Python and Node deny plan file reads by default. Supplying `spill_dir` or
`spillDir` also enables filesystem access unless you explicitly set
`allow_fs=False` or `allowFs: false`. For trusted lookups without spill, set
`allow_fs=True` or `allowFs: true`. Rule files additionally require
`allow_rules_file=True` or `allowRulesFile: true`. These settings control
paths inside a plan. The caller supplies input paths separately.

Use `workspace_root` or `workspaceRoot` to restrict resolved paths to a
directory. The resolver checks canonical paths, including symlinks. Native
POSIX builds recheck paths when opening them. If other users can change
the directory, keep file access in the host. For C plans requiring access
controls, use `tf_pipeline_create_with_host_policy`.

## Prepared reusable transforms

Fit a transform on reference data when future batches must use the same
means, scales or category labels. Feed typed batches to an analyzer, finalize
the plan, then apply it to new batches. The plan can be saved and loaded
across bindings.

In 0.3.0, keep `"version": 1` in the recipe and remove `policyVersion`.
Refit plans saved before 0.3.0. New plans use TFTR format 2.

| Task | Supported methods |
|------|-------------------|
| Fill missing numeric values | Zero, constant, mean, exact median, or leave missing |
| Flag missing inputs | Optional `missingIndicator` on each recipe column |
| Scale numeric values | Standard, min-max, robust, smoothed robust, or no scaling |
| Handle categories | Mode imputation, label encoding, one-hot encoding or signed binary encoding, discovered or fixed numeric and UTF-8 dictionaries |
| Choose numeric or categorical handling | Optional inference from finite integer values and a category limit |

Inputs are typed `float32`, `float64` or `utf8` columns. Declare categorical
columns explicitly to use a fixed dictionary. This keeps the same output
columns across batches or training folds even if a category is absent.
UTF-8 inputs require an encoder. Categorical constant imputation is unsupported.

Start with the [Node/WASM](js/#prepared-reusable-transforms) or
[Python](py/#prepared-reusable-transforms) example.

<details markdown="1">
<summary>Fitting, replaying data and saving plans</summary>

Analysis plus finalization corresponds to `fit`; applying a plan corresponds to
`transform`. To transform the reference data itself (`fit_transform`), replay it
through the finalized plan in a second pass.

Plans store learned state, resolved operations and frozen schemas in the portable
TFTR format.
`plan.recipeSha256()` / `plan.recipe_sha256()` identify the canonical recipe and
input schema without parsing private artifact bytes.

Prepared transforms use typed tables. The ordinary byte-stream pipeline keeps
its separate `create -> push -> finish -> pull` lifecycle.

</details>

<details markdown="1">
<summary>Category inference, missing values and unknown categories</summary>

**Kind inference**

The `finite-integer-cardinality-v1` rule chooses between the
two configured branches without retaining the dataset. It ignores missing/NaN
values. With `2..maxCategories` distinct finite integers it chooses categorical;
zero/one distinct value, a noninteger, or exceeding the limit selects numeric.

**Missing values**

Categorical columns support mode or no imputation. Mode ties
choose the smallest typed value. With both `impute=none` and `encode=none`, finite
values pass through and missing input becomes canonical qNaN. Without imputation,
missing input to an encoder follows its unknown-value policy.

| Encoding | Known categories | Unknown-value policies |
|----------|------------------|------------------------|
| `label` | Zero-based, sorted ordinals | Error (`108`), a noncolliding safe-integer sentinel, or an extra ordinal after known categories |
| `onehot` | Source-ordered category blocks | Error (`108`), an all-zero block, or an appended `other` field |
| `none` with mode imputation | Learned dictionary retained | Unseen finite values fail with code `108` |

Generated fields have deterministic percent-encoded IDs, names and source/category
metadata. Duplicate names cause an error. Lookup canonicalizes
zero; a known, nonmissing `-0` retains its sign in pass-through float64 output.
For a fixed UTF-8 dictionary, set `encode.categories` to an array such as
`[{"t":"str","v":"North"},{"t":"str","v":"東京"}]`. Values must be unique and
sorted by UTF-8 bytes. Unknown training values follow the configured policy
and never vote for mode. The empty string is a valid category.

Set `"missingIndicator": true` alongside a recipe column's `sourceId` to emit a
float64 field immediately before that column's value or encoded block. The
indicator is 1 for a masked cell or numeric NaN before imputation and 0 for
other inputs, including unseen categories. Its role is `missing`, with ID
and name formed from the escaped source ID plus `%3Amissing`. It counts toward
the output limits in both layouts. Omitting the option or setting it to false
keeps the original recipe hash and output schema. Plans with indicators require
a reader supporting this field.

</details>

<details markdown="1">
<summary>Memory limits, errors and cancellation</summary>

Mean imputation sums the observed values exactly before rounding the mean.
For `[1e16, 1, -1e16]` the fill value is `1/3`. Standard scaling keeps the
part of the center lost to rounding, so population scaling of
`[1e16, 1e16 + 2]` gives `[-1, 1]`. The analyzer counts this extra storage
against its limits only for columns that need a mean or standard scaling.

Exact median and robust scaling retain observed values during fitting and
respect allocation and resident-state limits. For an even sample size,
median imputation uses the same midpoint calculation as the 50th percentile.
Finalization selects the required ranks in place. If partitioning reaches
32 levels it falls back to heap sort. Robust scaling uses linearly interpolated
quartiles after imputation and writes a zero center as positive zero. Inference, category
discovery and output expansion also enforce category and output-width limits.
Host-policy and spill settings are reserved: a non-null host policy or nonempty
spill path fails with unsupported-runtime code `113`.

Native Node, standalone WASM/Worker, raw WASM and Python share plan/schema bytes,
output/error semantics, resource limits, deterministic disposal and numeric
`TranfiTransformError.code` values.

Runtime options reject unknown fields. Native Node uses `cancelFlag`; standalone
WASM uses `cancelToken`. These spellings are not interchangeable.

</details>

## DuckDB engine

Run a CSV pipeline in DuckDB or generate SQL for an existing connection.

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

result = tf.pipeline('csv | filter "age > 25" | sort -age | csv', engine='duckdb').run(input_file='data.csv')
```

```bash
npm install tranfi duckdb
```

```js
import tranfi from 'tranfi'
const { pipeline } = tranfi
const result = await pipeline('csv | filter "age > 25" | sort -age | csv', { engine: 'duckdb' })
  .run({ inputFile: 'data.csv' })
```

<!-- readme-test: browser -->
```js
// Browser (WASM), using an initialized DuckDB-WASM instance and CSV input.
import createTranfi from 'tranfi/wasm'

const tf = await createTranfi()
const result = await tf.runDuckDB(duckdbInstance, 'csv | filter "age > 25" | csv', csvData)
```

DuckDB is the only supported SQL dialect.

<details markdown="1">
<summary>SQL compatibility details</summary>

`infer=false` maps to DuckDB's `all_varchar=true`. For standalone SQL,
bind `input_data` with matching types and set the connection time zone to UTC.

| Task | Supported SQL forms |
|---|---|
| Rows and columns | `filter`, `select`, move-to-front `relocate`, `rename`, `derive`, single-expression `validate`, `trim cols`, `fill-null`, `cast`, `clip`, `replace`, `hash`, `bin` and `grep` |
| Ordered operations | `head`, `tail`, `skip`, `sort`, `top`, `top-k`, `bottom-k`, `slice-*`, `rowid`, `rleid`, `lag`, `lead`, `shift`, `step`, `fill-down`, numeric and boolean windows, `datetime` and `date-trunc` |
| Aggregation | `unique`, `dedup`, `group-agg` and `frequency` with named columns |
| Combining files | `join`, `semi-join`, `anti-join`, `stack` and all-column set operations |
| Reshaping | `explode`, `split`, `unpivot` and `pivot` |

Use the native or Wasm engine for selector helpers, anchored relocation,
sets with selected keys, side channels, audits, schema and rule suites,
`sample`, `stats`, `scan`, JSON operations, `across`, `ewma`, `diff`,
`anomaly`, `interpolate`, `normalize`, `acf`, category encoders, `split-data`
and `source-name`. SQLite and PostgreSQL are unsupported.

- `frequency` returns `value,count`. Composite keys use `\N` for nulls.
- Native `hash` uses DJB2-XOR on concatenated field bytes, skipping nulls.
  For example, `(ab,c)` and `(a,bc)` can collide. DuckDB's `hash` uses a
  different algorithm. All-column hashing requires `*COLUMNS(*)` support.
- Numeric windows count non-null values. Literal `grep` treats `%` and `_`
  as ordinary characters. SQL `date_trunc` uses DuckDB's `cast_to_type`.

</details>

```bash
tranfi --target sql --dialect duckdb 'csv | filter "age > 25" | sort -age | head 10 | csv'
```

Compile the same query from Python with `compile_to_sql` or from
JavaScript with `compileToSql`.

```python
import tranfi as tf

sql = tf.compile_to_sql('csv | filter "age > 25" | sort -age | head 10 | csv',
                        dialect='duckdb')
print(sql)
```

## Platform support

| | Linux | Windows | macOS |
|---|---|---|---|
| Python package | Tested | Not tested | Not tested |
| Node.js package | Tested | WebAssembly build only | Not tested |
| Browser (WebAssembly) | Tested in Chromium | Not tested | Not tested |

## Build

```bash
make                 # build + test
make test-debug      # ASan/UBSan core + memory + CLI memory-policy tests
make test-oom        # allocation-failure regression matrix
make build-js        # sync/check js/csrc, build native Node + WASM
make build-py        # sync/check py/csrc, build and audit Python sdist
make check-csrc-sync # verify src/, py/csrc, and js/csrc are byte-identical
make wasm            # WASM (single-file, embedded)
```

With CMake, create a separate build directory.

```bash
cmake -S . -B build -DBUILD_TESTING=ON
cmake --build build
./build/test_core
```

## Testing

```bash
make test-readme         # README Python/JS/C examples and CLI commands; browser fragments reported separately
make test                # standard gate: C + memory + Python/DuckDB + properties + Node.js + packaging + fuzz smoke
make verify              # full local hardening gate: test + ASan/UBSan split-outs + OOM + TSan
make test-memory         # generated-input memory/output-draining regressions
make test-debug          # ASan/UBSan core + memory spill + CLI policy checks
make test-tsan           # ThreadSanitizer thread-local error regression via sanitizer runner
make test-spill-sec      # ASan/UBSan spill symlink/private-dir security regressions
make test-depth-limits   # ASan/UBSan parser depth-limit regressions
make test-float-rt       # ASan/UBSan exact CSV/JSONL float round-trip regressions
make test-wide-csv       # ASan/UBSan wide-column and max_columns regressions
make test-oom            # ASan/UBSan allocator-failure fault-injection regressions
make test-duckdb         # Python native-vs-DuckDB SQL parity, skipped if duckdb is unavailable
make test-properties     # Hypothesis/chunk-boundary/parity properties for streaming invariants
make fuzz                # finite native libFuzzer smoke for CSV/JSONL/DSL/expr/selector/jsonpath
make fuzz-smoke          # CI-sized seeded native fuzz run
make fuzz-nightly        # longer scheduled/manual seeded fuzz run
make test-packaging      # csrc sync, artifact audits, clean install smokes
```

<details markdown="1">
<summary>Fuzzing, temporary files and sanitizer settings</summary>

- `make test` includes `fuzz-smoke`. `make fuzz` also has finite defaults;
  `make fuzz-nightly` runs the longer profile.
- Seeds live in `test/corpus/<target>/`; generated corpus files go to ignored
  `corpus/<target>/`. Configure runs with `FUZZ_ARGS`, `FUZZ_SMOKE_ARGS`,
  `FUZZ_NIGHTLY_ARGS`, `FUZZ_SEED_DIR` and `FUZZ_WORK_DIR`.
- ASan/UBSan targets enable LeakSanitizer by default. Override `ASAN_OPTIONS`
  only for explicit diagnostics.
- Test/build temporary files default to ignored `build/tmp`. Override
  `BUILD_TMPDIR`, `TEST_TMPDIR`, `PACKAGE_TMPDIR` or `FUZZ_TMPDIR` as needed.

</details>

## Benchmarks

```bash
make bench-smoke
make bench BENCH_ROWS=1000000
```

Native CMake Release builds use link-time optimization when the toolchain
supports it. To disable it, configure with
`-DCMAKE_INTERPROCEDURAL_OPTIMIZATION_RELEASE=OFF`. On Linux,
`python3 bench/check_csv.py BASE_CLI CANDIDATE_CLI` verifies output bytes
and compares six alternating CPU-time samples per build and job.
CI flags a median increase above 25% on any of the six jobs.

## License

Apache-2.0. See `LICENSE` and `NOTICE`. Float formatting uses a pinned
[Ryu](https://github.com/ulfjack/ryu) implementation under Apache-2.0; its source
and license texts are in `src/ryu/`, with provenance in `third_party/ryu.json`.

## API reference

The [Python](py/#api-reference) and [JavaScript](js/#api-reference) guides
list the corresponding builders and runtime options.

### CLI reference

The standalone C command supports all the flags below. Build it with
`make build-c` and run `./build/tranfi`. The pip and npm packages provide their
own `tranfi` commands.

| Option | C | pip | npm |
|--------|---|-----|-----|
| Pipeline/file I/O, recipes, JSON/SQL targets | yes | yes | yes |
| `--allow-blocking`, `--fail-on-blocking`, `--memory`, `--spill-dir`, `--stats-json` | yes | yes | yes |
| `--explain`, `--engine` planning, `--raw` | yes | no | no |
| `-p` progress | yes | yes | no |

The CLI accepts CSV, TSV, JSON Lines (one object per line), and plain text.
It also writes Markdown tables. Supply `--from FORMAT` or `--to FORMAT` before
the operation to choose a format. An inline codec also selects the format.
Conflicting explicit choices produce an error. Put global options before
a shorthand operation. Commas separate list items in `hash order,total`.
For a column whose name contains a comma, keep the quotes inside the DSL,
as in `tranfi -q 'hash "city,state"'`.

Use distinct files for input, pipeline, output and `--stats-json`. The CLI
rejects output aliases including hard links and symlinks. Check the exit
status for write failures. A failed write may leave partial output.

Recognized input extensions are `.csv`, `.tsv`, `.jsonl`, `.ndjson`, `.txt`,
and `.log`. For stdin and other extensions, the CLI examines up to 64 KiB
and replays the sampled bytes. A single column defaults to CSV with a header.
Use `--from text` for headerless lines. The output follows the explicit
encoder, the output filename (including `.md` for a table), or the input
format and delimiter, in that order. The `look` recipe writes a table.
The `schema` recipe prints column names, and reports on text default to CSV
so every result column is visible. The converter recipes keep their explicit
formats. In particular, `csv2json` writes JSON Lines. JSON arrays (`.json`)
have no codec in this version. Multiline JSON is unsupported. If a CSV
header resembles JSON, specify `--from csv`.

`--to jsonl schema` emits one record such as `{"column":"city"}` per name.
Use `sniff` for profiling. `head 0` preserves a CSV header even with no data
rows. Streaming decoders can wait for a batch (default 1024 rows) or EOF
before emitting rows.

When stdout is a terminal, the standalone C CLI formats a final `stats` or
`scan` with default CSV output as a report. Its row total includes missing
values. Each column's `count` counts non-null entries. Use `--raw` to see the
encoded output. Files, pipes and explicit CSV encoder options keep their
requested format. For a Markdown table on any host, use `--allow-blocking --to table preview`.

#### Terminal viewer

`tranfi -q view [N] [vertical] [width=W]` reads a single batch of CSV, TSV,
JSONL or text. It exits when the batch fills or input ends. The default is
10 rows and the range is 1–100. The `(limit)` marker means the batch filled.
There may be more rows. The viewer can read ahead in the current chunk and
doesn't validate the rest of the stream. Each input record is limited to 1 MiB.
CSV and TSV keep leading zeros. JSONL numbers use the same round-trip
format as JSONL output. A null appears as `∅`.

Use `view 5 width=60` for a compact table or `view 2 vertical` to print
name/value pairs for each record. Width follows the terminal where available,
defaults to 80 when redirected, and accepts 16–512 cells. The viewer marks
clipped values with `…` and reports hidden columns. Vertical mode shows up
to 256 columns. Alignment accounts for common combining marks and wide
characters. Complex emoji and ambiguous widths can vary by terminal.

`view` is a standalone CLI command. For machine-readable output, use
`preview` or a pipeline with `head`. The viewer cannot be combined with
`--to` or an SQL target.

Use `-j`, `--target sql`, or the standalone CLI's `--explain` to inspect a
plan without reading the data. For an executable copy, save the JSON from
`-j` and pass it back with `-f`. With no explicit input format or recognized
filename, these commands assume CSV. The npm CLI decompresses named gzip
inputs such as `events.jsonl.gz`. For the C or pip CLI, decompress upstream
and pipe the result into Tranfi. Format inference applies to CLI invocations.
Library pipelines continue to specify their decoder and encoder.

All three reject blocking plans by default. `--target sql --dialect duckdb`
prints SQL; it does not execute a DuckDB query. Use the Python or JavaScript
API with `engine='duckdb'` for execution through that engine.

```text
tranfi [OPTIONS] PIPELINE
tranfi [OPTIONS] OPERATION [ARG ...]
tranfi [OPTIONS] -f FILE
```

| Option | Effect |
|---|---|
| `--from FORMAT`, `--to FORMAT` | Select CSV, TSV, JSONL or text. Table is output only |
| `-f`, `--file FILE` | Read the pipeline from a file |
| `-i`, `--input FILE` | Read a file instead of standard input |
| `-o`, `--output FILE` | Write a file instead of standard output |
| `-j`, `--json` | Print the compiled JSON plan and exit |
| `--target native`, `--target json`, `--target sql` | Execute, print a JSON plan or print SQL |
| `--dialect duckdb` | Select the SQL dialect for `--target sql` |
| `--explain` | Print the normalized DSL, execution plan and memory estimates (C) |
| `--engine native`, `--engine duckdb` | Choose the engine for planning (C). The CLI cannot run DuckDB queries |
| `--memory max:SIZE` | Check state estimates or size spill runs, for example `max:64MB` |
| `--spill-dir DIR` | Use an existing directory for supported disk operations |
| `--allow-blocking`, `--fail-on-blocking` | Permit full-input steps or reject them (default) |
| `--stats-json FILE` | Write JSON Lines statistics. Use `-` for stderr |
| `-p`, `--progress` | Report progress on stderr (C and pip) |
| `-q`, `--quiet` | Suppress statistics on stderr |
| `--raw` | Write CSV statistics without the terminal report (C) |
| `-R`, `--recipes` | List built-in recipes |
| `-v`, `--version` | Show the version |
| `-h`, `--help` | Show help |

### Pipe DSL

Write `source | transform | … | sink`. Use `parseDsl` and `formatDsl`
(`parse_dsl` and `format_dsl` in Python) to edit the original steps.
Compiling a pipeline may combine steps for execution.

#### Codecs

Choose an input codec at the start and an output codec at the end. They can
differ: `csv | ... | jsonl` converts a CSV pipeline's result to JSON Lines.

| Codec | Use it for | Behavior |
|-------|------------|----------|
| `csv` | Tabular input and output | Infers types from the first batch. Integer columns can widen to float64 |
| `jsonl` | One JSON object per line | Decodes one line at a time; nested objects/arrays can be processed with the JSON transforms below |
| `text` | Logs and other line-oriented text | One string column, `_line`; no field parsing or type detection |
| `table` | Human-readable output | Markdown table; options: `max_width=40`, `max_rows=0` |

For a quick terminal preview, run `tranfi -q view` or `tranfi -q view 3 vertical`.
For Markdown in a pipeline, use `tranfi -q --allow-blocking 'head 10 | table max_width=24'`.
The table encoder keeps the displayed cells until it knows the column widths.
`max_rows=0` shows every row. A positive limit caps the rows held for display.
It does not stop upstream processing. Pipe characters, backslashes, tabs, line
breaks and other ASCII controls are escaped in both headers and values.
`max_width` counts Unicode code points after escaping. Wide characters and
combining marks may occupy a different number of terminal cells.

**Malformed records**

| Input | Setting | Result |
|-------|---------|--------|
| CSV | Default (`mode=permissive`) | Pads short rows with nulls and truncates long rows to the header width, within the column cap |
| CSV | `mode=strict` | Fails on row/header field-count mismatches |
| CSV | `repair` or `mode=repair` | Repairs mismatches and writes bounded diagnostics to `errors` |
| JSONL | Default (`on_error=skip`) | Skips malformed lines and non-object JSON values |
| JSONL | `on_error=fail` | Stops at the first bad line |
| JSONL | `on_error=warn` | Keeps valid rows and writes diagnostics to `errors` |
| JSONL | `on_error=quarantine` | Routes bad records to `errors` as error-severity diagnostics |

Integer CSV columns accept later decimals. Incompatible values such as
unconfigured `N/A` in an established numeric column cause a type error.
Use `nulls=N/A` for known missing codes, or `infer=false` and an explicit
`cast ... on_error=...` to audit conversions.

An empty result may have **no header**: a filter/join that removes all rows, or a
header-only input, can produce zero bytes. `csv n_max=0 | csv` explicitly
preserves the input header.

<details markdown="1">
<summary>CSV options: delimiters, headers, nulls and skipped rows</summary>

| Need | Setting | Behavior |
|------|---------|----------|
| Another delimiter | `delimiter=;` | Uses the specified field separator |
| No header in the file | `header=false` | Treats the first record as data; names columns `col1`, `col2`, … from its width |
| Extra null markers | `nulls=NA,NULL` | Adds sentinels to the default unquoted-empty-field null handling |
| Preserve quoted null markers | `quoted_nulls=false` | Keeps quoted `"NA"` and `""` as strings |
| Skip a preamble | `skip=N` | Discards N physical records before header/schema discovery and comment handling |
| Limit decoded rows | `n_max=N` or `max_rows=N` | One shared limit after skip/comment/header handling; `0` preserves a schema-only batch, including synthetic names with `header=false` |
| Handle comments | `comment=#` | Removes text after an unquoted marker and skips comment-only rows; quoted markers stay intact |
| Preserve whitespace | `trim_ws=false` | Disables default trimming of unquoted leading/trailing spaces and tabs |
| Drop blank rows | `skip_empty_rows=true` | Default behavior keeps blank physical rows after the header as all-null rows |
| Read multiple CSV shards | `skip_repeated_header=true` | After an explicit input boundary, drops the next non-comment record only if every field matches the original header |

Quoted fields can contain delimiters and newlines; doubled quotes are unescaped.
Quotes inside unquoted fields remain data.

Repeated-header handling requires the host's `tf_pipeline_flush_input()` boundary.
It keeps only schema state, does not scan ahead, and does not remove header-like
rows within a single file.

</details>

<details markdown="1">
<summary>Record limits and diagnostic fields</summary>

CSV, JSONL and text limit the buffered record even before a newline arrives.
All size options must be integers in range; invalid values fail before execution.

| Option | Range | Default / effect |
|--------|-------|------------------|
| `batch_size` | `1..65536` | Sets rows per batch; available on CSV, JSONL and text |
| `max_record_bytes` | `0..1073741824` | `67108864` (64 MiB); `0` disables the record limit |
| `max_error_bytes` | `0..67108864` | Bounds raw previews in diagnostics; available on CSV, JSONL and text |
| `max_columns` (CSV) | `1..65536` | `8192`; exceeding it fails in **every** CSV mode |
| `max_columns` (JSONL) | `1..65536` | Default `65536` fields in the initial schema |

Record overflow writes a bounded `csv_record_too_large`,
`jsonl_record_too_large` or `text_record_too_large` diagnostic, then fails.
CSV column overflow reports `csv_too_many_columns`.

Global limits also cap string cells at `67108864` bytes, individual column names
at `4096` bytes and retained schema-name bytes at `16777216`.

| Diagnostics | Fields |
|-------------|--------|
| CSV repair | Line, byte offset, expected/actual field counts, bounded raw preview |
| JSONL errors | Line, action, message, raw byte length, bounded raw preview |

Add `audit audit_limit=N` to CSV repair to emit bounded `row_repaired` records
on `stats` too. Ordinary repair writes only error diagnostics.
JSONL retains the current line and batch, not the full input, when reporting errors.

</details>

##### Literal CSV and JavaScript integer boundaries

Use `csv string_columns=id,code` to preserve the spelling of selected fields
while inferring other columns. The Python and Node equivalents are
`tf.codec.csv(string_columns=['id', 'code'])` and
`codec.csv({ stringColumns: ['id', 'code'] })`.

`csv infer=false` keeps decoded nonmissing fields as strings, including when
`header=false` is used to inspect literal header names. Null/whitespace policies
remain explicit (`nulls`, `quoted_nulls`, `trim_ws`).

Since 0.3.0, `type_errors=error` is the default. Set `type_errors=null`
to substitute nulls for ordinary conversion failures.
Use `mode=strict` to reject mismatched field counts.

Native and Wasm CSV infer initial types from the first batch (up to 1,024
rows by default). A price of `12.5` after 1,500 integer prices widens that
column to float64 in the current and subsequent batches. Earlier batches
are already available to downstream steps. Other columns keep their types.
This works with `type_errors=error` and `type_errors=null`. The same rule
applies to CSV lookup files. Native spill operators read earlier integer runs
in their original type and check the values before converting to float64.

An all-missing first batch defaults to text. To force a numeric measurement
regardless of the initial sample, use
`csv infer=false | cast price=float64 on_error=fail | csv`.

`infer_batches=true` infers each batch independently. It still remembers
unsafe integer rows when checking a later decimal. Reserve it for consumers
that reconcile types across batches, since a new sample may select text or
return from float to integer.

- Integer columns store `-0` as `0`. The IDs `9007199254740992` and
  `9007199254740993` stay distinct when `-0` appears in the column.
  A floating column keeps the sign of zero. The CSV encoder writes a
  negative floating zero as `-0.0` so decoding it again preserves that sign.
- A batch of integer tokens with at least one value outside int64 defaults
  to text to preserve every digit. A later decimal conflicts with that
  frozen choice. Use `infer=false` for literal identifiers.
- A nonzero decimal or exponent can widen an integer column if all earlier
  integers remain exact in float64. For example, `5`, `100000000000000000000`,
  `2.5` in the same sample succeeds. Adding one to the large integer would
  round it back to the original value, so decoding reports row 2 instead.
  This check also applies with `type_errors=null`. If an integer prefix
  contains values outside ±9007199254740991, later integer tokens must
  also stay exact to prevent collisions.
- In a decimal-first column later integers can round to float64. For
  example, after `1.5`, the value `1152921504606847000` becomes
  `1152921504606846976`. Use `csv safe_integers=true` to reject all integer
  tokens outside the safe range in floating columns. Integer-only columns
  retain the full int64 range. To accept floating-point rounding for known
  measurements in any row order, use `csv infer=false | cast x=float64 on_error=fail`.

JSONL preserves top-level integer literals through signed 64-bit limits.
Larger finite integer literals become decimal strings. If a batch mixes an
integer outside the JavaScript safe range with a float in the same column,
the column becomes strings. Quote IDs to preserve their spelling.

Nested objects and arrays are compact JSON strings. Their numeric tokens
keep the input digits, including integers above 2^53 and signed zero.
For an identifier use string extraction or `type=int` for signed 64-bit
integer literals. A literal outside that range yields null with `type=int`.
Use `type=float` only when binary64 rounding is acceptable.

By default, keys absent from the first record are ignored in later rows.
Use `jsonl strict_schema=true` to reject unexpected keys.

`jsonl safe_integers=true` emits int64 values outside JavaScript's safe integer
range as decimal strings. Ordinary numbers and the default JSONL wire format are
unchanged. This prevents JSON.parse from silently rounding identifiers.

<details markdown="1">
<summary>Float formatting</summary>

CSV and JSONL use round-trip float formatting: finite parsed `float64` values,
including subnormals and negative zero, can be emitted and parsed back with
identical IEEE-754 bits. Ryu emits the shortest round-trip
significand. For example, `0.1` stays `0.1` and the smallest positive float64 is `5e-324`.
Decimal exponents from -4 through 15 use fixed notation; other values use
scientific notation. Signed zero is preserved. Float-to-string casts and
native/SQL bin labels follow this rule too. SQL numeric literals retain
17-digit formatting.
Markdown tables use human-readable formatting.

</details>

#### Transforms

| Task | Start with |
|------|------------|
| Keep rows or choose columns | `filter`, `select`, `relocate` |
| Compute or clean values | `derive`, `across`, `fill-null`, `cast` |
| Summarize or rank | `group-agg`, `frequency`, `top-k` |
| Check data quality | `validate` to annotate; `assert` to enforce; `schema` for a column contract |
| Combine datasets | `join`, `semi-join`, `anti-join`, set operations |
| Process sequences | `lag`, `rolling-mean`, `rowid`, `rleid` |
| Work with nested JSON | `json-extract`, `json-filter`, `json-schema`, `json-flatten` |

<details markdown="1">
<summary>Complete transform syntax and SQL equivalents</summary>

| Transform | Syntax | SQL equivalent |
|-----------|--------|---------------|
| `filter` | `filter "col(age) > 25" [audit audit_limit=1000]` | `WHERE age > 25` |
| `select` | `select name,age` | `SELECT name, age` |
| `relocate` | `relocate score` / `relocate score before=age` / `relocate score after=name` | `SELECT score, * EXCLUDE (score)` for default-front |
| `rename` | `rename name=full_name` | `SELECT name AS full_name` |
| `head` | `head 10` | `LIMIT 10` |
| `tail` | `tail 10` | `ORDER BY rowid DESC LIMIT 10` |
| `skip` | `skip 5` | `OFFSET 5` |
| `derive` | `derive total=col(price)*col(qty)` | `SELECT *, price*qty AS total` |
| `source-name` | `source-name src` / `source-file result=src default=unknown` | native/WASM host metadata column |
| `sort` | `sort age` / `sort -age` | `ORDER BY age` / `ORDER BY age DESC` |
| `unique` | `unique name,city` | `SELECT DISTINCT`; `sorted=true` and `mode=approx` are native/WASM-only |
| `stats` | `stats` / `stats count,sum` / `stats median exact_limit=10000` / `stats count,distinct` / `stats count,missing,complete_rate` | native/WASM bounded online profile; SQL rejects until report shape is equivalent |
| `scan` | `scan` / `scan count,missing,complete_rate` | native/WASM bounded profile |
| `validate` | `validate "col(age) > 0" [audit audit_limit=1000] [audit_include_row=false] [max_failures=N] [warn_failure_rate=R] [max_failure_rate=R]`; rule sets: `validate rule=age_ok:col(age)>0 rule=adult:col(age)>=18` or `validate rules_file=quality.json` | single-expression form lowers to `SELECT *, (...) AS _valid` |
| `assert` | `assert "col(age) > 0" action=filter name=age_positive audit audit_limit=1000`; aggregate checks: `assert aggregate=count op=>= value=1` / `assert aggregate=sum:amount op=>= value=1000 tolerance=1e-12 rel=true` / `assert aggregate=missing_rate:score op=<= value=0.05` | native/WASM only |
| `quarantine` | `quarantine "col(age) < 0" name=bad_age message=negative_age [audit_include_row=false]` | native/WASM side output |
| `tee` | `tee "col(age) >= 30" channel=samples columns=name,age limit=1000 [audit_include_row=false]` | native/WASM side output |
| `schema` | `schema name:string age:int non_null=name,age max=age:120 mode=filter audit audit_limit=1000` | native/WASM only |
| `schema infer` | `schema infer rows=10000` / `schema-infer guess_max=1000` | native/WASM bounded schema report |
| `trim` | `trim name,city` (`trim` with no columns is native/WASM only) | `SELECT * REPLACE (TRIM(name) AS name, TRIM(city) AS city)` |
| `fill-null` | `fill-null age=0 city=unknown [audit audit_limit=1000]` | `COALESCE(age, 0)` |
| `fill-down` | `fill-down city` | `LAST_VALUE(city IGNORE NULLS) OVER (...)` |
| `cast` | `cast age=int score=float [on_error=coerce\|fail\|null] [audit audit_limit=1000]` | `CAST(age AS BIGINT)` |
| `clip` | `clip score 0 100` / `clip score min=0 max=100` | `GREATEST(0, LEAST(100, score))` |
| `replace` | `replace name Alice Alicia [audit audit_limit=1000]` | `REPLACE(name, 'Alice', 'Alicia')` |
| `hash` | `hash name,city` | - |
| `bin` | `bin age 18,30,50 [missing=null\|ignore\|error] [on_type_error=null\|fail]` | `CASE WHEN age < 18 THEN ... END` |
| `step` | `step price running-sum cumsum [missing=null\|ignore\|error] [on_type_error=null\|fail]` | `SUM(price) OVER (ROWS UNBOUNDED PRECEDING)` |
| `lead` | `lead price 1 next_price` | `LEAD(price, 1) OVER (ORDER BY ...)` |
| `lag` | `lag price 1 prev_price` | `LAG(price, 1) OVER (ORDER BY ...)` |
| `shift` | `shift price 1 prev_price` / `shift price 1 next_price type=lead` | `LAG(...)` / `LEAD(...)` |
| `rowid` | `rowid` / `rowid city result=city_n max_keys=10000` / `rowid city max_state_bytes=33554432` / `rowid city sorted=true` | `ROW_NUMBER() OVER (...)` |
| `rleid` | `rleid city,status result=run_id` | cumulative run counter over `LAG(...)` |
| `window` | `window price 3 avg price_ma3 [missing=null\|ignore\|error] [on_type_error=null\|fail]` | `AVG(price) OVER (ROWS 2 PRECEDING)` |
| `rolling-sum` / `rolling-mean` | `rolling-sum price 3 sum3 [missing=...] [on_type_error=...]` / `rolling-mean price 3 ma3` | `SUM/AVG(...) OVER (ROWS 2 PRECEDING)` |
| `rolling-min` / `rolling-max` | `rolling-min price 3 min3 [missing=...] [on_type_error=...]` / `rolling-max price 3 max3` | `MIN/MAX(...) OVER (ROWS 2 PRECEDING)` |
| `rolling-any` / `rolling-all` | `rolling-any flag 3 any3 nulls=propagate` / `rolling-all flag 3 all3` | `BOOL_OR/BOOL_AND(...) OVER (ROWS 2 PRECEDING)` |
| `explode` | `explode tags ,` | `UNNEST(SPLIT(tags, ','))`, preserving native NULL-cell pass-through |
| `split` | `split name " " first,last` | `SPLIT_PART(name, ' ', 1) AS first` |
| `unpivot` | `unpivot jan,feb,mar` | `UNPIVOT (value FOR variable IN (...))` |
| `pivot` | `pivot metric value sum` / `pivot metric value sum categories=x,y sorted=true` | `PIVOT`; declared `categories=...` lowers to an ordered `IN (...)` list |
| `top` / `top-k` | `top 10 score` / `top-k 10 score` | `ORDER BY score DESC LIMIT 10` |
| `bottom-k` | `bottom-k 10 score` | `ORDER BY score ASC LIMIT 10` |
| `slice-head` / `slice-tail` | `slice-head n=10` / `slice-tail 10` | `LIMIT 10` / row-number tail |
| `slice-min` / `slice-max` | `slice-min score n=10 with_ties=false` / `slice-max score 10` | `ORDER BY score ASC/DESC LIMIT 10` |
| `sample` | `sample 100` / `sample 100 seed=123` / `sample 100 seed=random` | native/WASM deterministic reservoir; SQL rejects |
| `group-agg` | `group-agg city sum:price:total` / `group-agg city count:*:rows count:price:n` / `group-agg city sum:price:total sorted=true` | `SELECT city, SUM(price) AS total, COUNT(*) AS rows GROUP BY city` |
| `frequency` | `frequency city` / `frequency city mode=approx max_values=1000` / `frequency city max_values=10000 overflow=other other=REST audit audit_limit=1000 [audit_include_row=false]` (approx/overflow/audit native/WASM only) | explicit-column SQL emits exact native-shaped `value,count`; multi-column keys are serialized with the native separator |
| `grep` | `grep error` / `grep -r "^err"` | literal `contains(CAST(col AS VARCHAR), ...)` / regex match |
| `datetime` | `datetime date year,month,day [missing=null\|ignore\|error] [on_type_error=null\|fail]` | `EXTRACT(YEAR FROM date)`, SQL requires `missing=error` |
| `date-trunc` | `date-trunc ts month [result=month_start] [missing=null\|ignore\|error] [on_type_error=null\|fail]` | `DATE_TRUNC('month', ts)` |
| `join` | `join lookup.csv on=city max_lookup_rows=10000 max_lookup_bytes=1048576 max_state_bytes=33554432 max_matches_per_row=10 max_output_rows=100000` / `join lookup.csv on city` | `JOIN lookup ON city = city` |
| `semi-join` / `anti-join` | `semi-join lookup.csv on city` / `anti-join lookup.csv on=city` / `semi-join lookup.csv on city sorted=true` | `WHERE EXISTS (...)` / `WHERE NOT EXISTS (...)` |
| `intersect` / `setdiff` / `intersect-all` / `setdiff-all` / `union` / `union-all` | `intersect other.csv` / `setdiff old.csv columns=id max_lookup_bytes=1048576 max_output_keys=100000` / `intersect-all old.csv columns=id max_lookup_bytes=1048576 max_lookup_keys=100000` / `union other.csv max_output_keys=100000` / `union-all other.csv` | `INTERSECT` / `EXCEPT` / `INTERSECT ALL` / `EXCEPT ALL` / `UNION` / `UNION ALL` for all-column form |
| DSL aliases | `mutate`, `summarise`/`summarize`, `distinct`, `arrange` | normalize to `derive`, `group-agg`, `unique`, `sort` in compiled IR |
| `stack` | `stack other.csv` | `UNION ALL`; streams the appended file in bounded finish chunks, and missing append files fail instead of silently skipping |
| `json-extract` | `json-extract /user/id user_id type=int` / `json-extract payload $.city city` | native/WASM only |
| `json-filter` | `json-filter /user/age >= 30 type=float` / `json-filter payload $.city == NY` | native/WASM only |
| `json-schema` | `json-schema required=user types=user:object mode=filter audit audit_limit=1000 [audit_include_row=false]` | native/WASM only |
| `flatten` | `flatten` passes rows through unchanged. Use `json-flatten` to extract fields | `SELECT *` |
| `flatten` | `flatten` | - |
| `ewma` | `ewma price 0.3 [missing=null\|ignore\|error] [on_type_error=null\|fail]` | - |
| `diff` | `diff price` / `diff price 2` / `diff price order=2 result=price_d2 [missing=null\|ignore\|error] [on_type_error=null\|fail]` | - |
| `anomaly` | `anomaly price 3.0 [missing=null\|ignore\|error] [on_type_error=null\|fail]` | - |
| `interpolate` | `interpolate price linear [missing=null\|ignore\|error] [on_type_error=null\|fail]` | May retain pending null rows until the next value or finish; checked pending-row growth. |
| `normalize` | `normalize price,score minmax [audit audit_limit=N] [missing=null\|ignore\|error] [on_type_error=null\|fail]` | Blocking/on-flush; opt-in bounded value-change audit records with privacy controls. |
| `label-encode` | `label-encode city` / `label-encode city city_id categories=NY,LA unknown=other` | - |
| `onehot` | `onehot city` / `onehot city --drop` / `onehot city categories=NY,LA unknown=null` | - |
| `split-data` | `split-data 0.8` | - |
| `acf` | `acf price 20 [missing=null\|ignore\|error] [on_type_error=null\|fail]` | Blocking/on-flush; buffers numeric values with checked retained-state growth. |

`replace` changes string cells and leaves nulls and non-string cells unchanged.
A missing target column is an error when its input schema is known. Regex mode
uses POSIX extended expressions: `^` refers to the start of the original cell,
so replacing `^1` with `a` turns `111` into `a11`. An empty replacement deletes matches.
Regex matching treats UTF-8 characters as units, including `.` and empty matches.
Native builds need an installed UTF-8 character locale; WASM includes one.

For example, replacing `^|$` with `!` wraps `abc` as `!abc!`.

</details>

<details markdown="1">
<summary>Ranking, sorting and operations that buffer input</summary>

- `replace` processes each cell independently. The string-cell size limit
  applies to the result, including regex replacements.
- `normalize` retains rows until it knows the minimum and maximum or the
  mean and standard deviation. `acf` retains numeric values for lag statistics.
- `interpolate` may retain every row in a long gap while waiting for the
  next observed value. All three numeric operations require permission
  to buffer input and have no DuckDB equivalent.

Aliases: `reorder` (select), `dedup` (unique).

`top`/`top-k`/`bottom-k`/`slice-min`/`slice-max` require the ranking column to be a non-empty configured name that exists in the first input schema. Missing ranking columns fail the pipeline instead of silently ranking by another column.

`sort`/`arrange` require each sort column to be a non-empty configured name that exists in the first input schema. Missing sort columns fail instead of becoming a no-op sort key.

</details>

<details markdown="1">
<summary>Validation rules and failure thresholds</summary>

`validate "expr" [audit=true] [audit_limit=N] [max_failures=N] [warn_failure_rate=R] [max_failure_rate=R] [name=rule] [message=text]` keeps every row and appends `_valid` as a boolean row-local annotation. For named row-local rule sets, use repeated DSL rules such as `validate rule=age_ok:col(age)>0 rule=adult:col(age)>=18`, pass `rules=[{name,expr,message}, ...]` / `{name: expr}` through JSON/Python/JS, or load a reusable JSON suite with `rules_file=quality.json` / `rulesFile`.

A suite file may be an array of rule objects, an object map of `name: expr`, or an object with optional `name`, `message`, `audit`, `audit_limit`, `max_failures`, `warn_failure_rate`, `max_failure_rate`, and `rules`. Inline pipeline arguments override suite-file metadata, and inline rules/expr are appended to file rules. Rule files are capped at 1 MiB and parsed as JSON only; Tranfi does not embed YAML, pointblank, validate, or Great Expectations runtimes.

Native CLI/Python/Node paths can read local `rules_file`; standalone browser/WASM users should pass inline `rules` unless they explicitly mount/populate a WASM filesystem. A row is valid only when every rule is true; Tranfi evaluates all rules for each row so per-rule counts and bounded audit records can show every failed rule without retaining failed rows.

Its `step_stats` entry reports row-level `checked_rows`, `passed_rows`, `failed_rows`, `failure_rate`, `audit_emitted`, `rule_count`, optional `max_failures` / `warn_failure_rate` / `max_failure_rate`, and a `rules` array with per-rule checked/passed/failed/failure-rate/audit counters. With `audit=true`, false rule evaluations emit bounded `validation_failed` records to the `stats` side channel with `channel:"audit"`, suite/rule name, expression text, optional message, source row number, and row data governed by `audit_include_row`, `audit_columns`, `audit_redact`, `audit_hash_columns`, `audit_max_bytes`, and `audit_max_cell_bytes`.

`max_failures=N` is an O(1) fail-fast row threshold over rows where any rule failed: execution fails once `failed_rows > N`, so `max_failures=0` aborts on the first invalid row and writes a `threshold_exceeded` record to the `errors` side channel. `warn_failure_rate=R` and `max_failure_rate=R` are finish-time thresholds over final `failed_rows / checked_rows`; warnings write `threshold_warning` JSONL to `errors` without failing, while `max_failure_rate` fails at `finish()` with `max_failure_rate_exceeded`.

Because rate thresholds are final checks, per-batch main output may already have been emitted; they do not retain failed rows or delay streaming output. SQL lowering covers only the single-expression annotation form; rule-set audit records, validation counters, rule files, and failure thresholds are native/WASM runtime features. This is intentionally a streaming validation primitive, not a pointblank/validate-style report engine.

</details>

<details markdown="1">
<summary>Assertions: row actions and aggregate checks</summary>

`assert "expr" [action=fail|warn|filter|quarantine|annotate] [name=rule] [message=text] [result=_assert] [audit=true] [audit_limit=N]` evaluates a row-local rule without retaining the input stream.

`fail` aborts on the first failing row and sets the pipeline error; `warn` keeps main output and writes JSONL failure records to the `errors` side channel; `filter` drops failing rows without side output by default, or writes bounded dropped-row audit records to `stats` when `audit=true`; `quarantine` drops failing rows from main output and writes the failing row data to `errors`; `annotate` keeps every row and appends a boolean result column.

Dataset-level aggregate assertions use `assert aggregate=count|sum:col|avg:col|min:col|max:col|missing:col|non_null:col|missing_rate:col|complete_rate:col op=>= value=N action=fail|warn [tolerance=1e-12] [rel=true|false]`. `missing_rate` is `missing / rows`; `complete_rate` is `non_null / rows`; both are null/failed on an empty input because there is no denominator. These are the streaming subset needed for recurring-delivery checks such as minimum row count, maximum null rate, and minimum completeness rate.

Aggregate mode passes input rows through during `push()`, retains only O(1) counters, evaluates at `finish()`, and reports `aggregate_value`, `aggregate_rows`, `aggregate_non_null`, `aggregate_missing`, `aggregate_passed`, `tolerance`, and `relative_tolerance` in `step_stats`. Equality and inclusive comparisons default to relative tolerance `1e-12 * max(1, abs(actual), abs(expected))`; use `rel=false` for absolute tolerance, or `tolerance=0 rel=false` for exact equality. String numeric thresholds may include surrounding whitespace.

Because aggregate `fail` is a finish-time check, main output may already have been emitted; use `warn` for nonfatal quality gates. Aggregate mode deliberately rejects `filter`, `quarantine`, and `annotate` because those require row-level decisions or retained rows. Row mode is `memory_class=row_local`; aggregate mode is dynamically classified as `memory_class=bounded_state`, `state_estimate=O(1) aggregate counters`, `emit_class=mixed`. The op is native/WASM only and is intentionally a streaming validation action rather than a full data-quality reporting runtime.

</details>

<details markdown="1">
<summary>Quarantine: route matching rows to errors</summary>

`quarantine "expr" [name=rule] [message=text] [audit_include_row=true|false]` is a first-class side-output router: rows where `expr` is true are dropped from main output and emitted as JSONL `row_quarantined` records on the `errors` side channel; rows where `expr` is false continue on main output. This differs from `assert action=quarantine`, where `expr` is a validity rule and false rows are quarantined.

`quarantine` records include `type:"quarantine"`, `event:"row_quarantined"`, `reason`, source row number, expression, optional name/message, and row data governed by the shared audit privacy controls. Step stats include `checked_rows`, `kept_rows`, and `quarantined_rows`. The op is row-local and does not retain prior rows; callers still need to drain the `errors` side channel for large quarantines.

</details>

<details markdown="1">
<summary>Schema contracts and recurring-delivery baselines</summary>

`schema [baseline=object] [columns=]name:type,... [required=...] [non_null=...] [nullable=...] [values=col:v1,v2] [min=col:x] [max=col:y] [regex=col:pattern] [allow_extra_columns=true|false] [require_values_seen=true|false] [max_regex_pattern_bytes=N] [max_regex_cell_bytes=N] [mode=fail|warn|filter|quarantine|annotate] [result=_schema] [audit=true] [audit_limit=N] [audit_include_row=true|false]` validates a declared table contract without retaining the input stream. Column presence and declared types are checked once from the incoming batch schema; per-row checks cover non-null cells, allowed values, numeric min/max bounds, and POSIX string regexes.

POSIX regex rules default to `max_regex_pattern_bytes=4096` and
`max_regex_cell_bytes=65536`. An oversized pattern fails when the plan is
created. An oversized string fails that rule without invoking the regex engine.

Column positions in `columns`, `required`, `non_null`, `nullable`, `values`, `min`, `max`, and `regex` can be exact names or Tranfi selector expressions: `starts_with(...)`, `ends_with(...)`, `contains(...)`, `matches(...)`, `where(type)`, `all_of(name,...)`, `any_of(name,...)`, schema-order ranges such as `first:last`, negation with `!`/`-`, intersections with `&`, unions with `|`, and parentheses. Examples: `required=!(id:score_read)`, `columns=starts_with(score_)&where(numeric):number`, or list-valued `['starts_with(score_)&!ends_with(raw)']` through JSON/Python/JS.

Map-style schema rules still use `column:value` syntax, so range and boolean selector expressions are clearest in list-valued rules or host APIs when they contain characters that the DSL also uses as separators. `all_of` is strict about missing columns; `any_of` ignores missing names. Selectors expand once against the first incoming schema and then become ordinary exact-column rules; a selector that resolves no columns is an invalid schema contract.

`fail` aborts, `warn` keeps rows with diagnostics, `filter` drops failing
rows, `quarantine` sends them to `errors` and `annotate` adds a boolean
column. Add `audit=true` to record dropped rows in filter mode.

For non-fail actions, row-local checks continue after the first failed rule so `warn`/`quarantine` error records and `step_stats` can surface every configured row-local violation for that row; row routing still happens once per row. With `mode=filter audit=true audit_limit=N`, `schema` writes bounded dropped-row audit records to the `stats` side channel with the first failed rule, column, expected/actual values, source row number, optional name/message, and row data.

Schema, filter, validate, assert, json-schema, CSV repair, tee, quarantine, fill-null, replace, cast, normalize, and frequency overflow audit/error serialization accept privacy controls: `audit_include_row=false` omits row payloads, `audit_columns=a,b` limits serialized row fields, `audit_redact=a,b` writes `[REDACTED]`, `audit_hash_columns=a,b` writes stable `fnv1a64:` hashes for bucketing, and `audit_max_bytes=N` / `audit_max_cell_bytes=N` cap serialized row payloads and string cells. The hash is not cryptographic.

Local APIs keep row payloads enabled by default. Set `audit_include_row=false` to omit literal rows from audit-capable side channels. Application hosts own their privacy policy; Tranfi no longer ships an HTTP server. Step stats include checked/passed/failed row counts, total violation count, per-rule failure counters, and audit-emitted count. This is a row-local native/WASM data-quality op with `memory_class=row_local`, `emit_class=mixed`, and `schema_class=parametric`; it is deliberately not a full pointblank/Great Expectations/schematic reporting runtime; use `schema infer` for bounded schema discovery instead.

`audit_max_cell_bytes` uses dynamic audit serialization, so caps above 256 bytes are honored instead of being clipped by an internal scratch buffer.

Host APIs and JSON plans can pass a saved recurring-delivery baseline object to `schema`. The baseline uses the same keys as inline schema contracts, for example `{"columns":{"name":"string","city":"string"},"values":{"city":["NY","LA"]}}`; Python/Node callers can load that JSON from a project-owned fixture file and pass it as `tf.ops.schema(baseline=baseline, mode="warn")` or `ops.schema({ baseline, mode: "warn" })`.

Baseline mode is strict by default: listed columns are required, unexpected input columns produce `extra_column` drift records, and declared `values` are both allowlists for new categories and finish-time expected-category coverage checks. Set `allow_extra_columns=true` or `require_values_seen=false` to relax those defaults. Category coverage retains only one byte per declared category and emits `missing_category` at `finish()`; warning mode records drift while preserving output, and fail mode aborts at finish.

The core deliberately does not read a `baseline_file` path: host code owns file access, workspace policy, and browser portability.

```python
import json
import tranfi as tf

with open('delivery_baseline.json', encoding='utf-8') as f:
    baseline = json.load(f)

result = tf.pipeline([
    tf.codec.csv(batch_size=1),
    tf.ops.schema(baseline=baseline, mode='warn', name='delivery_schema'),
    tf.ops.assert_(aggregate='count', op='>=', value=1000, action='warn',
                   name='delivery_row_count'),
    tf.ops.assert_(aggregate='missing_rate:score', op='<=', value=0.01,
                   action='warn', name='score_missing_rate'),
    tf.codec.csv_encode(),
]).run(input_file='delivery.csv')
```

</details>

<details markdown="1">
<summary>Schema discovery</summary>

`schema infer [rows=N]` reports one row per column at the end of the run.
It samples up to 10,000 rows by default. Each report includes `column`,
`type`, `nullable`, `non_null`, `rows_seen`, `rows_sampled`, `missing`,
`non_missing`, `observed_types` and `warning`. Check for `sample_limited`
when input exceeded the sample and `no_non_null_sample` when a column
had no observed values. `schema-infer guess_max=N` is an alias.

</details>

<details markdown="1">
<summary>Sampling</summary>

`sample N [seed=N|seed=random]` keeps a bounded reservoir and emits only at `finish()`. Omitting `seed` is deterministic and equivalent to `seed=0`, so the same pipeline produces identical sampled rows across runs and byte chunk cuts. Use `seed=random` only when nondeterministic sampling is explicitly desired. This is `memory_class=bounded_state`, `emit_class=on_flush`, and native/WASM only.

</details>

<details markdown="1">
<summary>Side-channel snapshots and audit records</summary>

`tee ["expr"] [channel=samples|errors|stats|audit] [columns=a,b] [limit=N] [every=N] [name=label] [include_row=true|false] [audit_include_row=true|false]` preserves the main stream and writes bounded JSONL row snapshots to a side channel. The optional expression controls which rows are copied; `columns=` restricts the snapshot to selected columns, `audit_columns=` further limits serialized payload fields, `every=` takes deterministic every-N sampling, and `limit=` defaults to `1000` so an undrained side channel does not become a second full-output buffer.

`include_row` controls the source-row-number metadata field; `audit_include_row` controls whether the row payload itself is emitted. The default channel is `samples`; `channel=audit` currently writes to the `stats` side channel with `"type":"tee"`.

Typed row payloads serialize dates/timestamps as ISO strings. Int64 values outside
JavaScript's safe integer range are decimal strings, so a preview cannot silently round
an identifier. Redaction and hashing still use the configured audit policy.

Use `audit audit_limit=N` to record dropped rows on `filter`, `assert`
with `action=filter`, or `schema` and `json-schema` with `mode=filter`.
See [Run statistics](#run-statistics) for channels and privacy options.

</details>

<details markdown="1">
<summary>Source names</summary>

`source-name [result] [default=...]` appends the current source name in a
string column called `_source` by default. Set the name through
`tf_pipeline_set_source_name` in C or `setSourceName` in Wasm.
`source_column` in Python and `sourceColumn` in Node add the step
automatically. If no name is set, the step uses the configured default.

</details>

##### Cast targets and column names

Use `csv infer=false | cast price=float64 | csv` to convert only the measurement
and keep identifiers like `001` as text. Accepted targets are `int`/`int64`,
`float`/`float64`, `string`/`str`, `bool`/`boolean`, `date` and
`timestamp`/`datetime`. Names are case-sensitive.

An unsupported target such as `f64` fails validation before the CLI samples
stdin or opens output files. A mapping must name
at least one column, with one target per column. Specify `on_error` at most
once. It controls malformed values for valid targets.

Cast preserves column order and unmapped types in known schemas. A missing
column fails during schema inspection when the input is known, or when the
first batch with that schema reaches Cast. No columns can be checked if the
decoder never emits a schema.

<details markdown="1">
<summary>Audit events and cast error policies</summary>

`validate ... audit audit_limit=N` emits bounded `validation_failed` audit records for false rule evaluations while still keeping rows and setting `_valid=false`; records include row number, suite/rule name, expression, optional message, and row payloads governed by the shared audit privacy controls. Named `validate` rule sets also append per-rule counters to `step_stats`. `validate ... max_failures=N` fails the stream once invalid-row count exceeds the configured threshold without retaining failed rows.

`validate ... warn_failure_rate=R` emits a finish-time `threshold_warning` record when the final invalid-row fraction exceeds `R`; `validate ... max_failure_rate=R` emits `max_failure_rate_exceeded` and fails at finish. `fill-null ... audit audit_limit=N` emits bounded `null_filled` audit records with row number, column, `before:null`, `after`, and resulting row data governed by the shared audit privacy controls.

`replace ... audit audit_limit=N` emits bounded `value_changed` records with row number, column, pattern/replacement metadata, before/after strings, and resulting row data governed by the shared audit privacy controls; redacted/hash-protected columns also redact/hash before/after and pattern/replacement metadata.

`cast ... audit audit_limit=N` emits bounded `value_changed` records for successful type casts and `coercion_failed` records for invalid, trailing-character, out-of-range, non-canonical boolean, or unsupported value conversions; records include source/target types, expected type, `on_error`, actual source string when available, before/after values, row number, and resulting row data governed by the shared audit privacy controls.

`cast on_error=coerce` is the compatibility default and preserves legacy fallback values such as `0`, partial numeric parses, or `false` while reporting failures when audit is enabled; `on_error=null` writes null for failed coercions; `on_error=fail` aborts at the first failed coercion. Cast step stats include `coercion_failures`, `coercion_nulled`, and `audit_emitted`. `normalize ... audit audit_limit=N` emits bounded `value_changed` records with method/stat context; before/after, row data, and min/max/mean/stddev stats for redacted or hash-protected columns follow the shared audit privacy controls.

Exact `frequency` groups by typed column values. The displayed `value` uses byte 0x01 between fields and `\N` for null. A literal backslash is doubled and embedded byte 0x01 becomes `\x01`. The retained state includes the lookup index, keys and display strings. SQL groups on the original columns before formatting the result.

These are opt-in audit modes; default execution remains silent, and `normalize` remains blocking/on-flush for exact minmax/zscore normalization. `frequency ... max_values=N overflow=other other=LABEL audit audit_limit=N` emits bounded `category_overflow` records when later novel values are collapsed into the other bucket; records include the source value, bucket label, source row number, configured cap, tracked-value count, and row data governed by the shared audit privacy controls.

If any counted column is redacted or hash-protected, the composite source value is redacted or hashed too. Real source values already equal to `LABEL` are counted in the bucket but are not audited as overflow. CSV repair, `tee`, and standalone `quarantine` side-channel records use the same controls; CSV repair exposes its raw preview to the policy as pseudo-column `raw`.

</details>

<details markdown="1">
<summary>Column profiling</summary>

`scan [stats...]` emits one profile row per input column at `finish()` using bounded online state. With no arguments it reports `count`, `missing`, `complete_rate`, `distinct`, numeric min/max/avg/stddev/quantiles, a compact histogram, and a bounded numeric reservoir sample where applicable. Requested online substates for `distinct`, `hist`, and `sample` are all-or-error under allocation pressure, so Tranfi fails cleanly rather than emitting partial profile columns.

`stats` also accepts the profile counters explicitly, for example `stats count,missing,complete_rate`. Both operations use the same numerical rules.

- `min` and `max` keep int64 values exact when the numeric inputs are integral. For mixed integer and float inputs, each metric uses float64 unless one of its integer endpoints falls outside the safe range from -(2^53 - 1) to 2^53 - 1. In that case the entire metric column uses round-trip decimal strings, including in JSONL. Non-numeric rows have null endpoints.
- `sum` and `avg` accumulate finite inputs exactly in fixed-size integer storage and round each result once to binary64. A final total outside binary64 range can overflow while the average remains finite. A partial overflow followed by cancellation no longer loses the result.
- By default, `p25`, `median` and `p75` use linear interpolation at zero-based rank `(n - 1) * q` through 256 numeric observations. For longer streams Tranfi sorts groups of 256, keeps alternating values with twice the weight and repeats at each level. Estimates depend on row order. Each level holds up to 2 KiB of values per column. The number of levels grows logarithmically with row count.
- For order-independent quartiles, use `stats p25,median,p75 exact_limit=100000` or `scan exact_limit=100000`. Each column can retain up to that many numeric observations. Tranfi fails if another numeric value arrives. Nulls do not count. The limit is a positive integer up to 536870911. Storage grows as needed, up to 8 bytes per retained value, plus temporary sorting and allocation space. Values are converted to binary64 before ranking.
- `var` and `stddev` use the sample divisor `n - 1`. Standard deviation can be finite even when the variance overflows. `skewness` and `kurtosis` use population central moments and report excess kurtosis. They return null below three and four values respectively, and zero for constant columns with enough values.
- `distinct` uses a bounded HyperLogLog estimate. For exact counts, use exact `frequency`, `unique` or `dedup` with bounded or spilled key state.

</details>

<details markdown="1">
<summary>Extracting JSON fields</summary>

`json-extract [column] path result [type=string|int|float|bool]` parses one JSON text column per row and appends the selected value. The default source column is `_line`, so raw NDJSON can be handled as `text | json-extract /user/id user_id type=int | csv`. For JSONL-decoded nested object or array fields, Tranfi preserves those nested values as compact JSON strings, so `jsonl | json-extract payload $.city city | csv` extracts from the `payload` object without retaining the full file.

Supported paths are JSON Pointer (`/a/b/0`, with RFC-style `~0` and `~1` escapes) plus a small JSONPath-style subset (`$.a[0].b`, `$['a']`, or `a[0].b`); wildcards, filters, and recursive descent are not implemented. Missing paths, invalid JSON, or failed type coercions emit null. The op is `row_local`, emits per batch, and is native/WASM only for now; SQL JSON lowering is intentionally not claimed.

</details>

<details markdown="1">
<summary>Numeric transforms: missing columns and invalid types</summary>

`ewma`, `anomaly`, `bin`, `diff`, numeric `step` functions, `normalize`, `acf` and `interpolate` require a numeric source column by default. A JSONL batch containing only nulls is valid. Each subsequent batch still undergoes type checks. Use `missing=null` to append the result column filled with nulls when a result-appending op's source column is absent; for in-place `interpolate`, `missing=null` appends the requested missing column filled with nulls.

Use `missing=ignore` to leave the input batch unchanged, or `on_type_error=null` to emit null result values when the source column exists but is not numeric; for in-place `interpolate`, this nulls the source cells. `step running-count` is the count-style exception and can count non-null values from nonnumeric columns.

Forward and backward interpolation copy integer values exactly while the column stays integral. Linear interpolation promotes fractional results to floats. For example, `1, null, 2` becomes `1, 1.5, 2`. A required conversion of a retained integer outside the safe range for floats raises an error.

`ewma` also validates `alpha` in `[0,1]`, `anomaly` requires a non-negative finite threshold, `bin` boundaries must be finite and strictly increasing, `diff` validates positive bounded order values, `step` rejects unknown functions instead of treating typos as `running-sum`, and `interpolate` rejects unknown methods instead of treating typos as `linear`.

Default output names for `bin`, `ewma`, `anomaly`, `diff`, `step`, and numeric/boolean rolling ops use the full source column plus the generated suffix and fail on the global column-name cap rather than truncating.

</details>

<details markdown="1">
<summary>Filtering JSON values</summary>

`json-filter [column] path [op [value]] [type=auto|string|int|float|bool]` keeps rows whose selected JSON value satisfies a row-local predicate. With no `op`, it defaults to `exists`; boolean forms are `exists`, `missing`, `truthy`, and `falsey`. Comparison forms are `==`/`eq`, `!=`/`ne`, `>`/`gt`, `>=`/`ge`, `<`/`lt`, `<=`/`le`, plus string `contains`, `starts-with`, and `ends-with`. Examples: `text | json-filter /user/age >= 30 type=float | csv` and `jsonl | json-filter payload $.city == NY | csv`.

Invalid JSON and missing paths behave as missing values, so they drop out of positive comparisons and pass `missing`/`falsey`. This is not a jq/JMESPath engine; it is a bounded row predicate over the same path subset as `json-extract`.

</details>

<details markdown="1">
<summary>JSON Schema validation</summary>

`json-schema [column] [schema=JSON|true|false] [required=a,b] [types=a:string,b:int] [mode=annotate|filter] [result=_valid] [audit=true] [audit_limit=N] [audit_include_row=true|false]` validates one JSON text cell per row. Host APIs can pass a real schema object with `ops.json_schema(schema, ...)` / `ops.jsonSchema(schema, ...)`; the DSL also has the compact `required=` and `types=` shorthand for object records. `mode=annotate` keeps every row and appends a boolean result column, while `mode=filter` keeps only valid rows.

With `mode=filter audit=true audit_limit=N`, invalid rows are also sampled into bounded `stats` audit records with failure class, source row number, and row data governed by the shared audit privacy controls; invalid-value `actual` fields follow the same redaction/hash/truncation policy. Supported JSON Schema keywords are deliberately limited to boolean schemas, `type`, `required`, `properties`, single-schema `items`, `enum`, `const`, numeric bounds, string length, and array length.

Unsupported keywords such as `$ref`, `oneOf`/`anyOf`, `pattern`, `format`, and `additionalProperties` reject pipeline creation instead of being silently ignored. Invalid JSON or a non-string source column validates as false. This is native/WASM only and row-local; it is not a full JSON Schema engine.

</details>

<details markdown="1">
<summary>Flattening declared JSON fields</summary>

`json-flatten [column] fields=path:name[:type],...` parses one JSON text cell per row and appends all declared fields as new columns while preserving the input row. The default source column is `_line`; host APIs can pass field objects such as `{ path: '/user/id', name: 'user_id', type: 'int' }`, while the DSL uses compact `path:name[:type]` field specs. Supported output types are `string`, `int`, `float`, and `bool`; string fields preserve scalar strings and stringify arrays/objects as compact JSON.

Paths follow the same rules as `json-extract`. A missing path, invalid
JSON, a non-string input or a failed conversion produces null for that
field. Declare every desired output column.

</details>

<details markdown="1">
<summary>Selecting, moving and transforming columns</summary>

`select` and `relocate` column lists may contain exact names, schema-order ranges such as `id:score_read` or `score_read:id`, `starts_with(prefix)`, `ends_with(suffix)`, `contains(text)`, `matches(regex)`, `where(type)`, strict `all_of(name,...)`, lenient `any_of(name,...)`, exclusions with `!name` or `-name`, and boolean selector algebra with `!`, `&`, `|`, and parentheses. Helper matching is case-insensitive; exact names are case-sensitive. Supported `where` types include `numeric`, `int`, `float`, `string`, `bool`, `date`, `timestamp`, and `temporal`.

Native execution resolves selectors from the input schema in `O(columns)` without retaining rows; `&` preserves the left operand order, `|` appends right-only columns after the left operand, and complements use input schema order. When the input schema is known, selector helpers that resolve no columns are invalid and report a schema-inference error instead of silently creating a zero-column stream.

SQL lowering currently rejects selector helpers and exclusions without a known schema; exact `select` and default-front `relocate` still lower normally. Examples: `select starts_with(score_)&where(numeric)`, `select starts_with(score_)&!ends_with(raw)`, `select !(id:score_read)`, `relocate starts_with(score_) after=name`. Quote selector expressions in shell commands when the shell would treat `!`, `&`, or `|` specially.

`relocate columns [before=column|after=column]` moves named columns while preserving all rows and all columns. Without `before` or `after`, moved columns go to the front. Native execution supports anchored placement; SQL lowering currently supports the default-front form without schema.

`across columns=selector[,selector] fn=function [replace=true|false] [names={col}_{fn}]` applies a deterministic row-local function to every selected column. Compact DSL form is also accepted: `across starts_with(score_) round`. With one function and no `names`, `across` replaces selected columns in place; with `replace=false`, it appends generated columns using `{col}` / `{.col}` and `{fn}` / `{.fn}` name templates.

Supported functions are `trim`, `lower`, `upper`, `abs`, `round`, `floor`, `ceil`, `sqrt`, `log`, and `exp`; string functions require string columns, numeric functions require numeric columns, and incompatible selections fail instead of silently keeping original values. This is `memory_class=row_local`, `emit_class=per_batch`, `schema_class=parametric`, native/WASM only, and intentionally not full dplyr `across()` lambdas, grouped evaluation, function lists with unpacking, or SQL lowering. Examples: `across starts_with(score_) round`, `across columns=name fn=lower replace=false names={col}_{fn}`.

</details>

<details markdown="1">
<summary>Deduplication</summary>

`unique columns sorted=true` and `dedup columns sorted=true` are adjacent-run dedup modes for pre-grouped input. They keep the first row of each consecutive key run and retain only the previous key across chunks. If the same key appears again after a different key, it starts a new run and is emitted again.

Use unsorted `unique ... max_keys=N` for a cardinality cap or `unique ... max_state_bytes=N` for an exact runtime retained-state byte cap when keys are not grouped; both preserve global exact distinct-row semantics until the cap is exceeded. Use `unique ... mode=approx bloom_bytes=N bloom_hashes=K` when bounded memory matters more than exact first-occurrence preservation; this Bloom-filter mode emits per batch and may drop first occurrences on false positives.

</details>

<details markdown="1">
<summary>Set operations and duplicate counts</summary>

`intersect file.csv [columns=...] [max_lookup_rows=N] [max_lookup_keys=N] [max_lookup_bytes=N] [max_output_keys=N] [max_state_bytes=N] [sorted=true] [spill_dir=DIR]`, `setdiff ...`, `intersect-all file.csv [columns=...] [max_lookup_rows=N] [max_lookup_keys=N] [max_lookup_bytes=N] [max_state_bytes=N] [sorted=true] [spill_dir=DIR]`, `setdiff-all ...`, `union file.csv [columns=...] [max_lookup_rows=N] [max_lookup_bytes=N] [max_output_keys=N] [max_state_bytes=N] [sorted=true]`, and `union-all file.csv [max_lookup_rows=N] [max_lookup_bytes=N]` are file-backed set operations.

`intersect` and `setdiff` are left-streaming duplicate-eliminating membership filters against a lookup CSV; default unsorted mode retains `O(lookup_keys + emitted_keys)`, `spill_dir` switches unsorted mode to exact external row-set membership with bounded RAM and flush-time output, and `sorted=true` validates both sides as nondecreasing and retains only previous/current key state.

`intersect-all` and `setdiff-all` are bag-count variants: they preserve left input order and respectively emit up to matching lookup copies or the left copies left after lookup copies are consumed. Default unsorted bag-count mode retains lookup key counts, so use `max_lookup_keys` or exact `max_state_bytes`, plus `max_lookup_bytes` under native `memory=...`; `sorted=true` validates both sides as nondecreasing and retains only the current lookup-key and left-key runs.

`spill_dir` switches unsorted bag-count mode to exact external merge counting with bounded RAM and flush-time output; `step_stats` reports `spill_kept_rows`. `union-all` is the append form: it streams the main input during `push()`, then appends the file rows at `finish()` without duplicate state.

`union` is duplicate-eliminating across main input and file rows; without `columns`, the key is the full row by same-named columns, while `columns=` selects the dedupe key and preserves the first full row for each key. `union sorted=true` is the bounded merge form for inputs sorted by that key: it validates both sides, collapses duplicate runs, prefers the left row when keys match, and emits file-only keys in sorted order.

Under native `memory=...`, sorted union needs no key-state cap; unsorted `union` can use `max_output_keys`, exact `max_state_bytes`, or external `spill_dir`. Unsorted duplicate-eliminating `intersect`/`setdiff` can use `max_state_bytes` instead of `max_output_keys`, but still need `max_lookup_bytes` because the hash lookup loader reads and decodes the lookup CSV before retaining the hash set; with `spill_dir`, they use `spill_memory_bytes`/host `memory` for run sizing instead.

SQL lowering supports only all-column forms as `INTERSECT`, `EXCEPT`, `INTERSECT ALL`, `EXCEPT ALL`, `UNION`, and `UNION ALL`; selected-key native semantics are not lowered to SQL yet.

</details>

<details markdown="1">
<summary>Grouped aggregation</summary>

Use `group-agg city amount:sum score:avg *:count`. You can also write the
function first, as in `sum:amount:total`. Supported functions are `sum`,
`avg` (`mean`), `count`, `min` and `max`. A bare `count`, an unknown column
or an unknown function is an error. The default output name is `column_function`.

With `sorted=true` each key must occupy one consecutive run of rows. The
operator emits a group on each key change and the final group on flush.
For unsorted input, use `max_groups=N` to limit groups, `max_state_bytes=N`
to limit retained state, or `--spill-dir` for disk storage. Output names
that exceed the column-name limit cause an error.

</details>

<details markdown="1">
<summary>Date components and truncation</summary>

`datetime column [extract=...]` appends requested component columns such as `column_year`, `column_month`, and `column_day`. Generated component names preserve the full source column name and fail on the global column-name cap rather than truncating.

`date-trunc column unit` replaces the source column by default. Add `result=name` or a positional result name to append a separate truncated column instead; native and SQL lowering follow the same output-schema rule.

</details>

<details markdown="1">
<summary>Pivoting with bounded categories</summary>

Pivot accepts `first` (default), `sum`, `count`, `avg`/`mean`, `min` and `max`.
Unknown aggregations fail validation. SQL and native execution use the same
aggregation names.

`pivot name_column value_column [agg] categories=a,b sorted=true` is the bounded native pivot mode. Declared `categories` fix the output schema for native, WASM, and SQL planning; `sorted=true` additionally means rows for each pass-through key are consecutive, so Tranfi retains only the current wide row and emits completed groups when the key changes, then emits the final group at `finish()`. SQL lowering preserves declared category order by emitting an ordered DuckDB `IN (...)` list.

Native pivot requires both input columns. With no other columns, all rows form one group. For each category, `count` counts non-null values and returns zero for an absent category. `first` keeps a leading null. `sum`, `avg`, `min` and `max` skip nulls and return null when no values remain. Numeric aggregates accept finite numeric strings and reject invalid text.

For direct input pivots without declared categories, SQL lowering derives that list from first-seen input category order. After earlier SQL transforms, dynamic SQL pivot rejects unless `categories=...` is declared, because DuckDB cannot safely bind a prior CTE inside the dynamic category subquery and silently sorted categories would drift from native output order.

For unsorted large pivots, use `--spill-dir DIR` / `spill_dir` with either declared `categories=...` or `max_categories=N`: Tranfi spills rows to sorted runs, discovers or validates the bounded category set, aggregates cells externally, and emits wide rows at flush in first-seen group order. `max_categories=N` bounds width and memory policy but keeps column names data-dependent until input is read; declared `categories=...` is the stable output-schema contract.

Uncapped default `pivot` remains rejected under native memory policy because categories and groups can appear anywhere and output columns are data-dependent without a bound.

</details>

<details markdown="1">
<summary>Rolling windows and lag</summary>

`window`, `rolling-sum`, `rolling-mean`, `rolling-min` and `rolling-max` use the last `size` non-null values including the current one. A null yields null without advancing the numeric window. `rolling-any` and `rolling-all` use the last `size` rows including nulls. Both kinds compute partial windows, emit every batch and retain `O(size)` state across batches.

Native running, rolling, grouped and pivot sums and averages use compensated floating-point summation to reduce cancellation. The result still has float64 precision and range.

Numeric windows fail by default when the source column is missing or non-numeric; use `missing=null|ignore|error` and `on_type_error=null|fail` to choose explicit opt-out behavior.

Boolean rolling accepts `nulls=ignore|false|true|propagate`; `ignore` skips nulls but returns null for an all-null window, `false`/`true` coerce nulls to that value, and `propagate` returns null when any row in the window is null. Centered windows, adaptive/time windows, and `complete=true` behavior remain future explicit modes.

`lag column [offset] [result]` appends the value from prior rows while preserving the source type and using only `offset` retained rows. `shift` defaults to lag-compatible semantics and accepts `type=lead` for bounded lookahead. Default result names (`column_lag`, `column_shift`, or `column_lead`) use the full source column and fail on the global column-name cap rather than truncating. Both retained history and pending lookahead batches use checked schema/row-copy and row-exposure helpers.

</details>

<details markdown="1">
<summary>Row numbers and run IDs</summary>

`rowid [columns] result=name` appends 1-based row ids. With no columns it is a global bounded counter. With columns it matches data.table-style per-key occurrence counts using key-state memory; add `max_keys=N` to cap distinct keys or `max_state_bytes=N` to enforce measured retained key-counter bytes. If the input is already grouped by the selected columns, `sorted=true` uses only previous-key state and resets when the key changes.

`rleid columns result=name` appends a consecutive-run id for one or more selected columns. It is streaming across chunk boundaries and retains only the previous selected key plus the current id; non-consecutive repeated values intentionally get new ids.

</details>

<details markdown="1">
<summary>Category encoding</summary>

Category encoders keep state proportional to distinct categories unless bounded. Use `categories=a,b,c` when the allowed category set is known, `max_categories=N` to cap learned categories, `max_state_bytes=N` to cap measured retained category-state bytes, and `unknown=error|other|null` to choose how values outside the declared set or cap are handled. With declared categories, `onehot` emits stable columns from the first batch.

CSV fixes column names and order at the first output batch, even with `header=false`. A later change stops encoding before that batch. A streaming sink may already have received earlier rows. For example, `onehot city categories=NY,LA unknown=other` handles new cities without adding columns. For dynamic discovery, use JSONL or select a fixed set of fields before CSV encoding.

Generated `onehot` column names and default `label-encode` result names are built without fixed-buffer truncation and fail if they exceed the global column-name cap. Declared-category `onehot` and `label-encode` paths are covered by generated-input RSS/output-buffer regressions.

</details>

<details markdown="1">
<summary>Joins: hash, sorted and spill modes</summary>

Join caps are `max_lookup_rows=N`, `max_lookup_keys=N`, `max_lookup_bytes=N`, `max_state_bytes=N`, `max_matches_per_row=N`, and `max_output_rows=N`. Lookup caps bound the unsorted hash-join build side; `max_lookup_bytes` guards the capped hash loader, while `max_state_bytes` enforces measured retained lookup hash state plus retained lookup batch for mutating joins or lookup-key hash state for filtering joins.

Joins infer the input and lookup types independently. An integer key can match a float key exactly. Other known join key types must agree. A late decimal can widen a lookup column even when that column only supplies output values. `max_matches_per_row` rejects duplicate lookup matches that would multiply any main row; `max_output_rows` caps emitted joined rows across the pipeline step. `semi-join` keeps main rows whose key appears in the lookup; `anti-join` keeps main rows whose key is absent.

Filtering joins preserve the main schema, emit at most one output row per input row, and accept header-only empty lookup files. Add `sorted=true` when the lookup CSV and main input are both sorted ascending by the join key: the native engine streams the lookup file forward, validates sorted order on both sides, and retains only the current lookup-key run.

For unsorted large joins, use `--spill-dir DIR` / `spill_dir`: filtering joins spill left rows and lookup keys, while mutating inner/left joins spill left rows and full lookup rows, sort by typed key, and emit at flush in original left-row order. Mutating sorted and spill-backed `join` modes require `max_matches_per_row` to bound duplicate lookup runs; `max_output_rows` remains the global output guard.

Use capped hash joins for known-small reference tables, sorted joins for pre-keyed inputs, and spill-backed joins when lookup-side state would otherwise exceed memory.

</details>

#### Expressions

Used in `filter`, `derive`, `validate`, and `assert`:

| Category | Functions | SQL equivalent |
|----------|-----------|---------------|
| Literals | numbers, quoted strings, bare `true` / `false` | numeric, string, boolean literals |
| Columns | `col(name)` | `name` |
| Arithmetic | `+` `-` `*` `/` | same |
| Comparison | `>` `>=` `<` `<=` `==` `!=` | same |
| Logic | `and` `or` `not` | `AND` `OR` `NOT` |
| String | `upper()` `lower()` `initcap()` | `UPPER` `LOWER` `INITCAP` |
| | `len()` `trim()` `left()` `right()` | `LENGTH` `TRIM` `LEFT` `RIGHT` |
| | `concat(a, b, ...)` `replace(s, old, new)` | `CONCAT` `REPLACE` |
| | `slice(s, start, len)` | `SUBSTRING(s, start, len)` |
| | `pad_left(s, w)` `pad_right(s, w)` | `LPAD` `RPAD` |
| Predicates | `starts_with()` `ends_with()` `contains()` | `LIKE 'x%'` `LIKE '%x'` `LIKE '%x%'` |
| | `between(x, left, right)` `inrange(x, left, right)` | `BETWEEN` |
| Date/time | `year(x)` `month(x)` `day(x)` `hour(x)` `minute(x)` `second(x)` | `EXTRACT(...)` |
| | `weekday(x)` `epoch(x)` | `EXTRACT(dow FROM x)` `EXTRACT(epoch FROM x)` |
| | `date_trunc(x, 'year\|month\|day\|hour\|minute\|second')` | `date_trunc(unit, x)` |
| Conditional | `if(cond, then, else)` `case_when(cond, value, ..., default)` | `CASE WHEN ... THEN ... ELSE ... END` |
| | `case_match(value, key, result, ..., default)` | `CASE value WHEN key THEN result ELSE default END` |
| | `if_any(pred, ...)` `if_all(pred, ...)` | `OR` / `AND` reduction |
| | `coalesce(a, b, ...)` `nullif(a, b)` | `COALESCE` `NULLIF` |
| Math | `abs()` `round()` `floor()` `ceil()` `sign()` | `ABS` `ROUND` `FLOOR` `CEIL` `SIGN` |
| | `pow(x, y)` `sqrt()` `log()` `exp()` `mod(a, b)` | `POWER` `SQRT` `LN` `EXP` `MOD` |
| | `greatest(a, b, ...)` `least(a, b, ...)` | `GREATEST` `LEAST` |

Native `derive` takes each output type from its first non-null value. Later fractions widen an integer column to float64. Incompatible values and unsafe integer conversions during widening fail the pipeline. Signed integer arithmetic overflow and division by zero return null. Compilation rejects unknown functions, wrong argument counts and out-of-range integer literals.

String positions and lengths count Unicode code points. `slice(s, start[, len])` starts at zero. A negative start counts from the end and clamps at the beginning. An omitted or negative length takes the rest of the string. Padding uses the first character of its optional third argument and never shortens a value. Native case conversion changes ASCII letters only. Expression strings follow the 64 MiB cell limit.

Aliases: `substr`=`slice`, `length`=`len`, `lpad`=`pad_left`, `rpad`=`pad_right`, `min`=`least`, `max`=`greatest`. Bare `true` and `false` are boolean literals; quote them as `'true'` or `"true"` when you need string values. `weekday()` returns `0=Sunday` through `6=Saturday`.

Native CSV inference, casts and date functions validate calendar dates in `YYYY-MM-DD` form. Timestamps add a space or `T`, then `HH:MM:SS`, optional fractional seconds and an optional `Z`, `±HH` or `±HH:MM` offset. Values use UTC and retain up to six fractional digits. Invalid dates stay text during inference, yield null in date expressions and follow the selected `cast on_error` policy.

### C API

Include [`tranfi.h`](https://github.com/tranfi/tranfi/blob/main/src/tranfi.h)
for byte pipelines and [`transform.h`](https://github.com/tranfi/tranfi/blob/main/src/transform.h)
for fitted transforms. The tables show argument order. See the headers for types and ownership.

#### Pipelines

Compile the DSL to plan JSON, create a pipeline, then push input and pull
output. Finish the pipeline, drain any remaining bytes and free it. The
channels are `TF_CHAN_MAIN`, `TF_CHAN_ERRORS`, `TF_CHAN_STATS` and
`TF_CHAN_SAMPLES`. Check `tf_pipeline_error(p)` on a failed pipeline.
For creation failures use the thread-local `tf_last_error()`.

| Task | Calls |
|---|---|
| Parse and format | `tf_parse_dsl(dsl, len, error)`, `tf_format_dsl(json, len, error)` |
| Compile | `tf_compile_dsl(dsl, len, error)`, `tf_compile_dsl_with_host_policy(dsl, len, policy, error)`, `tf_compile_to_sql(dsl, len, error)` |
| Release returned strings | `tf_string_free(s)` |
| Built-in recipes | `tf_recipe_count()`, `tf_recipe_name(index)`, `tf_recipe_dsl(index)`, `tf_recipe_description(index)`, `tf_recipe_find_dsl(name)` |
| Create from JSON | `tf_pipeline_create(plan_json, len)`, `tf_pipeline_create_with_host_policy(plan_json, len, policy)` |
| Push input | `tf_pipeline_push(p, data, len)`, `tf_pipeline_set_source_name(p, name)`, `tf_pipeline_flush_input(p)` |
| Read output | `tf_pipeline_pull(p, channel, buf, buf_len)`, `tf_pipeline_drain(p, channel, sink, user)`, `tf_pipeline_set_sink(p, channel, sink, user)` |
| Batch and progress callbacks | `tf_pipeline_set_batch_sink(p, sink, user)`, `tf_pipeline_set_encode_output(p, enabled)`, `tf_pipeline_set_progress_callback(p, cb, user, interval_rows)` |
| Finish and release | `tf_pipeline_finish(p)`, `tf_pipeline_finish_step(p)`, `tf_pipeline_free(p)` |
| Stream a file or descriptor | `tf_pipeline_run_file(p, in, out, chunk_size)`, `tf_pipeline_run_fd(p, in_fd, out_fd, chunk_size)` |
| Version and errors | `tf_version()`, `tf_pipeline_error(p)`, `tf_last_error()` |
| Read and write an IR plan | `tf_ir_plan_from_json(json, len, error)`, `tf_ir_plan_to_json(plan)`, `tf_ir_plan_to_sql(plan, error)`, `tf_ir_plan_destroy(plan)` |
| Validate an IR plan | `tf_ir_plan_validate(plan)`, `tf_ir_plan_validate_with_host_policy(plan, policy)` |
| Infer a schema | `tf_ir_plan_infer_schema(plan)`, `tf_infer_schema(plan_json, plan_len, columns_json, columns_len, error)` |
| Run an IR plan | `tf_pipeline_create_from_ir(plan)`, `tf_pipeline_create_from_ir_with_host_policy(plan, policy)` |
| Inspect a batch | `tf_batch_num_rows(b)`, `tf_batch_num_cols(b)`, `tf_batch_col_name(b, col)`, `tf_batch_col_type(b, col)`, `tf_batch_col_index(b, name)` |
| Read cells | `tf_batch_is_null(b, row, col)`, `tf_batch_get_bool(b, row, col)`, `tf_batch_get_int64(b, row, col)`, `tf_batch_get_float64(b, row, col)`, `tf_batch_get_string(b, row, col)`, `tf_batch_get_date(b, row, col)`, `tf_batch_get_timestamp(b, row, col)` |

#### Output and progress callbacks

Register a sink before pushing input. Return `TF_ERROR` if the write fails.

<!-- readme-test: c-callback -->
```c
typedef int (*tf_pipeline_sink_fn)(int channel, const uint8_t *data, size_t len, void *user);

int write_sink(int channel, const uint8_t *data, size_t len, void *user) {
    FILE *out = (FILE *)user;
    return fwrite(data, 1, len, out) == len ? TF_OK : TF_ERROR;
}

tf_pipeline_set_sink(p, TF_CHAN_MAIN, write_sink, stdout);
```

A sink drains its channel after each batch and flush. Use `tf_pipeline_drain`
to choose when to invoke the callback. With pull-based I/O, alternate
`tf_pipeline_finish_step` and `tf_pipeline_pull` until finish returns
`TF_DONE`, then drain the last output and statistics.

For native hosts that want transformed columnar batches instead of encoded bytes, register a batch sink:

<!-- readme-test: c-callback -->
```c
int batch_sink(const tf_batch *batch, void *user) {
    int age_col = tf_batch_col_index(batch, "age");
    if (age_col < 0 || tf_batch_col_type(batch, (size_t)age_col) != TF_TYPE_INT64) return TF_ERROR;
    for (size_t r = 0; r < tf_batch_num_rows(batch); r++) {
        if (!tf_batch_is_null(batch, r, (size_t)age_col)) {
            int64_t age = tf_batch_get_int64(batch, r, (size_t)age_col);
            /* consume age */
        }
    }
    return TF_OK;
}

tf_pipeline_set_batch_sink(p, batch_sink, user);
tf_pipeline_set_encode_output(p, 0); /* optional: skip CSV/JSONL main output */
```

Batch and string pointers are valid only during the callback. Copy any
data that needs to outlive it. A callback returning `TF_ERROR` stops the
pipeline with `batch sink callback failed`.

For progress UI, host cancellation, or external telemetry, register a progress callback:

<!-- readme-test: c-callback -->
```c
int progress_cb(const tf_pipeline_progress *p, void *user) {
    fprintf(stderr, "phase=%s rows=%zu/%zu bytes=%zu/%zu\n",
            p->phase, p->rows_in, p->rows_out, p->bytes_in, p->bytes_out);
    return TF_OK;
}

tf_pipeline_set_progress_callback(p, progress_cb, user, 10000);
```

With `interval_rows=0` the callback runs at every batch or flush. A positive
interval triggers it when `rows_in` or `rows_out` advances by that many rows
and once at finish. The snapshot also includes `bytes_in`, `bytes_out`,
`batches_in`, `batches_out`, `phase` and `finished`. Returning `TF_ERROR`
stops the pipeline with `progress callback failed`.

#### Files and descriptors

For ordinary file-to-file embedding, use the bounded runner:

<!-- readme-test: c-run -->
```c
FILE *in = fopen("data.csv", "rb");
FILE *out = in ? fopen("out.csv", "wb") : NULL;
if (!in || !out)
    perror("opening CSV files");
else if (tf_pipeline_run_file(p, in, out, 64 * 1024) != TF_OK)
    fprintf(stderr, "%s\n", tf_pipeline_error(p));
if (in) fclose(in);
if (out) fclose(out);
```

`tf_pipeline_run_file()` streams input in fixed-size chunks, writes main output to `out`, finishes the pipeline, and leaves side channels such as stats/errors available through `tf_pipeline_pull()`.

POSIX embedders that already own file descriptors can use the descriptor runner instead:

<!-- readme-test: c-run -->
```c
tf_pipeline_run_fd(p, in_fd, out_fd, 64 * 1024);
```

The POSIX runner uses bounded reads and writes. The caller owns the descriptors.

#### Prepared transforms

Initialize limits, parse a recipe, and push reference batches to an analyzer.
Finalize once and reuse the resulting plan. Create an apply handle for each
input schema. Free dense or CSR results after use. Release exported bytes
and each owned handle with its matching function.

| Task | Calls |
|---|---|
| Limits and recipe | `tf_transform_limits_init_safe_v1(out, out_size)`, `tf_transform_recipe_from_json(json, json_len, limits, out, error)`, `tf_transform_recipe_sha256(recipe, input_schema, limits, out_hex, error)` |
| Analyze | `tf_transform_analyzer_create(recipe, input_schema, runtime, out, error)`, `tf_transform_analyzer_push(analyzer, table, error)`, `tf_transform_analyzer_finalize(analyzer, out, error)` |
| Inspect schemas | `tf_transform_plan_schema(plan, which, out, error)`, `tf_transform_schema_field_count(schema)`, `tf_transform_schema_field(schema, index, out, error)`, `tf_transform_plan_schema_json(plan, which, limits, out, out_len, error)` |
| Export, import and identify | `tf_transform_plan_export(plan, limits, out, out_len, error)`, `tf_transform_plan_import(bytes, len, runtime, out, error)`, `tf_transform_plan_recipe_sha256(plan, limits, out_hex, error)` |
| Apply | `tf_transform_apply_create(plan, runtime_schema, runtime, out, error)`, `tf_transform_apply_run(apply, table, out, error)`, `tf_transform_apply_run_csr(apply, table, out, error)` |
| Inspect and release errors | `tf_transform_error_get_code(error)`, `tf_transform_error_message(error, len)`, `tf_transform_error_destroy(error)` |
| Free results | `tf_transform_bytes_free(bytes, len)`, `tf_owned_dense_free(dense)`, `tf_owned_csr_free(csr)` |
| Destroy handles | `tf_transform_recipe_destroy(recipe)`, `tf_transform_analyzer_destroy(analyzer)`, `tf_transform_plan_destroy(plan)`, `tf_transform_apply_destroy(apply)` |
