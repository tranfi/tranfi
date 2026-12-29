# tranfi (Node.js / WASM)

This package contains the Tranfi engine and processing CLI. The interactive app
is StatSim Transform, distributed separately and hosted by JSEE. `tranfi serve`
is no longer included.

Tranfi transforms CSV, JSON Lines and plain text as streams. In Node.js it runs
on a native C core; in the browser it runs on WebAssembly. Data flows through in
chunks, so most pipelines use a small, fixed amount of memory however large the
input is. Operations that need the whole input, such as `sort`, must be allowed
explicitly. Tranfi works on byte streams; it is not an in-memory DataFrame
library.

Save this example as `quickstart.mjs`:

```js
import tranfi from 'tranfi'

const { pipeline, codec, ops, expr } = tranfi

const result = await pipeline([
  codec.csv(),
  ops.filter(expr("col('age') > 25")),
  ops.top(100, 'age'),
  ops.derive({ label: expr("if(col('age')>30, 'senior', 'junior')") }),
  ops.select(['name', 'age', 'label']),
  codec.csvEncode(),
]).run({ input: 'name,age\nAlice,30\nBob,25\nCharlie,35\nDiana,28\n' })

console.log(result.outputText)
// name,age,label
// Charlie,35,senior
// Alice,30,junior
// Diana,28,junior
```

Or use the pipe DSL for one-liners:

<!-- readme-test: js-api -->
```js
const result = await pipeline('csv | filter "col(age) > 25" | top-k 100 age | csv')
  .run({ inputFile: 'data.csv' })
```

## Install

```bash
npm install tranfi
```

On Linux x64 with glibc 2.28 or newer and Node-API 8 or newer, the installer
checks that the bundled native addon loads. If the addon is unavailable or
fails that check, Linux and macOS try a local build. Windows and systems
without a working compiler can use the bundled WebAssembly runtime.

For a Wasm-only install, set `TRANFI_SKIP_NATIVE_BUILD=1`. This skips both the
prebuilt addon and compilation. To compile from source instead, set
`npm_config_build_from_source=true`. The build uses up to eight jobs by
default, subject to CPU and memory limits. Set `JOBS` to choose a different
limit. Use `npm install --foreground-scripts tranfi` to see build output.

The root `tranfi` entry automatically falls back for ordinary pipelines. Its
synchronous prepared-transform classes still need native support; check
`hasNativePreparedTransforms()` before using them. For portable prepared
transforms, use `await require('tranfi/wasm')()`. The same WASM entry works in
browsers.

| | Linux | Windows | macOS |
|---|---|---|---|
| Native addon | Tested | Not supported; use WASM | Not tested |
| WebAssembly (`tranfi/wasm`) | Tested in Node.js and Chromium | Tested in Node.js | Not tested |

Use `pipeline(...)` for byte-stream ETL. The separate
`TransformRecipe -> TransformAnalyzer -> TransformPlan -> TransformApply`
lifecycle is for typed batches whose learned state must be frozen and reused.
Calling `.run()` collects output for convenience; use `writeTo()` or
`toReadable()` for large outputs.

## CLI

Installing the package also provides the `tranfi` command:

```bash
# Via npx (no install)
printf 'name,age\nAlice,30\nBob,25\n' | npx tranfi -q 'csv | filter "age > 25" | csv'

# Or install globally
npm i -g tranfi
tranfi -q 'csv | filter "age > 25" | top-k 100 age | csv' < data.csv
tranfi profile < data.csv
tranfi -R  # list recipes
```

A single operation can take normal shell arguments. Files select their format
by extension. Piped data is sampled for CSV, TSV, or JSON Lines. Output uses the
input format unless an encoder, `--to`, or an output filename selects another.
Use `--from text` for plain lines and `jsonl` for one JSON object per line.
Put options before the operation. For CSV headers that resemble JSON, use
`--from csv`. Use distinct output and stats files, separate from the input and
pipeline. Check the exit status for write failures. `--to jsonl schema` emits
one `{"column":"name"}` record per column. Use `sniff` for profiling.

```bash
tranfi -q head 1 < data.csv | tranfi -q jsonl
tranfi -q -i data.csv -o output.csv select name,age
```

Run `tranfi -h` for the npm CLI options. Use `--allow-blocking` for known-small
full-input operations, `--memory max:64MB` for a memory policy, and
`--spill-dir DIR` for an existing private spill directory. `--stats-json FILE`
writes the stats channel; `--target json|sql` compiles without executing.
The detailed `--explain` report requires the standalone C CLI built from source.

## Quick start

### Two APIs

**Builder API** -- composable, structured, and IDE-friendly:

<!-- readme-test: js-api -->
```js
const p = pipeline([
  codec.csv(),
  ops.filter(expr("col('score') >= 80")),
  ops.derive({ grade: expr("if(col('score')>=90, 'A', 'B')") }),
  ops.top(10, 'score'),
  codec.csvEncode(),
])
const result = await p.run({ inputFile: 'students.csv' })
```

**DSL strings** -- compact, suitable for CLI-like use:

<!-- readme-test: js-api -->
```js
const p = pipeline('csv | filter "col(score) >= 80" | top-k 10 score | csv')
const result = await p.run({ inputFile: 'students.csv' })
```

Both produce identical pipelines under the hood.

Dataframe-style DSL aliases are accepted and normalize to canonical ops: `mutate` -> `derive`, `summarise`/`summarize` -> `group-agg`, `distinct` -> `unique`, and `arrange` -> `sort`.

### Running pipelines

<!-- readme-test: js-pipeline -->
```js
// From string or Buffer
const result = await p.run({ input: 'name,age\nAlice,30\n' })

// From file (streamed in 64 KB chunks)
const fileResult = await p.run({ inputFile: 'data.csv' })

// Access results
result.output         // Buffer
result.outputText     // string (UTF-8 decoded)
result.errors         // Buffer (error channel)
result.stats          // Buffer (pipeline stats)
result.statsText      // string
result.samples        // Buffer (sample channel)
```

For large outputs, drain chunks instead of collecting `result.output`:

<!-- readme-test: js-pipeline -->
```js
import { createReadStream, createWriteStream } from 'node:fs'

// Write to a Node Writable and wait for `drain` when the sink applies backpressure.
const out = createWriteStream("out.csv")
const result = await p.writeTo(out, { inputFile: "data.csv" })

// Or consume Tranfi output as a Node Readable.
for await (const chunk of p.toReadable({ inputFile: "data.csv" })) {
  // process each output chunk
}

// Existing input streams can feed the native pipeline without readFile() materialization.
const result2 = await p.run({ inputStream: createReadStream("data.csv") })

// .gz input files are decompressed as streaming sources by default.
const events = pipeline('jsonl | jsonl')
const gz = await events.run({ inputFile: "events.jsonl.gz" })
const streamGz = await events.run({ inputStream: createReadStream("events.jsonl.gz"), compression: "gzip" })

// Each file starts with the same header.
const shards = pipeline('csv skip_repeated_header=true | csv')
const inputFiles = ["part-a.csv", "part-b.csv"]
const combined = await shards.run({ inputFiles, sourceColumn: "src" })

// Low-level async iteration is still available.
for await (const chunk of shards.iterChunks({ inputFiles, sourceColumn: "src" })) {
  // process each output chunk
}
```

`sourceColumn` appends the path for each input row without preloading file contents. Tranfi flushes decoder input at each file boundary so an unterminated final record belongs to the correct source file. By default Tranfi treats a repeated header as data, which can cause a type conflict. Use `codec.csv({ skipRepeatedHeader: true })` to skip the first non-comment record of each later file when it matches the original header exactly. Matching rows inside a file remain data.

Standalone WASM exposes the same non-collecting shape for in-memory data: `tf.run(dsl, data, { onOutput, collectOutput: false })` and `tf.iterChunks(dsl, data)`.

For browser UI work, keep Worker placement outside the core pipeline and use the optional WASM Worker adapter:

<!-- readme-test: browser -->
```js
// main thread
import { createWorkerClient } from 'tranfi/wasm/worker'

const client = createWorkerClient(new Worker(new URL('./tranfi-worker.js', import.meta.url), { type: 'module' }))
const result = await client.runFile('csv | filter "col(age) >= 18" | csv', file, {
  chunkSize: 64 * 1024,
  collectOutput: false,
  onOutput: chunk => downloadSink.write(chunk),
  onProgress: p => updateProgress(p),
  signal: abortController.signal
})

// tranfi-worker.js, bundled by the app
import { runWorkerServer } from 'tranfi/wasm/worker'
runWorkerServer()
```

The Worker protocol streams chunks with transferable buffers and sends progress, stats, errors, and cancellation messages around the same WASM `create/push/pull/finish/free` API; it is not a separate IR target.

The separate `@statsim/transform` app provides the JSEE interface; the engine package contains no dashboard.

For an existing browser worker, `tf.stream(plan, chunks, options)` consumes an
async iterable of `Uint8Array` chunks without creating another worker. `plan` is
a DSL string, a structured `{steps}` plan, or a step array. It yields
`{channel, data}` where channel is `output`, `errors`, `stats`, or `samples` and
data is a `Uint8Array`. Await storage writes inside the loop: the generator does
not read more input until the consumer advances it. It drains all four channels
after each push and finish step. Cancellation, exceptions and early loop exit
free the pipeline. Options include `signal`, `chunkSize` (default 65536), and the
same explicit blocking/memory/host policy options as `run`.

Row snapshots from `tee` and audit channels encode dates/timestamps as ISO
strings and int64 values outside JavaScript's safe integer range as decimal
strings. Redacted and hashed columns still follow their explicit audit policy.

```js
import createTranfi from 'tranfi/wasm'

const tf = await createTranfi()
const file = new Blob(['name,age\nAlice,30\nBob,15\n'])
for await (const { channel, data } of tf.stream('csv | filter "age >= 18" | csv', file.stream())) {
  if (channel === 'output') console.log(new TextDecoder().decode(data))
}
```

### Prepared reusable transforms

Learn imputation, scaling or category mappings from reference data, then apply
the same plan to new batches. Analyze the reference batches, finalize the plan,
and apply it. Replaying the reference data through that plan gives a second-pass
`fit_transform` workflow.

Inputs are typed `float32`/`float64` or `utf8` columns. This example learns mean imputation
and standard scaling, applies them to the reference batch, and exports the plan:

```js
import tf from 'tranfi'

const recipeSpec = {
  format: 'tranfi.transform-recipe',
  version: 1,
  outputDtype: 'float64',
  semanticLimits: {
    maxOutputColumns: 65536,
    maxOutputElementsPerApply: 134217728
  },
  columns: [{
    sourceId: 'x0',
    kind: { op: 'declared', value: 'numeric', rule: null, maxCategories: null },
    numeric: {
      impute: { op: 'mean', constant: null, allMissing: 'zero' },
      normalize: { op: 'standard', ddof: 0 }
    },
    categorical: null
  }]
}
const schema = [{ id: 'x0', dtype: 'float64' }]

const recipe = tf.TransformRecipe.fromJSON(recipeSpec)
const expectedHash = recipe.sha256(schema) // available before fitting
const analyzer = recipe.analyzer(schema)
analyzer.push({ rows: 3, columns: [new Float64Array([1, NaN, 3])] })
const plan = analyzer.finalize()

const apply = plan.apply(schema)
const fittedReference = apply.run({
  rows: 3,
  columns: [new Float64Array([1, NaN, 3])]
})
const planBytes = plan.toBytes() // canonical TFTR artifact
const recipeSha256 = plan.recipeSha256() // equals expectedHash

apply.close()
plan.close()
analyzer.close()
recipe.close()
```

Use `apply.runCSR(table)` for sparse output with `rows`, `columns`,
`Float64Array data`, and `Int32Array indices`/`indptr`. One-hot columns are emitted
without allocating a dense matrix. Omitted entries are positive zero; missing
values and negative zero remain explicit. The same TFTR plan supports either
layout. Logical output-element limits still apply, and buffers obey allocation
limits. The Worker client's `applyTransform` accepts `{ output: 'csr' }`.

<details markdown="1">
<summary>Available methods, missing values and kind inference</summary>

Mean imputation sums the observed values exactly before rounding the mean.
For `[1e16, 1, -1e16]` the fill value is `1/3`. Standard scaling keeps the
part of the center lost to rounding, so population scaling of
`[1e16, 1e16 + 2]` gives `[-1, 1]`. The analyzer counts this extra storage
against its limits only for columns that need a mean or standard scaling.

Tranfi 0.3 writes TFTR format 2. Refit plans saved by earlier versions.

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

Runtime options reject unknown fields:

| Runtime | Options |
|---------|---------|
| Native Node | `limits`, `cancelFlag`, `hostPolicy`, `spillDir` |
| Standalone WASM | `limits`, `cancelToken`, `hostPolicy`, `spillDir` |

Cancellation spellings are not interchangeable. WASM tokens created with
`createTransformCancelToken()` expose a read-only `requested` boolean for host
conversion loops; reading a closed token fails.

`tranfi/wasm` exposes the same classes on the initialized module. The Worker adapter adds `analyzeTransform()` and `applyTransform()`. With `SharedArrayBuffer`, an `AbortSignal` interrupts a synchronous C call through an atomic poll cell. Without it, cancellation terminates the whole worker and reclaims its WASM heap. Pass a worker URL directly so the client can recreate it, or supply an owned worker plus `workerFactory`:

<!-- readme-test: browser -->
```js
const workerUrl = new URL('./tranfi-worker.js', import.meta.url)
const makeWorker = () => new Worker(workerUrl, { type: 'module' })
const client = createWorkerClient(makeWorker(), {
  workerFactory: makeWorker,
  terminateOnDispose: true
})
```

All prepared-transform failures use `TranfiTransformError`; its numeric `code` is stable across native Node and WASM. Native Node accepts a SharedArrayBuffer-backed `Int32Array` as `cancelFlag`: cell 0 is the cancellation request, and an optional cell 1 is incremented modulo 2^32 at every native poll so another realm can observe operation progress without a timer.

</details>

## Codecs

Start with a decoder and finish with an encoder. Input and output formats can differ.

| Format | Decoder | Encoder |
|--------|---------|---------|
| CSV | `codec.csv(options)` | `codec.csvEncode({ delimiter })` |
| JSON Lines | `codec.jsonl({ batchSize, onError, maxErrorBytes, maxRecordBytes, maxColumns, strictSchema })` | `codec.jsonlEncode({ safeIntegers })` |
| Text (one `_line` column) | `codec.text({ batchSize, maxErrorBytes, maxRecordBytes })` | `codec.textEncode()` |
| Markdown table | — | `codec.tableEncode({ maxWidth, maxRows })` |

CSV headers and values must be valid UTF-8 without embedded NUL. Invalid text
fails with a header/data-row, column and field-byte location in every CSV mode.
Convert other encodings to UTF-8 explicitly before decoding; Tranfi does not
replace malformed bytes or guess an encoding.

**CSV defaults to permissive field-count handling.** Choose `mode: 'strict'`
(or `strict: true`) to reject width mismatches. Choose `repair: true`
(or `mode: 'repair'`) to pad/truncate rows and collect diagnostics in `result.errors`.

**Malformed JSONL is skipped by default.** Set `onError` to `fail` to stop,
`warn` to keep valid rows with diagnostics, or `quarantine` to route bad records
to error diagnostics. Read those diagnostics from `result.errors`.

Cross-codec pipelines work naturally:

<!-- readme-test: js-api -->
```js
// CSV in, JSONL out
pipeline([codec.csv(), ops.head(5), codec.jsonlEncode()])

// JSONL in, CSV out
pipeline([codec.jsonl(), ops.sort(['name']), codec.csvEncode()])
```

<details markdown="1">
<summary>CSV options for nulls, row limits and whitespace</summary>

| Need | Option | Behavior |
|------|--------|----------|
| Field separator / header | `delimiter`, `header` | Configure CSV decoding; encoder accepts `delimiter` |
| Add null markers | `nulls: ['NA', 'NULL']` | Adds to default unquoted-empty-field null handling |
| Preserve quoted markers | `quotedNulls: false` | Keeps quoted `"NA"` and `""` as strings |
| Skip a preamble | `skip: 2` | Before schema/header discovery; comments are handled afterward |
| Limit rows | `nMax: 100` or `maxRows: 100` | One shared counter after skip/comment/header handling |
| Keep only the schema | `nMax: 0` | Preserves a header-only batch |
| Comments | `comment: '#'` | Removes text after unquoted markers and skips comment-only rows; quoted markers remain |
| Preserve spaces/tabs | `trimWs: false` | Disables default trimming of unquoted values |
| Drop blank rows | `skipEmptyRows: true` | Otherwise blank physical rows after the header become all-null rows |
| Read CSV shards | `skipRepeatedHeader: true` | Skips matching headers only at explicit file boundaries |

</details>

<details markdown="1">
<summary>Decoder limits and repair diagnostics</summary>

All decoder size options are checked integers:

| Option | Range | Behavior |
|--------|-------|----------|
| `batchSize` | `1..65536` | Rows per batch |
| `maxErrorBytes` | `0..67108864` | Bounds raw diagnostic previews |
| `maxRecordBytes` | `0..1073741824` | Default `67108864` bytes (64 MiB); `0` disables the record guard |
| `maxColumns` (CSV) | `1..65536` | Default `8192`; overflow fails with `csv_too_many_columns` |
| `maxColumns` (JSONL) | `1..65536` | Default `65536` fields in the initial schema |

Record limits apply before a newline is seen, including CSV, JSONL and text.
CSV record overflow fails with `csv_record_too_large`.

Repair audit/raw payloads accept `auditIncludeRow, auditColumns, auditRedact, auditHashColumns, auditMaxBytes, auditMaxCellBytes`. The raw preview is exposed to
those controls as pseudo-column `raw`. CSV repair also accepts
`audit, auditLimit`.

</details>

<details markdown="1">
<summary>JSONL record and schema rules</summary>

JSONL preserves top-level integer literals through signed 64-bit limits.
Larger finite integer literals become decimal strings. If a batch mixes an
integer outside the JavaScript safe range with a float in the same column,
the column becomes strings. Quote IDs to preserve their spelling.
By default, keys absent from the first record are ignored in later rows.
Use `jsonl strict_schema=true` to reject unexpected keys. The builder option
is `strictSchema`.

Each record must be one complete UTF-8 JSON object. Invalid number syntax,
trailing content, embedded NULs and numbers outside finite float64 range follow
the configured malformed-record policy. The encoder rejects nonfinite values.

The first valid record determines schema order. Repeated keys use their first
value. `maxErrorBytes` bounds diagnostic previews, and `maxRecordBytes` caps the current line.

</details>

## Operators

### Row filtering

| Method | Description |
|--------|-------------|
| `ops.filter(expr, { audit, auditLimit, auditIncludeRow, auditColumns, auditRedact, auditHashColumns, auditMaxBytes, auditMaxCellBytes }?)` | Keep rows matching expression; optional dropped-row audit records support row omission, column allowlists, redaction, hashes, and payload caps |
| `ops.head(n)` | First N rows |
| `ops.tail(n)` | Last N rows |
| `ops.skip(n)` | Skip first N rows |
| `ops.top(n, column, desc?)` | Top N by column value |
| `ops.sample(n, { seed })` | Deterministic bounded reservoir sampling; use `seed: 'random'` for nondeterministic mode |
| `ops.grep(pattern, { invert, column, regex })` | Substring/regex filter |
| `ops.validate(expr, { rules, rulesFile, audit, auditLimit, maxFailures, warnFailureRate, maxFailureRate, name, message, auditIncludeRow, auditColumns, auditRedact, auditHashColumns, auditMaxBytes, auditMaxCellBytes }?)` | Add `_valid` boolean column, keep all rows; supports inline rules or local JSON rule-suite files; bounded failure audit records support count/rate thresholds plus privacy controls |
| `ops.assert(expr, { action, name, message, result, aggregate, op, value, column, tolerance, rel, auditIncludeRow, auditColumns, auditRedact, auditHashColumns, auditMaxBytes, auditMaxCellBytes }?)` | Row-local data-quality rule or finish-time O(1) aggregate assertion; row-local failure side-channel records support privacy controls |
| `ops.quarantine(expr, { name, message, auditIncludeRow, auditColumns, auditRedact, auditHashColumns, auditMaxBytes, auditMaxCellBytes }?)` | Route rows matching expression to `errors` and drop them from main output; row payloads support privacy controls |
| `ops.schema({ columns, required, nonNull, nullable, values, min, max, regex, mode='fail', result='_schema', maxRegexPatternBytes, maxRegexCellBytes, auditIncludeRow, auditColumns, auditRedact, auditHashColumns, auditMaxBytes, auditMaxCellBytes })` | Row-local table schema contract; fail, warn, filter, quarantine, or annotate; regex budgets default to 4096-byte patterns and 65536-byte cells; schema audit/error records support row omission, column allowlists, redaction, stable non-cryptographic hashes, and row/cell payload caps |
| `ops.schemaInfer({ rows })` | Bounded decoded-type/nullability schema report; defaults to 10000 sampled rows |
| `ops.tee({ expr, channel, columns, limit, every, name, includeRow, auditIncludeRow, auditColumns, auditRedact, auditHashColumns, auditMaxBytes, auditMaxCellBytes })` | Preserve main rows and write bounded JSONL row snapshots to a side channel; row payloads support privacy controls |

### Column operations

| Method | Description |
|--------|-------------|
| `ops.select(columns)` | Keep and reorder columns |
| `ops.relocate(columns, { before, after })` | Move columns while preserving all columns |
| `ops.rename(mapping)` | Rename columns: `rename({ name: 'full_name' })` |
| `ops.derive(columns)` | Computed columns: `derive({ total: expr("col('a')*col('b')") })` |
| `ops.sourceName({ result, defaultValue })` | Append the current host source path/name as a row-local string column |
| `ops.across(columns, { fn, functions, names, replace })` | Apply row-local functions over selected columns |
| `ops.cast(mapping, { audit, auditLimit, auditIncludeRow, auditColumns, auditRedact, auditHashColumns, auditMaxBytes, auditMaxCellBytes })` | Type conversion; optional bounded value/coercion audit records support privacy controls |
| `ops.trim(columns?)` | Strip whitespace |
| `ops.fillNull(mapping, { audit, auditLimit, auditIncludeRow, auditColumns, auditRedact, auditHashColumns, auditMaxBytes, auditMaxCellBytes })` | Replace nulls; optional bounded audit records support privacy controls |
| `ops.fillDown(columns?)` | Forward-fill nulls |
| `ops.clip(column, { min, max })` | Clamp numeric values |
| `ops.replace(column, pattern, replacement, { regex, audit, auditLimit, auditIncludeRow, auditColumns, auditRedact, auditHashColumns, auditMaxBytes, auditMaxCellBytes })` | String find/replace; optional bounded audit records support privacy controls |
| `ops.hash(columns?)` | Add `_hash` column (DJB2) |
| `ops.bin(column, boundaries, { missing, onTypeError })` | Discretize into bins with strict numeric-source defaults |
| `ops.ewma(column, alpha, { result, missing, onTypeError })` | Exponentially weighted moving average |
| `ops.anomaly(column, { threshold, result, missing, onTypeError })` | Streaming z-score anomaly flag |
| `ops.normalize(columns, { method, audit, auditLimit, missing, onTypeError, auditIncludeRow, auditColumns, auditRedact, auditHashColumns, auditMaxBytes, auditMaxCellBytes })` | Blocking minmax/zscore normalization; optional audit records support privacy controls |
| `ops.acf(column, { lags, missing, onTypeError })` | Blocking autocorrelation table |

`replace` changes string cells and leaves nulls and non-string cells unchanged.
A missing target column is an error when its input schema is known. Regex mode
uses POSIX extended expressions: `^` refers to the start of the original cell,
so replacing `^1` with `a` turns `111` into `a11`. An empty replacement deletes matches.
Regex matching treats UTF-8 characters as units, including `.` and empty matches.
Native builds need an installed UTF-8 character locale; WASM includes one.

For example, replacing `^|$` with `!` wraps `abc` as `!abc!`.

`columns` may contain exact names or selector strings: `id:score`, `starts_with(score_)`, `ends_with(_id)`, `contains(temp)`, `matches(^score_)`, `where(numeric)`, strict `all_of(score,name)`, lenient `any_of(optional,score)`, exclusions with `!name` or `-name`, and boolean selector algebra such as `starts_with(score_)&where(numeric)`, `starts_with(score_)&!ends_with(raw)`, or `!(id:score)`. Ranges use input schema order and can be reversed. Helper matching is case-insensitive; exact names are case-sensitive. These selectors are resolved by the native schema-aware `select`, `relocate`, and `across` ops in `O(columns)` without retaining rows; SQL lowering rejects selector helpers without a known schema.

Example: `ops.across(['starts_with(score_)'], { fn: 'round' })` replaces selected numeric columns per row; `ops.across(['name'], { functions: ['lower'], replace: false, names: '{col}_{fn}' })` appends templated columns. This is native/WASM row-local execution, not arbitrary lambdas or grouped dplyr evaluation.

### Sorting and deduplication

| Method | Description |
|--------|-------------|
| `ops.sort(columns)` | Sort rows. Prefix `-` for descending: `sort(['-age', 'name'])` |
| `ops.unique(columns?)` | Deduplicate on specified columns |

### Aggregation

| Method | Description |
|--------|-------------|
| `ops.stats(statsList?, { exactLimit }?)` | `count`, `missing`, `complete_rate`, `min`, `max`, `sum`, `avg`, `stddev`, `var`, `skewness`, `kurtosis`, `median`, `p25`, `p75`, `distinct`, `hist`, `sample` |
| `ops.scan(statsList?, { exactLimit }?)` | Same statistics with profiling defaults, including estimated distinct counts and a histogram. |
| `ops.frequency(columns?, { maxValues, maxStateBytes, overflow, other, audit, auditLimit, auditIncludeRow, auditColumns, auditRedact, auditHashColumns, auditMaxBytes, auditMaxCellBytes }?)` | Value counts; `overflow: "other"` can emit bounded category-overflow audit records with privacy controls |
| `ops.groupAgg(groupBy, aggs)` | Group by + aggregate. `count` on a column counts non-null values; `column: '*'` counts rows. |

By default `stats` and `scan` compute exact quartiles through 256 numeric
values, then compact sorted groups into weighted samples. Estimates can
depend on row order. Use `ops.stats(['median'], { exactLimit: 10000 })`
for exact binary64 ranks with linear interpolation. A column exceeding the
limit fails the operation. Nulls do not count toward the limit.

<!-- readme-test: js-api -->
```js
// Group aggregation
ops.groupAgg(['city'], [
  { column: 'price', func: 'sum', name: 'total' },
  { column: 'price', func: 'avg', name: 'avg_price' },
  { column: '*', func: 'count', name: 'rows' },
])
```

### Sequential / window

| Method | Description |
|--------|-------------|
| `ops.step(column, func, result?)` | Running aggregation: `running-sum`, `running-avg`, `running-min`, `running-max`, `lag` |
| `ops.window(column, size, func, resultOrOptions?)` | Sliding window: `avg`, `sum`, `min`, `max`; options include `result`, `missing`, `onTypeError` |
| `ops.rollingSum/rollingMean/rollingMin/rollingMax(column, size, { result, missing, onTypeError })` | Named trailing fixed-row numeric windows; default missing/non-numeric source fails |
| `ops.rollingAny/rollingAll(column, size, { result, nulls })` | Boolean trailing windows; `nulls`: `ignore`, `false`, `true`, `propagate` |
| `ops.lead(column, { offset, result })` | Lookahead N rows |
| `ops.lag(column, { offset, result })` | Previous-row shift |
| `ops.shift(column, { offset, result, type })` | Shift alias; `type='lag'` default or `type='lead'` |
| `ops.rowid(columns, { result, sorted, maxKeys })` | Global or per-key 1-based row ids |
| `ops.rleid(columns, { result })` | Consecutive run id by selected column(s) |

### Reshape

| Method | Description |
|--------|-------------|
| `ops.explode(column, delimiter?, { maxTokensPerRow, maxOutputRowsPerInputRow, maxOutputRowsPerBatch, maxTokenBytes })` | Split delimited string into rows with optional expansion caps |
| `ops.split(column, names, delimiter?)` | Split column into multiple columns |
| `ops.unpivot(columns, { maxOutputRowsPerInputRow, maxOutputRowsPerBatch })` | Wide to long (melt) with optional expansion caps |
| `ops.stack(file, { tag, tagValue })` | Vertically concatenate another CSV file |

`explode` caps fail fast with `maxTokensPerRow`, `maxOutputRowsPerInputRow`, `maxOutputRowsPerBatch`, or `maxTokenBytes` when a single row or batch would expand beyond the configured limit. `unpivot` supports `maxOutputRowsPerInputRow` and `maxOutputRowsPerBatch`.

### Date/time

| Method | Description |
|--------|-------------|
| `ops.datetime(column, extractOrOptions?)` | Extract parts: `year`, `month`, `day`, `hour`, `minute`, `second`, `weekday`; accepts `{ extract, missing, onTypeError }` |
| `ops.dateTrunc(column, trunc, { result, missing, onTypeError })` | Truncate to: `year`, `month`, `day`, `hour`, `minute`, `second` |

### Other

| Method | Description |
|--------|-------------|
| `ops.flatten()` | Flatten nested columns |
| `ops.interpolate(column, { method, missing, onTypeError })` | Fill nulls in a numeric column; default missing/non-numeric source fails |
| `ops.jsonExtract(path, result, { column, type })` | Extract JSON Pointer/simple JSONPath value into a new column |
| `ops.jsonFilter(path, { op, value, column, type })` | Filter rows by JSON Pointer/simple JSONPath predicate |
| `ops.jsonSchema(schema, { column, mode, result, audit, auditLimit, auditIncludeRow, auditColumns, auditRedact, auditHashColumns, auditMaxBytes, auditMaxCellBytes })` | Validate JSON text with a supported JSON Schema subset; filter-mode audit records support privacy controls |
| `ops.jsonFlatten(fields, { column })` | Append declared JSON Pointer/simple JSONPath fields as bounded output columns |
| `ops.reorder(columns)` | Alias for `select` |
| `ops.dedup(columns?)` | Alias for `unique` |

## Expressions

Used in `filter`, `derive`, `validate`, and `assert`. Reference columns with `col('name')`.

<!-- readme-test: js-api -->
```js
ops.filter(expr("col('age') > 25 and contains(col('name'), 'A')"))
ops.derive({
  full:  expr("concat(col('first'), ' ', col('last'))"),
  grade: expr("if(col('score')>=90, 'A', if(col('score')>=80, 'B', 'C'))"),
})
```

### Available functions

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

<!-- readme-test: js-api -->
```js
ops.derive({
  year: expr("year(col('date'))"),
  monthStart: expr("date_trunc(col('date'), 'month')"),
})
```

## Recipes

Built-in named pipelines for common tasks. Use by name:

<!-- readme-test: js-api -->
```js
const result = await pipeline('preview').run({ inputFile: 'data.csv' })
const frequencies = await pipeline('freq').run({ inputFile: 'data.csv' })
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
| `sample` | `csv \| sample 100 \| csv` | Random 100 rows |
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

List all recipes programmatically:

```js
import { recipes } from 'tranfi'

for (const r of await recipes()) {
  console.log(`${r.name.padEnd(15)} ${r.description}`)
}
```


## Memory policy

Native Node/WASM execution rejects full-input blocking steps such as `sort`, `pivot`, `normalize`, `acf`, and table encoding unless you opt in for known-small data:

<!-- readme-test: js-api -->
```js
await pipeline('csv | sort age | csv').run({ inputFile: 'small.csv', allowBlocking: true })
```

For capped key-state operators, pass `memory` to validate the conservative native state estimate before execution:

<!-- readme-test: js-api -->
```js
await pipeline('csv | unique city max_keys=10000 | csv').run({ inputFile: 'data.csv', memory: '64MB' })
```

Native Node execution supports spill-backed `sort`, capped unsorted `pivot`, unsorted `unique`/`dedup`, unsorted `group-agg`, capped unsorted `join` inner/left, unsorted `semi-join`/`anti-join`, unsorted set operations, and duplicate-eliminating `union` when `spillDir` is provided. `run()`, `iterChunks()`, `toReadable()`, and `writeTo()` drain finish-time merge output through N-API `finishStep()` instead of waiting for one whole `finish()`. Standalone WASM supports `allowBlocking` and `memory`, but rejects `spillDir` because browser/WASM spill storage would occupy WASM memory. Use the Node native addon, CLI/direct C, or `{ engine: 'duckdb' }` for external spill; with DuckDB, `memory` maps to `memory_limit` and `spillDir` maps to `temp_directory`.

Plan-internal file reads are denied by default in Node and WASM. Pass `allowFs: true` for trusted local lookup files used by `join`, set operations, `union`, or `stack`; pass both `allowFs: true` and `allowRulesFile: true` for `validate rules_file=...`; pass `workspaceRoot` to pin resolved core plan paths inside a trusted directory. Supplying `spillDir` opts into local filesystem spill for Node native execution; standalone WASM still rejects spill. `inputFile` and `inputFiles` are host source adapters and are not controlled by `allowFs`.

## DuckDB engine

Run pipelines on DuckDB instead of the native C streaming core. The DSL is transpiled to SQL in C, then executed by DuckDB.

The DuckDB execution adapters accept CSV input and output. They support
`header` and `delimiter` on both ends and `infer=false`, `skip`, and `n_max`
on input. Headerless input uses `col1`, `col2`, and so on. DuckDB controls
batching and type inference and disambiguates duplicate column names.
Other codecs and unsupported CSV options fail
before the adapter opens the input. Standalone SQL expects an existing
`input_data` relation and leaves file handling to the caller.

```bash
npm install duckdb
```

<!-- readme-test: js-data -->
```js
import { pipeline, compileToSql } from 'tranfi'

// Run a pipeline via DuckDB
const result = await pipeline('csv | filter "age > 25" | sort -age | csv', { engine: 'duckdb' })
  .run({ inputFile: 'data.csv' })

// Or with string/Buffer input
const result2 = await pipeline('csv | head 10 | csv', { engine: 'duckdb' })
  .run({ input: csvString })
```

### SQL transpilation

Generate SQL directly from DSL strings:

<!-- readme-test: js-sql -->
```js
const sql = await compileToSql(
  'csv | filter "col(age) > 25" | sort -age | head 10 | csv',
  { dialect: 'duckdb' }
)
console.log(sql)
// WITH
//   step_1 AS (SELECT * FROM input_data WHERE ("age" > 25)),
//   step_2 AS (SELECT * FROM step_1 ORDER BY "age" DESC LIMIT 10)
// SELECT * FROM step_2
```

DuckDB is the only implemented SQL dialect today. `dialect: 'sqlite'` and
`dialect: 'postgres'` are recognized but rejected until those dialects have
their own compatibility tests and SQL-generation rules.

### Browser (WASM + DuckDB-WASM)

In the browser, use `@duckdb/duckdb-wasm` with the Tranfi WASM module.
Use a browser with WebAssembly exception handling. Serve
`duckdb-browser-eh.worker.js` and `duckdb-eh.wasm` from the same package's
`dist/` directory at your site's root. With the MVP build of DuckDB-WASM
1.32.0, a missing column in Chromium produced `_setThrew is not defined`
and the worker kept the CSV file open. The EH build returned the column error.

<!-- readme-test: browser -->
```js
import createTranfi from 'tranfi/wasm'
import * as duckdb from '@duckdb/duckdb-wasm'

const tf = await createTranfi()

// SQL generation (synchronous, no DuckDB needed)
const sql = tf.compileToSql('csv | filter "age > 25" | csv', { dialect: 'duckdb' })

const csvData = 'name,age\nAlice,30\nBetty,20\n'
const worker = new Worker('/duckdb-browser-eh.worker.js')
const db = new duckdb.AsyncDuckDB(new duckdb.VoidLogger(), worker)
try {
  await db.instantiate('/duckdb-eh.wasm')
  const result = await tf.runDuckDB(db, 'csv | filter "age > 25" | csv', csvData)
  console.log(result.outputText)
  console.log(result.rows)
} finally {
  await db.terminate()
}
```

`runDuckDB` accepts a string, a `Uint8Array` or a browser `File`. It copies
input bytes before transferring them to the worker and registers files by
handle. Each run closes its connection and requests removal of its temporary
file. If a query and cleanup both fail, the first entry in `AggregateError.errors`
is the query failure. The caller owns the database and can reuse it across runs.

## Advanced

### Lossless recipe editing

`parseDsl(text)` returns the JSON plan as written, without execution optimizations.
`compileDsl(text)` still prepares an executable plan: for example, it can fuse
`sort -x | head 2` into `top 2 x`. Use `parseDsl` when editing steps.

```js
import { parseDsl, formatDsl } from 'tranfi'
const plan = JSON.parse(await parseDsl('csv | sort -x | head 2 | csv'))
const text = await formatDsl(plan) // also accepts a JSON string
```

These functions are available through the browser/WASM runtime too. They never
read input data or execute operations. Parsing is syntactic, not execution or
schema validation. Aliases and whitespace may be normalized.

Formatting uses the existing pipe grammar and verifies the resulting operation
names and arguments by parsing them again. If a setting has no exact spelling,
it throws instead of omitting it. Arbitrary nested arguments, embedded double
quotes, NUL characters, and project metadata such as disabled steps are not
representable. Preserve the original plan/project when formatting fails. Known
compiler annotations (memory, emission and schema estimates) are not recipe
settings and are regenerated rather than encoded in the text.

### DSL compilation

```js
import { compileDsl, saveRecipe, loadRecipe, codec, ops } from 'tranfi'

// Compile DSL to JSON plan
const json = await compileDsl('csv | filter "col(age) > 25" | sort -age | csv')

// Save / load recipes
await saveRecipe([codec.csv(), ops.head(10), codec.csvEncode()], 'preview.tranfi')
const p = await loadRecipe('preview.tranfi')
const result = await p.run({ inputFile: 'data.csv' })
```

### Side channels

Every pipeline produces four output channels:

- **output** -- main pipeline result
- **errors** -- rows that failed processing
- **stats** -- newline-delimited execution statistics: run summary plus per-step counters, state estimates, and warnings
- **samples** -- reserved for sampling operators

<!-- readme-test: js-pipeline -->
```js
const result = await p.run({ inputFile: 'data.csv' })
console.log(result.statsText)   // newline-delimited JSON: summary plus step_stats/state_bytes_estimate/warnings
```

### Pipeline from JSON

```js
import { loadRecipe } from 'tranfi'

const p = await loadRecipe({
  steps: [
    { op: 'codec.csv.decode', args: {} },
    { op: 'head', args: { n: 5 } },
    { op: 'codec.csv.encode', args: {} },
  ]
})
```

### Backend selection

The package automatically selects the best backend:

1. **N-API** (Node.js) -- native C addon, fastest, used when available
2. **WASM** (browsers/fallback) -- same C core compiled to WebAssembly, single-file module
3. **DuckDB** (opt-in) -- SQL execution via `{ engine: 'duckdb' }`, requires `npm install duckdb`

```js
// Force WASM backend (e.g., for testing)
import createTranfi from 'tranfi/wasm'
const tf = await createTranfi()
```

## Architecture

Node, Python, CLI and WASM use the same C11 engine. It processes columnar batches
with typed columns (`bool`, `int64`, `float64`, `string`, `date`, `timestamp`)
and per-cell null bitmaps.

| Need | Node API behavior |
|------|-------------------|
| Stream input | `run({ inputFile })` uses `createReadStream()` and drains output after each push and incremental finish boundary |
| Avoid collecting all output | Use `inputStream`, `toReadable()`, `writeTo()`, `iterChunks()`, or `onOutput` with `collectOutput: false` |
| Read gzip | `.gz` files use `zlib.createGunzip()`; override with `compression: "none"` or `"gzip"` for `inputFile`/`inputStream` |
| Permit a blocking operation | Set `allowBlocking: true` or use a supported `spillDir` path |
| Cap retained key state | Supply caps and check the plan with `memory: "64MB"` |
| Allow plan file reads | Supply explicit host-policy options |

Input streaming still collects the final output by default. Choose a streaming
sink for large outputs; row-local and bounded-state operators stream under the
default strict native memory policy.

### Robust prepared transforms

Numeric normalization accepts `robust` (median centering, IQR scaling) and
`robust_smooth` (the same, followed by `z / sqrt(1 + (z/3)^2)`). Quartiles use
linear interpolation after imputation. A zero IQR uses half the fitted range;
constant training columns map to zero. Positive scales are used as fitted,
including very small scales. Imported plans keep their saved scales.
Exact order statistics obey the existing
allocation and resident-state limits.

Categorical `encode.op: "onehot_binary"` compresses exactly two fitted categories
into one signed column: sorted first +1, second -1. With `impute.op: "none"`
and `unknown: "all_zero"`, missing and unseen values map to zero. Other
cardinalities, or an explicit other-category output, use ordinary one-hot columns.
Signed output fields use role `binary`; their category identifies the +1 value.
The recipe, statistics and output schema survive plan export/import.

### String categories

Declare a schema field with `dtype: "utf8"` and a categorical recipe with label,
one-hot or signed binary encoding. Supply its `data` as a string array.
Mark missing cells with `null` and a cleared bit in the validity bitmap.
Empty strings are valid categories. NUL and invalid Unicode are rejected.

The TFTR plan saves the discovered or fixed dictionary, mode and unknown-value
policy. Older readers that only support discovery for strings reject fixed
UTF-8 plans. Transform limits bound category counts, string bytes, retained
memory and output width.

### CSV identity and JavaScript integer boundaries

Use `codec.csv({ infer: false })` or `csv infer=false` to keep literal fields.
From 0.3.0, a decimal such as `12.5` after 1,500 integer prices widens the
price column to float64. Other conflicts, such as late text in that column,
report the data row and column by default. Use `codec.csv({ typeErrors: 'null' })`
or `csv type_errors=null` to replace ordinary conflicts with nulls.

Integer columns read `-0` as zero. CSV writes floating negative zero as `-0.0`.
An initial sample of only integer tokens containing a value beyond int64
defaults to text. A later decimal conflicts with that type.
A decimal can widen earlier integers to float64 only if every one stays
exact. For example, 9007199254740992 can widen and 9007199254740993
cannot. If the integer prefix contains values outside ±9007199254740991,
later integer tokens must also stay exact. In a decimal-first column
later integers may round. Use `codec.csv({ safeIntegers: true })`
to reject all out-of-safe-range integers in floating columns.
The JSON encoder option below cannot recover digits lost in CSV decoding.

Use `codec.csv({ stringColumns: ['id'] })` or `csv string_columns=id` to preserve IDs like
`001` while inferring prices. `setdiff`, `intersect` and their `-all` variants
also read the matching lookup key as text. To specify the price type
explicitly, use `csv infer=false | cast price=float64 | csv`.
The corresponding Cast step is `ops.cast({ price: 'float64' })`. Invalid targets such as
`f64` fail plan validation under every error policy. A missing source column
fails when the input schema becomes known.

Use `codec.jsonlEncode({ safeIntegers: true })` or `jsonl safe_integers=true`
before JavaScript JSON parsing to encode int64 values outside the safe integer
range as decimal strings. Other numbers and the default JSONL format are unchanged.

### Selected columns and typed batch scanning

```js
import tranfi from 'tranfi' // native first, WASM fallback in Node
import { createReadStream } from 'node:fs'
const file = createReadStream('observations.csv')
const table = await tranfi.readColumns(file, {
  columns: ['x', 'label'],
  stringColumns: ['label'], // preserve labels such as 001
  columnNulls: { x: ['', 'NA'] },
  inferBatches: true, // collected tables reconcile empty/int/float batches
  safeIntegers: true, // reject integer tokens that would lose precision
  maxCells: 2_000_000, // optional additional consumer constraint
  maxBytes: 64 * 1024 * 1024
})
```

In browsers, the same methods are on `await require('tranfi/wasm')()`.
`readColumns` reads bounded chunks and retains only the requested columns, in the
requested order. It returns `{ rows, cols, schema, columns }`. Each schema field
has `id`, `name`, `dtype`; each column has `data` and a packed `validity` bitmap
(one bit per row, 1 = present). Types are `bool` (Uint8Array), `int64` and
`timestamp` (BigInt64Array), `float64` (Float64Array), `date` (Int32Array), and
`utf8` (string/null array), and `null` (an entirely missing column). Dates are days since the epoch; timestamps are
microseconds. Integer conversion for numerical models is the consumer's decision.
Numeric null slots are zeroed; their validity bit determines missingness.

Input can be CSV text, bytes, File/Blob, an async byte stream, or a replayable
`{ size, read(offset, length) }` source. Each read returns a `Uint8Array`
of one to `length` bytes until `size` bytes have been read. Short reads are
allowed. A zero-length response before EOF or an oversized response fails.
Inspection includes the last unterminated record when the byte budget reaches
a known end of input. The reader strips an initial UTF-8 BOM.
The native decoder owns strict CSV parsing and inference. Empty/duplicate headers,
ragged records and late type conflicts fail. Default missing values are empty
fields; `columnNulls` explicitly overrides tokens per column. `stringColumns`
prevents inference from changing lexical labels. Unselected columns are still
syntax-checked but do not impose inferred types on later records. `infer: false`
preserves all fields as strings. `delimiter` defaults to comma.

Defaults: 64 MiB estimated retained-column memory
(including the final concatenation), and 1 MiB per record. These are collection
budgets, not file-size limits or a guarantee about the caller's total heap.
The decoder emits at 1,024 rows or a 1 MiB input-byte target, whichever comes
first. One complete record can cross the byte target. By default an integer
column can widen to float64 once. `scan` callbacks must use each batch's schema.
With `inferBatches: true`, C infers each batch independently. `readColumns`
reconciles null with an observed type and integers with floats, rejecting
incompatible types. Pure int64 columns remain exact BigInt arrays. A mixed
column uses Float64Array. A decimal that would round a preceding integer raises an
error even with independent inference. Set `safeIntegers: true` to check
integer tokens in floating columns as well.
Entirely missing samples remain unknown, not evidence of categorical values.
String storage counts two arrays of references and one set of UTF-16 payloads,
plus per-string overhead. Up to 4,096 distinct strings per column are shared,
with dictionary overhead included; later unseen values are charged individually.
`maxCells` is optional. Errors report rows, selected columns and the estimate. Over-budget input stops early and suggests selecting fewer
columns or filtering/sampling explicitly. No observations are silently sampled.

For bounded streaming consumers, use
`await tranfi.scan(file, options, async batch => { /* consume batch */ })`.
The callback receives the same owned table envelope. Retaining batches is the
caller's responsibility; the scanner retains no full table. `signal` supports
cancellation between chunks/batches, and pipelines are freed on success or error.

The corresponding CSV-plan options include `infer_batches` and `safe_integers`
(both opt-in booleans), `string_columns` (names), `infer_columns`
(names to infer, other columns remain strings), `column_nulls` (name → token
array), and `max_batch_bytes` (positive byte target). They are opt-in and do not
change existing pipeline defaults.

Group aggregation accepts `sum`, `avg` (`mean`), `count`, `min` and `max`. Unknown functions or column names are errors. In the DSL use `group-agg city amount:sum score:avg *:count`; a bare `count` is not an aggregation specification. Output names default to `column_function` in both execution and schema inspection.
