# Tranfi for JavaScript

Use Tranfi to filter, combine and summarize CSV, JSON Lines or text. The
[command-line guide](https://github.com/tranfi/tranfi#readme) and the
[Python guide](https://github.com/tranfi/tranfi/tree/main/py) use the same pipeline language.

- **Get started** · [Install](#install) · [Quick start](#quick-start) · [Build a pipeline](#build-a-pipeline) · [CLI](#cli) · [Shell pipes](#shell-pipes-and-quoted-pipelines)
- **Process files** · [Streaming](#running-pipelines) · [Memory and files](#memory-policy) · [Browsers](#browsers-and-workers)
- **Reuse work** · [Prepared transforms](#prepared-reusable-transforms) · [DuckDB](#duckdb-engine) · [Edit and save pipelines](#edit-and-save-pipelines)
- **API reference** · [Pipelines](#api-reference) · [Codecs](#codecs) · [Operators](#operators) · [Expressions](#expressions) · [Recipes](#recipes) · [Prepared transforms](#prepared-transform-api) · [Tables](#table-api) · [Wasm](#webassembly-api)

## Install

```bash
npm install tranfi
```

Node loads the native addon when available and falls back to WebAssembly.
Use `tranfi/wasm` in a browser. See [Runtime selection](#runtime-selection)
for platform support and build options.

## Quick start

Keep people older than 25. Pass an array of steps to `pipeline`.
`csv()` reads the rows and `csvEncode()` writes the result.
Run this example as a Node.js `.mjs` file.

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

```text
name,age
Alice,30
```

You can also define `over25` with a single string.

<!-- readme-test: js-api -->
```js
const over25 = pipeline('csv | filter "age > 25" | csv')
```

## Build a pipeline

Drop scores below 80. Assign an A to scores of 90 or more and a B to the
rest. Set `limit` to the number of top scores to keep.

```js
import { codec, ops, pipeline } from 'tranfi'

function gradeReport(limit) {
  return pipeline([
    codec.csv(),
    ops.filter('score >= 80'),
    ops.derive({ grade: "if(score >= 90, 'A', 'B')" }),
    ops.topK(limit, 'score'),
    codec.csvEncode()
  ])
}

const students = 'name,score\nCharlie,85\nBob,78\nAlice,95\nDana,82\n'
const report = gradeReport(2)
const result = await report.run({ input: students })
console.log(result.outputText.trimEnd())
```

```text
name,score,grade
Alice,95,A
Charlie,85,B
```

## CLI

Run the local command with `npx tranfi`. A global install puts `tranfi` on
your path. The file examples use a CSV with `name` and `age` columns.

```bash
# Local install
printf 'name,age\nAlice,30\nBob,25\n' | npx tranfi -q 'csv | filter "age > 25" | csv'

# Or install globally
npm i -g tranfi
tranfi -q 'csv | filter "age > 25" | top-k 100 age | csv' < data.csv
tranfi profile < data.csv
tranfi -R  # list recipes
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

```js
import { createReadStream, createWriteStream } from 'node:fs'
import { pipeline } from 'tranfi'

const convert = pipeline('csv | select name,age | jsonl')
const result = await convert.writeTo(createWriteStream('out.jsonl'), {
  inputStream: createReadStream('data.csv')
})
console.log(result.statsText)
```

`writeTo` waits for the destination to drain and closes it by default. Use
`toReadable` for a Node stream, or iterate over buffers with `iterChunks`.

### Combine files

Each file below has the same header. `skip_repeated_header=true` skips a
matching header at the start of each subsequent file. A matching row
inside a file remains data. The `src` column records each row's file path.

```js
import { pipeline } from 'tranfi'

const shards = pipeline('csv skip_repeated_header=true | csv')
const inputFiles = ['part-a.csv', 'part-b.csv']
let bytes = 0
for await (const chunk of shards.iterChunks({ inputFiles, sourceColumn: 'src' })) {
  bytes += chunk.length
}
console.log(bytes)
```

Tranfi finishes the last record of a file even if it lacks a final newline.
Paths ending in `.gz` are decompressed automatically.

```js
import { createReadStream } from 'node:fs'
import { pipeline } from 'tranfi'

const events = pipeline('jsonl | head 10 | jsonl')
const preview = await events.run({ inputFile: 'events.jsonl.gz' })
const streamPreview = await events.run({
  inputStream: createReadStream('events.jsonl.gz'),
  compression: 'gzip'
})
```

### Selected columns and typed batch scanning

For `observations.csv` with numeric `x` and text `label`, collect two columns.
A value of `NA` in `x` is missing and a label of `001` stays a string.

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
console.log(table.rows, table.schema)
```

For inputs larger than the collection budget, use `scan` to consume batches.
See the [table API](#table-api) for types and limits.

## Memory policy

A full sort, an unrestricted pivot, normalization, autocorrelation and
Markdown table output may buffer the entire input. Allow this explicitly
for small files. For keyed operations, a memory budget checks the estimated
state before execution. It does not cap total process memory.

```js
import { pipeline } from 'tranfi'

await pipeline('csv | sort age | csv').run({ inputFile: 'small.csv', allowBlocking: true })
await pipeline('csv | unique city max_keys=10000 | csv').run({
  inputFile: 'data.csv', memory: '64MB'
})
```

For a large sort or keyed operation, set `spillDir` to an existing private
directory. Native execution can spill sorts, capped pivots, deduplication,
grouping, joins and set operations. See [Spilling to disk](https://github.com/tranfi/tranfi#spilling-to-disk)
for the supported modes and required caps. Wasm has no disk spill.

- Use `allowFs: true` for trusted lookup files in joins, sets and `stack`.
- For `validate rules_file=...`, also set `allowRulesFile: true`.
- Use `workspaceRoot` to restrict file paths inside a plan. The caller
  supplies `inputFile`, `inputFiles` and `spillDir` separately.
- With DuckDB, `memory` sets `memory_limit` and `spillDir` sets `temp_directory`.

## Browsers and workers

Import `tranfi/wasm` from a bundler. For a small CSV, pass a string to
`tf.run`. For a `File` or `Blob`, `tf.stream` reads bytes as the consumer
advances. Keep one decoder across chunks so a split UTF-8 character survives.

```js
import createTranfi from 'tranfi/wasm'

const tf = await createTranfi()
const file = new Blob(['name,age\nAlice,30\nBob,15\n'])
const decoder = new TextDecoder()
let output = ''
for await (const { channel, data } of tf.stream('csv | filter "age >= 18" | csv', file.stream())) {
  if (channel === 'output') output += decoder.decode(data, { stream: true })
}
console.log(output + decoder.decode())
```

The example collects a short result for display. For a large result, await
a write to a file or another sink inside the loop.

`tf.stream(plan, chunks, options)` accepts DSL, a `{ steps }` object or a
step array. It yields `Uint8Array` data on four channels, `output`, `errors`,
`stats` and `samples`. Cancellation, exceptions and early exit free the
pipeline. Options include `signal`, `chunkSize` (default 65,536) and the
memory and file options of `run`.

Row snapshots from `tee` and audit channels encode dates/timestamps as ISO
strings and int64 values outside JavaScript's safe integer range as decimal
strings. Redacted and hashed columns still follow their explicit audit policy.

### Use a Web Worker

The main thread supplies the selected `file`, a writable `downloadSink`, an
`updateProgress` callback and an `AbortController` named `abortController`.
Put the server import and call in a separate worker module.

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

The client transfers chunks to the worker and receives output, progress
and errors. Call `client.dispose()` when the application is finished.

## Prepared reusable transforms

Fit a plan when later batches should use the same imputation, scaling or
category mapping. A recipe describes the columns. The analyzer learns from
one or more batches. Finalizing freezes a plan you can save and apply to new
data, including in another binding.

The example fills a missing value with the mean of 1 and 3, then scales
all three values using the population standard deviation. It reloads the
plan and applies it to a new batch. Inputs are `float32`, `float64` or
`utf8` columns.

In Node, this example uses the native addon. For Wasm, replace the first
import with `import createTranfi from 'tranfi/wasm'` and initialize
`const tf = await createTranfi()`.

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
const reference = { rows: 3, columns: [new Float64Array([1, NaN, 3])] }
let analyzer, plan, planBytes
try {
  analyzer = recipe.analyzer(schema)
  analyzer.push(reference)
  plan = analyzer.finalize()
  planBytes = plan.toBytes()
} finally {
  plan?.close()
  analyzer?.close()
  recipe.close()
}

const restored = tf.TransformPlan.fromBytes(planBytes)
let apply
try {
  apply = restored.apply(schema)
  const batch = { rows: 2, columns: [new Float64Array([NaN, 3])] }
  console.log(Array.from(apply.run(batch).data)) // [0, 1.224744871391589]
} finally {
  apply?.close()
  restored.close()
}
```

Tranfi 0.3.0 writes TFTR format 2. Refit plans from earlier versions.
Remove `policyVersion` from older recipes and keep `"version": 1`.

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
one-hot or signed binary encoding. Supply its `data` as a string array.
Mark missing cells with `null` and a cleared bit in the validity bitmap.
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
npm install duckdb
```

```js
import { pipeline } from 'tranfi'

const query = pipeline('csv | filter "age > 25" | sort -age | csv', { engine: 'duckdb' })
const result = await query.run({ input: 'name,age\nAlice,30\nBob,25\n' })
console.log(result.outputText)
```

### SQL transpilation

To run the query on your own connection, bind a relation named `input_data`.
Generating SQL alone requires no database connection.

```js
import { compileToSql } from 'tranfi'

const sql = await compileToSql(
  'csv | filter "col(age) > 25" | sort -age | head 10 | csv',
  { dialect: 'duckdb' }
)
console.log(sql)
```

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

## Edit and save pipelines

Use `parseDsl` to keep individual steps when editing.
Compiling for execution can combine `sort -x | head 2` into `top 2 x`.
Parsing checks syntax without reading the data or checking the input schema.

```js
import { parseDsl, formatDsl } from 'tranfi'
const plan = JSON.parse(await parseDsl('csv | sort -x | head 2 | csv'))
const text = await formatDsl(plan) // also accepts a JSON string
```

Formatting may normalize whitespace and aliases. It fails if the DSL
cannot express a setting or project metadata. Keep the original JSON in
that case.

```js
import { compileDsl, saveRecipe, loadRecipe, codec, ops } from 'tranfi'

// Compile DSL to JSON plan
const json = await compileDsl('csv | filter "col(age) > 25" | sort -age | csv')

// Save / load recipes
await saveRecipe([codec.csv(), ops.head(10), codec.csvEncode()], 'preview.tranfi')
const p = await loadRecipe('preview.tranfi')
const result = await p.run({ inputFile: 'data.csv' })
```

### Load a JSON plan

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

## Runtime selection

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
| WebAssembly (`tranfi/wasm`) | Tested in Node.js and Chromium | Node.js only | Not tested |

```js
import createTranfi from 'tranfi/wasm'
const tf = await createTranfi()
```

## API reference

### Pipelines

Import these functions from `tranfi` in Node. Constructing a `Pipeline` is
synchronous. Running it, compiling a plan and reading recipes are asynchronous.

| Call | Result |
|---|---|
| `pipeline(steps, { engine } = {})` | `Pipeline` from a DSL string, recipe name or array of steps. Use `engine: 'duckdb'` to opt into SQL |
| `new Pipeline(steps, { planJson, engine } = {})` | Direct constructor. Use `loadRecipe` for saved JSON |
| `pipeline.run(options)` | Promise of a `PipelineResult` |
| `pipeline.iterChunks(options)` | Async iterator over main output buffers |
| `pipeline.toReadable(options)` | Node readable stream. Accepts `highWaterMark` |
| `pipeline.writeTo(writable, options)` | Promise of the result with empty main output. Set `end: false` to keep the stream open |
| `expr(text)` | Expression text for a builder |
| `param(name, defaultValue)` | Parameter reference object. The runner does not substitute parameters |
| `io.read.file(path)`, `io.write.stdout()` | Build I/O plan nodes. Pass the actual source and sink to the runner |

#### Run options

| Option | Meaning |
|---|---|
| `input`, `inputFile`, `inputFiles`, `inputStream` | Supply one string or byte buffer, file path, list of paths or byte stream |
| `sourceColumn` | Add the source path for file input |
| `chunkSize: 65536` | Size in bytes for chunked input |
| `compression: 'auto'` | Detect `.gz` by path. Use `'gzip'` for compressed streams or `'none'` to disable detection |
| `onOutput`, `collectOutput: true` | `run` awaits the callback for each output buffer. Set `collectOutput: false` to avoid keeping a second copy |
| `allowBlocking: false`, `memory`, `spillDir` | [Memory policy](#memory-policy) and native temporary directory |
| `allowFs`, `allowRulesFile: false`, `workspaceRoot` | Permissions for files referenced by the plan. `allowFs` defaults to whether a spill directory was supplied |
| `hostedAuditDefaults: false` | In `run`, set to true to omit row payloads by default for supported audit steps |

The iterator and stream methods use the input and policy options. DuckDB
accepts one `input` or `inputFile` and collects the result.

#### Side channels

`PipelineResult` has four buffers. `output` holds the encoded result,
`errors` holds diagnostics and quarantined records, `stats` holds JSON Lines
with run and step statistics, and `samples` receives snapshots from `tee`.
`outputText` and `statsText` decode UTF-8. `toString()` summarizes byte counts.

#### Plans and recipes

| Call | Resolved value |
|---|---|
| `parseDsl(text)` | JSON text preserving the original steps |
| `formatDsl(plan)` | DSL text from plan JSON or an object |
| `compileDsl(text)` | Optimized JSON plan |
| `inferSchema(plan, columns)` | Parsed schema report for a plan and optional input columns |
| `compileToSql(text, { dialect: 'duckdb' })` | SQL against `input_data` |
| `loadRecipe(source)` | `Pipeline` from a path, JSON string or object with `steps` |
| `saveRecipe(steps, path)` | Write a JSON plan to disk |
| `recipes()` | Array of `{ name, dsl, description }` records |

### Codecs

Start with a decoder and end with an encoder. The input and output formats
can differ.

| Format | Decoder | Encoder |
|---|---|---|
| CSV | `codec.csv(options)` or `codec.csvDecode(options)` | `codec.csvEncode({ delimiter })` |
| JSON Lines | `codec.jsonl(options)` or `codec.jsonlDecode(options)` | `codec.jsonlEncode({ safeIntegers })` |
| Text, one `_line` column | `codec.text(options)` or `codec.textDecode(options)` | `codec.textEncode()` |
| Markdown table | Output only | `codec.tableEncode({ maxWidth, maxRows })` |

All decoders accept `batchSize` (1,024), `maxRecordBytes` (64 MiB) and
`maxErrorBytes` (4,096). CSV and JSONL also accept `maxColumns`. CSV infers
types and reads a header by default. `na` is an alias for `nulls`. JSONL
accepts `onError` and `strictSchema`. Table output defaults to `maxWidth: 40`
and `maxRows: 0` (all rows).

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

```js
import { pipeline, codec, ops } from 'tranfi'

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

#### CSV identity and JavaScript integer boundaries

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
The corresponding `cast` step is `ops.cast({ price: 'float64' })`. Invalid targets such as
`f64` fail plan validation under every error policy. A missing source column
fails when the input schema becomes known.

Use `codec.jsonlEncode({ safeIntegers: true })` or `jsonl safe_integers=true`
before JavaScript JSON parsing to encode int64 values outside the safe integer
range as decimal strings. Other numbers and the default JSONL format are unchanged.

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

Each `ops` call builds a step for `pipeline`. Brackets indicate optional
arguments. Pass the options in the last column as a single object, for
example `ops.sample(20, { seed: 7 })`. Use `undefined` for an omitted
positional argument before options, as in `ops.stats(undefined, { exactLimit: 10000 })`.

Where the table lists *audit fields*, you can control row inclusion,
column selection, redaction, hashing and payload limits with
`auditIncludeRow`, `auditColumns`, `auditRedact`, `auditHashColumns`, `auditMaxBytes`, `auditMaxCellBytes`.

#### Row filtering

| Call | Effect | Options |
|---|---|---|
| `ops.filter(expression, [options])` | Keep rows that satisfy the expression | `audit: false`, `auditLimit`, *audit fields* |
| `ops.grep(pattern, [options])` | Match a substring or regular expression | `invert: false`, `column: '_line'`, `regex: false` |
| `ops.head(n)` | Take the first n rows | — |
| `ops.tail(n)` | Keep the last n rows | — |
| `ops.skip(n)` | Drop the first n rows | — |
| `ops.sample(n, [options])` | Reservoir sample with a fixed seed or `'random'` | `seed: 0` |

#### Sorting and deduplication

| Call | Effect | Options |
|---|---|---|
| `ops.sort(columns)` | Sort by one or more columns. Prefix a name with `-` for descending order | — |
| `ops.top(n, column, desc = true)` | Rank on a single column | — |
| `ops.topK(n, column)` | Take the n largest values | — |
| `ops.bottomK(n, column)` | Take the n smallest values | — |
| `ops.sliceHead(n)` | Alias for `head` | — |
| `ops.sliceTail(n)` | Alias for `tail` | — |
| `ops.sliceMin(column, n = 1, [options])` | Take the n smallest values | `withTies: false` |
| `ops.sliceMax(column, n = 1, [options])` | Take the n largest values | `withTies: false` |
| `ops.unique([columns], [options])` | Keep the first row for each key | `maxKeys`, `maxStateBytes`, `sorted: false`, `mode`, `approx: false`, `bloomBytes`, `bloomHashes` |
| `ops.dedup([columns], [options])` | Alias for `unique` | `maxKeys`, `maxStateBytes`, `sorted: false`, `mode`, `approx: false`, `bloomBytes`, `bloomHashes` |

Ranking keeps input order for ties and returns at most n rows. `withTies: true` is unsupported.
`sorted` on deduplication or grouping assumes equal keys are consecutive.

#### Column operations

| Call | Effect | Options |
|---|---|---|
| `ops.select(columns)` | Keep columns in the requested order | — |
| `ops.reorder(columns)` | Alias for `select` | — |
| `ops.relocate(columns, [options])` | Move columns before or after another column | `before`, `after` |
| `ops.rename(mapping)` | Map existing names to new names | — |
| `ops.derive(columns)` | Map output names to expressions | — |
| `ops.across(columns, [options])` | Apply functions to selected columns | `functions`, `fn`, `names`, `replace` |
| `ops.sourceName([options])` | Append the current source path or name | `result: '_source'`, `defaultValue: ''` |
| `ops.cast(mapping, [options])` | Map column names to target types | `onError`, `audit: false`, `auditLimit`, *audit fields* |
| `ops.trim([columns])` | Strip surrounding whitespace | — |
| `ops.fillNull(mapping, [options])` | Supply a replacement per column | `audit: false`, `auditLimit`, *audit fields* |
| `ops.fillDown([columns])` | Carry the last non-null value forward | — |
| `ops.clip(column, [options])` | Clamp values to a range | `min`, `max` |
| `ops.replace(column, pattern, replacement, [options])` | Replace literal or regex matches | `regex: false`, `audit: false`, `auditLimit`, *audit fields* |
| `ops.hash([columns])` | Append a DJB2 row hash in `_hash` | — |

`select`, `relocate` and `across` accept exact names, ranges (`id:score`),
`starts_with(score_)`, `ends_with(_id)`, `contains(temp)`, `matches(^score_)`,
`where(numeric)`, strict `all_of(score,name)` and lenient `any_of(optional,score)`.
Exclude with `!name` or `-name`, or combine selectors, for example
`starts_with(score_)&!ends_with(raw)`. Names are case-sensitive. Helpers
ignore case. Ranges follow input order and can be reversed.

`ops.across(['starts_with(score_)'], { fn: 'round' })` replaces selected numeric columns per row. `ops.across(['name'], { functions: ['lower'], replace: false, names: '{col}_{fn}' })` appends templated columns.

`replace` changes string cells and leaves nulls and non-string cells unchanged.
A missing target column is an error when its input schema is known. Regex mode
uses POSIX extended expressions: `^` refers to the start of the original cell,
so replacing `^1` with `a` turns `111` into `a11`. An empty replacement deletes matches.
Regex matching treats UTF-8 characters as units, including `.` and empty matches.
Native builds need an installed UTF-8 character locale; WASM includes one.

For example, replacing `^|$` with `!` wraps `abc` as `!abc!`.

#### Aggregation

| Call | Effect | Options |
|---|---|---|
| `ops.stats([statsList], [options])` | Compute selected statistics per column | `exactLimit` |
| `ops.scan([statsList], [options])` | Profile columns with histogram and distinct count estimates | `exactLimit` |
| `ops.frequency([columns], [options])` | Count rows by value or key | `maxValues`, `maxStateBytes`, `mode`, `approx`, `overflow`, `other`, `audit: false`, `auditLimit`, *audit fields* |
| `ops.groupAgg(groupBy, aggs, [options])` | Compute named aggregates for each group | `maxGroups`, `maxStateBytes`, `sorted: false` |

`stats` and `scan` accept `count`, `missing`, `complete_rate`, `min`, `max`,
`sum`, `avg`, `stddev`, `var`, `skewness`, `kurtosis`, `median`, `p25`,
`p75`, `distinct`, `hist` and `sample`.

By default `stats` and `scan` compute exact quartiles through 256 numeric
values, then compact sorted groups into weighted samples. Estimates can
depend on row order. Use `ops.stats(['median'], { exactLimit: 10000 })`
for exact binary64 ranks with linear interpolation. A column exceeding the
limit fails the operation. Nulls do not count toward the limit.

For grouped data, use `sum`, `avg` (`mean`), `count`, `min` or `max`.
`count` on `*` counts rows. On a column it counts non-null values.
The default output name is `column_function`. In the DSL, write
`group-agg city price:sum price:avg *:count`.

```js
import { ops } from 'tranfi'
ops.groupAgg(['city'], [
  { column: 'price', func: 'sum', name: 'total' },
  { column: 'price', func: 'avg', name: 'avg_price' },
  { column: '*', func: 'count', name: 'rows' },
])
```

#### Joins and set operations

| Call | Effect | Options |
|---|---|---|
| `ops.join(file, on, [options])` | Attach matching lookup columns using an inner or left join | `how: 'inner'`, `maxLookupRows`, `maxLookupKeys`, `maxLookupBytes`, `maxStateBytes`, `maxMatchesPerRow`, `maxOutputRows`, `sorted: false` |
| `ops.semiJoin(file, on, [options])` | Keep left rows with a match | `maxLookupRows`, `maxLookupKeys`, `maxLookupBytes`, `maxStateBytes`, `maxOutputRows`, `sorted: false` |
| `ops.antiJoin(file, on, [options])` | Keep left rows without a match | `maxLookupRows`, `maxLookupKeys`, `maxLookupBytes`, `maxStateBytes`, `maxOutputRows`, `sorted: false` |
| `ops.intersect(file, [options])` | Keep one left row per shared key | `columns`, `maxLookupRows`, `maxLookupKeys`, `maxLookupBytes`, `maxOutputKeys`, `maxStateBytes`, `sorted: false` |
| `ops.setdiff(file, [options])` | Keep one left row per key absent from the lookup | `columns`, `maxLookupRows`, `maxLookupKeys`, `maxLookupBytes`, `maxOutputKeys`, `maxStateBytes`, `sorted: false` |
| `ops.intersectAll(file, [options])` | Keep the smaller of the two counts per key | `columns`, `maxLookupRows`, `maxLookupKeys`, `maxLookupBytes`, `maxStateBytes`, `sorted: false` |
| `ops.setdiffAll(file, [options])` | Subtract matching occurrences, down to zero | `columns`, `maxLookupRows`, `maxLookupKeys`, `maxLookupBytes`, `maxStateBytes`, `sorted: false` |
| `ops.union(file, [options])` | Append and deduplicate | `columns`, `maxLookupRows`, `maxLookupBytes`, `maxOutputKeys`, `maxStateBytes`, `sorted: false` |
| `ops.unionAll(file, [options])` | Append all rows, including duplicates | `maxLookupRows`, `maxLookupBytes` |
| `ops.stack(file, [options])` | Append a file with an optional source tag | `tag`, `tagValue` |

Use `allowFs: true` for a trusted lookup file. For set operations, omitting
`columns` compares all columns. If IDs can contain leading zeros, read the
left key as text. `intersect`, `setdiff` and the two variants that count
duplicates then read the corresponding lookup key as text too.

#### Validation and side channels

| Call | Effect | Options |
|---|---|---|
| `ops.validate([expression], [options])` | Append `_valid` and optionally check failure limits | `audit: false`, `auditLimit`, `maxFailures`, `maxFailureRate`, `warnFailureRate`, `name`, `message`, `rules`, `rulesFile`, *audit fields* |
| `ops.assert([expression], [options])` | Enforce a row condition or an aggregate constraint | `action: 'fail'`, `name: 'assert'`, `message: ''`, `result: '_assert'`, `audit: false`, `auditLimit`, `aggregate`, `op`, `value`, `column`, `tolerance`, `rel`, *audit fields* |
| `ops.quarantine(expression, [options])` | Send matching rows to `errors` and remove them from the main output | `name`, `message`, *audit fields* |
| `ops.schema([options])` | Check types, nulls, ranges, patterns and allowed values | `baseline`, `columns`, `required`, `nonNull`, `nullable`, `values`, `min`, `max`, `regex`, `mode: 'fail'`, `name: 'schema'`, `message: ''`, `result: '_schema'`, `audit: false`, `auditLimit`, `maxRegexPatternBytes`, `maxRegexCellBytes`, `allowExtraColumns`, `requireValuesSeen`, *audit fields* |
| `ops.schemaInfer([options])` | Report types and nullability for up to 10,000 rows by default | `rows` |
| `ops.tee([options])` | Copy selected rows to a side channel as JSON Lines | `expr`, `channel: 'samples'`, `columns`, `limit: 1000`, `every: 1`, `name: 'tee'`, `includeRow: true`, *audit fields* |

#### Sequential and window operations

| Call | Effect | Options |
|---|---|---|
| `ops.step(column, func, [resultOrOptions])` | Compute a running sum, average, minimum, maximum or lag | — |
| `ops.window(column, size, func, [resultOrOptions])` | Apply a function over a fixed window | — |
| `ops.rollingSum(column, size, [options])` | Sum a sliding window | `result`, `missing`, `onTypeError` |
| `ops.rollingMean(column, size, [options])` | Average a sliding window | `result`, `missing`, `onTypeError` |
| `ops.rollingMin(column, size, [options])` | Minimum in a sliding window | `result`, `missing`, `onTypeError` |
| `ops.rollingMax(column, size, [options])` | Maximum in a sliding window | `result`, `missing`, `onTypeError` |
| `ops.rollingAny(column, size, [options])` | Test whether any value is true | `result`, `nulls: 'ignore'` |
| `ops.rollingAll(column, size, [options])` | Test whether all values are true | `result`, `nulls: 'ignore'` |
| `ops.lead(column, [options])` | Read a later row | `offset: 1`, `result` |
| `ops.lag(column, [options])` | Read an earlier row | `offset: 1`, `result` |
| `ops.shift(column, [options])` | Choose lag or lead by type | `offset: 1`, `result`, `type: 'lag'` |
| `ops.rowid([columns], [options])` | Number rows globally or within each key | `result`, `sorted: false`, `maxKeys`, `maxStateBytes` |
| `ops.rleid(columns, [options])` | Number consecutive runs of the same key | `result` |

Running functions include `running-sum`, `running-avg`, `running-min`,
`running-max` and `lag`. For `step` and `window` the last argument can be a result name or an object with `result`, `missing` and `onTypeError`.

#### Numeric and categorical data

| Call | Effect | Options |
|---|---|---|
| `ops.bin(column, boundaries, [options])` | Assign intervals by boundary values | `missing`, `onTypeError` |
| `ops.normalize(columns, [options])` | Scale by min-max or z-score over the input | `method: 'minmax'`, `audit: false`, `auditLimit`, `missing`, `onTypeError`, *audit fields* |
| `ops.onehot(column, [options])` | Create indicator columns | `drop: false`, `categories`, `maxCategories`, `unknown`, `maxStateBytes` |
| `ops.labelEncode(column, [options])` | Map categories to integers | `result`, `categories`, `maxCategories`, `unknown`, `maxStateBytes` |
| `ops.interpolate(column, [options])` | Fill gaps using neighboring values | `method: 'linear'`, `missing`, `onTypeError` |
| `ops.ewma(column, alpha, [options])` | Compute an exponentially weighted moving average | `result`, `missing`, `onTypeError` |
| `ops.anomaly(column, [options])` | Flag anomalies by streaming z-score | `threshold: 3.0`, `result`, `missing`, `onTypeError` |
| `ops.acf(column, [options])` | Compute an autocorrelation table | `lags: 20`, `missing`, `onTypeError` |

A full normalization, interpolation or autocorrelation needs permission
to buffer input. For `onehot`, supply `categories` when later batches might
introduce new values. The CSV encoder rejects a change in output columns.

#### Reshape

| Call | Effect | Options |
|---|---|---|
| `ops.explode(column, [delimiter], [options])` | Split a field into rows | `maxTokensPerRow`, `maxOutputRowsPerInputRow`, `maxOutputRowsPerBatch`, `maxTokenBytes` |
| `ops.split(column, names, [delimiter])` | Split a field into named columns | — |
| `ops.unpivot(columns, [options])` | Turn selected columns into name and value rows | `maxOutputRowsPerInputRow`, `maxOutputRowsPerBatch` |
| `ops.pivot(nameColumn, valueColumn, [options])` | Turn categories into columns | `agg`, `categories`, `maxCategories`, `sorted: false` |

#### Date and time

| Call | Effect | Options |
|---|---|---|
| `ops.datetime(column, [extract], [options])` | Extract date or time parts | `extract`, `missing`, `onTypeError` |
| `ops.dateTrunc(column, trunc, [options])` | Truncate to year, month, day, hour, minute or second | `result`, `missing`, `onTypeError`, `on_type_error` |

#### JSON

| Call | Effect | Options |
|---|---|---|
| `ops.jsonExtract(path, result, [options])` | Read a JSON Pointer or simple JSONPath into a column | `column: '_line'`, `type: 'string'` |
| `ops.jsonFilter(path, [options])` | Test a path or compare its value | `op: 'exists'`, `value`, `column: '_line'`, `type: 'auto'` |
| `ops.jsonSchema(schema, [options])` | Check JSON text against the supported JSON Schema subset | `column: '_line'`, `mode: 'annotate'`, `result: '_valid'`, `audit: false`, `auditLimit`, *audit fields* |
| `ops.jsonFlatten(fields, [options])` | Append one column per declared path | `column: '_line'` |
| `ops.flatten()` | Pass rows through unchanged. Use `jsonFlatten` for nested fields | — |

### Expressions

Used in `filter`, `derive`, `validate`, and `assert`. Reference columns with `col('name')`.

```js
import { ops, expr } from 'tranfi'

ops.filter(expr("col('age') > 25 and contains(col('name'), 'A')"))
ops.derive({
  full:  expr("concat(col('first'), ' ', col('last'))"),
  grade: expr("if(col('score')>=90, 'A', if(col('score')>=80, 'B', 'C'))"),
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

```js
import { ops, expr } from 'tranfi'

ops.derive({
  year: expr("year(col('date'))"),
  monthStart: expr("date_trunc(col('date'), 'month')"),
})
```

### Recipes

Pass a built-in name to `pipeline`. The `look` recipe requires blocking permission.

```js
import { pipeline } from 'tranfi'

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

```js
import { recipes } from 'tranfi'

for (const r of await recipes()) {
  console.log(`${r.name.padEnd(15)} ${r.description}`)
}
```

### Prepared transform API

The [fitting example](#prepared-reusable-transforms) shows the shape of the
recipe, input schema and table. The classes are synchronous. Each handle
supports `close()` and `dispose()`. Close it in a `finally` block.

| Call | Result |
|---|---|
| `hasNativePreparedTransforms()` | Whether the Node addon provides these classes |
| `safeTransformLimits(overrides = {})` | Default limits with the supplied overrides |
| `TransformRecipe.fromJSON(recipe, options)` | Recipe handle from a recipe object |
| `recipe.sha256(schema, options)` | Fingerprint of the recipe and input schema |
| `recipe.analyzer(schema, options)` | `TransformAnalyzer` for reference batches |
| `analyzer.push(table)` | Update learned statistics |
| `analyzer.finalize()` | Fitted `TransformPlan` |
| `plan.toBytes(options)`, `TransformPlan.fromBytes(bytes, options)` | Export or import TFTR bytes |
| `plan.schemaJSON(which, options)` | Input or output schema as JSON bytes. `which` defaults to `'output'` |
| `plan.recipeSha256(options)` | Fitted recipe and input schema fingerprint |
| `plan.apply(schema, options)` | `TransformApply` for compatible batches |
| `apply.run(table)`, `apply.runCSR(table)` | Dense or sparse float64 result |

Pass `limits` to bound resources. For `analyzer`,
`fromBytes` and `apply`, Node also accepts `cancelFlag` and Wasm accepts
`cancelToken`. Prepared operations report a numeric `TranfiTransformError.code`.

### Table API

These methods are asynchronous in both Node and `tranfi/wasm`. They take CSV
input directly. `ops.scan` and `ops.sample` build steps in a pipeline.

| Call | Result |
|---|---|
| `sample(input, options)` | `{ file, rows, bytes, sampled }`. The file is a CSV Blob. Defaults to 1,000 rows and 1 MiB |
| `describe(input, options)` | Sampled schema with counts and a `sampled` flag |
| `scan(input, options, onBatch)` | Await the callback for each typed batch and return `{ rows }` |
| `readColumns(input, options)` | Collect selected columns into one table |

`sample` and `describe` accept `maxRows`, `maxBytes`, `delimiter` and `header`.
`describe` also accepts `nulls`. The lower-level `tranfi/table` entry exports
`sampleCSV`, `describe`, `scan` and `readColumns` with an initialized runtime
as the first argument, plus the async iterator `chunks(input, maxBytes)`.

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
The C decoder owns strict CSV parsing and inference. Empty/duplicate headers,
ragged records and late type conflicts fail. Default missing values are empty
fields. `columnNulls` explicitly overrides tokens per column. `stringColumns`
prevents inference from changing lexical labels. Unselected columns are still
syntax-checked but do not impose inferred types on later records. `infer: false`
preserves all fields as strings. `delimiter` defaults to comma.

`readColumns` defaults to 64 MiB of estimated retained-column memory
(including the final concatenation), and 1 MiB per record (`maxRecordBytes`). These are collection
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

### WebAssembly API

`import createTranfi from 'tranfi/wasm'` and call `await createTranfi()`
once. The initialized module exposes the prepared classes above, `version()`
and the following methods. The pipeline and compiler calls below are
synchronous except for `stream` and `runDuckDB`.

| Call | Purpose |
|---|---|
| `run(dsl, data, options)` | Run on a string or byte array. Use `onOutput` and `collectOutput: false` to stream the result |
| `iterChunks(dsl, data, options)` | Iterate over encoded chunks |
| `stream(plan, input, options)` | Async iterator over `{ channel, data }` chunks from a byte stream |
| `runDuckDB(db, dsl, data)` | Run CSV through an initialized DuckDB-Wasm instance |
| `parseDsl(text)`, `formatDsl(plan)`, `compileDsl(text)`, `compileToSql(text, options)` | Parse, format or compile a pipeline |
| `inferSchema(plan, columns)`, `prepareNativePlan(planJson, options)` | Inspect schema or apply execution limits to a compiled plan |
| `recipes()`, `recipeCount()`, `recipeName(index)`, `recipeDsl(index)`, `recipeDescription(index)`, `recipeFindDsl(name)` | List or look up built-in recipes |
| `createTransformCancelToken(options)` | Create a `TransformCancelToken`. Call `request()`, inspect `requested` and release with `close()` |

#### Low-level pipeline handles

| Call | Purpose |
|---|---|
| `createPipeline(planJson, options)` | Allocate a pipeline from JSON |
| `setSourceName(handle, name)`, `flushInput(handle)` | Set a source name or finish a file before the next input |
| `push(handle, data)` | Supply input bytes |
| `finish(handle)`, `finishStep(handle)` | Flush all output, or advance one boundary and return true when done |
| `pull(handle, channel)`, `pullChunk(handle, channel, bufSize)` | Drain available bytes or read up to `bufSize` bytes (default 65,536) |
| `pushBatches(handle, bytes)`, `finishBatches(handle)` | Read typed batches during input or finalization |
| `free(handle)` | Release the handle, including on failure |

Drain channels after each push and after finishing. Channel numbers are
0 for output, 1 for errors, 2 for stats and 3 for samples.

#### Worker API

Import `createWorkerClient(workerOrUrl, options)` and `runWorkerServer(endpoint)`
from `tranfi/wasm/worker`. The server uses the worker's message port by default.
Client options include `workerOptions`, `workerFactory` and `terminateOnDispose`.

| Client call | Purpose |
|---|---|
| `run(dsl, data, options)`, `runChunks(dsl, chunks, options)`, `runFile(dsl, file, options)` | Process bytes, an iterable of chunks or a file. Options include `chunkSize`, `signal`, `onProgress`, `onOutput` and `collectOutput` |
| `analyzeTransform(recipe, schema, tables, options)` | Fit one or more batches and return plan bytes |
| `applyTransform(planBytes, schema, table, options)` | Apply a fitted plan. Set `output: 'csr'` for sparse output |
| `cancelAll()`, `dispose()` | Cancel outstanding work or close the client and release its worker if owned |
