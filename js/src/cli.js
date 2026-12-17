#!/usr/bin/env node

/**
 * cli.js — Tranfi CLI for Node.js.
 *
 * Usage:
 *   tranfi 'csv | filter "age > 25" | csv'  < in.csv
 *   tranfi -f pipeline.tf < in.csv > out.csv
 *   tranfi profile < data.csv
 */

const { Pipeline, getBackend, fileInputStream, fileSourceName, normalizeSqlDialect, recipes } = require('./pipeline.js')
const { readFileSync, writeFileSync, openSync, closeSync, statSync, fstatSync, ftruncateSync, constants } = require('fs')
const { inputPaths } = require('./host_paths.js')
const { version } = require('../package.json')

function usage() {
  process.stderr.write(`Usage: tranfi [OPTIONS] PIPELINE
       tranfi [OPTIONS] -f FILE

Streaming ETL with a pipe-style DSL.

Examples:
  tranfi 'csv | csv'                           # passthrough
  tranfi 'csv | filter "age > 25" | csv'       # filter rows
  tranfi 'csv | select name,age | csv'         # select columns
  tranfi -i data.csv head 10                   # infer format and take 10 rows
  tranfi view 5 vertical width=72              # display up to 5 rows and exit
  tranfi 'csv | top-k 10 age | csv'            # bounded top rows by column
  tranfi 'csv | stats | jsonl'                 # aggregate stats
  tranfi profile                               # built-in recipe

Options:
  --from FORMAT, --to FORMAT  Input/output: csv, tsv, jsonl, text (table output only)
  -f, --file FILE   Read pipeline from file
  -i, --input FILE   Read input from file instead of stdin
  -o, --output FILE   Write output to file instead of stdout
  -j, --json        Compile only, output JSON plan
  --target native|json|sql  Execute or compile a pipeline
  --dialect NAME           SQL dialect (duckdb)
  --allow-blocking         Permit full-input operations on known-small data
  --fail-on-blocking       Reject blocking operations (default)
  --memory SIZE            Native memory policy, e.g. max:64MB
  --spill-dir DIR          Existing private spill directory
  --stats-json FILE        Write stats NDJSON; - means stderr
  -q, --quiet        Quiet mode (suppress stats)
  -v        Show version
  -R        List built-in recipes
  -h        Show this help
`)
}

async function main() {
  const argv = process.argv.slice(2)

  if (argv[0] === 'serve') {
    throw new Error('The dashboard is now StatSim Transform. Use JSEE to serve its schema; Tranfi provides the processing CLI and library.')
  }

  let pipelineFile = null
  let words = []
  let from, to
  let inputFile = null
  let outputFile = null
  let jsonMode = false
  let quiet = false
  let allowBlocking = false
  let failOnBlocking = false
  let memory, spillDir, statsFile
  let target = 'native'
  let dialect = 'duckdb'
  function valueAt(i, inline, flag) {
    const value = inline === undefined ? argv[i + 1] : inline
    if (!value || value.startsWith('--')) throw new Error(`${flag} requires a value`)
    return value
  }

  const valueFlags = ['-f', '--file', '-i', '--input', '-o', '--output', '--memory', '--spill-dir', '--stats-json', '--target', '--dialect', '--from', '--to']
  const globalFlags = new Set([...valueFlags, '-h', '--help', '-v', '--version',
    '-R', '--recipes', '-j', '--json', '-q', '--quiet', '--allow-blocking', '--fail-on-blocking'])

  // Parse args
  for (let i = 0; i < argv.length; i++) {
    const [arg, ...assigned] = argv[i].split('=')
    const inline = assigned.length ? assigned.join('=') : undefined
    if (assigned.length && !valueFlags.includes(arg) && globalFlags.has(arg)) {
      throw new Error(`${arg} does not take a value`)
    }
    if (arg === '--') { words.push(...argv.slice(i + 1)); break }
    if (arg === '-h' || arg === '--help') { usage(); process.exit(0) }
    else if (arg === '-v' || arg === '--version') {
      process.stdout.write(`tranfi ${version}\n`)
      process.exit(0)
    }
    else if (arg === '-R' || arg === '--recipes') {
      const list = await recipes()
      process.stdout.write(`Built-in recipes (${list.length}):\n\n`)
      for (const r of list) {
        process.stdout.write(`  ${r.name.padEnd(12)} ${r.description}\n`)
        process.stdout.write(`  ${''.padEnd(12)} ${r.dsl}\n\n`)
      }
      process.exit(0)
    }
    else if (arg === '-j' || arg === '--json') jsonMode = true
    else if (arg === '-q' || arg === '--quiet') quiet = true
    else if (arg === '--allow-blocking') allowBlocking = true
    else if (arg === '--fail-on-blocking') failOnBlocking = true
    else if (valueFlags.includes(arg)) {
      const value = valueAt(i, inline, arg)
      if (inline === undefined) i++
      if (arg === '-f' || arg === '--file') pipelineFile = value
      else if (arg === '-i' || arg === '--input') inputFile = value
      else if (arg === '-o' || arg === '--output') outputFile = value
      else if (arg === '--memory') memory = value
      else if (arg === '--spill-dir') spillDir = value
      else if (arg === '--stats-json') statsFile = value
      else if (arg === '--target') target = value
      else if (arg === '--dialect') dialect = value
      else if (arg === '--from') from = value
      else if (arg === '--to') to = value
    }
    else if (!argv[i].startsWith('-')) {
      if (words.length) throw new Error('unexpected extra pipeline argument')
      words.push(argv[i])
      const next = argv[i + 1]
      if (next && globalFlags.has(next.split('=')[0]) && (/\s|[|{]/.test(argv[i]) ||
          (await recipes()).some(recipe => recipe.name === argv[i].toLowerCase()))) continue
      words.push(...argv.slice(i + 1))
      break
    }
    else {
      process.stderr.write(`error: unknown option '${arg}'\n`)
      process.exit(1)
    }
  }

  if (allowBlocking && failOnBlocking) throw new Error('--allow-blocking conflicts with --fail-on-blocking')
  if (!['native', 'json', 'sql'].includes(target)) throw new Error('unknown --target; expected native, json or sql')

  if (pipelineFile) {
    if (words.length) throw new Error('use either -f or a pipeline argument')
    words = [readFileSync(pipelineFile, 'utf-8')]
  }
  if (!(words.length || inputFile || outputFile || from || to)) {
    usage()
    throw new Error('no pipeline specified')
  }
  const compileOnly = jsonMode || target !== 'native'
  const request = { argv: words, from, to, input: inputFile, output: outputFile, target,
    terminal_width: compileOnly || outputFile ? undefined : process.stdout.columns,
    detected: compileOnly ? 'csv' : undefined }
  if (target === 'sql') normalizeSqlDialect(dialect)
  const backend = await getBackend()
  const resolvePlan = () => backend.cliPlan(JSON.stringify(request))
  let plan = resolvePlan()
  if (compileOnly) {
    process.stdout.write(plan + '\n')
    return
  }

  const options = { allowBlocking, memory, spillDir, allowFs: true, allowRulesFile: true }
  let iterator
  try {
    if (plan === 'null') {
      const limit = 64 * 1024
      const source = inputFile ? fileInputStream(inputFile, limit) : process.stdin
      iterator = source[Symbol.asyncIterator]()
      const sampled = await sniffInput(backend, iterator, limit)
      request.detected = sampled.format
      plan = resolvePlan()
      options.inputStream = sampled.replay
      if (inputFile) options.inputStream[fileSourceName] = inputFile
    } else if (inputFile) {
      options.inputFile = inputFile
    } else {
      options.inputStream = process.stdin
    }

    await runPlan(plan, options, { inputFile, pipelineFile, outputFile, statsFile, quiet })
  } finally {
    if (iterator) await iterator.return()
  }
}

async function sniffInput(backend, iterator, limit) {
  let sample = Buffer.alloc(limit)
  let size = 0
  let remainder
  let format
  while (!format) {
    const { value, done } = await iterator.next()
    if (!done) {
      const n = Math.min(value.length, limit - size)
      value.copy(sample, size, 0, n)
      size += n
      if (n < value.length) remainder = value.subarray(n)
      if (size < limit && !value.includes(10) && !value.includes(13)) continue
    }
    format = backend.cliSniff(sample.subarray(0, size), done || size === limit)
  }
  async function *replay() {
    if (size) yield sample.subarray(0, size)
    sample = null
    if (remainder) yield remainder
    yield * iterator
  }
  return { format, replay: replay() }
}

async function runPlan(plan, options, { inputFile, pipelineFile, outputFile, statsFile, quiet }) {
  const p = new Pipeline(null, { planJson: plan })
  const fileStats = path => statSync(path, { bigint: true })
  const descriptorStats = fd => fstatSync(fd, { bigint: true })
  const sources = [inputFile ? fileStats(inputFile) : descriptorStats(0)]
  if (pipelineFile) sources.push(fileStats(pipelineFile))
  for (const path of inputPaths(JSON.parse(plan).steps)) sources.push(fileStats(path))
  const opened = []
  function destination(path, fallback) {
    const fd = path ? openSync(path, constants.O_WRONLY | constants.O_CREAT) : fallback
    if (path) opened.push(fd)
    const info = descriptorStats(fd)
    if (info.isFile()) {
      if (sources.some(s => s.dev === info.dev && s.ino === info.ino)) {
        throw new Error('CLI output and another stream refer to the same file')
      }
      sources.push(info)
    }
    return fd
  }

  let output, stats
  let prepared = false
  function openDestinations() {
    output = destination(outputFile, 1)
    if (statsFile) stats = destination(statsFile === '-' ? null : statsFile, 2)
  }
  function prepare() {
    if (prepared) return
    if (output === undefined) openDestinations()
    // Both names now resolve even if one of them previously did not exist.
    for (const fd of opened) {
      if (descriptorStats(fd).isFile()) ftruncateSync(fd, 0)
    }
    prepared = true
  }

  try {
    // Streaming stdout cannot be recalled after discovering a stats collision.
    if (!outputFile) openDestinations()
    const result = outputFile
      ? await p.run({
        ...options,
        collectOutput: false,
        onOutput(chunk) {
          prepare()
          writeFileSync(output, chunk)
        }
      })
      : await p.writeTo(process.stdout, { ...options, end: false })
    prepare()
    if (result.errors.length > 0) process.stderr.write(result.errors)
    if (statsFile && statsFile !== '-') writeFileSync(stats, result.stats)
    else if ((statsFile || !quiet) && result.stats.length > 0) process.stderr.write(result.stats)
  } finally {
    for (const fd of opened) closeSync(fd)
  }
}

main().catch(err => {
  process.stderr.write(`error: ${err.message}\n`)
  process.exit(1)
})
