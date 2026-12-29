
const { wasmNeedsPolicy } = require('../src/host_paths.js')
var createTransformAPI = require('./transform.js')
const { rowsToCsv, csvOptions, csvView, temporalSql } = require('../src/engines/duckdb_csv.js')
// DuckDBDataProtocol.BROWSER_FILEREADER in the optional DuckDB-WASM peer.
const BROWSER_FILEREADER = 2

const { prepareInMemoryPlan } = require('../src/memory_common.js')

function normalizeSqlDialect(options) {
  var dialect = 'duckdb'
  if (typeof options === 'string') {
    dialect = options
  } else if (options && typeof options === 'object') {
    dialect = options.dialect || options.sqlDialect || dialect
  } else if (options !== undefined && options !== null) {
    throw new TypeError('compileToSql options must be an object or dialect string')
  }
  if (typeof dialect !== 'string') throw new TypeError('SQL dialect must be a string')
  var name = dialect.toLowerCase()
  if (name === 'duckdb') return name
  if (name === 'sqlite' || name === 'postgres') {
    throw new Error("SQL dialect '" + name + "' is recognized but not implemented yet; only duckdb lowering is available")
  }
  throw new Error("unknown SQL dialect '" + dialect + "' (expected duckdb, sqlite, or postgres)")
}

function prepareNativePlan(planJson, options = {}) {
  if (options.spillDir) {
    throw new Error('spillDir is not supported by standalone WASM native execution because browser/WASM spill storage would occupy WASM memory; use the Node native addon, CLI/direct C, or DuckDB')
  }
  return prepareInMemoryPlan(planJson, options)
}

/**
 * tranfi/wasm — Browser-friendly WASM wrapper.
 *
 * Usage:
 *   import createTranfi from 'tranfi/wasm'
 *   const tf = await createTranfi()
 *
 *   // Compile DSL to SQL
 *   const sql = tf.compileToSql('csv | filter "age > 25" | csv', { dialect: 'duckdb' })
 *
 *   // Run with DuckDB-WASM
 *   import * as duckdb from '@duckdb/duckdb-wasm'
 *   const db = new duckdb.AsyncDuckDB(...)
 *   const result = await tf.runDuckDB(db, 'csv | filter "age > 25" | csv', csvBlob)
 */

async function createTranfi() {
  // Dynamic import to handle CJS/ESM interop
  var mod = await import('./tranfi_core.js')
  var createModule = mod.default || mod
  var wasm = await createModule()
  var transformAPI = createTransformAPI(wasm)

  function allocString(str) {
    var len = wasm.lengthBytesUTF8(str)
    var ptr = wasm._malloc(len + 1)
    wasm.stringToUTF8(str, ptr, len + 1)
    return { ptr, len }
  }

  function toBytes(data) {
    return data instanceof Uint8Array ? data : new TextEncoder().encode(data)
  }

  function concatUint8(chunks) {
    var total = chunks.reduce(function(s, c) { return s + c.length }, 0)
    var result = new Uint8Array(total)
    var offset = 0
    for (var i = 0; i < chunks.length; i++) {
      result.set(chunks[i], offset)
      offset += chunks[i].length
    }
    return result
  }

  function hostPolicyOptions(options) {
    options = options || {}
    return {
      allowFs: options.allowFs === undefined ? Boolean(options.spillDir) : Boolean(options.allowFs),
      allowSpill: Boolean(options.spillDir),
      allowRulesFile: Boolean(options.allowRulesFile),
      workspaceRoot: options.workspaceRoot
    }
  }

  return {
    ...require('./batches.js')(wasm),
    readColumns(input, options) { return require('../src/table.js').readColumns(this, input, options) },
    scan(input, options, onBatch) { return require('../src/table.js').scan(this, input, options, onBatch) },

    /** Raw WASM module (for advanced use) */
    _wasm: wasm,

    TranfiTransformError: transformAPI.TranfiTransformError,
    TransformRecipe: transformAPI.TransformRecipe,
    TransformAnalyzer: transformAPI.TransformAnalyzer,
    TransformPlan: transformAPI.TransformPlan,
    TransformApply: transformAPI.TransformApply,
    TransformCancelToken: transformAPI.TransformCancelToken,
    createTransformCancelToken: transformAPI.createTransformCancelToken,
    safeTransformLimits: transformAPI.safeTransformLimits,

    /** Library version */
    version() {
      return wasm.ccall('wasm_version', 'string', [], [])
    },

    describe(input, options) { return require('../src/table.js').describe(this, input, options) },
    sample(input, options) { return require('../src/table.js').sampleCSV(this, input, options) },

    inferSchema(plan, columns) {
      return JSON.parse(require('./schema.js')(wasm).inferSchema(
        typeof plan === 'string' ? plan : JSON.stringify(plan), columns == null ? null : JSON.stringify(columns)))
    },

    ...require('./dsl.js')(wasm),

    /** Apply standalone WASM native memory policy to a compiled plan */
    prepareNativePlan(planJson, options) {
      return prepareNativePlan(planJson, options || {})
    },

    /** Compile DSL string to SQL query */
    compileToSql(dsl, options) {
      normalizeSqlDialect(options)
      var s = allocString(dsl)
      var resultPtr = wasm.ccall('wasm_compile_to_sql', 'number', ['number', 'number'], [s.ptr, s.len])
      wasm._free(s.ptr)
      if (!resultPtr) {
        var err = wasm.ccall('wasm_pipeline_error', 'string', ['number'], [-1])
        throw new Error('SQL compile failed: ' + (err || 'unknown error'))
      }
      var sql = wasm.UTF8ToString(resultPtr)
      wasm._free(resultPtr)
      return sql
    },

    /** Create a native pipeline (push/pull streaming) */
    createPipeline(planJson, options) {
      options = options || {}
      const needsPolicyCreate = wasmNeedsPolicy(planJson, options)
      var s = allocString(planJson)
      var root = options.workspaceRoot ? allocString(String(options.workspaceRoot)) : { ptr: 0 }
      var hasPolicyCreate = typeof wasm._wasm_pipeline_create_with_policy === 'function'
      var handle = -1
      if (hasPolicyCreate) {
        handle = wasm.ccall('wasm_pipeline_create_with_policy', 'number',
          ['number', 'number', 'number', 'number', 'number', 'number'],
          [s.ptr, s.len, options.allowFs ? 1 : 0, options.allowSpill ? 1 : 0,
            options.allowRulesFile ? 1 : 0, root.ptr])
      } else if (!needsPolicyCreate) {
        handle = wasm.ccall('wasm_pipeline_create', 'number', ['number', 'number'], [s.ptr, s.len])
      }
      wasm._free(s.ptr)
      if (root.ptr) wasm._free(root.ptr)
      if (!hasPolicyCreate && needsPolicyCreate) {
        throw new Error('Failed to create pipeline: WASM host policy export unavailable for this plan; rebuild tranfi_core.js')
      }
      if (handle < 0) {
        var err = wasm.ccall('wasm_pipeline_error', 'string', ['number'], [handle])
        throw new Error('Failed to create pipeline: ' + (err || 'unknown error'))
      }
      return handle
    },

    /** Push data into pipeline */
    push(handle, data) {
      var buf = data instanceof Uint8Array ? data : new TextEncoder().encode(data)
      var ptr = wasm._malloc(buf.length)
      wasm.HEAPU8.set(buf, ptr)
      var rc = wasm.ccall('wasm_pipeline_push', 'number', ['number', 'number', 'number'], [handle, ptr, buf.length])
      wasm._free(ptr)
      if (rc !== 0) {
        var err = wasm.ccall('wasm_pipeline_error', 'string', ['number'], [handle])
        throw new Error('Push failed: ' + (err || 'unknown error'))
      }
    },

    /** Flush the decoder input boundary without finishing transforms */
    flushInput(handle) {
      var rc = wasm.ccall('wasm_pipeline_flush_input', 'number', ['number'], [handle])
      if (rc !== 0) {
        var err = wasm.ccall('wasm_pipeline_error', 'string', ['number'], [handle])
        throw new Error('Input flush failed: ' + (err || 'unknown error'))
      }
    },

    /** Set or clear the current host source name */
    setSourceName(handle, name) {
      var source = name == null ? '' : String(name)
      var s = allocString(source)
      var rc = wasm.ccall('wasm_pipeline_set_source_name', 'number', ['number', 'number'], [handle, s.ptr])
      wasm._free(s.ptr)
      if (rc !== 0) {
        var err = wasm.ccall('wasm_pipeline_error', 'string', ['number'], [handle])
        throw new Error('Set source name failed: ' + (err || 'unknown error'))
      }
    },

    /** Signal end of input */
    finish(handle) {
      var rc = wasm.ccall('wasm_pipeline_finish', 'number', ['number'], [handle])
      if (rc !== 0) {
        var err = wasm.ccall('wasm_pipeline_error', 'string', ['number'], [handle])
        throw new Error('Finish failed: ' + (err || 'unknown error'))
      }
    },

    /** Advance finish by one flush boundary. Returns true when complete. */
    finishStep(handle) {
      var rc = wasm.ccall('wasm_pipeline_finish_step', 'number', ['number'], [handle])
      if (rc < 0) {
        var err = wasm.ccall('wasm_pipeline_error', 'string', ['number'], [handle])
        throw new Error('Finish failed: ' + (err || 'unknown error'))
      }
      return rc === 1
    },

    /** Pull output from pipeline */
    pull(handle, channel) {
      var bufSize = 65536
      var ptr = wasm._malloc(bufSize)
      var chunks = []
      for (;;) {
        var n = wasm.ccall('wasm_pipeline_pull', 'number',
          ['number', 'number', 'number', 'number'], [handle, channel, ptr, bufSize])
        if (n === 0) break
        chunks.push(new Uint8Array(wasm.HEAPU8.buffer, ptr, n).slice())
      }
      wasm._free(ptr)
      var total = chunks.reduce(function(s, c) { return s + c.length }, 0)
      var result = new Uint8Array(total)
      var offset = 0
      for (var i = 0; i < chunks.length; i++) {
        result.set(chunks[i], offset)
        offset += chunks[i].length
      }
      return result
    },

    /** Pull at most bufSize bytes from pipeline */
    pullChunk(handle, channel, bufSize) {
      bufSize = bufSize || 65536
      if (bufSize <= 0) throw new Error('bufSize must be positive')
      var ptr = wasm._malloc(bufSize)
      var n = wasm.ccall('wasm_pipeline_pull', 'number',
        ['number', 'number', 'number', 'number'], [handle, channel, ptr, bufSize])
      var result = new Uint8Array(wasm.HEAPU8.buffer, ptr, n).slice()
      wasm._free(ptr)
      return result
    },

    /** Free pipeline */
    free(handle) {
      wasm.ccall('wasm_pipeline_free', null, ['number'], [handle])
    },

    /** Consume byte chunks with backpressure on every output channel. */
    async *stream(plan, input, options = {}) {
      const chunkSize = options.chunkSize ?? 65536
      if (!Number.isSafeInteger(chunkSize) || chunkSize <= 0) throw new Error('chunkSize must be a positive integer')
      options.signal?.throwIfAborted()
      const json = typeof plan === 'string' ? this.compileDsl(plan) : JSON.stringify(Array.isArray(plan) ? { steps: plan } : plan)
      const prepared = prepareNativePlan(json, { allowBlocking: options.allowBlocking === true, memory: options.memory, spillDir: options.spillDir })
      const handle = this.createPipeline(prepared, hostPolicyOptions(options))
      const api = this, channels = ['output', 'errors', 'stats', 'samples']
      function* drain() {
        // Drain side channels too, so a long input cannot accumulate unbounded
        // diagnostic data while its main output is being consumed.
        for (let channel = 0; channel < channels.length; channel++) {
          for (;;) {
            options.signal?.throwIfAborted()
            const data = api.pullChunk(handle, channel, chunkSize)
            if (!data.length) break
            yield { channel: channels[channel], data }
          }
        }
      }
      try {
        for await (const bytes of input) {
          if (!(bytes instanceof Uint8Array)) throw new TypeError('stream input must yield Uint8Array chunks')
          for (let offset = 0; offset < bytes.length; offset += chunkSize) {
            options.signal?.throwIfAborted()
            this.push(handle, bytes.subarray(offset, offset + chunkSize))
            yield* drain()
          }
        }
        for (;;) {
          options.signal?.throwIfAborted()
          const done = this.finishStep(handle)
          yield* drain()
          if (done) break
        }
      } finally {
        // Async-generator return/throw also reaches this path when a consumer
        // stops early or its artifact write fails.
        this.free(handle)
      }
    },

    /** Run pipeline with native streaming engine */
    run(dsl, data, options) {
      options = options || {}
      var chunkSize = options.chunkSize || 65536
      if (chunkSize <= 0) throw new Error('chunkSize must be positive')
      var onOutput = options.onOutput
      if (onOutput && typeof onOutput !== 'function') throw new TypeError('onOutput must be a function')
      var collectOutput = options.collectOutput !== false
      var allowBlocking = options.allowBlocking === true

      var planJson = this.compileDsl(dsl)
      planJson = prepareNativePlan(planJson, { allowBlocking: allowBlocking, memory: options.memory, spillDir: options.spillDir })
      var handle = this.createPipeline(planJson, hostPolicyOptions(options))
      var outputChunks = []
      var self = this
      function drainMain() {
        for (;;) {
          var chunk = self.pullChunk(handle, 0, chunkSize)
          if (chunk.length === 0) break
          if (onOutput) onOutput(chunk)
          if (collectOutput) outputChunks.push(chunk)
        }
      }

      try {
        var buf = toBytes(data || '')
        for (var i = 0; i < buf.length; i += chunkSize) {
          this.push(handle, buf.subarray(i, Math.min(i + chunkSize, buf.length)))
          drainMain()
        }
        for (;;) {
          var done = this.finishStep(handle)
          drainMain()
          if (done) break
        }
        var output = collectOutput ? concatUint8(outputChunks) : new Uint8Array(0)
        return {
          output: output,
          errors: this.pull(handle, 1),
          stats: this.pull(handle, 2),
          samples: this.pull(handle, 3),
          get outputText() { return new TextDecoder().decode(this.output) },
          get statsText() { return new TextDecoder().decode(this.stats) }
        }
      } finally {
        this.free(handle)
      }
    },

    /** Yield native main-output chunks while a WASM pipeline runs */
    *iterChunks(dsl, data, options) {
      options = options || {}
      var chunkSize = options.chunkSize || 65536
      if (chunkSize <= 0) throw new Error('chunkSize must be positive')
      var allowBlocking = options.allowBlocking === true
      var planJson = this.compileDsl(dsl)
      planJson = prepareNativePlan(planJson, { allowBlocking: allowBlocking, memory: options.memory, spillDir: options.spillDir })
      var handle = this.createPipeline(planJson, hostPolicyOptions(options))
      try {
        var buf = toBytes(data || '')
        for (var i = 0; i < buf.length; i += chunkSize) {
          this.push(handle, buf.subarray(i, Math.min(i + chunkSize, buf.length)))
          for (;;) {
            var chunk = this.pullChunk(handle, 0, chunkSize)
            if (chunk.length === 0) break
            yield chunk
          }
        }
        for (;;) {
          var done = this.finishStep(handle)
          for (;;) {
            var out = this.pullChunk(handle, 0, chunkSize)
            if (out.length === 0) break
            yield out
          }
          if (done) break
        }
      } finally {
        this.free(handle)
      }
    },

    /**
     * Run pipeline via DuckDB-WASM.
     *
     * @param {object} db — An initialized @duckdb/duckdb-wasm AsyncDuckDB or DuckDB instance
     * @param {string} dsl — Tranfi DSL string
     * @param {string|Uint8Array|File} data — CSV input data
     * @returns {Promise<{output: Uint8Array, outputText: string, rows: Array}>}
     */
    async runDuckDB(db, dsl, data) {
      const sql = this.compileToSql(dsl)
      const options = csvOptions(this.parseDsl(dsl))
      // DuckDB transfers the input buffer to its worker. Keep caller-owned
      // bytes intact and give concurrent queries distinct virtual files.
      const id = globalThis.crypto.getRandomValues(new Uint32Array(4)).join('_')
      const file = `tranfi_${id}.csv`
      const conn = await db.connect()
      let registered = false, failure
      try {
        if (typeof data === 'string' || data instanceof Uint8Array) {
          const bytes = typeof data === 'string' ? new TextEncoder().encode(data) : new Uint8Array(data)
          await db.registerFileBuffer(file, bytes)
        } else if (typeof File !== 'undefined' && data instanceof File) {
          await db.registerFileHandle(file, data, BROWSER_FILEREADER, true)
        } else {
          throw new Error('data must be a string, Uint8Array, or File')
        }
        registered = true
        const queryRows = async query => (await conn.query(query)).toArray().map(row => row.toJSON())
        await conn.query(await csvView(file, options, queryRows, { utc: true }))
        const result = await conn.query(temporalSql(sql, await queryRows('DESCRIBE ' + sql)))
        const rows = result.toArray().map(row => row.toJSON())
        const outputText = rowsToCsv(rows, result.schema.fields.map(f => f.name), options.output)
        return { output: new TextEncoder().encode(outputText), rows, outputText }
      } catch (error) {
        failure = error
        throw error
      } finally {
        // Release the view first. A failed query can also leave its file in use.
        const errors = []
        try { await conn.close() } catch (error) { errors.push(error) }
        if (registered) {
          try { await db.dropFile(file) } catch (error) { errors.push(error) }
        }
        if (errors.length) {
          if (failure) errors.unshift(failure)
          if (errors.length === 1) throw errors[0]
          throw new AggregateError(errors, errors.map(e => e.message).join(' / '))
        }
      }
    },

    /** Recipe helpers */
    recipeCount() {
      return wasm.ccall('wasm_recipe_count', 'number', [], [])
    },
    recipeName(index) {
      return wasm.ccall('wasm_recipe_name', 'string', ['number'], [index])
    },
    recipeDsl(index) {
      return wasm.ccall('wasm_recipe_dsl', 'string', ['number'], [index])
    },
    recipeDescription(index) {
      return wasm.ccall('wasm_recipe_description', 'string', ['number'], [index])
    },
    recipeFindDsl(name) {
      var s = allocString(name)
      var result = wasm.ccall('wasm_recipe_find_dsl', 'string', ['number'], [s.ptr])
      wasm._free(s.ptr)
      return result || null
    },
    recipes() {
      var n = this.recipeCount()
      var result = []
      for (var i = 0; i < n; i++) {
        result.push({
          name: this.recipeName(i),
          dsl: this.recipeDsl(i),
          description: this.recipeDescription(i)
        })
      }
      return result
    }
  }
}

// Support both CJS and ESM
if (typeof module !== 'undefined') module.exports = createTranfi
if (typeof exports !== 'undefined') exports.default = createTranfi
