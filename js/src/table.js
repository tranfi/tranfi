// Inspection is a sample, not a second execution. The CSV decoder owns record
// boundaries, including quoted newlines. Never flush an artificially cut record.
async function* chunks(input, maxBytes = Infinity) {
  input = input?.content || input
  if (typeof input === 'string') input = new Blob([input])
  if (input instanceof Blob) {
    for (let offset = 0; offset < Math.min(input.size, maxBytes); offset += 65536) yield new Uint8Array(await input.slice(offset, Math.min(offset + 65536, maxBytes)).arrayBuffer())
  } else if (typeof input?.read === 'function' && 'size' in input) {
    if (!Number.isSafeInteger(input.size) || input.size < 0) throw new RangeError('Invalid read source size')
    const end = Math.min(input.size, maxBytes)
    for (let offset = 0; offset < end;) {
      const requested = Math.min(65536, end - offset)
      const bytes = await input.read(offset, requested)
      if (!(bytes instanceof Uint8Array) || !bytes.length || bytes.length > requested) {
        throw new Error('read() must return a Uint8Array with 1 to ' + requested + ' bytes at offset ' + offset)
      }
      offset += bytes.length
      yield bytes
    }
  } else if (input instanceof Uint8Array || input instanceof ArrayBuffer) {
    const bytes = input instanceof Uint8Array ? input : new Uint8Array(input)
    for (let offset = 0; offset < Math.min(bytes.length, maxBytes); offset += 65536) yield bytes.subarray(offset, Math.min(offset + 65536, maxBytes))
  } else if (input?.[Symbol.asyncIterator]) {
    let read = 0
    for await (const chunk of input) {
      const bytes = chunk instanceof Uint8Array ? chunk : new Uint8Array(chunk)
      for (let offset = 0; offset < bytes.length && read < maxBytes; offset += 65536) {
        const part = bytes.subarray(offset, Math.min(offset + 65536, bytes.length, offset + maxBytes - read))
        read += part.length
        yield part
      }
      if (read >= maxBytes) break
    }
  }
  else throw new Error('Provide CSV text, bytes, a Blob or an async byte stream')
}
// Remove only the UTF-8 signature, including when its bytes straddle chunks.
// CSV syntax remains entirely in the native decoder.
async function* csvChunks(input, maxBytes = Infinity, onRead = () => {}) {
  let prefix = new Uint8Array(0), started = false
  for await (let bytes of chunks(input, maxBytes)) {
    onRead(bytes.length)
    if (!started) {
      const combined = new Uint8Array(prefix.length + bytes.length)
      combined.set(prefix); combined.set(bytes, prefix.length); prefix = combined
      if (prefix.length < 3) continue
      bytes = prefix.subarray(prefix[0] === 239 && prefix[1] === 187 && prefix[2] === 191 ? 3 : 0)
      started = true; prefix = null
    }
    yield bytes
  }
  if (!started && prefix.length) yield prefix
}
async function sampleCSV(tf, input, { maxBytes = 1024 * 1024, maxRows = 1000, delimiter = ',', header = true } = {}) {
  if (!Number.isSafeInteger(maxBytes) || maxBytes < 1 || !Number.isSafeInteger(maxRows) || maxRows < 1) throw new Error('Sampling budgets must be positive integers')
  input = input?.content || input
  if (typeof input === 'string') input = new Blob([input])
  const size = input instanceof Uint8Array || input instanceof ArrayBuffer ? input.byteLength : input?.size
  const handle = tf.createPipeline(JSON.stringify({ steps: [
    { op: 'codec.csv.decode', args: { delimiter, header, infer: false, strict: true, trim_ws: false, nulls: [], quoted_nulls: false,
      batch_size: 1, n_max: maxRows, max_columns: 256, max_record_bytes: maxBytes } },
    { op: 'codec.jsonl.encode', args: { safe_integers: true } }
  ] }))
  const decoder = new TextDecoder(), records = [], prefix = []
  let bytes = 0, sourceBytes = 0, pending = '', sampled = false
  const drain = () => {
    pending += decoder.decode(tf.pull(handle, 0), { stream: true })
    let end
    while ((end = pending.indexOf('\n')) >= 0) {
      const line = pending.slice(0, end); pending = pending.slice(end + 1)
      if (line) records.push(line)
    }
  }
  try {
    for await (const chunk of csvChunks(input, maxBytes, count => { sourceBytes += count })) {
      const part = chunk.subarray(0, maxBytes - bytes)
      if (!records.length) prefix.push(part.slice())
      tf.push(handle, part); bytes += part.length; drain()
      if (records.length) prefix.length = 0
      if (records.length >= maxRows || (sourceBytes >= maxBytes && sourceBytes !== size)) { sampled = true; break }
    }
    if (!sampled) { tf.finish(handle); drain() }
  } finally { tf.free(handle) }
  if (!records.length) {
    if (sampled) throw new Error('No complete data rows within the ' + maxBytes + '-byte inspection budget; choose a smaller-record sample or run the full pipeline')
    // An exhausted empty/header-only input is valid. No row batch is emitted,
    // so retain its bounded original bytes without inventing column types.
    return { file: new Blob(prefix, { type: 'text/csv' }), rows: 0, bytes: sourceBytes, sampled: false }
  }
  // Re-encode the bounded, string-preserving sample with the owning engine.
  // This retains identifiers and timestamps without introducing a JS CSV codec.
  const encode = tf.createPipeline(JSON.stringify({ steps: [{ op: 'codec.jsonl.decode' }, { op: 'codec.csv.encode' }] }))
  try {
    tf.push(encode, new TextEncoder().encode(records.join('\n') + '\n'))
    const parts = [tf.pull(encode, 0)]
    tf.finish(encode); parts.push(tf.pull(encode, 0))
    return { file: new Blob(parts, { type: 'text/csv' }), rows: records.length, bytes: sourceBytes, sampled }
  } finally { tf.free(encode) }
}
async function describe(tf, input, options = {}) {
  const sample = await sampleCSV(tf, input, options)
  // Header-only files emit no row batch. Decode the retained header as data to
  // recover its names with the same CSV codec, without guessing column types.
  const headerOnly = sample.rows === 0
  const plan = { steps: [
    { op: 'codec.csv.decode', args: { strict: true, trim_ws: false, nulls: options.nulls ?? [], quoted_nulls: !!options.nulls,
      ...(headerOnly ? { delimiter: options.delimiter || ',', header: false, infer: false, n_max: 1, nulls: [], quoted_nulls: false } : {}) } },
    ...(!headerOnly ? [{ op: 'schema-infer', args: { rows: options.maxRows || 1000 } }] : []),
    { op: 'codec.jsonl.encode' }
  ] }
  const handle = tf.createPipeline(JSON.stringify(plan))
  const parts = []
  try {
    for await (const part of chunks(sample.file)) { tf.push(handle, part); parts.push(tf.pull(handle, 0)) }
    tf.finish(handle); parts.push(tf.pull(handle, 0))
  } finally { tf.free(handle) }
  const text = await new Blob(parts).text()
  const records = text.trim() ? text.trim().split('\n').map(JSON.parse) : []
  const columns = headerOnly ? Object.values(records[0] || {}).map(column => ({ column, type: 'unknown' })) : records
  return { kind: 'table', columns,
    rows: sample.rows, bytes: sample.bytes, sampled: sample.sampled, sourceBytes: (input?.content || input)?.size }
}
module.exports = { sampleCSV, chunks, describe }

// Scan owns the transient pipeline. C determines field types and record
// boundaries; callbacks receive owned column copies, never borrowed heap views.
async function scan(tf, input, options = {}, onBatch) {
  if (typeof onBatch !== 'function') throw new TypeError('scan requires an onBatch callback')
  const selected = options.columns
  if (selected !== undefined && (!Array.isArray(selected) || !selected.length || selected.some(name => typeof name !== 'string') || new Set(selected).size !== selected.length)) throw new TypeError('columns must contain distinct names')
  const plan = { steps: [{ op: 'codec.csv.decode', args: {
    strict: true, type_errors: 'error', trim_ws: false, nulls: [''], quoted_nulls: true,
    infer_batches: !!options.inferBatches, safe_integers: !!options.safeIntegers,
    delimiter: options.delimiter || ',', infer: options.infer !== false,
    column_nulls: options.columnNulls, string_columns: options.stringColumns || [], infer_columns: options.columns, batch_size: 1024,
    max_batch_bytes: 1024 * 1024, max_record_bytes: options.maxRecordBytes ?? 1024 * 1024
  } }, { op: 'codec.csv.encode' }] }
  const handle = tf.createPipeline(JSON.stringify(plan))
  let rows = 0
  const consume = async batches => {
    for (const batch of batches) {
      options.signal?.throwIfAborted()
      const names = batch.schema.map(field => field.name)
      if (names.some(name => !name.trim()) || new Set(names).size !== names.length) throw new Error('CSV column names must be nonempty and unique')
      const indices = selected?.map(name => {
        const index = names.indexOf(name)
        if (index < 0) throw new Error('CSV is missing a required column: ' + name)
        return index
      })
      await onBatch(indices ? { rows: batch.rows, cols: indices.length,
        schema: indices.map(index => batch.schema[index]), columns: indices.map(index => batch.columns[index]) } : batch)
      rows += batch.rows
    }
  }
  try {
    options.signal?.throwIfAborted()
    for await (const bytes of csvChunks(input)) {
      options.signal?.throwIfAborted()
      // Producers may supply a large chunk. Bound each native push as well as
      // Blob reads, so a stream cannot accidentally buffer the whole table.
      for (let offset = 0; offset < bytes.length; offset += 65536) {
        await consume(tf.pushBatches(handle, bytes.subarray(offset, offset + 65536)))
      }
    }
    await consume(tf.finishBatches(handle))
    return { rows }
  } finally { tf.free(handle) }
}

async function readColumns(tf, input, options = {}) {
  const maxCells = options.maxCells ?? Number.MAX_SAFE_INTEGER
  const maxBytes = options.maxBytes ?? 64 * 1024 * 1024
  for (const [name, value] of Object.entries({ maxCells, maxBytes })) {
    if (!Number.isSafeInteger(value) || value < 1) throw new TypeError(name + ' must be a positive integer')
  }
  let schema, rows = 0, retained = 0, payload = 0
  const pieces = [], dictionaries = []
  const numeric = type => type === 'int64' || type === 'float64'
  const format = n => n.toLocaleString('en-US')
  await scan(tf, input, options, batch => {
    if (!schema) {
      schema = batch.schema.map(field => ({ ...field }))
      for (let c = 0; c < schema.length; c++) dictionaries.push(new Map())
    }
    const nextRows = rows + batch.rows
    const context = `${format(nextRows)} rows × ${schema.length} selected columns`
    if (nextRows * schema.length > maxCells) throw new Error(`${context}: ${format(nextRows * schema.length)} cells exceed the ${format(maxCells)}-cell budget. Select fewer columns or add a Filter or Sample step.`)
    const columns = batch.columns.map((column, c) => {
      const field = schema[c], incoming = batch.schema[c]
      if (incoming.name !== field.name) throw new Error('Column names changed during reading')
      if (field.dtype === 'null') field.dtype = incoming.dtype
      else if (incoming.dtype !== 'null' && incoming.dtype !== field.dtype) {
        if (numeric(field.dtype) && numeric(incoming.dtype)) field.dtype = 'float64'
        else throw new Error(`Column type changed for "${field.name}" at data rows ${rows + 1}–${nextRows}: ${field.dtype} to ${incoming.dtype}`)
      }
      retained += column.validity.byteLength
      if (Array.isArray(column.data)) {
        retained += 8 * batch.rows
        const dictionary = dictionaries[c]
        for (let row = 0; row < batch.rows; row++) {
          const value = column.data[row]
          if (value == null) continue
          if (dictionary.has(value)) column.data[row] = dictionary.get(value)
          else {
            payload += 32 + value.length * 2
            // Bound dictionary overhead on high-cardinality text. New values
            // beyond this point are charged individually, never undercounted.
            if (dictionary.size < 4096) { dictionary.set(value, value); payload += 64 }
          }
        }
      } else retained += column.data.byteLength
      return column
    })
    // Concatenation duplicates arrays and validity, not interned string payloads.
    // This is a collection estimate, excluding the consumer's algorithm/workers.
    const estimate = 2 * retained + payload
    if (estimate > maxBytes) throw new Error(`${context}: estimated ${format(estimate)} bytes exceed the ${format(maxBytes)}-byte memory budget. Select fewer columns or add a Filter or Sample step.`)
    pieces.push({ rows: batch.rows, schema: batch.schema, columns }); rows = nextRows
  })
  if (!rows) throw new Error('CSV must have a header and at least one data row')
  const constructors = { bool: Uint8Array, int64: BigInt64Array, float64: Float64Array, date: Int32Array, timestamp: BigInt64Array }
  const columns = schema.map((field, c) => {
    const Constructor = constructors[field.dtype]
    const data = Constructor ? new Constructor(rows) : new Array(rows).fill(null)
    const validity = new Uint8Array(Math.ceil(rows / 8))
    let offset = 0
    for (const piece of pieces) {
      const column = piece.columns[c]
      if (piece.schema[c].dtype !== 'null') {
        if (field.dtype === 'float64' && column.data instanceof BigInt64Array) {
          for (let i = 0; i < piece.rows; i++) {
            if (!(column.validity[i >> 3] & (1 << (i & 7)))) continue
            const number = Number(column.data[i])
            if (options.safeIntegers && !Number.isSafeInteger(number)) {
              throw new Error(`Column "${field.name}", data row ${offset + i + 1}: unsafe integer for float64`)
            }
            data[offset + i] = number
          }
        } else if (Constructor) data.set(column.data, offset)
        else for (let i = 0; i < piece.rows; i++) data[offset + i] = column.data[i]
      }
      for (let i = 0; i < piece.rows; i++) if (column.validity[i >> 3] & (1 << (i & 7))) validity[(offset + i) >> 3] |= 1 << ((offset + i) & 7)
      offset += piece.rows
    }
    return { data, validity }
  })
  return { rows, cols: schema.length, schema, columns }
}
module.exports.scan = scan
module.exports.readColumns = readColumns
