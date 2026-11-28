// Copies the existing C batch layout into the prepared-table envelope. Values
// remain typed, including int64/date/timestamp; callers choose any ML coercion.
module.exports = function batchAPI(wasm) {
  const dtypes = ['null', 'bool', 'int64', 'float64', 'utf8', 'date', 'timestamp']
  const arrays = [null, Uint8Array, BigInt64Array, Float64Array, null, Int32Array, BigInt64Array]
  function receive(rows, cols, names, types, values, nulls) {
    const ptr = at => wasm.getValue(at, 'i32') >>> 0
    const schema = [], columns = []
    for (let c = 0; c < cols; c++) {
      const type = ptr(types + c * 4), name = wasm.UTF8ToString(ptr(names + c * 4))
      schema.push({ id: name, name, dtype: dtypes[type] })
      const source = ptr(values + c * 4), missing = ptr(nulls + c * 4)
      const validity = new Uint8Array(Math.ceil(rows / 8))
      let data
      if (type === 4) data = Array.from({ length: rows }, (_, i) => missing && !wasm.HEAPU8[missing + i] ? wasm.UTF8ToString(ptr(source + i * 4)) : null)
      else if (arrays[type]) data = new arrays[type](wasm.HEAPU8.buffer, source, rows).slice()
      else data = new Array(rows).fill(null)
      for (let i = 0; i < rows; i++) {
        if (missing && !wasm.HEAPU8[missing + i]) validity[i >> 3] |= 1 << (i & 7)
        else if (arrays[type]) data[i] = type === 2 || type === 6 ? 0n : 0
      }
      columns.push({ data, validity })
    }
    return { rows, cols, schema, columns }
  }
  function batches(handle, data, finish) {
    const result = []
    const bytes = data || new Uint8Array(0)
    const pointer = bytes.length ? wasm._malloc(bytes.length) : 0
    if (bytes.length && !pointer) throw new Error('Batch input allocation failed')
    try {
      wasm.HEAPU8.set(bytes, pointer)
      let failure
      wasm.tranfiBatchSink = (...args) => {
        try { result.push(receive(...args)); return 0 }
        catch (error) { failure = error; return -1 }
      }
      const rc = wasm._wasm_pipeline_batches(handle, pointer, bytes.length, finish ? 1 : 0)
      if (failure) throw failure
      if (rc !== 0) throw new Error(wasm.ccall('wasm_pipeline_error', 'string', ['number'], [handle]) || 'Batch decode failed')
      return result
    } finally { wasm.tranfiBatchSink = undefined; wasm._free(pointer) }
  }
  return { pushBatches: (handle, bytes) => batches(handle, bytes, false), finishBatches: handle => batches(handle, null, true) }
}
