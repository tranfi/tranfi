// Schema rules remain in C. These short-lived buffers contain metadata only.
module.exports = function createSchemaAPI(wasm) {
  return {
    inferSchema(plan, columns) {
      const buffers = []
      try {
        for (const value of [plan, columns]) {
          if (value == null) { buffers.push({ ptr: 0, len: 0 }); continue }
          if (typeof value !== 'string') throw new TypeError('Schema inference expects JSON strings')
          const len = wasm.lengthBytesUTF8(value), ptr = wasm._malloc(len + 1)
          if (!ptr) throw new Error('Cannot allocate schema metadata')
          buffers.push({ ptr, len })
          wasm.stringToUTF8(value, ptr, len + 1)
        }
        const result = wasm.ccall('wasm_infer_schema', 'number', ['number', 'number', 'number', 'number'],
          [buffers[0].ptr, buffers[0].len, buffers[1].ptr, buffers[1].len])
        if (!result) throw new Error(wasm.ccall('wasm_pipeline_error', 'string', ['number'], [-1]) || 'Schema inference failed')
        try { return wasm.UTF8ToString(result) } finally { wasm._free(result) }
      } finally { for (const buffer of buffers) if (buffer.ptr) wasm._free(buffer.ptr) }
    }
  }
}
