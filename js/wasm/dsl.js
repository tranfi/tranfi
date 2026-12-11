// Both browser and Node fallback call the same C parser. Each call owns its
// input and result allocations, including errors thrown by the WASM boundary.
module.exports = (wasm, includeCli = false) => {
  function convert(name, text) {
    if (typeof text !== 'string') throw new TypeError('Expected a DSL string')
    const length = wasm.lengthBytesUTF8(text)
    const input = wasm._malloc(length + 1)
    if (!input) throw new Error('Out of memory encoding DSL')
    let output = 0
    try {
      wasm.stringToUTF8(text, input, length + 1)
      output = wasm.ccall(name, 'number', ['number', 'number'], [input, length])
      if (!output) throw new Error('DSL parse failed: ' + (wasm.ccall('wasm_pipeline_error', 'string', ['number'], [-1]) || 'unknown error'))
      return wasm.UTF8ToString(output)
    } finally {
      if (output) wasm._free(output)
      wasm._free(input)
    }
  }
  function cliSniff(bytes, final) {
    const ptr = wasm._malloc(bytes.length || 1)
    if (!ptr) throw new Error('Out of memory sampling CLI input')
    try {
      wasm.HEAPU8.set(bytes, ptr)
      const format = wasm._wasm_cli_sniff(ptr, bytes.length, Number(final))
      return format ? wasm.UTF8ToString(format) : null
    } finally {
      wasm._free(ptr)
    }
  }
  const api = {
    formatDsl: plan => convert('wasm_format_dsl', typeof plan === 'string' ? plan : JSON.stringify(plan)),
    parseDsl: text => convert('wasm_parse_dsl', text),
    compileDsl: text => convert('wasm_compile_dsl', text)
  }
  if (includeCli) {
    api.cliSniff = cliSniff
    api.cliPlan = text => convert('wasm_cli_plan', text)
  }
  return api
}
