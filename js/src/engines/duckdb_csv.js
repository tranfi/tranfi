// Both DuckDB bindings supply column metadata even for an empty result.
function rowsToCsv(rows, columns) {
  function field(value) {
    if (value == null) return ''
    const text = formatDuckValue(value)
    return /[,"\r\n]/.test(text) ? '"' + text.replace(/"/g, '""') + '"' : text
  }
  const lines = [columns.map(field).join(',')]
  for (const row of rows) lines.push(columns.map(c => field(row[c])).join(','))
  return lines.join('\n') + '\n'
}

function formatDuckValue(value) {
  if (typeof value !== 'number') return String(value)
  if (!Number.isFinite(value)) return String(value)
  if (Object.is(value, -0)) return '-0'
  if (value === 0) return '0'
  const sign = value < 0 ? '-' : ''
  // Omitting fractionDigits requests shortest roundtrip digits, not a precision.
  const [mantissa, scale] = Math.abs(value).toExponential().split('e')
  const digits = mantissa.replace('.', '')
  const exponent = Number(scale)
  if (exponent >= -4 && exponent < 16) {
    const point = exponent + 1
    if (point <= 0) return sign + '0.' + '0'.repeat(-point) + digits
    if (point >= digits.length) return sign + digits + '0'.repeat(point - digits.length)
    return sign + digits.slice(0, point) + '.' + digits.slice(point)
  }
  return sign + mantissa + 'e' + (exponent < 0 ? '-' : '+') +
    String(Math.abs(exponent)).padStart(2, '0')
}

// DuckDB otherwise infers the entire file before an explicit Cast can run.
function csvOptions(planJson) {
  const decoder = JSON.parse(planJson).steps[0]
  return decoder.op === 'codec.csv.decode' && decoder.args?.infer === false
    ? 'header=true, all_varchar=true'
    : 'header=true'
}

module.exports = { rowsToCsv, csvOptions }
