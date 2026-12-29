// Both DuckDB bindings supply column metadata even for an empty result.
function rowsToCsv(rows, columns, { delimiter = ',', header = true } = {}) {
  function field(value) {
    if (value == null) return ''
    const text = formatDuckValue(value)
    return text.includes(delimiter) || /["\r\n]/.test(text) ? '"' + text.replace(/"/g, '""') + '"' : text
  }
  const lines = header ? [columns.map(field).join(delimiter)] : []
  for (const row of rows) lines.push(columns.map(c => field(row[c])).join(delimiter))
  return lines.length ? lines.join('\n') + '\n' : ''
}

function formatDuckValue(value) {
  if (typeof value !== 'number') return String(value)
  if (!Number.isFinite(value)) return String(value)
  if (Object.is(value, -0)) return '-0.0'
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

function csvOptions(planJson) {
  const { steps } = JSON.parse(planJson)
  const decoder = steps[0], encoder = steps[steps.length - 1]
  if (decoder.op !== 'codec.csv.decode' || encoder.op !== 'codec.csv.encode') {
    throw new Error('DuckDB execution requires CSV input and CSV output')
  }
  const input = decoder.args || {}, output = encoder.args || {}
  const allowed = ['header', 'delimiter', 'infer', 'batch_size', 'batchSize', 'skip', 'skip_rows',
    'skipRows', 'n_max', 'nMax', 'max_rows', 'maxRows']
  const unsupported = Object.keys(input).filter(key => !allowed.includes(key))
    .concat(Object.keys(output).filter(key => !['delimiter', 'header'].includes(key)))
  if (unsupported.length) throw new Error('DuckDB unsupported CSV options: ' + unsupported.join(', '))
  const skip = input.skip ?? input.skip_rows ?? input.skipRows ?? 0
  const limit = input.n_max ?? input.nMax ?? input.max_rows ?? input.maxRows
  for (const n of [skip, limit]) {
    if (n !== undefined && (!Number.isSafeInteger(n) || n < 0)) {
      throw new Error('DuckDB CSV skip and row limit must be nonnegative integers')
    }
  }
  const header = input.header !== false
  const args = ['header=' + header, "delim='" + (input.delimiter || ',').replace(/'/g, "''") + "'"]
  if (input.infer === false) args.push('all_varchar=true')
  if (skip) args.push('skip=' + skip)
  return { header, limit, output, infer: input.infer !== false, args: args.join(', ') }
}

function quoteColumn(name) {
  return '"' + name.replace(/"/g, '""') + '"'
}

async function csvView(path, { header, limit, args, infer }, queryRows, { utc = false } = {}) {
  const source = "read_csv('" + path.replace(/'/g, "''") + "', auto_detect=true, " + args + ')'
  const fields = !header || (utc && infer) ? await queryRows('DESCRIBE SELECT * FROM ' + source) : []
  const aliases = header ? '' : '(' + fields.map((_, i) => 'col' + (i + 1)).join(', ') + ')'
  // Convert before binding any date expressions. DuckDB-WASM otherwise tries
  // to resolve zoned calendar functions through its optional ICU extension.
  const converted = []
  if (utc) {
    for (const { column_name: name, column_type: type } of fields) {
      if (type !== 'TIMESTAMP WITH TIME ZONE') continue
      const col = quoteColumn(name)
      converted.push('make_timestamp(epoch_us(' + col + ')) AS ' + col)
    }
  }
  const replace = converted.length ? ' REPLACE (' + converted.join(', ') + ')' : ''
  let query = 'SELECT *' + replace + ' FROM ' + source
  if (limit !== undefined) query += ' LIMIT ' + limit
  return 'CREATE TEMP VIEW input_data' + aliases + ' AS ' + query
}

// Format before the bindings convert timestamps to millisecond JS Dates.
function temporalSql(sql, fields) {
  const replacements = []
  for (const { column_name: name, column_type: type } of fields) {
    const col = quoteColumn(name)
    if (type === 'DATE') replacements.push("strftime(" + col + ", '%Y-%m-%d') AS " + col)
    if (type.startsWith('TIMESTAMP')) {
      // UTC microseconds avoid downloading the ICU extension in DuckDB-WASM.
      const utc = type === 'TIMESTAMP WITH TIME ZONE' ? 'make_timestamp(epoch_us(' + col + '))' : col
      replacements.push("rtrim(rtrim(strftime(" + utc + ", '%Y-%m-%dT%H:%M:%S.%f'), '0'), '.') || 'Z' AS " + col)
    }
  }
  return replacements.length ? 'SELECT * REPLACE (' + replacements.join(', ') + ') FROM (' + sql + ')' : sql
}

module.exports = { rowsToCsv, csvOptions, csvView, temporalSql }
