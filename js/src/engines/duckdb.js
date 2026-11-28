/**
 * duckdb.js — DuckDB engine for Node.js.
 *
 * Executes tranfi pipelines via SQL transpilation + duckdb.
 * Install: npm install duckdb
 */

const { writeFile, unlink } = require('fs/promises')
const { tmpdir } = require('os')
const { join } = require('path')
const { randomBytes } = require('crypto')
const { PipelineResult } = require('../pipeline.js')
const { memoryForEngine } = require('../memory_policy.js')

let _compileToSql = null

async function getCompileToSql() {
  if (_compileToSql) return _compileToSql
  const { compileToSql } = require('../pipeline.js')
  _compileToSql = compileToSql
  return _compileToSql
}

class DuckDBEngine {
  async run(dsl, { input, inputFile, memory, spillDir } = {}) {
    let duckdb
    try {
      duckdb = require('duckdb')
    } catch {
      throw new Error(
        "DuckDB engine requires the 'duckdb' package. " +
        'Install it with: npm install duckdb'
      )
    }

    const compileToSql = await getCompileToSql()
    let sql = await compileToSql(dsl)

    const db = new duckdb.Database(':memory:')
    const conn = db.connect()

    let tmpPath = null
    try {
      const memoryLimit = memoryForEngine(memory)
      if (memoryLimit) await runSql(conn, `SET memory_limit = '${sqlString(memoryLimit)}'`)
      if (spillDir) await runSql(conn, `SET temp_directory = '${sqlString(spillDir)}'`)

      // Keep TRY_CAST outside the CSV reader so on_error=null remains nullable.
      // Older DuckDB versions expose neither this optimizer nor its catalog.
      const catalogs = await queryAll(conn,
        "SELECT function_name FROM duckdb_functions() WHERE function_name = 'duckdb_optimizers'")
      if (catalogs.length) {
        const optimizers = await queryAll(conn,
          "SELECT name FROM duckdb_optimizers() WHERE name = 'type_pushdown'")
        if (optimizers.length) await runSql(conn, "SET disabled_optimizers = 'type_pushdown'")
      }

      if (inputFile) {
        sql = sql.replaceAll('input_data', `read_csv('${sqlString(inputFile)}', auto_detect=true, header=true)`)
      } else if (input) {
        const buf = typeof input === 'string' ? Buffer.from(input, 'utf-8') : input
        tmpPath = join(tmpdir(), `tranfi_${randomBytes(8).toString('hex')}.csv`)
        await writeFile(tmpPath, buf)
        sql = sql.replaceAll('input_data', `read_csv('${sqlString(tmpPath)}', auto_detect=true, header=true)`)
      } else {
        throw new Error('Either input or inputFile must be provided')
      }

      const rows = await queryAll(conn, sql)
      const output = rowsToCsv(rows)

      return new PipelineResult(
        Buffer.from(output, 'utf-8'),
        Buffer.alloc(0),
        Buffer.alloc(0),
        Buffer.alloc(0)
      )
    } finally {
      conn.close()
      db.close()
      if (tmpPath) {
        await unlink(tmpPath).catch(() => {})
      }
    }
  }
}

function sqlString(value) {
  return String(value).replace(/'/g, "''")
}

function runSql(conn, sql) {
  return new Promise((resolve, reject) => {
    conn.run(sql, err => {
      if (err) reject(err)
      else resolve()
    })
  })
}

function queryAll(conn, sql) {
  return new Promise((resolve, reject) => {
    conn.all(sql, (err, rows) => {
      if (err) reject(err)
      else resolve(rows)
    })
  })
}

function rowsToCsv(rows) {
  if (!rows || rows.length === 0) return ''
  const cols = Object.keys(rows[0])
  const lines = [cols.join(',')]
  for (const row of rows) {
    const vals = cols.map(c => {
      const v = row[c]
      if (v === null || v === undefined) return ''
      const s = formatDuckValue(v)
      if (s.includes(',') || s.includes('"') || s.includes('\n')) {
        return '"' + s.replace(/"/g, '""') + '"'
      }
      return s
    })
    lines.push(vals.join(','))
  }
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

let _engine = null

function getEngine(name) {
  if (name === 'duckdb') {
    if (!_engine) _engine = new DuckDBEngine()
    return _engine
  }
  throw new Error(`Unknown engine: '${name}'. Available: 'native', 'duckdb'`)
}

module.exports = { getEngine }
