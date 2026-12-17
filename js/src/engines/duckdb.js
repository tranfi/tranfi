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
const { PipelineResult, compileToSql, parseDsl } = require('../pipeline.js')
const { memoryForEngine } = require('../memory_policy.js')
const { rowsToCsv, csvOptions, csvView, temporalSql } = require('./duckdb_csv.js')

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

    const sql = await compileToSql(dsl)
    const options = csvOptions(await parseDsl(dsl))

    const db = new duckdb.Database(':memory:')
    const conn = db.connect()

    let tmpPath = null
    try {
      // Calendar extraction and truncation use UTC in the native engine.
      await runSql(conn, "SET TimeZone = 'UTC'")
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

      if (!inputFile) {
        if (input == null) throw new Error('Either input or inputFile must be provided')
        tmpPath = join(tmpdir(), `tranfi_${randomBytes(8).toString('hex')}.csv`)
        await writeFile(tmpPath, input)
      }
      // Bind the relation without rewriting identifiers or literals in the query.
      const view = await csvView(inputFile || tmpPath, options, query => queryAll(conn, query))
      await runSql(conn, view)
      const fields = await queryAll(conn, 'DESCRIBE ' + sql)
      const output = await queryCsv(conn, temporalSql(sql, fields), options.output)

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

function queryCsv(conn, sql, options) {
  return new Promise((resolve, reject) => {
    const stmt = conn.prepare(sql, err => {
      if (err) return reject(err)
      stmt.all((err, rows) => {
        try {
          if (err) return reject(err)
          resolve(rowsToCsv(rows, stmt.columns().map(c => c.name), options))
        } catch (error) {
          reject(error)
        } finally {
          stmt.finalize()
        }
      })
    })
  })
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
