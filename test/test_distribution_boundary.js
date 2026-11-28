'use strict'

const test = require('node:test')
const assert = require('node:assert/strict')
const { spawnSync } = require('node:child_process')
const path = require('node:path')

test('the computational npm distribution contains no dashboard or HTTP host', () => {
  const result = spawnSync('npm', ['pack', '--dry-run', '--ignore-scripts', '--json'], {
    cwd: path.join(__dirname, '../js'), encoding: 'utf8'
  })
  assert.equal(result.status, 0, result.stderr)
  const files = JSON.parse(result.stdout)[0].files.map(file => file.path)
  assert.deepEqual(files.filter(file => file.startsWith('app/') || file === 'src/server.js'), [])
  assert.ok(files.includes('src/cli.js'))
  assert.ok(files.includes('wasm/tranfi_core.js'))
  assert.ok(files.includes('src/table.js'))
})
