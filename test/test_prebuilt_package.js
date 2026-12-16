'use strict'

// Run on Linux x64 against the actual npm tarball, with compilation disabled.
const assert = require('node:assert/strict')
const { execFileSync, spawnSync } = require('node:child_process')
const fs = require('node:fs')
const os = require('node:os')
const path = require('node:path')
const esbuild = require('esbuild')

const cwd = fs.mkdtempSync(path.join(os.tmpdir(), 'tranfi-packed-'))
const root = path.join(cwd, 'node_modules/tranfi')
const env = { ...process.env, NODE_GYP_FORCE_PYTHON: path.join(cwd, 'missing-python'),
  CC: path.join(cwd, 'missing-cc'), CXX: path.join(cwd, 'missing-cxx') }

function bundles() {
  const files = []
  for (const entry of ['tranfi/wasm', 'tranfi/wasm/worker']) {
    for (const format of ['esm', 'iife']) {
      for (const minify of [true, false]) {
        const result = esbuild.buildSync({
          absWorkingDir: cwd, stdin: { contents: "module.exports = require('" + entry + "')", resolveDir: cwd },
          format, platform: 'browser', bundle: true, minify, metafile: true, write: false
        })
        const inputs = Object.keys(result.metafile.inputs)
        assert(inputs.some(file => file.endsWith('/wasm/tranfi_core.js')))
        assert(!inputs.some(file => file.endsWith('.node')))
        files.push(result.outputFiles[0].contents)
      }
    }
  }
  return files
}

try {
  fs.writeFileSync(path.join(cwd, 'package.json'), '{"private":true}')
  execFileSync('npm', ['install', '--no-audit', '--no-fund', path.resolve(process.argv[2])],
    { cwd, env, stdio: 'inherit' })
  const source = path.join(root, 'prebuilds/linux-x64/tranfi_napi.node')
  const target = path.join(root, 'build/Release/tranfi_napi.node')
  assert.deepEqual(fs.readFileSync(source), fs.readFileSync(target))
  execFileSync(process.execPath, ['scripts/check-native.js'], { cwd: root })
  const native = bundles()

  // A host gcc can successfully link an x64 addon even with node-gyp --arch=arm64.
  const cross = spawnSync('npm', ['rebuild', '--foreground-scripts', 'tranfi'], {
    cwd, encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'],
    env: { ...process.env, CC: 'gcc', CXX: 'g++', npm_config_target_arch: 'arm64',
      npm_config_nodedir: path.resolve(path.dirname(process.execPath), '..') }
  })
  assert(!fs.existsSync(target), 'host compiler produced an addon for a foreign target')
  assert.equal(cross.status, 0, cross.stderr)
  assert.match(cross.stderr, /compiler does not match the requested Node architecture/)
  fs.copyFileSync(source, target)

  // Test a failed load independently of eligibility and source build failures.
  fs.writeFileSync(source, 'invalid addon')
  execFileSync(process.execPath, ['scripts/install-native.js'], { cwd: root, env, stdio: 'inherit' })
  assert(!fs.existsSync(target))
  fs.rmSync(path.join(root, 'prebuilds'), { recursive: true })
  fs.rmSync(path.join(root, 'build'), { recursive: true, force: true })
  const portable = bundles()
  native.forEach((bytes, i) => assert(Buffer.from(bytes).equals(portable[i])))
  console.log('Prebuilt install, failed load fallback and 8 browser bundles passed')
} finally {
  fs.rmSync(cwd, { recursive: true, force: true })
}
