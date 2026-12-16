'use strict'

const fs = require('fs')
const path = require('path')
const { spawnSync } = require('child_process')

const scriptsDir = __dirname
const pkgDir = path.resolve(scriptsDir, '..')
const repoDir = path.resolve(pkgDir, '..')

function run(cmd, args, cwd, extraEnv = {}) {
  const result = spawnSync(cmd, args, {
    cwd,
    stdio: 'inherit',
    env: { ...process.env, ...extraEnv }
  })
  if (result.status !== 0) {
    process.exit(result.status || 1)
  }
}

run(process.execPath, [path.join(scriptsDir, 'sync-csrc.js')], pkgDir)

// A release checkout can retain a prebuild across edits and repeated packs.
if (fs.existsSync(path.join(pkgDir, 'prebuilds/linux-x64/tranfi_napi.node'))) {
  run(process.execPath, [path.join(repoDir, 'scripts/build-node-prebuild.js'), '--check'], pkgDir)
}

const wasmFile = path.join(pkgDir, 'wasm', 'tranfi_core.js')
if (!fs.existsSync(wasmFile)) {
  const env = { EM_CACHE: process.env.EM_CACHE || path.join(repoDir, 'build-wasm', '.emcache') }
  if (!process.env.EMSDK_PYTHON && fs.existsSync('/usr/bin/python3')) {
    env.EMSDK_PYTHON = '/usr/bin/python3'
  }
  run('bash', [path.join(repoDir, 'scripts', 'build-wasm.sh')], repoDir, env)
}

const required = [
  path.join(pkgDir, 'csrc'),
  path.join(pkgDir, 'wasm', 'tranfi_core.js')
]

for (const target of required) {
  if (!fs.existsSync(target)) {
    console.error('prepack: missing required publish artifact: ' + target)
    process.exit(1)
  }
}
