'use strict'

const assert = require('node:assert/strict')
const test = require('node:test')

const fs = require('node:fs')
const os = require('node:os')
const path = require('node:path')
const { buildJobs, installNative } = require('../js/scripts/install-native.js')

function exercise({ env = {}, platform = 'linux', build = { status: 0, signal: null }, sync = { status: 0, signal: null }, wasm = { status: 0, signal: null } } = {}) {
  const calls = []
  const messages = []
  const packageRoot = fs.mkdtempSync(path.join(os.tmpdir(), 'tranfi-test-'))
  const status = installNative({
    packageRoot, env, platform, execPath: '/tool/node',
    logger: { error: message => messages.push(message), warn: message => messages.push(message) },
    spawn(command, args, options) {
      calls.push({ command, args, options })
      if (args[0].endsWith('sync-csrc.js')) return sync
      if (args[0].endsWith('check-wasm.js')) return wasm
      return build
    }
  })
  fs.rmSync(packageRoot, { recursive: true, force: true })
  return { status, calls, messages }
}

test('native installer preserves source synchronization failures', () => {
  const result = exercise({ sync: { status: 7, signal: null } })
  assert.equal(result.status, 7)
  assert.match(result.messages.join('\n'), /synchronization.*status 7/)
})

test('missing toolchain or native compilation failure uses verified WASM', () => {
  for (const build of [
    { status: 9, signal: null },
    { status: null, signal: null, error: new Error('ENOENT') },
    { status: null, signal: 'SIGTERM' }
  ]) {
    const result = exercise({ build })
    assert.equal(result.status, 0)
    assert.match(result.messages.join('\n'), /WASM/)
    assert(result.calls.some(call => call.args[0].endsWith('check-wasm.js')))
  }
})

test('npm node-gyp script runs under the current Node executable', () => {
  const result = exercise({ env: { npm_config_node_gyp: '/tool/node-gyp.js' } })
  assert.equal(result.status, 0)
  const call = result.calls.find(call => call.args[0] === '/tool/node-gyp.js')
  assert.equal(call.command, '/tool/node')
  assert.deepEqual(call.args, ['/tool/node-gyp.js', 'rebuild'])
  assert.equal(call.options.shell, false)
})

test('Windows uses packaged WASM without attempting a native build', () => {
  const result = exercise({ platform: 'win32' })
  assert.equal(result.status, 0)
  assert.equal(result.calls.length, 1)
  assert(result.calls[0].args[0].endsWith('check-wasm.js'))
})

test('explicit skip still verifies the packaged WASM runtime', () => {
  const result = exercise({ env: { TRANFI_SKIP_NATIVE_BUILD: '1' } })
  assert.equal(result.status, 0)
  assert.equal(result.calls.length, 1)
  assert(result.calls[0].args[0].endsWith('check-wasm.js'))
})

test('missing or invalid packaged WASM remains fatal, including explicit skip', () => {
  for (const env of [{}, { TRANFI_SKIP_NATIVE_BUILD: '1' }]) {
    const result = exercise({ env, wasm: { status: 3, signal: null } })
    assert.equal(result.status, 3)
    assert.match(result.messages.join('\n'), /WASM.*status 3/)
    assert(!result.calls.some(call => call.args.includes('rebuild')))
  }
})

function staged(t, { env = {}, arch = 'x64', platform = 'linux', napi = '8',
  report = { getReport: () => ({ header: { glibcVersionRuntime: '2.28' } }) },
  reject = false, missing = false } = {}) {
  const packageRoot = fs.mkdtempSync(path.join(os.tmpdir(), 'tranfi-inst-'))
  t.after(() => fs.rmSync(packageRoot, { recursive: true, force: true }))
  const source = path.join(packageRoot, 'prebuilds/linux-x64/tranfi_napi.node')
  const target = path.join(packageRoot, 'build/Release/tranfi_napi.node')
  fs.mkdirSync(path.dirname(source), { recursive: true })
  if (!missing) fs.writeFileSync(source, 'test addon')
  let probe = false
  let build
  const status = installNative({
    packageRoot, env, arch, platform, napi, report,
    logger: { error: assert.fail, warn() {}, log() {} },
    spawn(command, args, options) {
      if (args[0].endsWith('check-native.js')) {
        assert.equal(fs.readFileSync(target, 'utf8'), 'test addon')
        assert(options.timeout > 0)
        probe = true
        if (reject) return { status: null, signal: 'SIGABRT' }
      }
      if (args.includes('rebuild')) {
        assert(!fs.existsSync(target))
        build = { args, env: options.env }
        return { status: 1, signal: null }
      }
      return { status: 0, signal: null }
    }
  })
  assert.equal(status, 0)
  return { probe, build, installed: fs.existsSync(target) }
}

test('probe the installed copy on compatible Node-API and glibc versions', t => {
  for (const env of [{}, { npm_config_build_from_source: 'false' },
    { npm_config_build_from_source: '0' }, { npm_config_target_arch: 'x64', npm_config_libc: 'glibc' }]) {
    assert.deepEqual(staged(t, { env }), { probe: true, installed: true, build: undefined })
  }
})

test('skip overrides source, and failed probes discard the copy before rebuilding', t => {
  const env = { npm_config_build_from_source: 'true', TRANFI_SKIP_NATIVE_BUILD: '1' }
  assert.deepEqual(staged(t, { env }), { probe: false, build: undefined, installed: false })
  const failed = staged(t, { reject: true })
  assert(failed.probe && failed.build && !failed.installed)
})

test('missing files, incompatible hosts and source requests use node-gyp', t => {
  for (const options of [{ missing: true }, { napi: '7' }, { arch: 'arm64' },
    { platform: 'darwin' }, { report: null }, { report: { getReport() { throw Error('unavailable') } } },
    ...[undefined, '2.27', '2.9', 'invalid'].map(glibcVersionRuntime => ({
      report: { getReport: () => ({ header: { glibcVersionRuntime } }) }
    })),
    ...['1', 'true', 'tranfi'].map(value => ({ env: { npm_config_build_from_source: value } }))]) {
    const result = staged(t, options)
    assert(result.build && !result.probe && !result.installed)
  }
})

test('foreign targets never select the host prebuild', t => {
  for (const key of ['npm_config_target_arch', 'npm_config_arch', 'npm_config_cpu']) {
    const result = staged(t, { env: { [key]: 'arm64' } })
    assert(!result.probe && !result.installed)
    assert(result.build.args.includes('--arch=arm64'))
  }
  for (const env of [{ npm_config_libc: 'musl' }, { npm_config_target_libc: 'musl' },
    { npm_config_os: 'darwin' }, { npm_config_target_platform: 'win32' },
    { npm_config_platform: 'darwin' }, { npm_config_runtime: 'electron' }]) {
    const result = staged(t, { env })
    assert(!result.probe && !result.installed)
  }
})

test('build jobs respect explicit settings, available CPUs and memory', t => {
  assert.equal(buildJobs({}, 64, 64 * 1024 ** 3), 8)
  assert.equal(buildJobs({}, 64, 1024 ** 3), 2)
  assert.equal(buildJobs({}, 1, 8 * 1024 ** 3), 1)
  assert.equal(buildJobs({}, 4, 0), 1)
  for (const env of [{ JOBS: '2' }, { npm_config_jobs: '3' },
    { npm_package_config_node_gyp_jobs: '4' }, { MAKEFLAGS: '-j2' },
    { MAKEFLAGS: '--jobserver-auth=3,4' }]) assert.equal(buildJobs(env, 4, 1), undefined)
  assert.equal(staged(t, { env: { JOBS: '3' }, missing: true }).build.env.JOBS, '3')
})
