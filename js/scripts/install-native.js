'use strict'

const { spawnSync } = require('child_process')
const fs = require('fs')
const os = require('os')
const path = require('path')

function buildJobs(env, cpus, availableBytes) {
  // Leave explicit limits and an inherited make jobserver in control.
  if (env.JOBS || env.npm_config_jobs || env.npm_package_config_node_gyp_jobs ||
      /(?:^|\s)(?:-j|--jobs|--jobserver-)/.test(env.MAKEFLAGS)) return undefined
  return Math.max(1, Math.min(8, cpus, Math.floor(availableBytes / (512 * 1024 ** 2))))
}

function glibcVersion(report) {
  try {
    return report?.getReport?.()?.header?.glibcVersionRuntime
  } catch {
    return undefined
  }
}

function compatibleGlibc(version) {
  const match = /^(\d+)\.(\d+)(?:\.\d+)?$/.exec(version)
  return match && (+match[1] > 2 || (+match[1] === 2 && +match[2] >= 28))
}

function tryPrebuild(packageRoot, execPath, spawn, logger) {
  const source = path.join(packageRoot, 'prebuilds/linux-x64/tranfi_napi.node')
  if (!fs.existsSync(source)) return false
  const destination = path.join(packageRoot, 'build/Release/tranfi_napi.node')
  try {
    fs.mkdirSync(path.dirname(destination), { recursive: true })
    fs.copyFileSync(source, destination, fs.constants.COPYFILE_EXCL)
    const probe = spawn(execPath, [path.join(packageRoot, 'scripts/check-native.js')], {
      cwd: packageRoot, stdio: 'pipe', timeout: 10000
    })
    if (successful(probe)) return true
  } catch {
    // A copy or process startup failure can still use the source distribution.
  }
  fs.rmSync(destination, { force: true })
  logger.warn('tranfi: prebuilt addon unavailable, trying a source build')
  return false
}

function describeFailure(label, result, logger) {
  if (result && result.error) {
    logger.error(`tranfi: ${label} failed: ${result.error.message}`)
  } else if (result && result.signal) {
    logger.error(`tranfi: ${label} terminated by signal ${result.signal}`)
  } else {
    logger.error(`tranfi: ${label} exited with status ${result ? result.status : 'unknown'}`)
  }
}

function successful(result) {
  return Boolean(result) && result.error === undefined && result.signal === null
    && result.status === 0
}

function installNative({
  env = process.env,
  execPath = process.execPath,
  platform = process.platform,
  arch = process.arch,
  napi = process.versions.napi,
  report = process.report,
  spawn = spawnSync,
  logger = console,
  packageRoot = path.resolve(__dirname, '..')
} = {}) {
  // Installation must leave a working portable runtime even if native fails.
  const wasmResult = spawn(execPath, [path.join(packageRoot, 'scripts/check-wasm.js')], {
    cwd: packageRoot,
    encoding: 'utf8',
    stdio: 'pipe'
  })
  if (!successful(wasmResult)) {
    describeFailure('packaged WASM validation', wasmResult, logger)
    if (wasmResult && wasmResult.stderr) logger.error(wasmResult.stderr.trim())
    return Number.isInteger(wasmResult && wasmResult.status) && wasmResult.status !== 0
      ? wasmResult.status
      : 1
  }

  // npm rebuild may reuse a previous installation. The runtime checks both paths.
  for (const directory of ['Release', 'Debug']) {
    fs.rmSync(path.join(packageRoot, 'build', directory, 'tranfi_napi.node'), { force: true })
  }
  if (env.TRANFI_SKIP_NATIVE_BUILD === '1' || platform === 'win32') {
    logger.warn('tranfi: using packaged WASM; native addon build skipped')
    return 0
  }

  // node-gyp supports a target architecture, but cannot select a foreign OS or libc.
  const libc = platform === 'linux' ? glibcVersion(report) : undefined
  const otherPlatform = [env.npm_config_target_platform, env.npm_config_platform, env.npm_config_os]
    .some(value => value && value !== platform)
  const otherLibc = [env.npm_config_target_libc, env.npm_config_libc]
    .some(value => value && (libc ? value !== 'glibc' : value !== 'musl'))
  if (otherPlatform || otherLibc) {
    logger.warn('tranfi: foreign platform or libc requested, using packaged WASM')
    return 0
  }
  const targets = [env.npm_config_target_arch, env.npm_config_arch, env.npm_config_cpu]
  const targetArch = targets.find(value => value && value !== arch)
  const source = env.npm_config_build_from_source
  if (platform === 'linux' && arch === 'x64' && !targetArch && Number(napi) >= 8 &&
      (!env.npm_config_runtime || env.npm_config_runtime === 'node') &&
      (!source || /^(false|0|no)$/i.test(source)) && compatibleGlibc(libc) &&
      tryPrebuild(packageRoot, execPath, spawn, logger)) {
    logger.log('tranfi: using prebuilt Linux x64 native addon')
    return 0
  }

  const syncResult = spawn(execPath, [path.join(packageRoot, 'scripts/sync-csrc.js')], {
    cwd: packageRoot,
    stdio: 'inherit'
  })
  if (!successful(syncResult)) {
    describeFailure('C-source synchronization', syncResult, logger)
    return Number.isInteger(syncResult && syncResult.status) && syncResult.status !== 0
      ? syncResult.status
      : 1
  }

  const nodeGyp = env.npm_config_node_gyp || 'node-gyp'
  const nodeGypIsScript = /\.[cm]?js$/i.test(nodeGyp)
  const buildCommand = nodeGypIsScript ? execPath : nodeGyp
  const buildArgs = nodeGypIsScript ? [nodeGyp, 'rebuild'] : ['rebuild']
  if (targetArch) buildArgs.push('--arch=' + targetArch)
  const available = process.availableMemory?.() ?? Math.min(os.freemem(), process.constrainedMemory?.() || Infinity)
  const jobs = buildJobs(env, os.availableParallelism?.() ?? 1, available)
  if (env.npm_config_foreground_scripts === 'true') {
    logger.log('tranfi: building native addon' + (jobs ? ' (up to ' + jobs + ' jobs)' : ''))
  }
  const buildResult = spawn(buildCommand, buildArgs, {
    cwd: packageRoot,
    encoding: 'utf8',
    env: jobs ? { ...env, JOBS: String(jobs) } : env,
    stdio: env.npm_config_foreground_scripts === 'true' ? 'inherit' : 'pipe',
    shell: platform === 'win32' && !nodeGypIsScript
  })
  if (!successful(buildResult)) {
    logger.warn(
      'tranfi: native addon build unavailable; using packaged WASM. ' +
      "Prepared transforms: require('tranfi/wasm'). Run npm run build:native for diagnostics."
    )
    return 0
  }

  return 0
}

if (require.main === module) {
  process.exitCode = installNative()
}

module.exports = { buildJobs, installNative }
