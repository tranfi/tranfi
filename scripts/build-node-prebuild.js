'use strict'

// Build in manylinux_2_28 after syncing js/csrc. Use the same sources and
// Node-API version as node-gyp, without inheriting host CPU optimizations.
const { execFileSync } = require('node:child_process')
const { createHash } = require('node:crypto')
const fs = require('node:fs')
const path = require('node:path')

process.chdir(path.join(__dirname, '../js'))
const target = JSON.parse(fs.readFileSync('binding.gyp')).targets[0]
const output = 'prebuilds/linux-x64/tranfi_napi.node'
const stamp = output + '.sha256'

function fingerprint() {
  const hash = createHash('sha256')
  const sources = fs.readdirSync('csrc', { recursive: true, withFileTypes: true })
    .filter(entry => entry.isFile())
    .map(entry => path.join(entry.parentPath, entry.name)).sort()
  for (const file of ['binding.gyp', 'napi_api.c', 'napi_transform.c', 'napi_transform.h',
    'package.json', ...sources, output]) {
    hash.update(file).update('\0').update(fs.readFileSync(file))
  }
  return hash.digest('hex')
}

if (process.argv[2] === '--check') {
  if (fingerprint() !== fs.readFileSync(stamp, 'utf8')) {
    throw new Error('stale native addon, rerun scripts/build-node-prebuild.js in manylinux_2_28')
  }
} else {
  if (process.platform !== 'linux' || process.arch !== 'x64' ||
      process.report.getReport().header.glibcVersionRuntime !== '2.28') {
    throw new Error('build the Linux x64 addon in manylinux_2_28')
  }
  const include = process.argv[2] || path.resolve(path.dirname(process.execPath), '../include/node')
  fs.mkdirSync(path.dirname(output), { recursive: true })
  execFileSync('gcc', [
    '-shared', '-fPIC', '-O3', '-march=x86-64', '-mtune=generic', '-fno-omit-frame-pointer',
    '-D_FILE_OFFSET_BITS=64', '-D_LARGEFILE_SOURCE', '-DBUILDING_NODE_EXTENSION',
    '-DNODE_GYP_MODULE_NAME=' + target.target_name, '-I' + include, '-pthread',
    ...target.defines.map(value => '-D' + value.replace('<(target_arch)', process.arch)),
    ...target.include_dirs.map(dir => '-I' + dir), ...target.cflags,
    '-Wl,-z,relro,-z,now', '-o', output, ...target.sources, '-lm'
  ], { stdio: 'inherit' })
  execFileSync('strip', ['--strip-unneeded', output])
  const dynamic = execFileSync('readelf', ['-d', output], { encoding: 'utf8' })
  if (/RPATH|RUNPATH/.test(dynamic)) throw new Error('unexpected addon library search path')
  const addon = require(path.resolve(output))
  if (addon.version() !== require('../js/package.json').version) throw new Error('wrong addon version')
  addon.transformSafeLimits()
  fs.writeFileSync(stamp, fingerprint())
  console.log(output, fs.statSync(output).size, 'bytes')
}
