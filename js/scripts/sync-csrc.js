'use strict'

const fs = require('fs')
const path = require('path')

const pkgDir = path.resolve(__dirname, '..')
const repoDir = path.resolve(pkgDir, '..')
const srcDir = path.join(repoDir, 'src')
const outDir = path.join(pkgDir, 'csrc')

if (!fs.existsSync(srcDir)) {
  console.log('sync-csrc: src/ not found (published package), skipping')
  process.exit(0)
}

fs.rmSync(outDir, { recursive: true, force: true })
fs.mkdirSync(outDir, { recursive: true })

function copySources(source, target) {
  for (const entry of fs.readdirSync(source, { withFileTypes: true })) {
    const from = path.join(source, entry.name)
    const to = path.join(target, entry.name)
    if (entry.isDirectory()) {
      fs.mkdirSync(to, { recursive: true })
      copySources(from, to)
    } else if (/\.(c|h)$/.test(entry.name) || entry.name.startsWith('LICENSE-')) {
      fs.copyFileSync(from, to)
    }
  }
}

copySources(srcDir, outDir)
