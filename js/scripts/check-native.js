'use strict'

// Run in a child so a loader error or a crash cannot abort npm install.
const addon = require('../build/Release/tranfi_napi.node')
const { hasNativePreparedTransforms, safeTransformLimits } = require('../src/transform')

if (addon.version() !== require('../package.json').version || !hasNativePreparedTransforms()) {
  throw new Error('incompatible Tranfi native addon')
}
safeTransformLimits()
