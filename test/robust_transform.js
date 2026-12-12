'use strict'

const assert = require('node:assert/strict')
const vectors = require('./vectors/prepared_transform_v1.json')
const { schema, table } = require('./fixed_transform')

function check(backend) {
  const artifacts = []
  const u = Number.MIN_VALUE
  for (const [name, op, train, probe, expected] of [
    ['numeric_median_zero_none', 'robust', [u, 2 * u, 3 * u, 5 * u], [u, 3 * u, 5 * u], [-0.5, 0.5, 1.5]],
    ['numeric_median_zero_none', 'robust_smooth', [0, 1e-40, 2e-40], [-1e300, 1e300], [-3, 3]],
    ['numeric_median_zero_none', 'robust_smooth', [0, 0, 0, 0, 10], [0, 5, 10, 1e100], [0, 3 / Math.sqrt(10), 6 / Math.sqrt(13), 3]],
    ['numeric_median_zero_none', 'robust', [0, 1, 2, 3, 100], [0, 2, 100], [-1, 0, 49]],
    ['numeric_median_zero_none', 'robust', [0, 1e-40, 2e-40], [0, 1e-40, 2e-40], [-1, 0, 1]],
    ['categorical_none_onehot_all_zero', 'onehot_binary', [1, 2], [1, 2, 9, NaN], [1, -1, 0, 0]]
  ]) {
    const spec = structuredClone(vectors.recipes[name])
    const column = spec.columns[0]
    if (op === 'onehot_binary') column.categorical.encode.op = op
    else column.numeric.normalize.op = op
    const recipe = backend.TransformRecipe.fromJSON(spec)
    const analyzer = recipe.analyzer(schema)
    let plan, restored, apply
    try {
      for (const value of train) analyzer.push(table([value]))
      plan = analyzer.finalize()
      const bytes = Buffer.from(plan.toBytes())
      restored = backend.TransformPlan.fromBytes(bytes)
      assert.deepEqual(Buffer.from(restored.toBytes()), bytes)
      apply = restored.apply(schema)
      const actual = Array.from(apply.run(table(probe)).data)
      assert.equal(actual.length, expected.length)
      actual.forEach((x, i) => assert(Math.abs(x - expected[i]) < 1e-13))
      artifacts.push(bytes)
    } finally {
      for (const handle of [apply, restored, plan, analyzer, recipe]) handle?.close()
    }
  }
  return artifacts
}
module.exports = { check }
