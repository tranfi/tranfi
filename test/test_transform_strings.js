'use strict'

const { test } = require('node:test')
const assert = require('node:assert/strict')
const native = require('../js/src/index.js')
const createWasm = require('../js/wasm/index.js')
const vectors = require('./vectors/prepared_transform_v1.json')

const schema = [{ id: 'x0', dtype: 'utf8' }]
const table = (data, validity) => ({ rows: data.length, columns: [{ data,
  ...(validity === undefined ? {} : { validity: Uint8Array.of(validity) }) }] })

test('fixed UTF-8 categories preserve byte order and produce identical native and WASM plans', async () => {
  const spec = structuredClone(vectors.recipes.categorical_mode_onehot_all_zero)
  const categories = ['', '東京', '\ue000', '😀'].map(v => ({ t: 'str', v }))
  spec.columns[0].categorical.encode.categories = categories
  const plans = []
  for (const tf of [native, await createWasm()]) {
    const recipe = tf.TransformRecipe.fromJSON(spec)
    const analyzer = recipe.analyzer(schema)
    let plan, loaded, apply
    try {
      analyzer.push({ rows: 4, columns: [{ data: ['😀', '東京', 'X', 'X'], validity: undefined }] })
      plan = analyzer.finalize()
      analyzer.close()
      recipe.close()
      plans.push(Buffer.from(plan.toBytes()))
      loaded = tf.TransformPlan.fromBytes(plans[0])
      assert.deepEqual(JSON.parse(Buffer.from(loaded.schemaJSON()).toString()).map(f => f.category), categories)
      apply = loaded.apply(schema)
      const result = apply.run(table(['\ue000', 'X', null, ''], 11))
      assert.deepEqual([...result.data], [0, 0, 1, 0, 0, 0, 0, 0, 0, 1, 0, 0, 1, 0, 0, 0])
    } finally { for (const item of [apply, loaded, plan, analyzer, recipe]) item?.close() }
  }
  assert.deepEqual(plans[0], plans[1])
})

for (const [name, backend] of [['native', async () => native], ['wasm', createWasm]]) {
  test(`${name}: UTF-8 dictionaries survive TFTR reload and handle missing/unseen values`, async () => {
    const tf = await backend()
    const recipe = tf.TransformRecipe.fromJSON(vectors.recipes.categorical_mode_onehot_all_zero)
    const analyzer = recipe.analyzer(schema)
    let plan, restored, apply
    try {
      analyzer.push(table(['South', 'North', 'South', 'é', null], 15))
      plan = analyzer.finalize()
      const bytes = plan.toBytes()
      plan.close()
      analyzer.close()
      restored = tf.TransformPlan.fromBytes(bytes)
      apply = restored.apply(schema)
      const output = apply.run(table(['North', 'South', null, 'unseen', 'é'], 27))
      assert.equal(output.rows, 5)
      assert.equal(output.columns, 3)
      assert.deepEqual([...output.data], [1, 0, 0, 0, 1, 0, 0, 1, 0, 0, 0, 0, 0, 0, 1])
      assert.deepEqual(JSON.parse(Buffer.from(restored.schemaJSON()).toString()).map(field => field.category), [
        { t: 'str', v: 'North' }, { t: 'str', v: 'South' }, { t: 'str', v: 'é' }
      ])
    } finally {
      for (const item of [apply, restored, plan, analyzer, recipe]) item?.close()
    }
  })

  test(`${name}: UTF-8 category caps and malformed text are rejected`, async () => {
    const tf = await backend()
    const recipe = tf.TransformRecipe.fromJSON(vectors.recipes.categorical_none_label_error)
    for (const [data, limits, pattern, code] of [
      [['a', 'b', 'c'], { maxCategoriesPerColumn: 2 }, /categor/],
      [['long'], { maxStringBytes: 3 }, /string|UTF-8|byte/],
      [['a\u0000b'], {}, /NUL/, 100],
      [['\ud800'], {}, /surrogate/, 100]
    ]) {
      const analyzer = recipe.analyzer(schema, { limits })
      try {
        assert.throws(() => analyzer.push(table(data)), error => {
          assert.match(error.message, pattern)
          if (code !== undefined) assert.equal(error.code, code)
          return true
        })
      }
      finally { analyzer.close() }
    }
    recipe.close()
  })
  test(`${name}: string label unknown policies and all-missing fallback are portable`, async () => {
    const tf = await backend()
    for (const unknown of ['error', 'sentinel']) {
      const spec = structuredClone(vectors.recipes.categorical_none_label_error)
      spec.columns[0].categorical.encode.unknown = unknown
      spec.columns[0].categorical.encode.sentinelLabel = unknown === 'sentinel' ? -1 : null
      const recipe = tf.TransformRecipe.fromJSON(spec)
      const analyzer = recipe.analyzer(schema)
      let plan, apply
      try {
        analyzer.push(table(['😀', 'North', '😀']))
        plan = analyzer.finalize()
        apply = plan.apply(schema)
        if (unknown === 'error') assert.throws(() => apply.run(table(['unseen'])), /unknown|categor/i)
        else assert.deepEqual([...apply.run(table(['😀', 'unseen', 'North'])).data], [1, -1, 0])
      } finally { for (const item of [apply, plan, analyzer, recipe]) item?.close() }
    }
    const spec = structuredClone(vectors.recipes.categorical_mode_onehot_all_zero)
    spec.columns[0].categorical.impute.allMissing = 'zero'
    const recipe = tf.TransformRecipe.fromJSON(spec)
    const analyzer = recipe.analyzer(schema)
    let plan, restored, apply
    try {
      analyzer.push(table([null], 0))
      plan = analyzer.finalize()
      restored = tf.TransformPlan.fromBytes(plan.toBytes())
      apply = restored.apply(schema)
      assert.deepEqual([...apply.run(table(['', null, 'other'], 5)).data], [1, 1, 0])
    } finally { for (const item of [apply, restored, plan, analyzer, recipe]) item?.close() }
  })

}

test('missing indicators distinguish masked values from unknown categories across runtimes', async () => {
  const spec = structuredClone(vectors.recipes.categorical_mode_label_sentinel)
  spec.columns[0].missingIndicator = true
  const plans = []
  for (const tf of [native, await createWasm()]) {
    const recipe = tf.TransformRecipe.fromJSON(spec)
    const analyzer = recipe.analyzer(schema)
    let plan, loaded, apply
    try {
      analyzer.push(table(['é', 'é', 'a']))
      plan = analyzer.finalize()
      plans.push(Buffer.from(plan.toBytes()))
      loaded = tf.TransformPlan.fromBytes(plans[0])
      assert.deepEqual(JSON.parse(Buffer.from(loaded.schemaJSON()).toString()).map(f => f.role),
        ['missing', 'label'])
      apply = loaded.apply(schema)
      assert.throws(() => apply.run(table([, 'new', null], 2)), { code: 100, message: /must be strings/ })
      const input = table([null, 'new', null], 2)
      const sentinel = spec.columns[0].categorical.encode.sentinelLabel
      assert.deepEqual([...apply.run(input).data], [1, 1, 0, sentinel, 1, 1])
      const sparse = apply.runCSR(input)
      assert.deepEqual([...sparse.indices], [0, 1, 1, 0, 1])
      assert.deepEqual([...sparse.data], [1, 1, sentinel, 1, 1])
    } finally { for (const item of [apply, loaded, plan, analyzer, recipe]) item?.close() }
  }
  assert.deepEqual(plans[0], plans[1])
})
