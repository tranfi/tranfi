'use strict'

const { test } = require('node:test')
const assert = require('node:assert/strict')
const native = require('../js/src/index.js')
const createWasm = require('../js/wasm/index.js')
const vectors = require('./vectors/prepared_transform_v1.json')

function table(data) { return { rows: data.length, columns: [{ data }] } }

function fitted(tf, name, dtype, values) {
  const schema = [{ id: 'x0', dtype }]
  const recipe = tf.TransformRecipe.fromJSON(vectors.recipes[name])
  const analyzer = recipe.analyzer(schema)
  try {
    analyzer.push(table(values))
    return { schema, plan: analyzer.finalize() }
  } finally { analyzer.close(); recipe.close() }
}

function dense(csr) {
  assert.ok(csr.data instanceof Float64Array)
  assert.ok(csr.indices instanceof Int32Array)
  assert.ok(csr.indptr instanceof Int32Array)
  assert.equal(csr.indptr.length, csr.rows + 1)
  assert.equal(csr.indptr[0], 0)
  assert.equal(csr.indptr[csr.rows], csr.data.length)
  const result = new Float64Array(csr.rows * csr.columns)
  for (let row = 0; row < csr.rows; row++) {
    let previous = -1
    for (let i = csr.indptr[row]; i < csr.indptr[row + 1]; i++) {
      assert.ok(csr.indices[i] > previous && csr.indices[i] < csr.columns)
      previous = csr.indices[i]
      result[row * csr.columns + previous] = csr.data[i]
    }
  }
  return result
}

for (const [name, backend] of [['native', async () => native], ['wasm', createWasm]]) {
  test(`${name}: sparse categorical output matches the same immutable dense plan`, async () => {
    const tf = await backend()
    for (const dtype of ['float64', 'utf8']) {
      const values = dtype === 'utf8' ? ['c', 'a', 'b', 'a'] : Float64Array.of(3, 1, 2, 1)
      const { schema, plan } = fitted(tf, 'categorical_none_onehot_all_zero', dtype, values)
      const restored = tf.TransformPlan.fromBytes(plan.toBytes())
      const apply = restored.apply(schema)
      try {
        const input = table(dtype === 'utf8' ? ['b', 'unseen', 'a'] : Float64Array.of(2, 99, 1))
        const output = apply.runCSR(input)
        assert.deepEqual([...output.indptr], [0, 1, 1, 2])
        assert.deepEqual(dense(output), apply.run(input).data)
        assert.deepEqual(plan.toBytes(), restored.toBytes())
      } finally { apply.close(); restored.close(); plan.close() }
    }
  })

  test(`${name}: sparse numeric output retains missing values and signed zero`, async () => {
    const tf = await backend()
    const { schema, plan } = fitted(tf, 'numeric_none_none', 'float64', Float64Array.of(-1, 1))
    const apply = plan.apply(schema)
    try {
      const input = table(Float64Array.of(0, -0, NaN, -2, 4))
      const output = apply.runCSR(input)
      assert.deepEqual(dense(output), apply.run(input).data)
      assert.equal(output.data.length, 4)
      assert.ok(Object.is(output.data[0], -0))
      assert.deepEqual([...apply.runCSR(table(new Float64Array(0))).indptr], [0])
    } finally { apply.close(); plan.close() }
  })

  test(`${name}: sparse one-hot output fits an allocation budget that excludes dense output`, async () => {
    const tf = await backend()
    const values = Float64Array.from({ length: 2048 }, (_, i) => i % 1024)
    const { schema, plan } = fitted(tf, 'categorical_none_onehot_all_zero', 'float64', values)
    const apply = plan.apply(schema, { limits: { maxAllocationBytes: 65536 } })
    try {
      const output = apply.runCSR(table(values))
      assert.equal(output.rows, 2048)
      assert.equal(output.columns, 1024)
      assert.equal(output.data.length, 2048)
      assert.equal(output.data.byteLength + output.indices.byteLength + output.indptr.byteLength, 32772)
      assert.throws(() => apply.run(table(values)), error => error.code === 104)
    } finally { apply.close(); plan.close() }
  })

  test(`${name}: sparse output obeys logical element limits and terminal domain failures`, async () => {
    const tf = await backend()
    const { schema, plan } = fitted(tf, 'numeric_none_none', 'float64', Float64Array.of(0, 1))
    let apply = plan.apply(schema, { limits: { maxOutputElementsPerCall: 1 } })
    try {
      assert.throws(() => apply.runCSR(table(Float64Array.of(0, 1))), error => error.code === 104)
      assert.throws(() => apply.runCSR(table(Float64Array.of(0))), error => error.code === 112)
    } finally { apply.close() }
    apply = plan.apply(schema)
    try {
      assert.throws(() => apply.runCSR(table(Float64Array.of(Infinity))), error => error.code === 107)
      assert.throws(() => apply.runCSR(table(Float64Array.of(0))), error => error.code === 112)
    } finally { apply.close(); plan.close() }
  })

  test(`${name}: mixed numeric, binary and string one-hot columns keep sorted CSR indices`, async () => {
    const tf = await backend()
    const spec = structuredClone(vectors.recipes.numeric_none_none)
    const binary = structuredClone(vectors.recipes.categorical_none_onehot_error.columns[0])
    binary.sourceId = 'x1'
    binary.categorical.encode.op = 'onehot_binary'
    const strings = structuredClone(vectors.recipes.categorical_mode_onehot_other.columns[0])
    strings.sourceId = 'x2'
    spec.columns.push(binary, strings)
    const schema = [{ id: 'x0', dtype: 'float64' }, { id: 'x1', dtype: 'float64' }, { id: 'x2', dtype: 'utf8' }]
    const input = { rows: 4, columns: [
      { data: Float64Array.of(-0, 0, NaN, -2) },
      { data: Float64Array.of(0, 1, 0, 1) },
      { data: ['a', 'b', 'b', 'a'] }
    ] }
    const recipe = tf.TransformRecipe.fromJSON(spec)
    const analyzer = recipe.analyzer(schema)
    let plan, apply
    try {
      analyzer.push(input)
      plan = analyzer.finalize()
      apply = plan.apply(schema)
      const output = apply.runCSR(input)
      assert.equal(output.columns, 5)
      assert.deepEqual(dense(output), apply.run(input).data)
      input.columns[2].data[0] = 'unseen'
      assert.deepEqual(dense(apply.runCSR(input)), apply.run(input).data)
      input.columns[1].data[0] = 99
      assert.throws(() => apply.runCSR(input), error => error.code === 108)
      assert.throws(() => apply.runCSR(input), error => error.code === 112)
    } finally { apply?.close(); plan?.close(); analyzer.close(); recipe.close() }
  })
}

test('Worker transfers CSR arrays and preserves the dense default', async () => {
  const { Worker } = require('node:worker_threads')
  const { createWorkerClient } = require('../js/wasm/worker.js')
  const worker = new Worker(require.resolve('../js/wasm/worker.js'))
  const client = createWorkerClient(worker, { terminateOnDispose: true })
  try {
    const schema = [{ id: 'x0', dtype: 'float64' }]
    const input = table(Float64Array.of(0, 1, 2, 0))
    const bytes = await client.analyzeTransform(vectors.recipes.categorical_none_onehot_all_zero, schema, [input])
    const sparse = await client.applyTransform(bytes, schema, input, { output: 'csr' })
    const ordinary = await client.applyTransform(bytes, schema, input)
    assert.deepEqual(dense(sparse), ordinary.data)
    await assert.rejects(client.applyTransform(bytes, schema, input, { output: 'automatic' }), error => error.code === 100)
  } finally { await client.dispose() }
})
