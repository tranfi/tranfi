const test = require('node:test')
const assert = require('node:assert/strict')
const node = require('../js/src')
const createWasm = require('../js/wasm')
for (const engine of ['native', 'wasm']) {
  test(engine + ': Cast validates targets before reading data and propagates known columns', async () => {
    const tf = engine === 'wasm' ? await createWasm() : node
    const bad = 'csv infer=false | cast x=f64 | csv'
    const message = /cast.*f64.*'x'.*float64/
    assert.equal(JSON.parse(await tf.parseDsl(bad)).steps[1].args.mapping.x, 'f64')
    await assert.rejects(async () => tf.compileDsl(bad), message)
    await assert.rejects(async () => tf.compileToSql(bad), message)
    const source = [{ column: 'code', type: 'string' }, { column: 'x', type: 'string' }]
    const plan = { steps: [{ op: 'codec.csv.decode', args: { infer: false } },
      { op: 'cast', args: { mapping: { x: 'f64' } } }, { op: 'codec.csv.encode' }] }
    await assert.rejects(async () => tf.inferSchema(plan, source), message)
    plan.steps[1].args.mapping = { x: 'float64' }
    const result = await tf.inferSchema(plan, source)
    assert.deepEqual(result.steps[1].output, { known: true, columns: [source[0], { column: 'x', type: 'float' }] })
    assert.equal((await tf.inferSchema(plan)).steps[1].output.known, false)
    plan.steps[1].args.mapping = { missing: 'float' }
    await assert.rejects(async () => tf.inferSchema(plan, source), /cast.*column 'missing' not found/)
  })

  test(engine + ': header-only inspection preserves quoted names without inventing types', async () => {
    const tf = engine === 'wasm' ? await createWasm() : node
    const result = await tf.describe(new Blob(['\uFEFFx;"full\nname";"quote""d"\r\n']), { delimiter: ';' })
    assert.equal(result.rows, 0)
    assert.equal(result.sampled, false)
    assert.deepEqual(result.columns, ['x', 'full\nname', 'quote"d'].map(column => ({ column, type: 'unknown' })))
    assert.deepEqual((await tf.describe(new Blob([]))).columns, [])
  })
  test(engine + ': headerless inspection uses generated names and retains the first row', async () => {
    const tf = engine === 'wasm' ? await createWasm() : node
    const result = await tf.describe(new Blob(['1;2\n3;4\n']), { delimiter: ';', header: false })
    assert.equal(result.rows, 2)
    assert.deepEqual(result.columns.map(column => column.column), ['col1', 'col2'])
  })
  test(engine + ': describe bounds reads and uses C types, inference never runs transforms', async () => {
    const tf = engine === 'wasm' ? await createWasm() : node
    const data = new Blob(['x,y,label\r\n', '1,2.5,"line\r\nbreak"\r\n'.repeat(1000000)])
    let read = 0
    const input = { size: data.size, async read(offset, count) {
      read += count
      assert.ok(read <= 1024 * 1024)
      return new Uint8Array(await data.slice(offset, offset + count).arrayBuffer())
    } }
    const description = await tf.describe(input, { maxRows: 32, maxBytes: 1024 * 1024 })
    assert.deepEqual(description.columns.map(c => [c.column, c.type]), [['x', 'int'], ['y', 'float'], ['label', 'string']])
    assert.equal(description.rows, 32)
    assert.equal(description.sampled, true)
    assert.ok(read <= 65536)
    const plan = await tf.compileDsl('csv | rename x=z | filter "z > 100" | select z,y | csv')
    const result = await tf.inferSchema(plan, description.columns)
    assert.equal(result.steps[3].output.known, true)
    assert.deepEqual(result.steps[3].output.columns, [{ column: 'z', type: 'int' }, { column: 'y', type: 'float' }])
    // No categories are asserted from an uncomputed data-dependent operation.
    const dependent = await tf.inferSchema(await tf.compileDsl('csv | onehot label | csv'), description.columns)
    assert.equal(dependent.steps[1].output.known, false)
    await assert.rejects(async () => tf.inferSchema(plan, [{ column: 'x', type: 'not-a-type' }]), /schema/)
  })
  test(engine + ': bounded prefix does not flush a cut quoted record', async () => {
    const tf = engine === 'wasm' ? await createWasm() : node
    const data = new Blob(['x,y\n1,a\n2,"' + 'q'.repeat(128) + '"\n'])
    let read = 0
    const description = await tf.describe({ size: data.size, async read(offset, length) {
      read += length; assert.ok(read <= 32)
      return new Uint8Array(await data.slice(offset, offset + length).arrayBuffer())
    } }, { maxBytes: 32 })
    assert.equal(description.rows, 1)
    assert.deepEqual(description.columns.map(c => c.column), ['x', 'y'])
    assert.equal(description.sampled, true)
  })
}


for (const engine of ['native', 'wasm']) {
  test(engine + ': Diff describes its appended numeric output without running data', async () => {
    const tf = engine === 'native' ? node : await createWasm()
    const columns = [{ column: 'price', type: 'int' }, { column: 'label', type: 'string' }]
    for (const [dsl, result] of [['csv | diff price | csv', 'price_diff'], ['csv | diff price result=change | csv', 'change']]) {
      const plan = await tf.compileDsl(dsl)
      const inferred = await tf.inferSchema(plan, columns)
      assert.equal(inferred.steps[1].output.known, true)
      assert.deepEqual(inferred.steps[1].output.columns, [...columns, { column: result, type: 'float' }])
    }
  })
}
