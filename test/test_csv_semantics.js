const test = require('node:test')
const assert = require('node:assert/strict')
const createTranfi = require('../js/wasm')
const rows = text => text.trim().split('\n').map(JSON.parse)
test('literal CSV decoding preserves headers, timestamps and category spelling', async () => {
  const tf = await createTranfi()
  const text = '001,0,true,time\n002,1,false,2020-01-01 00:00:00\n'
  const result = tf.run('csv header=false infer=false trim_ws=false | jsonl', text)
  assert.deepEqual(rows(result.outputText).map(Object.values), [
    ['001', '0', 'true', 'time'], ['002', '1', 'false', '2020-01-01 00:00:00']
  ])
})
test('CSV string columns keep IDs lexical while inferring other fields', async () => {
  const wasm = await createTranfi()
  const native = require('../js/src')
  const input = 'id,code,n\n001,1e2,1.5\n1,100,2\n'
  const expected = [{ id: '001', code: '1e2', n: 1.5 }, { id: '1', code: '100', n: 2 }]
  const step = native.codec.csv({ stringColumns: ['id', 'code'] })
  const result = await native.pipeline([step, native.codec.jsonlEncode()]).run({ input })
  assert.deepEqual(rows(result.outputText), expected)
  assert.deepEqual(rows(wasm.run('csv string_columns=id,code | jsonl', input).outputText), expected)
})
test('CSV type conflicts reject explicitly when requested and legacy null behavior remains available', async () => {
  const tf = await createTranfi()
  for (const bad of ['category', 'N/A', '1e-999']) {
    const text = 'x\n' + Array.from({ length: 1100 }, (_, i) => i === 1099 ? bad : i).join('\n')
    assert.throws(() => tf.run('csv strict=true type_errors=error | jsonl', text), /type.*column.*x/i)
    assert.equal(rows(tf.run('csv type_errors=null | jsonl', text).outputText).at(-1).x, null)
  }
})
test('JSONL safe integers preserve int64 identity for JS consumers without changing ordinary numbers', async () => {
  const tf = await createTranfi()
  const result = rows(tf.run('csv | jsonl safe_integers=true', 'id,x\n9007199254740993,1\n-9007199254740995,2').outputText)
  assert.deepEqual(result, [{ id: '9007199254740993', x: 1 }, { id: '-9007199254740995', x: 2 }])
})
test('histogram retains constant and initial observations and roundtrippable boundaries', async () => {
  const tf = await createTranfi()
  for (const values of [[7,7,7], [0,100], [100,0], [0,0,0,100], [1e12,1e12+1]]) {
    const row = rows(tf.run('csv | stats hist | jsonl', 'x\n'+values.join('\n')).outputText)[0]
    const [lo,hi,raw] = row.hist.split(':'), counts = raw.split(',').map(Number)
    assert.equal(counts.reduce((a,b)=>a+b,0),values.length)
    assert.ok(Number(hi)>Number(lo))
    const expected = counts.map(()=>0)
    for (const value of values) expected[Math.min(counts.length-1,Math.floor((value-Number(lo))/(Number(hi)-Number(lo))*counts.length))]++
    assert.deepEqual(counts,expected)
  }
})

test('CSV preserves IDs in mixed preview columns before JSON encoding', async () => {
  const wasm = await createTranfi()
  const native = require('../js/src')
  const ids = ['9007199254740992', '9007199254740993', '-0']
  const text = 'id\n' + ids.join('\n') + '\n'
  const preview = 'csv strict=true type_errors=error trim_ws=false | head 1000 | jsonl safe_integers=true'
  const expected = [ids[0], ids[1], 0]
  for (const batch of [1, 2, 1024]) {
    const plan = preview.replace('csv ', 'csv batch_size=' + batch + ' ')
    for (const result of [wasm.run(plan, text), await native.pipeline(plan).run({ input: text })]) {
      assert.deepEqual(rows(result.outputText).map(row => row.id), expected)
    }
    const reversed = 'id\n-0\n9007199254740993\n'
    assert.equal(wasm.run('csv batch_size=' + batch + ' | csv', reversed).outputText, 'id\n0\n9007199254740993\n')
  }
  assert.equal(wasm.run('csv infer=false | csv', text).outputText, text)
  assert.equal(native.codec.csv({ safeIntegers: true }).args.safe_integers, true)
  const unsafe = text.replace('-0\n', '1.5\n')
  for (const n of [0, 1500]) {
    const data = text.replace('-0\n', '1\n'.repeat(n) + '12e5\n')
    assert.throws(() => wasm.run('csv | unique id | csv', data, { allowBlocking: true }), /unsafe integer.*row 2/)
    await assert.rejects(native.pipeline('csv | unique id | csv').run({ input: data, allowBlocking: true }), /unsafe integer.*row 2/)
  }
  assert.throws(() => wasm.run(preview.replace('csv ', 'csv safe_integers=true '), unsafe), /unsafe integer.*row 1, column 1/)
  await assert.rejects(native.pipeline([native.codec.csv({ safeIntegers: true }),
    native.codec.csvEncode()]).run({ input: unsafe }), /unsafe integer/)
})

test('decimal CSV columns with wide numbers still support filters and statistics', async () => {
  const wasm = await createTranfi()
  const native = require('../js/src')
  const head = Array.from({ length: 500 }, (_, i) => i + 0.5)
  for (const wide of [2 ** 60, 123456789012345680000]) for (const n of [0, 1500]) {
    const file = 'x\n' + head.join('\n') + '\n' + '1.5\n'.repeat(n) + wide + '\n'
    const select = 'csv | filter "col(x) > 495" | jsonl'
    const stats = 'csv | stats count,max | jsonl'
    for (const result of [wasm.run(select, file), await native.pipeline(select).run({ input: file })]) {
      assert.deepEqual(rows(result.outputText).map(r => r.x), [...head.slice(-5), wide])
    }
    for (const result of [wasm.run(stats, file), await native.pipeline(stats).run({ input: file })]) {
      assert.deepEqual(rows(result.outputText), [{ column: 'x', count: 501 + n, max: wide }])
    }
  }
})

test('integer CSV accepts zero and widens on late prices on both runtimes', async () => {
  const wasm = await createTranfi()
  const native = require('../js/src')
  const prefix = 'x\n' + '1\n'.repeat(1500)
  const plan = 'csv strict=true type_errors=error trim_ws=false | stats count,sum | jsonl'
  for (const token of ['-0', '12.5', '12.5e-2']) {
    const file = prefix + token + '\n' + '2\n'.repeat(1100)
    for (const result of [wasm.run(plan, file), await native.pipeline(plan).run({ input: file })]) {
      assert.deepEqual(rows(result.outputText), [{ column: 'x', count: 2601, sum: 3700 + Number(token) }])
    }
  }
  const input = prefix + 'N/A\n'
  const pipeline = options => native.pipeline([native.codec.csv(options), native.codec.jsonlEncode()])
  await assert.rejects(pipeline().run({ input }), /type conflict.*row 1501/)
  assert.equal(rows((await pipeline({ typeErrors: 'null' }).run({ input })).outputText)[1500].x, null)
})

test('native and Wasm check exact integer promotion and positional CSV columns', async () => {
  const wasm = await createTranfi()
  const native = require('../js/src')
  for (const run of [
    async (plan, input) => wasm.run(plan, input),
    (plan, input) => native.pipeline(plan).run({ input })
  ]) {
    const data = 'x\n5\n100000000000000000000\n2.5\n'
    assert.deepEqual(rows((await run('csv | jsonl', data)).outputText).map(r => r.x), [5, 1e20, 2.5])
    await assert.rejects(run('csv | csv', data.replace('0\n2.', '1\n2.')), /unsafe integer.*row 2/)
    await assert.rejects(run('csv safe_integers=true | csv', data), /unsafe integer.*row 2/)
    const cities = 'city\n' + 'NY\n'.repeat(1024) + 'LA\n'
    await assert.rejects(run('csv | onehot city | csv', cities), /csv.*columns changed/)
    const fixed = await run('csv | onehot city categories=NY,LA --drop | csv', cities)
    assert.equal(fixed.outputText, 'city_NY,city_LA\n' + '1,0\n'.repeat(1024) + '0,1\n')
  }
})
