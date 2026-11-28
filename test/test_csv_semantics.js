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
test('CSV type conflicts reject explicitly when requested and legacy null behavior remains available', async () => {
  const tf = await createTranfi()
  for (const bad of ['category', '1.5']) {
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
