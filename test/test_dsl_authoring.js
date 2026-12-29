const test = require('node:test')
const assert = require('node:assert/strict')

for (const name of ['native', 'wasm']) test(name + ': authoring parses the original stages without execution optimizations', async () => {
  const tf = name === 'native' ? require('../js') : await require('../js/wasm')()
  const source = 'csv | sort -x | head 2 | csv'
  const authored = JSON.parse(await tf.parseDsl(source))
  assert.deepEqual(authored.steps.map(step => step.op), ['codec.csv.decode', 'sort', 'head', 'codec.csv.encode'])
  assert.deepEqual(authored.steps[1].args, { columns: [{ name: 'x', desc: true }] })
  const compiled = JSON.parse(await tf.compileDsl(source))
  assert.deepEqual(compiled.steps.map(step => step.op), ['codec.csv.decode', 'top', 'codec.csv.encode'])
  assert.deepEqual(JSON.parse(await tf.parseDsl('csv | grep "a|b" name | csv')).steps[1].args, { pattern: 'a|b', column: 'name' })
  await assert.rejects(async () => tf.parseDsl(''), /empty pipeline/)
})

for (const name of ['native', 'wasm']) test(name + ': formatting keeps arguments and refuses unsupported values', async () => {
  const tf = name === 'native' ? require('../js') : await require('../js/wasm')()
  const shape = value => JSON.parse(value).steps.map(({ op, args }) => ({ op, args }))
  for (const source of [
    'csv | head 0 | csv', 'csv | sort -x | head 2 | csv',
    'csv | scan p25,p75 exact_limit=128 | csv', 'csv | stats exact_limit=256 | csv',
    'csv delimiter=";" header=false | rename col1=x | filter "x > 0" | csv',
    'csv | grep "a|b" name | csv', 'csv | sample 5 seed=0 | csv',
    'csv | derive y="x * 2" | select x,y | csv',
    'csv | group-agg label x:mean | csv', 'csv | window x 2 avg | csv',
    'csv | datetime date year,month | csv', 'csv | onehot label --drop | csv',
    'csv | split-data 0.7 --seed 0 | csv'
  ]) {
    const plan = await tf.parseDsl(source)
    const text = await tf.formatDsl(plan)
    assert.deepEqual(shape(await tf.parseDsl(text)), shape(plan), source + ' -> ' + text)
  }
  assert.equal(await tf.formatDsl({ steps: [{ op: 'codec.csv.decode' }, { op: 'head', args: { n: 0 } }, { op: 'codec.csv.encode' }] }), 'csv | head 0 | csv')
  for (const plan of [
    { steps: [{ op: 'filter', args: { expr: 'x > 0\u0000 ignored' } }] },
    { steps: [{ op: 'filter', args: { expr: 'x == "a|b"' } }] },
    { steps: [{ op: 'head', args: { n: 2, ignored: true } }] },
    { steps: [{ op: 'head', args: { n: 2 }, enabled: false }] },
    { steps: [{ op: 'head', args: { n: 2 } }], title: 'must not disappear' },
    { steps: [{ op: 'head', args: { n: 2.5 } }] }
  ]) await assert.rejects(async () => tf.formatDsl(plan), /lossless|unsupported/i)
  await assert.rejects(async () => tf.parseDsl('csv | grep "unclosed | csv'), /quote/)
  await assert.rejects(async () => tf.parseDsl('csv\u0000 | head 2 | csv'), /NUL/)
})
