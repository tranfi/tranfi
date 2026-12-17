const test = require('node:test')
const assert = require('node:assert/strict')
const input = 'city,amount\na,10\na,30\nb,7\n'
const columns = [{ column: 'city', type: 'string' }, { column: 'amount', type: 'int' }]
const plan = args => ({ steps: [{ op: 'codec.csv.decode' }, { op: 'group-agg', args }, { op: 'codec.csv.encode' }] })
for (const engine of ['native', 'wasm']) {
  const get = () => engine === 'native' ? require('../js') : require('../js/wasm')()
  async function run(tf, p) {
    if (engine === 'native') return (await tf.pipeline(p.steps, { engine }).run({ input })).outputText
    let output = ''
    for await (const chunk of tf.stream(p, [new TextEncoder().encode(input)])) {
      if (chunk.channel === 'output') output += new TextDecoder().decode(chunk.data)
    }
    return output
  }
  test(engine + ': Group By means, counts and inferred names agree with execution', async () => {
    const tf = await get()
    for (const sorted of [false, true]) for (const [func, column, values] of [
      ['min', 'amount', [10, 7]], ['max', 'amount', [30, 7]],
      ['sum', 'amount', [40, 7]], ['avg', 'amount', [20, 7]], ['mean', 'amount', [20, 7]], ['count', '*', [2, 1]]
    ]) {
      const p = plan({ group_by: ['city'], aggs: [{ column, func }], sorted })
      const rows = (await run(tf, p)).trim().split('\n').map(line => line.split(','))
      assert.deepEqual(rows.slice(1).map(row => Number(row[1])), values)
      const inferred = await tf.inferSchema(p, columns)
      assert.deepEqual(inferred.steps[1].output.columns.map(c => c.column), rows[0])
      if (func === 'min' || func === 'max') assert.equal(inferred.steps[1].output.columns[1].type, 'int')
    }
  })
  test(engine + ': Group By rejects misspelled functions and columns', async () => {
    const tf = await get()
    for (const sorted of [false, true]) for (const [args, error] of [
      [{ group_by: ['city'], aggs: [{ column: 'amount', func: 'bogus' }] }, /bogus/],
      [{ group_by: ['city'], aggs: [{ column: 'nope', func: 'sum' }] }, /nope/],
      [{ group_by: ['nope'], aggs: [{ column: 'amount', func: 'sum' }] }, /nope/]
    ]) {
      const p = plan({ ...args, sorted })
      await assert.rejects(() => run(tf, p), error)
      await assert.rejects(async () => tf.inferSchema(p, columns), error)
    }
    for (const text of ['count', 'amount:bogus', 'amount:sum:total:ignored']) {
      await assert.rejects(async () => tf.parseDsl('csv | group-agg city ' + text + ' | csv'), /group-agg/)
    }
  })
}
