const test = require('node:test')
const assert = require('node:assert/strict')
const createTranfi = require('../js/wasm')

test('streamed preview records preserve dates and integers beyond JSON precision', async () => {
  const tf = await createTranfi(), parts = []
  const bytes = new TextEncoder().encode('date,timestamp,id\n2020-02-03,2020-02-03T04:05:06Z,9007199254740993\n')
  for await (const { channel, data } of tf.stream('csv | tee limit=1 | csv', [bytes])) if (channel === 'samples') parts.push(Buffer.from(data))
  assert.deepEqual(JSON.parse(Buffer.concat(parts).toString()).data, { date: '2020-02-03', timestamp: '2020-02-03T04:05:06Z', id: '9007199254740993' })
})

test('stream accepts a structured plan and waits for consumption before reading more input', async () => {
  const tf = await createTranfi()
  let reads = 0
  async function* input() {
    for (let i = 0; i < 3; i++) { reads++; yield new TextEncoder().encode(i ? '2\n'.repeat(2000) : 'x\n' + '1\n'.repeat(2000)) }
  }
  const plan = { steps: [{ op: 'codec.csv.decode' }, { op: 'head', args: { n: 4 } }, { op: 'codec.csv.encode' }] }
  const output = [], channels = new Set()
  for await (const { channel, data } of tf.stream(plan, input())) {
    const before = reads
    await new Promise(resolve => setTimeout(resolve, 5))
    assert.equal(reads, before, 'producer ran ahead of consumer')
    channels.add(channel)
    if (channel === 'output') output.push(Buffer.from(data))
  }
  assert.equal(Buffer.concat(output).toString(), 'x\n1\n1\n1\n1\n')
  assert.ok(channels.has('stats'))
})

test('stream cancellation, input failure and early consumer exit release the pipeline', async () => {
  const tf = await createTranfi()
  const original = tf.free.bind(tf)
  let freed = 0
  tf.free = handle => { freed++; return original(handle) }
  const bytes = new TextEncoder().encode('x\n' + '1\n'.repeat(2000))
  for await (const chunk of tf.stream('csv | csv', [bytes])) { if (chunk.channel === 'output') break }
  assert.equal(freed, 1)
  const controller = new AbortController()
  await assert.rejects(async () => {
    for await (const chunk of tf.stream('csv | csv', [bytes, bytes], { signal: controller.signal })) {
      controller.abort(new Error('user stopped'))
    }
  }, /user stopped/)
  assert.equal(freed, 2)
  async function* bad() { throw new Error('input failed') }
  await assert.rejects(async () => { for await (const chunk of tf.stream('csv | csv', bad())) void chunk }, /input failed/)
  assert.equal(freed, 3)
})
