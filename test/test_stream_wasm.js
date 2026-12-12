const test = require('node:test')
const assert = require('node:assert/strict')
const createTranfi = require('../js/wasm')

test('DuckDB runs isolate files and release them after success or failure', async () => {
  const tf = await createTranfi()
  const files = new Map()
  let closed = 0
  const dsl = 'csv | select input_data | csv'
  const db = {
    async registerFileBuffer(name, bytes) {
      assert(!files.has(name))
      files.set(name, structuredClone(bytes, { transfer: [bytes.buffer] }))
    },
    async dropFile(name) { assert(files.delete(name)) },
    async connect() {
      let file
      return {
        async query(sql) {
          if (!file) {
            file = sql.match(/read_csv\('([^']+)'/)[1]
            assert(files.has(file))
            return
          }
          assert.equal(sql, tf.compileToSql(dsl))
          if (files.get(file)[0] === 0) throw new Error('query failed')
          return { schema: { fields: [{ name: 'a,b' }] }, toArray: () => [] }
        },
        async close() { ++closed }
      }
    }
  }
  const input = new TextEncoder().encode('input_data\n123\n')
  const [a, b] = await Promise.all([tf.runDuckDB(db, dsl, input), tf.runDuckDB(db, dsl, input)])
  assert.equal(new TextDecoder().decode(input), 'input_data\n123\n')
  assert.equal(a.outputText, '"a,b"\n')
  assert.equal(b.outputText, a.outputText)
  await assert.rejects(tf.runDuckDB(db, dsl, new Uint8Array([0])), /query failed/)
  assert.equal(files.size, 0)
  assert.equal(closed, 3)
})

test('DuckDB-WASM keeps text fields until explicit casts', async () => {
  const tf = await createTranfi()
  let view
  const db = {
    async registerFileBuffer() {},
    async dropFile() {},
    async connect() {
      return {
        async query(sql) {
          if (!view) view = sql
          else return { schema: { fields: [] }, toArray: () => [] }
        },
        async close() {}
      }
    }
  }
  await tf.runDuckDB(db, 'csv infer=false | cast x=float64 | csv', 'code,x\n1.00,2.5\n1,4\n')
  assert.match(view, /all_varchar=true/i)
})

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
