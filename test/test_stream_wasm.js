const test = require('node:test')
const assert = require('node:assert/strict')
const createTranfi = require('../js/wasm')

test('DuckDB runs isolate files and release them after success or failure', async () => {
  const tf = await createTranfi()
  const files = new Map()
  const released = new Set()
  let closed = 0
  const dsl = 'csv | select input_data | csv'
  const db = {
    async registerFileBuffer(name, bytes) {
      assert(!files.has(name))
      files.set(name, structuredClone(bytes, { transfer: [bytes.buffer] }))
    },
    async dropFile(name) {
      assert(released.has(name), 'release the connection before dropping its file')
      assert(files.delete(name))
    },
    async connect() {
      let file
      return {
        async query(sql) {
          if (sql.startsWith('DESCRIBE SELECT * FROM read_csv')) return { toArray: () => [] }
          if (!file) {
            file = sql.match(/read_csv\('([^']+)'/)[1]
            assert(files.has(file))
            return
          }
          if (sql === 'DESCRIBE ' + tf.compileToSql(dsl)) return { toArray: () => [] }
          assert.equal(sql, tf.compileToSql(dsl))
          if (files.get(file)[0] === 0) throw new Error('query failed')
          return { schema: { fields: [{ name: 'a,b' }] }, toArray: () => [] }
        },
        async close() { released.add(file); ++closed }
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

test('DuckDB-WASM reports query and cleanup failures together', async () => {
  const tf = await createTranfi()
  const db = {
    async registerFileBuffer() {},
    async dropFile() { throw new Error('file is in use') },
    async connect() {
      return {
        async query() { throw new Error('cannot bind input') },
        async close() {}
      }
    }
  }
  await assert.rejects(tf.runDuckDB(db, 'csv | csv', 'x\n1\n'), e =>
    e.errors?.[0].message === 'cannot bind input' && e.errors[1].message === 'file is in use')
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

test('DuckDB-WASM binds zoned CSV columns to UTC before calendar operations', async () => {
  const tf = await createTranfi()
  const statements = []
  const db = {
    async registerFileBuffer() {},
    async dropFile() {},
    async connect() {
      return {
        async query(sql) {
          statements.push(sql)
          const fields = sql.startsWith('DESCRIBE SELECT * FROM read_csv')
            ? [{ column_name: 'a"b', column_type: 'TIMESTAMP WITH TIME ZONE' },
               { column_name: 'd', column_type: 'DATE' }]
            : []
          return { schema: { fields: [] }, toArray: () => fields.map(f => ({ toJSON: () => f })) }
        },
        async close() {}
      }
    }
  }
  await tf.runDuckDB(db, 'csv header=false | derive h=hour(col(col1)) | csv',
    '2024-02-29T23:59:59Z,2024-02-29\n')
  const view = statements.find(sql => sql.startsWith('CREATE TEMP VIEW'))
  assert.match(view, /input_data\(col1, col2\)/)
  assert.match(view, /REPLACE \(make_timestamp\(epoch_us\("a""b"\)\) AS "a""b"\)/)
  assert.equal(statements.filter(s => s.startsWith('DESCRIBE SELECT * FROM read_csv')).length, 1)
})

test('Wasm validates byte limits and bounds retained normalization storage', async () => {
  const tf = await createTranfi()
  assert.throws(() => tf.run('csv | csv', 'x\n1\n', { memory: '0B' }), /positive/)
  assert.throws(() => tf.run('csv | sort x | csv', 'x\n1\n', { spillDir: '/tmp' }), /not supported/)
  const before = tf._wasm.HEAPU8.buffer.byteLength
  const input = 'x\n' + '1\n2\n3\n'.repeat(1024)
  const result = tf.run('csv batch_size=1 | normalize x minmax | csv', input, { allowBlocking: true })
  assert.equal(result.outputText, 'x\n' + '0\n0.5\n1\n'.repeat(1024))
  assert.ok(tf._wasm.HEAPU8.buffer.byteLength - before < 16 * 1024 * 1024)
})

test('Wasm statistics preserve small differences and honor exact_limit', async () => {
  const tf = await createTranfi()
  const data = 'x\n1000000\n1000001\n1000002\n1000003\n1000004\n'
  const result = tf.run('csv | stats skewness,kurtosis | csv', data)
  const [, skew, kurt] = result.outputText.split('\n')[1].split(',')
  assert.ok(Math.abs(+skew) < 1e-14 && Math.abs(+kurt + 1.3) < 1e-14)
  const ordered = 'x\n' + '0\n'.repeat(50) + '1\n'.repeat(51)
  assert.equal(tf.run('csv | stats median exact_limit=101 | csv', ordered).outputText, 'column,median\nx,1\n')
  assert.throws(() => tf.run('csv | stats median exact_limit=100 | csv', ordered), /exact_limit/)
})

test('nested JSON keeps integer digits, fractional tokens and the sign of zero', async () => {
  const tf = await createTranfi()
  const nested = '{"n":9007199254740993,"d":[0.30000000000000004,-0]}'
  const input = '{"j":' + nested + '}\n'
  const { outputText } = tf.run('jsonl | json-extract j /n id type=int | jsonl safe_integers=true', input)
  assert.deepEqual(JSON.parse(outputText), { j: nested, id: '9007199254740993' })
  assert.equal(tf.run('csv | clip x min=1.0000000000000002 | csv', 'x\n0\n').outputText,
    'x\n1.0000000000000002\n')
})
