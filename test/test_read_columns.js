const test = require('node:test')
const assert = require('node:assert/strict')
const native = require('../js/src')
const createWasm = require('../js/wasm')
for (const engine of ['native', 'wasm']) {
  test(engine + ': short reads, byte budgets and known EOF', async () => {
    const tf = engine === 'native' ? native : await createWasm()
    const bytes = Buffer.from('\uFEFFcity\n東京\nParis')
    const source = { size: bytes.length, read: offset => bytes.subarray(offset, offset + 1) }
    const table = await tf.readColumns(source)
    assert.deepEqual(table.columns[0].data, ['東京', 'Paris'])
    for (const input of [source, bytes, bytes.toString(), new Blob([bytes])]) {
      const sample = await tf.describe(input, { maxBytes: bytes.length })
      assert.equal(sample.rows, 2)
      assert.equal(sample.sampled, false)
    }
    const partial = await tf.describe(bytes, { maxBytes: bytes.length - 1 })
    assert.equal(partial.rows, 1)
    assert.equal(partial.sampled, true)
    async function *unknownSize() { yield bytes }
    const limited = await tf.describe(unknownSize(), { maxBytes: bytes.length })
    assert.equal(limited.rows, 1)
    assert.equal(limited.sampled, true)
    for (const result of [new Uint8Array(0), bytes, 'abc']) {
      await assert.rejects(tf.readColumns({ size: 4, read: () => result }), /read/i)
    }
  })
  test(engine + ': selected typed columns retain identity without whole-file reads', async () => {
    const tf = engine === 'native' ? native : await createWasm()
    const file = new Blob(['\uFEFF001,x,label,unused\r\n', '9007199254740993,2.5,001,"line\r\nbreak"\r\n', '4,,NA,text\r\n'])
    file.text = file.arrayBuffer = () => { throw Error('whole read') }
    const table = await tf.readColumns(file, { columns: ['label', 'x', '001'], stringColumns: ['label'], maxCells: 10 })
    assert.equal(table.rows, 2)
    assert.deepEqual(table.schema.map(f => [f.name, f.dtype]), [['label', 'utf8'], ['x', 'float64'], ['001', 'int64']])
    assert.deepEqual(table.columns[0].data, ['001', 'NA'])
    assert.equal(table.columns[1].data[0], 2.5)
    assert.equal(table.columns[1].validity[0], 1)
    assert.deepEqual([...table.columns[2].data], [9007199254740993n, 4n])
  })
  test(engine + ': budgets stop input early, selected columns only, errors release handles', async () => {
    const tf = engine === 'native' ? native : await createWasm()
    const file = new Blob(['x,y,payload\n', '2.5,3.5,' + 'q'.repeat(1000) + '\n', ('2.5,3.5,' + 'q'.repeat(1000) + '\n').repeat(20000)])
    let bytes = 0
    const source = { size: file.size, async read(offset, count) { bytes += count; return new Uint8Array(await file.slice(offset, offset + count).arrayBuffer()) } }
    await assert.rejects(tf.readColumns(source, { columns: ['x', 'y'], maxCells: 20 }), /cell budget/i)
    assert.ok(bytes < 2 * 1024 * 1024, 'stop before reading the entire input')
    const table = await tf.readColumns(file, { columns: ['x'], maxCells: 25000, maxBytes: 1024 * 1024 })
    assert.equal(table.rows, 20001)
    assert.equal(table.columns[0].data.at(-1), 2.5)
    await assert.rejects(tf.readColumns('x,x\n1,2'), /unique/)
    await assert.rejects(tf.readColumns('x,y\n1,2\n3'), /field|column/i)
    await assert.rejects(tf.readColumns('x\n1\n', { columns: ['missing'] }), /missing/)
    await assert.rejects(tf.readColumns('x\n' + '1\n'.repeat(1100) + 'bad\n'), /type.*column.*x/i)
    const controller = new AbortController(); controller.abort()
    await assert.rejects(tf.readColumns(file, { signal: controller.signal }), /abort/i)
    assert.equal((await tf.readColumns('x\n2.5\n')).columns[0].data[0], 2.5)
  })
}
for (const engine of ['native', 'wasm']) {
  test(engine + ': discarded columns do not freeze inferred types or retain strings', async () => {
    const tf = engine === 'native' ? native : await createWasm()
    const file = 'x,unused\n' + '2.5,1\n'.repeat(1100) + '3.5,text\n'
    const table = await tf.readColumns(file, { columns: ['x'] })
    assert.equal(table.rows, 1101)
    assert.equal(table.columns[0].data.at(-1), 3.5)
  })
}
for (const engine of ['native', 'wasm']) {
  test(engine + ': numeric missing markers and literal categories use independent policies', async () => {
    const tf = engine === 'native' ? native : await createWasm()
    const table = await tf.readColumns('x,label\n2.5,001\nNA,NA\n3.5,NULL\n', {
      stringColumns: ['label'], columnNulls: { x: ['', 'NA', 'NULL'] }
    })
    assert.equal(table.schema[0].dtype, 'float64')
    assert.equal(table.columns[0].validity[0], 5)
    assert.deepEqual(table.columns[1].data, ['001', 'NA', 'NULL'])
  })
}
for (const engine of ['native', 'wasm']) {
  test(engine + ': wide records cannot delay a budget check for an entire row batch', async () => {
    const tf = engine === 'native' ? native : await createWasm()
    const file = new Blob(['x,payload\n', ('2.5,' + 'q'.repeat(512 * 1024) + '\n').repeat(20)])
    let bytes = 0
    await assert.rejects(tf.readColumns({ size: file.size, async read(offset, count) {
      bytes += count
      return new Uint8Array(await file.slice(offset, offset + count).arrayBuffer())
    } }, { columns: ['x'], maxCells: 1 }), /cell budget/)
    assert.ok(bytes < 3 * 1024 * 1024, 'decoder must emit bounded batches before the entire input has been read')
  })
}
for (const engine of ['native', 'wasm']) {
  test(engine + ': bounded description accepts an explicit numeric missing policy', async () => {
    const tf = engine === 'native' ? native : await createWasm()
    const result = await tf.describe('\uFEFFx,label\n2.5,North\nNA,South\n', { nulls: ['', 'NA'] })
    assert.deepEqual(result.columns.map(c => [c.column, c.type]), [['x', 'float'], ['label', 'string']])
  })
}
for (const engine of ['native', 'wasm']) {
  test(engine + ': numeric header names and UTF-8 chunk boundaries preserve column order', async () => {
    const tf = engine === 'native' ? native : await createWasm()
    const bytes = new TextEncoder().encode('\uFEFF10,2,0\n1,2,"é東京\nline"\n3,,plain\n')
    const source = async function* () { for (const byte of bytes) yield new Uint8Array([byte]) }
    const table = await tf.readColumns(source())
    assert.deepEqual(table.schema.map(c => c.name), ['10', '2', '0'])
    assert.deepEqual(table.columns[2].data, ['é東京\nline', 'plain'])
    assert.equal(table.columns[1].validity[0], 1)
    assert.equal(table.columns[1].data[1], 0n, 'null numeric slots cannot expose uninitialized native memory')
  })
}
for (const engine of ['native', 'wasm']) {
  test(engine + ': BOM sampling never flushes a record cut by the byte budget', async () => {
    const tf = engine === 'native' ? native : await createWasm()
    const file = new Blob(['\uFEFFx,label\n1,first\n2,"' + 'q'.repeat(100) + '"\n'])
    const sampled = await tf.sample(file, { maxBytes: 40 })
    assert.equal(sampled.sampled, true)
    assert.equal(sampled.rows, 1)
  })
}
for (const engine of ['native', 'wasm']) {
  test(engine + ': scan projects requested columns and releases the reader on callback failure', async () => {
    const tf = engine === 'native' ? native : await createWasm()
    let rows = 0
    await tf.scan('x,y\n2.5,3.5\n4.5,5.5\n', { columns: ['y'] }, batch => {
      assert.deepEqual(batch.schema.map(field => field.name), ['y'])
      assert.equal(batch.columns[0].data[0], 3.5)
      rows += batch.rows
    })
    assert.equal(rows, 2)
    await assert.rejects(tf.scan('x\n1\n', {}, () => { throw Error('consumer failed') }), /consumer failed/)
    assert.equal((await tf.readColumns('x\n2.5\n')).rows, 1)
  })
}

for (const engine of ['native', 'wasm']) {
  test(engine + ': malformed CSV text fails before bindings can replace or overread it', async () => {
    const tf = engine === 'native' ? native : await createWasm()
    const bad = [[0xe9], [0xc0, 0xaf], [0x80], [0xe2, 0x82], [0xed, 0xa0, 0x80], [0xf4, 0x90, 0x80, 0x80], [0xff], [0]]
    for (const bytes of bad) {
      const reason = bytes[0] === 0 ? /NUL/ : /UTF-8/
      for (const [prefix, suffix, location] of [
        ['x,caf', '\n1,ok\n', /header column 2/],
        ['x,label\n1,caf', '\n', /data row 1, column 2/],
        ['x,label\n1,"long""' + 'a'.repeat(80), '"', /data row 1, column 2/]
      ]) {
        const file = new Blob([prefix, new Uint8Array(bytes), suffix])
        await assert.rejects(tf.readColumns(file), error => {
          assert.match(error.message, reason)
          assert.match(error.message, location)
          return true
        })
      }
    }
    assert.equal((await tf.readColumns('x\n2.5\n')).rows, 1, 'failed reads release native handles')
  })
  test(engine + ': UTF-8 category identity survives chunks and earlier reads', async () => {
    const tf = engine === 'native' ? native : await createWasm()
    const labels = ['café', 'cafè', '日本', '😀', 'é'.repeat(50)]
    const bytes = new TextEncoder().encode('名前\n' + labels.join('\n'))
    for (let pass = 0; pass < 3; pass++) {
      await tf.readColumns('x,payload\n' + ('2.5,' + 'q'.repeat(99) + '\n').repeat(1100))
      const stream = async function* () { for (const byte of bytes) yield new Uint8Array([byte]) }
      const table = await tf.readColumns(stream(), { stringColumns: ['名前'] })
      assert.equal(table.schema[0].name, '名前')
      assert.deepEqual(table.columns[0].data, labels)
      const invalid = new Blob(['label\ncaf', new Uint8Array([0xe9]), '\n'])
      await assert.rejects(tf.readColumns(invalid), /UTF-8.*data row 1, column 1/)
    }
  })
  test(engine + ': late malformed text never reaches a typed batch consumer', async () => {
    const tf = engine === 'native' ? native : await createWasm()
    let rows = 0
    await assert.rejects(tf.scan(new Blob(['label\n', 'café\n'.repeat(2048), 'caf', new Uint8Array([0xe9]), '\n']), {}, batch => {
      assert.ok(batch.columns[0].data.every(value => value === 'café'))
      rows += batch.rows
    }), /UTF-8.*data row 2049, column 1/)
    assert.ok(rows <= 2048)
  })
}

for (const engine of ['native', 'wasm']) {
  test(engine + ': collected inference widens numeric batches and defers empty columns', async () => {
    const tf = engine === 'native' ? native : await createWasm()
    const csv = 'x,late,label\n' + Array.from({ length: 6000 }, (_, i) => `${i === 3000 ? '2.5' : i % 31},${i < 2000 ? '' : i / 2},001\n`).join('')
    const table = await tf.readColumns(csv, { inferBatches: true, stringColumns: ['label'] })
    assert.deepEqual(table.schema.map(f => f.dtype), ['float64', 'float64', 'utf8'])
    assert.equal(table.columns[0].data[3000], 2.5)
    assert.equal(table.columns[1].data[3000], 1500)
    assert.equal(table.columns[1].validity[0], 0)
    assert.equal(table.columns[2].data[3000], '001')
    const unknown = await tf.readColumns('g,other\n' + ',1\n'.repeat(2100) + 'North,1\nSouth,1\n', { inferBatches: true })
    assert.equal(unknown.schema[0].dtype, 'utf8')
    assert.equal(unknown.columns[0].data.at(-1), 'South')
  })
  test(engine + ': numeric widening never silently rounds unsafe integers', async () => {
    const tf = engine === 'native' ? native : await createWasm()
    for (const csv of [
      'x\n9007199254740993\n2.5\n',
      'x\n18446744073709551617\n',
      'x\n9007199254740993\n' + '1\n'.repeat(1100) + '2.5\n',
      'x\n2.5\n' + '1\n'.repeat(1100) + '9007199254740993\n'
    ]) await assert.rejects(tf.readColumns(csv, { inferBatches: true, safeIntegers: true }), /integer.*exact|unsafe integer/i)
    const exact = await tf.readColumns('x\n9007199254740993\n', { inferBatches: true, safeIntegers: true })
    assert.equal(exact.columns[0].data[0], 9007199254740993n)
    await assert.rejects(tf.readColumns('x\n' + '1\n'.repeat(1100) + 'bad\n', { inferBatches: true }), /type.*x|x.*type/i)
  })
  test(engine + ': repeated lexical categories fit the retained-byte budget and errors quantify work', async () => {
    const tf = engine === 'native' ? native : await createWasm()
    const csv = 'x,g\n' + '1.5,North\n2.5,South\n'.repeat(20000)
    const table = await tf.readColumns(csv, { stringColumns: ['g'], maxBytes: 1400000 })
    assert.equal(table.rows, 40000)
    assert.equal(table.columns[1].data.at(-1), 'South')
    await assert.rejects(tf.readColumns(csv, { maxBytes: 10000 }), error => {
      assert.match(error.message, /rows.*2.*columns/)
      assert.match(error.message, /estimated.*bytes.*10,000.*budget/)
      return true
    })
  })
}

test('collected CSV preserves integer IDs and checks optional strict decimal promotion', async () => {
  for (const tf of [native, await createWasm()]) {
    const ids = '9007199254740992\n9007199254740993\n'
    const t = await tf.readColumns('id\n' + ids + '-0\n')
    assert.deepEqual([...t.columns[0].data], [9007199254740992n, 9007199254740993n, 0n])
    const split = 'id\n9007199254740992\n2.5\n' + '1\n'.repeat(1022) + '9007199254740993\n'
    await assert.rejects(tf.readColumns(split, { inferBatches: true }), /unsafe integer.*row 1025/)
    const exact = 'id\n' + '1.5\n'.repeat(1024) + '10000000000000002\n'
    const table = await tf.readColumns(exact, { inferBatches: true })
    assert.equal(table.columns[0].data[1024], 1e16 + 2)
    await assert.rejects(tf.readColumns(exact, { inferBatches: true, safeIntegers: true }), /unsafe integer/)
    for (const csv of ['id\n' + ids + '1\n'.repeat(1022) + '-0\n',
      'id\n-0\n' + '1\n'.repeat(1023) + ids]) {
      const col = (await tf.readColumns(csv, { inferBatches: true })).columns[0]
      assert.deepEqual([...col.data], csv.trim().split('\n').slice(1).map(BigInt))
      const mixed = csv.replace('-0\n', '1.5\n')
      for (const inferBatches of [false, true]) {
        if (mixed.startsWith('id\n1.5\n')) {
          const decimals = await tf.readColumns(mixed, { inferBatches })
          assert.equal(decimals.schema[0].dtype, 'float64')
          assert.deepEqual([...decimals.columns[0].data], mixed.trim().split('\n').slice(1).map(Number))
        } else {
          await assert.rejects(tf.readColumns(mixed, { inferBatches }), /unsafe integer.*row 2/)
        }
        await assert.rejects(tf.readColumns(mixed, { inferBatches, safeIntegers: true }),
          /unsafe integer|integer.*exact/i)
      }
    }
  }
})
