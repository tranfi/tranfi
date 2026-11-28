const test = require('node:test')
const assert = require('node:assert/strict')
const createTranfi = require('../js/wasm')
test('CSV CRLF keeps genuine blanks and quoted newlines at every chunk size', async () => {
  const tf = await createTranfi()
  const csv = 'name,x\r\n"é\nline",1\r\nother,3\r\n\r\ntail,4\r'
  const expected = [{ name: 'é\nline', x: 1 }, { name: 'other', x: 3 }, { name: null, x: null }, { name: 'tail', x: 4 }]
  for (let chunkSize = 1; chunkSize <= Buffer.byteLength(csv); chunkSize++) {
    const output = tf.run('csv strict=true trim_ws=false | jsonl', csv, { chunkSize }).outputText.trim().split('\n').map(JSON.parse)
    assert.deepEqual(output, expected, 'chunkSize=' + chunkSize)
  }
})
