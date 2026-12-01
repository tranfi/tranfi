const test = require('node:test')
const assert = require('node:assert/strict')

const plan = (args, csvArgs = {}) => ({ steps: [
  { op: 'codec.csv.decode', args: { batch_size: 1, ...csvArgs } },
  { op: 'cast', args: { mapping: { x: 'string' } } },
  { op: 'replace', args },
  { op: 'codec.csv.encode' }
] })

for (const engine of ['native', 'wasm']) {
  const get = () => engine === 'native' ? require('../js') : require('../js/wasm')()
  async function run(tf, input, args, csvArgs) {
    const p = plan(args, csvArgs)
    if (engine === 'native') return (await tf.pipeline(p.steps, { engine }).run({ input })).outputText
    let output = ''
    // Split bytes as well as rows, so matching cannot accidentally span cells/chunks.
    const chunks = Array.from(new TextEncoder().encode(input), byte => Uint8Array.of(byte))
    const decoder = new TextDecoder()
    for await (const chunk of tf.stream(p, chunks)) {
      if (chunk.channel === 'output') output += decoder.decode(chunk.data, { stream: true })
    }
    return output + decoder.decode()
  }

  for (const [op, args, input, expected] of [
    ['grep', { column: 'x', pattern: '^.$', regex: true },
      'x\né\n中\n🙂\nab\n', 'x\né\n中\n🙂\n'],
    ['schema', { regex: { x: '^.$' }, mode: 'filter' },
      'x\né\n中\n🙂\nab\n', 'x\né\n中\n🙂\n'],
    ['select', { columns: ['matches(^.$)'] },
      'é,中,🙂,ab\n1,2,3,4\n', 'é,中,🙂\n1,2,3\n']
  ]) test(`${engine}: UTF-8 ${op} matches whole characters`, async () => {
    const tf = await get()
    const steps = [{ op: 'codec.csv.decode' },
      { op, args },
      { op: 'codec.csv.encode' }]
    let output = ''
    if (engine === 'native') {
      output = (await tf.pipeline(steps, { engine }).run({ input })).outputText
    } else {
      const decoder = new TextDecoder('utf-8', { fatal: true })
      for await (const chunk of tf.stream({ steps }, [new TextEncoder().encode(input)])) {
        if (chunk.channel === 'output') output += decoder.decode(chunk.data, { stream: true })
      }
      output += decoder.decode()
    }
    assert.equal(output, expected)
  })

  for (const regex of [false, true]) {
    test(`${engine}: replace rejects an absent column (regex=${regex})`, async () => {
      const tf = await get()
      const args = { column: 'xx', pattern: '1', replacement: 'a', regex }
      for (const input of ['x\n10\n12\n', 'x\nNA\n']) {
        await assert.rejects(() => run(tf, input, args), /replace.*column.*xx/i)
      }
      // n_max:0 requests a schema-only batch. Ordinary header-only CSV emits none.
      await assert.rejects(() => run(tf, 'x\n', args, { n_max: 0 }), /replace.*column.*xx/i)
      // Cast currently makes static types unknown. Validate a known input schema
      // directly; runtime validation above still covers Cast -> Replace.
      const known = { steps: plan(args).steps.filter(step => step.op !== 'cast') }
      await assert.rejects(async () => tf.inferSchema(known, [{ column: 'x', type: 'string' }]), /replace.*column.*xx/i)
    })
  }

  for (const [name, pattern, replacement, input, expected, regex = true] of [
    ['start anchor', '^1', 'a', '111\n12\n', 'a11\na2\n'],
    ['anchored alternative', '^1|2', 'a', '1122\n211\n', 'a1aa\na11\n'],
    ['empty start match', '^', 'a', 'éé\n111\n', 'aéé\na111\n'],
    ['UTF-8 empty matches', 'a*', '_', 'é中🙂\n', '_é_中_🙂_\n'],
    ['UTF-8 whole matches', '.', '<&>', 'é中🙂\n', '<é><中><🙂>\n'],
    ['UTF-8 character class', '[[:alpha:]]', '<&>', 'é中🙂\n', '<é><中>🙂\n'],
    ['end anchor', '1$', 'a', '111\n12\n', '11a\n12\n'],
    ['both empty anchors', '^|$', 'a', '111\n', 'a111a\n'],
    ['reversed anchors', '$|^', '!', '111\n', '!111!\n'],
    ['mixed alternatives', '^|x|$', '!', 'x1x\n111\n', '!1!!\n!111!\n'],
    ['nullable anchored branch', '^x*|$', '!', '111\n', '!111!\n'],
    ['nested alternatives', '(^|$)|x', '!', 'é中\n', '!é中!\n'],
    ['anchor inside concatenation', '($|^)a', '!', 'abc\n', '!bc\n'],
    ['adjacent nullable groups', '(^|x)($|y)', '!', 'x1x\n111\n', 'x1!\n111\n'],
    ['repeated nullable group', '(^|中)+', '!', 'é中\n111\n', '!é!\n!111\n'],
    ['start or end alternative', '^1|$', 'a', '111\n', 'a11a\n'],
    ['global matches', '1', 'a', '111\n12\n', 'aaa\na2\n'],
    ['whole-match expansion', '^1|2', '<&>', '1122\n', '<1>1<2><2>\n'],
    ['empty replacement', '^1', '', '111\n12\n', '11\n2\n'],
    ['literal global matches', '1', 'a', '111\n12\n', 'aaa\na2\n', false],
    ['literal anchor text', '^1', 'a', '^111\n12\n', 'a11\n12\n', false],
    ['literal empty replacement', '1', '', '111\n12\n', '\n2\n', false]
  ]) {
    test(`${engine}: replace ${name}`, async () => {
      assert.equal(await run(await get(), 'x\n' + input,
        { column: 'x', pattern, replacement, regex }), 'x\n' + expected)
    })
  }
}
