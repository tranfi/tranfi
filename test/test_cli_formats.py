"""One CLI contract, including the native and WebAssembly npm backends."""
import gzip
import json
import selectors
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
CSV = b'name,age\nNew York,25\nParis,32\n'
TSV = CSV.replace(b',', b'\t')
JSONL = b'{"name":"New York","age":25}\n{"name":"Paris","age":32}\n'


class CliFormats(unittest.TestCase):
    invocations = 0

    @classmethod
    def tearDownClass(cls):
        print(f'{cls.invocations} CLI invocations checked')

    def hosts(self):
        return [
            ('c', [str(ROOT / 'build/tranfi')], {}),
            ('python', [sys.executable, '-m', 'tranfi.cli'],
             {'PYTHONPATH': str(ROOT / 'py'), 'TRANFI_LIB_PATH': str(ROOT / 'build/libtranfi.so')}),
            ('npm', ['node', str(ROOT / 'js/src/cli.js')], {}),
            ('wasm', ['node', '-e',
                      "const cli=process.argv[1]; const r=require('module').createRequire(cli);"
                      "require.cache[r.resolve('./native.js')]={exports:null};"
                      "process.argv=[process.execPath,...process.argv.slice(1)];require(cli)",
                      str(ROOT / 'js/src/cli.js')], {}),
        ]

    def cases(self, argv, data, expected, *, fail=False, destination=None, step=None):
        for host, cmd, extra in self.hosts():
            with self.subTest(host=host, args=argv):
                if destination:
                    destination.write_bytes(b"previous contents")
                type(self).invocations += 1
                p = subprocess.run(cmd + ['-q', *argv], input=data, capture_output=True,
                                   env={**os.environ, **extra}, timeout=10)
                if fail:
                    self.assertNotEqual(p.returncode, 0)
                    self.assertIn(expected, p.stderr)
                    if destination:
                        self.assertEqual(destination.read_bytes(), b"previous contents")
                else:
                    self.assertEqual(p.returncode, 0, p.stderr)
                    self.assertEqual(p.stdout, b"" if destination else expected)
                    if destination:
                        self.assertEqual(destination.read_bytes(), expected)
                if step:
                    type(self).invocations += 1
                    plan = subprocess.check_output(cmd + ['-j', *argv], env={**os.environ, **extra}, timeout=10)
                    actual = json.loads(plan)['steps'][1]
                    self.assertEqual((actual['op'], actual['args']), step)

    def test_view(self):
        first = b'name      age\n--------  ---\nNew York  25\n1 row (limit)\n'
        for data in (CSV, TSV, JSONL):
            self.cases(['view', '1', 'width=32'], data, first,
                       step=('codec.view.encode', dict(rows=1, width=32, vertical=False)))
        self.cases(['view 1 vertical'], CSV, b'[1]\nname  New York\nage   25\n1 row (limit)\n')
        self.cases(['view'], b'name,age\n', b'name  age\n----  ---\n0 rows\n')
        self.cases(['view'], b'', b'0 rows\n')
        self.cases(['view'], b'id\n001\n', b'id\n---\n001\n1 row\n')
        self.cases(['view'], b'{"x":1.2345678901234567}\n{"x":1.2345678901234565}\n',
                   b'x\n------------------\n1.2345678901234567\n1.2345678901234565\n2 rows\n')
        self.cases(['view'], 'city,id\n東京,1\ne\u0301,2\n'.encode(),
                   'city  id\n----  --\n東京  1\ne\u0301     2\n2 rows\n'.encode())
        self.cases(['view', '1'], b'k\n"a\nb"\nother\n', b'k\n----\na\\nb\n1 row (limit)\n')
        self.cases(['view', 'width=16'], b'x,longname,extra\n12345678901234567,x,y\n',
                   'x\n----------------\n123456789012345…\n+2 columns\n1 row\n'.encode())
        self.cases(['--from', 'text', 'view', '1'], b'a\x1bb\nmore\n',
                   b'_line\n------\na\\x1bb\n1 row (limit)\n')
        for args in (['0'], ['101'], ['1', '2'], ['1x'], ['unknown'], ['width=15'],
                     ['width=16', 'width=17'], ['vertical', 'vertical']):
            self.cases(['view', *args], CSV, b'view', fail=True)
        self.cases(['--to', 'csv', 'view'], CSV, b'view', fail=True)
        self.cases(['--target', 'sql', 'view'], b'', b'view', fail=True)
        self.cases(['view', '1'], b'{"x":1}\nnot json\n', b'x\n-\n1\n1 row (limit)\n')
        self.cases(['view', '1'], b'id,note\n001,\n', 'id   note\n---  ----\n001  ∅\n1 row (limit)\n'.encode())

    @unittest.skipUnless(hasattr(os, 'openpty'), 'requires a pseudo-terminal')
    def test_view_terminal_width(self):
        import fcntl
        import struct
        import termios
        import tty

        for host, cmd, extra in self.hosts():
            with self.subTest(host=host):
                master, slave = os.openpty()
                try:
                    tty.setraw(slave)
                    fcntl.ioctl(slave, termios.TIOCSWINSZ, struct.pack('HHHH', 24, 16, 0, 0))
                    type(self).invocations += 1
                    p = subprocess.run(cmd + ['-q', 'view'], input=b'x\n12345678901234567\n',
                                       env={**os.environ, **extra}, stdout=slave,
                                       stderr=subprocess.PIPE, timeout=10)
                    self.assertEqual(p.returncode, 0, p.stderr)
                    with selectors.DefaultSelector() as selector:
                        selector.register(master, selectors.EVENT_READ)
                        self.assertTrue(selector.select(2), 'no preview written to terminal')
                    self.assertEqual(os.read(master, 2048), 'x\n----------------\n123456789012345…\n1 row\n'.encode())
                finally:
                    os.close(slave)
                    os.close(master)

    def test_view_exits_with_open_pipe(self):
        for host, cmd, extra in self.hosts():
            for data in (b'x\n1\n2\n', b'{"x":1}\n{"x":2}\n'):
                with self.subTest(host=host, data=data):
                    type(self).invocations += 1
                    with subprocess.Popen(cmd + ['-q', 'view', '2'], env={**os.environ, **extra},
                                          stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                          stderr=subprocess.PIPE, bufsize=0) as p:
                        try:
                            p.stdin.write(data)
                            self.assertEqual(p.wait(timeout=5), 0, p.stderr.read())
                            self.assertEqual(p.stdout.read(), b'x\n-\n1\n2\n2 rows (limit)\n')
                        finally:
                            if p.poll() is None:
                                p.kill()

    def test_secondary_inputs(self):
        with tempfile.TemporaryDirectory() as d:
            src = Path(d) / 'other.csv'
            src.write_bytes(CSV)
            alias, link = Path(d) / 'alias', Path(d) / 'link'
            os.link(src, alias)
            link.symlink_to(src)
            for op in ('union-all', 'stack'):
                for host, cmd, extra in self.hosts():
                    for args in ([], ['-o', src], ['-o', alias], ['--stats-json', link]):
                        with self.subTest(op=op, host=host, args=args):
                            src.write_bytes(CSV)
                            type(self).invocations += 1
                            p = subprocess.run(cmd + ['-q', '--allow-blocking', *args, f'csv | {op} {src} | csv'],
                                               input=CSV, capture_output=True, env={**os.environ, **extra}, timeout=10)
                            self.assertEqual(src.read_bytes(), CSV)
                            if args or host == 'wasm':
                                self.assertNotEqual(p.returncode, 0)
                                self.assertEqual(p.stdout, b'')
                                self.assertRegex(p.stderr, b'same file|host file')
                            else:
                                self.assertEqual(p.returncode, 0, p.stderr)
                                self.assertEqual(p.stdout, CSV + CSV.split(b'\n', 1)[1])

    def test_rules_file_identity(self):
        with tempfile.TemporaryDirectory() as d:
            rules = Path(d) / 'rules.json'
            contents = b'{"rules":[{"name":"adult","expr":"age >= 18"}]}'
            for host, cmd, extra in self.hosts():
                with self.subTest(host=host):
                    rules.write_bytes(contents)
                    type(self).invocations += 1
                    p = subprocess.run(cmd + ['-q', '-o', rules, f'csv | validate rules_file={rules} | csv'],
                                       input=CSV, capture_output=True, env={**os.environ, **extra}, timeout=10)
                    self.assertNotEqual(p.returncode, 0)
                    self.assertRegex(p.stderr, b'same file|host file')
                    self.assertEqual(rules.read_bytes(), contents)

    def test_retained_order(self):
        self.cases(['csv | sort -x | head 2 | csv'], b'x,id\n1,a\n1,b\n2,c\n', b'x,id\n2,c\n1,a\n')
        for n in (1023, 1024, 1025):
            self.cases(['jsonl | bottom-k 1 x | jsonl'], b'{"x":10}\n' * n + b'{"x":1.5}\n', b'{"x":1.5}\n')

    def test_unique_jsonl_batch_boundary(self):
        for first, other in [(b'{"x":10}\n', b'{"x":1.5}\n'), (b'{"x":null}\n', b'{"x":10}\n')]:
            data = first * 1024 + other + first
            self.cases(['--allow-blocking', 'jsonl | unique x | jsonl'], data, first + other)

    def test_derived_values(self):
        self.cases(['jsonl batch_size=1 | derive y=col(x) | jsonl'],
                   b'{"x":null}\n{"x":true}\n', b'{"x":null,"y":null}\n{"x":true,"y":true}\n')
        self.cases(['csv | derive y=if(col(x)==0,0,col(x)/2) | csv'],
                   b'x\n0\n3\n', b'x,y\n0,0\n3,1.5\n')
        self.cases(['csv | derive y=left(col(x),1) | csv'],
                   'x\n🙂東京\n'.encode(), 'x,y\n🙂東京,🙂\n'.encode())
        self.cases(['csv infer=false | cast x=timestamp on_error=fail | csv'],
                   b'x\n2024-03-01T00:30:01.123456+01:00\n', b'x\n2024-02-29T23:30:01.123456Z\n')

    def test_jsonl_state_across_batches(self):
        data = b'{"x":10}\n' * 1024 + b'{"x":10}\n{"x":11.5}\n'
        self.cases(['jsonl | rowid x result=n | rleid x result=r | tail 2 | jsonl'], data,
                   b'{"x":10,"n":1025,"r":1}\n{"x":11.5,"n":1,"r":2}\n')
        data = b'{"x":10}\n' * 1024 + b'{"x":null}\n{"x":3.5}\n'
        self.cases(['jsonl | fill-down x | tail 2 | jsonl'], data, b'{"x":10}\n{"x":3.5}\n')
        self.cases(['--allow-blocking', 'jsonl | interpolate x linear | jsonl'],
                   b'{"x":1}\n{"x":null}\n{"x":2}\n', b'{"x":1}\n{"x":1.5}\n{"x":2}\n')

    def test_file_identity(self):
        data = b'id,x\n' + b'1,2\n' * 100000
        with tempfile.TemporaryDirectory() as d:
            src = Path(d) / 'data.csv'
            src.write_bytes(data)
            alias = Path(d) / 'alias.csv'
            os.link(src, alias)
            link = Path(d) / 'link.csv'
            link.symlink_to(src)
            recipe = Path(d) / 'plan.tf'
            recipe.write_text('csv | csv')
            for args in (['-i', src, '-o', src], ['-i', src, '-o', alias],
                         ['-i', src, '--stats-json', link], ['-o', src, '--stats-json', alias],
                         ['-f', recipe, '-o', recipe], ['-f', recipe, '--stats-json', recipe]):
                for host, cmd, extra in self.hosts():
                    with self.subTest(host=host, args=args):
                        src.write_bytes(data)
                        recipe.write_text('csv | csv')
                        type(self).invocations += 1
                        p = subprocess.run(cmd + ['-q', *args] + ([] if '-f' in args else ['csv | csv']),
                                           input=CSV, capture_output=True, env={**os.environ, **extra}, timeout=10)
                        self.assertNotEqual(p.returncode, 0)
                        self.assertIn(b'same file', p.stderr)
                        self.assertEqual(p.stdout, b'')
                        self.assertEqual(src.read_bytes(), data)
                        self.assertEqual(recipe.read_text(), 'csv | csv')

    @unittest.skipUnless(os.name == 'posix', 'uses POSIX file size limits')
    def test_failed_writes(self):
        import resource
        import signal

        def limit_output():
            signal.signal(signal.SIGXFSZ, signal.SIG_IGN)
            resource.setrlimit(resource.RLIMIT_FSIZE, (10, 10))

        with tempfile.TemporaryDirectory() as d:
            for flag in ('-o', '--stats-json'):
                for host, cmd, extra in self.hosts():
                    with self.subTest(host=host, flag=flag):
                        type(self).invocations += 1
                        p = subprocess.run(cmd + ['-q', flag, d + '/out', 'csv | csv'],
                                           input=CSV, capture_output=True, env={**os.environ, **extra},
                                           timeout=10, preexec_fn=limit_output)
                        self.assertNotEqual(p.returncode, 0)
                        self.assertTrue(p.stderr)

    def test_operation_arguments(self):
        orders = b'order,total\nA,12\nB,30\n'
        numbers = b'order,total\n1,12\n2,30\n'
        cols = {'columns': ['order', 'total']}
        examples = [
            ('stats', ['count,min,max'], orders, {'stats': ['count', 'min', 'max']},
             b'column,count,min,max\norder,2,,\ntotal,2,12,30\n'),
            ('hash', ['order,total'], orders, cols, b'order,total,_hash\nA,12,193445063\nB,30,193450308\n'),
            ('trim', ['order,total'], b'order,total\n" A ",12\n" B ",30\n', cols, orders),
            ('frequency', ['order,total'], orders, cols, b'value,count\nA\x0112,1\nB\x0130,1\n'),
            ('fill-down', ['order,total'], b'order,total\nA,12\n,\n', cols, b'order,total\nA,12\nA,12\n'),
            ('unpivot', ['order,total'], numbers, cols, b'variable,value\norder,1\ntotal,12\norder,2\ntotal,30\n'),
            ('normalize', ['order,total', 'minmax'], numbers, dict(cols, method='minmax'), b'order,total\n0,0\n1,1\n'),
            ('relocate', ['tail', 'before=city,state'], b'"city,state",middle,tail\nParis,2,3\n',
             {'before': 'city,state', 'columns': ['tail']}, b'tail,"city,state",middle\n3,Paris,2\n'),
            ('group-agg', ['order,total', 'count:*:n'], orders,
             {'group_by': ['order', 'total'], 'aggs': [{'column': '*', 'func': 'count', 'name': 'n'}]},
             b'order,total,n\nA,12,1\nB,30,1\n'),
        ]
        for op, args, data, ir, rows in examples:
            for form in ([op, *args], [' '.join([op, *args])]):
                self.cases(['--allow-blocking', *form], data, rows, step=(op, ir))
        self.cases(['hash "order,total"'], b'"order,total",qty\nA,12\n',
                   b'"order,total",qty,_hash\nA,12,177636\n')
        self.cases(['select', 'all_of(total,order)'], orders, b'total,order\n12,A\n30,B\n')

    def test_invocation_validation(self):
        with tempfile.TemporaryDirectory() as d:
            out = Path(d) / 'out.csv'
            for args in (['jsonl', '-i', 'missing-orders.csv'], ['jsonl', '-q'], ['csv', 'foo'],
                         ['csv', 'delimter=;'], ['csv', 'delimiter=::'], ['--allow-blocking', 'table', 'foo'],
                         ['tsv', 'delimiter=;'], ['csv', 'header=bogus'], ['jsonl', 'safe_integers=oops'],
                         ['skip', '1', '2'], ['csv | skip 1 2 | csv'], ['stack', 'a.csv', '--tag'],
                         ['stats', 'count,typo'], ['--allow-blocking=false', 'csv | sort age | csv'],
                         ['--allow-blocking', 'csv | sort age | csv', '--fail-on-blocking']):
                self.cases(['-o', str(out), *args], CSV, b'error', fail=True, destination=out)
            self.cases(['hash', 'missing'], CSV, b'missing', fail=True)
            src = Path(d) / 'cities.csv'
            src.write_bytes(CSV)
            recipe = Path(d) / 'plan.tf'
            recipe.write_text('head 1')
            self.cases(['--input', str(src), '--file', str(recipe), '--output', str(out)],
                       b'', CSV.splitlines(True)[0] + CSV.splitlines(True)[1], destination=out)
        self.cases(['head\t1', '--quiet'], CSV, b'name,age\nNew York,25\n')
        self.cases(['csv audit | head 1 | csv'], CSV, b'name,age\nNew York,25\n')

    def test_inference_and_output(self):
        for data in (b'[ {"a":1},\n{"a":2}]\n', b' [  \n {"a":1}\n]\n', b'{\n "a":1,\n "b":2\n}\n',
                     b'[true,\nfalse]\n', b'[null,\n1]\n'):
            self.cases(['head', '1'], data, b'JSON', fail=True)
        for data in (b'{sku},qty\nA,12\n', b'[sku],qty\nA,12\n'):
            self.cases(['head', '1'], data, data)
        for data in (b'x,y\n', b'x,y\n' + b'1,2\n' * 10001, b'{"x":1,"y":2}\n'):
            self.cases(['--to', 'jsonl', 'schema'], data, b'{"column":"x"}\n{"column":"y"}\n')
        self.cases(['head', '0'], b'x,y\n', b'x,y\n')
        self.cases(['--to', 'text'], b'a,b\n1,2\n3,4\n', b'1\t2\n3\t4\n')
        self.cases(['--from', 'text', 'stats', 'count'], b'hello\nworld\n', b'column,count\n_line,2\n')
        self.cases(['csv | text'], CSV, b'New York\t25\nParis\t32\n')
        self.cases(['jsonl | jsonl safe_integers=true'], b'{"id":9007199254740993}\n',
                   b'{"id":"9007199254740993"}\n')

    def test_csv_numeric_inference(self):
        data = b'x\n' + b'1\n' * 2000
        self.cases(['csv | stats count,sum | csv'], data + b'-0\n',
                   b'column,count,sum\nx,2001,2000\n')
        self.cases(['csv | stats count,sum | csv'], data + b'2.5\n',
                   b'column,count,sum\nx,2001,2002.5\n')
        self.cases(['csv | csv'], data + b'N/A\n', b'type conflict at data row 2001', fail=True)
        self.cases(['csv type_errors=null | stats count | csv'], data + b'N/A\n',
                   b'column,count\nx,2000\n')
        data = b'x\n' + b''.join(f'{i}.5\n'.encode() for i in range(500))
        data += b'123456789012345678901\n' + b''.join(f'{i}.5\n'.encode() for i in range(10))
        self.cases(['csv | filter "col(x) > 495" | csv'], data,
                   b'x\n495.5\n496.5\n497.5\n498.5\n499.5\n1.2345678901234568e+20\n')
        self.cases(['csv | stats count,avg,max | csv'], data,
                   b'column,count,avg,max\nx,511,2.4159841294001136e+17,1.2345678901234568e+20\n')

    def test_integer_roundtrip(self):
        data = (b'{"s":"a,}","id":9223372036854775807,"k":-9223372036854775808}\n'
                b'{"k":9007199254740993,"id":9007199254740992,"s":"xyz"}\n')
        self.cases(['jsonl | jsonl'], data, data.splitlines(True)[0] +
                   b'{"s":"xyz","id":9007199254740992,"k":9007199254740993}\n')
        self.cases(['jsonl | jsonl'], b'{"id":9223372036854775808}\n', b'{"id":"9223372036854775808"}\n')
        self.cases(['jsonl | jsonl'], b'{"id":9007199254740993}\n{"id":1.5}\n',
                   b'{"id":"9007199254740993"}\n{"id":"1.5"}\n')
        self.cases(['jsonl strict_schema=true | jsonl'], b'{"x":1}\n{"x":2,"late":3}\n', b'late', fail=True)
        self.cases(['jsonl max_columns=1 | jsonl'], b'{"a":1,"b":2}\n', b'max_columns', fail=True)

    def test_frequency_identity(self):
        data = b'a,b\n,bar\n\\N,bar\nx\x01y,z\nx,y\x01z\n'
        self.cases(['csv | frequency a,b | csv'], data,
                   b'value,count\n\\N\x01bar,1\n\\\\N\x01bar,1\nx\x01y\\x01z,1\nx\\x01y\x01z,1\n')

    def test_arg_and_format_contract(self):
        for data in (CSV, TSV, JSONL):
            self.cases(['head', '1'], data, b'\n'.join(data.splitlines()[:1 if data == JSONL else 2])+b'\n')
        self.cases(['jsonl'], CSV, JSONL)
        self.cases(['tsv'], JSONL, TSV)
        self.cases(['select', 'name,age'], CSV, CSV)
        self.cases(['replace', 'name', 'New York', 'a,"b"|c'], CSV,
                   b'name,age\n"a,""b""|c",25\nParis,32\n')
        self.cases(['replace', '-r', 'name', '^|$', '!'], CSV,
                   b'name,age\n!New York!,25\n!Paris!,32\n')
        self.cases(['filter', 'age > 25'], JSONL, JSONL.splitlines(True)[1])
        self.cases(['--allow-blocking', 'sort', '-age'], CSV, b'name,age\nParis,32\nNew York,25\n')
        self.cases(['--from', 'text', 'head', '1'], b'hello\nworld\n', b'hello\n')
        self.cases(['head', '1'], b'id\n1001\n1002\n', b'id\n1001\n')
        self.cases(['--from', 'jsonl', 'csv | head 1'], CSV, b'conflict', fail=True)
        self.cases(['--to', 'jsonl', 'head 1 | csv'], CSV, b'conflict', fail=True)
        self.cases(['json'], CSV, b'JSON array', fail=True)
        self.cases(['preview'], JSONL, JSONL)
        self.cases(['schema'], JSONL, b'name,age\n')
        self.cases(['csv | head 1 | jsonl', '-q'], CSV, JSONL.splitlines(True)[0])
        self.cases(['jsonl'], b'\xef\xbb\xbf'+JSONL, JSONL)
        self.cases(['jsonl'], b'\xef\xbb\xbf'+CSV, JSONL)
        self.cases(['jsonl'], b'', b'')
        plan = json.dumps({'steps':[{'op':'codec.csv.decode'},{'op':'head','args':{'n':1}},{'op':'codec.jsonl.encode'}]})
        self.cases([plan], CSV, JSONL.splitlines(True)[0])

    def test_delimiters_and_header_only(self):
        self.cases(['schema'], b'x,y\n', b'x,y\n')
        self.cases(['schema'], b'x\ty\n', b'x\ty\n')
        self.cases(['--from=tsv', '--to=jsonl', '--', 'head', '1'], TSV, JSONL.splitlines(True)[0])
        self.cases(['jsonl'], b'"city, name"\tage\n"Paris, France"\t32\n',
                   b'{"city, name":"Paris, France","age":32}\n')
        self.cases(['jsonl'], b'"city\tname",age\n"New\nYork",25\n',
                   b'{"city\\tname":"New\\nYork","age":25}\n')
        self.cases(['csv delimiter=; | head 1'], b'x;y\n1;2\n3;4\n', b'x;y\n1;2\n')
        self.cases(['head', '1', '2'], CSV, b'head', fail=True)
        self.cases(['head', '1'], b'x' * (64 * 1024 + 1), b'--from', fail=True)
        self.cases(['head', '1'], b'[{"a":1}]\n', b'JSON array', fail=True)
        self.cases(['--target', 'sql', '--dialect', 'sqlite', 'head', '1'],
                   b'', b'not implemented', fail=True)

    def test_bad_cast_before_input_or_output(self):
        for host, cmd, extra in self.hosts():
            with self.subTest(host=host), tempfile.TemporaryDirectory() as tmp:
                dest, stats = Path(tmp) / 'data.csv', Path(tmp) / 'stats.json'
                for path in (dest, stats):
                    path.write_bytes(b'keep')
                args = ['-q', '-o', str(dest), '--stats-json', str(stats), 'cast', 'x=f64']
                type(self).invocations += 1
                with subprocess.Popen(cmd + args, env={**os.environ, **extra}, stdin=subprocess.PIPE,
                                      stdout=subprocess.PIPE, stderr=subprocess.PIPE) as p:
                    try:
                        p.wait(timeout=5)  # No input, not even EOF.
                    finally:
                        if p.poll() is None:
                            p.kill()
                    stdout, stderr = p.communicate()
                    self.assertNotEqual(p.returncode, 0)
                    self.assertEqual(stdout, b'')
                    for word in (b'cast', b"'x'", b'f64', b'float64'):
                        self.assertIn(word, stderr)
                for path in (dest, stats):
                    self.assertEqual(path.read_bytes(), b'keep')

    def test_compile_with_open_stdin(self):
        for host, cmd, extra in self.hosts():
            variants = [(['-j'], b'codec.csv.decode'), (['--target', 'sql'], b'LIMIT 1')]
            if host == 'c':
                variants.append((['--explain'], b'normalized_dsl:'))
            for flags, needle in variants:
                with self.subTest(host=host, flags=flags):
                    type(self).invocations += 1
                    with subprocess.Popen(cmd + flags + ['head', '1'], env={**os.environ, **extra},
                                          stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                          stderr=subprocess.PIPE) as p:
                        try:
                            p.wait(timeout=5)  # Keep stdin open until the child exits.
                        finally:
                            if p.poll() is None:
                                p.kill()
                        stdout, stderr = p.communicate()
                        self.assertEqual(p.returncode, 0, stderr)
                        self.assertIn(needle, stdout)

    def test_small_sample_stats(self):
        for rows, expected in [
                ([7], b'7,7,7'),
                ([2, 1], b'1.5,1.25,1.75'),
                ([3, 1, 2], b'2,1.5,2.5'),
                ([3, 2, 4, 1], b'2.5,1.75,3.25'),
                ([5, 1, 4, 2, 3], b'3,2,4')]:
            data = 'x\n' + ''.join(f'{v}\n' for v in rows)
            self.cases(['csv batch_size=1 | stats p25,median,p75 | csv'], data.encode(),
                       b'column,median,p25,p75\nx,' + expected + b'\n')
        self.cases(['scan', 'sum,avg'], b'x\n1e16\n1\n-1e16\n',
                   b'column,sum,avg\nx,1,0.3333333333333333\n')
        self.cases(['scan', 'sum,avg'], b'x\n1e100\n1e16\n1\n-1e16\n-1e100\n',
                   b'column,sum,avg\nx,1,0.2\n')
        self.cases(['scan', 'sum,avg'], b'x\n1e100\n1e16\n1\n-1e100\n-1e16\n',
                   b'column,sum,avg\nx,1,0.2\n')
        self.cases(['csv batch_size=1 | stats sum,avg | csv'],
                   b'x\n9007199254740993\n-9007199254740992\n', b'column,sum,avg\nx,1,0.5\n')

    def test_stats_integer_endpoints(self):
        data = b'x,name\n9007199254740993,a\n9007199254740992,b\n'
        self.cases(['csv batch_size=1 | stats min,max | jsonl'], data,
                   b'{"column":"x","min":9007199254740992,"max":9007199254740993}\n'
                   b'{"column":"name","min":null,"max":null}\n')
        limits = b'x\n9223372036854775807\n-9223372036854775808\n'
        self.cases(['csv | scan min,max | jsonl safe_integers=true'], limits,
                   b'{"column":"x","min":"-9223372036854775808","max":"9223372036854775807"}\n')
        self.cases(['csv | stats min,max | csv'],
                   b'x,y\n-9007199254740993,1.25\n9223372036854775807,2.1\n',
                   b'column,min,max\nx,-9007199254740993,9223372036854775807\ny,1.25,2.1\n')
        self.cases(['csv | stats max | jsonl'], b'x,y\n90,1.25\n',
                   b'{"column":"x","max":90}\n{"column":"y","max":1.25}\n')

    def test_stats_overflow_cancellation(self):
        for rows, expected in [
                ([1e308, 1e308, -1e308, -1e308], '0,0'),
                ([-1e308, -1e308, 1, 1e308, 1e308], '1,0.2'),
                ([1e308, 5e-324, 1e308, -1e308, -1e308], '5e-324,0'),
                ([1e308, 1e308], 'inf,1e+308'),
                ([sys.float_info.max] * 3 + [-sys.float_info.max] * 2,
                 '1.7976931348623157e+308,3.5953862697246315e+307'),
                ([1e283, -sys.float_info.max, 2.0**969, -2.0**969, -1.0, 1.0,
                  sys.float_info.max, 1.0, -1e283], '1,0.1111111111111111'),
                ([-sys.float_info.max] * 4, '-inf,-1.7976931348623157e+308')]:
            data = 'x\n' + ''.join(f'{v}\n' for v in rows)
            self.cases(['csv batch_size=1 | stats sum,avg | csv'], data.encode(),
                       f'column,sum,avg\nx,{expected}\n'.encode())

    def test_stats_quartile_buffer(self):
        for rows, expected in [(range(1, 7), '3.5,2.25,4.75'),
                               (range(64, 0, -1), '32.5,16.75,48.25')]:
            data = 'x\n' + ''.join(f'{v}\n' for v in rows)
            self.cases(['csv batch_size=1 | scan median,p25,p75 | csv'], data.encode(),
                       f'column,median,p25,p75\nx,{expected}\n'.encode())

    def test_table_display(self):
        self.cases(['--allow-blocking', 'table', 'max_width=2', 'max_rows=2'],
                   'éñç,v\né🙂z,1\n東,2\nskip,3\n'.encode(),
                   '| éñ | v |\n| -- | - |\n| é🙂 | 1 |\n| 東  | 2 |\n'.encode())
        self.cases(['--allow-blocking', 'look'], b'a|b\n"x|y\nz"\n',
                   b'| a\\|b    |\n| ------- |\n| x\\|y\\nz |\n')
        self.cases(['--allow-blocking', 'csv batch_size=1 | table'],
                   b'x\n"a\\b"\n"c\td"\n"\x1b"\n',
                   b'| x    |\n| ---- |\n| a\\\\b |\n| c\\td |\n| \\x1b |\n')
        names = [f'c{i:03}' for i in range(260)]
        data = ','.join(names) + '\n' + ','.join(['v'] * len(names)) + '\n'
        expected = ''.join('| ' + ' | '.join(row) + ' |\n' for row in
                           (names, ['----'] * len(names), ['v   '] * len(names)))
        self.cases(['--allow-blocking', 'look'], data.encode(), expected.encode())

    @unittest.skipUnless(os.name == 'posix', 'requires a pseudo-terminal')
    def test_standalone_terminal_reports(self):
        import tty

        def terminal(data, *args, stream=False):
            master, slave = os.openpty()
            try:
                tty.setraw(slave)
                type(self).invocations += 1
                with subprocess.Popen(self.hosts()[0][1] + ['-q', *args], stdin=subprocess.PIPE,
                                      stdout=slave, stderr=subprocess.PIPE) as p:
                    try:
                        p.stdin.write(data)
                        p.stdin.flush()
                        with selectors.DefaultSelector() as selector:
                            selector.register(master, selectors.EVENT_READ)
                            if stream:
                                self.assertTrue(selector.select(5), 'terminal blocked until EOF')
                            p.stdin.close()
                            result = bytearray()
                            for _ in range(100):
                                if selector.select(0.05):
                                    result.extend(os.read(master, 65536))
                                elif p.poll() is not None:
                                    break
                            else:
                                self.fail('terminal output did not finish')
                        self.assertEqual(p.wait(timeout=5), 0, p.stderr.read())
                        return bytes(result)
                    finally:
                        if p.poll() is None:
                            p.kill()
            finally:
                os.close(master)
                os.close(slave)

        data = b'column,count,price\nitem,8,4\n'
        self.assertEqual(terminal(data, 'csv batch_size=1 | head 1 | csv', stream=True), data)
        self.assertEqual(terminal(CSV, '--raw', 'stats', 'count'), b'column,count\nname,2\nage,2\n')
        self.assertEqual(terminal(CSV, '--to', 'tsv', 'stats', 'count'), b'column\tcount\nname\t2\nage\t2\n')
        self.assertIn(b'1 row\x1b', terminal(CSV, 'csv | head 1 | stats count | csv'))
        report = terminal(b'"a""b",y\n,1\n3,2\n', 'scan')
        self.assertIn(b'a"b', report)
        self.assertIn(b'2 rows', report)
        self.assertIn(b'missing', report)
        report = terminal(b'"a\nb",z\n4,2\n', 'stats', 'count')
        self.assertIn(b'a\\nb', report)
        report = terminal(b'x\n2\n3\n', 'stats', 'sum')
        self.assertIn(b'sum', report)
        self.assertIn(b'5', report)
        self.assertNotIn(b'0 rows', report)
        names = ','.join(f'x{i:03}' for i in range(260))
        wide = names + '\n' + ','.join(['1'] * 260) + '\n'
        self.assertIn(b'x259', terminal(wide.encode(), 'stats', 'count'))

    def test_stream_before_eof(self):
        for host, cmd, extra in self.hosts():
            with self.subTest(host=host):
                type(self).invocations += 1
                with subprocess.Popen(cmd + ['-q', 'head', '1'], env={**os.environ, **extra},
                                      stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                      stderr=subprocess.PIPE, bufsize=0) as p:
                    try:
                        # Fill a decoder batch while leaving the pipe open below the sniff cap.
                        p.stdin.write(b'id,x\n' + b'1,2\n' * 8192)
                        with selectors.DefaultSelector() as selector:
                            selector.register(p.stdout, selectors.EVENT_READ)
                            self.assertTrue(selector.select(5), 'no output before EOF')
                            early = os.read(p.stdout.fileno(), 1024)
                        self.assertTrue(early)
                        tail, error = p.communicate(timeout=5)
                        self.assertEqual(p.returncode, 0, error)
                        self.assertEqual(early + tail, b'id,x\n1,2\n')
                    finally:
                        if p.poll() is None:
                            p.kill()

    def test_files(self):
        with tempfile.TemporaryDirectory() as d:
            src = Path(d)/'cities.tsv'
            src.write_bytes(TSV)
            self.cases(['-i', str(src), 'head', '1'], b'', b'name\tage\nNew York\t25\n')
            dest = Path(d)/'cities.jsonl'
            self.cases(['-i', str(src), '-o', str(dest), 'head', '1'], b'',
                       JSONL.splitlines(True)[0], destination=dest)
            self.cases(['-i', str(src), '-o', str(dest), 'tsv | head 1 | csv'], b'',
                       CSV.splitlines(True)[0] + CSV.splitlines(True)[1], destination=dest)
            src = Path(d) / 'records.unknown'
            src.write_bytes(JSONL)
            self.cases(['-i', str(src), 'head', '1'], b'', JSONL.splitlines(True)[0])
            with_source = json.dumps({'name': 'New York', 'age': 25, 'src': str(src)},
                                     separators=(',', ':')).encode() + b'\n'
            self.cases(['-i', str(src), 'head 1 | source-name src'], b'', with_source)
            compressed = Path(d) / 'cities.tsv.gz'
            compressed.write_bytes(gzip.compress(TSV))
            for host, cmd, extra in self.hosts():
                with self.subTest(host=host, gzip=True):
                    type(self).invocations += 1
                    result = subprocess.run(cmd + ['-q', '-i', str(compressed), 'head', '1'],
                                            env={**os.environ, **extra}, capture_output=True, timeout=10)
                    if host in ('npm', 'wasm'):
                        self.assertEqual(result.returncode, 0, result.stderr)
                        self.assertEqual(result.stdout, b'name\tage\nNew York\t25\n')
                    else:
                        self.assertNotEqual(result.returncode, 0)
                        self.assertIn(b'decompress gzip', result.stderr)
            src = Path(d) / 'events.txt'
            src.write_bytes(b'first line\nsecond line\n')
            self.cases(['-i', str(src), 'head', '1'], b'', b'first line\n')
            self.cases(['-i', str(Path(d) / 'file.json'), 'head', '1'], b'',
                       b'JSON array', fail=True)


if __name__ == '__main__':
    unittest.main()
