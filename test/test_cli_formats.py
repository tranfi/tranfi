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

    def cases(self, argv, data, expected, *, fail=False, destination=None):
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
                else:
                    self.assertEqual(p.returncode, 0, p.stderr)
                    self.assertEqual(p.stdout, b"" if destination else expected)
                    if destination:
                        self.assertEqual(destination.read_bytes(), expected)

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
