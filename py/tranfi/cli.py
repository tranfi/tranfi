"""
cli.py — Tranfi CLI entry point.

Usage:
  tranfi 'csv | filter "age > 25" | csv'  < in.csv
  tranfi -f pipeline.tf < in.csv > out.csv
  tranfi -i input.csv -o output.csv 'csv | top-k 10 age | csv'
  tranfi profile < data.csv
"""

import argparse
import json
import os
import stat
import sys
from contextlib import ExitStack
from . import _ffi
from .memory_policy import prepare_native_plan

CHUNK_SIZE = 64 * 1024
CHAN_MAIN = 0
CHAN_ERRORS = 1
CHAN_STATS = 2


def format_bytes(n):
    if n < 1024:
        return f'{n}B'
    elif n < 1024 * 1024:
        return f'{n / 1024:.1f}KB'
    elif n < 1024 * 1024 * 1024:
        return f'{n / (1024 * 1024):.1f}MB'
    else:
        return f'{n / (1024 * 1024 * 1024):.1f}GB'


def main():
    try:
        run_cli()
    except (OSError, ValueError, RuntimeError) as error:
        raise SystemExit(f'error: {error}') from None


def split_command(parser, argv):
    # Keep operation arguments opaque to argparse (e.g. sort -age). All global
    # options, including those after a complete DSL, must share one parse.
    options = parser._option_string_actions
    i = 0
    while i < len(argv):
        word = argv[i]
        if word == '--':
            return argv[:i], argv[i + 1:]
        if not word.startswith('-'):
            if (i + 1 < len(argv) and argv[i + 1].split('=')[0] in options and
                    (any(c.isspace() or c in '|{' for c in word) or _ffi.recipe_find_dsl(word))):
                return argv[:i] + argv[i + 1:], [word]
            return argv[:i], argv[i:]
        option = options.get(word)
        i += 2 if option and option.nargs != 0 else 1
    return argv, []


def open_destinations(stack, args, fin, plan_json):
    def untruncated(path, flags):
        return os.open(path, flags & ~os.O_TRUNC, 0o666)

    def destination(path, default):
        return stack.enter_context(open(path, 'wb', opener=untruncated)) if path else default

    sources = [os.fstat(fin.fileno())]
    if args.file:
        sources.append(os.stat(args.file))
    for step in json.loads(plan_json)['steps']:
        for key in ('file', 'rules_file', 'rulesFile'):
            path = (step.get('args') or {}).get(key)
            if isinstance(path, str) and path:
                sources.append(os.stat(path))

    out = destination(args.output, sys.stdout.buffer)
    stats = destination(args.stats_json, sys.stderr.buffer) if args.stats_json != '-' else sys.stderr.buffer
    # Compare open files before either truncate, including aliases to new paths.
    regular = []
    for stream in (out, stats if args.stats_json else None):
        if stream is None:
            continue
        info = os.fstat(stream.fileno())
        if stat.S_ISREG(info.st_mode):
            if any(os.path.samestat(info, other) for other in sources):
                raise ValueError('CLI output and another stream refer to the same file')
            sources.append(info)
            if stream not in (sys.stdout.buffer, sys.stderr.buffer):
                regular.append(stream)
    for stream in regular:
        stream.truncate(0)
    return out, stats


def run_cli():
    if len(sys.argv) > 1 and sys.argv[1] == 'serve':
        raise SystemExit('The dashboard is now StatSim Transform. Use JSEE to serve its schema; Tranfi provides the processing CLI and library.')

    parser = argparse.ArgumentParser(
        prog='tranfi',
        allow_abbrev=False,
        description='Streaming ETL with a pipe-style DSL.',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog='''\
examples:
  tranfi 'csv | csv'                           # passthrough
  tranfi 'csv | filter "age > 25" | csv'       # filter rows
  tranfi 'csv | select name,age | csv'         # select columns
  tranfi -i data.csv head 10                   # infer format and take 10 rows
  tranfi view 5 vertical width=72              # display up to 5 rows and exit
  tranfi 'csv | top-k 10 age | csv'            # bounded top rows by column
  tranfi 'csv | stats | jsonl'                 # aggregate stats
  tranfi profile                               # built-in recipe
''')
    parser.add_argument('command', nargs=argparse.REMAINDER, help='DSL, recipe, or operation and arguments')
    parser.add_argument('--from', dest='source_format', help='input format: csv, tsv, jsonl or text')
    parser.add_argument('--to', dest='output_format', help='output format: csv, tsv, jsonl, text or table')
    parser.add_argument('-f', '--file', help='read pipeline from file')
    parser.add_argument('-i', '--input', help='read input from file instead of stdin')
    parser.add_argument('-o', '--output', help='write output to file instead of stdout')
    parser.add_argument('-j', '--json', action='store_true', help='compile only, output JSON plan')
    parser.add_argument('-q', '--quiet', action='store_true', help='suppress stats on stderr')
    parser.add_argument('-p', '--progress', action='store_true', help='show progress on stderr')
    parser.add_argument('-v', '--version', action='store_true', help='show version')
    parser.add_argument('-R', '--recipes', action='store_true', help='list built-in recipes')
    blocking = parser.add_mutually_exclusive_group()
    blocking.add_argument('--allow-blocking', action='store_true', help='allow full-input operations on known-small data')
    blocking.add_argument('--fail-on-blocking', action='store_true', help='reject blocking operations (default)')
    parser.add_argument('--memory', help='native memory policy, e.g. max:64MB')
    parser.add_argument('--spill-dir', help='existing private spill directory')
    parser.add_argument('--stats-json', help='write stats NDJSON to a file; - means stderr')
    parser.add_argument('--target', choices=('native', 'json', 'sql'), default='native')
    parser.add_argument('--dialect', default='duckdb', help='SQL dialect for --target sql')

    options, words = split_command(parser, sys.argv[1:])
    args = parser.parse_args(options)
    if args.command:
        parser.error('unexpected extra pipeline argument')
    if '' in (args.file, args.input, args.output, args.stats_json):
        parser.error('file arguments must be nonempty')

    if args.version:
        print(f'tranfi {_ffi.version()}')
        return

    if args.recipes:
        n = _ffi.recipe_count()
        print(f'Built-in recipes ({n}):\n')
        for i in range(n):
            print(f'  {_ffi.recipe_name(i):<12s} {_ffi.recipe_description(i)}')
            print(f'  {"":12s} {_ffi.recipe_dsl(i)}')
            print()
        return

    if args.file:
        if words:
            parser.error('use either -f or a pipeline argument')
        with open(args.file, encoding='utf-8') as f:
            words = [f.read()]
    if not (words or args.input or args.output or args.source_format or args.output_format):
        parser.error('no pipeline specified')
    compile_only = args.json or args.target in ('json', 'sql')
    if args.target == 'sql':
        _ffi._normalize_sql_dialect(args.dialect)
    request = dict(argv=words, input=args.input, output=args.output,
                   detected='csv' if compile_only else None, target=args.target)
    request.update({'from': args.source_format, 'to': args.output_format})
    if not compile_only and not args.output and sys.stdout.isatty():
        try:
            request['terminal_width'] = os.get_terminal_size(sys.stdout.fileno()).columns
        except OSError:
            pass
    if not compile_only and args.input and args.input.lower().endswith('.gz'):
        parser.error('decompress gzip input before piping it to this CLI')
    with ExitStack() as stack:
        plan_json = _ffi.cli_plan(request)
        fin = None
        sample = bytearray()
        if plan_json == 'null':
            fin = stack.enter_context(open(args.input, 'rb')) if args.input else sys.stdin.buffer
            while not request['detected']:
                chunk = fin.read1(CHUNK_SIZE - len(sample))
                sample.extend(chunk)
                if chunk and len(sample) < CHUNK_SIZE and b'\n' not in chunk and b'\r' not in chunk:
                    continue
                request['detected'] = _ffi.cli_sniff(bytes(sample), not chunk or len(sample) == CHUNK_SIZE)
            plan_json = _ffi.cli_plan(request)
        if compile_only:
            print(plan_json)
            return
        if fin is None:
            fin = stack.enter_context(open(args.input, 'rb')) if args.input else sys.stdin.buffer
        run_plan(stack, args, plan_json, fin, sample)


def run_plan(stack, args, plan_json, fin, sample):
    plan_json = prepare_native_plan(plan_json, allow_blocking=args.allow_blocking,
                                    memory=args.memory, spill_dir=args.spill_dir)
    handle = _ffi.pipeline_create(plan_json, allow_fs=True, allow_rules_file=True,
                                  allow_spill=bool(args.spill_dir))
    try:
        if args.input:
            _ffi.pipeline_set_source_name(handle, args.input)
        fout, stats_out = open_destinations(stack, args, fin, plan_json)

        # Stream input
        total_bytes = 0
        view = ('codec.view.encode' in plan_json and
                json.loads(plan_json)['steps'][-1]['op'] == 'codec.view.encode')
        displayed = False
        while not displayed:
            chunk = bytes(sample) if sample else fin.read1(CHUNK_SIZE)
            sample.clear()
            if not chunk:
                break
            _ffi.pipeline_push(handle, chunk)
            total_bytes += len(chunk)

            # Pull output immediately (streaming)
            while True:
                data = _ffi.pipeline_pull(handle, CHAN_MAIN)
                if not data:
                    break
                fout.write(data)
                displayed = view
                if not args.output:
                    fout.flush()

            if args.progress:
                sys.stderr.write(f'\r{format_bytes(total_bytes)} processed')

        # Finish
        _ffi.pipeline_finish(handle)

        # Pull remaining output
        while True:
            data = _ffi.pipeline_pull(handle, CHAN_MAIN)
            if not data:
                break
            fout.write(data)
        fout.flush()

        if args.progress:
            sys.stderr.write(f'\r{format_bytes(total_bytes)} processed (done)\n')

        # Errors to stderr
        while True:
            data = _ffi.pipeline_pull(handle, CHAN_ERRORS)
            if not data:
                break
            sys.stderr.buffer.write(data)

        if args.stats_json or not args.quiet:
            stats_out.write(_ffi.pipeline_pull(handle, CHAN_STATS))
            stats_out.flush()

    finally:
        _ffi.pipeline_free(handle)


if __name__ == '__main__':
    main()
