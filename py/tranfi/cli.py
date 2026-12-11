"""
cli.py — Tranfi CLI entry point.

Usage:
  tranfi 'csv | filter "age > 25" | csv'  < in.csv
  tranfi -f pipeline.tf < in.csv > out.csv
  tranfi -i input.csv -o output.csv 'csv | top-k 10 age | csv'
  tranfi profile < data.csv
"""

import argparse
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


def run_cli():
    if len(sys.argv) > 1 and sys.argv[1] == 'serve':
        raise SystemExit('The dashboard is now StatSim Transform. Use JSEE to serve its schema; Tranfi provides the processing CLI and library.')

    parser = argparse.ArgumentParser(
        prog='tranfi',
        description='Streaming ETL with a pipe-style DSL.',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog='''\
examples:
  tranfi 'csv | csv'                           # passthrough
  tranfi 'csv | filter "age > 25" | csv'       # filter rows
  tranfi 'csv | select name,age | csv'         # select columns
  tranfi -i data.csv head 10                   # infer format and take 10 rows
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

    args = parser.parse_args()
    words = args.command
    if words[:1] == ['--']:
        words = words[1:]
    elif len(words) > 1 and words[1].split('=')[0] in parser._option_string_actions:
        # Keep trailing CLI options on a single complete pipeline or recipe.
        if any(c in words[0] for c in ('|', ' ', '{')) or _ffi.recipe_find_dsl(words[0]):
            original = words[0]
            args = parser.parse_args(words[1:], namespace=args)
            if args.command:
                parser.error('unexpected extra pipeline argument')
            words = [original]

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
        run_plan(args, plan_json, fin, sample)


def run_plan(args, plan_json, fin, sample):
    plan_json = prepare_native_plan(plan_json, allow_blocking=args.allow_blocking,
                                    memory=args.memory, spill_dir=args.spill_dir)
    handle = _ffi.pipeline_create(plan_json, allow_fs=True, allow_rules_file=True,
                                  allow_spill=bool(args.spill_dir))
    fout = None

    try:
        if args.input:
            _ffi.pipeline_set_source_name(handle, args.input)
        if args.output:
            fout = open(args.output, 'wb')
        else:
            fout = sys.stdout.buffer

        # Stream input
        total_bytes = 0
        while True:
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
            stats = _ffi.pipeline_pull(handle, CHAN_STATS)
            if args.stats_json and args.stats_json != '-':
                with open(args.stats_json, 'wb') as stream:
                    stream.write(stats)
            else:
                sys.stderr.buffer.write(stats)

    finally:
        _ffi.pipeline_free(handle)
        if args.output and fout is not None:
            fout.close()


if __name__ == '__main__':
    main()
