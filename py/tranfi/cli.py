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
import json
import os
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
  tranfi 'csv | head 10 | csv'                 # first N rows
  tranfi 'csv | top-k 10 age | csv'            # bounded top rows by column
  tranfi 'csv | stats | jsonl'                 # aggregate stats
  tranfi profile                               # built-in recipe
''')
    parser.add_argument('pipeline', nargs='?', help='DSL string or recipe name')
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

    # Get pipeline text
    if args.file:
        with open(args.file, 'r') as f:
            pipeline_text = f.read()
    elif args.pipeline:
        pipeline_text = args.pipeline
    else:
        parser.error('no pipeline specified')

    # Parse: recipe name, JSON, or DSL
    pt = pipeline_text.strip()
    if pt.startswith('{'):
        plan_json = pt
    elif '|' not in pt and ' ' not in pt:
        # Try built-in recipe
        recipe_dsl = _ffi.recipe_find_dsl(pt)
        if recipe_dsl:
            pipeline_text = recipe_dsl
            plan_json = _ffi.compile_dsl(recipe_dsl)
        else:
            plan_json = _ffi.compile_dsl(pipeline_text)
    else:
        plan_json = _ffi.compile_dsl(pipeline_text)

    if args.target == 'sql':
        print(_ffi.compile_to_sql(pipeline_text, dialect=args.dialect))
        return

    # Compilation does not execute the plan or grant permission to buffer input.
    if args.json or args.target == 'json':
        print(plan_json)
        return

    plan_json = prepare_native_plan(plan_json, allow_blocking=args.allow_blocking,
                                    memory=args.memory, spill_dir=args.spill_dir)
    handle = _ffi.pipeline_create(plan_json, allow_fs=True, allow_rules_file=True,
                                  allow_spill=bool(args.spill_dir))
    fin = fout = None

    try:
        # Open I/O
        if args.input:
            fin = open(args.input, 'rb')
        else:
            fin = sys.stdin.buffer

        if args.output:
            fout = open(args.output, 'wb')
        else:
            fout = sys.stdout.buffer

        # Stream input
        total_bytes = 0
        while True:
            chunk = fin.read(CHUNK_SIZE)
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
        if args.input and fin is not None:
            fin.close()
        if args.output and fout is not None:
            fout.close()



if __name__ == '__main__':
    main()
