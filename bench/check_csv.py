"""Compare two native CLIs on the same Linux runner, alternating run order."""
import hashlib
import json
import os
from pathlib import Path
import statistics
import sys
import tempfile

JOBS = [
    'csv | csv',
    'csv | filter "col(age) > 40" | select name,age,city | csv',
    'csv | unique city | csv',
    'csv | group-agg city sum:score:total avg:age:avg_age | csv',
    'csv | jsonl',
    'csv | sort score | csv',
]
ROWS = 160_000
MAX_RATIO = 1.25


def run(cli, job, source, output):
    args = [cli, '--allow-blocking', '-q', '-i', str(source), '-o', str(output), job]
    _, status, usage = os.wait4(os.posix_spawn(cli, args, os.environ), 0)
    if status:
        raise RuntimeError(f'{cli} failed on {job} (status {status})')
    return round(1000 * (usage.ru_utime + usage.ru_stime), 3)


def compare(paths, source, job):
    # Check bytes during warmup. Timed runs discard output to avoid disk jitter.
    output = source.with_suffix('.out')
    hashes = []
    for path in paths:
        run(path, job, source, output)
        with output.open('rb') as f:
            hashes.append(hashlib.sha256(f.read()).hexdigest())
        output.unlink()
    times = [[], []]
    for i in range(6):
        for j in (i % 2, 1 - i % 2):
            times[j].append(run(paths[j], job, source, os.devnull))
    ratio = statistics.median(times[1]) / statistics.median(times[0])
    print(f'{job}  {ratio:.2f}x base CPU time', file=sys.stderr)
    return dict(job=job, base_ms=times[0], candidate_ms=times[1], ratio=ratio,
                output_sha256=hashes, passed=hashes[0] == hashes[1] and ratio <= MAX_RATIO)


def main(base, candidate):
    with tempfile.TemporaryDirectory() as tmp:
        source = Path(tmp) / 'data.csv'
        with source.open('w') as f:
            f.write('name,age,city,score\n')
            for i in range(ROWS):
                name = f'"person, {i}"' if i % 19 == 0 else f'person {i}'
                f.write(f'{name},{i % 89},city{i % 101},{i * 193 % 65537}\n')
        results = [compare((base, candidate), source, job) for job in JOBS]
    print(json.dumps(dict(rows=ROWS, max_ratio=MAX_RATIO, results=results), indent=2))
    return int(any(not item['passed'] for item in results))


if __name__ == '__main__':
    sys.exit(main(*sys.argv[1:]))
