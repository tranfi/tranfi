from pathlib import Path
import os
import subprocess
import sys
from setuptools import Extension, __version__ as setuptools_version, setup

# Older system backends can shadow the build dependencies and emit UNKNOWN-0.0.0.
if int(setuptools_version.split(".", 1)[0]) < 77:
    raise SystemExit(
        f"Tranfi requires setuptools>=77, loaded {setuptools_version}. "
        "Install in a virtual environment with build isolation enabled."
    )

here = os.path.dirname(os.path.abspath(__file__))
csrc = os.path.join(here, 'csrc')
repo_root = os.path.dirname(here)
src_dir = os.path.join(repo_root, 'src')


def _source_files(directory):
    if not os.path.isdir(directory):
        return []
    return [
        str(path.relative_to(directory))
        for path in sorted(Path(directory).rglob('*'))
        if path.is_file() and (path.suffix in ('.c', '.h')
                               or path.name.startswith('LICENSE-'))
    ]


def _needs_sync(files):
    if not files:
        return False
    if not os.path.isdir(csrc):
        return True
    if set(files) != set(_source_files(csrc)):
        return True
    for name in files:
        src = os.path.join(src_dir, name)
        dst = os.path.join(csrc, name)
        if not os.path.isfile(dst):
            return True
        if Path(src).read_bytes() != Path(dst).read_bytes():
            return True
    return False


# uv extracts sdists into src/. That directory is the package, not canonical C.
repo_files = _source_files(src_dir) if os.path.isfile(os.path.join(src_dir, 'tranfi.h')) else []
sync_script = os.path.join(here, 'scripts', 'sync-csrc.py')
if _needs_sync(repo_files):
    print('setup.py: syncing csrc/ from repo sources...')
    subprocess.check_call([sys.executable, sync_script])
elif not os.path.isdir(csrc):
    raise SystemExit(
        'csrc/ directory not found and repo src/ is unavailable.\n'
        'Run from the repo: python py/scripts/sync-csrc.py'
    )

# Native extension excludes CLI and both raw Emscripten shims. Prepared-transform
# Python calls the in-process transform API directly, never the wasm32 handle table.
exclude = {'main.c', 'wasm_api.c', 'transform_wasm_api.c'}
sources = [
    os.path.join('csrc', f)
    for f in sorted(os.listdir(csrc))
    if f.endswith('.c') and f not in exclude
] + ['tranfi/_native.c']

setup(options={'bdist_wheel': {'py_limited_api': 'cp39'}},
    ext_modules=[
        Extension(
            'tranfi._native',
            py_limited_api=True, define_macros=[('Py_LIMITED_API', '0x03090000')],
            sources=sources,
            include_dirs=[csrc],
            extra_compile_args=[
                '-std=c11',
                '-O2',
                '-D_POSIX_C_SOURCE=200809L',
                '-D_XOPEN_SOURCE=700',
                '-D_FORTIFY_SOURCE=3',
                '-Werror=implicit-function-declaration',
                '-Werror=incompatible-pointer-types',
                '-Wformat',
                '-Werror=format-security',
                '-Werror=unused-result',
                '-fno-common',
                '-fstack-protector-strong',
                '-fno-fast-math',
                '-ffp-contract=off',
            ],
            libraries=['m'],
        )
    ]
)
