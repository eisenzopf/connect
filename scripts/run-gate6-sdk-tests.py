#!/usr/bin/env python3
"""Run the Node SDK suite with a verified matching package for installed-client fixtures."""
import os
from pathlib import Path
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'sdk/tests'))
from prepare_native_consumer import prepare  # noqa: E402


def main():
    files = sorted((ROOT / 'sdk/tests').glob('*.test.mjs'))
    if not files or files != sorted(Path(name).resolve() for name in sys.argv[1:]):
        raise SystemExit('Pass the complete sdk/tests/*.test.mjs list')
    scratch = ROOT / '.local/gate-6'
    scratch.mkdir(parents=True, exist_ok=True)
    # This example imports the public npm package by name. Never replace a
    # developer installation or silently test another version of the SDK.
    link = ROOT / 'examples/sdk-media/node_modules/@rudeless/connect'
    link.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix='sdk-suite-', dir=scratch) as folder:
        run = Path(folder)
        package = ROOT / 'dist/gate-6' / run.name
        prepare(run / 'node', package)
        client = run / 'node/project/node_modules/@rudeless/connect'
        link.symlink_to(client, target_is_directory=True)
        try:
            result = subprocess.run(['node', '--test', *map(str, files)], cwd=ROOT,
                                    env=dict(os.environ, CONNECT_GATE6_TS_DIST=str(client / 'dist')))
            return result.returncode
        finally:
            if link.is_symlink() and link.readlink() == client:
                link.unlink()


if __name__ == '__main__':
    sys.exit(main())
