#!/usr/bin/env python3
"""Rerun reviewed wire selectors on the clean Linux ARM64 source checkout.

After scripts/prepare-dependencies.sh use --build for all four Cargo programs
or --sdk DIR to take gate6_canonical_runtime from a verified G6-070 run on
this revision and build the other three programs. The proposed receipt
stays under .local/ for independent review. This command never promotes a row.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import platform
import runpy
import shutil
import subprocess
import tempfile

from runtime_validation_receipts import references, require
from runtime_wire_receipts import ARGS, ROOT, SDK_BINARY, assignments, build, project, selectors

SCRIPTS = ROOT / 'scripts'


def git(*args):
    return subprocess.check_output(['git', *args], cwd=ROOT, text=True).strip()


def run(directory, binary, cases, sdk, source):
    selected = [(key, name, path) for key, (owner, name, path) in cases.items() if owner == binary]
    package = Path(selected[0][2]).parts[1]
    args = build(binary, package, source if sdk else None)
    if sdk and binary == SDK_BINARY:
        program = sdk / 'proof' / binary
    else:
        # Keep each package separate. Installation conformance must never
        # inherit test-support through feature unification with the server.
        with (directory / (binary + '.cargo')).open('xb') as output:
            subprocess.run(args, cwd=ROOT, stdout=output, check=True)
        with (directory / (binary + '.cargo')).open() as log:
            [program] = [Path(row['executable']) for row in map(json.loads, log)
                         if row.get('executable') and row['profile']['test'] and row['target']['name'] == binary]

    def digest():
        with program.open('rb') as stream:
            return hashlib.file_digest(stream, 'sha256').hexdigest()

    report = dict(source=source, tree=git('rev-parse', 'HEAD^{tree}'), build=args,
                  binary=str(program), sha256=digest(), platform=platform.platform(), results=[])
    for i, (key, selector, _) in enumerate(selected):
        tag = key if key.startswith('RTEST-') else 'MEDIA'
        name = (tag if tag != 'MEDIA' else f'{binary}-{i}') + '.log'
        command = [str(program), selector, *ARGS]
        with (directory / name).open('xb') as output:
            code = subprocess.run(command, cwd=ROOT / 'crates' / package, timeout=640,
                                  stdout=output, stderr=subprocess.STDOUT).returncode
        data = (directory / name).read_bytes()
        report['results'].append(dict(name=tag, selector=selector, command=command, code=code, passed=code == 0,
                                      log=name, sha256=hashlib.sha256(data).hexdigest()))
    require(digest() == report['sha256'], 'Wire executable changed')
    (directory / (binary + '.json')).write_text(json.dumps(report, indent=2))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument('--sdk', type=Path, help='Verified G6-070 run for the current revision')
    mode.add_argument('--build', action='store_true', help='Build all four programs with Cargo')
    args = parser.parse_args()
    sdk = args.sdk.resolve() if args.sdk else None
    require(platform.system() == 'Linux' and platform.machine() == 'aarch64', 'Require Linux ARM64')
    require(not any(name in os.environ for name in (
        'CONNECT_COS05_WRITER_EXECUTABLE', 'CONNECT_COS05_MODEL_RECOVERY',
        'CONNECT_COS05_CRASH_WORKER_DIRECTORY', 'CONNECT_COS05_CRASH_POINT')),
        'Require same-build handoff supervision without worker overrides')
    require(not git('status', '--porcelain'), 'Require clean checkout')
    source = git('rev-parse', 'HEAD')
    os.environ.setdefault('RUST_MIN_STACK', '67108864')
    os.environ.setdefault('CARGO_BUILD_JOBS', '1')
    if sdk:
        tool = runpy.run_path(str(SCRIPTS / 'check-gate-6-sdks.py'))
        tool['verify_evidence'](sdk)
        # Every start of the one SDK test that may be started again stays visible to the reviewer of this receipt.
        starts = tool['repeat'].told(json.loads((sdk / 'result.json').read_bytes())['tests'])
        print(*starts, sep='\n', flush=True)
    tx = runpy.run_path(str(SCRIPTS / 'check-session-runtime-transactions.py'))
    cases = assignments(tx['WIRE_CHECKS'], tx['MEDIA_PROOFS'],
                        tx['read']('docs/developer/connect-runtime-change-review.json'),
                        references(tx['read']('docs/developer/connect-validation-ids.json')))
    (ROOT / '.local').mkdir(exist_ok=True)
    folder = Path(tempfile.mkdtemp(prefix='wire-', dir=ROOT / '.local'))
    print(folder, flush=True)
    directory = folder / 'raw'
    directory.mkdir()
    shutil.copyfile(__file__, directory / 'wire.py')
    (directory / 'wire-selectors.tsv').write_text(selectors(cases))
    for binary in sorted({v[0] for v in cases.values()}):
        print(binary, flush=True)
        run(directory, binary, cases, sdk, source)
    require(git('rev-parse', 'HEAD') == source and not git('status', '--porcelain'), 'Wire source changed')
    receipt = project(directory, cases, json.loads((sdk / 'result.json').read_bytes()) if sdk else None)
    if sdk:
        receipt['sdk_starts'] = starts
    (folder / 'review.json').write_text(json.dumps(receipt, indent=2) + '\n')
    require(all(row['result'] == 'Passed' for g in receipt['groups'].values() for row in g['checks']),
            'Failed wire checks remain open')


if __name__ == '__main__':
    main()
