#!/usr/bin/env python3
"""Build the system component test programs of one clean candidate and seal them.

The programs are built once, with exactly the features of the gate, from the
committed sources and the locked dependencies. Each is copied read-only into
the output folder, and a receipt names the commit, its tree, the digests of
dependencies/source-lock.json and Cargo.lock, the command, and the path and
sha256 of each program. scripts/verify-gate6-final-system-components.py reads
that receipt and runs nothing that differs from it.
"""

import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess


ROOT = Path(__file__).resolve().parents[1]
FORMAT = 'connect/gate6-system-component-programs/1'
PACKAGE = 'connect-server'
FEATURES = 'test-support,fault-injection'
TARGETS = ('gate6_replacement_video', 'gate6_canonical_runtime', 'gate6_canonical_webtransport')


def digest(path):
    with path.open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def git(root, *arguments):
    return subprocess.check_output(['git', *arguments], cwd=root, text=True).strip()


def identity(root, expected=None):
    """The commit that is built. Nothing may differ from what is committed."""
    if git(root, 'status', '--porcelain'):
        raise ValueError('Commit the complete candidate before its programs are sealed')
    source = git(root, 'rev-parse', 'HEAD')
    if expected is not None and source != expected:
        raise ValueError(f'The checkout is at {source}, the run is for {expected}')
    return {'source': source, 'tree': git(root, 'rev-parse', 'HEAD^{tree}'),
            'source_lock_sha256': digest(root / 'dependencies/source-lock.json'),
            'cargo_lock_sha256': digest(root / 'Cargo.lock')}


# Test programs are built without debug information. With it one link of
# these programs takes 8 to 9 GB, three run at once, and the gate's guest has
# 12 GB: the kernel killed the linker. The setting is part of the command, so
# the receipt names it and no environment can change it.
PROFILE = ('profile.dev.debug=0', 'profile.test.debug=0')


def command():
    """The builds, one after another, so that never two programs link at once.

    Three test programs and the server program linking at the same time took
    more memory than a guest of 12 GB has, also without debug information, and
    the kernel killed the linker. The first step compiles the libraries with
    every processor and links only the library's own test program. Each later
    step has one job: it links the server program if that is still owed, then
    one test program, one after the other.
    """
    start = ['cargo', 'test', '--locked', '--offline', '--no-run', '--message-format=json']
    for setting in PROFILE:
        start += ['--config', setting]
    start += ['-p', PACKAGE, '--features', FEATURES]
    return [start + ['--lib']] + [start + ['--jobs', '1', '--test', target] for target in TARGETS]


def built_programs(messages):
    """Exactly one test program for each target, as the compiler reports it."""
    found = {}
    for line in messages.splitlines():
        if not line.startswith('{'):
            continue
        message = json.loads(line)
        target = message.get('target') or {}
        if (message.get('reason') != 'compiler-artifact' or target.get('kind') != ['test']
                or target.get('name') not in TARGETS or not message.get('executable')):
            continue
        if target['name'] in found:
            raise ValueError(f'{target["name"]} was built twice')
        found[target['name']] = Path(message['executable'])
    missing = [target for target in TARGETS if target not in found]
    if missing:
        raise ValueError('No program was built for ' + ', '.join(missing))
    return found


def seal(root, output, expected=None, build=None):
    before = identity(root, expected)
    if output.exists():
        raise FileExistsError(f'{output} exists; name a new folder')
    build = build or (lambda arguments: subprocess.run(
        arguments, cwd=root, check=True, stdout=subprocess.PIPE, text=True).stdout)
    # The folder is made only once there is something to put in it, so that a
    # build that could not start leaves nothing a second try would meet.
    programs = built_programs('\n'.join(build(step) for step in command()))
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    binaries = {}
    for target in TARGETS:
        copy = output / target
        shutil.copyfile(programs[target], copy)
        copy.chmod(0o400)
        sha256 = digest(copy)
        if sha256 != digest(programs[target]):
            raise OSError(f'The copy of {target} differs from what was built')
        binaries[target] = {'path': str(copy.resolve()), 'sha256': sha256}
    # A build must not have changed what it was built from.
    if identity(root, expected) != before:
        raise ValueError('The checkout changed while its programs were built')
    receipt = dict(before, format=FORMAT, command=command(), package=PACKAGE,
                   features=FEATURES, binaries=binaries)
    path = output / 'receipt.json'
    descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o400)
    with os.fdopen(descriptor, 'w') as stream:
        json.dump(receipt, stream, indent=2, sort_keys=True)
        stream.write('\n')
    return path, receipt


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--workspace', type=Path, default=ROOT, help='Clean checkout of the candidate')
    parser.add_argument('--output', type=Path, required=True, help='New folder for the programs and receipt.json')
    parser.add_argument('--expected-revision', help='Refuse any other commit')
    options = parser.parse_args()
    os.umask(0o077)
    path, receipt = seal(options.workspace.resolve(strict=True), options.output.resolve(),
                         options.expected_revision)
    print(json.dumps({'receipt': str(path), 'receipt_sha256': digest(path),
                      'source': receipt['source'], 'tree': receipt['tree']}), flush=True)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
