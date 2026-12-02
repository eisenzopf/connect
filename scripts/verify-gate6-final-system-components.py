#!/usr/bin/env python3
"""Run the recorded local arm64 system component tests from one sealed binary at a time.

The input JSON records source, source_lock_sha256, and binary entries keyed by
Cargo test target. Each binary entry has an absolute archive path and sha256.
Installed Firefox, enrollment and shipped-CLI tests have their own runners.
"""

import argparse
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import shutil
import signal
import subprocess
import tempfile
import time

from lib.native_matrix_process import NativeOwner, publish


ROOT = Path(__file__).resolve().parents[1]
INVENTORY = 'docs/evidence/gate-6/final-system-verification-inventory.json'
TARGETS = ('gate6_replacement_video', 'gate6_canonical_runtime', 'gate6_canonical_webtransport')
FIREFOX = 'actual_firefox_public_av_advances_before_first_original_completed_and_activated'
DIAGNOSTIC = 'ephemeral_established_six_source_av_survives_full_production_diagnostic_sink'
CRASH = 'production_sigkill_native_answer_before_confirmation_never_becomes_ready_eddsa'
PASS = re.compile(r'^test result: ok\. 1 passed; 0 failed; 0 ignored; 0 measured;', re.M)
FORBIDDEN_ENV = (
    'CONNECT_G6058_DIAGNOSTIC_PRESSURE_CHILD', 'CONNECT_G6058_DIAGNOSTIC_PRESSURE_EVIDENCE',
    'CONNECT_G6_CRASH_ROOT', 'CONNECT_G6_CRASH_ALGORITHM', 'CONNECT_G6_CRASH_PHASE',
)


def digest(path):
    with path.open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def source_identity(root):
    source = subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=root, text=True).strip()
    changes = subprocess.check_output(['git', 'status', '--porcelain'], cwd=root, text=True)
    if changes:
        raise ValueError('The verification checkout must be the clean, sealed source')
    return source, digest(root / 'dependencies/source-lock.json')


def scheduled_cases(inventory):
    selected = {name: [] for name in TARGETS}
    excluded = []
    for group in inventory['serial_system_checks']:
        for case in group['cases']:
            target = group['target']
            if target in TARGETS and case != FIREFOX:
                selected[target].append(case)
            else:
                excluded.append({'target': target, 'case': case})
    for target, cases in selected.items():
        if not cases or len(set(cases)) != len(cases):
            raise ValueError(f'Empty or ambiguous inventory for {target}')
    return selected, excluded


def list_cases(binary, root, ignored=False):
    command = [str(binary), '--list']
    if ignored:
        command.append('--ignored')
    listing = subprocess.run(command, stdin=subprocess.DEVNULL, capture_output=True, text=True,
                             timeout=30, cwd=root, check=True).stdout
    return set(re.findall(r'^(\S+): test$', listing, re.M))


def resolve_cases(binary, root, requested):
    available = list_cases(binary, root)
    ignored = list_cases(binary, root, ignored=True)
    exact = []
    for case in requested:
        found = [name for name in available if name == case or name.endswith('::' + case)]
        if len(found) != 1:
            raise ValueError(f'Expected one exact libtest name for {case}, found {sorted(found)}')
        exact.append((found[0], found[0] in ignored))
    if len({name for name, _ in exact}) != len(exact):
        raise ValueError('Distinct inventory selectors resolved to the same actual test')
    return exact


def require_same_copy(source, destination):
    source_hash = digest(source)
    shutil.copyfile(source, destination)
    if digest(destination) != source_hash:
        raise OSError(f'Archive copy differs from the original {source.name}')
    return source_hash


def seal_binary(entry, target, directory):
    archive = Path(entry['path'])
    if not archive.is_absolute() or not archive.is_file():
        raise ValueError(f'{target} archive must be an existing absolute path')
    expected = entry['sha256']
    if digest(archive) != expected:
        raise ValueError(f'{target} archive does not match the compiler receipt digest')
    sealed = directory / target
    try:
        shutil.copyfile(archive, sealed)
        if digest(sealed) != expected:
            raise ValueError(f'{target} changed while sealing the internal copy')
        sealed.chmod(0o500)
    except BaseException:
        sealed.unlink(missing_ok=True)
        raise
    return sealed


def check_fixture_inputs(directory, receipt, ffmpeg):
    if not ffmpeg.is_file() or not os.access(ffmpeg, os.X_OK):
        raise ValueError('Expected an executable local ffmpeg explicit decoder')
    manifest = json.loads(receipt.read_text())
    observed = {name: {'sha256': digest(directory / name), 'bytes': (directory / name).stat().st_size}
                for name in ('red.vp8', 'blue.vp8', 'green.vp8')}
    if observed != manifest:
        raise ValueError('VP8 payloads differ from their prior local verification receipt')
    return {'vp8': observed, 'ffmpeg': {'path': str(ffmpeg), 'sha256': digest(ffmpeg)}}


def group_drained(group):
    if group is None:
        return False
    until = time.monotonic() + 2
    while True:
        try:
            # Existence only. The live original supervisor owns all signals.
            os.killpg(group, 0)
        except ProcessLookupError:
            return True
        if time.monotonic() >= until:
            return False
        time.sleep(.02)


def archive_diagnostic(log, scratch, output, binary_sha256):
    matches = re.findall(r'^diagnostic_pressure_child=(\{[^\n]+\})$', log, re.M)
    if len(matches) != 1:
        return False
    receipt = json.loads(matches[0])
    nested = Path(receipt['private_evidence']).resolve(strict=True)
    if nested.parent != scratch or not nested.name.startswith('g6058-diagnostic-pressure-'):
        raise ValueError('Diagnostic child evidence escaped its owned internal scratch')
    for name in ('child.json', 'child.log', 'sink.json'):
        path = nested / name
        if path.is_symlink() or not path.is_file():
            if name == 'sink.json' and receipt['exit_code'] != 0:
                continue
            raise ValueError(f'Diagnostic owner evidence missing {name}')
        require_same_copy(path, output / name)
    return (receipt['joined'] is True and receipt['outer_timeout'] is False
            and receipt['exit_code'] == 0 and receipt['pid'] == receipt['process_group']
            and receipt['binary_sha256'] == receipt['binary_sha256_after'] == binary_sha256
            and group_drained(receipt['process_group']))


def wait_case(owner, timeout):
    deadline = time.monotonic() + timeout
    while True:
        result = owner.poll()
        if result is not None:
            return result, False
        if not owner.alive():
            raise RuntimeError('Original supervisor exited before its child completion receipt')
        if time.monotonic() >= deadline:
            return None, True
        time.sleep(.03)


def run_case(binary, identity, exact, ignored, output, scratch, timeout, env, root):
    scratch.mkdir(mode=0o700)
    output.mkdir(mode=0o700)
    environment = {key: value for key, value in env.items() if key not in FORBIDDEN_ENV}
    environment.update(TMPDIR=str(scratch), RUST_MIN_STACK='8388608')
    environment.pop('CONNECT_G6_CRASH_CAPTURE', None)
    if exact.endswith('::' + CRASH):
        environment['CONNECT_G6_CRASH_CAPTURE'] = str(output / 'native-crash.json')
    command = [str(binary), '--exact', '--test-threads=1', '--nocapture', exact]
    if ignored:
        command.append('--ignored')
    log = scratch / 'original.log'
    entered = time.monotonic()
    owner = NativeOwner(command, scratch / 'owner', log, cwd=root, env=environment)
    exit_code = None
    timed_out = interrupted = False
    fault = None
    try:
        exit_code, timed_out = wait_case(owner, timeout)
    except KeyboardInterrupt:
        interrupted = True
        # This test has a distinct child PGID and an original 60s join
        # boundary. Keep that Rust owner live through its original cleanup.
        if exact.endswith('::' + DIAGNOSTIC):
            exit_code, timed_out = wait_case(owner, 90)
    except (OSError, RuntimeError, ValueError, subprocess.SubprocessError) as error:
        fault = type(error).__name__
    finally:
        custody = owner.close()
    drained = group_drained(owner.pid)
    log_hash = require_same_copy(log, output / 'test.log')
    nested = True
    result_lines = []
    with (output / 'test.log').open(errors='replace') as stream:
        for line in stream:
            if line.startswith('test result: '):
                result_lines.append(line)
            marker = line.find('diagnostic_pressure_child=')
            if marker >= 0:
                result_lines.append(line[marker:])
    result_lines = ''.join(result_lines)
    if exact.endswith('::' + DIAGNOSTIC):
        try:
            nested = archive_diagnostic(result_lines, scratch, output, identity['binary_sha256'])
        except (KeyError, OSError, ValueError) as error:
            fault = type(error).__name__
            nested = False
    passed = (exit_code == 0 and PASS.search(result_lines) is not None and not timed_out and not interrupted
              and fault is None and custody['original_supervisor_joined']
              and custody['original_workers_joined'] and not custody['forced'] and drained and nested)
    receipt = {**identity, 'test': exact, 'ignored_selector': ignored,
               'archive_log_sha256': log_hash, 'exit_code': exit_code, 'timed_out': timed_out,
               'interrupted': interrupted, 'fault': fault, 'outer_supervisor_pgid': owner.pid,
               'outer_group_drained': drained, 'fixture_child_joined': nested, 'custody': custody, 'passed': passed,
               'wall_seconds': round(time.monotonic() - entered, 3)}
    publish(output / 'receipt.json', receipt)
    return receipt


def interrupt(*_):
    raise KeyboardInterrupt


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--workspace', type=Path, default=ROOT, help='Clean checkout used for the sealed build')
    parser.add_argument('--sealed', type=Path, required=True, help='Exact system binary archive receipt JSON')
    parser.add_argument('--av-fixture-dir', type=Path, required=True)
    parser.add_argument('--av-fixture-receipt', type=Path, help='Defaults to vp8-sha256.json beside the fixture directory')
    parser.add_argument('--ffmpeg', type=Path, required=True)
    parser.add_argument('--case-timeout', type=int, default=240,
                        help='Outer seconds of process custody only, minimum 120')
    parser.add_argument('--resolve-only', action='store_true', help='Check unique exact names without running tests')
    options = parser.parse_args()
    if platform.system() != 'Darwin' or platform.machine() != 'arm64':
        parser.error('This qualification runner uses the local Mac arm64 host')
    if options.case_timeout < 120:
        parser.error('The outer owner must leave time for the original test to join its child groups')
    os.umask(0o077)
    signal.signal(signal.SIGTERM, interrupt)
    root = options.workspace.resolve(strict=True)
    sources, lock = source_identity(root)
    inventory = root / INVENTORY
    manifest = json.loads(options.sealed.read_text())
    if (manifest['source'], manifest['source_lock_sha256']) != (sources, lock):
        raise ValueError('Sealed binary source or dependency lock differs from the actual checkout')
    selected, excluded = scheduled_cases(json.loads(inventory.read_text()))
    av = options.av_fixture_dir.resolve(strict=True)
    ffmpeg = options.ffmpeg.resolve(strict=True)
    inputs = check_fixture_inputs(av, options.av_fixture_receipt or av.parent / 'vp8-sha256.json', ffmpeg)
    environment = dict(os.environ, CONNECT_GATE6_AV_FIXTURE_DIR=str(av), CONNECT_GATE6_FFMPEG=str(ffmpeg))
    private = root / '.local/gate-6'
    private.mkdir(parents=True, exist_ok=True)
    output = Path(tempfile.mkdtemp(prefix='final-system-components-', dir=private))
    scratch = Path(tempfile.mkdtemp(prefix='g6058-final-system-components-', dir='/private/tmp'))
    summary = {'source': sources, 'source_lock_sha256': lock, 'inventory_sha256': digest(inventory),
               'fixture_digests': inputs, 'resolve_only': options.resolve_only, 'excluded': excluded,
               'scratch': str(scratch), 'targets': {}, 'passed': False}
    publish(output / 'summary.json', summary)
    print(output, flush=True)
    stopped = False
    for target, requested in selected.items():
        entry = manifest['binaries'][target]
        directory = scratch / target
        directory.mkdir(mode=0o700)
        target_output = output / target
        target_output.mkdir(mode=0o700)
        binary = seal_binary(entry, target, directory)
        target_record = {'archive': entry, 'cases': [], 'sealed_copy_removed': False}
        summary['targets'][target] = target_record
        try:
            resolved = resolve_cases(binary, root, requested)
            target_record['resolved'] = [{'test': exact, 'ignored': ignored} for exact, ignored in resolved]
            if not options.resolve_only:
                for index, (exact, ignored) in enumerate(resolved, 1):
                    case = f'{index:02d}-{exact.rsplit("::", 1)[-1]}'
                    identity = {'source': sources, 'source_lock_sha256': lock,
                                'target': target, 'binary_sha256': entry['sha256']}
                    receipt = run_case(binary, identity, exact, ignored, target_output / case,
                                       directory / case, options.case_timeout, environment, root)
                    target_record['cases'].append(receipt)
                    publish(output / 'summary.json', summary)
                    print(f'{exact} {"passed" if receipt["passed"] else "failed"}', flush=True)
                    if (receipt['interrupted'] or receipt['timed_out'] or not receipt['outer_group_drained']
                            or receipt['custody']['forced'] or not receipt['fixture_child_joined']):
                        stopped = True
                        break
        finally:
            if not stopped:
                binary.unlink()
                target_record['sealed_copy_removed'] = True
            publish(output / 'summary.json', summary)
        if stopped:
            break
    summary['passed'] = (not options.resolve_only and not stopped
                         and len(summary['targets']) == len(selected)
                         and all(len(target['cases']) == len(selected[name])
                                 and all(case['passed'] for case in target['cases'])
                                 for name, target in summary['targets'].items()))
    publish(output / 'summary.json', summary)
    return 0 if options.resolve_only or summary['passed'] else 1


if __name__ == '__main__':
    raise SystemExit(main())
