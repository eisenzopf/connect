"""The system component tests of a matrix run: built, sealed and run once in the guest.

The cells of a run test the installed server. The component tests are test
programs of the same commit, and they run once, before the first cell. A step
that is missing or red makes the run a failed one. Nothing here skips: a
missing ffmpeg, a missing picture fixture, a name that does not resolve and a
case that was not run are all failures with their reason written down.
"""

import hashlib
import json
from pathlib import PurePosixPath
import subprocess
import uuid


FORMAT = 'connect/gate6-system-component-step/1'
WORKSPACE = PurePosixPath('/workspace')
BUILD_SECONDS = 4 * 3600
RUN_SECONDS = 4 * 3600
FOCUSED = 'not-run-in-a-focused-run'
# Gate 6 is decided on Linux alone. The component script also runs on the
# builder's Mac for trials, and such a run never qualifies.
GATE_HOST = ['Linux', 'aarch64']


def colima(arguments, timeout):
    """Run one command in the gate's guest and return (exit code, output)."""
    done = subprocess.run(['colima', '--profile', 'connect-gate6', 'ssh', '--', *arguments],
                          stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=timeout)
    return done.returncode, done.stdout


def sha256(data):
    return hashlib.sha256(data).hexdigest()


def failed(record, reason, detail=None):
    record.update(status='failed', reason=reason)
    if detail:
        record['detail'] = detail[-2000:]
    return record


def case_lines(summary):
    """One line for each named case, in the inventory's order."""
    lines = []
    for target, record in summary.get('targets', {}).items():
        ran = {case['test']: case for case in record.get('cases', [])}
        for resolved in record.get('resolved', []):
            case = ran.get(resolved['test'])
            verdict = 'not-run' if case is None else 'passed' if case['passed'] else 'failed'
            lines.append({'target': target, 'test': resolved['test'],
                          'ignored_in_source': resolved['ignored'], 'result': verdict})
    return lines


def with_environment(environment, command):
    """The command as the guest runs it. A plain ssh has no cargo on its PATH."""
    if not environment:
        return command
    return ['env', *(f'{key}={value}' for key, value in sorted(environment.items())), *command]


def run_step(revision, remote_output, fixture, ffmpeg, *, environment=None, guest=colima, say=print):
    """Seal the programs and run the named cases. Returns the record of the step.

    `environment` is what the guest's build needs (the coordinator's VM_ENV);
    both scripts run with it.
    """
    record = {'format': FORMAT, 'status': 'running', 'source': revision, 'cases': []}
    if not fixture or not ffmpeg:
        return failed(record, 'component-inputs-not-named',
                      'Name the guest paths of the picture fixture folder and of ffmpeg')
    # The worker must create its own fresh directory after this step. Even
    # creating a child there would consume its exclusive mkdir. Keep the
    # archive beside it and the coordinator's storage control directory.
    worker = PurePosixPath(remote_output)
    if worker.parent != WORKSPACE / '.local' or worker.name == '..':
        return failed(record, 'component-output-outside-run-parent')
    sealed = worker.with_name(f'system-components-{worker.name}-{uuid.uuid4().hex}')
    scripts = WORKSPACE / 'scripts'
    try:
        code, out = guest(with_environment(environment, [
            'python3', str(scripts / 'seal-gate6-system-components.py'),
            '--workspace', str(WORKSPACE), '--output', str(sealed),
            '--expected-revision', revision]), BUILD_SECONDS)
        if code != 0:
            return failed(record, 'component-programs-not-sealed', out.decode(errors='replace'))
        code, receipt_bytes = guest(['cat', str(sealed / 'receipt.json')], 60)
        if code != 0:
            return failed(record, 'component-receipt-unreadable')
        receipt = json.loads(receipt_bytes)
        record.update(receipt_sha256=sha256(receipt_bytes), tree=receipt['tree'],
                      source_lock_sha256=receipt['source_lock_sha256'],
                      cargo_lock_sha256=receipt['cargo_lock_sha256'],
                      command=receipt['command'], binaries=receipt['binaries'])
        if receipt['source'] != revision:
            return failed(record, 'component-receipt-for-another-commit')
        code, out = guest(with_environment(environment, [
            'python3', str(scripts / 'verify-gate6-final-system-components.py'),
            '--workspace', str(WORKSPACE), '--sealed', str(sealed / 'receipt.json'),
            '--av-fixture-dir', str(fixture), '--ffmpeg', str(ffmpeg)]), RUN_SECONDS)
        text = out.decode(errors='replace')
        folder = next((line for line in text.splitlines() if line.startswith('/')), None)
        if folder is None:
            return failed(record, 'component-run-did-not-start', text)
        record['exit_code'] = code
        summary_code, summary_bytes = guest(['cat', str(PurePosixPath(folder) / 'summary.json')], 60)
        if summary_code != 0:
            return failed(record, 'component-summary-unreadable', text)
        summary = json.loads(summary_bytes)
        record.update(summary_sha256=sha256(summary_bytes), summary_path=folder, host=summary.get('host'),
                      excluded=summary.get('excluded', []), cases=case_lines(summary),
                      fixture_digests=summary.get('fixture_digests'))
    except (OSError, ValueError, KeyError, subprocess.SubprocessError) as error:
        return failed(record, 'component-step-fault', f'{type(error).__name__}: {error}')
    for case in record['cases']:
        say(f'system component {case["target"]} {case["test"]} {case["result"]}', flush=True)
    for row in record['excluded']:
        say(f'system component {row["target"]} {row["case"]} runs-elsewhere', flush=True)
    if (summary.get('source'), summary.get('source_lock_sha256')) != (
            revision, record['source_lock_sha256']):
        return failed(record, 'component-summary-for-another-source')
    if record['host'] != GATE_HOST:
        return failed(record, 'component-run-not-on-the-gate-host', json.dumps(record['host']))
    if not record['cases']:
        return failed(record, 'component-run-selected-no-case')
    red = [case['test'] for case in record['cases'] if case['result'] != 'passed']
    if code != 0 or summary.get('passed') is not True or red:
        return failed(record, 'component-cases-red', ', '.join(red))
    record['status'] = 'passed'
    return record


def cells_differ(record, cells):
    """The ids of cells whose report names another commit or lock than the receipt."""
    wrong = []
    for cell in cells:
        for key in ('source_revision', 'source_lock_sha256'):
            value = cell.get(key)
            expected = record.get('source' if key == 'source_revision' else key)
            if value is not None and value != expected:
                wrong.append(cell.get('id', '?'))
                break
    return wrong


def verdict(record, merged):
    """Whether the run may qualify as far as this step is concerned."""
    if record.get('status') != 'passed' or record.get('host') != GATE_HOST:
        return False
    if merged.get('source_revision') != record.get('source'):
        return False
    return not cells_differ(record, merged.get('cells', []))
