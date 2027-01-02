#!/usr/bin/env python3
"""G6-070: every promised method and behaviour on every SDK surface.

--check compares the table in scripts/lib/sdk_parity.py with the contract and
the sources. A run installs the Node and Python packages, builds the server
tests and runs each test of the table once. One test, the clean Chrome sound and
picture call, is started again by this program itself when its measuring page
paused on both sides and so measured nothing: at most three starts, by the rule in
scripts/lib/sdk_av_repeat.py, every start kept and listed in result.json. A cell
without a passed test is unresolved, whatever the reason, and any unresolved cell fails the run. The
result says on which platform it was made; only the native Linux ARM64 profile
can count for acceptance, and this program never records acceptance itself.
"""
import argparse
from collections import Counter
import concurrent.futures
import datetime
import errno
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import shutil
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / 'scripts/lib'), str(ROOT / 'sdk/tests')]
import sdk_av_repeat as repeat  # noqa: E402
import sdk_parity as parity  # noqa: E402

BINARIES = sorted({test.binary for test in parity.TESTS.values()})
PROGRAMS = [*BINARIES, 'connect']
PACKAGES = {'npm_archive_sha256': 'node.tgz', 'python_wheel_sha256': 'python.whl'}


def digest(path):
    with Path(path).open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def git(*command):
    return subprocess.check_output(['git', *command], cwd=ROOT, text=True).strip()


def build(output):
    """The test programs and the helper, by the name that Cargo reports."""
    command = ['cargo', 'test', '--locked', '--no-run', '--features', 'test-support', '-p', 'connect-server',
               '--bin', 'connect', '--message-format=json-render-diagnostics']
    for binary in BINARIES:
        command += ['--test', binary]
    with (output / 'build.log').open('w') as log:
        built = subprocess.run(command, cwd=ROOT, stdout=subprocess.PIPE, stderr=log, text=True)
    assert built.returncode == 0, f'The build failed, see {output / "build.log"}'
    return cargo_programs(built.stdout)


def cargo_programs(messages):
    """Cargo also emits a unit-test harness called connect. Never attest that as the CLI."""
    programs = {}
    for line in messages.splitlines():
        if not line.startswith('{'):
            continue
        value = json.loads(line)
        if value.get('reason') != 'compiler-artifact' or not value.get('executable'):
            continue
        target, executable = value['target'], value['executable']
        name = target['name']
        if name not in PROGRAMS:
            continue
        testing = name != 'connect'
        if target['kind'] != (['test'] if testing else ['bin']) or value['profile']['test'] is not testing:
            continue
        if programs.setdefault(name, executable) != executable:
            raise ValueError(f'G6-070: ambiguous Cargo executable for {name}')
    if missing := set(PROGRAMS) - programs.keys():
        raise ValueError(f'G6-070: missing Cargo executables {sorted(missing)}')
    return programs


def retain(output, name, source):
    """Keep the built bytes with this run, without copying large binaries on the same disk."""
    destination = output / 'proof' / name
    try:
        os.link(source, destination)
    except OSError as error:
        if error.errno != errno.EXDEV:
            raise
        shutil.copy2(source, destination)
    return digest(destination)


def packages(output, build_python, ffmpeg):
    """Install both packages outside the checkout's import paths."""
    from prepare_codec_fixtures import prepare as codecs
    from prepare_native_consumer import prepare as node
    from prepare_python_native_consumer import prepare as python
    media = codecs(output / 'codec', ffmpeg)
    kit = node(output / 'node', ROOT / 'dist/gate-6' / output.name)
    # The wheel is kept under dist by the name of this folder.
    wheel = python(output / f'python-{output.name}', build_python)
    files = {'NODE_CONSUMER': kit['consumer'], 'NODE_HTTPS_CONSUMER': kit['https_consumer'],
             'NODE_ADMIN_CONSUMER': kit['administrative_consumer'], 'NODE_CONSULT_CONSUMER': kit['consultation_consumer'],
             'NODE_MOVEMENT_CONSUMER': kit['movement_consumer'], 'NODE_CUSTODY_CONSUMER': kit['custody_consumer'],
             'NODE_VIEW_CONSUMER': kit['view_consumer'], 'BROWSER_CONSUMER': kit['browser_consumer'],
             'TS_DIST': str(Path(kit['consumer']).parent / 'node_modules/@rudeless/connect/dist'),
             'PYTHON': wheel['python'], 'PYTHON_CONSUMER': wheel['consumer'],
             'PYTHON_MOVEMENT_CONSUMER': wheel['movement_consumer'], 'PYTHON_ADMIN_CONSUMER': wheel['administrative_consumer'],
             'PYTHON_CONSULT_CONSUMER': wheel['consultation_consumer'], 'PYTHON_CUSTODY_CONSUMER': wheel['custody_consumer'],
             'PYTHON_VIEW_CONSUMER': wheel['view_consumer'],
             # The SDK-HTTP programs (gate6_sdk_http_node, _python) take their consumers from the same installations.
             'NODE_APPLICATION_CONSUMER': kit['application_consumer'],
             'PYTHON_APPLICATION_CONSUMER': wheel['application_consumer']}
    environment = {f'CONNECT_GATE6_{name}': str(ROOT / path) for name, path in files.items()}
    environment |= {'CONNECT_GATE6_INSTALLED_SDKS': '1', 'CONNECT_GATE6_PYTHON_APPLICATION': '1',
                    'CONNECT_GATE6_AV_FIXTURES': str(output / 'codec'),
                    'CONNECT_GATE6_FFMPEG': media['ffmpeg'], 'CONNECT_GATE6_ICE_DIAGNOSTICS': '1',
                    # Unoptimized test futures outgrow the default test thread.
                    'RUST_MIN_STACK': '67108864'}
    # The installation helper builds exactly one wheel under its unique run directory.
    wheel_dir = ROOT / 'dist/sdk/python' / f'python-{output.name}-installation'
    wheel_path, = wheel_dir.glob('*.whl')
    hashes = {'npm_archive_sha256': kit['archive_sha256'], 'python_wheel_sha256': wheel['wheel_sha256'],
              'installed_node_sha256': kit['installed_dist_sha256']}
    sources = {'npm_archive_sha256': ROOT / kit['archive'], 'python_wheel_sha256': wheel_path}
    for key, name in PACKAGES.items():
        if retain(output, name, sources[key]) != hashes[key]:
            raise ValueError(f'G6-070: {name} differs from the installed package')
    return environment, hashes


def inventory(programs):
    """The full path of every test function in the programs that were built."""
    paths = {}
    for binary in BINARIES:
        listed = subprocess.check_output([programs[binary], '--list'], cwd=ROOT, text=True, timeout=60)
        for path in re.findall(r'^(\S+): test$', listed, re.M):
            paths.setdefault((binary, path.rsplit('::', 1)[-1]), []).append(path)
    return paths


def kept(folder):
    """The hash of every file a start left behind."""
    files = {}
    for path in sorted(folder.rglob('*')):
        if path.is_symlink() or not (path.is_file() or path.is_dir()):
            raise ValueError(f'G6-070: unexpected artifact {path.relative_to(folder)}')
        if path.is_file():
            files[str(path.relative_to(folder))] = digest(path)
    return files


def run_one(programs, paths, environment, output, key, function):
    """One test of the table. Only repeat.TEST can be started again, and only by its own recorded pause."""
    if (key, function) != repeat.TEST:
        return run_start(programs, paths, environment, output, key, function)
    starts = []
    while True:
        name = f'{key}-{function}{repeat.start_name(len(starts) + 1)}'
        result = run_start(programs, paths, environment, output, key, function, name)
        if 'exit' not in result:  # not built: nothing was started
            return result
        artifacts = output / 'artifacts' / name
        said, reason = repeat.judge(result['exit'], (output / 'logs' / f'{name}.log').read_text(errors='replace'), artifacts)
        starts.append({'start': len(starts) + 1, 'verdict': said, 'reason': reason, 'exit': result['exit'],
                       'log_sha256': result['log_sha256'], 'artifacts': kept(artifacts), 'seconds': result['seconds']})
        if said != repeat.NOT_MEASURED or len(starts) == repeat.MAX_STARTS:
            return result | {'starts': starts}


def run_start(programs, paths, environment, output, key, function, name=None):
    name = name or f'{key}-{function}'
    test = parity.TESTS[key]
    found = paths.get((test.binary, function), [])
    result = {'lane': key, 'function': function, 'passed': False}
    if len(found) != 1:
        return result | {'reason': f'{len(found)} tests of this name were built'}
    artifacts = output / 'artifacts' / name
    artifacts.mkdir(parents=True)
    log = output / 'logs' / f'{name}.log'
    settings = {name: value.replace('{artifacts}', str(artifacts)) for name, value in test.environment.items()}
    command = [programs[test.binary], found[0], '--exact', '--include-ignored', '--nocapture', '--test-threads=1']
    started = datetime.datetime.now(datetime.timezone.utc)
    with log.open('w') as stream:
        try:
            code = subprocess.run(command, cwd=ROOT, env=environment | settings, stdout=stream, stderr=subprocess.STDOUT,
                                  timeout=test.seconds).returncode
        except subprocess.TimeoutExpired:
            code = 'deadline'
    text = log.read_text(errors='replace')
    counts = re.findall(r'^test result: ok\. (\d+) passed; 0 failed; 0 ignored;', text, re.M)
    return result | {'passed': code == 0 and counts == ['1'], 'exit': code, 'log_sha256': digest(log),
                     'seconds': round((datetime.datetime.now(datetime.timezone.utc) - started).total_seconds(), 1)}


def table(results):
    """Resolve every cell. Only a lane whose tests all passed counts."""
    # Counting successes alone would let a duplicate stand in for a missing test.
    observed = {key: Counter() for key in parity.TESTS}
    for result in results:
        observed[result['lane']][result['function'], result['passed']] += 1
    whole = {key for key, test in parity.TESTS.items()
             if observed[key] == Counter((function, True) for function in test.functions)}
    rows = {}
    for name, surface, cell in parity.cells():
        lanes = cell.lanes.split() if isinstance(cell, parity.Unsupported) else cell
        if isinstance(cell, parity.Excluded):
            state = {'state': 'excluded', 'reason': cell.reason}
        elif isinstance(cell, parity.Gap):
            state = {'state': 'unresolved', 'reason': cell.reason}
        elif missing := sorted(set(lanes) - whole):
            state = {'state': 'unresolved', 'reason': 'not passed: ' + ', '.join(missing)}
        else:
            state = {'state': 'shown', 'lanes': list(lanes)}
            if isinstance(cell, parity.Unsupported):
                state |= {'state': 'refused as unsupported', 'reason': cell.reason}
        rows.setdefault(name, {})[surface] = state
    return rows


def verdict(states, unchanged):
    """A run proves the parity of one commit: every cell, on that source alone."""
    return unchanged and not states['unresolved']


def installed_node_manifest(directory):
    dist = directory / 'node/project/node_modules/@rudeless/connect/dist'
    return {str(file.relative_to(dist)): digest(file) for file in dist.rglob('*') if file.is_file()}


def verify_starts(directory, test, require):
    """Judge every listed start again from its own files: pauses, then one pass. Returns the last start's name."""
    lane, function = repeat.TEST
    starts = test.get('starts')
    require(isinstance(starts, list) and 1 <= len(starts) <= repeat.MAX_STARTS, f'wrong number of starts of {function}')
    for number, start in enumerate(starts, 1):
        name = f'{lane}-{function}{repeat.start_name(number)}'
        log, artifacts = directory / 'logs' / f'{name}.log', directory / 'artifacts' / name
        require(start['start'] == number and log.is_file() and digest(log) == start['log_sha256'],
                f'missing or changed log of start {number} of {function}')
        require(artifacts.is_dir() and kept(artifacts) == start['artifacts'],
                f'missing or changed artifacts of start {number} of {function}')
        said, reason = repeat.judge(start['exit'], log.read_text(errors='replace'), artifacts)
        require((said, reason) == (start['verdict'], start['reason']), f'start {number} of {function} was {said}: {reason}')
        require(said == (repeat.PASSED if number == len(starts) else repeat.NOT_MEASURED),
                f'start {number} of {function} may not stand there: {said}')
    require(all(test[key] == starts[-1][key] for key in ('exit', 'log_sha256', 'seconds')),
            f'the result of {function} is not its last start')
    return repeat.start_name(len(starts))


def verify_evidence(directory):
    """Reconstruct SDK coverage from one clean ARM64 run and its individual test logs."""
    def require(condition, reason):
        if not condition:
            raise ValueError(f'G6-070: {reason}')

    report = json.loads((directory / 'result.json').read_text())
    require(report.get('schema') == 'connect-gate6-sdk-parity/1' and report.get('task') == 'G6-070',
            'wrong evidence format')
    require(report.get('platform') == 'Linux aarch64' and report.get('preparation_only') is False,
            'requires native ARM Linux')
    require(report.get('source_unchanged') is True and report.get('commit') == git('rev-parse', 'HEAD')
            and not git('status', '--porcelain'), 'candidate differs from the tested clean source')
    require(not parity.problems(ROOT) and not parity.gaps(), 'incomplete SDK method bindings')
    files = installed_node_manifest(directory)
    require('index.js' in files and report['packages'].get('installed_node_sha256') == files,
            'installed Node distribution differs from the SDK run')
    # Only read the fixed, run-local filenames. A report cannot choose paths to hash.
    proof = directory / 'proof'
    require(not proof.is_symlink(), 'invalid proof directory')
    for field, names in [('packages', PACKAGES), ('programs', {name: name for name in PROGRAMS})]:
        hashes = report[field]
        expected = set(names) | ({'installed_node_sha256'} if field == 'packages' else set())
        require(set(hashes) == expected, f'missing or unexpected {field} hashes')
        for key, name in names.items():
            path = proof / name
            require(not path.is_symlink() and path.is_file() and path.stat().st_size > 0 and
                    digest(path) == hashes[key], f'missing or changed {field} artifact {name}')
    tests = report['tests']
    require(Counter((t['lane'], t['function']) for t in tests) == Counter(parity.functions().keys()),
            'wrong, missing or duplicate SDK test')
    names = {f'{lane}-{function}' for lane, function in parity.functions()}
    for test in tests:
        lane, function = test['lane'], test['function']
        last = ''
        if (lane, function) == repeat.TEST:
            last = verify_starts(directory, test, require)
            names |= {f'{lane}-{function}{repeat.start_name(number)}' for number in range(1, len(test['starts']) + 1)}
        else:
            require('starts' not in test, f'{lane}/{function} may not be started again')
        log = directory / 'logs' / f'{lane}-{function}{last}.log'
        require(test.get('passed') is True and test.get('exit') == 0 and
                digest(log) == test.get('log_sha256'), f'failed or changed log for {lane}/{function}')
        text = log.read_text(errors='replace')
        require(len(re.findall(r'^test result:', text, re.M)) == 1 and
                re.search(r'^test result: ok\. 1 passed; 0 failed; 0 ignored;', text, re.M) and
                re.search(r'^test (?:\S+::)?' + re.escape(function) + r' \.\.\.', text, re.M),
                f'log must show the named test passing exactly once for {lane}/{function}')
    # Nothing may have run that the report does not list.
    require({path.name for path in (directory / 'logs').iterdir()} == {f'{name}.log' for name in names},
            'the logs are not exactly those of the listed tests and starts')
    require({path.name for path in (directory / 'artifacts').iterdir()} <= names,
            'an artifact folder belongs to no listed test or start')
    rows = table(tests)
    states = Counter(c['state'] for row in rows.values() for c in row.values())
    require(report['table'] == rows and report['cells'] == dict(states) and
            report.get('passed') is True and not states['unresolved'], 'report disagrees with SDK evidence')
    return len(tests)


def execution_batches(chosen, jobs):
    """Keep the signed WSS audio observer out of concurrent browser workloads.

    The clean-call profile invalidates missed sampling intervals. Preserve
    the exact inventory, the same packages and the same thresholds.
    """
    if jobs <= 1:
        return [chosen]
    measured, remaining = [], []
    for test in chosen:
        (measured if test[0] == 'browser-media-wss' else remaining).append(test)
    return [batch for batch in (measured, remaining) if batch]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--check', action='store_true', help='only compare the table with the contract and the sources')
    parser.add_argument('--output', type=Path, help='a new folder under .local for logs and result.json')
    parser.add_argument('--lane', action='append', choices=sorted(parity.TESTS), help='run only these lanes; the rest stays unresolved')
    parser.add_argument('--jobs', type=int, default=1, help='tests at the same time')
    parser.add_argument('--build-python', type=Path, default=Path(sys.executable), help='Python with the pinned setuptools and wheel')
    arguments = parser.parse_args()
    problems = parity.problems(ROOT)
    for problem in problems:
        print('problem:', problem)
    for name, surface, reason in parity.gaps():
        print(f'gap: {name} / {surface}: {reason}')
    if problems:
        return 1
    if arguments.check:
        print(f'SDK parity table: {len(parity.METHODS)} methods, {len(parity.SURFACES)} surfaces, '
              f'{len(list(parity.cells()))} cells, {len(parity.functions())} tests, {len(parity.gaps())} gaps')
        return 0
    if not arguments.output:
        parser.error('a run needs --output')
    output = arguments.output.resolve()
    if not output.is_relative_to((ROOT / '.local').resolve()) or output.exists():
        parser.error('Use a new folder under .local')
    ffmpeg = shutil.which('ffmpeg')
    assert ffmpeg, 'FFmpeg with libvpx is required'
    for name in ('logs', 'artifacts', 'proof'):
        (output / name).mkdir(parents=True)
    commit, clean = git('rev-parse', 'HEAD'), not git('status', '--porcelain')
    installed, hashes = packages(output, arguments.build_python, Path(ffmpeg))
    programs = build(output)
    program_hashes = {name: retain(output, name, programs[name]) for name in PROGRAMS}
    environment = dict(os.environ) | installed
    environment.setdefault('CONNECT_GATE6_NODE', shutil.which('node') or 'node')
    chosen = [(key, function) for key, function in parity.functions() if not arguments.lane or key in arguments.lane]
    paths = inventory(programs)
    results = []
    for batch in execution_batches(chosen, arguments.jobs):
        with concurrent.futures.ThreadPoolExecutor(arguments.jobs) as pool:
            jobs = [pool.submit(run_one, programs, paths, environment, output, *test) for test in batch]
            for job in concurrent.futures.as_completed(jobs):
                results.append(job.result())
                for line in repeat.told([results[-1]]):
                    print(line, flush=True)
                print('passed' if results[-1]['passed'] else 'FAILED', results[-1]['function'], flush=True)
    # A concurrent Cargo build can replace a path without touching our retained inode.
    for name, expected in program_hashes.items():
        if digest(programs[name]) != expected:
            raise ValueError(f'G6-070: {name} changed during the SDK run')
    rows = table(results)
    states = Counter(state['state'] for line in rows.values() for state in line.values())
    native = platform.system() == 'Linux' and platform.machine() == 'aarch64'
    unchanged = clean and git('rev-parse', 'HEAD') == commit and not git('status', '--porcelain')
    report = {'schema': 'connect-gate6-sdk-parity/1', 'task': 'G6-070', 'commit': commit,
              'source_unchanged': unchanged,
              'platform': f'{platform.system()} {platform.machine()}', 'preparation_only': not native,
              'acceptance_recorded': False, 'packages': hashes,
              'programs': program_hashes,
              'cells': dict(states), 'passed': verdict(states, unchanged), 'table': rows,
              'tests': sorted(results, key=lambda result: (result['lane'], result['function']))}
    (output / 'result.json').write_text(json.dumps(report, indent=2) + '\n')
    for name, line in rows.items():
        for surface, state in line.items():
            if state['state'] == 'unresolved':
                print(f'unresolved: {name} / {surface}: {state["reason"]}')
    if not unchanged:
        print('source changed: the checkout had local changes or moved during the run, so it proves no commit')
    print(f'{dict(states)}; {output / "result.json"}')
    return 0 if report['passed'] else 1


if __name__ == '__main__':
    sys.exit(main())
