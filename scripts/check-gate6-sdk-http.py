#!/usr/bin/env python3
"""The receipt of the four SDK-HTTP programs, written from one G6-070 run.

It runs no SDK test itself. scripts/check-gate-6-sdks.py ran each test alone against the installed
packages (scripts/gate6-sdk-step-19.sh); this program reads that run's folder and writes one dedicated
log per program under .local/gate-6/sdk-http/, which the final check of the confirming run reads for
the `ignored-by-design` lines of these tests. It refuses, and writes nothing, unless

- no planted-fault switch is set here, and no test log names one;
- the run's folder passes the G6-070 tool's own verify_evidence for this clean commit;
- the sound wrapper's summary shows the committed time limit and a passed run;
- the tests of each program in the run are exactly the committed names (required-tests-by-name.tsv
  for the tests an ordinary run runs, the ignored-by-design lines of named-evidence-exceptions.tsv
  for the ignored ones) and exactly what the program itself lists, in the committed number, each with its own header line, one "ok" and "1 passed; 0 failed; 0 ignored";
- every browser test that needs Chrome shows both transports and one Chrome version;
- the installed packages are byte for byte what this commit's SDK folders hold;
- the Chrome wrapper is the committed file.
The SDK tool runs each test with --nocapture, so a test's own output stands behind "test NAME ... " and its
"ok" alone on a later line. Under each accepted log the receipt writes the line "ok NAME" for the final check.
Commit and tree are read from git here, never passed in.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import runpy
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
PROGRAMS = {'gate6_sdk_http_rust': 16, 'gate6_sdk_http_node': 22, 'gate6_sdk_http_python': 21,
            'gate6_sdk_http_browser': 17}
# Browser tests that start no Chrome (a search of the package's files).
NO_CHROME = {'sdk_http_browser::event_pages::browser_sdk_files_use_nothing_that_only_node_has'}
TRANSPORTS = ('webtransport', 'wss-webrtc')
LIMIT_SECONDS = 10800  # the same number as in scripts/gate6-sdk-step-19.sh; a test compares them
PLANT = re.compile(r'CONNECT_[A-Z0-9_]*PLANT[A-Z0-9_]*')
WRAPPER = 'scripts/gate6-sdk-http-chrome.sh'
REQUIRED = 'scripts/fixtures/required-tests-by-name.tsv'
EXCEPTIONS = 'scripts/fixtures/named-evidence-exceptions.tsv'
LOGS = '.local/gate-6/sdk-http'
BROWSER_LINE = re.compile(r'^SDK-HTTP-BROWSER \S+ (\S+) chrome (\S+) ok$', re.M)


class Refused(ValueError):
    pass


def require(condition, reason):
    if not condition:
        raise Refused(reason)


def digest(path):
    with Path(path).open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def planted(environment):
    """Names of planted-fault switches in an environment."""
    return sorted(name for name in environment if PLANT.fullmatch(name))


def committed(required, exceptions):
    """program -> the full test names committed for it: the tests an ordinary run runs stand in the
    required-names file, the ignored ones have an ignored-by-design line that names this receipt's log.
    (A required name takes no exception line, so no test can stand in both.)"""
    names = {program: [] for program in PROGRAMS}
    for line in required.splitlines():
        cells = line.split('\t')
        if not line.startswith('#') and len(cells) >= 3 and cells[0] == 'connect-server' and cells[1] in names:
            names[cells[1]].append(cells[2])
    for line in exceptions.splitlines():
        cells = line.split('\t')
        if len(cells) >= 7 and cells[0] == 'connect-server' and cells[1] in names:
            require(cells[3] == 'ignored-by-design' and cells[6] == f'{LOGS}/{cells[1]}.log',
                    f'{EXCEPTIONS}: the line of {cells[1]} {cells[2]} is not ignored-by-design with this receipt\'s log')
            names[cells[1]].append(cells[2])
    for program, count in PROGRAMS.items():
        require(len(names[program]) == count == len(set(names[program])),
                f'{len(names[program])} names are committed for {program}, the committed number is {count}')
    return names


def listed(output):
    """The full test names in a test program's own --list."""
    return sorted(re.findall(r'^(\S+): test$', output, re.M))


def test_problem(name, text):
    """None when one test's own log shows exactly this test passing once, without a planted fault."""
    if found := PLANT.search(text):
        return f'the log names the planted-fault switch {found[0]}'
    if 'PLANTED FAULT' in text:
        return 'the log holds a PLANTED FAULT line'
    if len(re.findall(r'^test result:', text, re.M)) != 1 or not re.search(
            r'^test result: ok\. 1 passed; 0 failed; 0 ignored; 0 measured; \d+ filtered out', text, re.M):
        return 'the log does not end in exactly one "1 passed; 0 failed; 0 ignored"'
    lines = text.splitlines()
    headers = [(number, found[1], found[2].strip()) for number, line in enumerate(lines)
               if (found := re.match(r'test (.+?) \.\.\.(.*)$', line))]
    if [header[1] for header in headers] != [name]:
        return "the log does not hold this test's own header line exactly once, and no other test's"
    (start, _, rest), = headers
    end = next(number for number, line in enumerate(lines) if line.startswith('test result:'))
    if rest == 'FAILED' or any(line.strip() == 'FAILED' for line in lines):
        return 'the log holds a failing line for this test'
    passing = [start] * (rest == 'ok') + [number for number, line in enumerate(lines) if line.strip() == 'ok']
    if len(passing) != 1 or not start <= passing[0] < end:
        return 'the log does not hold exactly one "ok" between the header line of this test and its result'
    return None


def browser_problem(text):
    """None when a browser test's log shows both transports on one Chrome; else what is missing."""
    lines = BROWSER_LINE.findall(text)
    missing = [transport for transport in TRANSPORTS if transport not in {t for t, _ in lines}]
    if missing:
        return 'no page result line for ' + ' and '.join(missing)
    if unknown := sorted({t for t, _ in lines} - set(TRANSPORTS)):
        return 'a page result line for an unknown transport ' + unknown[0]
    if len({version for _, version in lines}) != 1:
        return 'more than one Chrome version'
    return None


def chrome_version(text):
    return sorted({version for _, version in BROWSER_LINE.findall(text)})


def same_files(installed, source, tracked=None):
    """What differs between an installed folder and the commit's own folder, file by file.

    Every file of the installed folder counts (it lies under .local, where git tracks nothing).
    Of the commit's folder only the files in `tracked` count (paths relative to that folder; None: all),
    so that a stray untracked file beside the sources is not demanded of the installation."""
    def files(folder):
        return {str(path.relative_to(folder)): digest(path) for path in sorted(folder.rglob('*'))
                if path.is_file() and '__pycache__' not in path.parts}
    there, here = files(installed), files(source)
    if tracked is not None:
        here = {name: value for name, value in here.items() if name in tracked}
    return ([f'only installed: {name}' for name in sorted(there.keys() - here.keys())] +
            [f'not installed: {name}' for name in sorted(here.keys() - there.keys())] +
            [f'differs: {name}' for name in sorted(there.keys() & here.keys()) if there[name] != here[name]])


def tracked_under(root, source):
    """The tracked files of one folder of the checkout, relative to that folder."""
    relative = str(source.relative_to(root))
    listing = subprocess.check_output(['git', 'ls-files', '-z', '--', relative], cwd=root, text=True)
    return {name[len(relative) + 1:] for name in listing.split('\0') if name}


def package_problem(root, what, installed, source):
    """None when an installed package holds exactly the tracked files of the commit's folder."""
    tracked = tracked_under(root, source)
    if not tracked:
        return f'{source.relative_to(root)} holds no tracked file'
    differences = same_files(installed, source, tracked)
    if differences:
        return f'the installed {what} is not what this commit holds: ' + '; '.join(differences[:5])
    return None


def sound_problem(summary):
    if summary.get('command_limit_seconds') != LIMIT_SECONDS:
        return (f'the sound wrapper ran with the limit {summary.get("command_limit_seconds")!r}, '
                f'the committed limit is {LIMIT_SECONDS}')
    if summary.get('passed') is not True:
        return 'the sound wrapper does not report a passed run'
    return None


def select(report_tests, binaries, names):
    """program -> {full name: the run's entry}. Every committed name once, and no other test of the program."""
    chosen = {program: {} for program in PROGRAMS}
    for entry in report_tests:
        program = binaries.get(entry['lane'])
        if program not in PROGRAMS:
            continue
        fits = [name for name in names[program] if name.rsplit('::', 1)[-1] == entry['function']]
        require(len(fits) == 1, f'{program}: the run holds {entry["function"]}, which {len(fits)} committed names fit')
        require(fits[0] not in chosen[program], f'{program}: {fits[0]} ran more than once')
        chosen[program][fits[0]] = entry
    for program, expected in names.items():
        absent = sorted(set(expected) - set(chosen[program]))
        require(not absent, f'{program}: committed but not in the run: {", ".join(absent)}')
    return chosen


def receipt(program, run, commit, tree, report, wrapper, chrome, entries):
    """The dedicated log of one program. `entries` are (full name, the run's entry, log text) of accepted
    tests only; each gets the line "ok NAME", as dedicated_log_shows (scripts/lib/named_evidence.py) reads it."""
    head = [f'# SDK-HTTP receipt of {program}, written by scripts/check-gate6-sdk-http.py from {run}',
            f'# commit {commit}', f'# tree {tree}', f'# program sha256 {report["programs"][program]}',
            f'# npm archive sha256 {report["packages"]["npm_archive_sha256"]}',
            f'# python wheel sha256 {report["packages"]["python_wheel_sha256"]}',
            f'# {WRAPPER} sha256 {wrapper}',
            f'# sound wrapper limit {LIMIT_SECONDS} s', f'# Chrome {chrome}', '# plant: none',
            '# installed packages equal this commit\'s sdk/typescript/dist and sdk/python/connect_sdk, file by file',
            f'# {len(entries)} tests, each run alone: 1 passed; 0 failed; 0 ignored']
    body = [f'##### {name} (lane {entry["lane"]}, log sha256 {entry["log_sha256"]})\n{text.rstrip()}\nok {name}\n'
            for name, entry, text in entries]
    return '\n'.join(head + [''] + body)


def git(*command):
    return subprocess.check_output(['git', *command], cwd=ROOT, text=True).strip()


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--sdk-results', type=Path, required=True, help='the folder of the G6-070 run (step 19)')
    parser.add_argument('--sound', type=Path, help="the sound wrapper's folder; default: the run's folder plus -audio")
    arguments = parser.parse_args()
    try:
        directory = arguments.sdk_results.resolve()
        sound = (arguments.sound or directory.with_name(directory.name + '-audio')).resolve()
        switches = planted(os.environ)
        require(not switches, 'a planted-fault switch is set: ' + ', '.join(switches))
        commit, tree = git('rev-parse', 'HEAD'), git('rev-parse', 'HEAD^{tree}')
        require(not git('status', '--porcelain'), 'the checkout is not clean')
        tool = runpy.run_path(str(ROOT / 'scripts/check-gate-6-sdks.py'))
        tool['verify_evidence'](directory)
        parity = sys.modules['sdk_parity']
        report = json.loads((directory / 'result.json').read_text())
        require(report['commit'] == commit, 'the run is of another commit')
        starts = tool['repeat'].told(report['tests'])
        problem = sound_problem(json.loads((sound / 'summary.json').read_text()))
        require(not problem, problem)
        names = committed((ROOT / REQUIRED).read_text(), (ROOT / EXCEPTIONS).read_text())
        binaries = {lane: test.binary for lane, test in parity.TESTS.items()}
        chosen = select(report['tests'], binaries, names)
        require(WRAPPER in git('ls-files', WRAPPER).splitlines(), f'{WRAPPER} is not a committed file')
        node_dist = directory / 'node/project/node_modules/@rudeless/connect/dist'
        python_package, = list(directory.glob('python-*/**/site-packages/connect_sdk')) or [None]
        require(python_package is not None, 'the installed Python package was not found in the run')
        for what, installed, source in (('Node and browser package', node_dist, ROOT / 'sdk/typescript/dist'),
                                        ('Python package', python_package, ROOT / 'sdk/python/connect_sdk')):
            problem = package_problem(ROOT, what, installed, source)
            require(not problem, problem)
        accepted, versions = {}, set()
        for program, count in PROGRAMS.items():
            binary = directory / 'proof' / program
            require(digest(binary) == report['programs'].get(program), f'{program} is not the program of the run')
            own = listed(subprocess.check_output([binary, '--list'], cwd=ROOT, text=True, timeout=60))
            require(own == sorted(names[program]),
                    f'{program} lists other tests than the committed names: '
                    + ', '.join(sorted(set(own) ^ set(names[program]))[:5]))
            require(len(chosen[program]) == count, f'{program}: {len(chosen[program])} tests in the run, not {count}')
            accepted[program] = []
            for name in sorted(chosen[program]):
                entry = chosen[program][name]
                text = (directory / 'logs' / f'{entry["lane"]}-{entry["function"]}.log').read_text(errors='replace')
                problem = test_problem(name, text)
                if not problem and program == 'gate6_sdk_http_browser' and name not in NO_CHROME:
                    problem = browser_problem(text)
                    versions.update(chrome_version(text))
                require(not problem, f'{program} {name}: {problem}')
                accepted[program].append((name, entry, text))
        require(len(versions) == 1, f'the browser tests name {len(versions)} Chrome versions')
        folder = ROOT / LOGS
        folder.mkdir(parents=True, exist_ok=True)
        for program, entries in accepted.items():
            (folder / f'{program}.log').write_text(receipt(program, directory.name, commit, tree, report,
                                                           digest(ROOT / WRAPPER), min(versions), entries)
                                                   + ''.join(f'# the same run, another program: {line}\n' for line in starts))
        require((git('rev-parse', 'HEAD'), git('status', '--porcelain')) == (commit, ''), 'the checkout changed meanwhile')
    except (Refused, ValueError, OSError, KeyError, subprocess.SubprocessError) as error:
        print(f'FAIL: SDK-HTTP receipt refused: {error}')
        return 1
    print(f'SDK-HTTP receipt: {sum(PROGRAMS.values())} tests of {len(PROGRAMS)} programs on {commit}, '
          f'Chrome {min(versions)}, plant: none; logs in {LOGS}/')
    for line in starts:
        print(f'the same run, another program: {line}')
    return 0


if __name__ == '__main__':
    sys.exit(main())
