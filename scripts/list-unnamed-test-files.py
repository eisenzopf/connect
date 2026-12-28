#!/usr/bin/env python3
"""Compare the test files of the repository with those that a run's commands name.

The run's index has one line for each command: log name, exit code, seconds,
sha256, time and command, separated by tabs. This script reads it, writes which
test files no command names, and how many tests each log says it ran. It decides
nothing: a file that no command names has to be explained in the run's record.
"""
import argparse
import json
from pathlib import Path
import re
import shlex
import subprocess

ROOT = Path(__file__).resolve().parents[1]
NODE = re.compile(r'\.test\.(mjs|js|ts)$')
PYTHON = re.compile(r'(^|/)test_[^/]*\.py$')
RUST = re.compile(r'^crates/([^/]+)/tests/([^/]+)\.rs$')
IMPORTED = re.compile(r'''import\s*\(?\s*['"]\./([^'"]+\.test\.mjs)['"]''')
COUNTS = (
    re.compile(r'^running (\d+) tests?$', re.M),
    re.compile(r'^Ran (\d+) tests? in ', re.M),
    re.compile(r'^(?:#|ℹ) tests (\d+)$', re.M),
)


def test_files(root):
    listed = subprocess.run(['git', 'ls-files', '-z'], cwd=root, stdout=subprocess.PIPE,
                            text=True, check=True).stdout.split('\0')
    return sorted(f for f in listed if NODE.search(f) or PYTHON.search(f) or RUST.match(f))


def matching(root, files, folder, pattern):
    found = {str(p.relative_to(root)) for p in (root / folder).glob(pattern)}
    return found & set(files)


def named(root, files, command):
    """The test files that this one command runs."""
    words = shlex.split(command)
    if 'cargo' in words:
        packages = [words[i + 1] for i, word in enumerate(words) if word in ('-p', '--package')]
        targets = [words[i + 1] for i, word in enumerate(words[:-1]) if word == '--test']
        return {f for f in files if (m := RUST.match(f)) and m[1] in packages and m[2] in targets}
    result = set()
    if 'discover' in words:
        option = lambda name, other: words[words.index(name) + 1] if name in words else other
        return matching(root, files, option('-s', '.'), option('-p', 'test*.py'))
    for word in words:
        word = word.removeprefix('./')
        if '*' in word:
            result |= matching(root, files, '.', word)
        elif word in files:
            result.add(word)
        elif 'unittest' in words and re.fullmatch(r'test_\w+', word):
            # Run from the folder of the module: python3 -m unittest test_x
            result |= {f for f in files if f.endswith('/' + word + '.py')}
    pending = [f for f in result if f.endswith('.test.mjs')]
    while pending:
        file = pending.pop()
        for other in IMPORTED.findall((root / file).read_text()):
            other = str((Path(file).parent / other))
            if other in files and other not in result:
                result.add(other)
                pending.append(other)
    return result


def tests_run(log):
    text = log.read_text(errors='replace')
    return sum(int(n) for pattern in COUNTS for n in pattern.findall(text))


def compare(root, index):
    files, commands, covered = test_files(root), [], set()
    for line in index.read_text().splitlines():
        if not line.strip():
            continue
        name, exit_code, *_, command = line.split('\t')
        mine = named(root, files, command)
        covered |= mine
        log = index.parent / name
        commands.append({'log': name, 'exit_code': int(exit_code), 'files_named': len(mine),
                         'tests_run': tests_run(log) if log.is_file() else None})
    return {'format': 'connect/named-test-files/1', 'files': len(files), 'named': len(covered),
            'commands': commands, 'unnamed': sorted(set(files) - covered)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('index', type=Path, help='tab-separated index beside the logs of the run')
    print(json.dumps(compare(ROOT, parser.parse_args().index), indent=2))


if __name__ == '__main__':
    main()
