#!/usr/bin/env python3
"""Move reviewed file:line references across a source change.

A reference to an unchanged line moves with that line. A reference to a line that
was edited or removed is listed and left alone, because someone has to decide what
it should name now. This moves positions only. It never accepts new content."""
import argparse
import hashlib
import json
import re
import subprocess
from functools import lru_cache
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DOC = 'docs/developer/'
# Reviewed inputs. Generated pages, historical evidence and stable identifiers stay out.
INPUTS = [DOC + name for name in (
    'connect-action-expectations.json', 'connect-contract-gaps.json', 'connect-journal-checkpoints.json',
    'connect-journal-validation-plan.md', 'connect-runtime-contract-audit.json', 'connect-runtime-edits.json',
    'connect-sdk-routes.json', 'connect-top-down-validation.md', 'connect-transaction-review.json',
    'connect-uctp-conformance-audit.json', 'connect-durable-schema.md',
    'session-runtime-transactions.html',
)] + ['scripts/' + name for name in (
    'check-contract-master.py', 'check-runtime-contract-audit.py', 'check-runtime-edit-plan.py',
    'check-runtime-writer-inventory.py', 'check-top-down-validation.py', 'runtime-edit-plan-template.html')]
PATH = r'(?:crates|sdk|contracts|orchestration|scripts)/[\w./-]+\.\w+'
INLINE = re.compile(rf'(?P<path>{PATH})(?P<sep>:|#L)(?P<line>\d+)')
# check-contract-master.py names a few sources as PREFIX+'file.rs:12'.
JOINED = re.compile(r"\b(?P<prefix>[A-Z]+)\+'(?P<file>[\w./-]+\.\w+):(?P<line>\d+)'")
CONSTANT = re.compile(r"^([A-Z]+) = (?:([A-Z]+) \+ )?'([\w./-]+/)'$", re.M)
PAIR = re.compile(rf'(?P<head>"path"\s*:\s*"(?P<path>{PATH})"\s*,\s*"line"\s*:\s*)(?P<line>\d+)')


def git(*args):
    return subprocess.run(['git', *args], cwd=ROOT, capture_output=True, text=True, check=True).stdout


@lru_cache(None)
def hunks(base, path):
    """Old start, old count, new start and new count of every changed block."""
    found = []
    for line in git('diff', '--unified=0', '--no-renames', base, '--', path).splitlines():
        if match := re.match(r'@@ -(\d+)(?:,(\d+))? \+(\d+)(?:,(\d+))? @@', line):
            found.append(tuple(int(value) if value else 1 for value in match.groups()))
    return found


def moved(base, path, line):
    """New position of an old line, or None where the line itself changed."""
    shift = 0
    for start, count, _, new in hunks(base, path):
        # A pure insertion after line N is reported as "N,0".
        if line < start or count == 0 and line == start:
            break
        if count and line < start + count:
            return None
        shift += new - count
    return line + shift


def rewrite(base, text):
    count, lost = 0, []
    prefixes = {}
    for name, parent, part in CONSTANT.findall(text):
        prefixes[name] = prefixes.get(parent, '') + part

    def replace(match, render, path=None):
        nonlocal count
        path, line = path or match['path'], int(match['line'])
        target = moved(base, path, line)
        if target is None:
            lost.append((path, line, text.count('\n', 0, match.start()) + 1))
        elif target != line:
            count += 1
            return render(match, target)
        return match[0]

    text = INLINE.sub(lambda m: replace(m, lambda m, n: f'{m["path"]}{m["sep"]}{n}'), text)
    text = JOINED.sub(lambda m: replace(m, lambda m, n: f"{m['prefix']}+'{m['file']}:{n}'",
                                        prefixes[m['prefix']] + m['file']), text)
    text = PAIR.sub(lambda m: replace(m, lambda m, n: f'{m["head"]}{n}'), text)
    return text, count, lost


def digest(data):
    return hashlib.sha256(json.dumps(data, sort_keys=True, separators=(',', ':')).encode()).hexdigest()


def read(name):
    return json.loads((ROOT / DOC / f'connect-{name}.json').read_text())


def bindings():
    """Review digests taken over reviewed inputs, as (holder, recorded digest, current digest)."""
    review, expected = read('transaction-review'), read('action-expectations')
    ledger = read('orchestration-state-machine-plan')
    for method, item in read('sdk-routes').items():
        yield 'transaction-review', review['methods'][method]['route_sha256'], digest(item['chain'])
    yield 'action-expectations', expected['journal_sha256'], digest(read('journal-checkpoints'))
    # Last, because it covers the expectations file that the line above updates.
    yield ('orchestration-state-machine-plan',
           ledger['runtime_contract_review']['validation_requirements_sha256'], digest(expected))


def carry(current):
    """A digest that matched before the lines moved still covers the same review.

    One that was already stale stays stale, so the owning check keeps failing."""
    for index, (holder, recorded, actual) in enumerate(current):
        _, _, moved_digest = list(bindings())[index]
        if recorded == actual != moved_digest:
            file = ROOT / DOC / f'connect-{holder}.json'
            text = file.read_text()
            if text.count(recorded) != 1:
                raise ValueError(f'Ambiguous review digest {recorded} in {file.name}')
            file.write_text(text.replace(recorded, moved_digest))
            print(f'connect-{holder}.json: review digest {recorded[:12]} is now {moved_digest[:12]}')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('base', help='Commit at which the references were last correct')
    parser.add_argument('--write', action='store_true')
    args = parser.parse_args()
    base = git('rev-parse', '--verify', args.base + '^{commit}').strip()
    current = list(bindings())
    for name in INPUTS:
        file = ROOT / name
        text, count, lost = rewrite(base, file.read_text())
        if args.write and count:
            file.write_text(text)
        if count or lost:
            print(f'{name}: {count} moved, {len(lost)} to review')
        for path, line, where in lost:
            print(f'  {name}:{where} names {path}:{line}, which changed')
    if args.write:
        carry(current)


if __name__ == '__main__':
    main()
