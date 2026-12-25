#!/usr/bin/env python3
"""Check that every reviewed file:line reference still names the text it was reviewed for.

The other checkers accept any line that exists. This one compares the text of the named
line with the reviewed text in connect-source-ref-texts.json. After a source change, run
reanchor-source-refs.py first: it moves references to unchanged lines, and those pass here.
What is left names other text and needs a decision. --accept records the current texts,
so read its output, and the change it makes to the JSON file, as part of the review."""
import argparse
import hashlib
import json
import sys
from collections import Counter, defaultdict
from functools import lru_cache

from source_refs import DOC, INPUTS, ROOT, references

RECORD = ROOT / DOC / 'connect-source-ref-texts.json'
LONGEST = 200


def short(text):
    text = text.strip()
    if len(text) <= LONGEST:
        return text
    return f'{text[:LONGEST]}… sha256:{hashlib.sha256(text.encode()).hexdigest()[:16]}'


class Source:
    def __init__(self, text):
        self.lines = [short(line) for line in text.splitlines()]
        self.seen = Counter(self.lines)

    def named(self, line):
        """The line's text, and the same text between its two neighbours."""
        if not 0 < line <= len(self.lines):
            return None
        text = self.lines[line - 1]
        near = self.lines[max(line - 2, 0):line + 1]
        return text, '\n'.join(near)

    def record(self, line):
        """A text that occurs once names its line. Any other needs its neighbours."""
        text, near = self.named(line)
        return text if text and self.seen[text] == 1 else near


@lru_cache(None)
def source(path):
    file = ROOT / path
    return Source(file.read_text()) if file.is_file() else None


def collect(name, text):
    """References of one reviewed file by the path they name, with their own line."""
    found = defaultdict(list)
    for path, line, position in references(text):
        found[path].append((line, text.count('\n', 0, position) + 1))
    return found


def outside(line):
    """Some reviews name the pinned rvoip sources, which are not in this repository."""
    return f'not in this repository: line {line}'


def expected(find, path, line):
    held = find(path)
    if held is None:
        return outside(line)
    if held.named(line) is None:
        raise ValueError(f'{path}:{line} is past the end of the file')
    return held.record(line)


def compare(name, text, recorded, find=source):
    """Problems of one reviewed file: references whose text was not reviewed, and lost ones."""
    problems, found = [], collect(name, text)
    for path in sorted(found.keys() | recorded.keys()):
        left, held = Counter(recorded.get(path, {})), find(path)
        for line, where in found.get(path, ()):
            named = (outside(line),) if held is None else held.named(line)
            match = next((text for text in named or () if left[text]), None)
            if match is None:
                shown = repr(named[0]) if named else 'nothing: the file is shorter'
                problems.append(f'{name}:{where} names {path}:{line}, which reads {shown}')
            else:
                left[match] -= 1
        problems += [f'{name}: no reference to {path} names the reviewed text {text!r}'
                     for text, count in left.items() if count]
    return problems


def current(find=source):
    record = {}
    for name in INPUTS:
        found = collect(name, (ROOT / name).read_text())
        record[name] = {path: dict(sorted(Counter(
            expected(find, path, line) for line, _ in found[path]).items())) for path in sorted(found)}
    return record


def self_test():
    path = 'crates/example/src/lib.rs'
    old = 'fn a() {\n    one();\n}\nfn b() {\n    two();\n}\n'
    text = f'{path}:2 and "path": "{path}", "line": 3'
    recorded = {path: Counter(Source(old).record(line) for line in (2, 3))}

    def problems(text, code):
        return compare('example.json', text, recorded, lambda _: code and Source(code))

    assert not problems(text, old)
    # An unrelated line that repeats the reviewed text doesn't matter.
    assert not problems(text, old + 'fn c() {\n    one();\n}\n')
    # Another line, also where it repeats the same text.
    assert len(problems(text.replace(':2', ':5'), old)) == 2
    assert len(problems(text.replace('3', '6'), old)) == 2
    # A shifted, edited, shortened or removed source, and a reference that was dropped or added.
    assert problems(text, '\n' + old)
    assert problems(text, old.replace('one()', 'three()'))
    assert problems(text, old[:20])
    assert problems(text, None)
    assert len(problems(f'{path}:2', old)) == 1
    assert len(problems(f'{text} and {path}:2', old)) == 1


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--accept', action='store_true', help='Record the texts that are named now')
    parser.add_argument('--self-test', action='store_true')
    args = parser.parse_args()
    if args.self_test:
        self_test()
        print('source reference self-test passed')
        return
    recorded = json.loads(RECORD.read_text()) if RECORD.exists() else {}
    problems = [problem for name in INPUTS
                for problem in compare(name, (ROOT / name).read_text(), recorded.get(name, {}))]
    if args.accept:
        # An unreadable reference stops here, so no gap is ever recorded.
        RECORD.write_text(json.dumps(current(), indent=1, ensure_ascii=False) + '\n')
    print('\n'.join(problems))
    total = sum(len(found) for name in INPUTS for found in collect(name, (ROOT / name).read_text()).values())
    print(f'{total} references, {len(problems)} differences' + (' accepted' if args.accept else ''))
    if problems and not args.accept:
        sys.exit(1)


if __name__ == '__main__':
    main()
