#!/usr/bin/env python3
"""Fail when a chart event or a public runtime type has no caller in the product.

A row of orchestration/connect.yaml and a type of connect-session-runtime prove
nothing about the server until product code uses them. This search by name covers
crates/*/src without tests. It can't show that a use is correct, only that there
is none.

- Event: `<Event>::<Variant>` must be named outside the generated table and
  outside runtime files whose types nobody uses.
- Type: a public struct, enum, trait or type alias of connect-session-runtime must
  be named by another crate, or by the public surface of a type that is.

Known exceptions, each with a reason, are in docs/developer/connect-chart-callers.json.
An exception that has a caller by now, or names nothing, fails too.
"""
import argparse, collections, json, re, subprocess, sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
LIST = ROOT / 'docs/developer/connect-chart-callers.json'
RUNTIME, CHART = 'crates/connect-session-runtime/', 'crates/connect-orchestration/'
TEST_FILE = re.compile(r'/tests/|(^|/)(tests?|\w+_tests?|test_\w+|properties|\w*fixtures?)\.rs$|-conformance/')
TEST_ITEM = re.compile(
    r'#\[cfg\((?:test|any\(test[^\]]*|feature = "test-support")\)\]\s*(?:#\[[^\]]*\]\s*)*(?:pub(?:\([^)]*\))?\s+)?'
    r'(?:async |const |unsafe )*(?:mod|fn|impl|use|struct|const|static|enum|type|trait)\b')
WORD = re.compile(r'\w+')


def body(text, at):
    """From `at` to the end of the item: its block, or its semicolon."""
    start = at
    while start < len(text) and text[start] not in '{;':
        start += 1
    end, depth = start, 0
    while end < len(text):
        depth += (text[end] == '{') - (text[end] == '}')
        end += 1
        if depth <= 0:
            break
    return start, end


def product(text):
    """Source without line comments and without test-only items."""
    text = re.sub(r'//[^\n]*', '', text)
    kept, at = [], 0
    for item in TEST_ITEM.finditer(text):
        if item.start() >= at:
            kept.append(text[at:item.start()])
            at = body(text, item.end())[1]
    return ''.join(kept) + text[at:]


def variant(event):
    return ''.join(w[:1].upper() + w[1:] for w in re.split(r'[^A-Za-z0-9]+', event))


def unused_types(sources):
    """Public runtime types that no other crate can come across, with their files."""
    inside = {f: s for f, s in sources.items() if f.startswith(RUNTIME)}
    outside = {f: s for f, s in sources.items() if not f.startswith((RUNTIME, CHART))}
    where, surface = {}, collections.defaultdict(set)
    for file, text in inside.items():
        for item in re.finditer(r'\bpub (?:struct|enum|trait|type) (\w+)', text):
            where.setdefault(item[1], file)
            start, end = body(text, item.end())
            surface[item[1]] |= set(WORD.findall(text[item.end():end]))
        for item in re.finditer(r'^impl(?:<[^{]*?>)? (?:[\w:]+(?:<[^{]*?>)? for )?(\w+)', text, re.M):
            start, end = body(text, item.end())
            for part in re.finditer(r'\b(?:pub (?:const |async )*fn|type)\b([^{;]*)', text[start:end]):
                surface[item[1]] |= set(WORD.findall(part[1]))
        for item in re.finditer(r'^pub (?:const |async )*fn (\w+)([^{;]*)', text, re.M):
            surface[item[1]] |= set(WORD.findall(item[2]))
    named = set()
    joined = '\n'.join(outside.values())
    own = set(re.findall(r'\b(?:struct|enum|trait|type) (\w+)', joined))
    for text in outside.values():
        named |= set(WORD.findall(text)) - own
        for path in re.findall(r'connect_session_runtime::([^;]*);', text):
            named |= set(WORD.findall(path))
    used, queue = set(), [name for name in surface if name in named]
    while queue:
        name = queue.pop()
        if name in surface and name not in used:
            used.add(name)
            queue += surface[name]
    return {name: file for name, file in where.items() if name not in used}


def unused_events(sources, transitions, retired, types_unused):
    """Events of the current rows that no product file names."""
    defined = collections.defaultdict(set)
    for file, text in sources.items():
        if file.startswith(RUNTIME):
            defined[file] = set(re.findall(r'\bpub (?:struct|enum|trait|type) (\w+)', text))
    idle = {file for file, names in defined.items() if names and names <= set(types_unused)}
    asked = set()
    for file, text in sources.items():
        generated = file.startswith(CHART) and not file.startswith(CHART + 'src/typed/')
        beside_idle = any(file == f or file.startswith(f[:-3] + '/') for f in idle)
        if not generated and not beside_idle:
            asked |= set(re.findall(r'\b(?:\w*Event|E|Input|Signal)::([A-Z]\w+)', text))
            if re.search(r'\b\w*Event::\*', text):
                asked |= set(WORD.findall(text))
    rows = collections.defaultdict(list)
    for row in transitions:
        if row['id'] not in retired:
            rows[row['on']].append(row['id'])
    return {event: ids for event, ids in rows.items() if variant(event) not in asked}


def compare(found, listed, kind):
    problems = [f'{kind} {name} has no product caller: {detail}' for name, detail in found.items() if name not in listed]
    problems += [f'{kind} {name} is listed as an exception but has a caller, or is gone' for name in listed if name not in found]
    problems += [f'{kind} {name} is listed without a reason' for name, reason in listed.items() if not reason.strip()]
    return problems


def self_test():
    runtime = RUNTIME + 'src/a.rs'
    server = 'crates/connect-service/src/b.rs'
    sources = {
        runtime: 'pub struct Used { x: Part }\npub struct Part;\npub struct Idle;\nimpl Used { pub fn get(&self) -> Reply {} }\npub enum Reply { A }',
        server: product('use connect_session_runtime::Used;\nfn f() { step(Event::RoomClosed) }\n'
                        '#[cfg(test)]\nmod tests { fn t() { step(Event::RoomOpened); Idle } }\n// Event::RoomLost\n'),
    }
    rows = [{'id': i, 'on': e} for i, e in (('A', 'room.closed'), ('B', 'room.opened'), ('C', 'room:lost'), ('D', 'room.old'))]
    types = unused_types(sources)
    assert set(types) == {'Idle'}, types
    events = unused_events(sources, rows, {'D'}, types)
    assert set(events) == {'room.opened', 'room:lost'}, events
    assert compare(events, {'room.opened': 'a reason', 'room.closed': 'old', 'room:lost': ' '}, 'event') == [
        'event room.closed is listed as an exception but has a caller, or is gone',
        'event room:lost is listed without a reason']
    print('self-test passed')


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--self-test', action='store_true')
    if parser.parse_args().self_test:
        return self_test()
    files = subprocess.check_output(['git', 'ls-files', 'crates/*/src/*.rs'], cwd=ROOT, text=True).split()
    sources = {f: product((ROOT / f).read_text()) for f in files if not TEST_FILE.search(f)}
    chart = json.loads((ROOT / 'orchestration/connect.yaml').read_text())
    old = json.loads((ROOT / 'orchestration/superseded-v2-rows.json').read_text())
    listed = json.loads(LIST.read_text())
    types = unused_types(sources)
    events = unused_events(sources, chart['transitions'], set(old['history_only']) | {r['id'] for r in old['rows']}, types)
    problems = compare(types, listed['types'], 'type') + compare(events, listed['events'], 'event')
    print('\n'.join(problems))
    print(f'{len(types)} types and {len(events)} events without a product caller, {len(problems)} problems')
    sys.exit(bool(problems))


if __name__ == '__main__':
    main()
