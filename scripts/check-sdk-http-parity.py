#!/usr/bin/env python3
"""Check that every HTTP endpoint has its SDK function, in every language.

Without arguments: the table (scripts/lib/sdk_http_functions.py against the
committed endpoint map and inventory, the named exceptions, and the three
generated files), then the installed SDK table (scripts/lib/sdk_parity.py):
each function is declared in each package the row names, an installed-package
consumer calls it, and the test that drives the consumer exists. Nothing runs
here; scripts/check-gate-6-sdks.py runs the tests.

--table   only the table part.
--write   renew docs/developer/sdk-http-parity.json, docs/developer/sdk-http-functions.md
          and the generated part of docs/SDK.md. It refuses while the table itself is wrong.
--self-test  plant each kind of fault in a copy of the table and require a finding.
"""
import argparse
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'scripts/lib'))
import sdk_http_functions as table  # noqa: E402
import sdk_parity as parity  # noqa: E402


def self_test():
    key, function = next((k, f) for k, f in table.FUNCTIONS.items() if isinstance(f, dict) and not f['have'])
    second = next(f for k, f in table.FUNCTIONS.items() if isinstance(f, dict) and not f['have'] and k != key)
    cases = {
        'endpoint without a function': {k: f for k, f in table.FUNCTIONS.items() if k != key},
        'function without an endpoint': {**table.FUNCTIONS, 'noSuchRoute/none': function},
        'function id used twice': {**table.FUNCTIONS, key: {**function, 'id': second['id']}},
    }
    for expected, functions in cases.items():
        if not any(expected in problem for problem in table.rows(ROOT, functions)[1]):
            sys.exit(f'self-test: a planted "{expected}" was not found')
    excluded = {**table.EXCLUDED, key: 'planted'}
    if not any('both excluded' in problem for problem in table.rows(ROOT, excluded=excluded)[1]):
        sys.exit('self-test: an endpoint both excluded and given a function was not found')
    # An endpoint moved onto the list without a function, its function dropped: only the fixed numbers see it.
    moved = ({k: f for k, f in table.FUNCTIONS.items() if k != key}, {**table.EXCLUDED, key: 'planted'})
    if table.rows(ROOT, *moved)[1] or not any('endpoints without a function: 4' in problem for problem in table.count_problems(ROOT, *moved)):
        sys.exit('self-test: an endpoint moved onto the list without a function was not found')
    described = dict(table.COMMANDS)
    try:
        table.COMMANDS.pop('sdk-stdio')
        if not any('sdk-stdio' in problem for problem in table.command_problems(ROOT)):
            sys.exit('self-test: an SDK command without a description was not found')
    finally:
        table.COMMANDS.clear()
        table.COMMANDS.update(described)
    saved = dict(table.SDK_ONLY)
    try:
        table.SDK_ONLY['planted'] = 'planted'
        if not any('SDK only: 6' in problem for problem in table.count_problems(ROOT)):
            sys.exit('self-test: a longer exception list was not found')
        table.SDK_ONLY.pop('planted')
        table.SDK_ONLY.pop('stream.subscribe')
        if not any('stream.subscribe' in problem for problem in table.exception_problems(ROOT)):
            sys.exit('self-test: a frozen function without endpoint or exception was not found')
        table.SDK_ONLY.update(saved)
        table.SDK_ONLY['session.accept'] = 'planted'
        if not any('session.accept' in problem for problem in table.exception_problems(ROOT)):
            sys.exit('self-test: a wrong SDK only exception was not found')
    finally:
        table.SDK_ONLY.clear()
        table.SDK_ONLY.update(saved)
    print('self-test: 9 planted faults found')


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--table', action='store_true')
    parser.add_argument('--write', action='store_true')
    parser.add_argument('--self-test', action='store_true')
    arguments = parser.parse_args()
    if arguments.self_test:
        self_test()
    if arguments.write:
        if problems := table.rows(ROOT)[1] + table.exception_problems(ROOT):
            sys.exit('\n'.join(problems))
        for path, text in table.generated(ROOT).items():
            if text is None:
                sys.exit(f'{path}: the generated part has lost its markers')
            (ROOT / path).write_text(text)
    problems = table.table_problems(ROOT)
    rows, new = table.rows(ROOT)[0], table.new_functions(ROOT)
    print(f'{len({row["key"] for row in rows})} endpoint variants, {len(new)} new functions, '
          f'{len({row["id"] for row in rows if row.get("have")})} functions the packages had, {len(table.EXCLUDED)} endpoints without a function, '
          f'{len(table.SDK_ONLY) + len(table.REFUSED_BESIDE) + len(table.SEVERAL_REQUESTS)} named exceptions')
    if not arguments.table and not problems:
        problems = [problem for problem in parity.problems(ROOT) if problem.startswith('http ')]
    for problem in problems:
        print(problem)
    sys.exit(1 if problems else 0)


if __name__ == '__main__':
    main()
