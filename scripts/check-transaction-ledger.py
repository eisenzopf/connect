#!/usr/bin/env python3
"""Check the TX cost comparisons and Linux ledger examples. No release sign-off."""
import argparse
from collections import Counter
from copy import deepcopy
import json
import math
from pathlib import Path
import re
import runpy

ROOT = Path(__file__).resolve().parents[1]
DOC = ROOT / 'docs/developer'
MASTER = runpy.run_path(str(ROOT / 'scripts/check-contract-master.py'))
require = MASTER['require']


def read(name):
    return json.loads((DOC / f'connect-{name}.json').read_text())


def inputs():
    return dict(review=read('transaction-review'), audit=read('runtime-contract-audit'),
                ids=read('validation-ids'), journal=read('journal-checkpoints'),
                owners=read('writer-owners'), inventory=read('writer-inventory'),
                linux=(ROOT / 'docs/releases/v0.1.1.md').read_text())


def compare(review, audit, ids, journal, owners, inventory, linux):
    # Inherit the master's table, scope and checkpoint ordering checks.
    flows = MASTER['journal_costs'](journal, audit, set())
    require(review['product'] == audit['product'], 'Review baseline changed')
    require(len(flows) == 27 and list(flows) == list(review['groups'])
            and ids['TX'] == ['TX/' + name for name in flows], 'Transaction order or scope changed')
    journal_ids = {name: f'JRN-{n:03}' for n, name in enumerate(ids['JRN'], 1)}
    require(len(journal_ids) == len(ids['JRN']) == 67, 'Journal IDs changed')
    budgets = {}
    summary = []
    for n, (name, flow) in enumerate(flows.items(), 1):
        tx = f'TX-{n:03}'
        group = review['groups'][name]
        require(group['baseline'].startswith('Historical estimate. '), tx + ' ambiguous baseline')
        text = group['comparison']
        writers = re.findall(r'\bWR-\d+\b', text)
        require(writers and tx in inventory['transactions'], tx + ' missing writer scope')
        require(len(set(writers)) == len(writers), tx + ' duplicate writer')
        for writer in writers:
            row = owners.get(writer, {})
            indexed = inventory['owners'].get(writer, {})
            require(all(row.get(key) == indexed.get(key) for key in ('title', 'storage', 'transactions')),
                    f'{tx} changed owner metadata for {writer}')
            require(tx in row.get('transactions', []) and row.get('owners')
                    and row.get('storage') in ('Rust and facts', 'Durable journal'),
                    f'{tx} unrelated or legacy writer {writer}')
        branches = {}
        for branch in flow['variants']:
            code = journal_ids.get('Journal/' + branch['id'])
            require(code and code not in budgets, tx + ' missing or duplicate journal branch')
            costs = [p['writes'] for p in branch['checkpoints']]
            budgets[code] = (tx, costs)
            branches[code] = '+'.join(map(str, costs)) or '0'
        require(Counter(re.findall(r'\bJRN-\d+\b', text)) == Counter(branches.keys()),
                tx + ' comparison must cover its own branches exactly once')
        summary.append(f"{tx} {name} {' '.join(writers)}  " +
                       '  '.join(f'{key}={value}' for key, value in branches.items()))
    check_examples(linux, budgets)
    return summary


def check_examples(linux, budgets):
    """Cross-check published fixture scopes, ordered appends and totals, never grant proof."""
    section = linux.partition('At `897b95ca4`')[2].partition('\n## ')[0]
    require('one Session' in section and 'one recipient' in section, 'Missing ledger fixture scope')
    require('zero reads, triggers and trigger body statements' in section, 'Missing trigger and read scope')
    rows = [[c.strip() for c in line.strip('|').split('|')]
            for line in section.splitlines() if line.startswith('| ')]
    for code, label, order in (
        ('JRN-011', 'Device ready', ['Admit', 'Issue', 'Finish and publish']),
        ('JRN-066', 'Native move', ['Admit', 'Issue prepare', 'Confirm prepare', 'Issue allocation',
                                   'Confirm allocation', 'Issue start', 'Confirm start', 'Issue switch',
                                   'Finish and publish']),
    ):
        tx, costs = budgets[code]
        total = [r for r in rows if r[0].startswith(f'[{tx}]') and r[0].endswith(label.lower())]
        samples = [r for r in rows if r[0] == label]
        require(len(total) == 1 and len(total[0]) == 7 and all(len(r) == 6 for r in samples)
                and [r[1] for r in samples] == order, code + ' missing or reordered samples')
        require([int(r[2]) for r in samples] == costs, code + ' wrong writes per append')
        require(all(int(r[3]) >= int(r[2]) and int(r[4]) > 0
                    and 0 < float(r[5]) < math.inf for r in samples),
                code + ' missing rows, VM steps or elapsed time')
        require([int(n) for n in total[0][1:5]] ==
                [len(costs), sum(costs), sum(int(r[3]) for r in samples), 2 * len(costs)],
                code + ' inconsistent request totals')
        # Transaction controls and commit time are outside the individual samples.
        require(int(total[0][5]) >= sum(int(r[4]) for r in samples)
                and total[0][6].endswith(' ms')
                and float(total[0][6][:-3]) * 1000 < math.inf
                and float(total[0][6][:-3]) * 1000 >= sum(float(r[5]) for r in samples),
                code + ' whole request cannot be smaller than its append samples')


def self_test(data):
    for fault in (
        lambda d: d['inventory']['owners']['WR-006'].update(title='unrelated'),
        lambda d: d['inventory']['owners']['WR-006'].update(transactions=[]),
        lambda d: d['inventory']['owners']['WR-006'].update(storage='Legacy'),
        lambda d: d['review']['groups']['invite'].update(
            comparison=d['review']['groups']['invite']['comparison'] + ' WR-006'),
        lambda d: d.update(linux=d['linux'].replace('zero reads, triggers and trigger body statements', '')),
        lambda d: d['review']['groups']['replace'].update(comparison='WR-034 JRN-066'),
        lambda d: d['review']['groups']['read'].update(comparison='WR-030 JRN-051'),
        lambda d: d['review']['groups']['offer'].update(comparison='WR-018 JRN-010 JRN-011'),
        lambda d: d['review']['groups']['offer'].update(comparison='WR-037 JRN-010 JRN-011'),
        lambda d: d['ids']['JRN'].reverse(),
        lambda d: d['journal']['flows']['read']['variants'][0]['checkpoints'].append(
            dict(fact='unexpected', addressed=False, phase='local')),
        lambda d: d.update(linux=d['linux'].replace('Device ready | Issue | 1', 'Device ready | Issue | 2')),
        lambda d: d.update(linux=d['linux'].replace('Native move | Confirm prepare', 'Native move | Issue prepare')),
        lambda d: d.update(linux=d['linux'].replace('native move | 9 | 10', 'native move | 9 | 9')),
    ):
        changed = deepcopy(data)
        fault(changed)
        try:
            compare(**changed)
        except ValueError:
            continue
        raise ValueError('Accepted a damaged TX cost comparison')
    print('Rejected fourteen damaged writer, branch, read and measurement comparisons.')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--self-test', action='store_true')
    args = parser.parse_args()
    data = inputs()
    lines = compare(**data)
    if args.self_test:
        self_test(data)
    print('Planned writes per append. Each + separates checkpoints. Branches can overlap.')
    print(*lines, sep='\n')
    print('27 comparisons and 67 paths. Two published ledger examples checked for consistency.')
    print('No behavior tested. Current installed-server evidence and independent reviews still required.')
