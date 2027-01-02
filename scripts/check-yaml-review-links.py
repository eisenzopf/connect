#!/usr/bin/env python3
"""Bind each reviewed transaction, journal path and gap to named v3 rules.

A line can still exist after an edit and belong to an unrelated rule. Checking
sets of labels per file also misses two valid links swapped between owners.
This list is evidence metadata only. The chart alone supplies executable rules.
"""
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DOC = ROOT / 'docs/developer'
BINDINGS = DOC / 'connect-yaml-review-links.json'
FILES = {
    'connect-runtime-contract-audit.json': 'transactions',
    'connect-journal-checkpoints.json': 'flows',
    'connect-contract-gaps.json': None,
}


def validate(source, expected, documents, retired):
    chart = json.loads(source)
    if chart['model_version'] != 3 or set(expected) != FILES.keys():
        raise ValueError('Check the chart version and the owner inventory')
    rules = {row['id'] for row in chart['transitions']} - set(retired)
    lines = source.splitlines()
    for filename, section in FILES.items():
        data = documents[filename]
        rows = data[section].items() if section else [(row['id'], row) for row in data]
        actual = {}
        for owner, row in rows:
            for ref in row['refs']:
                if not ref.startswith('orchestration/connect.yaml:'):
                    continue
                number = int(ref.split(':')[1])
                text = lines[number - 1].strip() if 0 < number <= len(lines) else ''
                if text.startswith('"id": "ORCH-'):
                    selector = json.loads('{' + text.rstrip(',') + '}')['id']
                    if selector not in rules:
                        raise ValueError(f'{owner} cites a historical or unknown rule {selector}')
                elif text.startswith('"journal.') and text.endswith('": {'):
                    selector = text.split('"')[1]
                    if selector not in chart['effects']:
                        raise ValueError(f'{owner} cites an unknown effect {selector}')
                else:
                    raise ValueError(f'{owner} must link to the rule ID or effect declaration at {ref}')
                actual.setdefault(owner, []).append(selector)
        if actual != expected[filename]:
            diff = sorted(key for key in set(actual) | set(expected[filename])
                          if actual.get(key) != expected[filename].get(key))
            raise ValueError(f'Review changed YAML targets in {filename} for {diff}')


def check(retired):
    expected = json.loads(BINDINGS.read_text())
    validate((ROOT / 'orchestration/connect.yaml').read_text(), expected,
             {name: json.loads((DOC / name).read_text()) for name in FILES}, retired)

    # An audit or checkpoint that cites another family's rule must also be
    # discoverable from the rule. Gap IDs and journal effects are separate.
    owners = {}
    for filename, section in FILES.items():
        if section:
            for flow, targets in expected[filename].items():
                for rule in targets:
                    if rule.startswith('ORCH-'):
                        owners.setdefault(rule, set()).add(flow)
    return owners
