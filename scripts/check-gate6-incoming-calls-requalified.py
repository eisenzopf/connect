#!/usr/bin/env python3
"""A6-23 for incoming calls: the Gate 1 to 5 behaviour is shown again through
the Gate 6 interface, not taken from the older gates' records.

Reads a report of check-gate6-incoming-calls.py and the test program's
sources. It runs nothing. It fails when

- the report is not of the commit and sources that are checked out,
- the test program reaches for the older server's answering path or for
  storage directly, or does not start the server `connect-server serve` starts,
- a clause of A2-10, A3-04 or A3-05 is not shown by a passed test of that
  program, or A6-23 itself has an open clause,
- an old gate's evidence file is named as the proof.

The carrier rehearsal is reported separately and does not belong to A6-23.
"""
import argparse
import json
import subprocess
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from lib import incoming_calls as ic

EARLIER = ('A2-10', 'A3-04', 'A3-05')


def judge(report, commit, sources, older_uses, shipped, present=True):
    faults = []
    if not present:
        faults.append('The test program behaviour_inbound_calls is not in this tree')
    if report.get('check') != 'gate6-incoming-calls':
        faults.append('Not a report of check-gate6-incoming-calls.py')
    if report.get('commit') != commit:
        faults.append('The report is of commit %s, the checkout is %s' % (report.get('commit'), commit))
    if report.get('sources') != sources:
        faults.append('The test program or the clause file changed since the report')
    if report.get('status') in ('harness-not-proved', 'not-run'):
        faults.append('The run does not count: %s' % report.get('status'))
    faults += older_uses
    if present and not shipped:
        faults.append('The test program does not start the shipped canonical server')
    for name in list(report.get('tests', {}).get('passed', [])):
        if 'evidence/gate-2' in name or 'evidence/gate-3' in name:
            faults.append('An older gate record is named as proof: %s' % name)
    view = report.get('criteria', {})
    open_clauses = {}
    for clause in report.get('clauses', []):
        if clause['state'] == 'needs-rehearsal':
            continue
        if clause['state'] != 'shown':
            for criterion in clause['criteria']:
                open_clauses.setdefault(criterion, []).append(clause['id'])
    for criterion in EARLIER + ('A6-23',):
        if criterion not in view:
            faults.append('%s has no clause in the report' % criterion)
        elif open_clauses.get(criterion):
            faults.append('%s is not shown through the Gate 6 interface: %s' % (criterion, ', '.join(open_clauses[criterion])))
    return faults


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--report', type=Path, required=True)
    parser.add_argument('--output', type=Path)
    args = parser.parse_args()
    report = json.loads(args.report.read_text())
    commit = subprocess.run(['git', 'rev-parse', 'HEAD'], cwd=ic.ROOT, capture_output=True, text=True).stdout.strip()
    sources = {str(p.relative_to(ic.ROOT)): ic.digest(p) for p in ic.program_sources() + [ic.CLAUSES]}
    faults = judge(report, commit, sources, ic.older_path_uses(), ic.starts_shipped_server(), ic.program_present())
    result = dict(check='gate6-incoming-calls-requalified', criterion='A6-23',
                  status='passed' if not faults else 'failed', faults=faults,
                  report=dict(path=str(args.report), sha256=ic.digest(args.report)), commit=commit,
                  earlier_criteria=list(EARLIER), carried_by=report.get('carried_by'),
                  carrier_rehearsal_shown=not report.get('needs_rehearsal'))
    if args.output:
        args.output.write_text(json.dumps(result, indent=2) + '\n')
    print(json.dumps(result))
    return 0 if not faults else 1


if __name__ == '__main__':
    sys.exit(main())
