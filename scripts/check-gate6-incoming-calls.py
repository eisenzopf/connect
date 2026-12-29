#!/usr/bin/env python3
"""Gate 6: the shipped server takes a telephone call that comes in.

Runs the behaviour_inbound_calls server tests (a caller from outside over real
SIP and UDP, the assigned assistant answering at a stand-in provider, sound
both ways) and judges the run against the clause file. The check FAILS when
the server cannot take a call, when a clause has no passed test, when a test
was ignored, or when the caller's own proof tests did not pass.

A pass of the server tests is not a carrier pass. The real call through the
carrier is a rehearsal with a record of its own, one for each rehearsal
clause: name it with --rehearsal-record IC-12=FILE, or the status says that
the carrier call is not shown.

--carried-by names the Gate 6 task this run is recorded under. The check does
not depend on it: it works as a row of its own and as a sentence of G6-100.
"""
import argparse
import datetime
import json
import os
import platform
import subprocess
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from lib import incoming_calls as ic

ROOT = ic.ROOT


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--carried-by', required=True, help='Gate 6 task that carries this check, for example G6-100')
    parser.add_argument('--log', type=Path, action='append', help='Judge this cargo test log instead of running the tests (may be given more than once)')
    parser.add_argument('--rehearsal-record', action='append', default=[], metavar='CLAUSE=FILE', help='Record of a real call, for one rehearsal clause')
    parser.add_argument('--output', type=Path, help='Write the report here')
    parser.add_argument('--list', action='store_true', help='Print the clauses and stop')
    parser.add_argument('--refusal-only', action='store_true',
                        help='Run and judge only the refusal tests that their own program marks ignored '
                             '(they need the outside caller\'s address). Works before the incoming-call '
                             'program is in the tree.')
    args = parser.parse_args()
    document = ic.load_clauses()
    if args.list:
        for clause in document['clauses']:
            kind = 'rehearsal' if clause.get('rehearsal') else 'OWED' if clause.get('owed') else '%d test(s)' % len(clause['tests'])
            print('%s  %-18s %-10s %s' % (clause['id'], ','.join(clause['criteria']), kind, clause['text']))
        return 0
    commit = subprocess.run(['git', 'rev-parse', 'HEAD'], cwd=ROOT, capture_output=True, text=True).stdout.strip()
    before = {str(p.relative_to(ROOT)): ic.digest(p) for p in ic.program_sources() + [ic.CLAUSES]}
    command, exit_code, private_log = None, None, None
    if args.log:
        text = '\n'.join(path.read_text(errors='replace') for path in args.log)
        private_log = [str(path) for path in args.log]
    else:
        if platform.system() != 'Linux':
            print(json.dumps(dict(status='not-run', reason=ic.LINUX_HELP)))
            return 2
        if not args.refusal_only and not ic.program_present():
            print(json.dumps(dict(status='failed', carried_by=args.carried_by,
                                  reason='The test program behaviour_inbound_calls is not in this tree.')))
            return 1
        if not ic.outside_address_present():
            print(json.dumps(dict(status='not-run', reason=ic.ADDRESS_HELP)))
            return 2
        directory = ROOT / '.local/gate-6/incoming-calls' / datetime.datetime.now(datetime.timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')
        directory.mkdir(parents=True)
        runs = ([] if args.refusal_only else [dict(document['test_program'], names=[], ignored=False)]) \
            + document.get('also_run', [])
        command, exit_code, text = [], [], ''
        for number, run in enumerate(runs):
            # A program's ignored tests run only when they are named.
            step = ['cargo', 'test', '--locked', '--offline', '-p', run['package'], '--features', run['features'],
                    '--test', run['test'], '--no-fail-fast', '--'] + (['--ignored', '--exact'] if run['ignored'] else []) \
                + run['names'] + ['--test-threads=1', '--show-output']
            log = directory / ('server-tests-%d-%s.log' % (number, run['test']))
            with log.open('w') as output:
                exit_code.append(subprocess.run(step, cwd=ROOT, stdout=output, stderr=subprocess.STDOUT).returncode)
            command.append(step)
            text += log.read_text(errors='replace') + '\n'
        private_log = str(directory.relative_to(ROOT))
    found = ic.results(text)
    if args.refusal_only:
        report = ic.evaluate_refusal(document, found)
        if command:
            # A live run replaces the dedicated log, passed or not, so that an
            # older pass can never stand for this commit.
            tree = subprocess.run(['git', 'rev-parse', 'HEAD^{tree}'], cwd=ROOT, capture_output=True, text=True).stdout.strip()
            guest = os.environ.get('CONNECT_NAMED_GUEST_LOG_ROOT')
            dedicated = (Path(guest) if guest else ROOT) / ic.REFUSAL_LOG
            # A late crash can leave both passing lines behind. Keep that
            # output in the private log, never as a passing dedicated result.
            if not ic.live_refusal_passed(text, exit_code, ic.refusal_names(document)):
                report.update(status='failed', reason='Expected one successful run of both exact refusal tests')
                text = f'# failed refusal run, see {private_log}\n'
            log_text = ic.refusal_log_text(commit, tree, command, f'# cargo exits {exit_code}\n' + text)
            if guest:
                dedicated.parent.mkdir(parents=True, exist_ok=True)
                log_text = log_text.replace('\n', f' run {Path(guest).name}\n', 1)
            with dedicated.open('x' if guest else 'w') as handle:
                handle.write(log_text)
            report['dedicated_log'] = dict(path=ic.REFUSAL_LOG, sha256=ic.digest(dedicated), tree=tree)
        report.update(
            check='gate6-incoming-calls-refusal', carried_by=args.carried_by,
            created_at=datetime.datetime.now(datetime.timezone.utc).isoformat(),
            commit=commit, ran_on=dict(system=platform.system(), machine=platform.machine()),
            command=command, exit_code=exit_code, private_log=private_log,
            scope='Only the refusal of calls no route claims, by the tests their program marks ignored. '
                  'It shows nothing about a call that is answered.')
        if args.output:
            args.output.write_text(json.dumps(report, indent=2) + '\n')
        print(json.dumps(dict(status=report['status'], carried_by=args.carried_by,
                              tests=report['tests'], not_run=report['not_run'])))
        return 0 if report['status'] == 'passed' else 1
    record = {}
    rehearsals = {clause['id'] for clause in document['clauses'] if clause.get('rehearsal')}
    for entry in args.rehearsal_record:
        clause, _, path = entry.partition('=')
        if clause not in rehearsals or not path:
            parser.error('--rehearsal-record takes CLAUSE=FILE for one of: %s' % ', '.join(sorted(rehearsals)))
        record[clause] = dict(path=path, sha256=ic.digest(path))
    report = ic.evaluate(document, found, record)
    if not ic.program_present():
        report['status'] = 'failed'
        report['reason'] = 'The test program behaviour_inbound_calls is not in this tree.'
    after = {str(p.relative_to(ROOT)): ic.digest(p) for p in ic.program_sources() + [ic.CLAUSES]}
    if before != after:
        report['status'] = 'failed'
        report['sources_changed_during_run'] = True
    elif not found:
        report['status'] = 'failed'
        report['reason'] = 'No test result in the log: the program did not build or did not run.'
    report.update(
        check='gate6-incoming-calls', carried_by=args.carried_by,
        criteria=ic.criteria_view(report['clauses']),
        created_at=datetime.datetime.now(datetime.timezone.utc).isoformat(),
        commit=commit, ran_on=dict(system=platform.system(), machine=platform.machine(), node_kind='recorded by the runner'),
        command=command, exit_code=exit_code, private_log=private_log,
        tests=dict(passed=sorted(n for n, s in found.items() if s == 'ok'),
                   failed=sorted(n for n, s in found.items() if s == 'FAILED'),
                   ignored=sorted(n for n, s in found.items() if s == 'ignored')),
        sources=after, rehearsal_records=record, answered_after=ic.answer_times(text),
        scope='Server tests on the shipped canonical server with a stand-in provider and a simulated carrier. '
              'No key, no paid call, no real carrier. The real call is the rehearsal clause.')
    if args.output:
        args.output.write_text(json.dumps(report, indent=2) + '\n')
    print(json.dumps(dict(status=report['status'], carried_by=args.carried_by,
                          passed=len(report['tests']['passed']), failed=len(report['tests']['failed']),
                          not_shown=report['not_shown'], needs_rehearsal=report['needs_rehearsal'],
                          ignored=report['ignored_tests'])))
    return 0 if report['status'] == 'passed' else 1


if __name__ == '__main__':
    sys.exit(main())
