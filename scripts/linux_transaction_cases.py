"""Exact per-transaction Linux selectors, immutable historical evidence and recheck tools."""
from collections import Counter
import csv
import hashlib
import json
from pathlib import Path
import re
import shlex
import subprocess

import runtime_wire_receipts as wire

ROOT = Path(__file__).resolve().parents[1]
PREFIX = ROOT / 'docs/releases/v0.1.1-linux-transactions'
SELECTORS = Path(str(PREFIX) + '.selectors.tsv')
REPORTS = Path(str(PREFIX) + '.runs.json')
# Review the selector, role, source and report together before changing either digest.
SELECTOR_SHA = '1e04c31de320ad0797f45c4933344cbaa6125b190e317d4b1882496a82516e04'
REPORT_SHA = 'c62373634384def0dfcab9f7c4726f55ca631a5d89db91b49f3c1ee508aa2575'
ROLES = ['positive', 'refusal', 'recovery']
TRACE = {'device_trace': ('JRN-011', [2, 1, 2]), 'movement_trace': ('JRN-066', [1] * 8 + [2])}


def require(value, message):
    if not value:
        raise ValueError(message)


def sha(blob):
    return hashlib.sha256(blob).hexdigest()


def command(package, program, selector):
    args = ['cargo', 'test', '--locked', '--offline', '-p', package]
    if package not in ('connect-client', 'connect-installation-conformance', 'connect-session-runtime'):
        args += ['--features', 'test-support']
    args += ['--lib'] if program == package.replace('-', '_') else ['--test', program]
    return shlex.join(args + ['--', '--exact', selector, '--include-ignored', '--test-threads=1',
                              '--show-output', '--color=never'])


# Each retired fixture has a narrower counterpart. A current probe does not
# inherit a result from either failed attempt or supersede the legacy ID.
SIGNALS = {
    'current_rights_refuse_queued_work_but_captured_outcome_survives': (
        ['a_moved_phone_without_send_permission_cannot_publish_a_tone',
         'a_sender_revoked_after_preparation_sends_no_tone',
         'a_recipient_removed_while_the_write_waits_gets_no_tone',
         'recovery_keeps_confirmed_sibling_and_marks_only_the_unanswered_attempt_unknown'],
        'Check the already captured SIP outcome after authority withdrawal.'),
    'failed_reservation_rolls_back_and_retries_original_schedule_only': (
        ['a_device_and_a_phone_each_get_one_tone_when_the_call_record_was_busy',
         'a_call_record_that_stays_busy_ends_both_tones_as_not_started'],
        'Inject a failed reservation commit and verify only the original schedule is eligible.'),
    'freezes_actual_committed_generation_without_initial_or_native_surrogate': (
        ['moved_phone_recovers_only_the_reserved_generation_and_never_reissues_a_tone',
         'tones_keyed_on_the_phone_reach_the_other_person_after_the_move',
         'tones_reach_the_phone_after_the_call_moved_to_it',
         'a_tone_goes_to_the_old_device_and_not_to_a_phone_still_being_added'],
        'Correlate the installed gateway generation with the actual delivery attempt.'),
    'recovery_preserves_original_reserved_uncertainty_and_never_replays': (
        ['moved_phone_recovers_only_the_reserved_generation_and_never_reissues_a_tone',
         'a_tone_of_unknown_outcome_is_not_reported_as_busy_and_is_never_sent_later'],
        'Count physical dispatches across a real restart between the two recipients.'),
    'schema_refuses_wrong_call_generation_route_or_borrowed_native_facts': (
        ['moved_phone_recovery_refuses_a_native_attempt_and_changed_route_or_dialog',
         'recovery_rejects_cross_target_settlement_and_unissued_work_is_interrupted'],
        'Changed sealed facts and crossed targets do not exercise live route substitution.'),
    'snapshot_digest_includes_recipient_only_reservation': (
        ['moved_phone_recovery_refuses_a_native_attempt_and_changed_route_or_dialog'],
        'The sealed journal test does not compare backup digests before and after the reservation.'),
}


def legacy_signals(cases):
    old = (ROOT / 'docs/engineering/gate-6-tests-not-ported.md').read_text()
    names = {c['selector'].split('::')[-1]: c for c in cases if c['role'] != 'legacy'}
    found = set()
    for case in cases:
        if case['role'] == 'legacy':
            module, _, name = case['selector'].rpartition('::')
            section = old.partition('### `' + module + '`')[2].partition('\n### ')[0]
            require('- `' + name + '`' in section and case['result'] == 'Failed', 'Retired test drift ' + name)
            key = name.removeprefix('established_gateway_dtmf_')
            found.add(key)
            current, needed = SIGNALS[key]
            case['coverage'] = [names[n]['selector'] for n in current]
            case['remaining'] = needed
    require(found == set(SIGNALS), 'Incomplete migration review for gateway tests')


# Preserve a reviewed source relocation in passing case sources. The reservation
# test hook changes Pending::commit, outside the entire unchanged test module.
# Preserve the old SHA in the manifest and require both digests in raw audits.
CONTROL = 'crates/connect-store/src/runtime_membership/topology/attempts/control.rs'
CANCEL = ('runtime_membership::topology::attempts::control::tests::'
          'private_cancel_requires_latest_revision_and_preserves_possible_submission')
CONTROL_BEFORE = '38c247dd0c50a81a214bff8c9c9a075de5297cfe09b1bea4a7471f0b31110148'
CONTROL_AFTER = 'c9f291b346d9176275e2d8572c7019b956b1ee9660de73c8eb49701d0460e9de'


def cancel_test(source):
    before, marker, tests = source.partition(b'#[cfg(test)]\nmod tests {')
    require(marker and before and sha(tests) == '507f3844cd99c604b6e13f485b6d775282c76c6ffdb68af916a4e2f40a28249c',
            'Changed cancellation test module')
    start = tests.index(b'    #[test]\n    fn ' + CANCEL.split('::')[-1].encode() + b'() {')
    end = tests.index(b'\n    }\n', start) + len(b'\n    }\n')
    return tests[start:end]


def control_review(item, source):
    require((item['transaction'], item['program'], item['selector'], item['run'], item['sha256']) ==
            ('TX-018', 'connect_store', CANCEL, 'S', CONTROL_BEFORE)
            and sha(source) == CONTROL_AFTER, 'Review changed control source or binding')
    return dict(current_source_sha256=CONTROL_AFTER, test_sha256=sha(cancel_test(source)),
                change='750ccafc7', qualification='Historical only')


# The two fixture parents only added modules and widened the visibility of
# two test helpers. Require both reviewed digests. No other run is eligible.
PHONE_PARENTS = {
    'crates/connect-server/tests/behaviour/telephone_after_move.rs': (
        'd824d7e8570a0b4928dda1d61cff0d11511dd0c08b05e0f1c27a4731bc24f256',
        '55f0eb7fd6143f906301a22cf2e99377d34a0dd01d95c66d136e9cb408ad746d', '3600d2600'),
    'crates/connect-server/tests/behaviour/telephone_two_receivers.rs': (
        '88bf00629303762348bc5b793673ccb9580c5cc34cf2d6d29a6c0c1da49086c2',
        'd180abed4cbca76c5f55d30bba1e92f4d93b2d79056b6d1ce6047768f112e923', '25086a810'),
}


def phone_review(item, source, commit):
    before, after, change = PHONE_PARENTS[item['path']]
    require((item['transaction'], item['program'], item['run'], item['sha256'], sha(source), commit)
            == ('TX-019', 'behaviour_telephone', 'T', before, after, 'd4abcc9dc562ea3c1dade9584005865e4c0b4fa2'),
            'Review the historical moved telephone binding')
    return dict(current_source_sha256=after, change=change, qualification='Historical only',
                reviewers=['review_fuzz', 'version'])


def ledger(rows):
    """Never infer current behavior from a reviewed historical test."""
    require(sha(REPORTS.read_bytes()) == REPORT_SHA, 'Unreviewed Linux reports')
    require(sha(SELECTORS.read_bytes()) == SELECTOR_SHA, 'Unreviewed transaction assignments')
    runs = json.loads(REPORTS.read_bytes(), object_pairs_hook=wire.unique)
    public = wire.RECEIPT.read_bytes()
    require(sha(public) == runs['W']['sha256'], 'Review wire scope and revision')
    receipt = json.loads(public, object_pairs_hook=wire.unique)
    require(receipt['source'] == runs['W']['commit'] and receipt['tree'] == runs['W']['tree'],
            'Wrong wire revision')
    wire_cases = {(binary, case['symbol'], case['path']): case['id']
                  for binary, group in receipt['groups'].items() for case in group['checks']}
    seen = set()
    for row in rows.values():
        row['linux_cases'] = []
    with SELECTORS.open(newline='') as stream:
        for item in csv.DictReader(stream, delimiter='\t'):
            tx, program, name = item['transaction'], item['program'], item['selector']
            key = (program, name, item['path'])
            run = item['run']
            path = ROOT / item['path']
            require(tx in rows and (run == '-' or run in runs) and (tx, key) not in seen,
                    'Unexpected selector ' + name)
            seen.add((tx, key))
            source = path.read_bytes()
            failed = name in runs.get(run, {}).get('failed', [])
            drift = control_review(item, source) if item['path'] == CONTROL else None
            if run == 'T' and item['path'] in PHONE_PARENTS:
                drift = phone_review(item, source, runs[run]['commit'])
            if not failed and not drift:
                require(sha(source) == item['sha256'], 'Check changed selector source ' + item['path'])
            symbol = name.split('::')[-1]
            require(re.search(rb'\bfn ' + re.escape(symbol.encode()) + rb'\s*\(', source),
                    'Missing function ' + name)
            case = dict(role=item['role'], program=program, selector=name, path=item['path'],
                        result='Failed' if failed else 'Unrun' if run == '-' else 'Passed',
                        source_sha256=item['sha256'], run=None if run == '-' else run,
                        command=command(Path(item['path']).parts[1], program, name))
            if drift:
                case['source_drift'] = drift
            if run == 'W':
                case['wire_case'] = wire_cases[key]
            rows[tx]['linux_cases'].append(case)
    for tx, row in rows.items():
        roles = [c['role'] for c in row['linux_cases']]
        require(roles[:3] == ROLES and all(r == 'supplemental' or (tx == 'TX-019' and r == 'legacy') for r in roles[3:]), 'Case scope ' + tx)
    legacy_signals(rows['TX-019']['linux_cases'])
    require({key for tx, key in seen if key in wire_cases} == set(wire_cases), 'Missing wire assignment')
    assigned = {c['run'] for row in rows.values() for c in row['linux_cases'] if c['run']}
    require({k for k, v in runs.items() if not v.get('interrupted') and not v.get('repeat')} == assigned, 'Unreferenced run')
    for tag, report in runs.items():
        failures = {c['selector'] for r in rows.values() for c in r['linux_cases']
                    if c['run'] == report.get('repeat', tag) and c['result'] == 'Failed'}
        require(failures == set(report.get('failed', [])), 'Missing failed selectors ' + tag)
    verify_wire(receipt, rows, None)
    return runs


def verify_wire(receipt, rows, raw):
    assignments = {c['wire_case']: (c['program'], c['selector'], c['path'])
                   for row in rows.values() for c in row['linux_cases'] if c['run'] == 'W'}
    outcomes = wire.verify(receipt, assignments, raw)
    require(len(outcomes) == 29 and all(v == 'Passed' for v in outcomes.values()), 'Wire scope mismatch')


def extract(output, program, report=None):
    # Match a single Cargo target or a directly invoked Linux binary with its hash.
    blocks = re.split(r'(?m)^(?= +Running (?:unittests |tests/)|[0-9a-f]{64} +/)', output)
    matching = [b for b in blocks if b and re.search('/' + re.escape(program) + r'-[0-9a-f]+\)?$', b.splitlines()[0])]
    require(len(matching) == 1, 'Missing or duplicate binary ' + program)
    block = matching[0]
    # Doc tests have a separate footer.
    block = re.split(r'(?m)^ +Doc-tests ', block)[0]
    count = re.search(r'(?m)^running (\d+) tests?$', block)
    summary = re.findall(r'(?m)^test result: .+$', block)
    failed = report.get('failed', []) if report else []
    if failed:
        # A reviewed failed invocation may supply named component observations.
        # Keep its original failed footer and all failed selectors.
        require(count and count[1] == '45' and len(summary) == 1 and re.fullmatch(
            r'test result: FAILED\. 39 passed; 6 failed; 0 ignored; 0 measured; 3014 filtered out; finished in [\d.]+s',
            summary[0]) and block.count(report['reason']) == 6
            and re.findall(r'(?m)^test (\S+) \.\.\. FAILED$', block) == failed
            and len(set(re.findall(r'(?m)^test (\S+) \.\.\. ok$', block))) == 39, 'Changed failure set')
    else:
        require(count and len(summary) == 1 and re.fullmatch(
            r'test result: ok\. ' + count[1] +
            r' passed; 0 failed; 0 ignored; 0 measured; \d+ filtered out; finished in [\d.]+s', summary[0]),
            'Incomplete or conflicting test result ' + program)
        require(not re.search(r'(?m)^(?:failures:|error:|test .+ \.\.\. (?:FAILED|ignored))', block),
                'Failure or skipped case in ' + program)
    return block.split(summary[0])[0]


def measurement(block, program):
    code, budget = TRACE[program]
    fields = re.findall(
        r'AppendSample \{ sql: Counts \{ statements: (\d+), triggers: 0, bodies: 0, commits: 0, controls: 0, '
        r'top_level_reads: 0, top_level_writes: (\d+), reads: 0, writes: (\d+), journal_writes: (\d+) \}, '
        r'changed_rows: Some\((\d+)\), vm_steps: (\d+), elapsed: ([\d.]+)µs \}', block)
    require(len(fields) == block.count('AppendSample {') == len(budget), 'Missing append data ' + code)
    samples = []
    for row, writes in zip(fields, budget):
        require(list(map(int, row[:4])) == [writes] * 4 and 0 < writes <= 2, 'Unexpected append ' + code)
        samples.append(dict(writes=writes, rows=int(row[4]), vm_steps=int(row[5]), elapsed_us=float(row[6])))
    group = re.search(
        r'([\d.]+)ms, (\d+) VM steps(?: \(\d+ setup\))?, Counts \{ statements: (\d+), triggers: 0, '
        r'bodies: 0, commits: (\d+), controls: (\d+), top_level_reads: 0, top_level_writes: (\d+), '
        r'reads: 0, writes: (\d+), journal_writes: (\d+) \}, AppendCounts \{ observed: (\d+), '
        r'without_writes: 0, writes: (\d+), max_writes: 2, over_limit: 0, noncanonical: 0, '
        r'fact_inserts: (\d+), delivery_inserts: (\d+) \}\nok\n', block)
    n, w = len(budget), sum(budget)
    require(group and list(map(int, group.groups()[2:])) == [2*n+w, n, 2*n, w, w, w, n, w, n, w-n],
            'Writer scope mismatch ' + code)
    return dict(journal=code, samples=samples, elapsed_ms=float(group[1]), vm_steps=int(group[2]),
                controls=2*n, writes=w, reads=0, triggers=0, trigger_statements=0,
                rows=sum(r['rows'] for r in samples))


def verify_case(block, program, selector, report):
    prefix = 'test ' + selector + ' ... '
    entries = [s for s in block.splitlines() if s.startswith(prefix)]
    require(len(entries) == 1, 'Missing or duplicate result ' + selector)
    if program in TRACE:
        require(entries[0].startswith(prefix + 'journal append details [')
                and measurement(block, program) == report['writer'][program], 'Changed trace ' + selector)
    else:
        expected = 'FAILED' if selector in report.get('failed', []) else 'ok'
        require(entries == [prefix + expected], 'Unconfirmed case ' + selector)


def verify_raw(register, raw):
    rows = register['transactions']
    checked = set()
    for tag, report in register['linux_reports'].items():
        path = raw / report['file']
        require(sha(path.read_bytes()) == report['sha256'], 'Wrong report ' + report['file'])
        commit = report['commit']
        tree = subprocess.check_output(['git', 'rev-parse', '--verify', commit + '^{tree}'], cwd=ROOT)
        require(tree.decode().strip() == report['tree'], 'Wrong tested revision ' + tag)
        if tag == 'W':
            verify_wire(json.loads(path.read_bytes(), object_pairs_hook=wire.unique), rows, path.parent / 'raw')
        else:
            output = path.read_text()
            require(re.search('(?m)^' + commit[:9] + '(?: .+|' + commit[9:] + ')$', output),
                    'Missing source marker ' + report['file'])
            if report.get('interrupted'):
                require('signal: 9, SIGKILL: kill' in output and 'test result:' not in output,
                        'Changed interrupted run ' + tag)
                continue
        blocks = {}
        for row in rows.values():
            for case in row['linux_cases']:
                key = (tag, case['program'], case['selector'])
                if case['run'] != report.get('repeat', tag) or key in checked:
                    continue
                checked.add(key)
                if tag == 'W':
                    continue
                blob = subprocess.check_output(['git', 'show', commit + ':' + case['path']], cwd=ROOT)
                require(sha(blob) == case['source_sha256'], 'Test changed since ' + commit)
                if 'source_drift' in case and case['path'] == CONTROL:
                    require(cancel_test(blob) == cancel_test((ROOT / case['path']).read_bytes()),
                            'Historical cancellation selector changed')
                program = case['program']
                if program not in blocks:
                    blocks[program] = extract(output, program, report)
                verify_case(blocks[program], program, case['selector'], report)
    distinct = {(program, name) for tag, program, name in checked}
    require(len(distinct) == register['component_totals']['observed'], 'Missing named evidence')
    print(f'Matched {len(checked)} results across {len(distinct)} distinct selectors to source and raw reports.')


def totals(rows):
    cases = [c for row in rows.values() for c in row['linux_cases']]
    return dict(links=len(cases), selectors=len({(c['program'], c['selector']) for c in cases}),
                observed=len({(c['program'], c['selector']) for c in cases if c['run']}),
                passed=len({(c['program'], c['selector']) for c in cases if c['result'] == 'Passed'}),
                failed=len({(c['program'], c['selector']) for c in cases if c['result'] == 'Failed'}),
                unrun=len({(c['program'], c['selector']) for c in cases if c['result'] == 'Unrun'}),
                pass_roles=dict(Counter(c['role'] for c in cases if c['result'] == 'Passed')))


# Contrast the behavior actually exercised with the historical challenge. These
# notes never authorize closing a transaction or treating a gap as a product bug.
SCOPE = {
    'invite': 'Invitation metadata, competing replies and cursor restart were exercised. Still trace multi-target delivery and count replay writes after a new grant.',
    'reply': 'Accept versus cancel survived a restart. Verify activation with two devices for one participant and another participant still absent.',
    'change': 'Codec fallback, refusal and storage retry were exercised. Still measure aggregate cancellation with two outstanding devices and revocation during commit.',
    'end': 'The routed shutdown selector, pre-fence authority and restart were exercised. Still interrupt between each physical join and the terminal append.',
    'offer': 'Runtime readiness and the isolated device writer were exercised separately. No signed ingress through decoder and observer cost trace is attached.',
    'control': 'Commit custody and late claims were exercised. Trace one refusal and one lost device response through the signed adapter and restored profile.',
    'repair': 'The host refuses trickle. Store checks cover private answer retention and recovery of the original. The earlier duplicate-SDP issue concerned a retired writer. Still measure full-SDP restart through the signed host.',
    'select': 'Direction and generation checks cover selection changes. Still compare equivalent selectors under different IDs, including idle adapter and SQL costs.',
    'replace': 'Target loss, cancellation after issue, first-tone readiness and late listener changes were exercised. Confirm continued incumbent transmission until duplex confirmation on every supported transport. The writer trace excludes physical media.',
    'consult': 'The public Rust SDK and private replacement cases exercise real media. Still correlate each authorized return and its SQL from ingress to delivery.',
    'handoff': 'Interrupted switches and candidate withdrawal were exercised. The signed consultation trace at d4abcc9dc confirms both admissions and replay for one agent pair. Still verify all scope and disposition combinations and distinguish residence from historical lookups.',
    'room': 'Close tests cover stale rosters and interrupted child settlement. Still meter a normal SDK room creation with an empty historical prefix.',
    'member': 'Mounted membership changes, withdrawal and exact epoch recovery were exercised. Trace the complete request and history visibility across rejoin.',
    'message': 'Cases cover journal-backed provider delivery and mixed event ordering. Still trace a native multi-recipient send, exact replay and pressure at the audience limit.',
    'receipt': 'The receipt suite checks preferences, cursor authority and rollback. Still quantify all helper work from signed report through publication.',
    'file': 'Upload verification, deletion races and orphan cleanup were exercised. Still interrupt at each object installation and publication boundary.',
    'chunk': 'The current uploader stages owned ranges. The mutable BLOB finding described the older implementation. Still trace the link and direct paths through torn staging and count journal writes.',
    'decision': 'Private decisions were exercised under refusal, restart and retry. Still compare target and decision references across every public recovery path.',
    'signal': 'The six legacy cases stopped at gateway setup. Twelve loopback cases exercised delivery to the moved phone, mixed recipients, revocation and busy writers. Trace protected intent in the journal, passive quality reports and a crash between sends.',
    'read': 'Live movement lookup and original authority were exercised. Measure both repeated resident reads through HTTP, including admission, and compare cold activation.',
    'history': 'Mixed Session and message pages resumed in installation order after restart. Still trace a mounted page for legacy reads, retention loss and changed audience.',
    'notice': 'A grace fence woke delivery before join and duplicate fences stayed quiet. Still meter idle clients, lost hints and reconnect through the actual SDK.',
    'identity': 'Tests exercise scope, group withdrawal and active route fencing. Still trace a blocked commit and recovery with a reused identity across all adapters.',
    'transport': 'Physical peer renewal and late disconnect were exercised. Still verify wrong-direction frames and a restart requiring a fresh authenticated binding.',
    'external': 'The telephone cut recovered without redial. Still trace assistant withdrawal and stale acceptance through two restarts. No live provider rehearsal is implied.',
    'admin': 'The provider setup tests exercise delegated grants. Still trace task effects, record retention and paired Session recovery independently.',
    'recovery': 'Bounded loads, crossed identities and failed group rollback were exercised. Still measure a complete installation restart with mixed pending operations and no duplicated grants.',
}


def self_test():
    header = '     Running tests/name.rs (target/debug/deps/name-0123456789abcdef)\n'
    ok = (header + '\nrunning 1 test\ntest scope::positive ... ok\n\n'
          'test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.01s\n')

    def verify(text):
        verify_case(extract(text, 'name'), 'name', 'scope::positive', {})

    verify(ok)
    for changed in (ok + ok, ok.replace('scope::positive', 'scope::other'),
                    ok.replace('... ok', '... FAILED'), ok.replace('1 passed', '2 passed'),
                    ok.replace('0 ignored', '1 ignored'), ok.replace('running 1', 'running 2'),
                    ok.replace('test scope', 'test scope::positive ... ok\ntest scope'),
                    ok.replace('/name-', '/other-'), ok.split('test result:')[0]):
        try:
            verify(changed)
        except ValueError:
            continue
        raise AssertionError('Accepted conflicting or incomplete test result')
    print('Rejected 9 binary, selector and result mutations.')
    source = (ROOT / CONTROL).read_bytes()
    item = dict(transaction='TX-018', program='connect_store', selector=CANCEL, run='S', sha256=CONTROL_BEFORE)
    control_review(item, source)
    for edits, body in [({'run': 'R'}, source), ({'sha256': CONTROL_AFTER}, source),
                        ({'selector': 'other'}, source), ({}, b'// changed hook\n' + source),
                        ({}, source.replace(b'private submission cannot', b'private submission may'))]:
        try:
            control_review({**item, **edits}, body)
        except ValueError:
            continue
        raise AssertionError('Accepted an unreviewed selector or revision')
    print('Rejected 5 changes to the historical cancellation binding or reviewed source.')

    for path, (before, _, _) in PHONE_PARENTS.items():
        source = (ROOT / path).read_bytes()
        commit = 'd4abcc9dc562ea3c1dade9584005865e4c0b4fa2'
        item = dict(path=path, transaction='TX-019', program='behaviour_telephone', run='T', sha256=before)
        phone_review(item, source, commit)
        for edits, raw, revision in [({'run': 'T2'}, source, commit), ({}, source + b' ', commit),
                                     ({'sha256': sha(source)}, source, commit), ({}, source, '0' * 40)]:
            try:
                phone_review({**item, **edits}, raw, revision)
            except ValueError:
                continue
            raise AssertionError('Accepted a mismatched telephone receipt')
    print('Rejected 8 changes to the historical telephone inputs.')
