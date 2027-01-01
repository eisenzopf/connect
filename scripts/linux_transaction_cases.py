"""Exact per-transaction Linux selectors, immutable historical evidence and recheck tools."""
from collections import Counter
from itertools import chain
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
SELECTOR_SHA = '058b117d7cbaf5dc860db790e8c39370ced6e09dd51634370c41af1ce88df2c2'
REPORT_SHA = 'c08953230adf471808964a1d3f9594210e05696c7777266ec38a3aec0b6f9e33'
ROLES = ['positive', 'refusal', 'recovery']
TRACE = {'device_trace': ('JRN-011', [2, 1, 2]), 'movement_trace': ('JRN-066', [1] * 8 + [2])}

# The receipt covers one complete Cargo invocation. Only the binding and
# lifetime cases contribute to TX-024. The last test checks room disclosure.
PEER_PROGRAM = 'gate6_store_peer_authority'
PEER_SOURCE = 'crates/connect-service/tests/gate6_store_peer_authority.rs'
PEER_SOURCE_SHA = 'f6865ae5ef94a6b3a51243e306107deba44aa748fddd602df744ce5b63db00bf'
PEER_REPORT = dict(
    file='peer-authority-c03a.log',
    sha256='922ef7607aec459e48a54421a635acd5f4e9bae6d9381fd9a02f6848f931c598',
    commit='c03abcc61f7f6142c17df71fc67c2a8662e36495',
    tree='80d2c44d12ad5df4443150f8f4f7d87ea9aadd65',
    scope='Linux ARM64 peer authority. All 13 passed. TX-024 uses 12 binding and lifetime checks. '
          'Room disclosure is excluded. The TCP fixture does not verify TLS or listener installation.',
)
PEER_CASES = (
    'actual_tcp_blocked_signed_response_holds_revocation_until_key_deadline_closes_socket_and_releases_proof',
    'actual_tcp_idle_signed_peers_retire_for_store_key_device_credential_identity_root_and_key_expiry',
    'refresh_union_honors_shorter_old_source_expiry_but_successor_lifetime_uses_renewed_credential',
    'refreshed_store_lifetime_is_independent_of_retired_old_credential_incarnation',
    'retired_peer_transport_lease_holds_real_root_until_cleanup_and_old_policy_cannot_adopt_restart',
    'revocation_between_lifetime_checks_sends_no_delivery_that_comes_due',
    'signed_handler_rejects_facts_only_public_carrier_without_resource_mutation',
    'signed_verification_retains_original_store_lease_through_async_lookup_and_queued_revocation',
    'store_peer_key_deadline_invalidates_retained_transport_lease_without_new_store_poll',
    'store_peer_lifetime_capacity_follows_last_clone_and_reclaims_dropped_registration',
    'store_peer_lifetime_waits_for_authority_commits_instead_of_polling',
    'store_peer_rejects_forged_bearer_snapshot_device_and_foreign_policy_lifetime',
)
PEER_HISTORY = 'unavailable_history_is_temporary_for_a_member_and_a_plain_refusal_for_a_stranger'


def require(value, message):
    if not value:
        raise ValueError(message)


def sha(blob):
    return hashlib.sha256(blob).hexdigest()


def command(package, program, selector):
    args = ['cargo', 'test', '--locked', '--offline', '-p', package]
    if package == 'connect-service' and program == PEER_PROGRAM:
        args += ['-p', 'connect-server', '--features', 'test-support,fault-injection']
    elif package == 'connect-server' and program in (
        'behaviour_consultation_reservation', 'behaviour_handoff_revocation', 'behaviour_move_settled'
    ):
        args += ['-p', 'connect-service', '--features', 'test-support,fault-injection']
    elif package == 'connect-server' and program in (
        'runtime_offer_cost', 'runtime_subscription_cost', 'runtime_replace_cost'
    ):
        args += ['--features', 'test-support,fault-injection']
    elif package not in ('connect-client', 'connect-installation-conformance', 'connect-session-runtime'):
        args += ['--features', 'test-support']
    args += ['--lib'] if program == package.replace('-', '_') else ['--test', program]
    return shlex.join(args + ['--', '--exact', selector, '--include-ignored', '--test-threads=1',
                              '--show-output', '--color=never'])


# Each retired fixture has a narrower counterpart. A current probe does not
# inherit a result from either failed attempt or supersede the legacy ID.
SIGNALS = {
    'current_rights_refuse_queued_work_but_captured_outcome_survives': (
        ['submitted_info_survives_route_revocation_but_the_next_tone_is_refused',
         'a_moved_phone_without_send_permission_cannot_publish_a_tone',
         'a_sender_revoked_after_preparation_sends_no_tone',
         'a_recipient_removed_while_the_write_waits_gets_no_tone',
         'recovery_keeps_confirmed_sibling_and_marks_only_the_unanswered_attempt_unknown'],
        'The gateway kept the captured submission after route withdrawal. A subsequent tone was refused.'),
    'failed_reservation_rolls_back_and_retries_original_schedule_only': (
        ['rolled_back_phone_attempt_retries_only_the_original_frame_before_io',
         'a_device_and_a_phone_each_get_one_tone_when_the_call_record_was_busy',
         'a_call_record_that_stays_busy_ends_both_tones_as_not_started'],
        'A precommit veto left no attempted delivery. The original schedule could be reserved again and a changed frame was refused. No automatic retry is inferred.'),
    'freezes_actual_committed_generation_without_initial_or_native_surrogate': (
        ['one_info_uses_the_published_phone_generation_and_dialog',
         'moved_phone_recovers_only_the_reserved_generation_and_never_reissues_a_tone',
         'tones_keyed_on_the_phone_reach_the_other_person_after_the_move',
         'tones_reach_the_phone_after_the_call_moved_to_it',
         'a_tone_goes_to_the_old_device_and_not_to_a_phone_still_being_added'],
        'The sealed target matched the installed phone, actual generation, route credential and observed SIP dialog.'),
    'recovery_preserves_original_reserved_uncertainty_and_never_replays': (
        ['reserved_phone_and_confirmed_device_replay_after_restart_without_a_second_send',
         'the_phone_reservation_alone_changes_the_backup_and_recovers_as_unknown',
         'moved_phone_recovers_only_the_reserved_generation_and_never_reissues_a_tone',
         'a_tone_of_unknown_outcome_is_not_reported_as_busy_and_is_never_sent_later'],
        'After interrupting the delivery worker and restarting the server, only the phone result was unknown. The journal remained unchanged and no second INFO reached the phone.'),
    'schema_refuses_wrong_call_generation_route_or_borrowed_native_facts': (
        ['crossed_phone_and_native_registrations_refuse_only_the_mismatched_recipient',
         'moved_phone_recovery_refuses_a_native_attempt_and_changed_route_or_dialog',
         'recovery_rejects_cross_target_settlement_and_unissued_work_is_interrupted'],
        'Crossed live phone and native registrations failed independently while the matching sibling succeeded. This does not isolate every field of a registration.'),
    'snapshot_digest_includes_recipient_only_reservation': (
        ['the_phone_reservation_alone_changes_the_backup_and_recovers_as_unknown',
         'moved_phone_recovery_refuses_a_native_attempt_and_changed_route_or_dialog'],
        'Copies across one writer advance had different digests. Startup recovered the same original as interrupted before the attempt and unknown afterward.'),
}


def legacy_signals(cases):
    old = (ROOT / 'docs/engineering/gate-6-tests-not-ported.md').read_text()
    names = {}
    for case in cases:
        if case['role'] != 'legacy':
            names.setdefault(case['selector'].split('::')[-1], []).append(case)
    found = set()
    for case in cases:
        if case['role'] == 'legacy':
            module, _, name = case['selector'].rpartition('::')
            section = old.partition('### `' + module + '`')[2].partition('\n### ')[0]
            require('- `' + name + '`' in section and case['result'] == 'Failed', 'Retired test drift ' + name)
            key = name.removeprefix('established_gateway_dtmf_')
            found.add(key)
            current, needed = SIGNALS[key]
            coverage = []
            for index, target in enumerate(current):
                matches = names.get(target, [])
                require(len(matches) == 1 and matches[0]['result'] == 'Passed',
                        'Missing, ambiguous or unverified signal evidence ' + target)
                match = matches[0]
                if index == 0:
                    require((match['run'], match['program']) == ('T2', 'behaviour_telephone'),
                            'Expected the mounted Linux telephone case ' + target)
                coverage.append(match['selector'])
            case['coverage'] = coverage
            case['evidence_scope'] = needed
    require(found == set(SIGNALS), 'Incomplete migration review for gateway tests')


# The reservation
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


PHONE = 'crates/connect-server/tests/behaviour/telephone.rs'
PHONE_BEFORE = 'a2b2b049fc5a136c169080a04232d0755f63a12d747a3164fc7a6ba17689ea39'
PHONE_BEFORE_LEAVE = 'f13e934cf27ac49c4bc32e6ef7d84e4aff5c456073112eb87fa7e0c3804f4df3'
PHONE_AFTER = '663e30ddbbae3d533450d6781447b8686e13397b63fdffdeabbc6934442e25bf'


def phone_tests(source):
    if sha(source) == PHONE_AFTER:
        source = source[:source.index(b'\n/// SDK-014 / ORCH-SESSION-UPDATE/leave.')]
        require(sha(source) == PHONE_BEFORE_LEAVE, 'Signed leave changed an earlier selector')
    # All five registered TX-009 selectors follow the no-answer and BYE tests.
    _, marker, tests = source.partition(b'async fn a_person_who_may_not_dial_cannot_move_a_call_to_a_phone()')
    require(marker and sha(tests) == '81ff73ab11669aa11296749efb6e4fd8ddf39d7be9d7dbc4579a9c96145a1f04',
            'Changed telephone test section')
    return tests


def phone_review(item, source):
    require((item['transaction'], item['program'], item['run'], item['sha256']) ==
            ('TX-009', 'behaviour_telephone', 'T', PHONE_BEFORE)
            and sha(source) == PHONE_AFTER, 'Review changed telephone source or binding')
    tests = phone_tests(source)
    signature = b'async fn ' + item['selector'].split('::')[-1].encode() + b'() {'
    require(tests.count(signature) == 1, 'Missing telephone selector in unchanged section')
    return dict(current_source_sha256=PHONE_AFTER, section_sha256=sha(tests),
                change='3caa03382, 89b4ecb3f', qualification='Historical only')


REVOCATION = 'crates/connect-service/src/canonical_media/owner_revocation/tests.rs'
REVOCATION_BEFORE = 'ac9308e43d71e288771fee50d8b685017eb517c540ec3811674490fd74d2f682'
REVOCATION_BEFORE_TAKEBACK = '5f432017c0f28f7d1e085887aea6ce58d78753f1cde70038175dbfff1580a572'
REVOCATION_AFTER = '74da0c090efef4002cb9729fb412a0752c1da45845a73e3f426d352f8004842a'


def revocation_tests(source):
    if sha(source) == REVOCATION_BEFORE:
        return source
    require(sha(source) == REVOCATION_AFTER, 'Review changed revocation tests')
    start = source.index(b'#[test]\nfn a_revoked_phone_and_a_hangup_select_the_same_loss_regardless_of_wake_order()')
    detach = source.index(b'#[test]\nfn a_phone_detaching_before_its_move_listener_reports_the_same_preparation_outcome()', start)
    end = source.index(b'\n}\n\n', detach) + 4
    source = source[:start] + source[end:]
    require(sha(source) == REVOCATION_BEFORE_TAKEBACK, 'Takeback changed an earlier revocation test')
    # Removing exactly the newly added cancellation test must reproduce
    # the complete historical file, including all helpers and attributes.
    start = source.index(b'#[tokio::test(start_paused = true)]\nasync fn pre_cut_cancellation_waits_only_for_its_own_issued_start()')
    end = source.index(b'\n}\n\n', start) + 4
    original = source[:start] + source[end:]
    require(sha(original) == REVOCATION_BEFORE, 'Changed historical revocation test')
    return original


WORKER = 'crates/connect-durable/src/worker.rs'
WORKER_BEFORE = '61babe4825661d8d291a6f26b0277e9a3f6f1ead489a042990c6cb0ccb5dd0a8'
WORKER_AFTER = '84087898a340d39e1b49949011793df50446eb93476bba9fefb14b4d2901706d'


def progress_tests(source):
    require(sha(source) in {WORKER_BEFORE, WORKER_AFTER}, 'Review changed journal worker')
    section = source[source.index(b'#[cfg(test)]\nmod progress_tests'):]
    require(sha(section) == '449a25803333edc239a07796e9ca58004c2e3f586dcb5e9cecc1934ae4d3d3ba',
            'Changed historical progress tests')
    return section


MOVED = 'crates/connect-server/tests/behaviour/telephone_after_move.rs'
MOVED_BEFORE = '55f0eb7fd6143f906301a22cf2e99377d34a0dd01d95c66d136e9cb408ad746d'
MOVED_AFTER = 'd302aaaf9209fd2bcd17ee435f125755683931c6737f78ea783d0d5a242e6885'


def moved_tests(source):
    # Compare all eleven T2 bodies byte for byte. The tone wait and the
    # combined ignored consultation/return case outside them changed. A later
    # case, about who chose the person before the move, stands between them.
    require(sha(source) in {MOVED_BEFORE, MOVED_AFTER}, 'Review changed moved-phone tests')
    section = (source[source.index(b'/// The same tone'):source.index(b'/// The other person can also consult')]
               + source[source.index(b'/// Core has already moved'):])
    later = section.index(b'/// The person who stays may have chosen')
    section = section[:later] + section[section.index(b'/// Beside a phone that somebody moved to'):]
    require(sha(section) == 'c0e259123e0eb57c5de02c11fe831621e30b44f47af36be547f47c525874f4db',
            'Changed moved-phone test section')
    return section


def ledger(rows):
    """Never infer current behavior from a reviewed historical test."""
    require(sha(REPORTS.read_bytes()) == REPORT_SHA, 'Unreviewed Linux reports')
    require(sha(SELECTORS.read_bytes()) == SELECTOR_SHA, 'Unreviewed transaction assignments')
    runs = json.loads(REPORTS.read_bytes(), object_pairs_hook=wire.unique)
    require('PEER' not in runs, 'Duplicate peer receipt')
    runs['PEER'] = PEER_REPORT.copy()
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
    peers = (dict(transaction='TX-024', role='supplemental', run='PEER', program=PEER_PROGRAM,
                  selector=name, path=PEER_SOURCE, sha256=PEER_SOURCE_SHA) for name in PEER_CASES)
    with SELECTORS.open(newline='') as stream:
        for item in chain(csv.DictReader(stream, delimiter='\t'), peers):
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
            if item['path'] == PHONE:
                drift = phone_review(item, source)
            if item['path'] == MOVED:
                require((program, run, item['sha256']) == ('behaviour_telephone', 'T2', MOVED_BEFORE)
                        and sha(source) == MOVED_AFTER, 'Review moved-phone binding')
                section = moved_tests(source)
                require(section.count(b'async fn ' + name.split('::')[-1].encode() + b'(') == 1,
                        'Changed moved-phone selector')
                drift = dict(current_source_sha256=MOVED_AFTER, section_sha256=sha(section),
                             change='f5ff103d7, b1ca63afe, 1fe6d5b7', qualification='Historical only')
            if item['path'] == REVOCATION:
                require((tx, program, run, item['sha256']) == ('TX-009', 'connect_service', 'L', REVOCATION_BEFORE)
                        and sha(source) == REVOCATION_AFTER, 'Review revocation binding')
                drift = dict(current_source_sha256=REVOCATION_AFTER,
                             section_sha256=sha(revocation_tests(source)),
                             change='bc1a769af, 40b03d36d, 56225bd54', qualification='Historical only')
            if item['path'] == WORKER:
                require((tx, program, run, item['sha256']) == ('TX-022', 'connect_durable', 'D', WORKER_BEFORE)
                        and sha(source) == WORKER_AFTER, 'Review journal worker binding')
                section = progress_tests(source)
                require(section.count(b'async fn ' + name.split('::')[-1].encode() + b'(') == 1,
                        'Changed progress selector')
                drift = dict(current_source_sha256=WORKER_AFTER, section_sha256=sha(section),
                             change='TX-011 journal release', qualification='Historical only')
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


def verify_peer_log(output):
    """Check both libtest verdicts and its independent --show-output list."""
    lines = output.splitlines()
    require(lines.count('Linux aarch64') == lines.count(PEER_REPORT['commit']) == 1,
            'Wrong Linux peer checkout')
    names = (*PEER_CASES, PEER_HISTORY)
    require(len(set(names)) == len(names) == 13, 'Unexpected peer suite membership')
    block = extract(output, PEER_PROGRAM)
    require(re.fullmatch(r' +Running tests/' + PEER_PROGRAM + r'\.rs \((?:[^\n]*/)?'
                         + PEER_PROGRAM + r'-[a-f0-9]+\)', block.splitlines()[0]),
            'Wrong peer authority test binary')
    expected = ['running 13 tests', *(f'test {name} ... ok' for name in names),
                'successes:', 'successes:', *(f'    {name}' for name in names)]
    require([s for s in block.splitlines()[1:] if s] == expected, 'Wrong peer authority results')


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
            if tag == 'PEER':
                require(report == PEER_REPORT, 'Unreviewed peer authority receipt')
                verify_peer_log(output)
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
                if 'source_drift' in case:
                    section = {CONTROL: cancel_test, PHONE: phone_tests, MOVED: moved_tests, REVOCATION: revocation_tests, WORKER: progress_tests}[case['path']]
                    require(section(blob) == section((ROOT / case['path']).read_bytes()),
                            'Historical test section changed for ' + case['selector'])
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
    'offer': 'The signed offer through retirement includes an observer and two snapshots. All seven appends were measured. Still verify the late-answer and release races across transports.',
    'control': 'Commit custody and late claims were exercised. Trace one refusal and one lost device response through the signed adapter and restored profile.',
    'repair': 'The host refuses trickle. Store checks cover private answer retention and recovery of the original. The earlier duplicate-SDP issue concerned a retired writer. Still measure full-SDP restart through the signed host.',
    'select': 'A signed selector was idle with zero SQL for 600 ms. Camera changes retained the receiver port. Still compare equivalent selectors under different IDs and measure individual appends.',
    'replace': 'Target loss, cancellation after issue, first-tone readiness and late listener changes were exercised. Confirm continued incumbent transmission until duplex confirmation on every supported transport. The HTTP move with a signed target covered ten appends including retirement. The separate writer fixture excludes physical media.',
    'consult': 'The public Rust SDK and private replacement cases exercise real media. Still correlate each authorized return and its SQL from ingress to delivery.',
    'handoff': 'Interrupted switches and candidate withdrawal were exercised. The signed consultation trace at d4abcc9dc confirms both admissions and replay for one agent pair. Still verify all scope and disposition combinations and distinguish residence from historical lookups.',
    'room': 'Close tests cover stale rosters and interrupted child settlement. Still meter a normal SDK room creation with an empty historical prefix.',
    'member': 'Mounted membership changes, withdrawal and exact epoch recovery were exercised. Trace the complete request and history visibility across rejoin.',
    'message': 'Cases cover journal-backed provider delivery and mixed event ordering. Still trace a native multi-recipient send, exact replay and pressure at the audience limit.',
    'receipt': 'The receipt suite checks preferences, cursor authority and rollback. Still quantify all helper work from signed report through publication.',
    'file': 'Upload verification, deletion races and orphan cleanup were exercised. Still interrupt at each object installation and publication boundary.',
    'chunk': 'The current uploader stages owned ranges. The mutable BLOB finding described the older implementation. Still trace the link and direct paths through torn staging and count journal writes.',
    'decision': 'Private decisions were exercised under refusal, restart and retry. Still compare target and decision references across every public recovery path.',
    'signal': 'Six mounted cases now exercise the signal assertions that legacy setup never reached. Full transaction measurements, passive quality reports and process loss between sends remain separate.',
    'read': 'Live movement lookup and original authority were exercised. Measure both repeated resident reads through HTTP, including admission, and compare cold activation.',
    'history': 'Mixed Session and message pages resumed in installation order after restart. Still trace a mounted page for legacy reads, retention loss and changed audience.',
    'notice': 'A grace fence woke delivery before join and duplicate fences stayed quiet. Still meter idle clients, lost hints and reconnect through the actual SDK.',
    'identity': 'Tests exercise scope, group withdrawal and active route fencing. Still trace a blocked commit and recovery with a reused identity across all adapters.',
    'transport': 'Peer renewal, key expiry, revocation before delivery and refusal of an old policy after restart were exercised. Still test wrong-direction frames and a fresh authenticated binding on a restarted listener. Measure the complete request for unexpected appends.',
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
    names = (*PEER_CASES, PEER_HISTORY)
    peer = ('Linux aarch64\n' + PEER_REPORT['commit'] + '\n'
            f'     Running tests/{PEER_PROGRAM}.rs (debug/deps/{PEER_PROGRAM}-0123456789abcdef)\n'
            '\nrunning 13 tests\n' + ''.join(f'test {n} ... ok\n' for n in names)
            + '\nsuccesses:\n\nsuccesses:\n' + ''.join(f'    {n}\n' for n in names)
            + '\ntest result: ok. 13 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 1.0s\n')
    verify_peer_log(peer)
    for altered in (peer.replace('aarch64', 'x86_64'), peer.replace(PEER_REPORT['commit'], 'other'),
                    peer.replace('tests/' + PEER_PROGRAM, 'tests/other'), peer.replace(names[0], names[1]),
                    peer.replace('    ' + names[1] + '\n', ''), peer.replace(PEER_HISTORY, 'other')):
        try:
            verify_peer_log(altered)
        except ValueError:
            continue
        raise AssertionError('Accepted changed peer authority evidence')
    print('Rejected 6 changes to the peer authority receipt.')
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
    for path, check, probes in (
        (PHONE, phone_tests, (b'a_listener_who_comes_while_the_phone_rings', b'signed_leave_after_a_move')),
        (MOVED, moved_tests, (b'first_tone_after_move_success', b'taking_back_a_moved_phone')),
        (REVOCATION, revocation_tests, (b'loss_while_preparing_only', b'a_phone_detaching_before')),
    ):
        source = (ROOT / path).read_bytes()
        section = check(source)
        require(probes[0] in section and probes[1] not in section, 'Wrong historical section')
        for probe in probes:
            require(probe in source, 'Missing selector in revision guard')
            try:
                check(source.replace(probe, b'substituted', 1))
            except ValueError:
                continue
            raise AssertionError('Accepted a change inside or outside the historical selector group')
    print('Rejected six substitutions in the historical and current telephone tests.')
