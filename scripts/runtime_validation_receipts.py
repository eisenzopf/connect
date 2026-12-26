"""Check regression references and, when supplied, their private execution logs."""
import hashlib
import json
import re
from collections import defaultdict
from pathlib import Path, PurePosixPath
from shlex import join


# A review with no shared SDK operation must identify the exact lower-level
# entry points. A new SDK operation invalidates the profile-only review.
LOWER_LEVEL_REVIEWS = {
    'CHANGE-15': (['TX-019'], ['C123', 'WIRE-039', 'YAML-107', 'YAML-109']),
    'CHANGE-48': (['TX-016', 'TX-017'], [
        *[f'C124-{i}' for i in range(274, 284)],
        'HTTP-001', 'HTTP-002', 'HTTP-003', 'HTTP-004',
        *[f'YAML-{i:03}' for i in range(19, 29)],
    ]),
    'CHANGE-49': (['TX-026'], [
        'C010', 'C011', 'C012', 'C124-249', 'C135-023', 'C135-024',
        'C138-007', 'C138-008', 'HTTP-009', 'HTTP-010',
    ]),
}


def require(ok, message):
    if not ok:
        raise ValueError(message)


# Registry keys are permanent. The recovered index removed even the first
# SQL read from RTEST-255, so only the new zero-read test may prove it.
TEST_RENAMES = {
    # ee848bc09 removed the ledger path. A wrong or forged result before ready is refused in exercise().
    'Regression/crates/connect-store/src/connection_control/tests/native_wire/webrtc_continuation.rs#original_native_ready_publication_rejects_read_before_observing_a_core_result':
        'only_signed_committed_dispatch_binds_media_and_retirement_fences_reads',
    # a03dcc758 moved the keeping of an outcome into canonical_recording.rs.
    'Regression/crates/connect-service/src/canonical_consultation_return.rs#original_return_capture_stays_owned_through_temporary_recording_pressure':
        'an_outcome_is_kept_through_temporary_recording_pressure',
    # a03dcc758. The stop half. The permanent refusal is a_definite_refusal_is_not_repeated in the same file, declared beside it in the change review.
    'Regression/crates/connect-service/src/canonical_consultation_return.rs#return_recording_stops_on_runtime_stop_or_permanent_refusal':
        'a_stopping_server_asks_again_and_then_gives_up_within_its_drain',
    'Regression/sdk/tests/browser_webrtc_replacement.test.mjs#RTC replacement cannot change SDP or logical ports after allocation':
        'RTC replacement cannot change ${field} after allocation',
    # A bound writer now excludes standalone replacement before the host mounts.
    'Regression/crates/connect-store/src/connection_control/tests/replacement_sources/custody.rs'
    '#mounting_the_session_owner_invalidates_an_existing_standalone_read':
        'writer_before_replacement_mount_refuses_standalone_work_and_preserves_the_pair',
    'Regression/crates/connect-store/src/connection_control/tests/replacement_sources/custody.rs'
    '#mounting_the_session_owner_bars_an_already_reserved_preparation_from_starting':
        'replacement_mount_serializes_with_the_last_standalone_reservation_and_bars_reentry',
    'Regression/crates/connect-service/src/session_runtime/offer_journal/tests/dispatch.rs'
    '#the_shared_lookup_reads_once_when_cold_and_never_on_the_live_path':
        'the_shared_lookup_uses_only_the_recovered_index_and_live_owners',
    # Two handoffs in one second are ordered by the Session's turn.
    'Regression/crates/connect-store/src/runtime_membership/topology/attempts/occupancy.rs'
    '#confirmed_audience_uses_revision_then_record_even_on_out_of_order_replay':
        'confirmed_audience_uses_revision_then_turn_even_on_out_of_order_replay',
    # An operation result and an event snapshot are different closed shapes.
    'Regression/sdk/tests/test_python_readers.py#test_generic_session_matches_the_current_event_snapshot':
        'test_session_result_and_event_snapshot_are_checked_as_different_shapes',
}


# Keep the original RTEST when an installed adapter takes ownership of a
# Store fixture. Both the source resolver and the reverse graph use this map.
TEST_MOVES = {
    'Regression/crates/connect-store/src/connection_control/tests/native_wire/webrtc_continuation.rs#original_native_ready_publication_rejects_read_before_observing_a_core_result':
        'crates/connect-store/src/connection_control/tests/native_wire/session_dispatch.rs',
    'Regression/crates/connect-service/src/canonical_consultation_return.rs#original_return_capture_stays_owned_through_temporary_recording_pressure':
        'crates/connect-service/src/canonical_recording.rs',
    'Regression/crates/connect-service/src/canonical_consultation_return.rs#return_recording_stops_on_runtime_stop_or_permanent_refusal':
        'crates/connect-service/src/canonical_recording.rs',
    'Regression/crates/connect-store/tests/decision_journal.rs#active_cancel_links_only_the_final_target_event_at_insert':
        'crates/connect-store/src/transitions/tests/decision_journal.rs',
    'Regression/crates/connect-store/tests/decision_journal.rs#interrupted_and_terminal_reconcile_keep_one_original_link_each_across_restart':
        'crates/connect-store/src/transitions/tests/decision_journal.rs',
    'Regression/crates/connect-store/src/connection_control/tests/replacement_sources/allocation/stopped.rs#allocation_only_stop_rolls_back_before_a_required_departure_writer':
        'crates/connect-server/tests/behaviour/replacement_stop.rs',
    'Regression/crates/connect-store/src/connection_control/tests/replacement_sources/commit/not_submitted.rs#candidate_cleanup_still_records_an_actual_participant_departure':
        'crates/connect-server/tests/behaviour/replacement_stop.rs',
    'Regression/crates/connect-store/src/connection_control/tests/replacement_sources/telephone/runtime/media/continuation/commit/snapshots.rs#staged_sip_programme_uses_exact_retained_scope_and_remains_dormant_before_cut':
        'crates/connect-server/tests/behaviour/telephone.rs',
    'Regression/crates/connect-session-runtime/src/handoff/tests.rs#linked_transfer_traces_preserve_the_floor_until_duplex_and_publish_once':
        'crates/connect-session-runtime/tests/transfer_traces.rs',
    'Regression/crates/connect-session-runtime/src/connection/signal.rs#signal_rows_require_the_exact_live_binding_and_named_scope':
        'crates/connect-orchestration/src/typed/signal.rs',
}


# A retired test keeps its published number, which is never given to another
# test. A rename would carry the old test's recorded outcome to a test that
# asserts something else, so a retirement says instead:
#   reason      why the test could not stay,
#   successors  the tests that took over its claims, or
#   gone        the sentence that the property it proved no longer exists,
#   ruled       who ruled on the retirement and when. The commit that adds the
#               entry carries this line, so no number is retired unseen.
RETIRED_TESTS = {
    'Regression/crates/connect-store/src/connection_control/tests/native_stream_authority/signal_fixture/native_finish.rs#installed_webrtc_finish_bounds_each_append_and_rolls_back_crossed_ready': {
        'reason': "A browser offer's finish no longer appends in the Store: Attempt::Session finishes "
                  'in one durable Writer transaction (session_runtime/offer_journal/finish.rs). '
                  'The bound on its statements and the end of an answered offer are asserted by the successors.',
        'ruled': 'Independent validator, 2026-12-26. Covered by decision card cmsg_01RHnd6RbRaSeBK2YzAXqPskRzjCCrh8Z6pGWw11BYkyvC, option "Only these three cases", recorded 2026-12-26T01:24:53Z.',
        'successors': [
            ('crates/connect-store/src/connection_control/tests/native_wire/session_dispatch/sql.rs',
             'ordinary_offer_reads_during_admission_and_not_during_media_or_publication'),
            ('crates/connect-store/src/connection_control/tests/native_wire/session_dispatch/browser.rs',
             'every_withdrawal_ends_the_answered_offer'),
        ],
    },
}


def retired(register):
    """The published numbers of retired tests, with their reason and successors."""
    found = {f'RTEST-{i:03}': RETIRED_TESTS[key]
             for i, key in enumerate(register['RTEST'], 1) if key in RETIRED_TESTS}
    require(len(found) == len(RETIRED_TESTS), 'A retired test never had a published number')
    for ref, entry in found.items():
        require(set(entry) <= {'reason', 'successors', 'gone', 'ruled'}, 'Unknown field in the retirement of ' + ref)
        require(entry.get('reason', '').strip(), 'A retired test needs a reason: ' + ref)
        require(bool(entry.get('successors')) != bool(entry.get('gone', '').strip()),
                'A retired test needs successors, or the sentence that its property no longer exists: ' + ref)
        require(entry.get('ruled', '').strip(), 'A retirement names who ruled on it: ' + ref)
    return found


def regression_key(path, case):
    # A test can be moved, renamed, or both.
    for key in TEST_MOVES.keys() | TEST_RENAMES.keys():
        former_path, former_case = key.removeprefix('Regression/').split('#', 1)
        if TEST_MOVES.get(key, former_path) == path and TEST_RENAMES.get(key, former_case) == case:
            return key
    return 'Regression/' + path + '#' + case


def references(register):
    return {f'RTEST-{i:03}': (TEST_MOVES.get(key, key.removeprefix('Regression/').split('#', 1)[0]),
                                TEST_RENAMES.get(key, key.split('#', 1)[1]))
            for i, key in enumerate(register['RTEST'], 1) if key not in RETIRED_TESTS}


def review_digest(cases, register, manifest):
    tests = references(register)
    selected = {tests[key] for key in cases}
    hashes = manifest['sha256'] | manifest.get('unchanged_inputs', {})
    paths = sorted({path for change in manifest['reviews'].values()
                    if any(tuple(case) in selected for case in change['checks'])
                    for path in change['files']})
    require(paths and set(paths) <= hashes.keys(), 'Unknown files in associated change group')
    return hashlib.sha256(''.join(f'{path} {hashes[path]}\n' for path in paths).encode()).hexdigest()


def test_identity(run, key, ref):
    """Use the reviewed module, including Rust #[path] aliases and Python class."""
    path, name = ref
    src = PurePosixPath(path)
    runner = run['runner']
    expected = {'.rs': 'cargo', '.mjs': 'node', '.py': 'unittest'}.get(src.suffix)
    require(runner == expected, f'Wrong runner for {key} in {path}')
    if runner == 'node':
        return name, None
    module = run.get('modules', {}).get(key)
    if runner == 'unittest':
        require(isinstance(module, str) and re.fullmatch(re.escape(src.stem) + r'\.\w+', module),
                f'Expected Python module and class for {key}')
        return f'{name} ({module}.{name})', None
    _, crate, area, *rest = src.parts
    # #[path] can include a support file in a library's unit tests.
    # Verify the owning module as well as its actual Cargo binary.
    if path == 'crates/connect-durable/tests/support/movement_history.rs':
        owner = Path(__file__).resolve().parents[1] / 'crates/connect-durable/src/movement_ledger/history.rs'
        include = '#[path = "../../tests/support/movement_history.rs"]'
        require(module == 'movement_ledger::history::tests'
                and include + '\nmod tests;' in owner.read_text(),
                f'Wrong cold history unit test owner for {key}')
        area = 'src'
    if area == 'src':
        target = crate.replace('-', '_')
        header = 'unittests src/lib.rs'
    else:
        require(area == 'tests', f'Unexpected Cargo source for {key}')
        target = src.stem if len(rest) == 1 else run.get('integration_target', '')
        require(re.fullmatch(r'\w+', target), f'Missing integration target for {key}')
        header = f'tests/{target}.rs'
    require((module == '' and area == 'tests' and len(rest) == 1)
            or (isinstance(module, str) and re.fullmatch(r'\w+(?:::\w+)*', module)),
            f'Expected Rust module for {key}')
    return (f'{module}::{name}' if module else name), (header, target)


def validate_receipts(manifest, register):
    """Each test must have an outcome or an explicit missing run."""
    tests, outcomes = references(register), {}
    for label, run in manifest['runs'].items():
        require(re.fullmatch('[a-z_]+', label) and run['scope'].strip(), 'Missing execution scope')
        require(run['runner'] in {'cargo', 'node', 'unittest'}, f'Unknown runner for {label}')
        cases = run['cases']
        require(cases and set(cases) <= set(tests) and not set(cases).intersection(outcomes),
                f'Unknown or repeated case in {label}')
        require(set(run.get('modules', {})) == (set() if run['runner'] == 'node' else set(cases)),
                f'Unexpected or missing case modules in {label}')
        for key in cases:
            test_identity(run, key, tests[key])
        require(set(cases.values()) <= {'Passed', 'Failed', 'Unrun'}, 'Unknown case disposition')
        if set(cases.values()) == {'Unrun'}:
            require(not run.get('log_sha256'), 'Unrun cases cannot claim verified execution')
        else:
            require(re.fullmatch('[0-9a-f]{64}', run.get('log_sha256', '')), 'Missing log fingerprint')
        require(review_digest(cases, register, manifest) == run['inputs_sha256'],
                f'Review changed implementation or test inputs for {label}')
        for key, status in cases.items():
            outcomes[key] = (status, run['scope'])
    require(outcomes.keys() == tests.keys(), 'A referenced case has no disposition')
    return outcomes


def node_names(name):
    """The browser fixtures expand one declaration into two or four tests."""
    if name == 'typed replacement ${mode} cannot allocate target media':
        return [name.replace('${mode}', mode) for mode in ('bad-flag', 'foreign-scope')]
    if name == 'RTC replacement cannot change ${field} after allocation':
        return [name.replace('${field}', field) for field in ('SDP', 'stream ID')]
    matrix = ' ${path}/${algorithm}'
    if name.endswith(matrix):
        return [name.removesuffix(matrix) + f' {transport}/{algorithm}'
                for transport in ('webtransport', 'wss-webrtc') for algorithm in ('EdDSA', 'ES256')]
    if '${path}' in name:
        return [name.replace('${path}', path) for path in ('webtransport', 'wss-webrtc')]
    return [name]


def regression_batches(manifest, register, groups):
    """Report each selected original once and combine exact filters by build target."""
    reviews = manifest['reviews']
    unknown = set(groups) - reviews.keys()
    require(not unknown, 'Unknown change groups ' + ', '.join(sorted(unknown)))
    selected = {tuple(ref) for g in groups for ref in reviews[g]['checks']}
    tests = references(register)
    batches = defaultdict(dict)
    for run in manifest['runs'].values():
        for key in run['cases']:
            path, case = tests[key]
            if (path, case) not in selected:
                continue
            name, cargo = test_identity(run, key, (path, case))
            if cargo:
                crate = PurePosixPath(path).parts[1]
                target = '--lib' if cargo[0].startswith('unittests ') else cargo[1]
                batches[('cargo', crate)][key] = (target, name)
            elif run['runner'] == 'node':
                batches[('node', path)][key] = node_names(case)
            else:
                batches[('unittest', 'sdk/tests')][key] = run['modules'][key] + '.' + case
    require(sum(map(len, batches.values())) == len(selected), 'Missing or duplicate regression')
    for (runner, area), cases in sorted(batches.items()):
        if runner == 'cargo':
            args = ['cargo', 'test', '--locked', '--offline', '--no-fail-fast', '-p', area]
            if area in {'connect-durable', 'connect-store', 'connect-service', 'connect-server'}:
                # The interrupted End rehearsal is compiled out without
                # the named local fault point. An exact filter alone runs zero.
                features = ['test-support']
                if area == 'connect-server' and any(
                    tests[key][0] == 'crates/connect-server/tests/behaviour/session_end/interrupted.rs'
                    and tests[key][1] == 'a_guest_withdrawn_before_a_recovered_end_cannot_read_it'
                    for key in cases
                ):
                    features.append('fault-injection')
                args.extend(['--features', ','.join(features)])
            for target in sorted({target for target, _ in cases.values()}):
                args.extend(['--lib'] if target == '--lib' else ['--test', target])
            args.extend(['--', '--exact', '--test-threads=1', '--show-output'])
            args.extend(sorted({name for _, name in cases.values()}))
        elif runner == 'node':
            pattern = '|'.join(re.escape(name) for names in cases.values() for name in names)
            args = ['node', '--test', '--test-reporter=spec', '--test-name-pattern=^(?:' + pattern + ')$', area]
        else:
            args = ['env', 'PYTHONPATH=sdk/python:sdk/tests', 'python3', '-B', '-m', 'unittest', '-v',
                    *sorted(cases.values())]
        yield sorted(cases), join(args)


def log_result(run, key, ref, log):
    """Match the actual runner identity. A summary or a namesake cannot qualify a case."""
    runner = run['runner']
    name, cargo = test_identity(run, key, ref)
    if runner == 'cargo':
        header, target = cargo
        # A cargo invocation can include multiple integration binaries.
        blocks = re.split(r'^[ \t]*Running +', log, flags=re.M)[1:]
        prefix = re.compile(re.escape(header) + r' \((?:[^\n]*/)?' + re.escape(target) + r'-[a-f0-9]+\)\s')
        pattern = re.compile(r'^test ' + re.escape(name) + r' \.\.\. (ok|FAILED|ignored)\b', re.M)
        hits = []
        start = re.compile(r'^test ' + re.escape(name) + r' \.\.\. *\n(?=running 1 test\n)', re.M)
        for block in blocks:
            if not prefix.match(block):
                continue
            # The paused audio observer writes one JSON snapshot directly to
            # stderr during drop. Accept a split verdict only when libtest's
            # named --show-output list independently confirms that same case.
            if target == 'gate6_canonical_runtime' and 'G6_PAUSED_AUDIO_DIAGNOSTIC ' in block:
                marker = 'test ' + name + ' ... G6_PAUSED_AUDIO_DIAGNOSTIC '
                if marker in block:
                    parts = re.findall(r'^' + re.escape(marker) +
                                       r'([^\n]+)\n(ok|FAILED)\n(?=test |\n|\Z)', block, re.M)
                    launches = re.findall(r'^test ' + re.escape(name) + r' \.\.\.', block, re.M)
                    if len(parts) != 1 or block.count(marker) != 1 or len(launches) != 1:
                        return 'Unrun'
                    raw, status = parts[0]
                    try:
                        snapshot = json.loads(raw)
                    except ValueError:
                        return 'Unrun'
                    if not isinstance(snapshot, dict) or not isinstance(snapshot.get('armed'), bool):
                        return 'Unrun'
                    lists = re.findall(r'^(successes|failures):\n((?:    [^\n]+\n)+)', block, re.M)
                    matches = [label for label, names in lists for entry in names.splitlines()
                               if entry == '    ' + name]
                    if matches != ['successes' if status == 'ok' else 'failures']:
                        return 'Unrun'
                    hits.append(status)
                    continue
            split = list(start.finditer(block))
            if not split:
                hits.extend(pattern.findall(block))
                continue
            # A crash fixture launches this exact test in an installation
            # subprocess. Its output can split the parent's result line. A
            # child verdict or the target total cannot stand in for the parent.
            if len(split) != 1 or pattern.search(block):
                return 'Unrun'
            # A child launched with --nocapture prints its qualified name
            # before initialization. Only that same child may interleave
            # telemetry before it is killed at the interruption point.
            child = re.match(r'running 1 test\n(?:test ' + re.escape(name) +
                             r' \.\.\. )?Initialized local installation: [^\n]+\n',
                             block[split[0].end():])
            if not child:
                return 'Unrun'
            rest = block[split[0].end() + child.end():]
            lines = re.split(r'^(?:test |running \d+ tests?$|successes:|failures:|---- )',
                             rest, maxsplit=1, flags=re.M)[0].rstrip().splitlines()
            if not lines or lines[-1] not in ('ok', 'FAILED'):
                return 'Unrun'
            if any(line in ('ok', 'FAILED', 'ignored') or
                   line.startswith('Initialized local installation:') for line in lines[:-1]):
                return 'Unrun'
            status = lines[-1]
            # A failed installation child can print its own libtest summary
            # before the parent reports FAILED. Discard only the qualified
            # child's duplicate list. Require both failure lines and retain
            # the independent parent list check below. Never promote a pass.
            if status == 'FAILED':
                child_failure = re.compile(
                    r'^FAILED\n\nfailures:\n\nfailures:\n    ' + re.escape(name) +
                    r'\n\ntest result: FAILED\. 0 passed; 1 failed; [^\n]*\n\n(?=FAILED\n)', re.M)
                block = child_failure.sub('', block, count=1)
            # Require libtest --show-output to corroborate the *same* named
            # case in exactly one matching parent list. Reject ambiguity.
            lists = re.findall(r'^(successes|failures):\n((?:    [^\n]+\n)+)', block, re.M)
            matches = [label for label, names in lists for entry in names.splitlines()
                       if entry == '    ' + name]
            if matches != ['successes' if status == 'ok' else 'failures']:
                return 'Unrun'
            hits.append(status)
    elif runner == 'node':
        hits = []
        names = node_names(name)
        for variant in names:
            found = re.findall(r'^([✔✖]) ' + re.escape(variant) + r' \(', log, re.M)
            if len(found) != 1:
                return 'Unrun'
            hits.append('ok' if found[0] == '✔' else 'FAILED')
    else:
        hits = re.findall(r'^' + re.escape(name) + r' \.\.\. (ok|FAIL|ERROR)\b', log, re.M)
    if not hits or 'ignored' in hits or (runner != 'node' and len(hits) != 1):
        return 'Unrun'
    return 'Passed' if all(hit == 'ok' for hit in hits) else 'Failed'


def verify_log(run, register, data):
    require(hashlib.sha256(data).hexdigest() == run['log_sha256'], 'Wrong test log')
    log = data.decode('utf-8', errors='strict')
    tests = references(register)
    for key, status in run['cases'].items():
        require(status == log_result(run, key, tests[key], log), f'Log mismatch for {key}')
