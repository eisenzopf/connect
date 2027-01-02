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
PHONE_AFTER = 'cc47808b92171859b3d91e58866b1efe2ef1baa84109ecf9b66424e7cba39bf9'


def phone_tests(source):
    if sha(source) == PHONE_AFTER:
        source = source[:source.index(b'\n/// SDK-014 / ORCH-SESSION-UPDATE/leave.')]
        # Without the later test about a third voice, and with the one end that
        # a stopped transfer had then, the section must be the recorded one.
        start = source.index(b'\n/// The person who stays had chosen the third person as well.')
        source = source[:start] + source[source.index(b'\n}\n', start) + 3:]
        start = source.index(b'    // A stop cancels the ringing phone. With the proof')
        source = (source[:start] + b'    assert_eq!(state_of(&closed), "unknown");\n'
                  + source[source.index(b'    );\n', start) + 7:])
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
                change='3caa03382, 89b4ecb3f, 8680b6a8, 955b5b03, b646ed10, two later test files', qualification='Historical only')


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
MOVED_AFTER = '212d10a19b0ccb76af531fd0e2076bac3291c140aaec5e2edf24048be17b470e'


def moved_tests(source):
    # Compare all eleven T2 bodies byte for byte. The tone wait and the
    # combined ignored consultation/return case outside them changed. Later
    # cases, about who may hear the moved phone, stand between them.
    require(sha(source) in {MOVED_BEFORE, MOVED_AFTER}, 'Review changed moved-phone tests')
    section = (source[source.index(b'/// The same tone'):source.index(b'/// The other person can also consult')]
               + source[source.index(b'/// Core has already moved'):])
    later = section.index(b'/// The person who stays may have chosen')
    section = section[:later] + section[section.index(b'/// Beside a phone that somebody moved to'):]
    if sha(source) == MOVED_AFTER:
        # The consultation helper returns more than it did, and a phone can be
        # set up by the caller of the fixture. Undo exactly these two edits.
        for now, then in ((b'''    let opened = consult(&host, &mut call, &mut person, OLD, "consult-native").await;
    assert_eq!(opened.map(drop), Ok(()));
''', b'''    assert_eq!(
        consult(&host, &mut call, &mut person, OLD, "consult-native").await,
        Ok(())
    );
'''), (b'''        Self::to(host, route).await
    }
    async fn to(mut host: Host, route: PhoneRoute) -> Self {
''', b'')):
            require(section.count(now) == 1, 'Changed moved-phone edit')
            section = section.replace(now, then)
    require(sha(section) == 'c0e259123e0eb57c5de02c11fe831621e30b44f47af36be547f47c525874f4db',
            'Changed moved-phone test section')
    return section


# Files that changed after their recorded run. Every recorded test is bound by
# the digest of its own text, with attributes and comments: first as it ran,
# then as it is now where that differs. A changed test keeps its old result as
# history only. Helpers outside the tests are described in the note.
KEPT = {
    'crates/connect-session-runtime/src/membership/lifecycle/staging/tests.rs': dict(
        program='connect_session_runtime', run='R', change='8daab8b5, c4376997, 01f9362d',
        before='bbf61a76f1ad47eb4e6ea046ec6a9ebb8efe3edf28846ef7c9d0610fb99f76b6',
        after='efb9bd17cafbf767d2c73b7bd947a71eba8329b00d1bb3efc5ffe2711ac3b065',
        note='Later tests were added.',
        tests={
            'equal_public_ids_different_issuers_and_exact_replies_survive_reinvitation':
                ('73efa6ea5cd2625f4e01ffb5f5fc7f05fe2fdf76955dba2f0206d7b01d6a24d8',
                 None),
        }),
    'crates/connect-session-runtime/src/membership/lifecycle/tests.rs': dict(
        program='connect_session_runtime', run='R', change='2cd9fa0b',
        before='1bd18a1c960ffbb60e7f62bd82cb24cc895fd5eaad98d269c06b7e3168b014d6',
        after='efba29c7bea90ea711dad9f518214d382861639f8c528f5d80b12c79d051ef68',
        note='Later tests were added.',
        tests={
            'leave_fences_the_leaver_in_the_same_turn_and_spares_others':
                ('79de054051cd75c44e5a7a8f2e19f19e7bbc217197a9e236a25785bd8e04bb7f',
                 None),
            'leave_for_someone_else_needs_a_manager':
                ('5a78d8745498e399bb75727f635aa20343c64595548d03b32a9524af43c66eee',
                 None),
            'revocation_during_a_cut_in_flight_fences_the_sender_now':
                ('c738aef011dc2e6a985b834b2c43d37b85364899e77360d137ccf64b89e363bf',
                 None),
        }),
    'crates/connect-service/src/canonical_native/running.rs': dict(
        program='connect_service', run='L', change='f3e5e3a9',
        before='571e843c2a8de2f0888cefb177d94fd9a0b4635f00c8348129e64d769cf787d1',
        after='981a3295fd182cf52acc77686100e2288190149c437f9145098e483e72ddb569',
        note='The command that ends a connection waits for its save. That is outside the test.',
        tests={
            'no_offer_room_is_distinct_from_contention_and_authority_loss':
                ('8caf1136e43068428d664a36f1df281a712e28b6074fa7fb09af0468349d0bd9',
                 None),
        }),
    'crates/connect-service/src/canonical_consultation/live.rs': dict(
        program='connect_service', run='L3', change='601733c8, b8c48718',
        before='77f373fd47a12579273822813a863c9b4c98b4d4024709a1ad24558bc89c54da',
        after='509ac4e1ebaa8b574d72b5f1235e578fa99fb9c9ff32b518776c433e2ad01c1a',
        note='The product code can name a moved telephone. That is outside the tests.',
        tests={
            'a_refused_return_settles_here_but_a_fenced_publication_has_one_physical_owner':
                ('125590dc37b37b2f2bc06cd70473bc755248783c1e846523e1d1359c14e34f8a',
                 None),
            'leaving_before_answer_settles_the_withdrawn_original_once':
                ('56532edc2e91abdc74d7ac91d7867eada35c0b197a8bd4c55b9c2330fb575448',
                 None),
        }),
    'crates/connect-service/src/session_runtime/membership_journal/tests/conversation_close.rs': dict(
        program='connect_service', run='C', change='79f61f00, 01f9362d',
        before='bbbc5896b765e03e792a7745ea850ecc01f00d44f102db4e7a433938dae7aa1b',
        after='8add3372ae661c0ecb1e1918b7869b8f764e8be539784793f2d0538f258a01d8',
        note='A later test was added. One fixture names the new empty field place.',
        tests={
            'empty_close_persists_its_exact_scope_reason_and_audience_in_one_append':
                ('1052fca14b629ebc1db942488b25632e2edf347ba5b0d3c56379c66b6de944b6',
                 None),
            'close_roster_never_delivers_to_a_withdrawn_member':
                ('ad281c91f1d8b0f7422bc6327a37fe5ad710037222e517283eff818173185a8a',
                 None),
            'a_close_waits_for_a_held_receipt_writer_and_its_deadline_records_nothing':
                ('cf90009f500ffde80d4d9cd76f4002004bb75c5b6a052c14f4556c720a51e6a9',
                 None),
            'close_archive_rejects_a_changed_roster_and_another_installation':
                ('dbb9f369baad2314cba6f8a3587ebf853c4dcb46699c805a71d0eee8b2a425be',
                 None),
            'close_driver_joins_only_live_children_then_replays_the_same_terminal':
                ('6220e13dfcd4d636dc7c23d5dda6456d83bbb0282184447f9b8e06a2402077df',
                 None),
            'close_losing_its_pin_after_admission_keeps_the_child_and_original_pending':
                ('6992c20b7a2d442eff71e10e140054aa6e3df8433dd26355bb6fab8b15e44483',
                 None),
            'close_rejected_before_commit_never_strands_an_empty_or_owned_room':
                ('21403943651a9166a53ac01b3e267b9572e2d5977f80928e69c4a05f019c0396',
                 None),
            'close_stale_directory_preflight_keeps_the_owner_open':
                ('959dfbac68093cbd6eb0ceb6015f6117e6014695151a8cf0b8729b7d592713c9',
                 None),
            'dropping_a_close_waiter_cannot_abandon_the_queued_admission':
                ('f466474de81d6be1407c76a4213a5586070a96f9fa230ace1a46ec12f0bcdc03',
                 None),
            'joined_child_retries_only_the_receipt_after_precommit_denial':
                ('21100022fd37a4adc088258c3c231fb4e82e374c31cf4bbaaf95bb28ea29d059',
                 None),
            'only_an_authorized_end_for_the_exact_joining_child_reaches_the_writer':
                ('2e9affda1ed976835d8b01449a69a173177eab348913f788ef3352ae4ff0cca1',
                 None),
            'unissued_child_needs_fresh_same_scope_authority_on_the_live_cut':
                ('dd69817cb810a5dbbe6392d0daf24ee3eaafd03a0b5240bc713e8573dd28aa7c',
                 None),
            'validator_a_pin_lost_at_any_check_never_strands_the_close':
                ('de6b37954eace403763ef4b42ce44f17bc14988ff86f21a897e23cb97bf8b4ca',
                 'e9ca7fdca2a38aec3eb75733640b7c93bb413bc37d062e3f30ccdded0933045f'),
        }),
    'crates/connect-service/src/session_runtime/membership_journal/tests/conversation_close/align004.rs': dict(
        program='connect_service', run='C', change='c4376997, 79f61f00, 01f9362d',
        before='1fc4fbfc6cde8fd5146bf4bc5d4d0f34d1fcbe1cfc61f098f14588b4845a7dc7',
        after='d2886d145aa11e86b287ff5fdf1a02ba09fdc9daf78839a87a783418521a9435',
        note='A later test was added. Fixtures name the new empty fields place, follows, silences and intervals.',
        tests={
            'align004_close_interrupted_after_issue_completes_once_across_two_restarts':
                ('0ce3f57b9136f81138c9cee19d5c1143560e0186aaf0905586d5342cdfcba215',
                 None),
            'align004_committed_child_joins_from_the_journal':
                ('c67d99ca3e1b520b29e6b6c2045ef9985a0bc2433eb8c7148a7ddfa219ef256e',
                 '4dbc9e9ea4452e4692fea6977b94584af6f0a745436bf114f545a8bcd54edb6d'),
            'align004_late_release_settles_once_only_after_release':
                ('1e1fccc470a2c610a3a53edc02355b4ef5c9f7b64531db455ed5828a467d1709',
                 None),
            'align004_one_close_final_commit_fault_parks_then_finishes_once':
                ('b4e6169b6870b1a6e0a72d1dda3e84e667ef0ed0a88fea0e49da8f2ff7d93ec7',
                 None),
            'align004_one_settlement_commit_fault_parks_then_finishes_once':
                ('50a2efac2800ad616f30f37d129f6e3b48540be9241847cb08e23aa4f72c018a',
                 None),
            'align004_resumed_child_in_a_new_or_missing_slot_stays_parked':
                ('71182095ed4e07c6100673819b7d9046e8378416612d68f54e2f16e366e3c754',
                 None),
            'align004_resumed_child_that_awaits_no_commit_fails_closed':
                ('bb9409abe49f85bbec48d04a05079f195193042cf81de2cf5bd920592b4d6a7b',
                 None),
            'align004_slot_evicted_before_resolve_parks_then_adopts_the_same_session':
                ('53c74d9439805681ac9d69dba5a83691ca2b9cb2e499d8c8005c0f2310572633',
                 None),
        }),
    'crates/connect-service/src/session_runtime/replace/decisions/tests.rs': dict(
        program='connect_service', run='L', change='ab8cdfca, 15fd8ac1',
        before='79fb7372c8478054c20eac0ed344d2f66de945a353a55e3808175fbc722f1d24',
        after='2a5400c6589e96040596667d410039bbed913c0e2e99736a00cd898b8612cf90',
        note='A later test was added. The busy cancel now waits for the lock and looks at the target again.',
        tests={
            'private_decision_is_one_insert_after_one_held_check_and_restores_the_same_evidence':
                ('34dbbe874aea1fd6c2ef08b81c440f7725906bf1cd19618d210bcd27c72db47e',
                 None),
            'a_racing_cancel_cannot_disclose_pending_or_settled_foreign_scope':
                ('6cf11df417dc6f3a19005d7d1e8d794e3e033b21c0e15125cdf8a335f2ea2d0c',
                 None),
            'busy_cancel_rolls_back_then_retries_once_and_denies_crossed_replay':
                ('65658adabf344410d2b58591bf79bb352459ffe11aced3446a2a5ed253997d78',
                 'abc9adacaea72cb21b808a129ca1783989043fa95aaaa0529dd6aa6c4cff8032'),
            'reject_crossed_decision_identity_phase_delivery_and_duplicate':
                ('dae7d525a9ec794f3cbf1b56cf7f04156789ef152006010699f93dc3e660f74e',
                 None),
        }),
    'crates/connect-server/tests/behaviour/telephone_two_receivers.rs': dict(
        program='behaviour_telephone', run='T2', change='e081971f',
        before='d180abed4cbca76c5f55d30bba1e92f4d93b2d79056b6d1ce6047768f112e923',
        after='3df71c68adc2cbcc7565705762174d9650e648062a751c4288faea51d449e080',
        note='A later test was added.',
        tests={
            'a_tone_cancelled_while_its_writes_wait_goes_to_nobody':
                ('2a42ff0a9f2b732fa2ea7948ca4348921d3b6bbcba2955fc5337f10f327c4c94',
                 None),
            'a_device_and_a_phone_each_get_every_tone_once':
                ('8164cc2269465caad95dcf940aecef8bf0f38814aa9b53b0807502a756108a13',
                 None),
            'a_sender_revoked_after_preparation_sends_no_tone':
                ('769ffd348ebd1864cf983c31859406afbfc3a5d0e64d39d99f6b3a3e6993a603',
                 None),
            'a_device_and_a_phone_each_get_one_tone_when_the_call_record_was_busy':
                ('8bdbc86a0e1a47cfd364b6fe338c0f1ab27a2b89d770fe0585efd6342c5ccb6b',
                 None),
            'a_call_record_that_stays_busy_ends_both_tones_as_not_started':
                ('0b06c2418c91f7920c887f3284be7410576d0fd2316eb4698fb80fb5e6adda56',
                 None),
            'a_recipient_removed_while_the_write_waits_gets_no_tone':
                ('fd721d8be4ecc82b8b1116feeb723d848a4ea4cfbdcafc2e4fdc26d843f20f91',
                 None),
            'a_phone_that_hangs_up_while_its_write_waits_gets_no_tone':
                ('a43f9110bd8e7e9fd1b7f4d5965f45fbaa1ab210680b29a18cda615080533bf2',
                 None),
            'each_lock_of_the_sender_can_be_busy_before_the_first_write':
                ('2ad7ad6607c2b29b80aa3604b50a8447b95f687ceba1f656fb0b087c5160cbe9',
                 None),
            'each_lock_of_the_sender_can_be_busy_while_both_deliveries_prepare':
                ('42fb99ae91a6e9fb15773e49331860262326d6381150e106b73ffc1976ef7ee1',
                 None),
        }),
    'crates/connect-server/tests/behaviour/telephone_moved_recovery.rs': dict(
        program='behaviour_telephone', run='T2', change='274114ea',
        before='2cc6d512c5a84762b453afbed9ba0e0d4e8d3d65f86237ef001a181b75eeb744',
        after='5fd2f730bf4f805ea6bba1f1c3b6ba1b44f6e87422fa61d451ab5633f4b48378',
        note='The rollback test counts the saved facts where it read them in full before.',
        tests={
            'reserved_phone_and_confirmed_device_replay_after_restart_without_a_second_send':
                ('d0e5e8204b70066c5672d55a5c6718d63d3ce295a27c2afbd77408a66ce7853c',
                 None),
            'rolled_back_phone_attempt_retries_only_the_original_frame_before_io':
                ('e4ed4527b5fd2cd2aab9ac905e9beb7ca5e586342edb1ea166a511700987de5c',
                 'fea9451c895ebd5345cbb964ef972a2c928b5b67b77a9fe9c2dc3c8e556a5062'),
        }),
    'crates/connect-service/src/session_runtime/membership_journal/delivery/lifecycle/reconcile.rs': dict(
        program='connect_service', run='L', change='6f997725, 2cd9fa0b',
        before='5d5e6d943414ec3cb47fd9a6363a6536680d919b03f4eb20b993fd8350e791b2',
        after='732b3618b08da46a44964861859c260a80c7b813a99bffded85c7ad2444b80d8',
        note='The product code waits for the membership directory of a committed change. That is outside the tests.',
        tests={
            'a_grace_fence_wakes_delivery_before_join_and_duplicate_fences_stay_quiet':
                ('b5a42bdb326893e52fc20ebd71b6364b9535e50a62c5ebd802b7744670508f1e',
                 None),
            'loss_waits_for_validated_grace_expiry_and_a_reconnect_keeps_the_appearance':
                ('7df0877f887771b37b5f850a9db6ebe99e83edfbbeb1e19ce5a794b1b476e5ae',
                 None),
        }),
    'crates/connect-server/tests/runtime_offer_cost.rs': dict(
        program='runtime_offer_cost', run='LIVE', change='0bcaaeca',
        before='e2e8202531235a27102a0b98d0fd97edaa1857ebab1380330e482f7bba2f7af4',
        after='fffaeca3b8cc49eb60f7c57e0fb74058cdf64b471469d150b256cd45e28d301f',
        note='The last check allows the reads of the live listener itself. The recorded run had none.',
        tests={
            'signed_offer_counts_durable_and_store_work_through_retirement':
                ('20a8e4bc722148f52af383160731d7d62e7e79452504da4299670da371730e4a',
                 '942e62ea6f28bffe3da4c7f82158ec57fcb33e172334b87ab5edd31e3b4b3df8'),
        }),
    'crates/connect-server/tests/runtime_replace_cost.rs': dict(
        program='runtime_replace_cost', run='LIVE', change='old device may end before the result is saved',
        before='79fe1c322244d0f6c7e68e3caa43fe976cab4bf843aad15cecab9327d0f8b7a4',
        after='f57b54fab6795cab576829469297cf4471346cf8987649b925e8d587bf347434',
        note='The check of the saved move allows the end of the old device before its result. A later test was added.',
        tests={
            'signed_device_move_counts_store_and_durable_statements_through_terminal_reply':
                ('58436d72b9dd92556ef182d3069a7e458b6b4b836a4035366bab95d886890b63',
                 None),
            'signed_device_move_late_readiness_after_cancel_retains_the_incumbent_duplex_route':
                ('a1cf09ebddc8bef67311c99d4d36c81cb4f5437a703cd9f5d21d907943601507',
                 None),
            'reserved_move_rejects_an_unrelated_or_unaddressed_checkpoint':
                ('946dc8ff2dfcf67ddf3bda90646637a68f228b4f8ac3652ecd8b07bc32ac2f14',
                 None),
        }),
    'crates/connect-store/src/connection_control/tests/native_wire/webrtc_ice.rs': dict(
        program='connect_store', run='A', change='network restart without a known end',
        before='9d84035d75c0f2ee2dc87bf2f8f57a1a4faa47765c4d36e3485bdbe3c2ed8725',
        after='139cc1acc04a5b92f5dcf3b7eaeea66b556346e27dea89d6b2e553b15b6e9b69',
        note='Later tests in another file use one fixture. That is outside the tests.',
        tests={
            'captured_original_receipts_advance_only_ice_and_old_replay_cannot_reset_a_new_generation':
                ('fe1d4f9dd331aa528aecda7cec5ec88f2762e163a9797e2103279d3bf6061ce6',
                 None),
            'stale_counter_and_changed_media_refuse_without_leaving_new_operation_or_effect_rows':
                ('aa48d28d3d4c535ae10b5e0b5e6b07de4acf5d64fc94c38eae6152bad09782c0',
                 None),
            'a_restored_runtime_recovers_original_unknown_metadata_without_a_new_attempt':
                ('1a0f2c0dcb7394e6964f8a4b3da0bc7fa9d55a3b91d7c40f1cc67758042a4dad',
                 None),
            'a_retained_answer_cannot_be_reclassified_as_no_effect':
                ('1087a2c4fd36ff81f8f2146d4a81ff9eb53c533931c46f2b1a7f59df34d8f4a9',
                 None),
            'an_uncertain_original_keeps_its_answer_and_cannot_be_begun_again':
                ('a8b187215e7ce4261593be01fcbdac357625dd2a3fed5b2e4b07d3a068345f34',
                 None),
            'answer_is_private_original_replay_metadata_and_does_not_complete_a_generation':
                ('41e75c5c49f29a33e761762d19d92ad465476f63150c25e4941d375b99b8db69',
                 None),
            'backup_digest_covers_private_original_negotiation_bytes':
                ('7abc64ea31ed69579f6b7fc65e68b88284e04feb5965f59f164b77896dd17709',
                 None),
            'cancellation_of_a_started_restart_fences_io_and_late_confirmation_uses_only_that_attempt':
                ('42b3c03ea8af13e0c1ff04398155add0882ed32cf3049c36709e793828d6e01e',
                 None),
            'competing_or_changed_original_intent_cannot_allocate_another_attempt':
                ('737c5bb7416c27ead346a615c7823d5a93430eeebe5d9595e460f7d9d2812147',
                 None),
            'continuation_cannot_cross_original_effects_or_installation_runtimes':
                ('7ddea2934bd3de5fc5e9024f75d684b2713efcacce6587b170f812148fc5206c',
                 None),
            'continuation_denies_membership_withdrawal_and_an_unknown_attempt':
                ('998f4b8c5db2c2a1a5250813e87ec57e59e57adfb6495bbd1257afbee6907453',
                 None),
            'continuation_reacquires_only_the_original_attempt_and_retains_no_authority_reader':
                ('710d6de1cb72ba7bc064cfdc80f429612352ef5a1c6064c3b413ce0d6099698d',
                 None),
            'current_membership_withdrawal_waits_for_the_reader_then_refuses_the_retained_answer':
                ('9cb478c33e53d1d79a3d7b0de953d3179b956877bc29cd6ed25bc75a51552c24',
                 None),
            'declined_header_candidate_requires_same_original_answer_before_any_receipt':
                ('2916d8ee285c9b6f7cb966755497b9c1cfbf1e5b3c43f55105b57d3f0c62ca60',
                 None),
            'removing_negotiated_header_fails_original_candidate_without_saving_answer_or_advancing_counter':
                ('9ced73e10b1fb54ad7cdded782c2e74346d198c3148e513618e785d1f15b2a40',
                 None),
            'sql_cannot_replace_original_sdp_or_claim_an_unconfirmed_generation':
                ('62751a2717c52688a33ab5db3adeb7b60cda2ce4bf80762da6551135dc82728d',
                 None),
        }),
}


def test_text(source, name):
    starts = list(re.finditer(rb'(?m)^([ \t]*)(?:async )?fn ' + re.escape(name.encode()) + rb'\(', source))
    require(len(starts) == 1, 'Missing or repeated test ' + name)
    start, indent = starts[0].start(), starts[0][1]
    end = source.index(b'\n' + indent + b'}\n', start) + len(indent) + 3
    above = source[:start].splitlines(keepends=True)
    while above and re.match(rb'\s*(?:#\[|//)', above[-1]):
        start -= len(above.pop())
    return source[start:end]


def kept_review(item, source):
    kept, name = KEPT[item['path']], item['selector'].split('::')[-1]
    require((item['program'], item['run'], item['sha256']) == (kept['program'], kept['run'], kept['before'])
            and sha(source) == kept['after'] and name in kept['tests'], 'Review binding of ' + item['path'])
    ran, now = kept['tests'][name]
    require(now != ran and sha(test_text(source, name)) == (now or ran), 'Changed recorded test ' + name)
    drift = dict(current_source_sha256=kept['after'], test_sha256=ran, change=kept['change'],
                 note=kept['note'], qualification='Historical only')
    if now:
        drift['current_test_sha256'] = now
    return drift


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
            if item['path'] in KEPT:
                drift = kept_review(item, source)
            if item['path'] == MOVED:
                require((program, run, item['sha256']) == ('behaviour_telephone', 'T2', MOVED_BEFORE)
                        and sha(source) == MOVED_AFTER, 'Review moved-phone binding')
                section = moved_tests(source)
                require(section.count(b'async fn ' + name.split('::')[-1].encode() + b'(') == 1,
                        'Changed moved-phone selector')
                drift = dict(current_source_sha256=MOVED_AFTER, section_sha256=sha(section),
                             change='f5ff103d7, b1ca63afe, 1fe6d5b7, 64994888, f4d2b94c, b8c48718, 2ac05a05', qualification='Historical only')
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
