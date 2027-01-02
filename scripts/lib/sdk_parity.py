"""What every SDK surface has to show for G6-070, and which test shows it.

A cell of the table names tests that drive an installed package against an
actual server, a Gap with its reason, or an exclusion that the design made. A package's own unit tests never fill
a cell. `problems` checks the table against the frozen contract and the sources
without running anything; scripts/check-gate-6-sdks.py runs it.
"""
from dataclasses import dataclass, field
import json
from pathlib import Path
import re

import sdk_http_functions as http_functions

SURFACES = ('rust', 'node', 'python', 'browser-webtransport', 'browser-wss')
TS, PY, RUST = 'typescript', 'python', 'rust'
LANGUAGE = {'rust': RUST, 'node': TS, 'python': PY, 'browser-webtransport': TS, 'browser-wss': TS}
SUPPORT = 'crates/connect-server/tests/support/'
PAGES = 'crates/connect-server/tests/fixtures/gate6-enrollment-browser/'
CONSULTATION = SUPPORT + 'canonical_native_connections/consultation/'


@dataclass(frozen=True)
class Test:
    """One lane: its test functions, what they drive, and their environment."""
    binary: str
    functions: tuple
    drives: tuple
    environment: dict = field(default_factory=dict)
    seconds: int = 90


@dataclass(frozen=True)
class Gap:
    """Nothing shows this yet. The table stays unresolved."""
    reason: str


@dataclass(frozen=True)
class Excluded:
    """The design does not give this to the surface; the reason says where."""
    reason: str


@dataclass(frozen=True)
class Unsupported:
    """The package does not do this. The lanes show that it says so clearly
    before anything is sent, so a caller never takes it for working."""
    lanes: str
    reason: str


def both(name):
    return tuple(name.replace('ALG', algorithm) for algorithm in ('eddsa', 'es256'))


RUNTIME, ENROLLMENT, WEBTRANSPORT = 'gate6_canonical_runtime', 'gate6_enrollment', 'gate6_canonical_webtransport'
HANDLES = SUPPORT + 'sdk_handles.rs'


def handles(module, *functions, seconds=90):
    return Test(RUNTIME, functions, (SUPPORT + f'sdk_handles/{module}.rs' if module else HANDLES,), seconds=seconds)


def scene(function, variable, value, *drives):
    return Test(RUNTIME, (function,) if isinstance(function, str) else function, drives, {variable: value}, 180)


AUDIO = 'consultation_and_return_preserve_actual_private_and_restored_audio'
ENDED = 'consultation_return_after_remote_eof_cannot_claim_a_continuing_call'
PAGE = 'sdk/tests/browser_server_page.mjs'


def browser(transport):
    return {
        f'consult-{transport}': scene((f'installed_browser_{AUDIO}', f'installed_browser_{ENDED}'),
                                      'CONNECT_GATE6_BROWSER_CONSULT', transport, PAGE),
        f'movements-{transport}': scene(both('installed_browser_ALG_session_handoff_observe') + both('installed_browser_ALG_move_speaker'),
                                        'CONNECT_GATE6_BROWSER_MOVEMENTS', transport, PAGE),
    }


def page(function, source, seconds=180):
    return Test(ENROLLMENT, (function,), (PAGES + source,), {'CONNECT_GATE6_ENROLLMENT_ARTIFACTS': '{artifacts}'}, seconds)


TESTS = {
    # Rust
    'rust-room': handles('', 'public_sdk_conversation_private_send_recovery_and_owned_shutdown'),
    'rust-members': handles('', 'public_sdk_participant_mutations_preserve_revision_epoch_and_receipt_scope'),
    'rust-sessions': handles('', 'public_sdk_session_controls_use_topology_revision_and_current_scoped_results'),
    'rust-offers': handles('', 'public_sdk_native_multistream_offers_share_peer_keep_status_recovery_and_own_only_local_parameters'),
    'rust-decisions': handles('', 'public_sdk_durable_decisions_keep_target_identity_and_require_real_evidence'),
    'rust-selections': handles('selections', 'public_sdk_selections_both_ends_decode_audio_video_and_preserve_route_only_recovery'),
    'rust-data': handles('data', 'public_sdk_both_ends_reliable_json_binary_data_keeps_decoded_audio_and_original_recovery'),
    'rust-invitations': handles('invitations', 'public_sdk_incoming_invitations_keep_original_metadata_and_decide_without_copied_callee_ids',
                                'public_sdk_stale_invitation_hint_grants_no_acceptance_after_cancel_or_membership_removal'),
    'rust-events': handles('events', 'public_sdk_live_events_preserve_original_facts_resume_cursor_and_isolate_current_authority',
                           'public_sdk_durable_event_cursor_survives_restart_without_reusing_the_old_live_lease'),
    'rust-raw': handles('raw', 'public_sdk_raw_original_intent_status_and_finite_journal_survive_restart',
                        'public_sdk_raw_current_membership_is_required_for_mutation_status_and_events'),
    'rust-administration': handles('administration', 'public_sdk_trusted_administration_covers_every_command_and_recovers_original_receipts_after_restart',
                                   'public_sdk_administration_requires_current_administrator_for_submission_status_and_replay'),
    'rust-consult': Test(RUNTIME, ('production_public_rust_sdk_consultation_return_retains_actual_private_and_restored_audio',
                                   'production_public_rust_sdk_consultation_return_after_remote_eof_reports_no_continuing_call'),
                         (CONSULTATION + 'sdk_controls.rs',), seconds=180),
    'rust-movements': Test(RUNTIME, ('production_public_rust_sdk_handoff_scopes_and_dispositions_keep_actual_remote_audio',
                                     'production_public_rust_sdk_device_movement_retains_generation_two_audio_and_recovers'),
                           (CONSULTATION + 'groups/sdk_movements.rs',), seconds=900),
    # Node
    'node-typed': Test(RUNTIME, ('installed_typed_node_sdk_recovers_typed_operations_and_current_authority',),
                       ('sdk/tests/node_sdk_server_consumer.mjs',), seconds=180),
    'node-administration': Test(RUNTIME, both('installed_node_ALG_administration_covers_all_commands_and_original_recovery')
                                + both('installed_node_ALG_administration_enforces_current_authority_and_original_recovery')
                                + both('installed_node_ALG_administration_recovers_held_committed_receipt_without_replay'),
                                ('sdk/tests/node_administrative_server_consumer.mjs',), {'CONNECT_GATE6_NODE_ADMIN': '1'}),
    'node-https': Test(RUNTIME, both('installed_node_ALG_https_agrees_with_native_and_enforces_current_authority'),
                       ('sdk/tests/node_https_server_consumer.mjs',)),
    'node-consult': Test(RUNTIME, (f'installed_node_{AUDIO}', f'installed_node_{ENDED}'),
                         ('sdk/tests/node_consultation_server_consumer.mjs',), seconds=180),
    'node-movements': scene(sum((both(f'installed_node_ALG_{case}') for case in (
        'session_handoff_observe', 'session_handoff_leave', 'conversation_handoff_observe', 'conversation_handoff_leave',
        'move_speaker', 'move_observer', 'move_revoked_endpoint', 'move_revoked_target_key', 'cancel_speaker',
        'cancel_observer', 'cancel_revoked_endpoint', 'move_recording_failure', 'move_candidate')), ()),
        'CONNECT_GATE6_NODE_MOVEMENTS', '1', 'sdk/tests/node_movement_server_consumer.mjs'),
    # Python
    'python-typed': Test(RUNTIME, both('installed_python_ALG_native_recovers_after_restart_and_enforces_current_authority'),
                         ('sdk/tests/python_native_server_consumer.py',), seconds=180),
    'python-administration': Test(RUNTIME, both('installed_python_ALG_administration_covers_all_commands_and_original_recovery')
                                  + both('installed_python_ALG_administration_enforces_current_authority_and_original_recovery')
                                  + both('installed_python_ALG_administration_recovers_held_committed_receipt_without_replay'),
                                  ('sdk/tests/python_administrative_server_consumer.py',), {'CONNECT_GATE6_PYTHON_ADMIN': '1'}),
    'python-consult': scene((f'installed_python_{AUDIO}', f'installed_python_{ENDED}'), 'CONNECT_GATE6_PYTHON_CONSULT', '1',
                            'sdk/tests/python_consultation_server_consumer.py'),
    'python-movements': scene(both('installed_python_ALG_session_handoff_observe') + both('installed_python_ALG_move_speaker'),
                              'CONNECT_GATE6_PYTHON_MOVEMENTS', '1', 'sdk/tests/python_movement_server_consumer.py'),
    # Browser. The pages below run once per transport inside one test.
    'browser-typed': page('installed_chrome_typed_sessions_invitations_and_operation_recovery', 'typed-browser.mjs'),
    'browser-decisions': page('installed_chrome_durable_decisions_recover_originals_on_wt_and_wss', 'decisions-browser.mjs'),
    'browser-revision6': page('installed_chrome_revision_6_methods_and_solo_admission_with_revoked_replay', 'revision6-browser.mjs'),
    'browser-handoff-audio': page('installed_chrome_prepared_handoff_switches_decoded_audio_on_wt_and_wss', 'handoff-browser.mjs'),
    'browser-enrollment': page('installed_chrome_public_browser_enrollment_restores_and_rotates_all_profiles', 'client.mjs'),
    'browser-media-webtransport': Test(WEBTRANSPORT, both('installed_chrome_production_sdk_negotiated_duplex_opus_vp8_and_reliable_data_ALG'),
                                       (SUPPORT + 'canonical_webtransport_browser.rs',), seconds=180),
    'browser-media-wss': Test(WEBTRANSPORT, ('canonical_chrome_signed_av_normal_trust_clean_eddsa',),
                              ('scripts/video/browser-qualify.mjs',), {'CONNECT_GATE6_CANONICAL_BROWSER_ARTIFACTS': '{artifacts}'}, 180),
    **browser('webtransport'), **browser('wss-webrtc'),
    # Every surface in one test
    'revision6': Test(RUNTIME, ('revision_6_methods_and_solo_admission_agree_across_rust_node_and_python_sdks',),
                      (SUPPORT + 'revision6_sdk_targets.rs', 'sdk/tests/revision6_server_probe.mjs', 'sdk/tests/revision6_server_probe.py'),
                      {'CONNECT_REVISION6_EVIDENCE': '{artifacts}'}, 180),
    'answered': Test(RUNTIME, tuple(f'{name}_sdk_prepares_audio_after_its_invitations_are_answered' for name in ('rust', 'node', 'python')),
                     (SUPPORT + 'answered_invitation_sdks.rs',)),
    'views': Test(RUNTIME, ('every_sdk_shows_a_participant_its_own_view_and_catches_up_after_a_cursor',),
                  (CONSULTATION + 'views.rs', 'sdk/tests/node_view_server_consumer.mjs', 'sdk/tests/python_view_server_consumer.py', PAGE), seconds=300),
    'refusals': Test(RUNTIME, ('every_sdk_refuses_an_unpinned_server_another_protocol_version_and_another_helper',),
                     (CONSULTATION + 'refusals.rs',), seconds=300),
    'custody': Test(RUNTIME, ('every_sdk_releases_a_lost_telephone_call_on_an_attestation_only',),
                    (CONSULTATION + 'groups/replacement/telephone/initial/crash/custody.rs', 'sdk/tests/node_custody_server_consumer.mjs',
                     'sdk/tests/python_custody_server_consumer.py', PAGE), seconds=600),
    # Control without an SDK
    'http': Test(RUNTIME, ('canonical_http_refuses_malformed_unsupported_spoofed_and_expired_requests_without_effects',
                           'canonical_http_cancelled_wait_replays_the_original_mutation_once',
                           'canonical_http_bad_json_authentication_order_and_storage_recovery_preserve_original_ids'),
                 (SUPPORT + 'canonical_http_cases.rs',)),
    'mcp': Test(RUNTIME, ('canonical_mcp_public_control_preserves_messages_session_ids_original_status_and_current_revocation',
                          'canonical_agent_export_retains_narrow_control_scope_and_current_revocation_without_parent_fallback'),
                (SUPPORT + 'canonical_mcp.rs',)),
    'cli': Test('gate6_canonical_bootstrap', ('default_installed_init_serve_enrolls_signed_clients_and_preserves_receipts_after_restart',
                                              'default_cli_refuses_old_configuration_old_alias_and_unmigrated_preset_before_effects'),
                ('crates/connect-server/tests/gate6_canonical_bootstrap.rs',)),
}


def row(rust, node, python, browser_page, wss=None):
    """One line of the table. The two browser columns share a test that covers
    both transports, unless they are given separately."""
    cells = (rust, node, python, browser_page, browser_page if wss is None else wss)
    return dict(zip(SURFACES, (cell if isinstance(cell, (Gap, Excluded, Unsupported)) else tuple(cell.split()) for cell in cells)))


TYPED = ('node-typed', 'python-typed', 'browser-typed')
CONSULT = row('rust-consult', 'node-consult', 'python-consult', 'consult-webtransport', 'consult-wss-webrtc')
MOVE = row('rust-movements', 'node-movements', 'python-movements', 'movements-webtransport', 'movements-wss-webrtc')
REVISION6 = row('revision6', 'revision6', 'revision6', 'browser-revision6')

METHODS = {
    'conversation.create': row('rust-room', *TYPED),
    'message.private': row('rust-room', *TYPED),
    'conversation.snapshot': row('rust-room', *TYPED),
    'participant.add': row('rust-members', *TYPED),
    'participant.update': row('rust-members', *TYPED),
    'participant.remove': row('rust-members', *TYPED),
    'session.invite': row('rust-sessions', *TYPED),
    'session.accept': row('rust-sessions', *TYPED),
    'session.reject': row('rust-sessions rust-invitations', *TYPED),
    'session.cancel': row('rust-sessions', *TYPED),
    'session.update': row('rust-sessions', *TYPED),
    'session.end': row('rust-sessions', *TYPED),
    'session.consult': CONSULT,
    'session.consult.return': CONSULT,
    'session.handoff': MOVE,
    'connection.offer': row('rust-offers', *TYPED),
    'connection.update': row('rust-offers', *TYPED),
    'connection.replace': MOVE,
    'connection.end': row('rust-offers', *TYPED),
    'stream.subscribe': row('rust-selections', *TYPED),
    'stream.unsubscribe': row('rust-selections', *TYPED),
    'operation.status': row('rust-room', *TYPED),
    'operation.cancel': row('rust-decisions', 'node-typed', 'python-typed', 'browser-decisions'),
    'operation.reconcile': row('custody', 'custody', 'custody', 'custody'),
    'events': row('rust-events', *TYPED),
    'conversation.close': REVISION6,
    'message.history': REVISION6,
    'message.read': REVISION6,
}
BEHAVIOUR = {
    'audio and video, decoded at both ends': row('rust-selections', 'node-typed', 'python-typed', 'browser-media-webtransport',
        'browser-media-wss'),
    'reliable data': row('rust-data', 'node-typed', 'python-typed', 'browser-media-webtransport',
        Unsupported('refusals', 'The browser package opens no WebRTC data channel')),
    'audio after answered invitations': row('answered', 'answered', 'answered',
        'browser-handoff-audio'),
    'a revoked credential ends reads, replays and events': row('rust-raw rust-events', 'node-typed', 'python-typed', 'browser-decisions'),
    'original receipts after a restart or a lost answer': row('rust-events rust-raw', 'node-typed', 'python-typed', 'browser-decisions'),
    'helper processes end with their client': row('rust-room', 'node-typed', 'python-typed', 'browser-typed'),
    'trusted administration': row('rust-administration', 'node-administration', 'python-administration',
        Excluded('Decision 016 keeps administrative clients in a trusted backend')),
    'only the pinned server is trusted': row('refusals', 'refusals', 'refusals', 'refusals browser-enrollment'),
    'another protocol or helper version is refused': row('refusals', 'refusals', 'refusals', 'refusals'),
    "one participant's own view": row('views', 'views', 'views', 'views'),
    'the whole Session view': row('views', 'views', 'views', 'views'),
    'finite catch-up after a cursor': row('views', 'views', 'views', 'views'),
    'capabilities are reported as they are': row('refusals', 'node-typed', 'python-typed', 'browser-decisions'),
    'a lost telephone call is released on an attestation only': row('custody', 'custody', 'custody', 'custody'),
}
CONTROL = {'http': ('http', 'node-https'), 'mcp': ('mcp',), 'cli': ('cli',)}

# How the program that a test drives spells each method.
CALLS = {
    'conversation.create': {TS: r'conversations\.create\(', PY: r'conversations\.create\(', RUST: r'\.create_conversation\('},
    'message.private': r'\.send\(',
    'conversation.snapshot': r'\.refresh\(',
    'participant.add': {TS: r'\.participants\.add\b', PY: r'participants\.add\(', RUST: r'\.add_participant\('},
    # Distinguish methods that share a name on different handles. The browser
    # driver passes bound Participant methods to its mutation helper.
    'participant.update': r'\b(?:member\s*\.update|first\.value\.update\.bind)\(',
    'participant.remove': r'\b(?:member\s*\.remove|first\.value\.remove\.bind)\(',
    'session.invite': {TS: r'sessions\.invite\(', PY: r'sessions\.invite\(', RUST: r'\.invite\('},
    'session.accept': r'\.accept\(',
    'session.reject': r'\.reject\b',
    'session.cancel': {TS: r'\.cancelInvitation\(', PY: r'\.cancel_invitation\b', RUST: r'\.cancel_invitation\('},
    'session.update': r'\b(?:solo|pending)\s*\.update\(',
    'session.end': r'\b(?:solo|pending)\s*\.end\(',
    'session.consult': r'\.consult\(',
    'session.consult.return': {TS: r'\.returnToRetained\(', PY: r'\.return_to_retained\(', RUST: r'\.return_to_retained\('},
    'session.handoff': r'\.handoff\(',
    'connection.offer': {TS: r'connections\.offer\(', PY: r'connections\.offer\(', RUST: r'\.offer_connection\('},
    'connection.update': r'\b(?:one|native|connection)\s*\.update\(',
    'connection.replace': {TS: r'\.replaceDevice\(', PY: r'\.replace_device\(', RUST: r'\.replace_device\('},
    'connection.end': r'\b(?:one|native|connection)\s*\.end\(',
    'stream.subscribe': r'\.subscribe\(',
    'stream.unsubscribe': r'\.unsubscribe\(',
    'operation.status': r'\.status\(',
    'operation.cancel': r'\.cancel\(',
    'operation.reconcile': r'\.reconcile\(',
    'events': r'\.events\(',
    'conversation.close': r'\.close\(',
    'message.history': r'\.history\(',
    'message.read': {TS: r'\.reportRead\(', PY: r'\.report_read\(', RUST: r'\.report_read\('},
}
SUFFIX = {'.mjs': TS, '.py': PY, '.rs': RUST}

# The SDK function of every HTTP endpoint (scripts/lib/sdk_http_functions.py,
# docs/developer/sdk-http-functions.md). One row for each function the packages
# did not have; each language has its own test program and one test for a group.
ROOT = Path(__file__).resolve().parents[2]
# Where the calls of a group are written: the Rust test code, the consumer of an installed
# package, the page of the browser. A `*` stands for every file of that folder.
HTTP_DRIVER = {'rust': (SUPPORT + 'sdk_application/{group}.rs', SUPPORT + 'sdk_application/wave3/*.rs'),
               'node': ('sdk/tests/node_application_server_consumer.mjs',),
               'python': ('sdk/tests/python_application_server_consumer.py',),
               'browser': ('crates/connect-server/tests/fixtures/gate6-sdk-http-browser/groups/{group}.mjs',)}
HTTP_DRIVER_ALSO = {('browser', 'directory'): ('crates/connect-server/tests/fixtures/gate6-sdk-http-browser/groups/discovery.mjs',
                                              'crates/connect-server/tests/fixtures/gate6-sdk-http-browser/groups/event_pages.mjs')}


def http_drives(surface, group):
    found = []
    for pattern in HTTP_DRIVER[surface] + HTTP_DRIVER_ALSO.get((surface, group), ()):
        pattern = pattern.format(group=group)
        found += sorted(str(path.relative_to(ROOT)) for path in ROOT.glob(pattern)) if '*' in pattern else [pattern]
    return tuple(found)


# Where a package declares its functions: the current clients only, never the older ones.
HTTP_SOURCES = {'rust': ('crates/connect-client/src', ('sdk.rs', 'sdk/**/*.rs', 'enrollment/*.rs')),
                'node': ('sdk/typescript/src', ('node_*.ts', 'sdk_*.ts', 'application_*.ts')),
                'python': ('sdk/python/connect_sdk', ('client.py', 'sdk_*.py')),
                'browser': ('sdk/typescript/src', ('browser*.ts', 'application_*.ts'))}
HTTP_ROWS = {'http ' + function['id']: function for function in http_functions.new_functions(ROOT)}


def package(surface):
    return 'browser' if surface.startswith('browser-') else surface


def http_lane(function, surface):
    return f"http-{package(surface)}-{function['group']}"


def http_row(function):
    cells = {}
    for surface in SURFACES:
        if package(surface) in function['surfaces'].split():
            cells[surface] = (http_lane(function, surface),)
        else:
            cells[surface] = Excluded(function['note'])
    return cells


# Tests of the four programs outside the one name for a group. Every test of a program has a
# lane: a `<language>_sdk_…` test under crates/connect-server/tests that no lane names is a finding.
HTTP_RENAMED = {
    ('browser', 'records'): 'browser_sdk_recording_fetch_matches_http_and_the_record_address_refuses_a_page',
}
HTTP_EXTRA = {
    ('rust', 'files'): ('rust_sdk_file_chunks_are_bounded_by_the_server',),
    ('python', 'files'): ('python_sdk_file_chunk_of_one_mib_goes_both_ways',
                          'python_sdk_file_link_from_the_server_goes_through_the_bytes_verb'),
    ('python', 'membership'): ('python_sdk_malformed_request_leaves_the_helper_alive',),
    ('python', 'calls'): ('python_sdk_calls_release_of_a_held_call_matches_http',),
    ('python', 'tasks'): ('python_sdk_task_access_functions_match_http',),
    ('python', 'directory'): ('python_sdk_transport_discovery_matches_http',),
    ('node', 'tasks'): ('node_sdk_task_access_functions_match_http',),
    ('node', 'directory'): ('node_sdk_discovery_functions_match_http',),
    ('node', 'administration'): ('node_sdk_incoming_contacts_functions_match_http',),
    ('node', 'calls'): ('node_sdk_call_and_phone_leg_release_match_http_on_a_restored_copy',),
    ('node', 'files'): ('node_sdk_file_piece_above_64_kib_reaches_the_server',
                        'node_sdk_file_bytes_pass_a_real_link_of_the_server',
                        'node_sdk_helper_lives_on_after_a_malformed_request'),
    ('browser', 'files'): ('browser_sdk_files_use_nothing_that_only_node_has',),
    ('browser', 'directory'): ('browser_sdk_checks_event_pages_without_node_buffer',
                               'browser_sdk_discovery_function_matches_http'),
}
HTTP = {name: http_row(function) for name, function in HTTP_ROWS.items()}
for _function in HTTP_ROWS.values():
    for _surface in _function['surfaces'].split():
        _group = _function['group'].replace('-', '_')
        # The files group also owes the forced refusal of a read while a file check is held.
        _forced = (http_functions.BUSY_TEST.format(surface=_surface),) if _group == 'files' else ()
        _first = HTTP_RENAMED.get((_surface, _group), f'{_surface}_sdk_{_group}_functions_match_http')
        TESTS.setdefault(http_lane(_function, _surface), Test(
            f'gate6_sdk_http_{_surface}', (_first,) + _forced + HTTP_EXTRA.get((_surface, _group), ()),
            http_drives(_surface, _group), seconds=300))


def package_declares(root, surface, function):
    """Whether the package of this surface declares the function under its name in the table."""
    folder, patterns = HTTP_SOURCES[package(surface)]
    if LANGUAGE[surface] == RUST:
        wanted = r'\bfn ' + re.escape(function['rust'].rsplit('::', 1)[-1]) + r'\b'
    else:
        last = function['name'].split(' ')[0].rsplit('.', 1)[-1]
        wanted = (r'\bdef ' + re.escape(http_functions.snake(last)) + r'\(' if LANGUAGE[surface] == PY
                  else r'\b' + re.escape(last) + r'\s*[(:=<]')
    return any(re.search(wanted, path.read_text()) for pattern in patterns for path in (root / folder).glob(pattern))


def cells():
    """Every (row, column, evidence) of the table."""
    for name, line in {**METHODS, **BEHAVIOUR, **HTTP}.items():
        for surface in SURFACES:
            yield name, surface, line.get(surface, ())
    for surface, tests in CONTROL.items():
        yield 'control scope', surface, tests


def gaps():
    return [(name, surface, cell.reason) for name, surface, cell in cells() if isinstance(cell, Gap)]


def functions():
    """Each test function once, with the lane that names it."""
    found = {}
    for key, test in TESTS.items():
        for function in test.functions:
            found[key, function] = test
    return found


def drivers(root, surface, lanes):
    """Limit the evidence to the consumer the selected surface drives."""
    for key in lanes:
        test = TESTS[key]
        for path in test.drives:
            if SUFFIX[Path(path).suffix] != LANGUAGE[surface]:
                continue
            # The shared tests run separate Node and browser consumers.
            browser_driver = path == PAGE or path.startswith(PAGES)
            if LANGUAGE[surface] == TS and surface.startswith('browser-') != browser_driver:
                continue
            text = (root / path).read_text()
            if path == HANDLES:
                # Only the selected test in this shared file can show a method.
                text = '\n'.join(match[1] for function in test.functions
                                 if (match := re.search(r'\bfn ' + re.escape(function) + r'\((.*?)^}', text, re.M | re.S)))
            yield path, text


def problems(root):
    """Everything that makes the table disagree with the contract or the sources."""
    root, found = Path(root), ['http ' + problem for problem in http_functions.table_problems(root)]
    contract = json.loads((root / 'contracts/sdk-gate-6-api.json').read_text())
    promised = {method['id'] for method in contract['methods']}
    if len(contract['methods']) != 28 or len(promised) != 28:
        found.append('expected 28 distinct methods in the SDK contract')
    if set(SURFACES) != {'rust', 'node', 'python', 'browser-webtransport', 'browser-wss'}:
        found.append('missing or unexpected SDK surface')
    if promised != set(METHODS):
        found.append(f'methods differ from the contract: {sorted(promised ^ set(METHODS))}')
    if set(METHODS) != set(CALLS):
        found.append('method call checks differ from the table')
    for name, line in METHODS.items():
        if set(line) != set(SURFACES):
            found.append(f'{name}: SDK surfaces differ from the table')
    for key, test in TESTS.items():
        if not test.functions or len(set(test.functions)) != len(test.functions):
            found.append(f'{key}: empty or duplicated test list')
    used = set()
    for name, surface, cell in cells():
        if isinstance(cell, (Gap, Excluded)):
            if name in METHODS:
                found.append(f'{name}/{surface}: a promised method requires a test')
            if not cell.reason:
                found.append(f'{name}/{surface}: no reason')
            continue
        if isinstance(cell, Unsupported):
            if name in METHODS:
                found.append(f'{name}/{surface}: a promised method cannot be unsupported')
            cell = tuple(cell.lanes.split())
        if not cell or not set(cell) <= set(TESTS):
            found.append(f'{name}/{surface}: unknown or no evidence {cell}')
            continue
        used |= set(cell)
        if name in HTTP_ROWS:
            function = HTTP_ROWS[name]
            if not package_declares(root, surface, function):
                found.append(f'{name}/{surface}: the package does not declare it')
            driven = [(path, text) for key in cell for path in TESTS[key].drives if (root / path).is_file()
                      for text in [(root / path).read_text()]]
            pattern = http_functions.call_pattern(function, LANGUAGE[surface])
            if not any(http_functions.called(function, LANGUAGE[surface], text) for _, text in driven):
                found.append(f'{name}/{surface}: {list(TESTS[cell[0]].drives)} never calls {pattern}')
            continue
        if name not in METHODS or name not in CALLS:
            continue
        spelled = CALLS[name]
        patterns = [spelled if isinstance(spelled, str) else spelled[LANGUAGE[surface]]]
        if name == 'operation.reconcile':
            # A lost-call release alone does not exercise Operation.reconcile.
            patterns.append(r'\.releaseLostCall\(' if LANGUAGE[surface] == TS else r'\.release_lost_call\(')
        driven = list(drivers(root, surface, cell))
        for pattern in patterns:
            if not any(re.search(pattern, text) for _, text in driven):
                found.append(f'{name}/{surface}: {[path for path, _ in driven]} never calls {pattern}')
    if used != set(TESTS):
        found.append(f'tests that show nothing: {sorted(set(TESTS) - used)}')
    tests = root / 'crates/connect-server/tests'
    # A test is written as a function, or named in the macro that makes it.
    declared = {name for path in tests.rglob('*.rs')
                for name in re.findall(r'(?:\bfn |[(\s])([a-z][a-z0-9_]{15,})\b', path.read_text())}
    for _, function in functions():
        if function not in declared:
            found.append(f'no such test: {function}')
    # Every test of the four programs has a lane, so the names run equal each program's own list.
    laned = {function for _, function in functions()}
    for name in sorted({name for path in tests.rglob('*.rs')
                        for name in re.findall(r'\bfn ((?:rust|node|python|browser)_sdk_[a-z0-9_]+)\b', path.read_text())} - laned):
        found.append(f'a test without a lane: {name}')
    # The refusal of a read is forced by holding the file check, never hoped for.
    for surface in HTTP_DRIVER:
        forced = http_functions.BUSY_TEST.format(surface=surface)
        holders = [path for path in tests.rglob('*.rs') for text in [path.read_text()]
                   if re.search(rf'\b{forced}\b', text) and http_functions.BUSY_HOOK in text]
        if forced in declared and not holders:
            found.append(f'{forced}: its file never holds the file check with {http_functions.BUSY_HOOK}')
    return found
