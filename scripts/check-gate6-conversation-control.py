#!/usr/bin/env python3
"""Qualify shared canonical conversation create/list/close, policy and recovery.

Production policy, complete writer coverage and Gate 6 acceptance remain open.
"""
import argparse
import datetime
import hashlib
import importlib.metadata
import json
import os
import pathlib
import platform
import re
import subprocess
import sys
import tempfile

import jsonschema

ROOT = pathlib.Path(__file__).resolve().parents[1]


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def sources():
    paths = [ROOT / name for name in (
        'scripts/check-gate6-canonical-operations.py', 'docs/developer/canonical-operations.md',
        'sdk/README.md',
        'Cargo.toml', 'Cargo.lock', 'dependencies/source-lock.json',
        'scripts/check-gate6-conversation-control.py', 'docs/developer/conversation-control.md', 'scripts/generate-gate6-conversation-reference.py', 'scripts/check-gate6-control-receipts.py', 'docs/developer/control-receipts.md', 'scripts/check-gate6-store-peer-authority.py', 'docs/developer/store-peer-authority.md', 'scripts/check-gate6-provider-reconciliation.py', 'scripts/check-gate6-provider-dispatch.py', 'docs/developer/provider-reconciliation.md', 'scripts/check-gate6-owned-runtime.py', 'scripts/format.sh', 'docs/developer/provider-dispatch.md', 'scripts/check-gate6-operation-authority.py', 'scripts/check-gate6-runtime-authority.py', 'scripts/check-gate6-contracts.py',
        'scripts/generate-gate6-event-reference.py', 'docs/developer/authority-fences.md',
        'docs/developer/authority-writers.md', 'docs/developer/runtime-authority.md',
        'docs/developer/operation-authority.md', 'docs/developer/owned-runtime.md',
        'contracts/openapi-provider-observations.json', 'contracts/gate6-authority-writers.json',
        'contracts/openapi-attachments.json', 'contracts/openapi-messages.json',
        'contracts/openapi-routing.json', 'contracts/openapi-operations.json',
        'scripts/prepare-dependencies.py', 'scripts/lib/prepared_archive.py',
        'docs/developer/peer-credentials.md', 'docs/developer/canonical-service.md',
        'docs/developer/events.md', 'docs/developer/provisioning.md',
        'docs/developer/messages.md', 'docs/developer/membership.md',
        'docs/developer/attachments-and-receipts.md', 'docs/developer/operations.md',
        'docs/decisions/014-gate-6-contract-version.md',
        'contracts/openapi-provisioning.json', 'contracts/openapi-events.json',
        'contracts/gate6-event-writers.json',
        'contracts/schemas/uctp-envelope-2.schema.json',
        'contracts/uctp-vectors/gate6-envelope.json')]
    for folder in ('crates', 'examples/connector-template', 'examples/connector-contribution'):
        paths += [p for p in (ROOT / folder).rglob('*')
                  if p.is_file() and 'target' not in p.relative_to(ROOT).parts and (p.suffix in ('.rs', '.sql') or p.name in ('Cargo.toml', 'Cargo.lock'))]
    paths += [ROOT / item['path'] for item in json.loads((ROOT / 'dependencies/source-lock.json').read_text())['patches']]
    paths += [p for p in (ROOT / 'contracts').rglob('*') if p.is_file() and p.suffix in ('.json', '.md')]
    paths += [ROOT / '.deps/rvoip' / name for name in ('Cargo.toml', 'Cargo.lock', 'docs/CONVERSATION_PROTOCOL.md')]
    for folder in ('identity/auth-core', 'foundation/rvoip-core-traits', 'foundation/rvoip-core',
                   'uctp/rvoip-uctp', 'uctp/rvoip-quic', 'uctp/rvoip-webtransport', 'uctp/rvoip-websocket'):
        directory = ROOT / '.deps/rvoip/crates' / folder
        paths += [p for p in directory.rglob('*') if p.is_file() and 'target' not in p.relative_to(directory).parts
                  and p.suffix in ('.rs', '.json', '.toml', '.sql', '.pem', '.der', '.md', '.txt', '.bin', '.crt', '.key')] + [directory / 'Cargo.toml']
    paths += [p for p in (ROOT/'sdk').rglob('*') if p.is_file()
              and not any(part in ('node_modules','__pycache__') for part in p.relative_to(ROOT/'sdk').parts)
              and p.suffix in ('.py','.ts','.js','.mjs','.json')]
    return {str(p.relative_to(ROOT)): digest(p) for p in sorted(set(paths))}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=pathlib.Path,
                        default=ROOT / 'docs/evidence/gate-6/conversation-control.json')
    output_path = parser.parse_args().output
    stamp = datetime.datetime.now(datetime.timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')
    directory = ROOT / '.local/gate-6/conversation-control' / stamp
    samples = directory / 'http-samples'
    prism_state = directory / 'prism-state'
    directory.mkdir(parents=True)
    prism_state.mkdir()
    before = sources()
    with tempfile.TemporaryDirectory(prefix='connect-authority-case-') as probe:
        lower = pathlib.Path(probe) / 'state.sqlite3'
        lower.touch()
        fixture_case_alias_checked = lower.with_name('STATE.SQLITE3').exists()
    env = dict(os.environ, PYTHONPATH=str(ROOT/'sdk/python'), CONNECT_GATE6_HTTP_SAMPLES=str(samples), PRISM_TEST_STATE_DIR=str(prism_state))
    cargo = ['cargo', 'test', '--no-fail-fast', '--locked', '--offline', '-j1']
    upstream = cargo + ['--target-dir', 'target', '--manifest-path', '.deps/rvoip/Cargo.toml']
    commands = [
        ('dependencies', ['bash', 'scripts/prepare-dependencies.sh'], 0),
        ('format', ['bash', 'scripts/format.sh', '--check'], 0),
        ('upstream-format', ['rustfmt', '--edition', '2021', '--config', 'skip_children=true', '--check'] +
            [str(ROOT / '.deps/rvoip' / relative) for relative in (
                'crates/identity/auth-core/src/sig9421.rs',
                'crates/uctp/rvoip-uctp/src/v2/auth_dispatch.rs',
                'crates/uctp/rvoip-uctp/src/v2/auth_peer.rs',
                'crates/uctp/rvoip-uctp/src/v2/auth_peer/exchange.rs',
                'crates/uctp/rvoip-uctp/src/v2/auth_peer/retirement.rs',
                'crates/uctp/rvoip-uctp/tests/v2_auth_dispatch.rs')], 0),
        ('sdk-build', ['npm','run','build','--prefix','sdk/typescript'], 0),
        ('sdk-format', ['npm','run','format:check','--prefix','sdk/typescript'], 0),
        ('sdk-conversation-node', ['node','--test','sdk/tests/conversations.test.mjs'], 0),
        ('sdk-conversation-python', ['python3','-m','unittest','discover','-s','sdk/tests','-p','test_conversations.py'], 0),
        ('sdk-receipt-node', ['node','--test','sdk/tests/control_receipts.test.mjs'], 0),
        ('sdk-receipt-python', ['python3','-m','unittest','discover','-s','sdk/tests','-p','test_control_receipts.py'], 0),
        ('sdk-node-regression', ['node','--test','sdk/tests/clients.test.mjs'], 0),
        ('sdk-python-regression', ['python3','-m','unittest','discover','-s','sdk/tests','-p','test_clients.py'], 0),
        ('upstream-signing', upstream + ['-p', 'rvoip-auth-core', '--lib', 'sig9421'], 31),
        ('upstream-peer', upstream + ['-p', 'rvoip-uctp', '--lib', '--test', 'v2_auth_dispatch',
                                    '--test', 'v2_auth_peer', '--test', 'v2_canonical_transports',
                                    '--test', 'v2_step_up', '--test', 'v2_auth_recovery', '--test', 'v2_peer_admission'], 237),
        ('protocol', cargo + ['-p', 'connect-protocol'], 33),
        ('store', cargo + ['-p', 'connect-store'], 436),
        ('service', cargo + ['-p', 'connect-service'], 35),
        ('mcp', cargo+['-p','connect-mcp'],7),
        ('http', cargo + ['-p', 'connect-server', '--test', 'gate6_provisioning',
                         '--test', 'setup_vault_auth', '--test', 'first_run_schema_boundary',
                         '--test', 'maintenance', '--test', 'gate6_operations'], 16),
        ('mcp-native-regression',cargo+['-p','connect-server','--test','gate4_agent_communications'],3),
        ('control-receipts', cargo + ['-p','connect-server','--test','gate6_canonical_operations','--test','gate6_messages'], 7),
        ('native-regression', cargo + ['-p', 'connect-server',
            '--test', 'gate4_native_grants', '--test', 'gate4_native_grant_lifecycle',
            '--test', 'gate4_native_tasks', '--test', 'gate4_native_media',
            '--test', 'gate4_native_media_revocation', '--test', 'gate3_webrtc_media',
            '--test', 'gate6_attachment_links', '--test', 'gate6_receipts'], 14),
        ('provider-regression', cargo + ['-p', 'connect-server',
            '--test', 'provider_flow', '--test', 'provider_context_manifest',
            '--test', 'connector_template', '--test', 'gate4_provider_tasks',
            '--test', 'gate4_task_uncertainty', '--test', 'gate4_task_wire',
            '--test', 'gate3_sip_media', '--test', 'gate4_vapi_post_call'], 23),
        ('message-http', cargo + ['-p', 'connect-connector-http'], 6),
        ('connector-api', cargo + ['-p', 'connect-connector-api'], 11),
        ('connectors', cargo + ['-p', 'connect-connectors'], 42),
        ('message-dispatch', cargo + ['-p', 'connect-server', '--test', 'gate6_provider_dispatch',
            '--test', 'connector_contribution', '--test', 'entry_connector',
            '--test', 'gate4_vapi_pending_continuation'], 11),
        ('template-conformance', cargo + ['--manifest-path', 'examples/connector-template/Cargo.toml'], 4),
        ('contribution-conformance', cargo + ['--manifest-path', 'examples/connector-contribution/Cargo.toml'], 4),
        ('server-api-build', ['cargo', 'check', '--locked', '--offline', '-j1', '-p', 'connect-server', '--tests'], 0),
        ('contracts', [str(ROOT / '.local/gate-6/verification-venv/bin/python'),
                       'scripts/check-gate6-contracts.py', '--output', str(directory / 'contracts.json')], 0),
        ('progress', ['python3', 'scripts/check-gate6-progress.py'], 0),
        ('diff', ['git', 'diff', '--check'], 0),
    ]
    steps = []
    for name, command, minimum in commands:
        log = directory / (name + '.log')
        with log.open('w') as output:
            result = subprocess.run(command, cwd=ROOT, env=env, stdout=output, stderr=subprocess.STDOUT)
        raw = log.read_text(errors='replace')
        tests = re.findall(r'^test (\S+) \.\.\. ok$', raw, re.M)
        binaries = {}
        for name_in_log in re.findall(r'Running [^\n]+\((target/debug/deps/[^)]+)\)', raw):
            path = ROOT / name_in_log
            if path.is_file():
                binaries[name_in_log] = digest(path)
        step = dict(name=name, command=command, exit_code=result.returncode,
                    tests_passed=tests, test_binaries_sha256=binaries,
                    log=str(log.relative_to(ROOT)), log_sha256=digest(log),
                    passed=result.returncode == 0 and len(tests) >= minimum)
        if name.startswith('sdk-') and ('node' in name or 'python' in name):
            count=re.search(r'(?:ℹ tests |# tests |Ran )(\d+)',raw)
            step['sdk_tests_passed']=int(count[1]) if count else 0
            step['passed']=step['passed'] and step['sdk_tests_passed']>=1
        steps.append(step)
        print(json.dumps(dict(step=name, passed=step['passed'], tests=len(tests))), flush=True)
    apis = {name: json.loads((ROOT / f'contracts/openapi-{file}.json').read_text())
            for name, file in [('provisioning', 'provisioning'), ('attachments', 'attachments'), ('provider-observations', 'provider-observations'), ('operations', 'operations'), ('messages','messages'),('conversations','conversations')]}
    inventory = json.loads((ROOT / 'contracts/gate6-authority-writers.json').read_text())
    inventory_errors = []
    for group in inventory['qualified_groups']:
        for relative in group['paths']:
            if not (ROOT / relative).is_file(): inventory_errors.append(f'Missing {relative}')
        for function in group.get('functions', []):
            if not any(re.search(r'fn\s+' + re.escape(function) + r'\b', (ROOT / p).read_text())
                       for p in group['paths'] if p.endswith('.rs')):
                inventory_errors.append(f'Missing function {function}')
    checked, contract_errors = [], []
    for path in sorted(samples.glob('*.json')):
        sample = json.loads(path.read_text())
        try:
            api = apis[sample.get('api', 'provisioning')]
            route = api['paths'][sample['route']]['post']
            exchanges = [(sample['request'], route['requestBody']['content']['application/json']['schema'])]
            if sample['status'] == 204:
                assert sample['response'] is None
                assert '204' in route['responses']
            else:
                exchanges.append((sample['response'], route['responses'][str(sample['status'])]['content']['application/json']['schema']))
            for value, schema in exchanges:
                jsonschema.Draft202012Validator(dict(schema, components=api['components'])).validate(value)
            checked.append(dict(api=sample.get('api', 'provisioning'), route=sample['route'], status=sample['status'],
                                path=str(path.relative_to(ROOT)), sha256=digest(path)))
        except (AssertionError, KeyError, jsonschema.ValidationError) as error:
            contract_errors.append(dict(sample=path.name, error=str(error)))
    required_samples = {'conversation-create.json','conversation-list.json','conversation-close.json','canonical-message-get.json','canonical-message-send.json','canonical-message-failed.json','canonical-message-storage.json','canonical-op-busy.json','canonical-op-get.json','canonical-op-cancel.json','canonical-op-reconcile.json','canonical-op-foreign.json','canonical-op-unknown.json','signing-key-enroll.json', 'signing-key-stale.json',
                        'signing-key-revoke.json', 'device-revoke.json', 'signing-key-busy.json',
                        'receipt-privacy-busy.json', 'receipt-privacy-retry.json',
                        'sms-control-busy.json', 'sms-control-retry.json',
                        'provider-dispatch-busy.json', 'provider-dispatch-retry.json',
                        'provider-status-busy.json', 'provider-status-retry.json'}
    missing_samples = sorted(required_samples - {path.name for path in samples.glob('*.json')})
    required_tests = {
        'current_backup_restores_and_incompatible_state_requires_a_fresh_installation',
        'ordinary_message_recovery_uses_one_shared_receipt_and_same_id_never_refans_out',
        'ordinary_rejection_and_receipt_storage_failure_have_distinct_atomic_recovery',
        'ordinary_receipt_rotation_requires_current_original_permission_and_immutable_origin',
        'tasks::tests::effects::private_task_control_receipt_cannot_escape_through_core_operation_or_request_status',
        'transitions::tests::peer_operations::canonical_message_receipt_proof_retains_typed_scope_and_refuses_extra_session_assertion',
        'actual_canonical_message_unread_ack_reconnect_and_rotation_recover_one_shared_receipt',
        'addressed_binary_message_has_identical_receipt_and_private_history_across_current_facades',
        'peer_authority::tests::peer_key_lookup_distinguishes_unknown_key_from_storage_failure_without_admission',
        'actual_canonical_quic_policy_busy_and_storage_refusals_are_retryable_without_decision_mutation',
        'v2::auth_peer::policy_refusal_tests::installed_policy_refusals_distinguish_permission_capacity_storage_and_retryable_authority',
        'canonical_operation_recovery_and_decisions_share_store_receipts_without_silent_scope_loss',
        'actual_canonical_quic_operation_get_cancel_reconcile_share_http_and_sdk_decision_ids',
        'actual_canonical_quic_operation_denials_and_reconnect_preserve_current_ledger_authority',
        'actual_canonical_quic_lazy_operation_recovery_preserves_unknown_effect_across_reconnect_without_resubmission',
        'actual_tcp_blocked_signed_response_holds_revocation_until_key_deadline_closes_socket_and_releases_proof',
        'peer_authority::tests::peer_proof_expiry_can_only_narrow_and_blocks_sql_after_its_validated_source_expires',
        'refresh_union_honors_shorter_old_source_expiry_but_successor_lifetime_uses_renewed_credential',
        'retired_peer_transport_lease_holds_real_root_until_cleanup_and_old_policy_cannot_adopt_restart',
        'signed_handler_rejects_facts_only_public_carrier_without_resource_mutation',
        'current_authority_is_retained_while_signature_replay_storage_is_pending',
        'v2::auth_peer::retirement::custody_tests::policy_registration_custody_survives_lifetime_clones_and_releases_without_cancelling_signal',
        'v2::auth_peer::retirement::custody_tests::installed_fact_deadline_retires_pending_wait_without_cancelling_policy_signal',
        'refreshed_store_lifetime_is_independent_of_retired_old_credential_incarnation',
        'signed_verification_retains_original_store_lease_through_async_lookup_and_queued_revocation',
        'peer_authority::tests::peer_admission_requires_exact_current_device_key_credential_algorithm_and_resource',
        'peer_authority::tests::peer_sql_rejects_foreign_root_wrong_credential_command_and_conversation_without_mutation',
        'peer_authority::tests::peer_held_sql_completes_while_actual_key_retirement_waits_without_read_reentry',
        'peer_authority::tests::peer_sql_wait_rechecks_real_key_expiry_before_any_durable_write',
        'store_peer_lifetime_capacity_follows_last_clone_and_reclaims_dropped_registration',
        'store_peer_rejects_forged_bearer_snapshot_device_and_foreign_policy_lifetime',
        'actual_tcp_idle_signed_peers_retire_for_store_key_device_credential_identity_root_and_key_expiry',
        'store_peer_key_deadline_invalidates_retained_transport_lease_without_new_store_poll',

        'authority_fences::tests::writer_intent_stops_new_readers_held_proof_reuses_without_reentry_and_other_identity_proceeds',
        'authority_fences::tests::cancellation_deadline_and_partial_acquisition_release_every_scope',
        'authority_fences::tests::namespace_privacy_symlink_alias_hardlink_refusal_and_foreign_guard_are_enforced',
        'authority_fences::tests::actual_child_process_revocation_waits_for_parent_delivery_guard_and_admin_open_preserves_runtime',
        'authority_fences::tests::actual_child_death_releases_kernel_reader_without_persistent_phantom_authority',
        'authority_fences::tests::actual_key_and_device_retirement_wait_for_current_identity_delivery',
        'authority_fences::tests::membership_removal_and_other_member_revocation_wait_for_snapshot_delivery',
        'transitions::tests::administration_child_get_retry_and_claim_preserve_live_transition_worker',
        'messages::authority_tests::cancelled_handler_retains_authority_until_uncancellable_store_work_settles',
        'actual_canonical_peer_refresh_keeps_identity_and_requires_a_new_explicit_credential_binding',
        'key_ownership_validity_revisions_and_retirement_are_not_overridden_by_retry',
        'fresh_schema_snapshot_digest_includes_keys_bindings_and_real_issuance',
        'key_and_credential_history_bounds_do_not_evict_old_bindings_or_grant_the_overflow',
        'persisted_issuance_and_ed25519_binding_survive_restart_and_refresh_without_borrowing_keys',
        'es256_keys_require_exact_owner_algorithm_current_credential_device_and_validity',
        'future_and_expired_keys_never_resolve_from_a_still_current_credential',
        'signing_key_and_device_routes_enforce_admin_target_replay_and_closed_contracts',
        'transitions::tests::process_crashes_cover_durable_boundaries_without_duplicate_callbacks_or_partial_local_commit',
        'transitions::tests::process_crashes_keep_cancellation_evidence_reconciliation_and_cleanup_atomic',
    }
    required_tests.update('tests::' + test for test in (
        'actual_socket_rechecks_authority_before_each_write_and_drops_socket_before_custody',
        'cancelling_http_future_closes_real_pending_connection_and_releases_transport_custody',
        'permit_expiry_closes_stalled_http_without_retry_and_a_clone_cannot_create_twice',
        'pinned_tls_pending_request_has_the_same_owned_cancellation_boundary',
        'configuration_rejects_plaintext_remote_and_credential_bearing_urls',
        'read_only_status_permit_refuses_creation_and_retains_socket_until_cancelled_get_closes'))
    required_tests.update(test for group in inventory['qualified_groups'] for test in group['required_tests'])
    required_tests.update('transitions::tests::peer_operations::'+name for name in (
        'canonical_operation_proof_covers_real_target_sources_and_refuses_spoofed_resource_assertions',
        'canonical_operation_proof_is_not_substitutable_for_another_action_target_credential_or_root',
        'canonical_operation_cancel_replay_and_attributed_reconciliation_share_current_durable_receipts',
        'canonical_operation_held_get_does_not_reenter_behind_queued_key_retirement',
        'canonical_operation_source_expiry_during_sql_wait_rolls_back_lazy_recovery_and_decision',
        'canonical_operation_get_retains_pending_invitation_projection_identity_until_delivery',
        'canonical_operation_lazy_get_recovers_possible_submission_once_without_reclaim_or_resubmit',
        'canonical_operation_decisions_reject_nested_mutations_and_bound_malformed_source_depth_and_cycles',
        'canonical_operation_get_keeps_nonconversation_provisioning_projection_source_current',
        'canonical_operation_get_requires_both_recovery_permission_and_current_original_command_scope'))
    required_tests.update({
        'one_reusable_credential_has_native_receipts_in_two_conversations_after_restart',
        'arguments::conversation_tests::conversation_metadata_slot_does_not_open_command_authority_fields',
        'conversation_metadata_duplicate_keys_and_old_intent_are_refused',
        'conversation_metadata_uses_jcs_unicode_order_and_numeric_identity',
        'conversation_policy_bounds_are_shared_and_metadata_is_redacted',
        'conversation_policy_metadata_roles_and_current_receipt_survive_restart',
        'conversation_create_rejects_spoof_duplicate_metadata_and_changed_same_id',
        'conversation_close_revision_reason_and_retained_rejection_are_atomic',
        'conversation_list_filters_cursor_binding_and_live_membership',
        'conversation_control::guarded_fixture_tests::conversation_idle_policy_default_and_persistent_inert_configuration',
        'conversation_control::guarded_fixture_tests::conversation_unknown_session_blocks_explicit_and_idle_close',
        'conversation_control::guarded_fixture_tests::conversation_journal_capacity_rolls_back_create_and_idle_close',
        'conversation_list_bounds_closed_facts_and_keeps_a_fixed_row_highwater',
        'conversation_control::guarded_fixture_tests::conversation_list_time_participant_tenant_and_recipient_filters_are_current',
        'conversation_concurrent_retry_commits_one_id_and_storage_failure_reserves_nothing',
        'peer_authority::tests::conversation_peer_proof_binds_exact_create_close_and_list_without_reentry',
        'peer_authority::tests::conversation_create_source_expiring_behind_sql_wait_rolls_back_without_receipt',
        'peer_authority::tests::conversation_receipt_projection_retains_new_current_member_identity',
        'canonical_conversations::tests::canonical_conversation_assertions_and_unknown_filter_fields_are_not_discarded',
        'canonical_conversation_family_preserves_policy_roles_pagination_and_close_recovery',
        'actual_canonical_conversation_quic_http_native_sdk_recovery_and_idle_worker',
    })
    observed = {test for step in steps for test in step['tests_passed']}
    missing_tests = sorted(required_tests - observed)
    after = sources()
    report = dict(
        format=1, task='G6-037', implementation_status='in-progress', schema=33,
        qualification='Selected local macOS arm64 canonical conversation.create/list/close into shared typed schema33 Store and operation ledger. Tenant, persistent/ephemeral policy, idle configuration, metadata and roles are retained. Current receipt projections, exact replay, close revision/reason checks, encrypted bounded list cursors and trusted supervised idle policy are exercised. Signed source/resource proofs persist through SQL and response submission; current-member projection readers and expiry rollback are explicit. Actual TLS/QUIC, HTTP, native Rust and Python/TypeScript SDKs share receipts; real one-second idle closure is distinct from SQL-adjusted policy fixtures. Prior selected operation/peer/data/provider regressions retained. Production signed native client/listener installation, other canonical commands, full media lifecycle and Gate6 acceptance remain open',
        executed_at=datetime.datetime.now(datetime.timezone.utc).isoformat(),
        platform=platform.platform(),
        fixture_case_alias_branch=dict(executed=fixture_case_alias_checked,
                                      disposition='Case-insensitive temporary fixture filesystem; required namespace case-alias branch executes.' if fixture_case_alias_checked else 'Case-sensitive temporary fixture filesystem; case-alias branch skipped, not qualified.'),
        source_revision=subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=ROOT, text=True).strip(),
        source_inputs_sha256=before, sources_unchanged=before == after,
        python=sys.version, jsonschema=importlib.metadata.version('jsonschema'),
        steps=steps, required_tests=sorted(required_tests), missing_required_tests=missing_tests,
        http_openapi_samples=checked, missing_http_samples=missing_samples,
        contract_errors=contract_errors, writer_inventory_errors=inventory_errors,
        writer_groups=[group['id'] for group in inventory['qualified_groups']],
        remaining_writer_audit=inventory['remaining_audit'],
        ignored_test_disposition={
            'transitions::tests::crash_worker': 'Explicitly invoked at 27 crash boundaries by the two required parent crash tests (expected exit 86), plus one successful administration child invoked by its required parent. The standalone ignored target is not counted as a pass.',
            'installation_ownership::tests::process_worker': 'Explicitly invoked by two required passing parents: a child refusing live parent adoption and a real child owner killed while holding the installation kernel lock. The standalone ignored target is not counted as a pass.',
            'authority_fences::tests::process_worker': 'Explicitly invoked in two child processes by required passing parents: a real revocation writer and a reader killed while holding a kernel lock. The standalone ignored target is not counted as a pass.',
        },
        not_qualified=[
            'The policy refusal distinction does not qualify every authentication-backend or cryptographic key-resolver outage. Their availability/error propagation remains a separate audit.',
            'Selected Telnyx/Vapi message creation retains actual HTTP/TLS socket custody. Built-in provider status capability expansion, voice/SIP, bootstrap/provisioning SDK I/O, post-retirement attributed settlement, all natural-expiry and other SMS bulk profiles remain unqualified. Complete reader scopes, task/transition held composition, actual HTTP response-body admission and complete retirement policy remain open.',
            'Production canonical listener installation, full command/extension coverage and full canonical QUIC/HTTP/SDK parity remain open. Ordinary local control mutations now share the operation ledger, with a qualified message recovery path. Complete provider/voice/SIP effect projection, full control receipt status/transport parity, subscriptions and public task-extension parity remain open. Private task core receipts cannot use generic status.',
            'Per-Sink-poll checks do not qualify per-underlying-write admission across every transport driver. Device/key registry revocation does not qualify active native media cleanup or current endpoint/session projection; those integrations remain open.',
            'Remote/browser/live-provider checks, independent conformance, publication and all Gate 6 acceptance remain unqualified.',
        ], acceptance_qualified=False,
    )
    report['unqualified_candidates'] = []
    for relative, reason in (
        ('.local/gate-6/conversation-control-candidate-2.json', 'Full native/MCP receipt parity exposed the custom argument validator rejecting the advertised empty metadata schema and missing explicit policy/close-option schema fields. Fixed the inert metadata slot while retaining closed outer authority fields, with a focused boundary test. This mixed-source candidate remains unqualified; final source verification follows.'),
        ('.local/gate-6/conversation-control-candidate-1.json', 'The first broad run preceded a Python SDK numeric-validation hardening: a very large untrusted integer must be a protocol rejection, not float conversion overflow; a receipt operation ID must be a nonempty string. Updated the historical canonical guide pointer and current MCP create fixture. An invalid list cursor receives only a signed Identity reader for its bounded validation refusal; no Conversation grant/page is produced. Source changed, and native linking then exhausted the internal compiler-cache volume (errno28). The run was aborted and is unsealed. Inactive caches and unselected historical test executables were preserved via relocation/symlinks before the complete final source run.'),
        ('.local/gate-6/conversation-control-canonical-3.log', 'New-conversation reply was validated before its server CID was attached. Fixed construction to include CID before envelope validation; complete qualification reruns the signed path.'),
        ('.local/gate-6/conversation-control-canonical-1.log', 'Initial new fixture supplied a credential ID instead of bearer token and an old fixture expected close to remain unsupported. Fixed fixtures before qualification.'),
        ('.local/gate-6/conversation-control-sdk-build-1.log', 'New conversations outcome required an explicit TypeScript operation-kind mapping. Added closed mapping before SDK qualification.'),

        ('.local/gate-6/control-ledger-qualification-candidate-1.json', 'The first broad schema32 candidate passed the production behavior groups but the declared-old-version CLI fixture lacked its removed historical requests table. Its fixture-only repair passed separately; source changed, so this candidate remains unqualified and the final complete run is repeated on fixed source.'),
        ('.local/gate-6/control-ledger-compile-1.log', 'Initial implementation borrowed and moved the same optional member during SQL parameter binding. Corrected to borrow the epoch before behavioral qualification.'),
        ('.local/gate-6/control-ledger-store-integration-1.log', 'New rotation fixture omitted the current administrator argument to credential retirement. Corrected fixture before execution.'),
        ('.local/gate-6/control-ledger-store-integration-2.log', 'New ordinary receipt cases passed; synthetic old-version backup fixture omitted the receipt table removed at schema32. Restored its historical inspection shape before final qualification.'),
        ('.local/gate-6/control-ledger-store-tests-3.log', '280 unit cases passed; three fixture failures identified a DROP blocked by new real Session foreign keys, an incorrect task metadata column, and a transition-only purge injection unintentionally editing immutable control rows. Corrected to a missing-table rename, the task authority join and ledger-only injection.'),
        ('.local/gate-6/control-ledger-sdk-build-1.log', 'Initial TypeScript build used the wrong object-validator helper name; fixed before consumer behavior qualification.'),
        ('.local/gate-6/canonical-operations-intermediate-1.json', 'Earlier broad candidate intentionally interrupted before completion to correct lock contention reported as permission denial; no complete or unchanged-source pass inferred.'),
        ('.local/gate-6/canonical-operations-store-tests-4.log', 'Intermediate compile failure while changing a decision link from an ID to typed ID/action metadata; fixed tuple destructuring before behavioral execution.'),
        ('.local/gate-6/canonical-operations-store-tests-5.log', 'Repeated same intermediate link tuple compile failure; no behavioral pass inferred.'),
        ('.local/gate-6/canonical-operations-store-tests-2.log', 'Nine new cases passed; one fixture assumed cancelling a decision could create another decision. Public API correctly refuses that. Corrected to assert the public refusal and explicitly inject malformed persisted depth/cycles for bounded-reader negative testing.'),
        ('.local/gate-6/canonical-operations-server-tests-1.log', 'New fixture supplied owned String where current public SDK requires &str; corrected before behavior execution.'),
        ('.local/gate-6/canonical-operations-server-tests-2.log', 'Fixture requested membership snapshot with its original ordinary communications credential instead of the already issued operator used by the scenario. Corrected fixture credential; production permissions were not widened.'),
        ('.local/gate-6/store-peer-qualification-candidate-1.json', 'Intermediate broad candidate includes an expiry fixture failure and source changes made for source-expiry narrowing, renewed lifetime bounds and actual blocked response qualification. Retained as unqualified; final source is rerun separately.'),
        ('.local/gate-6/store-peer-authority/20261017T054908880919Z/store.log', 'Broad Store run passed 405 cases; the two-second key expiry fixture expired during concurrent setup before admission. Expiry now derives at enrollment, with a ten-second validity window and the same real expiry-behind-SQLite assertion. Intermediate sources changed; this candidate is unqualified.'),
        ('.local/gate-6/store-peer-uctp-regression-1.log', '71 upstream unit and 19 dispatch cases passed; the twentieth old fixture waited for a revocation write while verification correctly retained its read guard. Interrupted the deadlocked fixture, then updated it to prove writer exclusion, admitted completion and denial on the next request. No pass inferred from the interrupted run.'),
        ('.local/gate-6/store-peer-service-tests-1.log', 'New real Device fixture reused one endpoint address for three owners, violating endpoint uniqueness. Corrected to distinct per-Device addresses before qualification.'),
        ('.local/gate-6/store-peer-auth-regression-1.log', 'Upstream package is not a member of the Connect workspace; rerun through the prepared upstream manifest with the shared target directory.'),
        ('.local/gate-6/reconciliation-server-compile-1.log', 'New real-status fixture used ProviderDelivery.id instead of the public job_id field. Corrected before behavioral execution.'),
        ('.local/gate-6/provider-dispatch/20261017T043101078462Z/store.log', 'All 261 unit cases and earlier integration cases passed; the old interrupted-context fixture had not admitted dispatch before expecting uncertainty. It now admits the possible effect explicitly. The backup fixture is also strengthened to refuse creation from a restored pending snapshot. The final runner uses no-fail-fast so later targets execute even if a fixture fails.'),
        ('.local/gate-6/provider-dispatch-candidate-1.json', 'Initial broad candidate is unqualified: task isolation and unadmitted recovery assumptions were corrected; the pending-provider MCP lane exposed unnecessary grant replay write locking, and the standalone Prism runner omitted its required ignored state directory. Source changed during diagnostics. None of this candidate is sealed as passing.'),
        ('.local/gate-6/provider-dispatch/20261017T041235850598Z/store.log', 'Initial broad Store candidate passed 258 unit cases and failed two task-provider cases: route FIFO was overbroad for independent task contexts, and the interrupted-send fixture had never admitted host I/O. The selector now isolates task turns; recovery fixture explicitly admits the possible effect. All six task-provider regressions pass before final source qualification.'),
        ('.local/gate-6/dispatch-http-tests-4.log', 'Four HTTP cases passed; the cloned-permit case caught missing mutation admission in the new transport. Fixed before the final source qualification.'),
        ('.local/gate-6/dispatch-server-compile-1.log', 'New integration fixture used a removed ProviderStatus.limit field; corrected to the current public operation before execution.'),
        ('.local/gate-6/dispatch-store-tests-1.log', 'New Store fixtures initially used obsolete membership/session fields; corrected before behavioral execution.'),
        ('.local/gate-6/installation-ownership-tests-4.log', 'Intermediate epoch-helper signature propagation compile failure, fixed before behavioral execution.'),
        ('.local/gate-6/installation-ownership-tests-5.log', '250 Store unit cases passed; backup test first correctly refused old physical observations before reservation conflict. Strengthened to prove both old-observation denial and conflict after explicit fresh fixture observation.'),
        ('.local/gate-6/installation-ownership-tests-6.log', 'Same restored-observation test expectation before strengthening; 30 other transition cases passed.'),
        ('.local/gate-6/operation-authority-tests-5.log', 'Six new behavioral tests passed; revoked-credential denial correctly returned unauthorized, so the seventh fixture expectation was corrected from forbidden.'),
        ('.local/gate-6/operation-authority-tests-1.log', 'Initial helper compile errors: &str conversion and MutexGuard dereference corrected before execution.'),
        ('.local/gate-6/operation-authority-tests-3.log', 'New fixture compile errors: retained original claim lease and supplied explicit revocation Actor.'),
        ('.local/gate-6/operation-authority-tests-4.log', 'New scoped fixture thread needed to own its revocation Actor.'),
        ('.local/gate-6/runtime-authority-tests-1.log', 'Copied-job negative test tried a second route in a schema-unique Identity/Conversation slot before reaching completion; corrected to a valid distinct Conversation route.'),
        ('.local/gate-6/runtime-authority-tests-2.log', 'Changing only the provider target still violated the same unique Identity/Conversation fixture constraint; corrected the Conversation as required by the existing contract.'),
        ('.local/gate-6/authority-writers-candidate-1.json', '421 Rust tests, 179 schema vectors and 13 HTTP/OpenAPI samples passed on unchanged source, but selected native regression compilation exposed a pre-existing fixture editing removed Send.body; updated to the current typed message.body. No native pass inferred from this candidate.'),
        ('.local/gate-6/authority-writers-compile-1.log', 'Intermediate compile failure while propagating the owned proof into every shared engine caller.'),
        ('.local/gate-6/authority-writers-store-2.log', 'Administration replay fixture regenerated an expiry-bearing request across a clock boundary; fixed to transmit the exact accepted request.'),
        ('.local/gate-6/authority-writers-mutations-1.log', 'New artifact fixture used a disallowed zero-byte artifact; replaced with an actual one-byte upload and integrity-checked publication.'),
        ('.local/gate-6/authority-fences-candidate-1.json', 'All 410 selected Rust tests, 179 schema vectors and 11 HTTP/OpenAPI samples passed; intermediate source changed for canonical/blob/case-alias fixes, and the runner incorrectly expected ten instead of nine selected HTTP/CLI-boundary tests. Not sealed.'),
        ('.local/gate-6/authority-fences-tests-1.log', 'Initial fence candidate failed fixture setup and hardlink validation before the fixes.'),
        ('.local/gate-6/authority-blocking-test-1.log', 'Initial cancellation fixture failed compilation because four existing Service test constructors needed the new test hook field.'),
        ('.local/gate-6/authority-fences-tests-3.log', 'Expanded fixture compile errors: lookup algorithm type and snapshot revision field corrected.'),
        ('.local/gate-6/authority-fences-tests-4.log', 'Expanded fixtures supplied revision 1 for newly created revision-0 resources; corrected to current metadata.'),
    ):
        candidate = ROOT / relative
        if candidate.is_file():
            report['unqualified_candidates'].append(dict(path=relative, sha256=digest(candidate), reason=reason))
    report['passed'] = before == after and all(step['passed'] for step in steps) and not missing_tests and not missing_samples and not contract_errors and not inventory_errors and len(checked) >= 29
    path = output_path
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(report, indent=2) + '\n')
    print(json.dumps(dict(passed=report['passed'], rust_tests=sum(len(s['tests_passed']) for s in steps), http_samples=len(checked), missing_tests=missing_tests, missing_samples=missing_samples)))
    raise SystemExit(0 if report['passed'] else 1)


if __name__ == '__main__':
    main()
