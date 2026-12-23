# Store tests moved to the Session and journal owners

These 50 `connect-store` library tests failed because their setup wrote to SQL
tables that the product no longer reads. "Ported" keeps the behaviour under test
and changes only how the state is made or read, unless the reason says more.

| Test | Decision | Reason or covering test |
| --- | --- | --- |
| `authority_fences::tests::external_administration_refuses_live_write_and_local_revoke_waits_for_delivery` | ported | The external process can only read credentials recorded before the owner was mounted, so the fixture imports them. The old check on one SQL `connections` row is now a byte comparison of the whole installation snapshot, plus both grants still valid. |
| `authority_writer_boundary::tests::original_journal_append_fills_metadata_but_cannot_rewrite_a_saved_export_prefix` | ported | The raw connection now also registers `connect_grant_covered`, which the append trigger reads. Assertions unchanged. |
| `credential_issuance::tests::concurrent_original_requests_commit_one_credential_and_one_receipt` | ported | Counts the owner's one provisioning fact and one live grant, and that the retired SQL tables gain no row. |
| `credential_issuance::tests::lost_delivery_reopens_original_credential_without_secret_receipt_or_consent` | ported | Reopens with the owner installed. The receipt is read from the journal fact and must hold only the public outcome, never the secret. |
| `enrollment::tests::original_recovery_refuses_revoked_issuer_child_key_endpoint_and_tombstone` | ported | The tombstone case starts from history recorded before the owner was mounted (receipts expire only there) and is checked before and after mounting. The other cases withdraw owner-issued state. |
| `events::tests::artifact_and_receipt_events_use_original_resource_versions_and_real_provenance` | ported | The journal numbers a file 1 (begin), 2 (chunk), 3 (finish) and delivers only 3; it numbers a report by rank, 4 delivered and 5 read. The event source is the journal; `client_reported` and the reporter are checked in the report itself. |
| `events::tests::backup_preserves_retention_floors_and_cursors_newer_than_restored_state_require_resync` | ported | Each restored copy gets its Session host, which history reads need. Assertions unchanged. |
| `events::tests::committed_conversation_closure_is_original_immutable_and_scoped_for_each_recipient` | ported | The Store settles only idle closure, so the room closes that way (code 0, `idle timeout`). SQLite no longer refuses UPDATE on the journal table, so immutability is checked by re-reading one unchanged fact after refused edits, a repeated check and a narrowed grant. Explicit close: `connect-service` `canonical_conversations::tests::installed_explicit_close_replays_one_verified_terminal_after_restart`. |
| `events::tests::conversation_close_records_its_real_revision_and_failed_mutations_leave_no_context` | ported | Same idle closure. No one asked for it, so it names no operation. The refused send and empty context checks are unchanged. |
| `events::tests::durable_retention_gaps_resync_but_filtered_gaps_and_duplicate_reads_do_not` | ported | Only ordinary events are pruned now, so the test appends one aged ordinary event instead of dropping a trigger and ageing all rows. |
| `events::tests::idle_expiry_drains_original_read_and_commits_one_closure_without_touching_persistent_room` | ported | The sweep no longer waits. The test checks it leaves the room open while a reader is held, that the idle lane resumes on release, and that one closure follows. |
| `events::tests::operation_progress_preserves_original_fact_state_and_is_not_a_public_room_event` | ported | Uses a native offer (accepted, preparing) and its cancellation, because SQL workers no longer advance a consultation. Bob sees only that a public Connection changed, never an operation or its name. |
| `events::tests::original_resource_versions_provenance_and_owner_correlation_survive_later_changes` | deleted | The Session owner in `connect-service` writes these facts; the Store alone cannot. Covered by the new `session_runtime::ending::tests::session_history::session_facts_keep_their_versions_source_and_private_operation_names_across_a_backup`, which asserts each fact's own revision, source and caller-only operation name. |
| `events::tests::publications::a_frozen_page_is_not_spliced_with_a_subsequent_publication_or_a_stale_stream` | ported | Signed native offer and roster publication replace SQL rows. |
| `events::tests::publications::a_lost_successor_never_revives_the_old_endpoint_or_inherits_a_media_grant` | ported | Same. |
| `events::tests::publications::only_the_explicit_retired_candidate_can_transfer_its_public_id` | ported | Same. The successor is prepared, then cancelled before any effect. |
| `events::tests::publications::the_target_must_still_be_verified_on_the_page_that_discloses_it` | ported | Same. The endpoint is withdrawn through provisioning. |
| `events::tests::queued_snapshot_pages_recheck_revocation_membership_epochs_and_hidden_items` | ported | Reads the room revision from the membership journal. |
| `events::tests::roster::journal_originals_share_snapshot_order_and_stay_in_the_issuer_and_room` | ported | Installs the Session host that history reads need. |
| `events::tests::runtime_history_retention_prunes_with_conversation_reader_held` | ported | The ephemeral store gets its journal writer and an empty Session history. The two dependent task rows stand for a prior installation, so they are written without SQL parents. |
| `events::tests::runtime_history_retention_reuses_pages_across_one_hour_boundaries` | ported | The ephemeral store gets its journal writer. |
| `events::tests::source_scope_plan_matches_visible_topology_without_rendering_connection_children` | ported | Uses a prepared native offer, and publishes the Session roster that follows the removal. |
| `events::tests::source_scope_planning_keeps_the_snapshot_byte_bound_without_rendering_children` | ported | Uses a published roster with large media instead of SQL rows. |
| `events::tests::speech_observations_are_explicit_and_membership_readmission_cannot_reopen_a_frozen_route` | ported | Bob is removed, readmitted and put back in the Session roster, so only the frozen route's audience can refuse them. |
| `journal_append::tests::one_append_runs_one_statement` | ported | The trace now holds the append alone: each kind runs in its own Store unit, inside a transaction as commands do. The other statements were the fallback transaction and a journal-order recovery read, not extra writes. The expected count is still 1. |
| `records::writer_boundary::inserting_a_record_revokes_the_original_conversation_epoch_and_drains_its_io` | ported | Room and Session come from commands; records are counted in the owner's record index. |
| `runtime_journal::tests::a_runtime_entry_commits_or_rolls_back_with_the_foreign_transaction` | ported | The other writer is now the ordered journal worker, committing or failing its own unit. |
| `session_control::tests::end_scope::active_end_authority_eliminates_the_topology_reads_but_preserves_receipt_lookup` | ported | Receipts moved into the owner's index, so the expected cost is 0 SQL reads instead of 1. The lookup is still proved live: the same question finds the receipt once a command commits under that name. |
| `session_control::tests::original_session_receipt_and_source_facts_survive_backup_and_capability_storage_failure_recovers` | deleted | Same reason. Covered by the same new `connect-service` test, which asserts that a refused write leaves no fact and can be retried, and that a restored backup replays the original outcome and keeps revision and facts. |
| `sessions::lifetime_tests::revoked_current_credential_never_becomes_terminal_cleanup_in_either_order` | ported | Session commands run in the installed Session host. |
| `tasks::tests::effect_recovery::failure_after_ordinary_mutation_rolls_back_effect_receipt_message_and_state` | ported | The injected failure hits the effect's journal fact. Also checks that no message or effect remains and the task state is unchanged. |
| `tasks::tests::effects::a_new_owner_credential_cannot_replay_work_from_a_revoked_backing_credential` | ported | Reads the effect's name from its journal fact. |
| `tasks::tests::effects::private_task_control_receipt_cannot_escape_through_core_operation_or_request_status` | product fault fixed | A task's send returned a core receipt that named its private wire request. `messages/journal.rs` now issues no core receipt for a task's send (`connect-operations.md`: task receipts stay private to that facade). |
| `tasks::tests::native_reply::a_terminal_or_revoked_task_retains_new_reply_unassigned_without_reopening` | ported | The question is asked through the task, which starts it, so the unchanged state in the revoked case is `running`, not `ready`. |
| `tasks::tests::native_reply::receipt_failure_rolls_back_message_reply_and_task_transition_then_retry_is_safe` | ported | The injected failure hits the journal fact. |
| `tasks::tests::provider_setup::conflicting_intent_other_task_and_revoked_replay_cannot_rebind` | ported | Counts origins and grants in the owner's index. |
| `tasks::tests::replies::assignment_and_consumption_roll_back_if_receipt_commit_fails` | ported | The injected failure hits the journal fact; the reply is read from the message journal. |
| `transitions::provider_sessions::tests::incoming_custody::a_held_original_candidate_survives_worker_restart_without_rebasing` | ported | Mounting already recovers the calls, so the second recovery call is gone. |
| `transitions::provider_sessions::tests::incoming_custody::held_call_cannot_narrow_into_remaining_room_after_closure` | ported | The second room closes by idle expiry; the Store settles no explicit close. |
| `transitions::provider_sessions::tests::incoming_custody::preexisting_withdrawn_route_still_prevents_new_call_from_choosing_a_room` | ported | Same. |
| `transitions::provider_sessions::tests::incoming_recovery_keeps_original_resource_and_cursor_without_creation_permission` | ported | Mounting already recovers the calls. |
| `transitions::provider_sessions::tests::mismatched_provider_receipt_cannot_bind_an_external_id_or_cleanup_capability` | ported | Reads the binding from the call journal. |
| `transitions::provider_sessions::tests::original_control_receipt_stays_immutable_while_provider_revision_and_journal_advance` | ported | The replayed receipt and every earlier fact's bytes must be unchanged after the call advances by exactly two facts. This replaces the SQL trigger check. |
| `transitions::provider_sessions::tests::unattributable_terminal_receipt_never_settles_second_call_or_releases_quarantine` | ported | Reads binding and quarantine from the call journal, and compares them again after every refusal. This replaces the SQL trigger check. |
| `transitions::provider_sessions::tests::unattributable_uncertain_receipt_stays_quarantined_without_resource_attribution` | ported | Same. |
| `transitions::tests::authority_rows::native_journal_append_uses_the_original_member_without_rendering_status` | ported | Uses a movement recorded before the owner was mounted; only those still have a SQL ledger row. |
| `transitions::tests::authority_tests::cleanup_settlement_fences_both_target_owner_and_repair_receipt_owner` | ported | Same history. The prior worker's unknown outcome is written with the product's own row change. |
| `transitions::tests::one_principal_business_id_cannot_execute_in_both_core_receipt_families` | ported | Counts messages through History and checks that each name still answers with its one original. |
| `transitions::tests::revoked_owner_does_not_make_uncertainty_unrepairable_or_grant_a_new_operator_live_commit` | ported | Same history. The revocation is the stored row plus the roster that follows it, because provisioning needs the mounted owner. |
| `transitions::tests::verified_uncertain_graph_commit_can_reconcile_local_decision_and_receipt_atomically` | deleted | It drove a SQL callback over the dropped `sessions` and `connections` tables, which production never calls. `transitions::tests::decision_journal::interrupted_and_terminal_reconcile_keep_one_original_link_each_across_restart` asserts that a public claim without evidence is refused and that a decision replays once. `connection_control::tests::handoff_roles::handoff_captured_leave_projects_after_exact_native_source_retirement_without_adopting_new_incarnations` asserts that captured local evidence commits result and role together, that stale state commits nothing, and that replay adds no event. |

## Security checks whose fixture stopped before the check

These 11 tests now reach the check they name. Each proof broke the product in a
scratch copy; the same binary passes with the break switched off.

| Test | Setup now | Break that makes it fail |
| --- | --- | --- |
| `lifetime_wake::the_admitted_session_withdrawal_is_latched` | The unrelated endpoint is withdrawn through its real command first (all five wake tests); then a real leave | The offer stops listening to the member: no wake within one second. |
| `lifetime_wake::pending_offer_tracks_the_entire_admitted_session` | same, then a real role change of another member | Same break. Ignoring only the role listener does not fail it, because the member listener also wakes. |
| `lifetime_wake::only_the_exact_credential_revocation_is_latched` | same, then `Store::revoke` | The offer stops listening to the credential: no wake. Ignoring the credential in `current()` also fails it. |
| `lifetime_wake::only_the_exact_endpoint_withdrawal_is_latched` | same, then the offer's own endpoint | The offer stops listening to the endpoint: no wake. Ignoring the endpoint in `current()` also fails it. |
| `lifetime_wake::retirement_wakes_even_an_unpolled_or_late_listener` | same, then the offer is retired | The offer stops listening to its own retirement: no wake. |
| `session_control::tests::identity_invitation_cannot_join_unadmitted_members_or_bypass_recipient_ceilings` | Session host installed | Recipient limit removed from invite admission: the invitation succeeds. |
| `session_control::tests::identity_invitation_uses_only_current_membership_epoch_after_readmission` | Session host installed | Removed members still resolve: the invitation succeeds. |
| `session_control::tests::current_recipient_ceiling_cannot_end_other_participants_and_unknown_codecs_do_not_admit` | Session host installed | Recipient limit removed from ending: the end succeeds. The codec half checks the test host's copy of the service rule, not the service. |
| `session_control::tests::invitation_aliases_cannot_duplicate_a_participant_or_assert_the_caller` | Session host installed | The Store now refuses the duplicate with `invalid-request`. Over the signed transport the service still answers `forbidden`: `store_error` in `connect-service/src/peer_authority.rs` keeps only a few admission codes. Removing the check from both admission and the Session roster lets the duplicate, or the caller, in and fails the test. Removing either one alone does not. |
| `transitions::tests::process_crashes_cover_durable_boundaries_without_duplicate_callbacks_or_partial_local_commit` | A child process runs a real consultation and dies at each step | No recovery at reopen; a dropped commit; or a begun effect settled as never begun (in recovery and in the journal's own check). |
| `transitions::tests::process_crashes_keep_cancellation_evidence_reconciliation_and_cleanup_atomic` | A child process dies around each decision | No recovery at reopen. |

## Red until the signed invite path is fixed

`connect-server`, target `gate6_canonical_runtime`:
`auxiliary_clauses::production_auxiliary_session_identity_targets_keep_current_authority_and_original_intent`
fails at the signed duplicate invitation, so its later checks do not run. The
test and the contract both require `invalid-request`. On the signed path the
Store refuses the duplicate during peer admission, and `store_error` in
`connect-service/src/peer_authority.rs` turns every code it does not list into
a plain authority refusal, so the reason is lost. This cause was found by
reading the code. The fix belongs to the work that owns the invite path.

## Principals created before a Session owner is mounted

Decision: no stricter check. In a Store with no Session owner mounted, the
older code that creates or changes identities, credentials, endpoints and keys
still writes to SQL. Requiring an owner there would not break setup, because no
production caller reaches that code. It would only cost tests:
`Store::initialize(` appears 203 times in 131 files. This finding comes from
reading the callers, not from a run.

| Caller | Kind | Owner |
| --- | --- | --- |
| `cli/init.rs` `initialize_fresh`, whose Store `first_run/mod.rs`, `presence.rs` and `connected_app_init.rs` use | first-run setup | mounted first |
| `cli/canonical_init.rs` `populate` | first-run setup | mounted first |
| `canonical.rs` `prepare_ephemeral_operator` | first-run setup | mounted earlier, when the runtime is restored |
| `cli/agent_access/identity.rs` | offline tool | mounted first |
| `main.rs` connector commands, `cli/vapi_task.rs` | offline tool | mounted first; they create routes and jobs, not principals |
| `connect-service/src/provisioning.rs`; server transports `provisioning.rs`, `credential_issuance.rs`, `user_delegation.rs`, `enrollment.rs` | live server | mounted |
| `credential_installation.rs`, `examples/provision-app` | HTTP client | opens no Store |
| `Store::revoke`, `record_identity_durable_keys` | tests only | no production caller |
