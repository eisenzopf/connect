# Service and server test port

These 34 library tests failed because their setup used a retired standalone
Store path. Production runs a Session on state that the Rust runtime owns and
its journal records. Each test was decided on evidence:

- **Ported**: the behaviour is still in the product. The setup now uses the
  production path and the assertions are kept, or restated for the new journal
  where the old record type no longer exists. Every restatement is described.
- **Product fault, fixed**: the port exposed a fault, and this change fixes it.
- **Product fault, open**: the setup is ported and the assertion is unchanged.
  The test still fails, and the fault is described below.

No test was deleted. One test was added. All results are from local macOS
arm64. Nothing here was run on Linux.

"Host" below means `durable_open::test_session_host`: a real `Service` with its
canonical runtime and an activated Session journal, started before the first
Conversation is created.

## Session end (ALIGN-008)

The old tests looked for a `DeviceSignal` effect row and `operation.*` notices.
A Session end now writes a private Admission and Attempt, then one public
Settlement. The write counts are asserted on those facts.

| Test | Decision | Reason |
| --- | --- | --- |
| `end_dispatch::end_dispatch_replay_checks_the_current_command_and_frozen_audience` | Ported | Same replies and refusals. "Two notices with this record ID" became "one Admission, one Attempt, one Settlement addressed to the frozen audience, one ended event, no operation notices". |
| `end_dispatch::core_busy::end_dispatch_retains_an_unknown_before_the_first_slot_and_allows_siblings` | Ported, restated | Core is now read before the end is issued, so a busy Core refuses and records nothing; it no longer leaves an unknown. The unknown is now produced by losing the release witness after the issue. The Session stays fenced, is dispatched once, and a sibling can still end. |
| `end_dispatch::queued::end_dispatch_cannot_publish_after_issuer_removal_during_join` | Product fault, fixed; expectation changed | See "Fixed faults" 1 to 3. The old test expected the outcome to stay `Unknown` and the Session to stay fenced. The contract (`contracts/connect-operations.md`, OPS-006) records a known observation after withdrawal. The test now expects one Settlement, and that the removed issuer never sees it, even after rejoining. |
| `end_dispatch::queued::end_dispatch_completes_after_another_member_is_removed_during_join` | **Added** | Covers the wider half of the same fault: removing somebody else also lost the result. The waiting call gets 403, and the same ID sent again returns the one original. |
| `end_dispatch::queued::competing::end_dispatch_fence_blocks_a_distinct_end_before_mutation` | Ported, restated | A competing end now waits for the first decision instead of failing at once. It is still refused with 403 or 409, changes nothing and claims no original. |
| `end_dispatch::queued::competing::end_dispatch_fence_blocks_late_peer_acceptance_before_mutation` | Ported, restated | As above, for a late acceptance. |
| `end_dispatch::same_id::same_id_waiter_recovers_the_original_when_the_session_closes_during_admission` | Ported, restated | The waiter enters through HTTP while the first call joins its release. All calls return one answer from one dispatch. |
| `ending::tests::receipt::end_dispatch_lost_commit_receiver_keeps_one_undelivered_signal_fenced` | Ported, restated | The worker is stopped after the private issue commits. The pair stays, no end is dispatched, and neither the same ID nor another can issue again. The old test read the saved original back as `committing`; a private issue has no public record, so the same ID is refused. |

## Authorization, revocation and expiry

| Test | Decision | Reason |
| --- | --- | --- |
| `event_tests::event_wait_reauthorizes_before_delivering_after_membership_removal` | Ported | Host setup. Assertions unchanged. |
| `tasks::tests::revocation_during_wait_is_rechecked_before_returning_events` | Ported | Host setup. Assertions unchanged. |
| `messages::authority_tests::cancelled_handler_retains_authority_until_uncancellable_store_work_settles` | Ported | Host setup. The concurrent revocation enters through the serving Store, because a second Store cannot decide credentials for a running installation. |
| `credential_binding::tests::signed_principal_requires_the_admitted_bearer_floor_assurance_and_lifetime` | Ported | Host setup. Assertions unchanged. |
| `session_bindings::tests::native_resource_projection_checks_origin_binding_and_current_authority` | Ported | Host starts before the Conversation. Assertions unchanged. |
| `canonical_media::owner_program::credential::tests::retained_telephone_rotation_requires_an_enrolled_live_edge_and_grants_no_packets` | Ported | The product was right. Routes are published only by an owner turn, and the test mutated a bare `Session`. It now uses `Runtime` turns. Assertions unchanged. |
| `session_runtime::membership_journal::tests::expiry_before_admission_never_opens_a_session` | Ported, expected code changed | The refusal is now `Deadline`, not `Unavailable` (commits f824bdeab and 780fb22ec made that distinction on purpose). No Session is opened. |
| `replace_recovery::tests::owner_scope::recovery_rejects_a_key_whose_conversation_differs_from_the_accepted_source` | Ported | Admission can no longer create the mismatch, so the test writes the damaged record below it. Recovery must still reject it. |
| `replace_recovery::tests::owner_scope::two_callers_reusing_a_public_id_keep_distinct_runtime_reholds_and_journal_entries` | Ported | Uses the installation's own binding and reopens it as the next process. Assertions unchanged. |
| `cli::agent_access::tests::identity_setup_replays_original_receipt_and_denies_conflict_or_non_admin` | Ported | Offline setup takes the installation lock, so the fixture closes its Store first. The identity is now compared once, after the replay and the conflict; the byte-for-byte snapshot comparisons after each step are kept. |

## Records

| Test | Decision | Reason |
| --- | --- | --- |
| `canonical_records::tests::durable_record_reopens_exact_bytes_manifest_and_local_selector_scope` | Ported | The backup is served by its own runtime with its installation file, as a restore does. Assertions unchanged. |
| `canonical_records::tests::durable_read_retains_cross_process_custody_until_delivery_drop` | Ported, restated | A second process may write only when it owns the installation. It reports `installation-busy` while the runtime lives, `authority-busy` while the read is held, and `deleted` after the read is dropped. The old test inferred blocking from a child that had not exited. |
| `canonical_records::tests::record_context_deleted_bytes_invalidate_copied_selection_before_export` | **Product fault, open** | Open fault A. |
| `canonical_records::tests::record_context_chat_custody_blocks_erasure_and_changed_record_starts_fresh_memory` | **Product fault, open** | Open fault A. |
| `canonical_records::tests::record_context_shares_ready_and_future_records_with_original_revocation_and_no_new_mutation_rights` | **Product fault, open** | Open faults C and D. |

## Events, waits and other setup

| Test | Decision | Reason |
| --- | --- | --- |
| `event_tests::event_catchup_requeries_the_journal_after_missing_or_duplicate_wake_hints` | Ported | Host setup. Assertions unchanged. |
| `event_tests::closing_a_physical_peer_cancels_both_journal_and_observation_waits` | Ported | Host starts before the Conversation. Assertions unchanged. |
| `tasks::tests::commit_between_task_catchup_and_wait_is_not_lost_for_owner_or_grant` | Ported | Host setup. Assertions unchanged. |
| `tests::commit_between_catchup_and_wait_is_not_lost` | Ported | Host setup. Assertions unchanged. |
| `session_bindings::tests::native_video_grant_admits_exact_profile_and_rejects_duplicate_unsupported_streams` | Ported | Host starts before the Conversation. Assertions unchanged. |
| `canonical_session_decisions::tests::legacy_application_profile_cannot_dispatch_new_invitation_decisions` | Ported | Host starts before the Conversation. Assertions unchanged. |
| `canonical_sessions::http_projection_tests::actual_model_busy_scalar_wait_yields_and_initializer_keeps_live_terminal_and_missing_distinct` | Ported | Host setup. Assertions unchanged. |
| `canonical_session_lifecycle::reconnect::tests::a_dropped_terminal_notification_releases_only_a_confirmed_closed_owner` | Ported | The runtime now retires the cancelled slot itself. The test waits for that, then projects the stale owner it needs. Assertions unchanged. |
| `canonical_media::tests::mixer_writer::actual_mixer_releases_store_reader_before_writer_budget_when_retained_service_callback_is_queued` | Ported | Opens a Store that owns its installation. Assertions unchanged. |
| `vapi_observer::tests::cancelling_observer_drain_does_not_detach_the_receiver` | Ported | Host setup. Assertions unchanged. |
| `vapi_observer::tests::teardown_drains_queued_transcripts_and_records_missing_report` | **Product fault, open** | Open fault B. |
| `vapi_observer::tests::queued_provider_report_is_not_replaced_by_missing_status` | **Product fault, open** | Open fault B. |

## Fixed faults

1. **A removal discarded a completed end.** One decision approved both the
   issue and the settlement of an end. Removing any audience member set it to
   refused, so an end that had already released its devices could not be
   recorded until a restart. The settlement now has its own decision
   (`connect-session-runtime/src/membership/lifecycle/staging.rs`).
2. **A withdrawn caller could get 503 instead of 403.** The result was read
   before the caller's right to see it was checked. It is now checked before
   and after the read (`connect-service/src/canonical_sessions.rs`).
3. **A Session that ended during a removal kept its slot.** The slot cannot be
   released while a removal is open, and nothing tried again once the removal
   finished. The removal now releases it
   (`connect-service/src/session_runtime/membership_journal/withdrawal.rs`).

## Open faults

All four are in `connect-store` production code, which this change did not edit.

- **A. A deleted record disappears from context.** `records/read.rs`
  `availability` returns `Unavailable` once the object is gone, so
  `records/objects/read_index.rs` `event` no longer matches the `Ready` notice
  and drops the item. `docs/developer/record-context.md` requires a reference
  with state `deleted`, and `contracts/connect-records.md` requires a tombstone.
- **B. Voice items lose their kind in context.** `context/installed.rs` `view`
  sets `kind: "message"` for every message candidate. The event projection in
  `messages/journal/read.rs` uses the observation's label (`voice_transcript`,
  `voice_outcome`, `voice_context_status`). The append itself succeeds.
- **C. Sharing a Session does not cover a record finished later.** The audience
  check for a record knows only the sources that existed when the share was
  made. `docs/developer/record-context.md` says a Session share keeps the
  shared record floor.
- **D. A share right after a membership change can be refused.** Until the
  runtime republishes the Session, `runtime_membership.rs` `inspect_for`
  answers `forbidden`, which is final, instead of `authority-busy`, which can
  be retried. It is intermittent.

## Known limits

- The call that is waiting when the roster changes always gets 403, even if the
  caller keeps their rights. Sending the same ID again returns the original.
- A settlement is still refused after its own deadline has passed.
- `session_runtime/ending/{dispatch,entry,local,routing,observation}.rs` has no
  production callers. Only tests use it.

## Proof that the guard tests can fail

Each rule was broken in a scratch copy, never in this tree. Every test passed
there with no break, then failed with the break shown.

| Test | Break that made it fail |
| --- | --- |
| `end_dispatch_cannot_publish_after_issuer_removal_during_join` | Three separate breaks: settlement uses the issue decision again; the right to see the result is not checked; the slot is not released after the removal |
| `end_dispatch_completes_after_another_member_is_removed_during_join` | Two separate breaks: settlement uses the issue decision again; the slot is not released after the removal |
| `end_dispatch_fence_blocks_a_distinct_end_before_mutation`, `end_dispatch_fence_blocks_late_peer_acceptance_before_mutation`, `same_id_waiter_recovers_the_original_when_the_session_closes_during_admission` | Commands do not wait for the end in progress |
| `end_dispatch_retains_an_unknown_before_the_first_slot_and_allows_siblings` | A lost release witness is ignored |
| `end_dispatch_lost_commit_receiver_keeps_one_undelivered_signal_fenced` | The outstanding issue is forgotten, so another end is accepted |
| `end_dispatch_replay_checks_the_current_command_and_frozen_audience` | Wrong expected value: one membership epoch in the audience is off by one |
| `event_wait_reauthorizes_before_delivering_after_membership_removal` | The wait does not authorize again |
| `revocation_during_wait_is_rechecked_before_returning_events` | The wait does not authorize again |
| `cancelled_handler_retains_authority_until_uncancellable_store_work_settles` | Authority is dropped early |
| `signed_principal_requires_the_admitted_bearer_floor_assurance_and_lifetime` | Principal and scope are not checked |
| `native_resource_projection_checks_origin_binding_and_current_authority` | Issuer, tenant and expiry are not checked |
| `retained_telephone_rotation_requires_an_enrolled_live_edge_and_grants_no_packets` | A withdrawn direction still counts as selected |
| `expiry_before_admission_never_opens_a_session` | The deadline is extended by 60 seconds |
| `recovery_rejects_a_key_whose_conversation_differs_from_the_accepted_source` | The mismatch is ignored |
| `two_callers_reusing_a_public_id_keep_distinct_runtime_reholds_and_journal_entries` | The derived ID ignores the caller |
| `identity_setup_replays_original_receipt_and_denies_conflict_or_non_admin` | Setup ignores the request ID |
| `durable_record_reopens_exact_bytes_manifest_and_local_selector_scope` | Record scope is not checked |
| `durable_read_retains_cross_process_custody_until_delivery_drop` | A delete takes only a read fence |
| `legacy_application_profile_cannot_dispatch_new_invitation_decisions` | The profile check is off |

Some breaks were not noticed by the test they were tried on:

- `end_dispatch_replay_checks...` still passes with the final result-visibility
  check off, because admission refuses its revoked callers first. Its refusals
  were therefore not shown to fail; only its audience check was.
- The two competing-command tests still pass when only the writer's own
  competing-end check is skipped, because the wait and the ended state refuse
  them too.
- `core_busy` and the lost-commit test still pass when the interrupted-end hold
  is skipped, or when a slot may be released before its terminal commit. Other
  fences cover those cases.

The five tests with open faults have no such proof, because they do not pass.
The remaining ported tests check waits and setup, and were not broken on purpose.

## Results

Final build, local macOS arm64:

- The 34 tests and the added one, each run alone: 30 passed, 5 failed (open faults).
- `connect-service` library, `--test-threads=6`: 996 passed, 4 failed, 1 ignored.
  Three failures are the open record faults. The fourth,
  `canonical_runtime::packet_observers::physical_cold_reopen_closes_its_pending_batch_without_async_custodian_progress`,
  is load-sensitive; it passed three times out of three when run alone.
- `connect-server` library: 171 passed, 2 failed (open fault B).
- `connect-session-runtime` library: 309 passed, 0 failed.
