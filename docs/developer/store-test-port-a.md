# Store tests moved off the retired replacement path (part A)

These 39 `connect-store` library tests drove SQL setup that the product no
longer uses. The installed Session owner now holds this state in Rust and in
the journal. Names below are under `connection_control::tests::`.

A test was deleted only when it drove the Store-only replacement path. Every
installed Store refuses that path (`standalone_replacement` and
`replacement_route` in `crates/connect-store/src/session_media.rs`), and
`writer_before_replacement_mount_refuses_standalone_work_and_preserves_the_pair`
checks the refusal. Each deleted row names passing tests of the same behaviour.

The tests are not named in `connect-top-down-validation.csv`. By topic, the
native offer, budget and revocation tests belong to ALIGN-011, the private
provider and consultation tests to ALIGN-012, and the replacement tests to
ALIGN-051.

## Kept

| Test | Decision | Reason |
| --- | --- | --- |
| `consultation_audiences::credential_refresh::private_credential_stage_preserves_original_scene_and_fences_exact_revoke_or_abort` | ported | The second key binding is issued by the signing-key command and the revocation by the credential command. All media assertions are unchanged. |
| `leaving_one_participant_fences_only_their_preparing_slots_and_preserves_original_receipts` | ported, one storage assertion replaced | The roster now fences a prepared slot; no slot row is rewritten. The test takes each slot's place through `prepare_offer`, as a signed offer does. After the leave the two places of the leaver are withdrawn and cannot be taken again, and the other participant's can. The old assertion that two rows read `retiring` at generation 2 has no counterpart: the rows stay `preparing` (see "Open"). |
| `native_stream_authority::dtmf::native_dtmf_attempt_cannot_be_completed_with_a_media_or_descriptor_receipt` | ported | The installed Session signal owner issues the attempt. Its public record exists after the recipients are frozen, so the test freezes them first. |
| `native_stream_authority::flow_facts::activation::session_activation_excludes_retired_foreign_runtime_and_revoked_ready_sources` | ported, one mode dropped | Asks the seam the Session owner starts from, `observed_session_offers`. The `recipients` mode is gone because a credential's recipients are fixed when it is issued; `device` and `endpoint` withdrawal are added. The Session's own counting rule is `start_counts_current_participant_epochs_not_the_number_of_ready_devices`. |
| `native_stream_authority::flow_facts::reconnect_current_pending_offer_preserves_session_after_grace_until_permission_is_revoked` | ported, moved to `native_wire::session_dispatch::lifetime_wake` | The Store no longer ends the Session at the end of the grace; the Session runtime does. The Store half (a real signed offer, a real key revocation) is this test. The deadline half is the new `connection::tests::custody::only_a_current_unexpired_offer_defers_reconnect_expiry` in `connect-session-runtime`. |
| `native_stream_authority::flow_facts::reconnect_revoked_credential_ceiling_endpoint_and_stale_runtime_cannot_extend_grace` | ported, moved to `native_wire::session_dispatch::lifetime_wake` | As above for credential, permission and endpoint. A stale runtime is the last assertion of the new Session runtime test: a restored Session holds no earlier negotiation. |
| `native_stream_authority::queued_capture::immutable_endpoint_intent_and_exact_replay_preserve_original_pcm_grant_until_real_revoke` | ported, moved to `signal_fixture::movement` | Uses the installed controller admission in place of the standalone replacement. |
| `native_wire::native_split_budgets_admit_one_cancel_receipt_and_preserve_unknown_cleanup_fanout` | ported | Reads usage from the Rust budget. The admission needs the same 13 facts (14 when started); 12 is now also shown to be refused. After an uncertain cancel four cleanup facts are held, one for each recipient, where the row ledger held five. The test now also runs the cleanup inside exactly that allowance. |
| `private_provider::initialization_failure_receipt_survives_source_revocation_and_rolls_back_recording_failure` | ported | The write failure is injected in the journal, and the credential is revoked by command. |
| `private_provider::private_context_receipt_keeps_original_native_generation_and_private_audience` | ported | The device really retires. Found fault 1. |
| `private_provider::private_provider_captured_delivery_survives_revocation_but_cannot_authorize_new_transcripts` | ported | Revocation by command. |
| `private_provider::private_provider_final_transcripts_keep_original_audience_and_never_enter_public_provider_memory` | ported | The append count and the recipients are read from the journal. Found fault 2. |
| `private_provider::private_provider_opaque_memory_and_new_transcripts_require_current_history_recipient_policy` | ported, one mode replaced | A credential's recipients cannot change after issue. The two policies that can are tested: the context permission and the listener's history share. |
| `replacement_sources::replacement_preparation_refuses_swapped_foreign_and_revoked_physical_origins_despite_valid_control` | ported, moved to `signal_fixture::movement` | Uses `runtime_controller_membership` and the current media reads. |
| `replacement_sources::video_restore::original_video_restore_read_refuses_foreign_duplicate_and_newly_revoked_publishers_without_effects` | ported | Revocation by command. |

## Deleted

| Test | Decision | Covering tests |
| --- | --- | --- |
| `replacement_sources::allocation::replacement_allocation_cannot_upgrade_a_binding_only_fence_or_borrow_revoked_source` | deleted | connect-store: `a_binding_only_proof_cannot_become_a_replacement_target` (new); connect-server `behaviour_connection_replace`: `replace_source_revoked_before_readiness_never_completes_or_lends_its_place` (new) |
| `replacement_sources::allocation::resource_begin::guards::immutable_allocation_unknown_receipt_drains_real_io_and_replays_without_new_mutation` | deleted | connect-service: `a_finish_that_fails_is_retried_with_the_same_handle_until_it_commits`; connect-store: `real_credential_writer_drains_pcm_io_and_cannot_revive_original_queued_epoch` |
| `replacement_sources::candidate::pending_candidate_claim_preserves_original_receipt_and_requires_attributed_retirement_before_fresh_ticket` | deleted | connect-server `behaviour_connection_replace`: `a_pending_candidate_is_retired_once_then_activated_under_its_public_id` |
| `replacement_sources::commit::active_recovery::successor_retires_established_replacement_without_rewriting_receipt_or_reviving_authority` | deleted | connect-server `behaviour_connection_replace`: `public_target_revoked_after_install_before_projection_replays_one_stopped_move`; connect-server `behaviour_connection_replace`: `replace_completed_result_survives_restart`; connect-service: `a_lost_private_projection_preserves_the_issued_cut_until_the_exact_target_stops` |
| `replacement_sources::commit::positive_capture::committed_successor_same_handle_alias_keeps_epoch_through_ordinary_then_revokes_on_cleanup` | deleted | connect-session-runtime: `release_of_a_published_incumbent_cannot_retire_its_live_successor` (extended) |
| `replacement_sources::commit::private_successor::private_successor_old_key_cannot_authorize_new_physical_owner_or_revoke_its_independent_grant` | deleted | connect-server `behaviour_connection_replace`: `replace_successor_keeps_its_own_grant_when_the_old_credential_is_revoked` (new); connect-session-runtime: `a_private_replacement_cannot_extend_the_incumbents_authorized_audience` |
| `replacement_sources::commit::replacement_actual_absence_cleanup_is_exact_historical_and_idempotent_after_target_revoke` | deleted | connect-service: `a_lost_private_projection_preserves_the_issued_cut_until_the_exact_target_stops`; connect-server `behaviour_connection_replace`: `public_target_revoked_after_install_before_projection_replays_one_stopped_move` |
| `replacement_sources::commit::scene_unary::final_admission::same_started_writer_readmission_revokes_exact_old_epoch_without_sql_mutation_and_fresh_read_recovers` | deleted | connect-store: `real_credential_writer_drains_pcm_io_and_cannot_revive_original_queued_epoch`; connect-store: `rollback_preserves_but_commit_fences_before_the_writer_returns` |
| `replacement_sources::commit::scene_unary::runtime_parity::a_withdrawn_receive_permission_narrows_the_owner_cut_but_not_the_store_audience` | deleted | connect-session-runtime: `a_private_replacement_cannot_extend_the_incumbents_authorized_audience`; connect-session-runtime: `a_policy_receive_withdrawal_during_the_cut_fences_the_successor_now`; connect-session-runtime: `observer_replacement_moves_only_the_held_receive_edge_and_never_opens_a_sender`; connect-service: `every_path_narrows_through_the_replacement_activation` |
| `replacement_sources::commit::terminal_retirement::replacement_cleanup_finishes_original_fenced_session_end_and_leave_after_target_revoke` | deleted | connect-service: `end_joins_only_the_issued_target_after_stopped_or_unobserved_publication`; connect-session-runtime: `terminal_session_fences_media_but_preserves_each_offer_until_exact_release`; connect-server `behaviour_connection_replace`: `candidate_cleanup_still_records_an_actual_participant_departure` |
| `replacement_sources::custody::replacement_preflight_retry_refuses_cancelled_or_revoked_original_authority` | deleted | connect-store: `installed_replacement_reads_hold_the_exact_grant_without_borrowing_the_writer`; connect-service: `cancellation_queued_before_the_worker_starts_prevents_private_attach`; connect-service: `replacement_admission_validates_session_tenant_and_live_credential` |
| `replacement_sources::custody::replacement_preparation_captured_fact_survives_cancel_and_revoke_without_media_or_role_claim` | deleted | connect-service: `success_writes_accept_one_committing_attempt_and_one_finish`; connect-service: `an_uncertain_reservation_settles_a_cancel_or_expiry_only_after_its_own_ack`; connect-server `behaviour_connection_replace`: `cancelled_candidate_preserves_the_same_terminal_record_and_revision_after_restart` |
| `replacement_sources::custody::reserved_control_read_rechecks_withdrawn_original_policy_after_file_wait` | deleted | connect-store: `mounted_read_refuses_an_in_progress_publication_and_a_crossing_revocation`; connect-service: `revocation_seen_by_the_fresh_check_stops_the_switch`; connect-service: `current_revocation_after_contention_is_not_retried`; connect-service: `fresh_ready_authority_refuses_revocation_after_busy_without_reusing_previous_proof` |
| `replacement_sources::public_video_ledger::runtime_issuer::closed::closed_issuer_historical_cancel_revoke_expiry_marks_unbound_once_without_binding_or_permission_renewal` | deleted | connect-server `behaviour_connection_replace`: `allocation_only_stop_rolls_back_before_a_required_departure_writer`; connect-service: `expired_target_at_the_issued_cut_can_only_complete_a_witnessed_stopped_history` |
| `replacement_sources::public_video_ledger::runtime_issuer::ready_peer::not_submitted::typed_cleanup_real_generic_expiry_recovery_then_owned_negative_survives_cancel_revoke_and_original_expiry_without_new_grant` | deleted | connect-server `behaviour_connection_replace`: `started_candidate_stop_settles_while_the_last_route_writer_is_queued`; connect-service: `a_deadline_finishes_failed_expired` |
| `replacement_sources::public_video_ledger::runtime_issuer::ready_peer::public_ready_peer_fresh_read_rechecks_withdrawn_source_while_same_marker_replay_is_only_masked_current_target_metadata` | deleted | connect-server `behaviour_connection_replace`: `replace_target_revoked_before_readiness_never_completes_and_call_continues`; connect-server `behaviour_connection_replace`: `replace_source_revoked_before_readiness_never_completes_or_lends_its_place` (new); connect-service: `command_replay_after_publication_and_eviction_returns_the_same_record_without_a_second_cut` |
| `replacement_sources::public_video_ledger::runtime_issuer::ready_peer::receipt_ready_matches_the_original_allocation_only_for_the_verified_signed_track` | deleted | connect-service: `a_fresh_decoder_marker_never_changes_the_original_offer`; connect-service: `receipt_covers_only_the_exact_frozen_video_track_and_local_receiver_instance` |
| `replacement_sources::public_video_ledger::runtime_issuer::runtime_issuer_sql_busy_foreign_and_actual_cancel_revoke_expiry_never_invoke_runtime_or_mint_phase` | deleted | connect-service: `a_lost_private_projection_preserves_the_issued_cut_until_the_exact_target_stops`; connect-service: `a_failed_cut_begin_applies_no_cut`; connect-service: `refused_without_permission_writes_nothing` |
| `replacement_sources::start::scene_snapshot::private_scene_revoked_original_source_remains_refused_and_epoch_expires_at_earliest_fact` | deleted | connect-store: `real_credential_writer_drains_pcm_io_and_cannot_revive_original_queued_epoch`; connect-store: `witness_expires_and_cannot_survive_installation_retirement` |
| `replacement_sources::telephone::runtime::media::continuation::commit::signal::audience::retained::retained_established_sip_return_completion_does_not_confuse_withdrawn_receive_right_with_departure` | deleted | connect-service: `staged_sip_programme_stays_dormant_and_only_switches_current_retained_directions` |
| `replacement_sources::telephone::runtime::media::continuation::commit::snapshots::staged_sip_control_distinguishes_record_contention_from_revoked_unprojected_route` | deleted | connect-service: `issued_sip_result_after_end_or_candidate_fence_releases_only_the_original_cut`; connect-server `behaviour_telephone`: `staged_sip_programme_uses_exact_retained_scope_and_remains_dormant_before_cut`; connect-server `behaviour_telephone`: `a_member_revoked_between_mute_and_activation_refuses_the_transfer` |
| `replacement_sources::telephone::runtime::media::continuation::commit::telephone_route_publication_refuses_revoked_authority_and_retires_only_the_pending_original` | deleted | connect-service: `a_physical_cut_without_a_receipt_detaches_only_the_issued_successor_and_waits_for_cleanup`; connect-media: `publication_completes_once_with_current_signal_authority`; connect-media: `cleanup_settles_only_the_exact_absent_generation_once` |
| `replacement_sources::telephone::runtime::telephone_runtime_new_write_interval_refuses_revoked_route_credential` | deleted | connect-server `behaviour_telephone`: `route_credential_revoked_while_ringing_never_completes_and_the_call_continues` |
| `replacement_sources::telephone::telephone_replacement_preparation_rejects_changed_policy_and_revoked_endpoint` | deleted | connect-store: `a_revoked_endpoint_ends_its_prepared_target` (new); connect-media: `every_route_check_refuses_on_its_own`; connect-media: `an_allocated_target_must_match_what_allocation_recorded` |

## Product faults these tests found, now fixed

The accepted contracts settle both (`contracts/connect-audiences.md`, the
context family notes in `contracts/openapi-context.json`, and
`private-provider-context.md`). The added tests are in
`private_provider/readers.rs`.

1. **A private consultation's context receipt was missing from
   `context_deliveries` and from the view's count.** The owner and the
   consultant of the original pair now each read it, at the exact identity,
   Participant and membership epoch, with a credential that may reach the other
   party. A private receipt lies directly after the public receipts that its
   journal entry follows. It takes no public position, so the caller on hold
   sees no receipt, count or gap in a cursor. The index by reader is rebuilt
   from the same journal fact; no stored format changed.
2. **A person's own context view omitted their private transcripts.** The view
   now lists and counts them at the reader's own membership epoch. A view with
   a recipient or a delegate, a task's view and an AI's own view still exclude
   them. The provider that supplies these transcripts requires an AI
   consultant, so no Store test can produce a human consultant's transcript.
   That case is covered by the index both parties share and by the rule for who
   counts as a person.

## Open

- After a participant leaves, their never-opened prepared slots still read
  `preparing` in the connection view. The slots carry no authority. Whether they
  should be shown as retiring, and released from the connection limit, is not
  settled by a contract row.

## Proof that the kept tests can fail

Each rule was switched off, one at a time, in a scratch copy of the product
code. With no rule switched off the same binary passes the test.

| Rule removed | Tests that then failed |
| --- | --- |
| Credential pins report a revocation | both `reconnect_*` tests, `session_activation_excludes_*` |
| A revoked grant is refused on a media or provider read | `original_video_restore_read_refuses_*`, `replacement_preparation_refuses_swapped_*`, `private_provider_captured_delivery_*` |
| A revocation retires the packet epoch | `private_credential_stage_*`, `immutable_endpoint_intent_*` |
| An endpoint withdrawal ends its generation | `reconnect_revoked_*`, `session_activation_excludes_*`, `a_revoked_endpoint_ends_its_prepared_target` |
| A departed member loses their place | `leaving_one_participant_*` |
| Provider memory is checked against current history | `private_provider_opaque_memory_*` |
| Private transcripts stay out of the public message index | `private_provider_final_transcripts_*` (at its privacy assertion) |
| A person's view reads, counts and limits their private transcripts | `private_provider_final_transcripts_*`, `a_person_recalls_*`, `a_later_membership_epoch_recalls_*` |
| Tasks, delegates, AI members, other members and later epochs do not read private transcripts | `a_person_recalls_*`, `a_later_membership_epoch_recalls_*` |
| A private receipt is listed, counted, limited and placed by its journal entry, live and after a restart | `private_context_receipt_*`, `private_receipts_page_*`, `a_view_counts_*` |
| Tasks, other members and later epochs do not read a private receipt, and no cursor shows a gap | `private_receipts_page_*`, `a_view_counts_*`, `a_later_membership_epoch_reads_*` |
| The failure receipt does not need the revoked credential | `initialization_failure_receipt_*` |
| The offer reserves one more fact than its recipients | `native_split_budgets_*` |
| Only a data command can report `queued` | `native_dtmf_attempt_cannot_be_completed_*` |
| A pending offer needs current proof | `only_a_current_unexpired_offer_defers_reconnect_expiry` |
| A retired route's witness ends | `release_of_a_published_incumbent_cannot_retire_its_live_successor` |

`a_binding_only_proof_cannot_become_a_replacement_target` still passed with
`runtime_target_witness`'s own check removed, because a second check refuses the
same proof. No single removal made it fail. The same call with the signed offer
succeeds in the test. The two new `behaviour_connection_replace` tests were not
run against changed product code.

## Second part: checks whose setup stopped too early

These 26 tests stopped in their setup, so the security check they are named for
never ran. Each now reaches its original assertion on the Session-owned path.
None was deleted. One of them, `native_dtmf_attempt_cannot_be_completed_*`,
was already ported in the first part above; its proof is repeated here. Names are under `connection_control::tests::` unless shown.

| Tests | Why the setup stopped | What changed |
| --- | --- | --- |
| `native_stream_authority::dtmf::*` (9) and `dtmf_gateways::*` (11) | The source or call was never registered with the Session owner, so every signal was refused as `forbidden`. | The fixtures register the real signed offer and answer the real telephone call. Evidence is read from the sealed journal facts instead of the retired tables. |
| `data_gate_capture::permit::*` (2) | The tests opened a permit on SQL rows. The Session owner writes the command to its journal, so those rows do not exist. | The tests drive the journal commit: a record Reader, another installation, a foreign SQL writer and a failed append each leave the file unchanged, and forged observations are refused. |
| `readmission_of_the_same_publisher_*` | The Session roster was not republished after the member was removed and added again. | The fixture republishes it, as the owner does. |
| `only_the_committed_target_owns_a_role_*` | An SQL role update changed no row. | The role is changed by the Session command. |
| `cold_selection_reads_and_events_*` | Hand-written journal rows never entered the owner's ledger. | The acceptances are written by the owner's writer. The roster is republished after readmission. |
| `enrollment::tests::held_peer::another_current_device_and_key_*` | A second key on an enrolled credential no longer resolves at all. | The second key has its own credential, which is shown to work. A third key that claims the enrolled credential is refused too. |

### Expected results that differ from the retired path

- A signal's first record is `preparing`, because its recipients are frozen with
  its admission. A changed replay is refused as `conflict` at admission.
- A stale `expected_revision` is refused as `conflict` and leaves no record. The
  retired path stored a failed operation.
- A second freeze under the same lease is refused. An unknown or open signal does
  not block another one.
- A signal that was never issued before a restart is `interrupted`, as
  `contracts/native-signals-profile.md` states, not `failed`.
- The journal itself refuses a selection receipt whose audience is empty,
  malformed or incomplete, or whose parent names another connection or epoch.

### Proof that they can fail

| Rule removed in a scratch copy | Tests that then failed |
| --- | --- |
| `dtmf.send` is required | `native_dtmf_needs_its_named_*` |
| A withdrawn physical source loses its signal authority | `native_dtmf_acceptance_cannot_lend_*` |
| `dtmf.receive` is required of the phone | `native_gateway_dtmf_queue_rechecks_*` |
| Only a media command takes a media receipt | `native_dtmf_attempt_cannot_be_completed_*` |
| A cancellation stops new tones | both `*cancellation*` tests |
| A refused signal is finished at once | `native_dtmf_definite_no_effect_*` |
| The lease never outlives its proof | `native_dtmf_maximum_schedule_*` |
| A replay must match the signed request | `native_dtmf_preserves_exact_intent_*` |
| The operation table refuses readable tones | `native_dtmf_source_schema_*` |
| The expected revision is checked | `native_dtmf_stale_revision_*` |
| The journal keeps the actual call's tag; one name is used once | `native_gateway_dtmf_freezes_actual_call_*` |
| A captured outcome needs no current authority | `native_gateway_dtmf_captured_outcome_*` |
| One registration is used once | `native_gateway_dtmf_duplicate_registration_*` |
| The receipt limit is enforced | `native_gateway_dtmf_freeze_and_outcomes_*` |
| A signal finishes only when every recipient has | `native_gateway_dtmf_mixed_batch_*` |
| A failed write starts nothing | `native_gateway_dtmf_reservation_storage_failure_*` |
| One attempt keeps one schedule | `native_gateway_dtmf_reserves_one_schedule_*` |
| A restart reports a lost or uncertain signal | `native_gateway_dtmf_restart_recovers_*` |
| Unrelated Session members are not required (rule added, not removed) | `native_gateway_dtmf_selected_pair_*` |
| The commit needs the record's Writer | `data_gate_permit_*` |
| An observation names the actual connection generation | `data_gate_exact_rows_*` |
| Original publisher epochs, the parent generation, and the receipt's seal are checked | `cold_selection_reads_and_events_*` |
| A removed member no longer counts for a selection made at their old epoch | `readmission_of_the_same_publisher_*` |
| A role change ends the old publishing grant | `only_the_committed_target_owns_a_role_*` |
| An enrolled credential uses only its own key; a held proof names the enrolled device and key | `another_current_device_and_key_*` |

Switching off the ready check of a source in the two places that read it did not
make `native_dtmf_needs_its_named_*` fail in its unfinished-offer half. Another
layer refuses the same source. Its permission half does fail.

### An earlier private transcript in a later consultation

`private_provider::a_fresh_private_context_recalls_authorized_private_history_*`
passes. Its first refusal was a fixture fault: the test Session host refused to
decode Session entries that it had committed itself. After that, a later private
consultation of the same two people did not receive the transcript of their
earlier one. The owner decided that it may, on the condition written in
`contracts/private-consultation.md`. The seventh part below lists the tests.

## Third part: roles on a live phone line

The five tests of `replacement_sources::telephone::roles` that failed now start
from a line held by the installed Session owner. No old movement is admitted.
Role changes and departures are the public Session commands.

| Before | Now |
| --- | --- |
| A row edit changed a role or removed a member | The Session command does, and the owner publishes the result. |
| An open SQL transaction hid both ends of the line, and its end showed them again | A committed Conversation change hides them. They return when the Session owner publishes again. |
| A refused row edit | A role command at an old revision. The test host reports each refusal as `forbidden`, so the test also checks that the revision did not move. |

| Check switched off in a scratch copy | Tests that failed |
| --- | --- |
| A sender's old role ends | `a_demotion_fences_*`, `reissue_needs_*` |
| Both directions need their old roles | `a_demotion_fences_*` |
| A promotion gives a new grant | `a_demotion_fences_*`, `reissue_needs_*` |
| A Conversation change hides the line | `an_unrelated_role_change_*` |
| An unrelated role change keeps the pair | `an_unrelated_role_change_*` and three others |
| A departure ends the physical line | `either_member_leaving_*`, `held_writer_wakes_*` |
| A role belongs to its own line; an old role is not current | `reissue_needs_*` |
| Publication wakes a waiting reader | `held_writer_wakes_*` |

## Fourth part: a failed device move beside a waiting handoff

`membership::lifecycle::tests::a_failed_device_move_leaves_no_ghost_no_extra_grace_and_the_waiting_handoff`
in `connect-session-runtime` is new. It takes the place of the five old
`commit::scoped_handoff` tests for the Session owner's own decisions. The move
is cancelled, expires, or loses its old device while the cut is out and is then
not published. It does not cover the network, media or the journal.

Each of these faults, made in a scratch copy, failed the test: the lost device
still counts as present; the second device takes over the appearance; the
cancellation releases or cancels the handoff; the grace starts only after the
cut answers; a later disconnect extends the grace. Removing only the check that
a grace is already running did not fail it, because the orchestration chart
refuses a second start as well.

## Fifth part: old restart steps removed

Start-up no longer settles device moves of the old Store worker. The Session
owner decides moves now, and its own restart steps are unchanged. Removed:
`recover_native_candidate_claims`, `recover_native_replacement_activations`,
`recover_native_replacement_cleanup`, the branches only they used, and their
three tests (`candidate_claim_crash_recovery_*` and both
`commit::activation_recovery` tests).

Nothing can write a row these steps would read. Only schema 162 opens and no
importer converts older rows. The old worker had already lost its last caller
in `f06a52891`, before schema 162 existed (`303dab80b`). One case is not ruled
out: a database written by an uncommitted local build at schema 162, or by a
Store with no Session writer. An unfinished old move in such a database would
stay as it is.

`commit::candidate_adoption_successor_recovery_*` calls none of the three. It
checks the offer cleanup that stays, so it was not removed. It still fails in
its old setup. `contracts/device-replacement.md` now describes what the Session
owner does after a restart.

## Sixth part: a moved private consultation after a restart

`private_successor::return_binding::a_restart_reopens_a_moved_consultation_neither_privately_nor_publicly`
is new. A consultation's first device moves to another device, and the Store
restarts. The completed consultation reads back unchanged. No old or new device
can read media, alone or with any other, including the caller who was on hold.
The consultation is not current, cannot be returned, and still restricts its
two original connections.

| Check switched off after the restart, in a scratch copy | Result |
| --- | --- |
| Media needs the process that admitted it | Fails: devices can read again |
| The same, and the private restriction is forgotten | Fails: the moved device and the caller can read each other |
| The private restriction is read back | Fails |
| A return needs the same process | Fails |
| A current consultation needs the same process | Passes: other checks also refuse it |

## Seventh part: device moves and an earlier private transcript

### Device moves

| Test | What changed |
| --- | --- |
| `selected_audio_requires_the_current_moved_receiver_*` | It reads the fixture's own tenant and retained identity. No check changed. |
| `an_installed_origin_tracks_session_endpoint_key_*` | The Session command changes the role, not a row edit. No check changed. |
| `replacement_after_settled_handoff_carries_*` | All connections are signed Session offers. The old staged cut no longer exists. The same three directions are refused before the move is committed and granted after it. The new device never hears the observer, before or after. |
| `a_new_device_keeps_the_promoted_role_*` | Replaces `settled_handoff_replacement_denies_missing_inherited_role_before_cut`. The owner decided that a later device needs no `session.handoff`. |
| `an_outgoing_observer_moves_only_to_a_device_that_may_observe` | New. The device without `session.observation` was accepted before the check was added. |
| `an_ordinary_observer_moves_without_the_handoff_permission` | New control. |
| `a_moved_device_can_hang_up_after_the_other_person_is_removed_and_readmitted` | New server test. A running owner publishes the membership again, and the moved device can then end its own connection. |

The observer check applies while the person is an observer and the last
completed handoff that seated them on this line of devices left them observing.
A person who became a speaker again and was then made an observer by a role
command still counts, because no later handoff seated them. A telephone target
makes no signed device offer, so this check does not cover it.

| Check switched off or changed, in a scratch copy | Result |
| --- | --- |
| A new device also needs `session.handoff` | `a_new_device_keeps_*` fails |
| `connection.offer` is not required | `a_new_device_keeps_*` fails |
| `stream.subscribe` is not required | `a_new_device_keeps_*` fails |
| `session.observation` is not required | `an_outgoing_observer_*` fails |
| Every observer needs `session.observation` | `an_ordinary_observer_*` fails |
| An observer may publish | `an_ordinary_observer_*` fails |
| The directions of the completed handoff are ignored | `replacement_after_settled_handoff_*` and `an_outgoing_observer_*` fail |

### An earlier private transcript

`private_provider::earlier_transcripts` holds the tests. A second consultation
of the same two people reads the line. The caller on hold, the assistant's own
view, another member, public provider memory and a task have identical views
before and after the line is recorded.

| Check switched off, in a scratch copy | Result |
| --- | --- |
| The new pair must be the original people | `another_person_*` fails |
| Each person must still be able to read the line | `a_person_who_rejoined_*` fails at selection |
| Both credentials must reach both people | `a_context_credential_*` fails |
| Stored provider memory is checked again on use | `a_person_who_rejoined_*` fails after the share is withdrawn |
| Public and task views exclude private lines | All five tests fail |

## Eighth part: two handoffs in the same second

The newest handoff decides who hears whom. It was picked by whole seconds and
then by a random record ID. When a second handoff was admitted in the same
second and drew the smaller ID, the first one kept deciding.

`the_later_of_two_handoffs_in_one_second_decides_who_hears_whom` hands a caller
from a first agent to a second, and from the second to a third, in one second.
With the old order the first agent still heard the caller, the caller and the
third agent did not hear each other, and the second agent did not hear the third.

Handoffs now order by the Session reservation signed into each admission. The
next reservation is granted only after the movement before it settled, so two
handoffs of one Session never share it, and a restart reads back the same value.

| User of the order | Could two entries tie? | Now |
| --- | --- | --- |
| Current handoff of a connection, and the observer check on a next device | Yes | Session reservation |
| Confirmed audience, and who may see a handoff preparation | Only in fixtures that repeat a Core audience revision. Core raises it at every change | Core revision, then Session reservation |
| The older SQL reader of the current handoff, used only for handoffs with no signed admission | Yes, by the same rule | Expected Session revision first. Every completed handoff raises it. No test forces this tie |
| The older SQL reader of a handoff preparation | No. Core's audience revision comes first | Unchanged |

The other lists in the movement and private consultation ledgers that are keyed
by time and record ID only order pages, deadlines and recovery batches. None of
them decides who hears whom.

## Ninth part: listening needs the new device's own permission

These replace the ten old tests about `stream.subscribe` on a moved call.

| Test | What it shows |
| --- | --- |
| `a_new_device_that_loses_the_listen_permission_during_its_move_never_hears_the_call` | Taken away before the switch, the move cannot be confirmed and the new device hears nothing. Taken away after it, its audio stops. The old device keeps the call until the switch. |
| `a_moved_consultation_is_heard_only_while_the_new_device_may_listen` | The private audio stops, and no public audio opens in its place. |
| `a_phone_account_that_loses_the_listen_permission_loses_its_route` | The phone account's route ends. Losing only tones does not end it. |
| Already present: `a_target_without_its_own_listen_permission_is_refused`, and the server tests for a device and a phone account that may not listen | The move is refused before anything is prepared. |

A credential whose permissions change ends the moved connection as a whole. The
new device therefore also stops being heard. The listen check at each packet
grant sits behind that and is not reached by these tests.

| Check switched off, in a scratch copy | Result |
| --- | --- |
| A changed credential no longer ends what it opened | All three new tests fail |
| `stream.subscribe` is not required | Only the refusal test fails |
