# Old device-move tests compared with their replacements

One builder read 177 of the 380 tests that were cleared for deletion as groups,
each against the tests said to cover it. This is that one reading at 320f82d3c.
No validator has reviewed it. The 69 covering tests passed one at a time at
that commit and must pass again on the head that deletes anything.

- **Hold (63):** the test protects something that no covering test checks.
- **Delete (114):** covered elsewhere, or only about retired locks, rows or waits.
- The other 203 have not been compared in this way.

Paths are under `crates/connect-store/src/connection_control/tests/replacement_sources/`.
A mention such as "start.rs:794" gives the first line of a test at 320f82d3c.
Groups: C_MEDIA media kept until the switch, C_ONCE one attempt and one result,
C_PHONE moving to a phone, C_REVOKE revocation and expiry, C_TARGET right device
and person, C_VIDEO camera handover, D1 locks, waits and counts, D2 old backup rows.

## Hold

### `commit/activation.rs`

- reserved_activation_metadata_is_inactive_until_exact_durable_completion_and_rechecks_revocation [C_REVOKE]: new device has no data-write right before completion; foreign Store refused
- uncertain_commit_metadata_cannot_activate_a_route_or_reserve_data [C_ONCE]: uncertain cut gives the new device no media and no data-write right (live functions)

### `commit/activation_barrier.rs`

- readiness_requires_exact_installation_before_and_at_commit_and_failed_final_write_rolls_back [C_MEDIA]: no ready result without the installed device, at either check

### `commit/continuation.rs`

- pending_pair_refuses_foreign_worker_attempt_and_current_authority_loss [C_REVOKE]: fifteen withdrawals incl. signing key, retained endpoint, accepted media
- pending_continuation_keeps_phase_source_and_expiry_across_clock_steps [C_REVOKE]: expiry is not extended when the clock steps back

### `commit/in_memory.rs`

- revocation_after_the_switch_over_ends_the_moved_connection [C_REVOKE]: new native device revoked after a completed move loses media

### `commit/not_submitted.rs`

- pre_core_refusal_retains_one_attempt_and_allows_only_exact_candidate_cleanup [C_ONCE]: a cut refused before submission ends Failed once, call continues, no ready event
- live_negative_capture_resolves_unknown_metadata_without_crossing_runtime_ownership [C_ONCE]: Unknown later resolved by a definite refusal; refused after an owner change
- original_not_submitted_scoped_metadata_refuses_wrong_row_deltas_while_retained_media_remains_live [C_TARGET]: a cut refused before submission: replay gives the same record, retained media stays live. No cover has a not-submitted cut

### `commit/positive_capture/source_retirement.rs`

- known_commit_after_real_replacement_origin_retirement_preserves_new_healthy_epoch [C_ONCE]: a second native move of the same call

### `commit/scene_unary.rs`

- three_source_scene_reads_preserve_exact_bindings_pairs_on_repeated_same_root_capture [C_TARGET]: third person: new device may receive exactly the permitted third source. Covers are two-person or phone only
- three_source_scene_rechecks_nonretained_generation_revocation_and_original_cancel [C_REVOKE]: third person generation, revocation, expiry in a native move
- completed_packet_capture_does_not_reuse_operator_endpoint_key_or_cancel_authority [C_TARGET]: signing key revoked / endpoint unverified during a move
- packet_scene_actor_reuse_cannot_publish_facts_across_external_recipient_change [C_MEDIA]: recipient ceiling withdrawn from the third person
- packet_scene_actor_reuse_cannot_outlive_original_credential_expiry_at_clock_reseal [C_REVOKE]: third person expiry is not extended
- invocation_local_scene_owner_revalidates_physical_identity_and_retirement_before_return [C_TARGET]: database or lock file swapped under the owner is refused
- invocation_local_scene_owner_keeps_current_credentials_and_earliest_nested_expiry [C_REVOKE]: earliest expiry of any party bounds the move

### `commit/scene_unary/custody.rs`

- full_scene_under_rechecks_selected_unrelated_operator_and_target_permission_without_cached_facts [C_REVOKE]: stream.subscribe withdrawn stops receive (P1), unrelated party revoked
- full_scene_under_preserves_actual_original_source_expiry_and_refuses_renewed_source_after_it [C_REVOKE]: a renewed credential does not revive an expired read

### `commit/scene_unary/custody/packet_subset.rs`

- one_private_packet_ignores_only_unrelated_origin_and_rechecks_selected_operator_and_root [C_MEDIA]: unrelated revocation leaves others hearing; stream.subscribe (P1)

### `commit/scoped_handoff/continuation_audio.rs`

- failed_final_ready_keeps_original_candidate_pcm_under_registered_continuation [C_TARGET]: queued PCM of the new device survives a refused final step; healthy other pair not cut
- genuine_revocation_and_changed_binding_still_refuse_original_candidate_pcm [C_REVOKE]: queued PCM dropped on revocation or changed binding

### `commit/scoped_handoff/negatives.rs`

- true_conversation_and_identity_writers_still_fence_original_av_epochs_without_restore [D1]: closing a Conversation or revoking a person ends live media (live functions)
- foreign_store_cannot_use_original_handoff_or_media_read_as_authority [C_TARGET]: foreign Store refused by try_native_media_read and settle_native_offer_cleanup, both still live

### `commit/scoped_handoff/snapshot_reader_controls.rs`

- scoped_original_retirement_honors_wait_for_affected_reader [D1]: settle_native_offer_cleanup is still live
- snapshot_read_transaction_does_not_reserve_cleanup_writer_but_affected_reader_still_fences [D1]: settle_native_offer_cleanup is still live

### `commit/scoped_handoff/sql_ready_controls.rs`

- scoped_final_ready_constructor_rejects_forged_future_rows_under_actual_current_witness [D1]: native_scoped_mutation_ledger is still live and must refuse forged rows
- actual_ready_publisher_cannot_commit_after_original_short_operator_expiry [D1]: controller expiry during the final step

### `commit/snapshot_binding.rs`

- unary_snapshot_preserves_exact_original_source_epoch_and_earliest_expiry [D1]: snapshot binding and lifetime observation, used by canonical_media/native_snapshots.rs
- unary_snapshot_cannot_bind_a_different_real_source_origin [D1]: snapshot binding and lifetime observation, used by canonical_media/native_snapshots.rs
- unary_snapshot_refuses_expired_original_without_renewing_live_publication [D1]: snapshot binding and lifetime observation, used by canonical_media/native_snapshots.rs
- original_presence_lifetime_snapshot_observes_without_sql_and_rejects_foreign_origin [D1]: snapshot binding and lifetime observation, used by canonical_media/native_snapshots.rs
- retained_lifetime_metadata_releases_retired_installation_only_after_actual_io_drains [D1]: snapshot binding and lifetime observation, used by canonical_media/native_snapshots.rs

### `commit/statement_budget.rs`

- a_running_replacement_drops_only_what_its_own_rows_can_change [D1]: which remembered facts a change drops: the live fact cache
- a_change_to_one_operation_keeps_what_is_known_of_the_others [D1]: which remembered facts a change drops: the live fact cache

### `public_video_ledger.rs`

- public_video_intent_rejects_actual_private_preparation_before_missing_video_mapping [C_VIDEO]: a private consultation never opts in to public video
- public_video_intent_is_original_preoffer_once_and_exact_signed_offer_echo_without_epoch_change [C_VIDEO]: an offer without the reservation echo is refused
- public_video_phase_kernel_is_monotonic_immutable_and_never_upgrades_incomplete_commit [C_VIDEO]: another credential cannot read the video phase; phase order
- public_video_intent_rejects_ambiguous_saved_mapping_without_new_ids_or_effects [C_VIDEO]: two cameras: ambiguous mapping refused

### `public_video_ledger/atomic_prepare.rs`

- public_video_eligibility_is_cold_same_original_read_exact_profile_and_preserves_busy_foreign_expired_errors [D1]: a device without video, or with two cameras, is not opted in
- public_video_atomic_optin_refuses_legacy_confirmation_cancelled_unknown_expiry_and_ambiguous_mapping_without_mint [C_VIDEO]: cancelled or expired move mints no video reservation

### `public_video_ledger/bridge_journal.rs`

- signed_bridge_journal_requires_original_opt_in_real_unit_exact_b_timestamp_and_original_cutoff [C_VIDEO]: bridge readiness: written timestamp, exact SSRC, expiry

### `start.rs`

- replacement_start_has_separate_once_only_effect_and_fresh_provisional_generation_two_reads [C_ONCE]: start runs once; cancel plus revocation after start ends Cancelled
- replacement_start_refuses_changed_parameters_and_unknown_never_repeats [C_ONCE]: changed codec between allocation and start is refused
- replacement_full_scene_read_uses_one_complete_interval_for_target_and_existing_routes [C_MEDIA]: a move adds no subscription permission

### `start/initial_read.rs`

- replacement_initial_read_rechecks_source_withdrawal_after_sql_wait_without_start [D1]: the source loses its session capability while the start waits

### `start/mixed_authority.rs`

- replacement_start_rechecks_current_credential_and_original_root_binding [D1]: admit_peer_authority refuses an unknown move record or a revoked new device
- dormant_start_activation_keeps_live_io_and_drains_real_revocation_before_uncertain_capture [D1]: source revoked during the start: its queued audio stops and the start cannot resume

### `start/receiver_epoch.rs`

- private_receiver_epoch_eligibility_observes_current_authority_and_original_root [C_REVOKE]: stream.subscribe withdrawn (P1) and signing key revoked

### `start/scene_snapshot/positive_ledger.rs`

- late_positive_unknown_or_cancelled_capture_cannot_use_read_or_revive_io [C_ONCE]: late success after cancel or Unknown cannot revive media
- raw_read_wrong_phase_and_foreign_manager_cannot_borrow_ledger_permit [D1]: native_phase_ledger permit guards: function still has a production caller
- ledger_nonce_is_transaction_bound_and_cannot_replace_unique_victim [D1]: native_phase_ledger permit guards: function still has a production caller

### `telephone/runtime/media.rs`

- telephone_media_known_activation_has_current_independent_route_not_native_target_or_readiness [C_PHONE]: phone audio limited to the negotiated codec
- telephone_media_resource_begin_once_and_exact_muted_codec_capture_cannot_claim_duplex [C_PHONE]: observation with wrong call, candidate, codec, unmuted or ready is refused
- telephone_media_resource_failure_preserves_unknown_and_late_knowledge_without_reexecution [C_PHONE]: late success after Unknown must not complete or run again
- telephone_media_revocation_refuses_new_resource_read_but_known_submission_can_be_abandoned [C_PHONE]: phone endpoint revoked during a phone move

### `telephone/runtime/media/continuation.rs`

- telephone_private_unknown_then_late_capture_preserves_knowledge_without_restarting [C_PHONE]: late success after Unknown (attach step)

### `telephone/runtime/media/continuation/commit/final_admission.rs`

- telephone_commit_preparation_and_same_attempt_readmission_keep_no_idle_writer_and_never_renew [D1]: a cancel just before the phone cut stops it

### `telephone/runtime/media/continuation/commit/final_admission/record_fence.rs`

- original_sip_record_fences_public_cancel [D1]: cancel and recovery after the phone cut, through live operation functions
- original_sip_record_fences_due_get_recovery [D1]: cancel and recovery after the phone cut, through live operation functions
- original_sip_record_fences_asserted_get_recovery [D1]: cancel and recovery after the phone cut, through live operation functions
- original_sip_record_fences_worker_recovery [D1]: cancel and recovery after the phone cut, through live operation functions
- original_sip_programme_final_scene_coexists_with_staged_successor_and_rejects_revocation [C_PHONE]: phone hears nothing before the cut

## Delete

### `allocation/resource_begin.rs`

- signed_allocation_read_begin_preserves_original_snapshot_epoch_and_live_io [C_MEDIA]: replace_preparation_never_interrupts
- signed_start_read_begin_preserves_original_snapshot_epoch_and_live_io [C_MEDIA]: replace_preparation_never_interrupts

### `allocation/stopped.rs`

- allocation_only_stop_preserves_the_original_sibling_media_generation [C_ONCE]: other party keeps media when a move is cancelled: replace_preparation_never_interrupts

### `commit/activation_barrier.rs`

- stopped_before_activation_preserves_known_move_without_ready_or_retained_route_retirement [C_ONCE]: stopped move: expired_target_at_the_issued_cut, public_target_revoked_*
- only_known_current_pending_activation_is_temporary_and_revocation_remains_permanent [C_REVOKE]: revocation_seen_by_the_fresh_check; the rest is an old busy code
- installation_custody_survives_until_the_ready_transaction_is_visible [C_MEDIA]: lifetime of a retired guard
- final_publication_callback_refusal_rolls_back_without_ready_and_original_retry_commits_once [C_ONCE]: refused publication then one retry: a_replace_is_accepted..., retry_with_the_same_operation

### `commit/continuation.rs`

- exact_started_commit_can_read_current_public_pair_before_journal_projection [C_MEDIA]: retired activation borrowing and lock custody; early use stays in kept activation.rs:4
- pending_continuation_reacquires_current_authority_on_every_observer [C_REVOKE]: lock interval per observer
- pending_continuation_separates_phase_source_and_observes_external_commits [C_MEDIA]: expiry and revocation cases stay in kept continuation.rs:208 and :706

### `commit/diagnostics.rs`

- projection_diagnostics_distinguish_sql_mutex_authority_and_transaction_refusals [D1]: counters and SQL waits
- captured_projection_drains_brief_primary_sql_exclusion_within_original_admission_budget [D1]: counters and SQL waits
- initial_projection_sql_wait_keeps_refusals_effect_free_and_current_installation_required [D1]: counters and SQL waits

### `commit/in_memory.rs`

- admission_and_capture_write_nothing_and_the_switch_over_writes_the_setup_once [C_ONCE]: writes nothing before the cut: the_target_path_writes_nothing
- a_stop_during_setup_loses_the_replace_and_the_same_operation_id_retries [C_ONCE]: C_RESTART covers
- revocation_before_the_cut_is_refused_at_commit_admission [C_REVOKE]: replace_controller_revoked_mid_operation
- revocation_between_admission_and_projection_is_refused_at_the_switch_over [C_REVOKE]: replace_controller_revoked, replace_target_revoked, public_target_revoked_*

### `commit/not_submitted.rs`

- pre_core_cleanup_exception_never_settles_unknown_or_confirmed_movement [C_ONCE]: late_target_loss_cannot_roll_back..., an_unknown_result...
- original_not_submitted_requires_its_own_record_writer_without_fencing_unrelated_media [D1]: record lock; media part stays in kept not_submitted.rs:6

### `commit/positive_capture/commit_sql.rs`

- commit_sql_busy_after_scene_derive_preserves_unaffected_audio_io_and_original_epoch [D1]: SQL lock and old rows
- commit_begin_sql_reacquire_defers_without_parking_full_scene_writer [D1]: SQL lock and old rows
- read_only_commit_refusal_cannot_masquerade_as_definite_sql_deferral [D1]: SQL lock and old rows
- commit_begin_sql_body_error_is_terminal_and_rolls_back_original_attempt [D1]: SQL lock and old rows

### `commit/positive_capture/source_retirement.rs`

- known_commit_after_real_old_retirement_preserves_fresh_healthy_audio_epoch_without_old_io [C_ONCE]: retained audio across old retirement: replace_moves_call..., replace_native_success

### `commit/publication_sql.rs`

- public_activation_completed_writer_keeps_primary_sql_through_publication [D1]: SQL lock
- public_activation_immediate_writer_releases_sql_on_real_reader_busy_and_progresses_after_drain [D1]: SQL lock

### `commit/scene_unary.rs`

- scene_consolidation_does_not_bypass_original_receiver_epoch_commit_phase_guard [C_MEDIA]: retired epoch read
- consolidated_scene_refuses_duplicate_missing_and_foreign_originals_without_effects [C_TARGET]: argument-list checks of a retired function; foreign connection covered by muted_activation
- packet_capture_source_context_matches_independent_generic_media_read_without_publication [C_ONCE]: two retired reads agree with each other
- packet_plan_context_matches_independent_resolution_and_refuses_another_original [C_MEDIA]: test-only equivalence helper
- current_replacement_rederives_on_each_original_observer_with_fresh_authority_and_equal_facts [C_MEDIA]: observer and lock mechanics
- current_replacement_rechecks_independent_commit_revocation_expiry_and_writer [D1]: same cases stay in kept scene_unary.rs:210
- current_replacement_reads_separate_purpose_order_source_subset_and_actual_held_packet [C_MEDIA]: derivation counts; its expiry part stays in kept scene_unary.rs:1150
- current_replacement_scene_retains_no_original_source_arcs_or_weak_keys [C_MEDIA]: reference counts of a retired read
- invocation_local_scene_owner_keeps_six_fences_around_fresh_three_source_derivation [C_MEDIA]: fence counts of a retired read
- invocation_local_scene_owner_rejects_foreign_and_dead_origins_at_every_source_position [C_TARGET]: foreign or dead owner handles passed to a retired function

### `commit/scene_unary/custody.rs`

- full_four_plus_two_scene_reuses_exact_live_packet_interval_behind_actual_writer_without_effects [D1]: lock custody
- full_scene_under_refuses_foreign_wrong_source_and_new_uncovered_scope_without_fresh_fallback [C_TARGET]: lock custody of _read_under, which has no production caller

### `commit/scene_unary/custody/packet_subset.rs`

- one_private_packet_keeps_original_owners_and_actual_third_source_under_queued_writer [D1]: lock custody

### `commit/scoped_handoff.rs`

- physical_commit_writer_preserves_unaffected_original_av_pair_epoch_and_stamp [D1]: writer fences
- public_ready_writer_preserves_unaffected_original_av_pair_epoch_and_stamp [D1]: writer fences

### `commit/scoped_handoff/continuation_audio.rs`

- genuine_candidate_writer_still_fences_original_continuation_pcm [D1]: writer fence; revocation stays in kept :823

### `commit/scoped_handoff/sql_ready_controls.rs`

- scoped_final_ready_closed_inputs_preserve_unit_expiry_and_exact_capture_validation [D1]: inputs of the retired final-step permit

### `commit/statement_budget.rs`

- a_replacement_stays_within_its_statement_budget [D1]: statement counts of the old path
- a_replacement_with_its_trigger_bodies_stays_within_budget [D1]: statement counts of the old path
- replace_vm_steps [D1]: statement counts of the old path

### `commit/terminal_retirement/fair_admission.rs`

- replacement_cleanup_fair_admission_drains_continuously_overlapping_short_readers [D1]: lock waiting of the retired cleanup
- replacement_cleanup_long_reader_releases_short_reservation_without_changing_facts [D1]: lock waiting of the retired cleanup

### `commit/transaction_diagnostics.rs`

- transaction_diagnostics_separate_begin_body_commit_and_unchanged_replay [D1]: counters

### `commit/writer_boundary.rs`

- recorded_commit_replay_preserves_actual_media_read_and_original_queued_epoch [D1]: read and write locks of retired functions
- first_known_commit_capture_still_requires_writer_and_records_once_after_io_drains [D1]: read and write locks of retired functions
- public_replacement_commit_refuses_read_only_scene_without_starting_an_effect [D1]: read and write locks of retired functions
- public_replacement_write_drains_old_readers_then_rederives_and_commits_once [D1]: old rows and locks; no media before completion stays in kept activation.rs:4
- public_replacement_writer_keeps_original_expiry_and_rejects_foreign_scene [D1]: retired scene read; expiry stays in kept continuation.rs:706
- freeze_scene_read_preserves_original_and_fresh_packet_readers_but_cannot_commit [D1]: read and write locks of retired functions

### `public_video_ledger.rs`

- public_video_sql_guards_reject_registered_raw_replace_update_delete_and_keep_packet_readers_current [D1]: SQL guards of a retired table
- public_video_known_unpublished_cleanup_survives_original_expiry_cancel_and_revocation_without_target_grant [C_VIDEO]: old terminal rows; loss_while_preparing
- public_video_operation_projection_never_waits_on_sql_after_its_actual_read_admission [D1]: SQL wait
- public_video_known_unpublished_cleanup_refuses_actual_original_commit_unknown_even_after_cancel_without_metadata_change [C_VIDEO]: late_target_loss, a_cancel_after_the_cut, an_unknown_result

### `public_video_ledger/atomic_prepare.rs`

- public_video_atomic_first_confirmation_exposes_intent_with_same_original_record_and_replay_under_compatible_source_read [C_VIDEO]: same_original_after_restart
- public_video_atomic_failure_after_both_kernels_rolls_back_every_fact_then_retries_same_original_capture [C_VIDEO]: old row rollback

### `public_video_ledger/runtime_issuer/uncertain_start.rs`

- uncertain_start_exact_retirement_unblocks_only_historical_public_cleanup_without_commit [C_VIDEO]: start_cancellation_rejects_*; expired_target (live result is no proof)

### `start.rs`

- replacement_start_rejects_ready_assertion_and_cleanup_after_a_possible_commit [C_ONCE]: ready claim: b4; possible cut: late_target_loss
- uncertain_native_resource_start_needs_exact_local_retirement_and_cannot_settle_commit [C_ONCE]: start_cancellation_rejects_*, a_cancel_after_the_cut
- replacement_media_origin_busy_reread_preserves_started_capture_and_refuses_revocation [D1]: SQL wait; revocation: replace_target_revoked
- replacement_private_media_phases_are_ordered_once_only_and_capture_without_projection [C_ONCE]: old phase rows; start_cancellation wrong-step cases
- uncertain_private_attach_does_not_reexecute_and_exact_native_retirement_settles_only_local_resources [C_ONCE]: old attach row; restart_after_issue
- replacement_begin_returns_exact_start_origin_without_an_authority_or_sql_alias [D1]: locks and SQL waits of the retired start; retained audio: replace_preparation_never_interrupts
- signed_start_capture_and_replay_do_not_park_writer_on_primary_sql [D1]: locks and SQL waits of the retired start; retained audio: replace_preparation_never_interrupts
- replacement_start_sql_not_acquired_releases_writer_then_begins_same_original_once [D1]: locks and SQL waits of the retired start; retained audio: replace_preparation_never_interrupts
- replacement_start_typed_deferral_never_accepts_expired_or_wrong_original_authority [C_REVOKE]: target_requires_the_signed_device_bound_endpoint (forged cases)
- replacement_start_begin_writes_nothing_so_a_refused_step_insert_cannot_refuse_it [C_MEDIA]: the_target_path_writes_nothing
- positive_start_capture_preserves_original_queued_epoch_and_replay [D1]: locks and SQL waits of the retired start; retained audio: replace_preparation_never_interrupts

### `start/initial_read.rs`

- replacement_initial_read_waits_for_primary_sql_then_reads_same_original_without_effect [D1]: SQL wait
- replacement_initial_read_cancellation_and_expiry_join_without_start_effect [C_REVOKE]: AuthorityWait mechanics
- replacement_initial_read_sql_and_policy_errors_are_terminal_without_effect [D1]: SQL error handling of a retired read

### `start/mixed_authority.rs`

- replacement_start_keeps_identity_readers_and_records_with_exact_current_read [D1]: locks of the retired start
- replacement_start_coexists_with_conversation_reader_and_still_excludes_real_writer [D1]: locks of the retired start
- dormant_start_activation_preserves_queued_old_source_epoch [D1]: locks of the retired start
- dormant_start_projection_uses_query_only_observer_under_primary_sql_custody [D1]: locks of the retired start
- dormant_start_projection_observer_refusal_retains_no_extra_reader_or_effect [D1]: locks of the retired start
- dormant_start_projection_rejects_foreign_proof_without_fallback_or_new_effect [D1]: locks of the retired start

### `start/receiver_epoch.rs`

- private_receiver_epoch_eligibility_requires_activation_but_not_decoded_ready [C_MEDIA]: b4; replace_moves_call (not completed while preparing)
- private_receiver_epoch_eligibility_ends_when_the_same_movement_commit_starts [C_MEDIA]: retired epoch read

### `start/scene_snapshot/positive_ledger.rs`

- scene_positive_attach_preserves_actual_io_and_original_queued_epoch_once [D1]: old step rows and lock drains; media after Unknown stays in kept activation.rs:105
- scene_positive_readiness_preserves_io_but_activate_and_current_writer_still_exclude [D1]: old step rows and lock drains; media after Unknown stays in kept activation.rs:105
- uncertain_capture_retains_writer_and_drains_actual_io_before_unknown [D1]: old step rows and lock drains; media after Unknown stays in kept activation.rs:105
- expired_complete_scene_refuses_ledger_begin_without_renewing_original_cutoff [C_REVOKE]: expired_target_at_the_issued_cut
- phase_step_collisions_and_wrong_attempt_do_not_consume_original_binding [C_TARGET]: old step rows only

### `start/scene_snapshot/positive_ledger/candidate_activation.rs`

- candidate_only_activation_preserves_original_io_stamp_and_connection_revisions [C_MEDIA]: replace_preparation_never_interrupts
- candidate_only_revision_capture_rejects_outside_change_missing_extra_and_wrong_before [C_TARGET]: argument map of a retired function
- candidate_activation_requires_confirmed_attach_and_same_complete_current_scene [C_MEDIA]: b4; old step rows
- uncertain_candidate_activation_retains_writer_and_real_io_drain [D1]: lock drain, old step rows

### `telephone/runtime/control_chain.rs`

- submission_control_waits_for_sql_and_same_attempt_write_remains_current_and_once_only [D1]: SQL wait
- submission_control_cancel_revocation_and_post_dml_error_are_terminal_not_deferral [D1]: route_credential_revoked_while_ringing, a_route_needs_its_own_dial_permission; the rest is row rollback
- expired_initial_submission_cap_never_renews_but_current_physical_write_is_independent [D1]: retired expiry caps; an_ambiguous_sip_begin, a_failed_begin
- allocation_control_begin_excludes_only_an_original_record_reader [D1]: lock conflicts

### `telephone/runtime/control_read.rs`

- allocation_control_read_waits_for_actual_sql_after_file_admission_and_preserves_cutoff [D1]: SQL wait
- allocation_control_read_rechecks_original_route_credential_after_actual_writer [D1]: a_route_needs_its_own_dial_permission_and_exact_live_credential
- allocation_control_read_cancel_and_original_expiry_never_begin_effects [D1]: cancelled wait of a retired read
- allocation_control_first_fact_expiry_survives_failed_file_admission_without_renewal [D1]: expiry cap across a retired lock wait

### `telephone/runtime/media.rs`

- telephone_media_resource_recording_failure_rolls_back_then_only_same_capture_retries [C_PHONE]: old resource row rollback
- telephone_media_backup_digest_covers_actual_resource_capture_rows [D2]: already deleted in c87794995; digest of a retired table
- telephone_resource_reservation_drains_original_read_then_keeps_one_attempt_across_fresh_busy [D1]: lock drain, old rows
- telephone_abandon_drains_original_media_read_and_records_after_revocation_without_new_io [D1]: route_credential_revoked_mid_call

### `telephone/runtime/media/continuation.rs`

- telephone_private_scene_requires_all_native_origins_and_fences_route_writer_without_fake_peer [D1]: argument list and lock of a retired read
- telephone_private_phases_are_ordered_once_and_actual_audience_revisions_are_required [C_PHONE]: old phase rows and lock epochs
- telephone_private_capture_rollback_retries_same_fact_and_immutable_phase_is_retained [C_PHONE]: old phase row rollback and backup digest
- telephone_private_phase_returns_original_custody_before_fresh_read_and_historical_writer [D1]: lock drain, old rows
- telephone_private_begun_phase_revocation_refuses_fresh_io_but_records_original_uncertainty [C_PHONE]: route revoked: route_credential_revoked_while_ringing; uncertainty: an_ambiguous_sip_begin

### `telephone/runtime/media/continuation/commit/control_chain.rs`

- resources_and_phase_control_admissions_preserve_original_custody_on_reader_contention [D1]: lock and SQL waits
- commit_control_wait_releases_old_read_before_sql_and_returns_one_fenced_cut [D1]: lock and SQL waits

### `telephone/runtime/media/continuation/commit/final_admission.rs`

- telephone_cold_planning_recovers_from_actual_sql_busy_without_starting_a_second_attempt [D1]: SQL wait

### `telephone/runtime/media/continuation/commit/final_admission/record_fence.rs`

- original_sip_record_fences_first_and_readmitted_cut [D1]: lock scope
