# Tests not run since the migration

Tests and test programs that failed after the migration to the Session runtime and are not ported,
by the decision recorded in [gate-6-refocus-decision.md](gate-6-refocus-decision.md).

How to read this page:

- "Not run since the migration" means exactly that. No entry here is a passing test, and no entry
  is evidence for a gate.
- An entry leaves the page with the commit that ports the test, replaces it by a test that passes,
  or deletes it with the owner's word.
- A test that is the one proof of a product repair is ported with that repair and does not belong
  here.
- The page lists names only. Why each test fails is in the working notes of the threads, not here.

## Unit tests of the storage library (`connect-store`, library tests)

Source: one run of the whole library through the named-evidence runner on integration commit
`19b36c80f` (28 December 2026): 2632 passed, 381 failed, 14 ignored. The 381 that failed are listed
below by module. Tests that have been repaired or ported since that run are still in this list
until the next whole run renews it; the renewing run is part of the pre-run pass at the freeze.

| module | tests |
|---|---|
| `authority_writer_boundary::session_owner_changes::tests` | 1 |
| `authority_writer_boundary::tests::parent_birth` | 1 |
| `connection_control::tests` | 2 |
| `connection_control::tests::handoff_custody` | 1 |
| `connection_control::tests::handoff_custody::status_poll` | 1 |
| `connection_control::tests::handoff_custody::status_poll::post_prepare` | 1 |
| `connection_control::tests::handoff_order::private_tones` | 1 |
| `connection_control::tests::handoff_roles` | 1 |
| `connection_control::tests::media_authority` | 1 |
| `connection_control::tests::media_authority::packet_reads` | 1 |
| `connection_control::tests::native_rejection` | 3 |
| `connection_control::tests::native_stream_authority::flow_facts::moved_out` | 1 |
| `connection_control::tests::native_wire` | 6 |
| `connection_control::tests::native_wire::offer_delivery` | 1 |
| `connection_control::tests::native_wire::offer_delivery::first_flow::journal` | 2 |
| `connection_control::tests::native_wire::offer_delivery::first_flow::journal::grants` | 1 |
| `connection_control::tests::native_wire::offer_delivery::history` | 1 |
| `connection_control::tests::native_wire::webrtc_continuation` | 1 |
| `connection_control::tests::replacement_sources` | 3 |
| `connection_control::tests::replacement_sources::allocation` | 1 |
| `connection_control::tests::replacement_sources::allocation::resource_begin` | 2 |
| `connection_control::tests::replacement_sources::allocation::stopped` | 1 |
| `connection_control::tests::replacement_sources::commit` | 3 |
| `connection_control::tests::replacement_sources::commit::activation` | 2 |
| `connection_control::tests::replacement_sources::commit::activation_barrier` | 5 |
| `connection_control::tests::replacement_sources::commit::continuation` | 6 |
| `connection_control::tests::replacement_sources::commit::diagnostics` | 3 |
| `connection_control::tests::replacement_sources::commit::in_memory` | 5 |
| `connection_control::tests::replacement_sources::commit::not_submitted` | 5 |
| `connection_control::tests::replacement_sources::commit::positive_capture::commit_sql` | 4 |
| `connection_control::tests::replacement_sources::commit::positive_capture::source_retirement` | 2 |
| `connection_control::tests::replacement_sources::commit::private_successor` | 2 |
| `connection_control::tests::replacement_sources::commit::publication_sql` | 2 |
| `connection_control::tests::replacement_sources::commit::scene_unary` | 19 |
| `connection_control::tests::replacement_sources::commit::scene_unary::custody` | 4 |
| `connection_control::tests::replacement_sources::commit::scene_unary::custody::packet_subset` | 2 |
| `connection_control::tests::replacement_sources::commit::scene_unary::final_admission` | 2 |
| `connection_control::tests::replacement_sources::commit::scene_unary::runtime_parity` | 1 |
| `connection_control::tests::replacement_sources::commit::scoped_handoff` | 4 |
| `connection_control::tests::replacement_sources::commit::scoped_handoff::continuation_audio` | 3 |
| `connection_control::tests::replacement_sources::commit::scoped_handoff::negatives` | 5 |
| `connection_control::tests::replacement_sources::commit::scoped_handoff::snapshot_reader_controls` | 2 |
| `connection_control::tests::replacement_sources::commit::scoped_handoff::sql_ready_controls` | 3 |
| `connection_control::tests::replacement_sources::commit::snapshot_binding` | 5 |
| `connection_control::tests::replacement_sources::commit::statement_budget` | 5 |
| `connection_control::tests::replacement_sources::commit::terminal_retirement::fair_admission` | 2 |
| `connection_control::tests::replacement_sources::commit::transaction_diagnostics` | 1 |
| `connection_control::tests::replacement_sources::commit::writer_boundary` | 6 |
| `connection_control::tests::replacement_sources::custody` | 1 |
| `connection_control::tests::replacement_sources::public_video_ledger` | 8 |
| `connection_control::tests::replacement_sources::public_video_ledger::atomic_prepare` | 4 |
| `connection_control::tests::replacement_sources::public_video_ledger::bridge_journal` | 1 |
| `connection_control::tests::replacement_sources::public_video_ledger::runtime_issuer::uncertain_start` | 1 |
| `connection_control::tests::replacement_sources::start` | 14 |
| `connection_control::tests::replacement_sources::start::initial_read` | 4 |
| `connection_control::tests::replacement_sources::start::mixed_authority` | 8 |
| `connection_control::tests::replacement_sources::start::receiver_epoch` | 3 |
| `connection_control::tests::replacement_sources::start::scene_snapshot::positive_ledger` | 8 |
| `connection_control::tests::replacement_sources::start::scene_snapshot::positive_ledger::candidate_activation` | 4 |
| `connection_control::tests::replacement_sources::telephone::runtime::control_chain` | 4 |
| `connection_control::tests::replacement_sources::telephone::runtime::control_read` | 4 |
| `connection_control::tests::replacement_sources::telephone::runtime::media` | 7 |
| `connection_control::tests::replacement_sources::telephone::runtime::media::continuation` | 6 |
| `connection_control::tests::replacement_sources::telephone::runtime::media::continuation::commit` | 3 |
| `connection_control::tests::replacement_sources::telephone::runtime::media::continuation::commit::control_chain` | 2 |
| `connection_control::tests::replacement_sources::telephone::runtime::media::continuation::commit::final_admission` | 2 |
| `connection_control::tests::replacement_sources::telephone::runtime::media::continuation::commit::final_admission::record_fence` | 6 |
| `connection_control::tests::replacement_sources::telephone::runtime::media::continuation::commit::return_lineage` | 1 |
| `connection_control::tests::replacement_sources::telephone::runtime::media::continuation::commit::signal` | 5 |
| `connection_control::tests::replacement_sources::telephone::runtime::media::continuation::commit::signal::audience` | 5 |
| `connection_control::tests::replacement_sources::telephone::runtime::media::continuation::commit::signal::audience::private_primary` | 12 |
| `connection_control::tests::replacement_sources::telephone::runtime::media::continuation::commit::signal::audience::retained` | 3 |
| `connection_control::tests::replacement_sources::telephone::runtime::media::continuation::commit::signal::gateways` | 6 |
| `connection_control::tests::replacement_sources::telephone::runtime::media::continuation::commit::signal::received` | 6 |
| `connection_control::tests::replacement_sources::telephone::runtime::media::continuation::commit::signal::received::refresh` | 2 |
| `connection_control::tests::telephone_route` | 1 |
| `connection_control::tests::telephone_route::scope` | 1 |
| `credential_issuance::tests` | 1 |
| `identity_durable_keys::tests` | 1 |
| `provider_message_endpoints::tests` | 3 |
| `runtime_sql_indexes::schedule_tests` | 1 |
| `session_control::tests` | 18 |
| `session_control::tests::assistant_join` | 2 |
| `session_control::tests::end_capacity` | 1 |
| `session_control::tests::end_fence` | 1 |
| `session_control::tests::end_journal` | 1 |
| `session_control::tests::end_projection` | 2 |
| `session_control::tests::end_scope` | 1 |
| `sessions::lifetime_tests` | 1 |
| `tasks::tests::effect_questions` | 1 |
| `tasks::tests::grant_boundaries` | 1 |
| `tasks::tests::grants` | 2 |
| `tasks::tests::lifecycle` | 1 |
| `tasks::tests::local_access` | 2 |
| `tasks::tests::native_reply` | 1 |
| `tasks::tests::recall` | 1 |
| `tasks::tests::recall_authority` | 1 |
| `tasks::tests::recall_sources` | 2 |
| `tasks::tests::reply_races` | 1 |
| `tasks::tests::retained_inspection` | 2 |
| `tasks::tests::sms_policy` | 3 |
| `tests` | 2 |
| `transitions::initial_telephone::tests` | 7 |
| `transitions::initial_telephone::tests::signal` | 2 |
| `transitions::native_recovery::pending::deadlines` | 1 |
| `transitions::native_recovery::pending::tests` | 1 |
| `transitions::provider_sessions::tests` | 15 |
| `transitions::tests` | 17 |
| `transitions::tests::authority_rows` | 5 |
| `transitions::tests::authority_tests` | 7 |
| `transitions::tests::operation_namespace` | 3 |
| `transitions::tests::peer_operations::intent_birth` | 1 |

Total: 381 tests in 112 modules.

### `authority_writer_boundary::session_owner_changes::tests`

- `native_session_owner_change_set_is_selective_and_records_the_competing_original`

### `authority_writer_boundary::tests::parent_birth`

- `public_invited_provider_session_and_pending_call_preserve_original_read_and_replay`

### `connection_control::tests`

- `native_connection_projection_rechecks_slot_generation_instead_of_replaying_receipt_facts`
- `six_durable_slots_for_four_members_replay_one_offer_and_stable_core_mapping_without_readiness`

### `connection_control::tests::handoff_custody`

- `handoff_custody_sql_keeps_attempt_source_plan_and_applied_history_immutable`

### `connection_control::tests::handoff_custody::status_poll`

- `accepted_handoff_get_and_planner_share_readers_and_get_uses_no_sql_writer`

### `connection_control::tests::handoff_custody::status_poll::post_prepare`

- `prepared_and_submitting_get_crossing_lease_expiry_requires_original_recovery_writer`

### `connection_control::tests::handoff_order::private_tones`

- `key_tones_in_a_talk_after_a_handoff_stay_between_its_two_people`

### `connection_control::tests::handoff_roles`

- `handoff_captured_projection_rolls_back_roles_result_and_events_on_capacity_failure`

### `connection_control::tests::media_authority`

- `native_media_origin_cannot_renew_an_accepted_sources_deadline_with_a_fresh_proof`

### `connection_control::tests::media_authority::packet_reads`

- `native_packet_source_custody_rederives_mutated_facts_and_refuses_retirement`

### `connection_control::tests::native_rejection`

- `conflicting_native_creation_does_not_bind_a_failure_to_another_participants_existing_slot`
- `preflight_refusal_plan_rechecks_cancellation_and_credential_after_read_release`
- `trusted_native_planner_can_refuse_only_an_unattempted_offer_and_rolls_back_failed_fanout`

### `connection_control::tests::native_stream_authority::flow_facts::moved_out`

- `reconnect_expiry_storage_failure_rolls_back_terminal_state_and_retry_keeps_one_fact`

### `connection_control::tests::native_wire`

- `native_endpoint_replay_preserves_saved_selection_instead_of_switching_to_another_profile`
- `native_wire_cancel_before_effect_retires_only_dormant_slot_but_attempted_cancel_remains_unknown`
- `native_wire_concurrent_claims_issue_one_attempt_and_one_stable_effect`
- `native_wire_replay_conflict_and_binding_proof_cannot_start_or_replace_an_attempt`
- `native_wire_restart_after_attempt_marks_unknown_and_never_issues_another_attempt`
- `native_wire_source_expiry_before_effect_fails_without_extending_replay_or_allocating_media`

### `connection_control::tests::native_wire::offer_delivery`

- `guest_facts_are_atomic_and_scoped_to_the_original_participants_and_current_grants`

### `connection_control::tests::native_wire::offer_delivery::first_flow::journal`

- `restart_reconciles_a_joined_offer_that_lost_the_physical_retirement_callback`
- `rollback_keeps_first_observation_retryable_and_each_delivered_fact_immutable`

### `connection_control::tests::native_wire::offer_delivery::first_flow::journal::grants`

- `failed_join_keeps_the_same_signed_catalog_and_snapshot`

### `connection_control::tests::native_wire::offer_delivery::history`

- `restart_after_commit_without_a_release_never_reconstitutes_a_live_offer`

### `connection_control::tests::native_wire::webrtc_continuation`

- `restart_settles_an_unrecorded_retirement_of_an_unconfirmed_offer`

### `connection_control::tests::replacement_sources`

- `replacement_candidate_metadata_is_pinned_to_its_original_endpoint_and_does_not_prove_media`
- `replacement_metadata_preserves_an_observer_role_without_promoting_or_changing_defaults`
- `replacement_source_refuses_same_foreign_unverified_and_non_audio_endpoint_selection`

### `connection_control::tests::replacement_sources::allocation`

- `replacement_target_rejects_non_duplex_audio_unsupported_media_and_unprovisioned_video_without_effects`

### `connection_control::tests::replacement_sources::allocation::resource_begin`

- `signed_allocation_read_begin_preserves_original_snapshot_epoch_and_live_io`
- `signed_start_read_begin_preserves_original_snapshot_epoch_and_live_io`

### `connection_control::tests::replacement_sources::allocation::stopped`

- `allocation_only_stop_preserves_the_original_sibling_media_generation`

### `connection_control::tests::replacement_sources::commit`

- `candidate_adoption_successor_recovery_never_reconstructs_old_offer_from_new_mapping`
- `replacement_established_stream_commands_use_candidate_parent_and_independent_target_permission`
- `replacement_scene_pairs_use_independent_candidate_and_existing_receiver_permissions`

### `connection_control::tests::replacement_sources::commit::activation`

- `reserved_activation_metadata_is_inactive_until_exact_durable_completion_and_rechecks_revocation`
- `uncertain_commit_metadata_cannot_activate_a_route_or_reserve_data`

### `connection_control::tests::replacement_sources::commit::activation_barrier`

- `final_publication_callback_refusal_rolls_back_without_ready_and_original_retry_commits_once`
- `installation_custody_survives_until_the_ready_transaction_is_visible`
- `only_known_current_pending_activation_is_temporary_and_revocation_remains_permanent`
- `readiness_requires_exact_installation_before_and_at_commit_and_failed_final_write_rolls_back`
- `stopped_before_activation_preserves_known_move_without_ready_or_retained_route_retirement`

### `connection_control::tests::replacement_sources::commit::continuation`

- `exact_started_commit_can_read_current_public_pair_before_journal_projection`
- `pending_continuation_keeps_phase_source_and_expiry_across_clock_steps`
- `pending_continuation_reacquires_current_authority_on_every_observer`
- `pending_continuation_separates_phase_source_and_observes_external_commits`
- `pending_pair_refuses_foreign_worker_attempt_and_current_authority_loss`
- `pending_receiver_metadata_observes_subscribe_withdrawal_on_the_same_actor`

### `connection_control::tests::replacement_sources::commit::diagnostics`

- `captured_projection_drains_brief_primary_sql_exclusion_within_original_admission_budget`
- `initial_projection_sql_wait_keeps_refusals_effect_free_and_current_installation_required`
- `projection_diagnostics_distinguish_sql_mutex_authority_and_transaction_refusals`

### `connection_control::tests::replacement_sources::commit::in_memory`

- `a_stop_during_setup_loses_the_replace_and_the_same_operation_id_retries`
- `admission_and_capture_write_nothing_and_the_switch_over_writes_the_setup_once`
- `revocation_after_the_switch_over_ends_the_moved_connection`
- `revocation_before_the_cut_is_refused_at_commit_admission`
- `revocation_between_admission_and_projection_is_refused_at_the_switch_over`

### `connection_control::tests::replacement_sources::commit::not_submitted`

- `live_negative_capture_resolves_unknown_metadata_without_crossing_runtime_ownership`
- `original_not_submitted_requires_its_own_record_writer_without_fencing_unrelated_media`
- `original_not_submitted_scoped_metadata_refuses_wrong_row_deltas_while_retained_media_remains_live`
- `pre_core_cleanup_exception_never_settles_unknown_or_confirmed_movement`
- `pre_core_refusal_retains_one_attempt_and_allows_only_exact_candidate_cleanup`

### `connection_control::tests::replacement_sources::commit::positive_capture::commit_sql`

- `commit_begin_sql_body_error_is_terminal_and_rolls_back_original_attempt`
- `commit_begin_sql_reacquire_defers_without_parking_full_scene_writer`
- `commit_sql_busy_after_scene_derive_preserves_unaffected_audio_io_and_original_epoch`
- `read_only_commit_refusal_cannot_masquerade_as_definite_sql_deferral`

### `connection_control::tests::replacement_sources::commit::positive_capture::source_retirement`

- `known_commit_after_real_old_retirement_preserves_fresh_healthy_audio_epoch_without_old_io`
- `known_commit_after_real_replacement_origin_retirement_preserves_new_healthy_epoch`

### `connection_control::tests::replacement_sources::commit::private_successor`

- `private_successor_new_target_still_requires_original_private_recipient_and_subscription_scope`
- `private_successor_restart_cannot_reopen_the_previous_runtime_or_public_fallback`

### `connection_control::tests::replacement_sources::commit::publication_sql`

- `public_activation_completed_writer_keeps_primary_sql_through_publication`
- `public_activation_immediate_writer_releases_sql_on_real_reader_busy_and_progresses_after_drain`

### `connection_control::tests::replacement_sources::commit::scene_unary`

- `completed_packet_capture_does_not_reuse_operator_endpoint_key_or_cancel_authority`
- `consolidated_scene_refuses_duplicate_missing_and_foreign_originals_without_effects`
- `current_replacement_reads_separate_purpose_order_source_subset_and_actual_held_packet`
- `current_replacement_rechecks_independent_commit_revocation_expiry_and_writer`
- `current_replacement_rederives_on_each_original_observer_with_fresh_authority_and_equal_facts`
- `current_replacement_scene_retains_no_original_source_arcs_or_weak_keys`
- `invocation_local_scene_owner_keeps_current_credentials_and_earliest_nested_expiry`
- `invocation_local_scene_owner_keeps_six_fences_around_fresh_three_source_derivation`
- `invocation_local_scene_owner_rejects_foreign_and_dead_origins_at_every_source_position`
- `invocation_local_scene_owner_revalidates_physical_identity_and_retirement_before_return`
- `next_scene_call_observes_target_permission_withdrawal_and_restoration_without_old_positive_facts`
- `packet_capture_retained_receiver_permission_changes_are_fresh_without_replaying_effects`
- `packet_capture_source_context_matches_independent_generic_media_read_without_publication`
- `packet_plan_context_matches_independent_resolution_and_refuses_another_original`
- `packet_scene_actor_reuse_cannot_outlive_original_credential_expiry_at_clock_reseal`
- `packet_scene_actor_reuse_cannot_publish_facts_across_external_recipient_change`
- `scene_consolidation_does_not_bypass_original_receiver_epoch_commit_phase_guard`
- `three_source_scene_reads_preserve_exact_bindings_pairs_on_repeated_same_root_capture`
- `three_source_scene_rechecks_nonretained_generation_revocation_and_original_cancel`

### `connection_control::tests::replacement_sources::commit::scene_unary::custody`

- `full_four_plus_two_scene_reuses_exact_live_packet_interval_behind_actual_writer_without_effects`
- `full_scene_under_preserves_actual_original_source_expiry_and_refuses_renewed_source_after_it`
- `full_scene_under_rechecks_selected_unrelated_operator_and_target_permission_without_cached_facts`
- `full_scene_under_refuses_foreign_wrong_source_and_new_uncovered_scope_without_fresh_fallback`

### `connection_control::tests::replacement_sources::commit::scene_unary::custody::packet_subset`

- `one_private_packet_ignores_only_unrelated_origin_and_rechecks_selected_operator_and_root`
- `one_private_packet_keeps_original_owners_and_actual_third_source_under_queued_writer`

### `connection_control::tests::replacement_sources::commit::scene_unary::final_admission`

- `native_commit_prepared_facts_do_not_survive_actual_permission_withdrawal_or_scene_change`
- `native_commit_same_attempt_readmission_refuses_changed_ledger_identity_currentness_and_foreign_scene`

### `connection_control::tests::replacement_sources::commit::scene_unary::runtime_parity`

- `the_owner_cut_touches_exactly_the_store_replacement_audience`

### `connection_control::tests::replacement_sources::commit::scoped_handoff`

- `adopted_return_cleanup_preserves_current_pending_handoff_presence_and_unaffected_av_epoch`
- `original_custodian_cleanup_preserves_current_pending_handoff_presence_and_unaffected_av_epoch`
- `physical_commit_writer_preserves_unaffected_original_av_pair_epoch_and_stamp`
- `public_ready_writer_preserves_unaffected_original_av_pair_epoch_and_stamp`

### `connection_control::tests::replacement_sources::commit::scoped_handoff::continuation_audio`

- `failed_final_ready_keeps_original_candidate_pcm_under_registered_continuation`
- `genuine_candidate_writer_still_fences_original_continuation_pcm`
- `genuine_revocation_and_changed_binding_still_refuse_original_candidate_pcm`

### `connection_control::tests::replacement_sources::commit::scoped_handoff::negatives`

- `bounded_replacement_claim_never_creates_an_unobserved_joined_appearance`
- `expired_cancelled_and_terminal_claims_cannot_preserve_ghost_joined_presence`
- `foreign_store_cannot_use_original_handoff_or_media_read_as_authority`
- `real_last_owner_pending_presence_expires_or_cancels_without_renewing_session_grace`
- `true_conversation_and_identity_writers_still_fence_original_av_epochs_without_restore`

### `connection_control::tests::replacement_sources::commit::scoped_handoff::snapshot_reader_controls`

- `scoped_original_retirement_honors_wait_for_affected_reader`
- `snapshot_read_transaction_does_not_reserve_cleanup_writer_but_affected_reader_still_fences`

### `connection_control::tests::replacement_sources::commit::scoped_handoff::sql_ready_controls`

- `actual_ready_publisher_cannot_commit_after_original_short_operator_expiry`
- `scoped_final_ready_closed_inputs_preserve_unit_expiry_and_exact_capture_validation`
- `scoped_final_ready_constructor_rejects_forged_future_rows_under_actual_current_witness`

### `connection_control::tests::replacement_sources::commit::snapshot_binding`

- `original_presence_lifetime_snapshot_observes_without_sql_and_rejects_foreign_origin`
- `retained_lifetime_metadata_releases_retired_installation_only_after_actual_io_drains`
- `unary_snapshot_cannot_bind_a_different_real_source_origin`
- `unary_snapshot_preserves_exact_original_source_epoch_and_earliest_expiry`
- `unary_snapshot_refuses_expired_original_without_renewing_live_publication`

### `connection_control::tests::replacement_sources::commit::statement_budget`

- `a_change_to_one_operation_keeps_what_is_known_of_the_others`
- `a_replacement_stays_within_its_statement_budget`
- `a_replacement_with_its_trigger_bodies_stays_within_budget`
- `a_running_replacement_drops_only_what_its_own_rows_can_change`
- `replace_vm_steps`

### `connection_control::tests::replacement_sources::commit::terminal_retirement::fair_admission`

- `replacement_cleanup_fair_admission_drains_continuously_overlapping_short_readers`
- `replacement_cleanup_long_reader_releases_short_reservation_without_changing_facts`

### `connection_control::tests::replacement_sources::commit::transaction_diagnostics`

- `transaction_diagnostics_separate_begin_body_commit_and_unchanged_replay`

### `connection_control::tests::replacement_sources::commit::writer_boundary`

- `first_known_commit_capture_still_requires_writer_and_records_once_after_io_drains`
- `freeze_scene_read_preserves_original_and_fresh_packet_readers_but_cannot_commit`
- `public_replacement_commit_refuses_read_only_scene_without_starting_an_effect`
- `public_replacement_write_drains_old_readers_then_rederives_and_commits_once`
- `public_replacement_writer_keeps_original_expiry_and_rejects_foreign_scene`
- `recorded_commit_replay_preserves_actual_media_read_and_original_queued_epoch`

### `connection_control::tests::replacement_sources::custody`

- `replacement_reserved_candidate_refuses_ordinary_native_preparation_before_and_after_cancel`

### `connection_control::tests::replacement_sources::public_video_ledger`

- `public_video_intent_is_original_preoffer_once_and_exact_signed_offer_echo_without_epoch_change`
- `public_video_intent_rejects_actual_private_preparation_before_missing_video_mapping`
- `public_video_intent_rejects_ambiguous_saved_mapping_without_new_ids_or_effects`
- `public_video_known_unpublished_cleanup_refuses_actual_original_commit_unknown_even_after_cancel_without_metadata_change`
- `public_video_known_unpublished_cleanup_survives_original_expiry_cancel_and_revocation_without_target_grant`
- `public_video_operation_projection_never_waits_on_sql_after_its_actual_read_admission`
- `public_video_phase_kernel_is_monotonic_immutable_and_never_upgrades_incomplete_commit`
- `public_video_sql_guards_reject_registered_raw_replace_update_delete_and_keep_packet_readers_current`

### `connection_control::tests::replacement_sources::public_video_ledger::atomic_prepare`

- `public_video_atomic_failure_after_both_kernels_rolls_back_every_fact_then_retries_same_original_capture`
- `public_video_atomic_first_confirmation_exposes_intent_with_same_original_record_and_replay_under_compatible_source_read`
- `public_video_atomic_optin_refuses_legacy_confirmation_cancelled_unknown_expiry_and_ambiguous_mapping_without_mint`
- `public_video_eligibility_is_cold_same_original_read_exact_profile_and_preserves_busy_foreign_expired_errors`

### `connection_control::tests::replacement_sources::public_video_ledger::bridge_journal`

- `signed_bridge_journal_requires_original_opt_in_real_unit_exact_b_timestamp_and_original_cutoff`

### `connection_control::tests::replacement_sources::public_video_ledger::runtime_issuer::uncertain_start`

- `uncertain_start_exact_retirement_unblocks_only_historical_public_cleanup_without_commit`

### `connection_control::tests::replacement_sources::start`

- `positive_start_capture_preserves_original_queued_epoch_and_replay`
- `replacement_begin_returns_exact_start_origin_without_an_authority_or_sql_alias`
- `replacement_full_scene_read_uses_one_complete_interval_for_target_and_existing_routes`
- `replacement_media_origin_busy_reread_preserves_started_capture_and_refuses_revocation`
- `replacement_private_media_phases_are_ordered_once_only_and_capture_without_projection`
- `replacement_start_begin_writes_nothing_so_a_refused_step_insert_cannot_refuse_it`
- `replacement_start_has_separate_once_only_effect_and_fresh_provisional_generation_two_reads`
- `replacement_start_refuses_changed_parameters_and_unknown_never_repeats`
- `replacement_start_rejects_ready_assertion_and_cleanup_after_a_possible_commit`
- `replacement_start_sql_not_acquired_releases_writer_then_begins_same_original_once`
- `replacement_start_typed_deferral_never_accepts_expired_or_wrong_original_authority`
- `signed_start_capture_and_replay_do_not_park_writer_on_primary_sql`
- `uncertain_native_resource_start_needs_exact_local_retirement_and_cannot_settle_commit`
- `uncertain_private_attach_does_not_reexecute_and_exact_native_retirement_settles_only_local_resources`

### `connection_control::tests::replacement_sources::start::initial_read`

- `replacement_initial_read_cancellation_and_expiry_join_without_start_effect`
- `replacement_initial_read_rechecks_source_withdrawal_after_sql_wait_without_start`
- `replacement_initial_read_sql_and_policy_errors_are_terminal_without_effect`
- `replacement_initial_read_waits_for_primary_sql_then_reads_same_original_without_effect`

### `connection_control::tests::replacement_sources::start::mixed_authority`

- `dormant_start_activation_keeps_live_io_and_drains_real_revocation_before_uncertain_capture`
- `dormant_start_activation_preserves_queued_old_source_epoch`
- `dormant_start_projection_observer_refusal_retains_no_extra_reader_or_effect`
- `dormant_start_projection_rejects_foreign_proof_without_fallback_or_new_effect`
- `dormant_start_projection_uses_query_only_observer_under_primary_sql_custody`
- `replacement_start_coexists_with_conversation_reader_and_still_excludes_real_writer`
- `replacement_start_keeps_identity_readers_and_records_with_exact_current_read`
- `replacement_start_rechecks_current_credential_and_original_root_binding`

### `connection_control::tests::replacement_sources::start::receiver_epoch`

- `private_receiver_epoch_eligibility_ends_when_the_same_movement_commit_starts`
- `private_receiver_epoch_eligibility_observes_current_authority_and_original_root`
- `private_receiver_epoch_eligibility_requires_activation_but_not_decoded_ready`

### `connection_control::tests::replacement_sources::start::scene_snapshot::positive_ledger`

- `expired_complete_scene_refuses_ledger_begin_without_renewing_original_cutoff`
- `late_positive_unknown_or_cancelled_capture_cannot_use_read_or_revive_io`
- `ledger_nonce_is_transaction_bound_and_cannot_replace_unique_victim`
- `phase_step_collisions_and_wrong_attempt_do_not_consume_original_binding`
- `raw_read_wrong_phase_and_foreign_manager_cannot_borrow_ledger_permit`
- `scene_positive_attach_preserves_actual_io_and_original_queued_epoch_once`
- `scene_positive_readiness_preserves_io_but_activate_and_current_writer_still_exclude`
- `uncertain_capture_retains_writer_and_drains_actual_io_before_unknown`

### `connection_control::tests::replacement_sources::start::scene_snapshot::positive_ledger::candidate_activation`

- `candidate_activation_requires_confirmed_attach_and_same_complete_current_scene`
- `candidate_only_activation_preserves_original_io_stamp_and_connection_revisions`
- `candidate_only_revision_capture_rejects_outside_change_missing_extra_and_wrong_before`
- `uncertain_candidate_activation_retains_writer_and_real_io_drain`

### `connection_control::tests::replacement_sources::telephone::runtime::control_chain`

- `allocation_control_begin_excludes_only_an_original_record_reader`
- `expired_initial_submission_cap_never_renews_but_current_physical_write_is_independent`
- `submission_control_cancel_revocation_and_post_dml_error_are_terminal_not_deferral`
- `submission_control_waits_for_sql_and_same_attempt_write_remains_current_and_once_only`

### `connection_control::tests::replacement_sources::telephone::runtime::control_read`

- `allocation_control_first_fact_expiry_survives_failed_file_admission_without_renewal`
- `allocation_control_read_cancel_and_original_expiry_never_begin_effects`
- `allocation_control_read_rechecks_original_route_credential_after_actual_writer`
- `allocation_control_read_waits_for_actual_sql_after_file_admission_and_preserves_cutoff`

### `connection_control::tests::replacement_sources::telephone::runtime::media`

- `telephone_abandon_drains_original_media_read_and_records_after_revocation_without_new_io`
- `telephone_media_known_activation_has_current_independent_route_not_native_target_or_readiness`
- `telephone_media_resource_begin_once_and_exact_muted_codec_capture_cannot_claim_duplex`
- `telephone_media_resource_failure_preserves_unknown_and_late_knowledge_without_reexecution`
- `telephone_media_resource_recording_failure_rolls_back_then_only_same_capture_retries`
- `telephone_media_revocation_refuses_new_resource_read_but_known_submission_can_be_abandoned`
- `telephone_resource_reservation_drains_original_read_then_keeps_one_attempt_across_fresh_busy`

### `connection_control::tests::replacement_sources::telephone::runtime::media::continuation`

- `telephone_private_begun_phase_revocation_refuses_fresh_io_but_records_original_uncertainty`
- `telephone_private_capture_rollback_retries_same_fact_and_immutable_phase_is_retained`
- `telephone_private_phase_returns_original_custody_before_fresh_read_and_historical_writer`
- `telephone_private_phases_are_ordered_once_and_actual_audience_revisions_are_required`
- `telephone_private_scene_requires_all_native_origins_and_fences_route_writer_without_fake_peer`
- `telephone_private_unknown_then_late_capture_preserves_knowledge_without_restarting`

### `connection_control::tests::replacement_sources::telephone::runtime::media::continuation::commit`

- `telephone_established_pair_requires_independent_named_subscribe_and_both_recipient_ceilings`
- `telephone_source_native_replacement_uses_independent_current_origin_and_generation_three`
- `telephone_stream_pair_uses_exact_signed_attempt_and_independent_receive_permissions`

### `connection_control::tests::replacement_sources::telephone::runtime::media::continuation::commit::control_chain`

- `commit_control_wait_releases_old_read_before_sql_and_returns_one_fenced_cut`
- `resources_and_phase_control_admissions_preserve_original_custody_on_reader_contention`

### `connection_control::tests::replacement_sources::telephone::runtime::media::continuation::commit::final_admission`

- `telephone_cold_planning_recovers_from_actual_sql_busy_without_starting_a_second_attempt`
- `telephone_commit_preparation_and_same_attempt_readmission_keep_no_idle_writer_and_never_renew`

### `connection_control::tests::replacement_sources::telephone::runtime::media::continuation::commit::final_admission::record_fence`

- `original_sip_programme_final_scene_coexists_with_staged_successor_and_rejects_revocation`
- `original_sip_record_fences_asserted_get_recovery`
- `original_sip_record_fences_due_get_recovery`
- `original_sip_record_fences_first_and_readmitted_cut`
- `original_sip_record_fences_public_cancel`
- `original_sip_record_fences_worker_recovery`

### `connection_control::tests::replacement_sources::telephone::runtime::media::continuation::commit::return_lineage`

- `unrecorded_successor_cannot_reuse_a_retired_phone_lifetime`

### `connection_control::tests::replacement_sources::telephone::runtime::media::continuation::commit::signal`

- `established_signal_pair_holds_one_bounded_interval_and_refuses_fresh_read_after_route_revocation`
- `established_signal_pair_rejects_same_participant_native_connection`
- `established_signal_pair_requires_opposite_native_direction_and_both_recipient_ceilings`
- `established_signal_rechecks_actual_call_route_device_and_membership_lifetime`
- `established_signal_requires_independent_named_directions_without_codec_or_media_permission`

### `connection_control::tests::replacement_sources::telephone::runtime::media::continuation::commit::signal::audience`

- `established_sip_audience_captured_revision_never_rebinds_call_or_rewrites_later_state`
- `established_sip_audience_requires_complete_current_nonduplicated_scene`
- `established_sip_audience_uses_current_route_without_retired_native_credentials`
- `established_sip_captured_origin_keeps_route_authority_separate_and_owns_no_idle_reader`
- `established_sip_captured_origin_refuses_foreign_dialog_and_retired_generation`

### `connection_control::tests::replacement_sources::telephone::runtime::media::continuation::commit::signal::audience::private_primary`

- `sip_primary_captured_audience_records_its_generation_and_establishes_current_typed_context`
- `sip_primary_fresh_packet_pair_grants_only_its_current_registered_native_connection`
- `sip_primary_plan_cannot_activate_the_phone_or_give_private_audio_to_the_retained_remote`
- `sip_primary_private_dtmf_does_not_require_offer_subscribe_or_codec_permissions`
- `sip_primary_private_dtmf_pairs_use_only_the_exact_registered_consultant`
- `sip_primary_private_dtmf_rechecks_independent_current_named_signal_permissions`
- `sip_primary_private_grants_cannot_be_borrowed_by_a_public_sibling_of_the_consultant`
- `sip_primary_read_owns_only_typed_private_edges_and_releases_all_idle_readers`
- `sip_primary_read_refuses_incomplete_duplicated_and_borrowed_private_sets`
- `sip_primary_read_requires_current_named_receive_and_reciprocal_participant_ceilings`
- `sip_primary_received_private_dtmf_freezes_only_its_physical_partner_and_rechecks_on_write`
- `sip_primary_return_grants_restore_only_the_original_call_and_exclude_the_consultant`

### `connection_control::tests::replacement_sources::telephone::runtime::media::continuation::commit::signal::audience::retained`

- `retained_established_sip_return_completion_keeps_original_call_and_replays_once`
- `retained_established_sip_return_completion_uses_phone_identity_and_current_route_recipient_ceiling`
- `retained_established_sip_scene_records_its_own_revision_and_current_private_lifetime`

### `connection_control::tests::replacement_sources::telephone::runtime::media::continuation::commit::signal::gateways`

- `established_gateway_dtmf_current_rights_refuse_queued_work_but_captured_outcome_survives`
- `established_gateway_dtmf_failed_reservation_rolls_back_and_retries_original_schedule_only`
- `established_gateway_dtmf_freezes_actual_committed_generation_without_initial_or_native_surrogate`
- `established_gateway_dtmf_recovery_preserves_original_reserved_uncertainty_and_never_replays`
- `established_gateway_dtmf_schema_refuses_wrong_call_generation_route_or_borrowed_native_facts`
- `established_gateway_dtmf_snapshot_digest_includes_recipient_only_reservation`

### `connection_control::tests::replacement_sources::telephone::runtime::media::continuation::commit::signal::received`

- `established_received_dtmf_directions_are_independent_and_known_output_survives_route_revocation`
- `established_received_dtmf_original_input_replay_rechecks_route_ceiling_without_recapturing_audience`
- `established_received_dtmf_owns_logical_member_and_real_call_without_borrowing_retired_credentials`
- `established_received_dtmf_single_current_interval_blocks_revocation_without_queued_readers`
- `established_received_dtmf_snapshot_detects_recipient_reservation_and_sql_origin_kind_is_immutable`
- `established_received_dtmf_successor_preserves_reserved_unknown_and_never_replays_input`

### `connection_control::tests::replacement_sources::telephone::runtime::media::continuation::commit::signal::received::refresh`

- `dtmf_refresh_native_source_and_native_recipient_use_applied_epoch_without_changing_lineage`
- `dtmf_refresh_received_queued_recipient_keeps_original_epoch_and_fresh_input_uses_current_view`

### `connection_control::tests::telephone_route`

- `a_dtmf_only_reduction_preserves_the_admitted_sip_route_under_the_held_writer`

### `connection_control::tests::telephone_route::scope`

- `a_broader_credential_change_always_wins_in_one_transaction`

### `credential_issuance::tests`

- `admission_refuses_escalation_tenant_expiry_and_unknown_authority_fields_atomically`

### `identity_durable_keys::tests`

- `keys_are_recorded_once_and_read_with_the_credential_facts`

### `provider_message_endpoints::tests`

- `binding_registration_is_atomic_exact_and_immutable`
- `endpoint_or_account_change_after_claim_refuses_before_io`
- `scoped_claim_skips_older_unmounted_routes_without_consuming_their_jobs`

### `runtime_sql_indexes::schedule_tests`

- `scheduling_partial_indexes_keep_one_statement_and_bounded_write_cost`

### `session_control::tests`

- `camera_mismatch_stale_revision_spoof_and_changed_intent_preserve_existing_session`
- `cancellation_requires_unaccepted_session_and_preserves_pending_invitees_after_acceptance`
- `canonical_session_context_delivery_validates_the_exact_historical_journal_body`
- `canonical_session_context_filters_both_principals_before_limits_and_omissions`
- `canonical_session_context_retains_observed_outcomes_and_source_attribution`
- `current_session_participant_can_end_with_only_named_permission_and_replay_requires_current_rights`
- `existing_session_invitation_adds_only_explicit_participants_and_reject_does_not_end_others`
- `identity_invitation_resolves_current_participants_without_rewriting_original_intent`
- `invitation_or_departed_session_presence_does_not_grant_whole_session_end`
- `journal_fanout_keeps_recipient_order_correlation_and_atomicity`
- `mixed_session_can_accept_explicit_screen_without_claiming_audio_or_camera_support`
- `ordinary_session_context_keeps_invite_accept_history_and_admits_its_exact_delivery`
- `parallel_sessions_keep_main_identity_and_roles_while_unconnected_capabilities_change`
- `public_session_invite_accept_leave_role_and_end_keep_general_presence_and_main_id`
- `screen_upgrade_requires_original_offer_and_own_explicit_acceptance`
- `solo_session_keeps_one_original_participant_and_can_grow_without_rewriting_replay`
- `terminal_record_intent_preserves_each_explicit_numeric_reason_code`
- `terminal_session_journal_keeps_original_metadata_for_each_authorized_recipient`

### `session_control::tests::assistant_join`

- `assistant_join_is_never_reconstructed_from_a_historical_accept`
- `assistant_join_is_single_use_and_old_appearances_cannot_claim_a_rejoin`

### `session_control::tests::end_capacity`

- `acceptance_requires_history_and_both_operation_events_before_dispatch`

### `session_control::tests::end_fence`

- `a_held_end_prevents_a_new_accept_but_preserves_replay_and_unrelated_sessions`

### `session_control::tests::end_journal`

- `the_terminal_operation_uses_the_original_actor_epoch_and_recipient_ceiling`

### `session_control::tests::end_projection`

- `failed_terminal_append_rolls_back_the_actual_store_and_same_signal_can_retry`
- `fresh_end_after_activation_distinguishes_authorized_conflict_from_denial`

### `session_control::tests::end_scope`

- `a_stale_or_rolled_back_end_never_consumes_the_live_roster`

### `sessions::lifetime_tests`

- `lost_membership_unknown_and_storage_failure_never_classify_as_terminal`

### `tasks::tests::effect_questions`

- `another_task_can_answer_the_verified_initiating_question_under_its_own_grant`

### `tasks::tests::grant_boundaries`

- `lost_membership_and_removed_issuer_operations_deny_previous_authority`

### `tasks::tests::grants`

- `forged_signature_unknown_grant_wrong_origin_and_changed_metadata_are_denied`
- `issuance_retry_after_restart_regenerates_secret_without_extending_expiry_or_leaking_it`

### `tasks::tests::lifecycle`

- `valid_origin_and_failed_terminal_state_are_retained`

### `tasks::tests::local_access`

- `grant_write_failure_rolls_back_registration_and_original_intent_recovers`
- `local_install_replay_and_conflicting_intent_preserve_one_binding_and_secret`

### `tasks::tests::native_reply`

- `unknown_wrong_conversation_undelivered_and_ambiguous_questions_do_not_mutate`

### `tasks::tests::recall`

- `old_required_fact_outside_initial_context_is_recalled_without_other_conversation_leakage`

### `tasks::tests::recall_authority`

- `current_grant_and_backing_authority_apply_to_every_continuation_page`

### `tasks::tests::recall_sources`

- `missing_message_source_is_explicit_and_does_not_prevent_later_recall`
- `session_recall_has_recorded_timestamp_and_current_ended_leg_metadata`

### `tasks::tests::reply_races`

- `concurrent_assignment_to_two_tasks_commits_exactly_one_route`

### `tasks::tests::retained_inspection`

- `retained_inspection_still_requires_current_reader_scope_owner_membership_and_lifetime`
- `terminal_tasks_and_closed_conversations_retain_authorized_owner_journal_and_sources`

### `tasks::tests::sms_policy`

- `removal_and_stale_lease_cannot_fall_back_to_another_eligible_purpose`
- `sms_storage_failure_preserves_pending_job_without_dispatch_ack`
- `task_dispatch_uses_its_selected_purpose_for_owner_and_invocation`

### `tests`

- `actual_sqlite_full_rolls_back_without_acceptance`
- `ephemeral_sqlite_full_rolls_back_without_acceptance`

### `transitions::initial_telephone::tests`

- `answer_accepts_only_own_invited_participant_without_publishing_readiness`
- `initial_confirmed_cleanup_retires_an_already_fenced_session_end_without_another_generation`
- `initial_ready_activation_rechecks_endpoint_route_generation_runtime_and_membership`
- `initial_ready_activation_storage_failure_retries_metadata_without_new_media_or_operation_effects`
- `initial_ready_phone_waits_for_other_accepted_participants_and_rows_cannot_rebuild_origin_custody`
- `initial_recovery_without_signaling_can_retire_dormant_but_submission_stays_unknown`
- `unsupported_answer_codec_keeps_fact_and_rolls_back_own_acceptance`

### `transitions::initial_telephone::tests::signal`

- `initial_signal_rechecks_physical_endpoint_route_and_participant_lifetime`
- `initial_sip_audience_captured_revision_never_revives_retired_or_overwrites_newer_observation`

### `transitions::native_recovery::pending::deadlines`

- `deadlines_follow_live_lease_expiry_and_queue_not_history_or_uncertain_outcomes`

### `transitions::native_recovery::pending::tests`

- `no_work_uses_both_existing_indexes_and_no_history_steps`

### `transitions::provider_sessions::tests`

- `active_provider_refuses_unprojectable_role_change_before_session_mutation`
- `captured_response_releases_transport_fence_and_survives_command_revocation_without_acceptance`
- `competing_resolution_captures_cannot_retarget_or_reopen_the_first_confirmed_resource`
- `correlated_resource_collision_quarantines_and_a_stale_lookup_cannot_overwrite_that_conflict`
- `correlation_requires_declared_capability_and_a_settled_unknown_submission`
- `established_provider_stops_on_observer_membership_or_conversation_close`
- `established_provider_uses_own_credentials_and_current_assistant_endpoint`
- `failed_resolution_commit_rolls_back_proof_effect_projection_and_journal_before_read_only_replay`
- `immutable_sql_bindings_prevent_retarget_reset_and_retained_identity_deletion`
- `missing_uncorrelated_or_still_claimed_resolution_proofs_leave_the_original_quarantine_unchanged`
- `resolution_schema_refuses_implicit_binding_unverified_proof_or_mutable_resolution_history`
- `role_change_preserves_historical_visibility_without_reusing_old_dispatch_authority`
- `terminal_quarantine_resolution_confirms_absence_without_end_and_redacts_retained_private_ids`
- `typed_quarantine_resolution_after_restart_retains_original_conflict_and_owns_only_the_distinct_resource`
- `uncertain_creation_correlation_after_restart_keeps_original_binding_and_cleans_after_revocation`

### `transitions::tests`

- `administration_child_cannot_adopt_live_transition_worker`
- `authority_is_rechecked_after_commit_callback_and_invalid_local_scope_rolls_back`
- `backup_after_submit_is_unknown_reserved_and_never_automatically_submitted_again`
- `cancellation_before_commit_fences_late_worker_and_new_controller_can_reserve`
- `completion_storage_failure_rolls_back_local_role_change_and_same_worker_recovers`
- `concurrent_workers_and_duplicate_submission_have_one_external_attempt`
- `confirmed_creation_requires_explicit_compensation_before_cancel_reconciliation`
- `conversation_role_revision_race_prevents_an_incompatible_handoff_commit`
- `expired_unclaimed_work_settles_without_dispatch_and_tombstones_never_reuse_ids`
- `full_effect_budget_keeps_a_separate_bounded_compensation_lane`
- `full_journal_cannot_keep_an_old_worker_authorized_and_explicit_repair_uses_terminal_room`
- `local_decision_and_completion_are_atomic_and_cancel_after_commit_cannot_undo_it`
- `process_crashes_cover_durable_boundaries_without_duplicate_callbacks_or_partial_local_commit`
- `protected_graph_commit_and_reconciliation_wait_for_current_delivery`
- `shared_capacity_keeps_room_for_a_terminal_cancel_decision_and_its_causal_event`
- `stable_owner_replay_conflict_current_scope_and_connection_epoch_are_enforced`
- `stale_lease_and_membership_readmission_cannot_restore_old_execution_authority`

### `transitions::tests::authority_rows`

- `authority_rows_do_not_render_the_public_journal_page`
- `authority_rows_preserve_effects_uncertainty_and_full_public_status`
- `authority_rows_still_refuse_current_scope_and_connection_epoch_changes`
- `decision_source_authorization_omits_history_but_preserves_current_permission`
- `source_scope_admission_does_not_render_status_history_or_relax_claims`

### `transitions::tests::authority_tests`

- `administration_recovery_skips_live_foreign_workers_and_rechecks_exact_batch_ids`
- `bounded_worker_batches_drain_large_valid_state_on_open_and_preserve_unknown_effects`
- `changed_decision_target_conflicts_without_borrowing_another_conversation_fence`
- `model_quarantine_does_not_starve_later_work_in_a_one_item_recovery_batch`
- `operation_admission_leases_effects_cancel_and_reconcile_wait_for_delivery`
- `operation_get_and_admission_replay_fence_lazy_recovery_without_resubmission`
- `purge_batches_skip_unsettled_old_rows_and_wait_for_current_delivery`

### `transitions::tests::operation_namespace`

- `a_racing_control_and_runtime_admission_have_one_owner`
- `stored_end_blocks_unswitched_transition_and_control_even_after_restart`
- `stored_transition_blocks_the_same_principals_end_but_allows_another_issuer`

### `transitions::tests::peer_operations::intent_birth`

- `intent_birth_permit_rejects_foreign_unit_forged_rows_and_unique_victims`

## Test programs of earlier gates

The December 29 review retained all 128 earlier-gate program targets, including
all 57 assigned to the confirming inventory. The load program also compiles two tests
from [listener retirement](../../crates/connect-server/tests/support/listener_retirement.rs).
Both `retirement::only_connection_refused_proves_a_listener_closed` and
`retirement::an_accepting_listener_is_observed_as_open` must pass on Linux.

## Retired tests on the old SDK client (v0.1.1)

The owner said on 1 January 2027 that no test should use the old SDK clients (`ConnectClient` in Rust,
`NativeClient` and `HttpClient` in Python and TypeScript). The 21 tests below use `ConnectClient` and are red
because the server answers its conversation commands with `unsupported-command`. They stay in the repository
until the first change after v0.1.1, which deletes them with the lists that name their files, and they are not
run as evidence. For the old client itself it is not known whether the product still does this; what a test
guarded is stood for today by the tests named on its line, each required by name in the same run. They were
chosen by reading and none was proven by a planted fault. Where no newer
test is named, the proof is owed and the line says so.

- `duplicate_composition_is_rejected_before_worker_claims` in `connect-server` `connector_template`: owed: the port to the current client from draft PR 78
- `final_callback_before_attempt_response_retains_answer_once` in `connect-server` `connector_template`: owed: the port to the current client from draft PR 78
- `independent_incoming_replay_checks_current_expiry_and_external_binding` in `connect-server` `connector_template`: owed: the port to the current client from draft PR 78
- `invalid_or_unready_composition_cannot_persist_contracts_or_claim_work` in `connect-server` `connector_template`: owed: the port to the current client from draft PR 78
- `normalized_host_receipts_preserve_sources_terminal_order_and_current_authority` in `connect-server` `connector_template`: owed: the port to the current client from draft PR 78
- `receive_only_manifest_retains_ingress_but_fails_outbound_before_claim_or_provider_call` in `connect-server` `connector_template`: owed: the port to the current client from draft PR 78
- `template_context_and_independent_contact_survive_host_and_adapter_restart` in `connect-server` `connector_template`: owed: the port to the current client from draft PR 78
- `unknown_effect_is_not_repeated_after_worker_and_adapter_restart` in `connect-server` `connector_template`: owed: the port to the current client from draft PR 78
- `wrong_attempt_receipt_preserves_original_uncertainty_and_exact_id_reconciliation` in `connect-server` `connector_template`: owed: the port to the current client from draft PR 78
- `failed_result_commit_updates_health_and_preserves_uncertain_work_without_resend` in `connect-server` `entry_connector`: owed: the port to the current client from draft PR 78
- `independent_context_adapter_uses_composition_only_and_survives_restart` in `connect-server` `entry_connector`: owed: the port to the current client from draft PR 78
- `installed_task_host_keeps_sms_callbacks_separate_from_control_and_requires_signature` in `connect-server` `gate4_vapi_host_webhook`: newer tests named, not proven by a planted fault: `canonical_https_hosting::production_https_surfaces_enforce_current_auth_origins_and_tls_only_credentials` (connect-server--gate6_canonical_runtime): on the callback listener of today's server a callback without a signature or with a changed body is refused, a signed one is taken, and an application or administration address is not found there; the old task host that opened such a listener itself is not tested
- `two_native_clients_recover_messages_and_receive_wait_boundary_insert` in `connect-server` `native_messaging`: newer tests named, not proven by a planted fault: `canonical_signed_send_shares_receipt_with_control_and_history_is_ordered_and_scoped` (connect-service--gate6_canonical_dispatch), `dropping_initial_event_wait_preserves_the_one_owned_subscription_and_ack_boundary` (connect-client--lib): two signed clients, send and read in order, a waiting reader gets the next fact
- `deadline_closes_peer_without_hidden_retries_or_new_logical_ids` in `connect-server` `sdk_facade`: newer tests named, not proven by a planted fault: `incomplete_exchange_deadline_retires_all_active_exchanges` (connect-client--lib), `a_write_that_expires_before_its_first_byte_is_not_submitted` (connect-client--lib): a deadline ends the exchange, nothing is sent again under a new name
- `typed_facade_and_cancellation_preserve_durable_ids_and_cursors` in `connect-server` `sdk_facade`: newer tests named, not proven by a planted fault: `cancelling_while_parked_preserves_the_original_cursor` (connect-client--lib), `native_data_send_cancellation_preserves_original_uncertainty_and_recovers_without_resubmission` (connect-client--lib): a cancelled call keeps its name and its cursor
- `conversation_headers_match_payload_and_legacy_missing_headers_still_work` in `connect-server` `transport_parity`: the promise is gone: the old wire with optional headers is refused as a whole (unsupported-command); the current commands carry the conversation in the signed body
- `every_positive_operation_fixture_executes_on_both_transports` in `connect-server` `transport_parity`: newer tests named, not proven by a planted fault: `canonical_http_sdk_uses_shared_commands_receipts_membership_and_cursor_facts` (connect-server--gate6_canonical_runtime): the same commands over HTTP and the signed connection give the same receipts; the old fixture file itself is no longer valid input
- `large_escaped_pages_fit_wire_budget_and_resume_without_skipping` in `connect-server` `transport_parity`: newer tests named, not proven by a planted fault: `canonical_conversation_family_preserves_policy_roles_pagination_and_close_recovery` (connect-service--gate6_canonical_dispatch), `event_count_and_byte_overflow_report_resync_without_advancing_unreturned_cursor_or_stalling_control` (connect-client--lib): pages resume without a gap and an oversized page does not move the cursor; NOT covered: bodies with many escaped characters at the size limit
- `native_and_ws_share_state_replay_authority_and_notifications` in `connect-server` `transport_parity`: newer tests named, not proven by a planted fault: `canonical_http_sdk_uses_shared_commands_receipts_membership_and_cursor_facts` (connect-server--gate6_canonical_runtime), `canonical_send_replays_through_control_and_history_filters_share_current_policy` (connect-service--gate6_messages), `independent_http3_signed_control_and_reconnect_share_native_receipt_eddsa` (connect-server--gate6_canonical_webtransport): two entries share state, replay and rights
- `expiry_and_identity_scoped_cursors_apply_to_both_active_transports` in `connect-server` `transport_pressure`: newer tests named, not proven by a planted fault: `event_resync_authority_and_scope_shape_failures_retire_only_the_reader_with_its_original_cursor` (connect-client--lib), `actual_tcp_idle_signed_peers_retire_for_store_key_device_credential_identity_root_and_key_expiry` (connect-service--gate6_store_peer_authority): an expired login ends its connections; a cursor of another identity is refused
- `stalled_readers_are_bounded_and_healthy_peer_recovers_all_journal_pages` in `connect-server` `transport_pressure`: newer tests named, not proven by a planted fault: `event_count_and_byte_overflow_report_resync_without_advancing_unreturned_cursor_or_stalling_control` (connect-client--lib), `invitation_count_and_byte_overflow_refuses_retained_work_without_stalling_other_control` (connect-client--lib): a reader that does not read is bounded and does not stall the others

## Tests of earlier gates taken out on 29 December 2026

The owner agreed on 29 December 2026 (decision card, 01:18 UTC) that these tests are not ported for gate 6.
They were red in the rehearsal of the confirming run on `3b2feee44` and are not run as evidence: each uses the
old SDK client or fails in its own set-up before it reaches the product. For each of them it is not known
whether the product still does this.

- `gate3_media_pressure` (`connect-server`), the whole program: `short_media_pressure_smoke`
- `gate3_parity` (`connect-server`), the whole program: `gate_three_state_is_shared_by_native_quic_and_http`
- `gate3_vapi_media` (`connect-server`), the whole program: `accepted_session_bridges_native_audio_and_bounded_context_to_vapi`
- `gate3_vapi_queue` (`connect-server`), the whole program: `production_vapi_burst_is_bounded_and_cancellation_tears_down_both_legs`, `server_shutdown_retires_an_active_saturated_native_vapi_pair`
- `gate4_agent_authority` (`connect-server`), the whole program: `actual_normal_credential_expiry_denies_discovery_and_accepted_receipt_replay`, `ordinary_credential_cannot_select_foreign_actor_conversation_task_or_provider_authority`, `ordinary_inspection_reports_current_named_access_without_secret_or_actor_selectors`, `revocation_denies_existing_mcp_native_replay_and_new_work_without_affecting_peer`
- `gate4_agent_communications` (`connect-server`), the whole program: `independent_incoming_contact_is_visible_and_answered_without_a_task_grant`, `one_reusable_credential_has_native_receipts_in_two_conversations_after_restart`, `ordinary_history_recovers_old_context_beyond_the_recent_projection`
- `gate4_agent_diagnostics` (`connect-server`), the whole program: `fresh_owner_inspection_discovers_effects_and_runs_documented_cli_after_revoke`, `retained_diagnostics_do_not_mask_revocation_of_the_current_reader`
- `gate4_agent_optional_tasks` (`connect-server`), the whole program: `explicit_narrow_mcp_grant_keeps_its_bound_schema_and_cannot_create_conversations`, `operator_replaces_a_revoked_agent_key_for_retained_inspection_without_restoring_old_effects`, `optional_task_defaults_and_explicit_reply_work_without_invocation_grants`
- `gate4_agent_parity` (`connect-server`), the whole program: `all_communication_tools_match_native_normal_credential_outcomes`, `ordinary_discovery_availability_delivery_and_close_do_not_expose_private_configuration`
- `gate4_native_grant_lifecycle` (`connect-server`), by name: `fresh_grant_preserves_one_logical_send_and_cancel_denies_current_peers`
- `gate4_native_grants` (`connect-server`), by name: `narrow_native_grant_negotiates_exact_task_and_enforces_current_scope_on_replay`
- `gate4_native_media` (`connect-server`), by name: `an_invited_task_participant_accepts_and_joins_voice_with_its_own_narrow_grant`
- `gate4_native_tasks` (`connect-server`), the whole program: `native_claim_assignment_cancel_and_reconnect_use_retained_records`, `native_question_reply_recall_and_terminal_receipts_keep_the_same_conversation`, `native_task_profile_is_explicit_and_does_not_expand_messaging_authority`
- `gate4_provider_tasks` (`connect-server`), the whole program: `task_grants_bound_provider_context_and_replies_across_native_and_http`
- `gate4_task_diagnostics` (`connect-server`), the whole program: `independent_cli_uses_scoped_sdk_and_rejects_unauthorized_task_without_fallback`, `missing_notification_catches_up_exact_reply_without_consuming_or_exposing_content`, `owner_sees_unassigned_metadata_and_explicit_paging_while_bad_cursor_fails`
- `gate4_task_uncertainty` (`connect-server`), the whole program: `accepted_task_send_without_receipt_is_not_redispatched_after_server_restart`, `snapshot_restores_uncertain_effect_without_redispatch_and_rechecks_current_grant`
- `gate4_task_wire` (`connect-server`), by name: `another_conversation_and_nested_task_command_cannot_escape_task_scope`, `cached_task_support_cannot_borrow_a_revoked_backing_credential`, `valid_task_wait_has_its_wait_budget_plus_the_exchange_deadline`
- `gate4_vapi_host_chat` (`connect-server`), the whole program: `callback_expiry_retires_only_the_invocation_and_leaves_conversation_available`, `chat_restart_reuses_one_creation_and_one_visible_mcp_effect`, `invalid_owner_or_callback_fails_before_intent_or_provider_dispatch`, `issued_task_owner_uses_separate_admin_without_exporting_either_credential`, `ready_means_shutdown_signals_are_already_installed`, `stopping_during_creation_keeps_uncertain_intent_and_drains_without_ready`, `uncertain_creation_requires_exact_resource_reconciliation_without_repost`
- `gate4_vapi_host_voice` (`connect-server`), the whole program: `installed_voice_uses_task_tools_and_duplex_quic_without_recreating_a_leg`
- `gate4_vapi_pending_continuation` (`connect-server`), the whole program: `slow_provider_effect_remains_pending_then_reconnect_catches_up_exact_reply_once`
- `gate4_vapi_post_call` (`connect-server`), the whole program: `voice_question_and_decision_survive_restart_then_chat_replies_once_in_same_task`
- `gate5_contact_interface_parity` (`connect-server`), by name: `actual_python_typescript_native_helper_and_http_contact_methods`, `native_http_json_cli_mcp_share_receipts_current_authority_and_no_sms_consent`, `original_owner_revocation_denies_completion_receipt_on_all_control_interfaces`
- `gate5_native_video` (`connect-server`), the whole program: `native_video_preserves_rtp_fragments_audio_and_session_history`
- `gate5_session_interface_parity` (`connect-server`), the whole program: `audio_video_session_receipts_match_eight_public_entry_points`
- `gate5_video_failures` (`connect-server`), by name: `current_credential_revocation_ends_av_and_cannot_recreate_media_on_replay`, `durable_session_end_stops_both_streams_and_denies_a_stale_attachment`, `edited_display_metadata_cannot_retarget_teardown_or_lose_owned_routes`, `one_native_end_terminates_the_counterpart_and_allows_a_new_live_attachment`, `physical_native_peer_loss_is_transport_failure_and_terminates_counterpart`, `server_restart_reconciles_live_video_without_resurrecting_media_or_losing_context`
- `gate5_video_transport` (`connect-server`), by name: `shutdown_joins_incomplete_browser_av_peers_and_native_attachment_within_five_seconds`, `two_authenticated_webrtc_participants_exchange_video_and_audio_through_connect`
- `gate6_canonical_operations` (`connect-server`), the whole program: `actual_canonical_conversation_quic_http_native_sdk_recovery_and_idle_worker`, `actual_canonical_membership_unread_reply_rotation_and_http_native_replay_share_one_ledger`, `actual_canonical_message_unread_ack_reconnect_and_rotation_recover_one_shared_receipt`, `actual_canonical_quic_lazy_operation_recovery_preserves_unknown_effect_across_reconnect_without_resubmission`, `actual_canonical_quic_operation_denials_and_reconnect_preserve_current_ledger_authority`, `actual_canonical_quic_operation_get_cancel_reconcile_share_http_and_sdk_decision_ids`, `actual_canonical_quic_policy_busy_and_storage_refusals_are_retryable_without_decision_mutation`, `actual_canonical_subscription_capacity_replacement_and_http_cursor_parity`, `actual_canonical_subscription_credential_revocation_has_no_idle_guard_and_emits_terminal_pair`, `actual_canonical_subscription_does_not_revive_after_member_removal_and_readmission`, `actual_canonical_subscription_refresh_retires_old_stream_without_borrowing_successor_scope`, `actual_canonical_subscription_snapshot_live_journal_catchup_and_lease_end_resync`, `read_receipts::actual_canonical_read_reports_share_native_http_replay_and_project_only_opted_in_receipts`, `read_receipts::actual_canonical_receipt_pages_preserve_all_cursors_across_typed_hint_batch_boundaries`
- `gate6_membership_control` (`connect-server`), the whole program: `all_membership_actions_share_receipts_across_mcp_native_http_and_public_sdks`, `membership_http_and_mcp_require_named_scopes_and_closed_authority_fields`
- `gate6_messages` (`connect-server`), the whole program: `addressed_binary_message_has_identical_receipt_and_private_history_across_current_facades`
- `gate6_operations` (`connect-server`), the whole program: `fresh_exchanges_and_current_credentials_share_one_durable_transition_receipt`
- `gate6_receipts` (`connect-server`), the whole program: `recipient_receipts_and_opt_in_read_reports_share_native_http_mcp_and_sdk_policy`
- `gate6_replacement_video` (`connect-server`), by name: `sdk_handles::replacement_video_recovery::readiness::representative::signed_es256_full_62_second_six_source_two_session_four_move_av_data_programme_joins_original_owners`, `sdk_handles::replacement_video_recovery::readiness::representative::signed_full_62_second_six_source_two_session_four_move_av_data_programme_joins_original_owners`, `sdk_handles::replacement_video_recovery::readiness::representative::signed_parallel_original_allocations_release_authority_while_scene_coordinator_is_held`, `sdk_handles::replacement_video_recovery::readiness::representative::signed_six_source_two_session_fragmented_vp8_handoffs_preserve_old_playout_and_decode_candidates` (these four fail waiting for a table row that the design removed; what they guarded is not mapped to a newer test), `sdk_handles::replacement_video_recovery::signed_admitted_native_publisher_recovers_keyframe_before_captured_metadata_sql`, `sdk_handles::replacement_video_recovery::signed_allocation_capture_releases_writer_while_primary_sql_is_owned`, `sdk_handles::replacement_video_recovery::signed_allocation_capture_settles_original_after_operator_withdrawal_but_refuses_reply`, `sdk_handles::replacement_video_recovery::signed_allocation_final_reply_preserves_actual_old_route_and_original_queued_epoch`, `sdk_handles::replacement_video_recovery::signed_allocation_final_reply_source_revocation_drains_io_and_refuses_same_original`, `sdk_handles::replacement_video_recovery::signed_attach_read_custody_preserves_original_route_during_actual_core_boundary`, `sdk_handles::replacement_video_recovery::signed_attach_read_custody_revocation_cuts_original_epoch_and_drains_real_io`, `sdk_handles::replacement_video_recovery::signed_data_session_upgraded_to_av_opus_replacement_decodes_private_audio_and_video`, `sdk_handles::replacement_video_recovery::signed_native_control_preserves_subscription_recovery_and_replacement_gates`, `sdk_handles::replacement_video_recovery::signed_native_panicked_preparation_keeps_compensation_and_failed_drain`, `sdk_handles::replacement_video_recovery::signed_native_ready_replay_keeps_committed_custody_through_capture_sql`, `sdk_handles::replacement_video_recovery::signed_native_unpolled_preparation_keeps_watcher_compensation`, `sdk_handles::replacement_video_recovery::signed_opus_replacement_decodes_private_audio_and_preserves_video_epoch`, `sdk_handles::replacement_video_recovery::signed_opus_replacement_video_plan_contention_recovers_same_original_operation`, `sdk_handles::replacement_video_recovery::signed_postcommit_data_subscription_recovers_same_prepared_candidate_after_real_authority_contention`, `sdk_handles::replacement_video_recovery::signed_private_activate_preserves_original_route_and_queued_epoch`, `sdk_handles::replacement_video_recovery::signed_private_activate_revocation_cuts_original_epoch_and_drains_real_io`, `sdk_handles::replacement_video_recovery::signed_private_delta_bootstrap_recovers_lost_hint_without_another_video_frame`, `sdk_handles::replacement_video_recovery::signed_private_delta_bootstrap_requires_actual_current_hint_before_ready`, `sdk_handles::replacement_video_recovery::signed_private_readiness_cannot_outlive_its_exact_original_reservation_expiry`, `sdk_handles::replacement_video_recovery::signed_private_readiness_cannot_survive_original_physical_target_cancellation`, `sdk_handles::replacement_video_recovery::signed_private_readiness_outlives_start_snapshot_without_renewing_original_reservation`, `sdk_handles::replacement_video_recovery::signed_private_readiness_rechecks_current_original_operator_revocation`, `sdk_handles::replacement_video_recovery::signed_private_receiver_epoch_lookup_uses_current_published_owner_under_registry_writer`, `sdk_handles::replacement_video_recovery::signed_private_receiver_epoch_published_owner_keeps_same_registration_and_fresh_history`, `sdk_handles::replacement_video_recovery::signed_production_replacement_codec_change_preserves_video_and_adopts_new_audio`, `sdk_handles::replacement_video_recovery::signed_production_replacement_hold_resume_recovers_both_video_directions`, `sdk_handles::replacement_video_recovery::signed_production_replacement_transfers_video_and_recovers_fresh_frames_in_both_directions`, `sdk_handles::replacement_video_recovery::signed_replacement_commit_preserves_current_owner_under_registry_contention`, `sdk_handles::replacement_video_recovery::signed_replacement_initial_mute_dispatch_uses_exact_held_target_under_registry_contention`, `sdk_handles::replacement_video_recovery::signed_replacement_initial_mute_retains_current_owners_under_registry_contention`, `sdk_handles::replacement_video_recovery::signed_replacement_original_registration_outlives_its_preparation_cutoff`, `sdk_handles::replacement_video_recovery::signed_replacement_preparation_preserves_current_authority_under_registry_contention`, `sdk_handles::replacement_video_recovery::signed_signal_read_custody_preserves_original_route_during_actual_core_boundary`, `sdk_handles::replacement_video_recovery::signed_signal_read_custody_revocation_cuts_original_epoch_and_drains_real_io`, `sdk_handles::replacement_video_recovery::signed_surviving_sdk_receiver_gets_new_epoch_before_captured_metadata_sql`, `sdk_handles::replacement_video_recovery::signed_three_participant_replacement_reads_nonretained_source_in_current_scene`
- `gate3_authority` (`connect-store`), the whole program: `gate_three_authority_and_provider_outcomes_fail_closed`
- `gate6_schema` (`connect-store`), by name: `gate6_backup_preserves_ids_audiences_unknown_effects_and_fences_live_claims`, `gate6_constraints_reject_rebinding_stale_epoch_cross_owner_and_false_completion`, `gate6_snapshot_digest_covers_new_private_and_effect_metadata`

## Tests of old code paths taken out on 1 January 2027

The owner said on 1 January 2027 that tests which use old code are not needed. These 23 tests fail in their own
set-up before they reach the product: they read or write tables that the product no longer uses, drive the
Store without the running service, or use the old SDK clients. They are not run as evidence, and it is not
known whether the product still does this.

- `python_and_typescript_sdks_use_verified_native_quic_and_share_http_receipts` in `connect-server` `language_sdks`: uses the old Python and TypeScript SDK clients, whose request the server answers "Invalid canonical JSON-lines request"; what it guarded (the Python and the TypeScript SDK get the same answers over the native connection as over HTTP: health, create, send, history, capabilities; a changed repeat is conflict; a bad key is unauthorized) is shown only in part today: connect-server--gate6_application_sdk :: application_and_signed_clients_share_current_authority_health_and_mutation_receipts ; connect-server--gate6_canonical_runtime :: installed_python_eddsa_native_recovers_after_restart_and_enforces_current_authority, installed_python_es256_native_recovers_after_restart_and_enforces_current_authority, installed_typed_node_sdk_recovers_typed_operations_and_current_authority; the old clients (sdk/tests/python_probe.py, connect_sdk NativeClient and HttpClient) are gone from the wire. The first test compares an application client over HTTP with a signed client for health and receipts in Rust. The three installed SDK tests are #[ignore] and only start from scripts/check-gate-6-sdks.py with an installed wheel or Node package: they count only if that script is in the run. No test compares one Python or TypeScript client over both transports answer for answer.
- `replay_conflict_receipt_history_cursor_and_close_survive_restart` in `connect-store` `conversations`: drives conversation commands through the Store without the running service and gets an empty inbox; what it guarded (a repeated send reads the same answer, a changed repeat is conflict, a cursor of one person is refused for another, the status of a request can be read, all still after a restart; a send after close is conversation-closed) is shown today by connect-service--gate6_canonical_dispatch :: canonical_signed_send_shares_receipt_with_control_and_history_is_ordered_and_scoped ; connect-service--gate6_canonical_dispatch :: canonical_conversation_family_preserves_policy_roles_pagination_and_close_recovery ; connect-server--restart_after_every_command :: people::after_every_command_of_a_message and people::after_every_command_of_a_conversation
- `serialized_capacity_and_failed_sqlite_write_never_acknowledge` in `connect-store` `conversations`: reads the column closed of the table conversations itself, which the product no longer fills; what it guarded (two sends against room for one message body: one is accepted; a body over the limit is invalid; a close whose save fails reads storage-unavailable, leaves no receipt and the conversation open) is shown today by connect-store lib :: session_control::ending::budget::tests::capacity::two_writers_race_for_the_last_message_bytes_and_table_admission_counts_journaled_bodies ; connect-server--behaviour_session_end :: a_close_whose_only_save_failed_leaves_the_conversation_open (with half-closed-conversation 0001) ; connect-server--restart_after_every_command :: people::after_every_command_of_a_conversation
- `conversation_close_revision_reason_and_retained_rejection_are_atomic` in `connect-store` `gate6_conversation_control`: drives conversation commands through the Store without the running service; SQLite refuses with "operation names have moved to the journal"; newer tests named, not proven by a planted fault: connect-service--gate6_canonical_dispatch canonical_conversation_family_preserves_policy_roles_pagination_and_close_recovery
- `conversation_concurrent_retry_commits_one_id_and_storage_failure_reserves_nothing` in `connect-store` `gate6_conversation_control`: drives conversation commands through the Store without the running service; SQLite refuses with "operation names have moved to the journal"; newer tests named, not proven by a planted fault: connect-service--gate6_canonical_dispatch canonical_conversation_family_preserves_policy_roles_pagination_and_close_recovery
- `conversation_create_rejects_spoof_duplicate_metadata_and_changed_same_id` in `connect-store` `gate6_conversation_control`: drives conversation commands through the Store without the running service; SQLite refuses with "operation names have moved to the journal"; newer tests named, not proven by a planted fault: connect-service--gate6_canonical_dispatch canonical_conversation_family_preserves_policy_roles_pagination_and_close_recovery
- `conversation_list_bounds_closed_facts_and_keeps_a_fixed_row_highwater` in `connect-store` `gate6_conversation_control`: drives conversation commands through the Store without the running service; SQLite refuses with "operation names have moved to the journal"; newer tests named, not proven by a planted fault: connect-service--gate6_canonical_dispatch canonical_conversation_family_preserves_policy_roles_pagination_and_close_recovery
- `conversation_list_filters_cursor_binding_and_live_membership` in `connect-store` `gate6_conversation_control`: drives conversation commands through the Store without the running service; SQLite refuses with "operation names have moved to the journal"; newer tests named, not proven by a planted fault: connect-service--gate6_canonical_dispatch canonical_conversation_family_preserves_policy_roles_pagination_and_close_recovery
- `conversation_policy_metadata_roles_and_current_receipt_survive_restart` in `connect-store` `gate6_conversation_control`: drives conversation commands through the Store without the running service; SQLite refuses with "operation names have moved to the journal"; newer tests named, not proven by a planted fault: connect-service--gate6_canonical_dispatch canonical_conversation_family_preserves_policy_roles_pagination_and_close_recovery
- `infrastructure_failure_rolls_back_a_handler_write_and_does_not_cache_rejection` in `connect-store` `operation_transactions`: plants its failure as a trigger on the table journal, which the product no longer writes, so nothing fails; what it guarded (a command whose save fails leaves nothing behind and is not remembered as refused: the same command succeeds later with one receipt) is shown today by connect-server--restart_after_every_command :: people::after_every_command_of_a_message (and the other five files, through fails_then_done) ; connect-store lib :: conversation_control::guarded_fixture_tests::conversation_journal_capacity_rolls_back_create_and_idle_close
- `send_only_credentials_do_not_share_prior_history` in `connect-store` `provider_chat_context`: drives the Store without the running service, which answers "Session host is unavailable" in the test's own set-up; what it guarded (PRIVACY: a credential that may only send does not get the earlier history of the conversation passed to the assistant) is shown today by connect-service--provider_chat_context :: send_only_credentials_do_not_share_prior_history
- `voice_history_survives_restart_and_is_journaled_before_chat_dispatch` in `connect-store` `provider_chat_context`: drives the Store without the running service, which answers "Session host is unavailable" in the test's own set-up; what it guarded (what was said in a call is in the journal before the assistant is asked, and is still there after a restart) is shown today by connect-service--provider_chat_context :: voice_history_survives_restart_and_is_journaled_before_chat_dispatch
- `repeated_session_metadata_pages_release_wal_snapshots` in `connect-store` `session_metadata_polling`: asks the Store for the pages of live sessions without the running service that owns them, and is answered forbidden; what it guarded (a reader that asks again and again for the list of calls waiting for a reconnect does not hold the database's log open) needs no newer test: Store::session_reconnect_page now answers from the calls in memory and opens no database read at all (session_reconnect/wake.rs), and nothing in the product asks on a timer any more. There is no reader left that could hold the log.
- `browser_video_discovery_authorizes_both_session_participants_and_retains_audio_default` in `connect-store` `video_binding`: drives the Store without the running service, which answers "Session host is unavailable" in the test's own set-up; what it guarded (both people of a call may find and use browser video; a call without a choice stays audio) is shown today by connect-service--video_binding :: browser_video_discovery_authorizes_both_session_participants_and_retains_audio_default
- `concurrent_accept_reject_has_one_winner_and_one_journaled_transition` in `connect-store` `video_binding`: drives the Store without the running service, which answers "Session host is unavailable" in the test's own set-up; what it guarded (an accept and a reject at the same moment: one wins, one saved change) is shown today by connect-service--video_binding :: concurrent_accept_reject_has_one_winner_and_one_journaled_transition
- `crashed_video_bindings_reconcile_without_resurrecting_media_or_ending_history` in `connect-store` `video_binding`: drives the Store without the running service, which answers "Session host is unavailable" in the test's own set-up; what it guarded (devices that vanished are cleaned up without bringing media back and without ending the call's history) is shown today by connect-service--video_binding :: crashed_video_bindings_reconcile_without_resurrecting_media_or_ending_history
- `explicit_end_races_attach_without_terminal_resurrection_or_duplicate_events` in `connect-store` `video_binding`: drives the Store without the running service, which answers "Session host is unavailable" in the test's own set-up; what it guarded (an end wins over an attachment that races it: no media comes back, a late attachment and a late answer are refused, a repeated end reads the same answer, a second end is conflict, one end event; it also counted the events session_ready and session_interrupted) is shown today by connect-server--calls_in_a_process_life :: an_ended_call_stays_ended_after_the_server_has_forgotten_it ; connect-server--behaviour_session_end :: restart::signed_end_recovers_one_original_receipt_and_one_event_through_http_and_restart ; connect-server--behaviour_session_end :: rights::two_participants_ending_at_once_commit_one_end_and_only_a_manager_learns_of_it ; event counts: none; since 2027-01-02 also the test of the same name in connect-service video_binding, kept by old-tests-kept 0002
- `idle_projection_terminal_lookup_is_bounded_and_tracks_explicit_durable_end` in `connect-store` `video_binding`: drives the Store without the running service, which answers "Session host is unavailable" in the test's own set-up; what it guarded (looking up whether a call has ended is bounded and follows the saved end) is shown today by connect-service--video_binding :: idle_projection_terminal_lookup_is_bounded_and_tracks_explicit_durable_end
- `selected_browser_video_refuses_audio_and_foreign_current_operator` in `connect-store` `video_binding`: drives the Store without the running service, which answers "Session host is unavailable" in the test's own set-up; what it guarded (RIGHTS: a browser chosen for video is refused for audio, and so is another operator's device) is shown today by connect-service--video_binding :: selected_browser_video_refuses_audio_and_foreign_current_operator
- `selected_browser_video_rejoins_a_fresh_invitation_after_explicit_end_in_another_conversation` in `connect-store` `video_binding`: drives the Store without the running service, which answers "Session host is unavailable" in the test's own set-up; what it guarded (after an end, the same browser can join a new invitation in another conversation) is shown today by connect-service--video_binding :: selected_browser_video_rejoins_a_fresh_invitation_after_explicit_end_in_another_conversation
- `terminal_end_and_transient_cleanup_preserve_both_orderings` in `connect-store` `video_binding`: drives the Store without the running service, which answers "Session host is unavailable" in the test's own set-up; what it guarded (an end and the cleanup of a vanished device in either order: the call stays ended, one end event, the cleanup ends no history; it also counted session_interrupted and session_ready) is shown today by connect-service--video_binding :: crashed_video_bindings_reconcile_without_resurrecting_media_or_ending_history ; connect-server--calls_in_a_process_life :: an_ended_call_stays_ended_after_the_server_has_forgotten_it ; event counts: none; since 2027-01-02 also the test of the same name in connect-service video_binding, kept by old-tests-kept 0002
- `vapi_routes_reject_video_before_media_attachment_and_keep_audio_supported` in `connect-store` `video_binding`: drives the Store without the running service, which answers "Session host is unavailable" in the test's own set-up; what it guarded (RIGHTS: an assistant route is refused for video before any media is attached, and still works for audio) is shown today by connect-service--video_binding :: vapi_routes_reject_video_before_media_attachment_and_keep_audio_supported
- `video_bindings_are_atomic_unique_idempotent_and_reusable_after_disconnect` in `connect-store` `video_binding`: drives the Store without the running service, which answers "Session host is unavailable" in the test's own set-up; what it guarded (one device per person and call is bound for video, a repeat changes nothing, the place is free again after the device left) is shown today by connect-service--video_binding :: video_bindings_are_atomic_unique_idempotent_and_reusable_after_disconnect

## A test of a command of the 0.1 server, taken out on 2 January 2027

- `gate3_sdk_media_helper` (`connect-server`), the whole program: `native_language_helper_carries_raw_audio_over_real_quic`.
  The command it starts, `connect media-stdio`, belongs to the 0.1 server and the current server refuses it by name
  and points to `connect sdk-stdio`. The test also fails earlier, in its own set-up: it asks a Store beside no running
  service for a login. Newer tests named and required by name, not proven by a planted fault:
  `cli::retired::tests::every_line_names_its_command_and_what_it_points_to` (connect-server--lib) for the refusal; for
  sound through an SDK's media process
  `sdk_handles::media_ipc::managed_media_channel_authenticates_original_custody_bounds_inflight_and_closes_while_control_lives`
  and `sdk_handles::media::public_sdk_native_rtp_publisher_routes_independently_decoded_audio_video_and_keeps_control_live`
  (connect-server--gate6_canonical_runtime).

## Linux ARM64 platform decisions

The [owner's decision](gate-6-refocus-decision.md) covers the specific platform
boundaries below. Historical results keep their original scope. It is not known whether the product still does this
on Linux until the listed current behavior is verified. None of these exclusions is a pass.

| Program and exact check | Why the Linux guest excludes it | Current obligation |
| --- | --- | --- |
| `connect-server` / `gate4_vapi_retirement_load` / `retired_setups_reuse_capacity_through_the_full_session_limit` | The [historical load program](../../crates/connect-server/tests/gate4_vapi_retirement_load.rs) asserts macOS ARM64 and the [driver](../../scripts/check-voice-retirement.py) requires Darwin. | Demonstrate callback expiry, listener reclamation, refusal and reuse through 10,000 retained Sessions, with restart and resource evidence on Linux. Still open. |
| `connect-server` / `secrets_native` / `isolated_native_keychain` | The [macOS-only function](../../crates/connect-server/tests/secrets_native.rs) uses an isolated Apple Keychain. | Keep the mandatory Linux program and `linux::protected_references_select_only_the_configured_environment`. |
| `connect-server` / `secrets_native` / `native_keychain_child` | The child exercises the same macOS Keychain with its private vault. | Keep `linux::protected_file_required_and_neither_backend_allows_linux_mutations` and verify restore separately. |

The [paired Mac benchmark](../../scripts/compare-native-session-updates.py) requires
Darwin and compares broad and selective Session updates with the Rust owner. That comparison
cannot qualify Linux. Keep the Rust test
`canonical_native_connections::consultation::groups::handoff::signed_native_session_observe_owner_comparison`
in `connect-server` / `gate6_canonical_runtime`. Its Rust owner path must still show
zero SQL at admission and media cut, physical publication, correct audiences, live
media and fresh SDK recovery. This test has no exclusion.

Independent reviews by version and review_fuzz on December 29 agreed on the three
platform-specific test identities. The adversarial review distinguished the portable
Rust handoff path from the historical Mac driver. The ordinary confirming run retains
all 251 assigned programs, including all 87 mandatory programs.

## Retired tests of the old device move and of other old storage paths (v0.1.1)

The owner approved this list on 1 January 2027. These 274 library tests of `connect-store` (program `lib`)
test code paths that the server no longer calls. They stay in the repository and are not run as evidence.
For the old paths themselves it is not known whether the product still does this; what each test guarded is
proved today by the covering tests named on its line in
[the exception list](../../scripts/fixtures/named-evidence-exceptions.tsv). Each covering test is required by
name and must pass in the same run, or the retired line does not count.

- `handoff_custody_sql_keeps_attempt_source_plan_and_applied_history_immutable` in `connection_control::tests::handoff_custody`
- `handoff_captured_projection_rolls_back_roles_result_and_events_on_capacity_failure` in `connection_control::tests::handoff_roles`
- `native_media_origin_cannot_renew_an_accepted_sources_deadline_with_a_fresh_proof` in `connection_control::tests::media_authority`
- `conflicting_native_creation_does_not_bind_a_failure_to_another_participants_existing_slot` in `connection_control::tests::native_rejection`
- `preflight_refusal_plan_rechecks_cancellation_and_credential_after_read_release` in `connection_control::tests::native_rejection`
- `trusted_native_planner_can_refuse_only_an_unattempted_offer_and_rolls_back_failed_fanout` in `connection_control::tests::native_rejection`
- `reconnect_expiry_storage_failure_rolls_back_terminal_state_and_retry_keeps_one_fact` in `connection_control::tests::native_stream_authority::flow_facts::moved_out`
- `native_endpoint_replay_preserves_saved_selection_instead_of_switching_to_another_profile` in `connection_control::tests::native_wire`
- `native_wire_cancel_before_effect_retires_only_dormant_slot_but_attempted_cancel_remains_unknown` in `connection_control::tests::native_wire`
- `native_wire_concurrent_claims_issue_one_attempt_and_one_stable_effect` in `connection_control::tests::native_wire`
- `native_wire_replay_conflict_and_binding_proof_cannot_start_or_replace_an_attempt` in `connection_control::tests::native_wire`
- `native_wire_restart_after_attempt_marks_unknown_and_never_issues_another_attempt` in `connection_control::tests::native_wire`
- `native_wire_source_expiry_before_effect_fails_without_extending_replay_or_allocating_media` in `connection_control::tests::native_wire`
- `failed_join_keeps_the_same_signed_catalog_and_snapshot` in `connection_control::tests::native_wire::offer_delivery::first_flow::journal::grants`
- `restart_reconciles_a_joined_offer_that_lost_the_physical_retirement_callback` in `connection_control::tests::native_wire::offer_delivery::first_flow::journal`
- `rollback_keeps_first_observation_retryable_and_each_delivered_fact_immutable` in `connection_control::tests::native_wire::offer_delivery::first_flow::journal`
- `restart_settles_an_unrecorded_retirement_of_an_unconfirmed_offer` in `connection_control::tests::native_wire::webrtc_continuation`
- `replacement_target_rejects_non_duplex_audio_unsupported_media_and_unprovisioned_video_without_effects` in `connection_control::tests::replacement_sources::allocation`
- `signed_allocation_read_begin_preserves_original_snapshot_epoch_and_live_io` in `connection_control::tests::replacement_sources::allocation::resource_begin`
- `signed_start_read_begin_preserves_original_snapshot_epoch_and_live_io` in `connection_control::tests::replacement_sources::allocation::resource_begin`
- `allocation_only_stop_preserves_the_original_sibling_media_generation` in `connection_control::tests::replacement_sources::allocation::stopped`
- `reserved_activation_metadata_is_inactive_until_exact_durable_completion_and_rechecks_revocation` in `connection_control::tests::replacement_sources::commit::activation`
- `uncertain_commit_metadata_cannot_activate_a_route_or_reserve_data` in `connection_control::tests::replacement_sources::commit::activation`
- `final_publication_callback_refusal_rolls_back_without_ready_and_original_retry_commits_once` in `connection_control::tests::replacement_sources::commit::activation_barrier`
- `installation_custody_survives_until_the_ready_transaction_is_visible` in `connection_control::tests::replacement_sources::commit::activation_barrier`
- `only_known_current_pending_activation_is_temporary_and_revocation_remains_permanent` in `connection_control::tests::replacement_sources::commit::activation_barrier`
- `readiness_requires_exact_installation_before_and_at_commit_and_failed_final_write_rolls_back` in `connection_control::tests::replacement_sources::commit::activation_barrier`
- `stopped_before_activation_preserves_known_move_without_ready_or_retained_route_retirement` in `connection_control::tests::replacement_sources::commit::activation_barrier`
- `candidate_adoption_successor_recovery_never_reconstructs_old_offer_from_new_mapping` in `connection_control::tests::replacement_sources::commit`
- `exact_started_commit_can_read_current_public_pair_before_journal_projection` in `connection_control::tests::replacement_sources::commit::continuation`
- `pending_continuation_keeps_phase_source_and_expiry_across_clock_steps` in `connection_control::tests::replacement_sources::commit::continuation`
- `pending_continuation_reacquires_current_authority_on_every_observer` in `connection_control::tests::replacement_sources::commit::continuation`
- `pending_continuation_separates_phase_source_and_observes_external_commits` in `connection_control::tests::replacement_sources::commit::continuation`
- `pending_pair_refuses_foreign_worker_attempt_and_current_authority_loss` in `connection_control::tests::replacement_sources::commit::continuation`
- `pending_receiver_metadata_observes_subscribe_withdrawal_on_the_same_actor` in `connection_control::tests::replacement_sources::commit::continuation`
- `captured_projection_drains_brief_primary_sql_exclusion_within_original_admission_budget` in `connection_control::tests::replacement_sources::commit::diagnostics`
- `initial_projection_sql_wait_keeps_refusals_effect_free_and_current_installation_required` in `connection_control::tests::replacement_sources::commit::diagnostics`
- `projection_diagnostics_distinguish_sql_mutex_authority_and_transaction_refusals` in `connection_control::tests::replacement_sources::commit::diagnostics`
- `a_stop_during_setup_loses_the_replace_and_the_same_operation_id_retries` in `connection_control::tests::replacement_sources::commit::in_memory`
- `admission_and_capture_write_nothing_and_the_switch_over_writes_the_setup_once` in `connection_control::tests::replacement_sources::commit::in_memory`
- `revocation_after_the_switch_over_ends_the_moved_connection` in `connection_control::tests::replacement_sources::commit::in_memory`
- `revocation_before_the_cut_is_refused_at_commit_admission` in `connection_control::tests::replacement_sources::commit::in_memory`
- `revocation_between_admission_and_projection_is_refused_at_the_switch_over` in `connection_control::tests::replacement_sources::commit::in_memory`
- `live_negative_capture_resolves_unknown_metadata_without_crossing_runtime_ownership` in `connection_control::tests::replacement_sources::commit::not_submitted`
- `original_not_submitted_requires_its_own_record_writer_without_fencing_unrelated_media` in `connection_control::tests::replacement_sources::commit::not_submitted`
- `original_not_submitted_scoped_metadata_refuses_wrong_row_deltas_while_retained_media_remains_live` in `connection_control::tests::replacement_sources::commit::not_submitted`
- `pre_core_cleanup_exception_never_settles_unknown_or_confirmed_movement` in `connection_control::tests::replacement_sources::commit::not_submitted`
- `pre_core_refusal_retains_one_attempt_and_allows_only_exact_candidate_cleanup` in `connection_control::tests::replacement_sources::commit::not_submitted`
- `commit_begin_sql_body_error_is_terminal_and_rolls_back_original_attempt` in `connection_control::tests::replacement_sources::commit::positive_capture::commit_sql`
- `commit_begin_sql_reacquire_defers_without_parking_full_scene_writer` in `connection_control::tests::replacement_sources::commit::positive_capture::commit_sql`
- `commit_sql_busy_after_scene_derive_preserves_unaffected_audio_io_and_original_epoch` in `connection_control::tests::replacement_sources::commit::positive_capture::commit_sql`
- `read_only_commit_refusal_cannot_masquerade_as_definite_sql_deferral` in `connection_control::tests::replacement_sources::commit::positive_capture::commit_sql`
- `known_commit_after_real_old_retirement_preserves_fresh_healthy_audio_epoch_without_old_io` in `connection_control::tests::replacement_sources::commit::positive_capture::source_retirement`
- `known_commit_after_real_replacement_origin_retirement_preserves_new_healthy_epoch` in `connection_control::tests::replacement_sources::commit::positive_capture::source_retirement`
- `private_successor_new_target_still_requires_original_private_recipient_and_subscription_scope` in `connection_control::tests::replacement_sources::commit::private_successor`
- `private_successor_restart_cannot_reopen_the_previous_runtime_or_public_fallback` in `connection_control::tests::replacement_sources::commit::private_successor`
- `public_activation_completed_writer_keeps_primary_sql_through_publication` in `connection_control::tests::replacement_sources::commit::publication_sql`
- `public_activation_immediate_writer_releases_sql_on_real_reader_busy_and_progresses_after_drain` in `connection_control::tests::replacement_sources::commit::publication_sql`
- `replacement_established_stream_commands_use_candidate_parent_and_independent_target_permission` in `connection_control::tests::replacement_sources::commit`
- `replacement_scene_pairs_use_independent_candidate_and_existing_receiver_permissions` in `connection_control::tests::replacement_sources::commit`
- `completed_packet_capture_does_not_reuse_operator_endpoint_key_or_cancel_authority` in `connection_control::tests::replacement_sources::commit::scene_unary`
- `consolidated_scene_refuses_duplicate_missing_and_foreign_originals_without_effects` in `connection_control::tests::replacement_sources::commit::scene_unary`
- `current_replacement_reads_separate_purpose_order_source_subset_and_actual_held_packet` in `connection_control::tests::replacement_sources::commit::scene_unary`
- `current_replacement_rechecks_independent_commit_revocation_expiry_and_writer` in `connection_control::tests::replacement_sources::commit::scene_unary`
- `current_replacement_rederives_on_each_original_observer_with_fresh_authority_and_equal_facts` in `connection_control::tests::replacement_sources::commit::scene_unary`
- `current_replacement_scene_retains_no_original_source_arcs_or_weak_keys` in `connection_control::tests::replacement_sources::commit::scene_unary`
- `full_four_plus_two_scene_reuses_exact_live_packet_interval_behind_actual_writer_without_effects` in `connection_control::tests::replacement_sources::commit::scene_unary::custody`
- `full_scene_under_preserves_actual_original_source_expiry_and_refuses_renewed_source_after_it` in `connection_control::tests::replacement_sources::commit::scene_unary::custody`
- `full_scene_under_rechecks_selected_unrelated_operator_and_target_permission_without_cached_facts` in `connection_control::tests::replacement_sources::commit::scene_unary::custody`
- `full_scene_under_refuses_foreign_wrong_source_and_new_uncovered_scope_without_fresh_fallback` in `connection_control::tests::replacement_sources::commit::scene_unary::custody`
- `one_private_packet_ignores_only_unrelated_origin_and_rechecks_selected_operator_and_root` in `connection_control::tests::replacement_sources::commit::scene_unary::custody::packet_subset`
- `one_private_packet_keeps_original_owners_and_actual_third_source_under_queued_writer` in `connection_control::tests::replacement_sources::commit::scene_unary::custody::packet_subset`
- `native_commit_prepared_facts_do_not_survive_actual_permission_withdrawal_or_scene_change` in `connection_control::tests::replacement_sources::commit::scene_unary::final_admission`
- `native_commit_same_attempt_readmission_refuses_changed_ledger_identity_currentness_and_foreign_scene` in `connection_control::tests::replacement_sources::commit::scene_unary::final_admission`
- `invocation_local_scene_owner_keeps_current_credentials_and_earliest_nested_expiry` in `connection_control::tests::replacement_sources::commit::scene_unary`
- `invocation_local_scene_owner_keeps_six_fences_around_fresh_three_source_derivation` in `connection_control::tests::replacement_sources::commit::scene_unary`
- `invocation_local_scene_owner_rejects_foreign_and_dead_origins_at_every_source_position` in `connection_control::tests::replacement_sources::commit::scene_unary`
- `invocation_local_scene_owner_revalidates_physical_identity_and_retirement_before_return` in `connection_control::tests::replacement_sources::commit::scene_unary`
- `next_scene_call_observes_target_permission_withdrawal_and_restoration_without_old_positive_facts` in `connection_control::tests::replacement_sources::commit::scene_unary`
- `packet_capture_retained_receiver_permission_changes_are_fresh_without_replaying_effects` in `connection_control::tests::replacement_sources::commit::scene_unary`
- `packet_capture_source_context_matches_independent_generic_media_read_without_publication` in `connection_control::tests::replacement_sources::commit::scene_unary`
- `packet_plan_context_matches_independent_resolution_and_refuses_another_original` in `connection_control::tests::replacement_sources::commit::scene_unary`
- `packet_scene_actor_reuse_cannot_outlive_original_credential_expiry_at_clock_reseal` in `connection_control::tests::replacement_sources::commit::scene_unary`
- `packet_scene_actor_reuse_cannot_publish_facts_across_external_recipient_change` in `connection_control::tests::replacement_sources::commit::scene_unary`
- `the_owner_cut_touches_exactly_the_store_replacement_audience` in `connection_control::tests::replacement_sources::commit::scene_unary::runtime_parity`
- `scene_consolidation_does_not_bypass_original_receiver_epoch_commit_phase_guard` in `connection_control::tests::replacement_sources::commit::scene_unary`
- `three_source_scene_reads_preserve_exact_bindings_pairs_on_repeated_same_root_capture` in `connection_control::tests::replacement_sources::commit::scene_unary`
- `three_source_scene_rechecks_nonretained_generation_revocation_and_original_cancel` in `connection_control::tests::replacement_sources::commit::scene_unary`
- `adopted_return_cleanup_preserves_current_pending_handoff_presence_and_unaffected_av_epoch` in `connection_control::tests::replacement_sources::commit::scoped_handoff`
- `failed_final_ready_keeps_original_candidate_pcm_under_registered_continuation` in `connection_control::tests::replacement_sources::commit::scoped_handoff::continuation_audio`
- `genuine_candidate_writer_still_fences_original_continuation_pcm` in `connection_control::tests::replacement_sources::commit::scoped_handoff::continuation_audio`
- `genuine_revocation_and_changed_binding_still_refuse_original_candidate_pcm` in `connection_control::tests::replacement_sources::commit::scoped_handoff::continuation_audio`
- `bounded_replacement_claim_never_creates_an_unobserved_joined_appearance` in `connection_control::tests::replacement_sources::commit::scoped_handoff::negatives`
- `expired_cancelled_and_terminal_claims_cannot_preserve_ghost_joined_presence` in `connection_control::tests::replacement_sources::commit::scoped_handoff::negatives`
- `foreign_store_cannot_use_original_handoff_or_media_read_as_authority` in `connection_control::tests::replacement_sources::commit::scoped_handoff::negatives`
- `real_last_owner_pending_presence_expires_or_cancels_without_renewing_session_grace` in `connection_control::tests::replacement_sources::commit::scoped_handoff::negatives`
- `original_custodian_cleanup_preserves_current_pending_handoff_presence_and_unaffected_av_epoch` in `connection_control::tests::replacement_sources::commit::scoped_handoff`
- `physical_commit_writer_preserves_unaffected_original_av_pair_epoch_and_stamp` in `connection_control::tests::replacement_sources::commit::scoped_handoff`
- `public_ready_writer_preserves_unaffected_original_av_pair_epoch_and_stamp` in `connection_control::tests::replacement_sources::commit::scoped_handoff`
- `snapshot_read_transaction_does_not_reserve_cleanup_writer_but_affected_reader_still_fences` in `connection_control::tests::replacement_sources::commit::scoped_handoff::snapshot_reader_controls`
- `actual_ready_publisher_cannot_commit_after_original_short_operator_expiry` in `connection_control::tests::replacement_sources::commit::scoped_handoff::sql_ready_controls`
- `scoped_final_ready_closed_inputs_preserve_unit_expiry_and_exact_capture_validation` in `connection_control::tests::replacement_sources::commit::scoped_handoff::sql_ready_controls`
- `scoped_final_ready_constructor_rejects_forged_future_rows_under_actual_current_witness` in `connection_control::tests::replacement_sources::commit::scoped_handoff::sql_ready_controls`
- `a_change_to_one_operation_keeps_what_is_known_of_the_others` in `connection_control::tests::replacement_sources::commit::statement_budget`
- `a_replacement_stays_within_its_statement_budget` in `connection_control::tests::replacement_sources::commit::statement_budget`
- `a_replacement_with_its_trigger_bodies_stays_within_budget` in `connection_control::tests::replacement_sources::commit::statement_budget`
- `a_running_replacement_drops_only_what_its_own_rows_can_change` in `connection_control::tests::replacement_sources::commit::statement_budget`
- `replace_vm_steps` in `connection_control::tests::replacement_sources::commit::statement_budget`
- `replacement_cleanup_fair_admission_drains_continuously_overlapping_short_readers` in `connection_control::tests::replacement_sources::commit::terminal_retirement::fair_admission`
- `replacement_cleanup_long_reader_releases_short_reservation_without_changing_facts` in `connection_control::tests::replacement_sources::commit::terminal_retirement::fair_admission`
- `transaction_diagnostics_separate_begin_body_commit_and_unchanged_replay` in `connection_control::tests::replacement_sources::commit::transaction_diagnostics`
- `first_known_commit_capture_still_requires_writer_and_records_once_after_io_drains` in `connection_control::tests::replacement_sources::commit::writer_boundary`
- `freeze_scene_read_preserves_original_and_fresh_packet_readers_but_cannot_commit` in `connection_control::tests::replacement_sources::commit::writer_boundary`
- `public_replacement_commit_refuses_read_only_scene_without_starting_an_effect` in `connection_control::tests::replacement_sources::commit::writer_boundary`
- `public_replacement_write_drains_old_readers_then_rederives_and_commits_once` in `connection_control::tests::replacement_sources::commit::writer_boundary`
- `public_replacement_writer_keeps_original_expiry_and_rejects_foreign_scene` in `connection_control::tests::replacement_sources::commit::writer_boundary`
- `recorded_commit_replay_preserves_actual_media_read_and_original_queued_epoch` in `connection_control::tests::replacement_sources::commit::writer_boundary`
- `replacement_reserved_candidate_refuses_ordinary_native_preparation_before_and_after_cancel` in `connection_control::tests::replacement_sources::custody`
- `public_video_atomic_failure_after_both_kernels_rolls_back_every_fact_then_retries_same_original_capture` in `connection_control::tests::replacement_sources::public_video_ledger::atomic_prepare`
- `public_video_atomic_first_confirmation_exposes_intent_with_same_original_record_and_replay_under_compatible_source_read` in `connection_control::tests::replacement_sources::public_video_ledger::atomic_prepare`
- `public_video_atomic_optin_refuses_legacy_confirmation_cancelled_unknown_expiry_and_ambiguous_mapping_without_mint` in `connection_control::tests::replacement_sources::public_video_ledger::atomic_prepare`
- `public_video_eligibility_is_cold_same_original_read_exact_profile_and_preserves_busy_foreign_expired_errors` in `connection_control::tests::replacement_sources::public_video_ledger::atomic_prepare`
- `signed_bridge_journal_requires_original_opt_in_real_unit_exact_b_timestamp_and_original_cutoff` in `connection_control::tests::replacement_sources::public_video_ledger::bridge_journal`
- `public_video_intent_is_original_preoffer_once_and_exact_signed_offer_echo_without_epoch_change` in `connection_control::tests::replacement_sources::public_video_ledger`
- `public_video_intent_rejects_actual_private_preparation_before_missing_video_mapping` in `connection_control::tests::replacement_sources::public_video_ledger`
- `public_video_intent_rejects_ambiguous_saved_mapping_without_new_ids_or_effects` in `connection_control::tests::replacement_sources::public_video_ledger`
- `public_video_known_unpublished_cleanup_refuses_actual_original_commit_unknown_even_after_cancel_without_metadata_change` in `connection_control::tests::replacement_sources::public_video_ledger`
- `public_video_known_unpublished_cleanup_survives_original_expiry_cancel_and_revocation_without_target_grant` in `connection_control::tests::replacement_sources::public_video_ledger`
- `public_video_operation_projection_never_waits_on_sql_after_its_actual_read_admission` in `connection_control::tests::replacement_sources::public_video_ledger`
- `public_video_phase_kernel_is_monotonic_immutable_and_never_upgrades_incomplete_commit` in `connection_control::tests::replacement_sources::public_video_ledger`
- `public_video_sql_guards_reject_registered_raw_replace_update_delete_and_keep_packet_readers_current` in `connection_control::tests::replacement_sources::public_video_ledger`
- `uncertain_start_exact_retirement_unblocks_only_historical_public_cleanup_without_commit` in `connection_control::tests::replacement_sources::public_video_ledger::runtime_issuer::uncertain_start`
- `replacement_candidate_metadata_is_pinned_to_its_original_endpoint_and_does_not_prove_media` in `connection_control::tests::replacement_sources`
- `replacement_metadata_preserves_an_observer_role_without_promoting_or_changing_defaults` in `connection_control::tests::replacement_sources`
- `replacement_source_refuses_same_foreign_unverified_and_non_audio_endpoint_selection` in `connection_control::tests::replacement_sources`
- `replacement_initial_read_cancellation_and_expiry_join_without_start_effect` in `connection_control::tests::replacement_sources::start::initial_read`
- `replacement_initial_read_rechecks_source_withdrawal_after_sql_wait_without_start` in `connection_control::tests::replacement_sources::start::initial_read`
- `replacement_initial_read_sql_and_policy_errors_are_terminal_without_effect` in `connection_control::tests::replacement_sources::start::initial_read`
- `replacement_initial_read_waits_for_primary_sql_then_reads_same_original_without_effect` in `connection_control::tests::replacement_sources::start::initial_read`
- `dormant_start_activation_keeps_live_io_and_drains_real_revocation_before_uncertain_capture` in `connection_control::tests::replacement_sources::start::mixed_authority`
- `dormant_start_activation_preserves_queued_old_source_epoch` in `connection_control::tests::replacement_sources::start::mixed_authority`
- `dormant_start_projection_observer_refusal_retains_no_extra_reader_or_effect` in `connection_control::tests::replacement_sources::start::mixed_authority`
- `dormant_start_projection_rejects_foreign_proof_without_fallback_or_new_effect` in `connection_control::tests::replacement_sources::start::mixed_authority`
- `dormant_start_projection_uses_query_only_observer_under_primary_sql_custody` in `connection_control::tests::replacement_sources::start::mixed_authority`
- `replacement_start_coexists_with_conversation_reader_and_still_excludes_real_writer` in `connection_control::tests::replacement_sources::start::mixed_authority`
- `replacement_start_keeps_identity_readers_and_records_with_exact_current_read` in `connection_control::tests::replacement_sources::start::mixed_authority`
- `replacement_start_rechecks_current_credential_and_original_root_binding` in `connection_control::tests::replacement_sources::start::mixed_authority`
- `positive_start_capture_preserves_original_queued_epoch_and_replay` in `connection_control::tests::replacement_sources::start`
- `private_receiver_epoch_eligibility_ends_when_the_same_movement_commit_starts` in `connection_control::tests::replacement_sources::start::receiver_epoch`
- `private_receiver_epoch_eligibility_observes_current_authority_and_original_root` in `connection_control::tests::replacement_sources::start::receiver_epoch`
- `private_receiver_epoch_eligibility_requires_activation_but_not_decoded_ready` in `connection_control::tests::replacement_sources::start::receiver_epoch`
- `replacement_begin_returns_exact_start_origin_without_an_authority_or_sql_alias` in `connection_control::tests::replacement_sources::start`
- `replacement_full_scene_read_uses_one_complete_interval_for_target_and_existing_routes` in `connection_control::tests::replacement_sources::start`
- `replacement_media_origin_busy_reread_preserves_started_capture_and_refuses_revocation` in `connection_control::tests::replacement_sources::start`
- `replacement_private_media_phases_are_ordered_once_only_and_capture_without_projection` in `connection_control::tests::replacement_sources::start`
- `replacement_start_begin_writes_nothing_so_a_refused_step_insert_cannot_refuse_it` in `connection_control::tests::replacement_sources::start`
- `replacement_start_has_separate_once_only_effect_and_fresh_provisional_generation_two_reads` in `connection_control::tests::replacement_sources::start`
- `replacement_start_refuses_changed_parameters_and_unknown_never_repeats` in `connection_control::tests::replacement_sources::start`
- `replacement_start_rejects_ready_assertion_and_cleanup_after_a_possible_commit` in `connection_control::tests::replacement_sources::start`
- `replacement_start_sql_not_acquired_releases_writer_then_begins_same_original_once` in `connection_control::tests::replacement_sources::start`
- `replacement_start_typed_deferral_never_accepts_expired_or_wrong_original_authority` in `connection_control::tests::replacement_sources::start`
- `candidate_activation_requires_confirmed_attach_and_same_complete_current_scene` in `connection_control::tests::replacement_sources::start::scene_snapshot::positive_ledger::candidate_activation`
- `candidate_only_activation_preserves_original_io_stamp_and_connection_revisions` in `connection_control::tests::replacement_sources::start::scene_snapshot::positive_ledger::candidate_activation`
- `candidate_only_revision_capture_rejects_outside_change_missing_extra_and_wrong_before` in `connection_control::tests::replacement_sources::start::scene_snapshot::positive_ledger::candidate_activation`
- `uncertain_candidate_activation_retains_writer_and_real_io_drain` in `connection_control::tests::replacement_sources::start::scene_snapshot::positive_ledger::candidate_activation`
- `expired_complete_scene_refuses_ledger_begin_without_renewing_original_cutoff` in `connection_control::tests::replacement_sources::start::scene_snapshot::positive_ledger`
- `late_positive_unknown_or_cancelled_capture_cannot_use_read_or_revive_io` in `connection_control::tests::replacement_sources::start::scene_snapshot::positive_ledger`
- `ledger_nonce_is_transaction_bound_and_cannot_replace_unique_victim` in `connection_control::tests::replacement_sources::start::scene_snapshot::positive_ledger`
- `phase_step_collisions_and_wrong_attempt_do_not_consume_original_binding` in `connection_control::tests::replacement_sources::start::scene_snapshot::positive_ledger`
- `raw_read_wrong_phase_and_foreign_manager_cannot_borrow_ledger_permit` in `connection_control::tests::replacement_sources::start::scene_snapshot::positive_ledger`
- `scene_positive_attach_preserves_actual_io_and_original_queued_epoch_once` in `connection_control::tests::replacement_sources::start::scene_snapshot::positive_ledger`
- `scene_positive_readiness_preserves_io_but_activate_and_current_writer_still_exclude` in `connection_control::tests::replacement_sources::start::scene_snapshot::positive_ledger`
- `uncertain_capture_retains_writer_and_drains_actual_io_before_unknown` in `connection_control::tests::replacement_sources::start::scene_snapshot::positive_ledger`
- `signed_start_capture_and_replay_do_not_park_writer_on_primary_sql` in `connection_control::tests::replacement_sources::start`
- `uncertain_native_resource_start_needs_exact_local_retirement_and_cannot_settle_commit` in `connection_control::tests::replacement_sources::start`
- `uncertain_private_attach_does_not_reexecute_and_exact_native_retirement_settles_only_local_resources` in `connection_control::tests::replacement_sources::start`
- `allocation_control_begin_excludes_only_an_original_record_reader` in `connection_control::tests::replacement_sources::telephone::runtime::control_chain`
- `expired_initial_submission_cap_never_renews_but_current_physical_write_is_independent` in `connection_control::tests::replacement_sources::telephone::runtime::control_chain`
- `submission_control_cancel_revocation_and_post_dml_error_are_terminal_not_deferral` in `connection_control::tests::replacement_sources::telephone::runtime::control_chain`
- `submission_control_waits_for_sql_and_same_attempt_write_remains_current_and_once_only` in `connection_control::tests::replacement_sources::telephone::runtime::control_chain`
- `allocation_control_first_fact_expiry_survives_failed_file_admission_without_renewal` in `connection_control::tests::replacement_sources::telephone::runtime::control_read`
- `allocation_control_read_cancel_and_original_expiry_never_begin_effects` in `connection_control::tests::replacement_sources::telephone::runtime::control_read`
- `allocation_control_read_rechecks_original_route_credential_after_actual_writer` in `connection_control::tests::replacement_sources::telephone::runtime::control_read`
- `allocation_control_read_waits_for_actual_sql_after_file_admission_and_preserves_cutoff` in `connection_control::tests::replacement_sources::telephone::runtime::control_read`
- `commit_control_wait_releases_old_read_before_sql_and_returns_one_fenced_cut` in `connection_control::tests::replacement_sources::telephone::runtime::media::continuation::commit::control_chain`
- `resources_and_phase_control_admissions_preserve_original_custody_on_reader_contention` in `connection_control::tests::replacement_sources::telephone::runtime::media::continuation::commit::control_chain`
- `original_sip_programme_final_scene_coexists_with_staged_successor_and_rejects_revocation` in `connection_control::tests::replacement_sources::telephone::runtime::media::continuation::commit::final_admission::record_fence`
- `original_sip_record_fences_asserted_get_recovery` in `connection_control::tests::replacement_sources::telephone::runtime::media::continuation::commit::final_admission::record_fence`
- `original_sip_record_fences_due_get_recovery` in `connection_control::tests::replacement_sources::telephone::runtime::media::continuation::commit::final_admission::record_fence`
- `original_sip_record_fences_first_and_readmitted_cut` in `connection_control::tests::replacement_sources::telephone::runtime::media::continuation::commit::final_admission::record_fence`
- `original_sip_record_fences_public_cancel` in `connection_control::tests::replacement_sources::telephone::runtime::media::continuation::commit::final_admission::record_fence`
- `original_sip_record_fences_worker_recovery` in `connection_control::tests::replacement_sources::telephone::runtime::media::continuation::commit::final_admission::record_fence`
- `telephone_cold_planning_recovers_from_actual_sql_busy_without_starting_a_second_attempt` in `connection_control::tests::replacement_sources::telephone::runtime::media::continuation::commit::final_admission`
- `telephone_commit_preparation_and_same_attempt_readmission_keep_no_idle_writer_and_never_renew` in `connection_control::tests::replacement_sources::telephone::runtime::media::continuation::commit::final_admission`
- `unrecorded_successor_cannot_reuse_a_retired_phone_lifetime` in `connection_control::tests::replacement_sources::telephone::runtime::media::continuation::commit::return_lineage`
- `established_sip_audience_captured_revision_never_rebinds_call_or_rewrites_later_state` in `connection_control::tests::replacement_sources::telephone::runtime::media::continuation::commit::signal::audience`
- `established_sip_audience_requires_complete_current_nonduplicated_scene` in `connection_control::tests::replacement_sources::telephone::runtime::media::continuation::commit::signal::audience`
- `established_sip_audience_uses_current_route_without_retired_native_credentials` in `connection_control::tests::replacement_sources::telephone::runtime::media::continuation::commit::signal::audience`
- `established_sip_captured_origin_keeps_route_authority_separate_and_owns_no_idle_reader` in `connection_control::tests::replacement_sources::telephone::runtime::media::continuation::commit::signal::audience`
- `established_sip_captured_origin_refuses_foreign_dialog_and_retired_generation` in `connection_control::tests::replacement_sources::telephone::runtime::media::continuation::commit::signal::audience`
- `retained_established_sip_return_completion_keeps_original_call_and_replays_once` in `connection_control::tests::replacement_sources::telephone::runtime::media::continuation::commit::signal::audience::retained`
- `retained_established_sip_return_completion_uses_phone_identity_and_current_route_recipient_ceiling` in `connection_control::tests::replacement_sources::telephone::runtime::media::continuation::commit::signal::audience::retained`
- `retained_established_sip_scene_records_its_own_revision_and_current_private_lifetime` in `connection_control::tests::replacement_sources::telephone::runtime::media::continuation::commit::signal::audience::retained`
- `established_signal_pair_holds_one_bounded_interval_and_refuses_fresh_read_after_route_revocation` in `connection_control::tests::replacement_sources::telephone::runtime::media::continuation::commit::signal`
- `established_signal_pair_rejects_same_participant_native_connection` in `connection_control::tests::replacement_sources::telephone::runtime::media::continuation::commit::signal`
- `established_signal_pair_requires_opposite_native_direction_and_both_recipient_ceilings` in `connection_control::tests::replacement_sources::telephone::runtime::media::continuation::commit::signal`
- `established_signal_rechecks_actual_call_route_device_and_membership_lifetime` in `connection_control::tests::replacement_sources::telephone::runtime::media::continuation::commit::signal`
- `established_signal_requires_independent_named_directions_without_codec_or_media_permission` in `connection_control::tests::replacement_sources::telephone::runtime::media::continuation::commit::signal`
- `established_gateway_dtmf_current_rights_refuse_queued_work_but_captured_outcome_survives` in `connection_control::tests::replacement_sources::telephone::runtime::media::continuation::commit::signal::gateways`
- `established_gateway_dtmf_failed_reservation_rolls_back_and_retries_original_schedule_only` in `connection_control::tests::replacement_sources::telephone::runtime::media::continuation::commit::signal::gateways`
- `established_gateway_dtmf_freezes_actual_committed_generation_without_initial_or_native_surrogate` in `connection_control::tests::replacement_sources::telephone::runtime::media::continuation::commit::signal::gateways`
- `established_gateway_dtmf_recovery_preserves_original_reserved_uncertainty_and_never_replays` in `connection_control::tests::replacement_sources::telephone::runtime::media::continuation::commit::signal::gateways`
- `established_gateway_dtmf_schema_refuses_wrong_call_generation_route_or_borrowed_native_facts` in `connection_control::tests::replacement_sources::telephone::runtime::media::continuation::commit::signal::gateways`
- `established_gateway_dtmf_snapshot_digest_includes_recipient_only_reservation` in `connection_control::tests::replacement_sources::telephone::runtime::media::continuation::commit::signal::gateways`
- `established_received_dtmf_directions_are_independent_and_known_output_survives_route_revocation` in `connection_control::tests::replacement_sources::telephone::runtime::media::continuation::commit::signal::received`
- `established_received_dtmf_original_input_replay_rechecks_route_ceiling_without_recapturing_audience` in `connection_control::tests::replacement_sources::telephone::runtime::media::continuation::commit::signal::received`
- `established_received_dtmf_owns_logical_member_and_real_call_without_borrowing_retired_credentials` in `connection_control::tests::replacement_sources::telephone::runtime::media::continuation::commit::signal::received`
- `established_received_dtmf_single_current_interval_blocks_revocation_without_queued_readers` in `connection_control::tests::replacement_sources::telephone::runtime::media::continuation::commit::signal::received`
- `established_received_dtmf_snapshot_detects_recipient_reservation_and_sql_origin_kind_is_immutable` in `connection_control::tests::replacement_sources::telephone::runtime::media::continuation::commit::signal::received`
- `established_received_dtmf_successor_preserves_reserved_unknown_and_never_replays_input` in `connection_control::tests::replacement_sources::telephone::runtime::media::continuation::commit::signal::received`
- `dtmf_refresh_native_source_and_native_recipient_use_applied_epoch_without_changing_lineage` in `connection_control::tests::replacement_sources::telephone::runtime::media::continuation::commit::signal::received::refresh`
- `dtmf_refresh_received_queued_recipient_keeps_original_epoch_and_fresh_input_uses_current_view` in `connection_control::tests::replacement_sources::telephone::runtime::media::continuation::commit::signal::received::refresh`
- `telephone_established_pair_requires_independent_named_subscribe_and_both_recipient_ceilings` in `connection_control::tests::replacement_sources::telephone::runtime::media::continuation::commit`
- `telephone_source_native_replacement_uses_independent_current_origin_and_generation_three` in `connection_control::tests::replacement_sources::telephone::runtime::media::continuation::commit`
- `telephone_stream_pair_uses_exact_signed_attempt_and_independent_receive_permissions` in `connection_control::tests::replacement_sources::telephone::runtime::media::continuation::commit`
- `telephone_private_begun_phase_revocation_refuses_fresh_io_but_records_original_uncertainty` in `connection_control::tests::replacement_sources::telephone::runtime::media::continuation`
- `telephone_private_capture_rollback_retries_same_fact_and_immutable_phase_is_retained` in `connection_control::tests::replacement_sources::telephone::runtime::media::continuation`
- `telephone_private_phase_returns_original_custody_before_fresh_read_and_historical_writer` in `connection_control::tests::replacement_sources::telephone::runtime::media::continuation`
- `telephone_private_phases_are_ordered_once_and_actual_audience_revisions_are_required` in `connection_control::tests::replacement_sources::telephone::runtime::media::continuation`
- `telephone_private_scene_requires_all_native_origins_and_fences_route_writer_without_fake_peer` in `connection_control::tests::replacement_sources::telephone::runtime::media::continuation`
- `telephone_private_unknown_then_late_capture_preserves_knowledge_without_restarting` in `connection_control::tests::replacement_sources::telephone::runtime::media::continuation`
- `telephone_abandon_drains_original_media_read_and_records_after_revocation_without_new_io` in `connection_control::tests::replacement_sources::telephone::runtime::media`
- `telephone_media_known_activation_has_current_independent_route_not_native_target_or_readiness` in `connection_control::tests::replacement_sources::telephone::runtime::media`
- `telephone_media_resource_begin_once_and_exact_muted_codec_capture_cannot_claim_duplex` in `connection_control::tests::replacement_sources::telephone::runtime::media`
- `telephone_media_resource_failure_preserves_unknown_and_late_knowledge_without_reexecution` in `connection_control::tests::replacement_sources::telephone::runtime::media`
- `telephone_media_resource_recording_failure_rolls_back_then_only_same_capture_retries` in `connection_control::tests::replacement_sources::telephone::runtime::media`
- `telephone_media_revocation_refuses_new_resource_read_but_known_submission_can_be_abandoned` in `connection_control::tests::replacement_sources::telephone::runtime::media`
- `telephone_resource_reservation_drains_original_read_then_keeps_one_attempt_across_fresh_busy` in `connection_control::tests::replacement_sources::telephone::runtime::media`
- `six_durable_slots_for_four_members_replay_one_offer_and_stable_core_mapping_without_readiness` in `connection_control::tests`
- `assistant_join_is_never_reconstructed_from_a_historical_accept` in `session_control::tests::assistant_join`
- `assistant_join_is_single_use_and_old_appearances_cannot_claim_a_rejoin` in `session_control::tests::assistant_join`
- `camera_mismatch_stale_revision_spoof_and_changed_intent_preserve_existing_session` in `session_control::tests`
- `cancellation_requires_unaccepted_session_and_preserves_pending_invitees_after_acceptance` in `session_control::tests`
- `canonical_session_context_delivery_validates_the_exact_historical_journal_body` in `session_control::tests`
- `canonical_session_context_filters_both_principals_before_limits_and_omissions` in `session_control::tests`
- `canonical_session_context_retains_observed_outcomes_and_source_attribution` in `session_control::tests`
- `current_session_participant_can_end_with_only_named_permission_and_replay_requires_current_rights` in `session_control::tests`
- `acceptance_requires_history_and_both_operation_events_before_dispatch` in `session_control::tests::end_capacity`
- `a_held_end_prevents_a_new_accept_but_preserves_replay_and_unrelated_sessions` in `session_control::tests::end_fence`
- `failed_terminal_append_rolls_back_the_actual_store_and_same_signal_can_retry` in `session_control::tests::end_projection`
- `fresh_end_after_activation_distinguishes_authorized_conflict_from_denial` in `session_control::tests::end_projection`
- `a_stale_or_rolled_back_end_never_consumes_the_live_roster` in `session_control::tests::end_scope`
- `existing_session_invitation_adds_only_explicit_participants_and_reject_does_not_end_others` in `session_control::tests`
- `identity_invitation_resolves_current_participants_without_rewriting_original_intent` in `session_control::tests`
- `journal_fanout_keeps_recipient_order_correlation_and_atomicity` in `session_control::tests`
- `ordinary_session_context_keeps_invite_accept_history_and_admits_its_exact_delivery` in `session_control::tests`
- `parallel_sessions_keep_main_identity_and_roles_while_unconnected_capabilities_change` in `session_control::tests`
- `public_session_invite_accept_leave_role_and_end_keep_general_presence_and_main_id` in `session_control::tests`
- `solo_session_keeps_one_original_participant_and_can_grow_without_rewriting_replay` in `session_control::tests`
- `terminal_record_intent_preserves_each_explicit_numeric_reason_code` in `session_control::tests`
- `terminal_session_journal_keeps_original_metadata_for_each_authorized_recipient` in `session_control::tests`
- `immutable_sql_bindings_prevent_retarget_reset_and_retained_identity_deletion` in `transitions::provider_sessions::tests`
- `resolution_schema_refuses_implicit_binding_unverified_proof_or_mutable_resolution_history` in `transitions::provider_sessions::tests`
- `administration_child_cannot_adopt_live_transition_worker` in `transitions::tests`
- `authority_is_rechecked_after_commit_callback_and_invalid_local_scope_rolls_back` in `transitions::tests`
- `operation_admission_leases_effects_cancel_and_reconcile_wait_for_delivery` in `transitions::tests::authority_tests`
- `backup_after_submit_is_unknown_reserved_and_never_automatically_submitted_again` in `transitions::tests`
- `cancellation_before_commit_fences_late_worker_and_new_controller_can_reserve` in `transitions::tests`
- `concurrent_workers_and_duplicate_submission_have_one_external_attempt` in `transitions::tests`
- `confirmed_creation_requires_explicit_compensation_before_cancel_reconciliation` in `transitions::tests`
- `conversation_role_revision_race_prevents_an_incompatible_handoff_commit` in `transitions::tests`
- `local_decision_and_completion_are_atomic_and_cancel_after_commit_cannot_undo_it` in `transitions::tests`
- `protected_graph_commit_and_reconciliation_wait_for_current_delivery` in `transitions::tests`
- `stale_lease_and_membership_readmission_cannot_restore_old_execution_authority` in `transitions::tests`

## Retired tests of a moved phone as one of a private pair (v0.1.1)

These 12 library tests of `connect-store` (program `lib`) fail in their own fixture, which moves a call to a phone
through the Store without the running service; the Store refuses that on purpose. In v0.1.1 a moved phone is never
one of a private pair. For the old path itself it is not known whether the product still does this; the refusal and
the silence are proved today by the covering tests named on each line of
[the exception list](../../scripts/fixtures/named-evidence-exceptions.tsv).

- `sip_primary_captured_audience_records_its_generation_and_establishes_current_typed_context` in `connection_control::tests::replacement_sources::telephone::runtime::media::continuation::commit::signal::audience::private_primary`
- `sip_primary_fresh_packet_pair_grants_only_its_current_registered_native_connection` in `connection_control::tests::replacement_sources::telephone::runtime::media::continuation::commit::signal::audience::private_primary`
- `sip_primary_plan_cannot_activate_the_phone_or_give_private_audio_to_the_retained_remote` in `connection_control::tests::replacement_sources::telephone::runtime::media::continuation::commit::signal::audience::private_primary`
- `sip_primary_private_dtmf_does_not_require_offer_subscribe_or_codec_permissions` in `connection_control::tests::replacement_sources::telephone::runtime::media::continuation::commit::signal::audience::private_primary`
- `sip_primary_private_dtmf_pairs_use_only_the_exact_registered_consultant` in `connection_control::tests::replacement_sources::telephone::runtime::media::continuation::commit::signal::audience::private_primary`
- `sip_primary_private_dtmf_rechecks_independent_current_named_signal_permissions` in `connection_control::tests::replacement_sources::telephone::runtime::media::continuation::commit::signal::audience::private_primary`
- `sip_primary_private_grants_cannot_be_borrowed_by_a_public_sibling_of_the_consultant` in `connection_control::tests::replacement_sources::telephone::runtime::media::continuation::commit::signal::audience::private_primary`
- `sip_primary_read_owns_only_typed_private_edges_and_releases_all_idle_readers` in `connection_control::tests::replacement_sources::telephone::runtime::media::continuation::commit::signal::audience::private_primary`
- `sip_primary_read_refuses_incomplete_duplicated_and_borrowed_private_sets` in `connection_control::tests::replacement_sources::telephone::runtime::media::continuation::commit::signal::audience::private_primary`
- `sip_primary_read_requires_current_named_receive_and_reciprocal_participant_ceilings` in `connection_control::tests::replacement_sources::telephone::runtime::media::continuation::commit::signal::audience::private_primary`
- `sip_primary_received_private_dtmf_freezes_only_its_physical_partner_and_rechecks_on_write` in `connection_control::tests::replacement_sources::telephone::runtime::media::continuation::commit::signal::audience::private_primary`
- `sip_primary_return_grants_restore_only_the_original_call_and_exclude_the_consultant` in `connection_control::tests::replacement_sources::telephone::runtime::media::continuation::commit::signal::audience::private_primary`
