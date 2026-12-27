# Final behavior sign-off of the 28 migration items

Both validators signed every item of the 28-item implementation batch. An item was signed when its code was on the pushed head of pull request 15, no accepted or open change to it was still outside that head, and its linked tests had passed on that head or on an earlier head with the same code for them; the confirming run then ran every linked test once on 7cec7255b.

The signatures were given on the heads named below as the work arrived. Both validators then confirmed that all 28 stand on the final head `091e44cea69170ffb2e70366af8c9078c6268183`, which was merged to main as `6ab4d3f3aae345a4a69f2c5ed491234e72bd4722` on 27 December 2026 with an identical tree.

| Item | Independent validator signed at | Adversarial validator signed at |
|---|---|---|
| ALIGN-004 Close recovery | `6ce3c799a` | `b46ff388b` |
| ALIGN-008 Session end | `6ce3c799a` | `b46ff388b` |
| ALIGN-011 Native finish | `d852f7058` | `d852f7058` |
| ALIGN-012 Movement | `d852f7058` | `7cec7255b` |
| ALIGN-013 Revision 6 routes | `d852f7058` | `d852f7058` |
| ALIGN-015 ICE and passive repair | `f301ed392` | `f301ed392` |
| ALIGN-018 Solo admission | `6ce3c799a` | `b46ff388b` |
| ALIGN-019 Handoff | `7cec7255b` | `7cec7255b` |
| ALIGN-020 Live authority | `d852f7058` | `d852f7058` |
| ALIGN-021 Membership grants | `6ce3c799a` | `b46ff388b` |
| ALIGN-022 Message fanout | `22c438a91` | `22c438a91` |
| ALIGN-023 Receipt privacy | `22c438a91` | `22c438a91` |
| ALIGN-024 Artifact publication | `22c438a91` | `22c438a91` |
| ALIGN-025 Upload offsets | `22c438a91` | `22c438a91` |
| ALIGN-026 Task and record control | `6ce3c799a` | `b46ff388b` |
| ALIGN-027 Provisioning | `6ce3c799a` | `b46ff388b` |
| ALIGN-028 Assistant and telephone release | `6ce3c799a` | `b46ff388b` |
| ALIGN-029 Recovery | `eeab33439` | `eeab33439` |
| ALIGN-030 Decision races | `6ce3c799a` | `b46ff388b` |
| ALIGN-034 SDK qualification | `7cec7255b` | `7cec7255b` |
| ALIGN-035 Envelope bindings | `7cec7255b` | `7cec7255b` |
| ALIGN-036 Library membership | `6ce3c799a` | `b46ff388b` |
| ALIGN-037 Field coverage | `7cec7255b` | `7cec7255b` |
| ALIGN-041 Typed preparation | `d852f7058` | `d852f7058` |
| ALIGN-049 Restored decisions | `7cec7255b` | `7cec7255b` |
| ALIGN-050 Capacity | `b80484db9` | `b80484db9` |
| ALIGN-051 Protected custody | `d852f7058` | `d852f7058` |
| ALIGN-052 Mixed history | `6ce3c799a` | `889c98320` |

## The confirming run

After the last signature every linked test ran once more on one head, `7cec7255b228c4308b059d9876a11a3acc3c671e` (local macOS arm64, 26 December 2026, clean checkout, exact selectors, one test at a time). The two later commits on pull request 15 change documents only.

- All 1,426 catalogue cases passed. RTEST-624 is retired and is not among them.
- The 108 supplemental cases of the workstreams page passed, including the four measurements, which were run once on their own.
- Node: 752 of 752 in the 26 listed files. Python: 83 of 83 in the four listed modules.
- The results are recorded per run in `connect-runtime-change-review.json` and `connect-runtime-supplemental.json` with the digest of each raw log. The raw logs are kept outside the repository.

## Known and accepted at sign-off

- RTEST-1011 missed a deadline once in twelve runs, while seven tests that each start a server ran at once. It passed alone ten times and in the confirming run. Both validators accepted this.
- Three tests of `orchestration_qualification` that no item links fail: `co_r025_lost_candidate_after_reservation_settles_only_the_unstarted_intent`, `co_r025_reserved_handoff_waits_for_delayed_candidate_retirement` and `co_r025_second_handoff_refuses_previously_ready_disconnected_candidate`. They expect the caller to stay on private hold after the consulted person is lost. The owner ruled that the caller hears the agent again at once, and the product does that since `132eca6c6`. The tests are outdated and are rewritten after the items.
- This sign-off is for the 28 items of the batch. It does not close the migration workstreams RT-0 to RT-13, a provider rehearsal or the Gate 6 matrix.

## The 41 tests listed on the status page on 22 December

The status page lists 41 tests that then awaited a passing rerun. Read from the raw logs of the confirming run (a passing test is named in the success list of its binary):

Passed in the confirming run (27):

- `signed_device_move_counts_store_and_durable_statements_through_terminal_reply`
- `canonical_native_connections::consultation::groups::credential_refresh::production_private_credential_rotation_preserves_pair_return_and_exact_revocation`
- `canonical_native_connections::consultation::groups::production_private_candidate_revocation_stops_exact_audio_keeps_disjoint_public_route`
- `session_runtime::offer_journal::tests::lifetime::registration::signal_only_custody_cannot_qualify_an_incumbent_or_retained_media_leg`
- `session_runtime::replace::tests::peer_resources::wire::both_dispatchers_replay_after_reopening_the_journal_with_no_live_source`
- `session_runtime::replace::tests::peer_resources::wire::expired_replacement_cannot_start_a_new_cancellation_on_either_transport`
- `session_runtime::replace::tests::peer_resources::wire::expired_replacement_is_gone_for_authorized_http_and_signed_replay_after_restart`
- `session_runtime::replace::tests::peer_resources::wire::expired_replacement_status_requires_current_authority_on_both_transports`
- `session_runtime::replace::tests::peer_resources::wire::replacement_from_a_different_topology_refuses_startup`
- `co_r026_candidate_revocation_at_public_completion_refuses_publication`
- `co_r026_candidate_revocation_refuses_publication`
- `conversation_journey::co_r038_original_and_follow_up_survive_private_handoff_move_and_end`
- `canonical_native_connections::consultation::groups::replacement::activation::private_continuation::production_completed_private_replacement_retains_partner_and_excludes_public_remote`
- `canonical_native_connections::consultation::groups::replacement::activation::private_continuation::production_held_remote_revocation_fences_private_preroll_before_ready`
- `canonical_native_connections::consultation::groups::replacement::activation::private_continuation::production_paused_private_replacement_refusal_never_falls_back_to_public_media`
- `canonical_native_connections::consultation::groups::replacement::activation::private_continuation::publication_retirement::production_private_held_remote_revocation_after_core_move_captures_once_stops_and_releases_live_server_owners`
- `canonical_native_connections::consultation::groups::replacement::activation::private_continuation::publication_retirement::production_private_held_remote_revocation_after_install_stops_before_session_projection`
- `canonical_native_connections::consultation::groups::replacement::activation::private_continuation::publication_retirement::production_private_partner_revocation_after_core_move_captures_once_stops_and_releases_live_server_owners`
- `canonical_native_connections::consultation::groups::replacement::activation::private_continuation::publication_retirement::production_private_partner_revocation_after_install_stops_before_session_projection`
- `co_r025_native_session_owner_handoff`
- `successive_interruption::co_r025_committed_outgoing_observer_on_active_and_fresh_connections`
- `successive_interruption::co_r025_fresh_connections_resume_audio_after_recorded_switch_restart`
- `successive_interruption::co_r025_outgoing_sendrecv_reconnect_while_handoff_unknown`
- `successive_interruption::co_r025_server_death_after_recorded_second_switch_before_completion`
- `successive_interruption::co_r025_server_death_after_second_handoff_cut_before_settlement`
- `successive_interruption::co_r025_server_death_before_second_handoff_effect`
- `canonical_native_connections::consultation::groups::replacement::telephone::initial::received::authority::production_initial_sip_received_signal_only_and_current_direction_permissions_preserve_call_without_media`

Not run in the confirming run; this page does not give a later result (14):

- `canonical_native_connections::consultation::groups::handoff::production_native_private_handoff_commits_roles_and_retains_remote_audio`
- `canonical_native_connections::consultation::groups::preparation::chain::production_repeated_prepared_handoff_retains_remote_and_quarantines_previous_observer`
- `canonical_native_connections::consultation::groups::sdk_movements::production_public_rust_sdk_handoff_scopes_and_dispositions_keep_actual_remote_audio`
- `canonical_native_connections::consultation::sdk_controls::production_public_rust_sdk_consultation_return_after_remote_eof_reports_no_continuing_call`
- `canonical_native_connections::consultation::sdk_controls::production_public_rust_sdk_consultation_return_retains_actual_private_and_restored_audio`
- `canonical_native_connections::consultation::groups::replacement::av::production_replacement_av_retains_resources_and_opens_video_only_after_known_audio_commit`
- `canonical_native_connections::consultation::groups::replacement::production_replacement_actual_movement_keeps_generation_two_audio_after_old_authority_retires`
- `sibling_sessions::co_r025_sibling_session_handoff_progresses_while_candidate_lacks_duplex`
- `canonical_native_connections::consultation::groups::replacement::telephone::initial::subscriptions::credential_refresh::production_initial_sip_native_credential_begin_busy_keeps_the_original_media`
- `canonical_native_connections::consultation::groups::replacement::telephone::credential_programme::production_moved_sip_programme_refuses_credential_before_begin_then_refreshes_after_enrollment`
- `canonical_native_connections::consultation::groups::replacement::telephone::initial::native_cut::production_native_device_cut_preserves_unchanged_sip_duplex_before_ready_receipt`
- `canonical_native_connections::consultation::groups::replacement::telephone::initial::private_candidate::production_private_sip_candidate_switch_preserves_original_call_and_public_sibling_eddsa`
- `canonical_native_connections::consultation::production_private_capability_delivery_uses_only_actual_private_connections_and_restores_fresh_public_delivery`
- `sdk_handles::replacement_video_recovery::readiness::representative::native_rtc_public_b::co_r043_signed_takeover_ends_old_receive_drain`

## The 254 original checks

All 254 checks of the 21 December rerun (`connect-runtime-regression-rerun.json`: store group 122, joint group 132) are cases of the confirming run and read Passed in its logs.
