# Stream and authority tests moved to the Session and journal owners

On ef9757ebd, 89 of the 520 `connect-store` library tests in nine groups
failed: they set up or read state in tables that the product no longer uses.
The installed owner now holds that state in Rust and in the signed journal.
This change ports 82 of them. Seven test work that left the Store: six are
removed and one stays as it was and still fails, as explained below.

Results are from a Claude cloud sandbox (x86-64 Linux). They have not run on the
owner's Mac or the ARM VM.

## Product fault found and fixed

Adding video to a call ended the audio already playing, for everyone in the
Session. The mounted owner publishes a new roster for each accepted change.
`transfer_presence` carried a person's connection over only when the media
list, the Session offer and every other member were unchanged, so an accepted
upgrade ended every established route. Clients then had to connect again.

The connection now carries over unless something it uses was removed or
narrowed, and only the routes concerned end. `presence/rights.rs` gives each RTP
format of each person its own lifetime. An installed route holds only the
formats it selected. Reliable Data is checked for each message, as before, and
now also at the moment of delivery. A telephone line and the endpoint of a
movement name no formats, so losing any format still ends them.

| Change | Result | Test (`native_stream_authority::`) |
| --- | --- | --- |
| Add video, add a codec, add or withdraw Data, add a person (eight cases in all) | Every route keeps running | `established_route::a_change_that_takes_nothing_away_keeps_every_route` |
| Remove audio, remove a person, take away publishing or hearing, withdraw a codec in use, end the Session (fourteen cases in all) | Exactly the routes that use it end, and undoing the change revives none | `established_route::a_loss_ends_exactly_the_routes_that_use_it_and_nothing_revives_them` |
| Withdraw any format during a read that has not selected one | The read ends | `established_route::a_temporary_read_ends_with_any_withdrawn_format` |
| Withdraw Data from the Session, the offer, the sender or the receiver | The message in delivery stops; the connection stays | `data_reads::native_data_read_ends_when_data_is_withdrawn_while_both_people_stay_connected` |
| The real upgrade command | The audio route keeps running | `established_route::a_real_additive_upgrade_keeps_the_established_audio` |
| Add video, or withdraw an unused codec, before the first audio is recorded | The audio keeps running, the wait for real audio is woken, and the flow is recorded | `established_route::a_first_real_audio_is_recorded_across_changes_that_end_nobody` |
| The same upgrade on a running server | 200 of 200 frames were heard, 66 of them after the change, and the longest gap was 22 ms. With the old rule, no frame arrived after the change. | connect-server `gate6_canonical_runtime`: `production_accepted_live_video_upgrade_adds_connections_and_preserves_existing_audio` |

In the product, an accepted upgrade is the only change to the media list, and it
only adds. The narrowing cases above are therefore reached by tests alone today.
One of them is a changed rule: removing a medium used to end every route in the
Session, and now ends only the routes that use it.

### Three checks the old rule made for everyone

All tests are in `established_route::`.

| Question | Answer | Test |
| --- | --- | --- |
| Another person's epoch changes | It ends that person's own connection and what others hear from them. It used to end everyone's. | `a_changed_epoch_ends_only_that_persons_routes` |
| The same identity returns as a new participant | Connections are kept by participant, and also need the same identity, kind and epoch. The new participant starts with none, and the old signed connection starts nothing. | `a_returning_person_does_not_inherit_their_old_connection` |
| A person's own accepted answer changes | It is judged format by format. A route ends when its own format is withdrawn, and an answer that goes missing ends them all. | `a_persons_own_changed_answer_ends_only_what_it_withdraws` |

The order of media and codecs has no meaning
(`the_order_of_the_media_and_codecs_changes_nothing`).

## Second fault: video on a connection that offered only audio

An installed route was checked against what the Session, the person and the
endpoint allow. It was not checked against the connection's own signed offer.
Two people with audio-only connections could be given video routes, after an
upgrade and in a call with video from the start. The fault is older than this
change.

A person now sends only what their connection's own offer names in that
direction. They receive what it names, and what a later server offer added once
they signed its answer (`established/negotiated.rs`,
`session_offer/control_slot/answered.rs`). The rule is in
`native-established-media.md`. The server reads its permissions once for a
subscription, before the answer arrives. The signed answer is therefore looked
up on the live connection when the route is installed.

| Case | Test |
| --- | --- |
| Video from the start; the connection offers none, send only, receive only or both; receive-only audio | `negotiated_media::a_call_with_video_gives_each_connection_only_what_it_offered` |
| Video added by a real upgrade | `established_route::an_audio_only_connection_gains_no_video_from_an_upgrade` |
| A later video offer: before the answer, after it with permissions read before it, recorded, unsubscribed, in the wrong direction, answered late, and lost | `negotiated_media::a_later_offer_lets_its_person_receive_from_their_signed_answer` |

On a running server (`gate6_canonical_runtime` and `gate6_canonical_webtransport`,
built with the limit):

- Native apps receive a camera and a screen once they have signed the answer, and
  a device move keeps video both ways. The first version of the limit refused the
  camera here, because it used permissions read before the answer.
- WebRTC peers decode each other's Opus and VP8 both ways, with subscribing and
  muting (three tests, run with generated 64x64 VP8 frames). These peers are the
  Rust WebRTC client. Chrome itself was not run.
- Phones and private consultations: of 224 tests, 69 passed without the limit. With
  it 68 of those passed, and the last, a failed DTMF delivery, passes and fails
  either way when repeated.
- Of 46 further browser tests, 12 fail with the limit switched off as well as on.
  Four more failed once and passed when repeated with it on.

## Decisions

"Ported" keeps the behaviour under test. Every changed expectation is listed.
Setup now uses the real commands and the installed owner. A few changes that no
command makes, such as a person of another tenant, are written before the owner
opens the file, or through test-only methods of the owner.

### `enrollment::tests`

| Test | Decision | Changed setup or expectation |
| --- | --- | --- |
| `approval_rechecks_issuer_scope_tenant_key_validity_and_original_namespace` | ported | The person of another tenant is a row the installation had before its owner imported it. |
| `both_algorithms_and_all_transports_issue_one_bound_credential_and_recover_original` | ported | Recovery is by the next installation of the file, not a second reader. The search for secrets covers every signed fact. |
| `changed_targets_origin_or_logical_ids_cannot_claim_or_mutate_attempts`, `stolen_challenge_without_device_key_exhausts_bounded_attempts_without_grant` | ported | State and attempts are read from the owner. |
| `committed_enrollment_survives_failed_reply_read_without_reissue_or_validity_renewal` | ported | The receipt is read from the owner. |
| `foreign_device_and_resource_collisions_roll_back_every_grant_row` | ported, one case added | A device known before approval is now refused at approval. A device that appears after it is refused at the claim, as before. |
| `held_peer::held_enrollment_reuses_the_fenced_binding_without_requerying_sql` | ported, expectation changed | The ordinary lookup also runs no SQL now. A plain statement shows that the counter works. |
| `human_consent_issuance_and_issuer_revocation_drain_exact_subject_readers` | ported | Consents are counted in the owner. |
| `late_key_collision_rolls_back_the_new_credential_after_endpoint_reuse` | ported, expectation changed | Approval reserves the key name, so the other key is refused when it arrives and the claim succeeds. A key that exists first refuses the approval. Neither issues anything. |
| `pending_enrollment_birth_cannot_bind_existing_credential_or_forge_completed_origin`, `snapshot_includes_enrollment_and_unsupported_schema_is_never_implicitly_upgraded` | ported | The SQL triggers are replaced by the seal: a copy with a forged fact does not open, and the unchanged copy does. |

### `peer_authority::tests`

| Test | Decision | Changed setup or expectation |
| --- | --- | --- |
| `conversation_peer_proof_binds_exact_create_close_and_list_without_reentry` | ported, expectation changed | The Conversation owner closes a room. The Store part admits the signed command once and writes nothing. The closed list is checked on a room that closes when idle. |
| `peer_key_lookup_distinguishes_unknown_key_from_storage_failure_without_admission` | ported | The owner's key directory is made unreadable. Renaming a SQL table no longer touches a live key. |
| The other 12 (`authorized_snapshot...`, `borrowed_runtime_snapshot...`, `four_current_snapshot...`, five `snapshot_...`, four `subscription_...`) | ported | Revisions, sources and keys come from the owner and are changed by command. |

### `authority_fences::tests`

| Test | Decision | Changed setup or expectation |
| --- | --- | --- |
| `admissions::final_owner_release_closes_actual_descriptors_with_store_alive` | ported, expectation changed | A wait that gives up leaves its one kernel lock with a waiter thread until the holder releases. The test counts exactly that one descriptor, shows the other scopes are free, and that it goes. |
| `mutations::held_write_proof_reuses_exact_scope_and_refuses_read_upgrade_partial_and_foreign_proofs` | ported | Uses an artifact deletion, which the Store still writes itself. |
| `mutations::ordinary_close_privacy_and_artifact_deletion_wait_for_current_delivery` | ported, expectation changed | A close waits in its admission, and no delivery starts while the owner holds it. |
| `mutations::ordinary_session_authority_changes_wait_for_delivery_and_recheck_original_state` | ported as `session_commands_do_not_wait_for_delivery_and_need_a_current_issuer` | The Session owner decides these commands. They no longer wait for a delivery and the Store writes nothing. Each needs its own permission, and withdrawing the issuer refuses the next one. |
| `mutations::trusted_bind_unbind_and_session_end_wait_for_current_delivery` | ported as `trusted_bind_and_unbind_do_not_wait_for_delivery_or_change_the_file` | A media socket is an observation in memory. |
| `runtime::a_different_time_eligible_voice_candidate_refuses_uncovered_transaction_then_retries` | ported as `a_voice_candidate_that_arrives_during_the_wait_is_left_for_the_next_claim` | A worker admitted for one conversation finishes that one. It used to refuse and retry. |
| `runtime::sip_claim_preparation_dispatch_result_and_recovery_wait_for_delivery` | ported, expectation changed | Preparing a line is a note in memory: it neither waits nor writes. Added: only a dispatched call becomes active. |
| `runtime::voice_claim_dispatch_completion_and_recovery_wait_for_delivery` | ported, split | Dispatch moved to `voice_dispatch_waits_for_a_change_but_not_for_a_delivery`. |

### `audience`, `user_delegation` and `sessions::presence_tests`

| Test | Decision | Changed setup or expectation |
| --- | --- | --- |
| `audience::tests::indexed_audience_matches_schema_views_...` | ported as `audience_answers_for_all_kinds_epochs_and_tenants` | The old test compared the index with SQL views. The new one states the expected answer for nine kinds, six people, two epochs and three conversations. |
| `audience::tests::indexed_audience_rechecks_history_...` | ported as `audience_rechecks_history_revocation_membership_and_identity` | Every change is a real command. |
| `audience::tests::original_session_authority_requires_current_epoch_and_owner_scope` | ported | Same. |
| `user_delegation::tests::consent_refuses_...`, `explicit_human_delegation_...`, `successor_scope_drift_...` | ported | Issue, revoke and narrow by command. The two issuers no command can make are covered by the new `imported_consent_needs_a_human_issuer_in_the_same_tenant`. |
| `presence_tests::invitation_presence_is_atomic_epoch_bound_and_terminal_presence_cannot_attach` | ported | The Session owner in the service answers a repeated acceptance. The Store keeps one appearance either way. |
| `presence_tests::missing_invitation_presence_rolls_back_accept_and_retains_rejection` | ported as `an_invitation_without_its_original_member_cannot_be_accepted_even_after_readmission` | The invited person is removed and readmitted by command in place of an edited row. |
| `presence_tests::four_party_presence_authorizes_current_members_and_removal_is_isolated` | ported | Four people join by command. |

### `connection_control::tests::private_consultation` and `assistant_context`

| Test | Decision | Changed setup or expectation |
| --- | --- | --- |
| The five `private_consultation` tests | ported | Endpoint, device and credential change by command. The one registration is compared whole after each refusal. |
| `assistant_provider_preserves_one_creation_original_selection_and_exact_ack` | ported | The end is first reported as unknown and then confirmed, as in the old test. The Session path refused that confirmation; this branch repairs it. An end that is confirmed at once is checked as well. |
| `assistant_provider_cannot_adopt_old_pair_memory_even_when_its_new_selection_is_public`, `context_delivery_begin_and_finish_drain_current_readers_without_provider_io` | ported | Read from the owner and through the public list. |
| `phases::every_earlier_update_remains_authorized_when_its_source_falls_out_of_latest_context` | ported | The two message ids come from the answers to the sends. |
| The three `phases` tests | ported | The clock reaches the committed deadline; the deadline is not edited. |

### `connection_control::tests::native_stream_authority`

| Test | Decision | Changed setup or expectation |
| --- | --- | --- |
| `data_gate_capture::permit::data_subscription_descriptor_insert_stale_recovery_...` | ported as `data_selection_describes_its_exact_revision_and_only_an_unchanged_audio_keeps_its_reader` | Its stale, malformed and missing modes edited description rows that no longer exist. |
| `data_reads::native_data_read_current_target_permission_presence_and_data_floor_are_independent` | ported | The answer changes in a published roster. |
| `established_route::established_audio_video_epoch_...`, `established_route_preserves_additive_codec_changes_...`, `selected_rtp_ignores_unused_...` | product fault fixed, ported | The last is now `selected_rtp_ignores_an_unused_codec_and_fences_only_transcoded_receiver_codec`. |
| `expired_native_stream_resumes_on_read_guard_release_without_another_commit` | ported | Awaits the release: the kernel lock is released by a waiter thread. |
| `native_data_source_rechecks_every_profile_floor_and_observed_label_before_no_effect_planning` | ported | Changes come in published rosters. |
| `queued_capture::queued_positive_permit_rejects_unrelated_sql_and_exact_outcome_rewrites` | ported as `queued_receipt_ignores_unrelated_sql_and_records_only_its_exact_outcome` | The row permit is gone. The receipt adds exactly one fact. |
| `queued_capture::queued_positive_permit_is_bound_to_actual_unit_proof_and_rollback_nonce` | ported as `queued_receipt_is_bound_to_its_installation_and_a_failed_append_changes_nothing` | Same. |
| `queued_capture::queued_data_lifecycle_witness_refusal_uses_the_existing_historical_writer` | ported | The missing Session owner is a test-only switch, because the fixture's handlers keep its host alive. |
| `queued_capture::uncertain_data_outcome_...`, `uncertain_data_refused_before_admission_...` | ported | The watcher reads only when a route asks, so the test registers one more. |
| The four `reconciliation` tests | ported | Failures are injected in the journal; permissions and the route change by command. |
| `selector_sources::selector_preflight_does_not_reuse_a_foreign_credential_or_stale_named_permission` | ported | Permission removed by command. |
| `sip_signal::sip_native_signal_pair_rechecks_native_physical_authority_and_both_recipient_ceilings` | ported | A later generation comes from a real end and a new connection. |
| `flow_facts::original_flow_fact_...`, `idle_connected_...`, `reconnect_scan_...`, `reconnect_expired_before_timer_...` | ported | A flow is an observation in memory; the file does not change. |
| `flow_facts::flow_fact_failure_rolls_back_...` | ported as `a_refused_flow_observation_leaves_the_original_source_able_to_record` | Nothing is written, so there is no write to fail. Six wrong observations are refused before and after the true one. |
| `flow_facts::reconnect_policy_defaults_to_thirty_seconds_and_freezes_at_invitation` | ported as `..._and_is_bounded` | The Session owner freezes the value: connect-service `loss_waits_for_validated_grace_expiry_and_a_reconnect_keeps_the_appearance`. |
| `flow_facts::terminal_native_hint_...` | ported | Two tests, `an_ended_read_...`, in `peer_authority/tests/runtime_replacement/lifecycle_reads.rs`. |
| `flow_facts::session_start_failure_...` | ported, one half already covered | The two tests `a_started_read_...` in the same file read the start. The Session owner writes it: connect-service `participant_join_failure_is_atomic_and_original_facts_survive...` and `session_activation_can_publish_observed_join_before_start...`. |
| `flow_facts::activation::session_activation_never_reconstructs_...`, `initial_activation_reports_latest_...` | ported | A real restart, and a real codec change. |
| `flow_facts::reconnect_wakes::seed_and_later_loss_...` | ported, expectation changed | The service hands a recorded flow straight to the Session owner, so the Store sends no wake for it. The loss of the connection sends exactly one. |

`session_activation_reports_each_observed_connection_with_its_own_participant`
is new. It checks what the Store reports to the owner that starts the Session.

## What makes each group fail

One product check at a time was made ineffective in a test build. The listed
tests then failed, and passed again with the check in place.

| Group | Check taken away | Tests that failed |
| --- | --- | --- |
| `enrollment` | Challenge expiry | `expiry_refuses_new_claim_...` |
| | Limit of five attempts | `stolen_challenge_without_device_key_...`, `installed_bad_claims_exhaust_...` |
| | Proof of the device key | The same two |
| `peer_authority` | Proof expiry | `peer_proof_expiry_can_only_narrow_...`, `conversation_create_source_expiring_...` |
| `authority_fences` | A write proof covers the exact scope | `held_write_proof_reuses_exact_scope_...`, `membership_and_provisioning_reuse_...`, `sip_claim_preparation_...` |
| `audience` | Only an original member is in a Session's audience | `audience_answers_for_all_kinds_...`, `audience_rechecks_history_...` |
| `user_delegation` | The issuer must allow the consent | `consent_refuses_...`, `imported_consent_...`, `installed_consent_replays_...`, `successor_scope_drift_...` |
| `sessions::presence_tests` | Only active members are listed | `an_invitation_without_its_original_member_...`, `four_party_presence_...` |
| `private_consultation` | Only the two private people see the candidate | `private_native_leg_preparation_hides_candidate_metadata_...` |
| `assistant_context` | The context belongs to this exact call, person, endpoint and credential | Eight tests, among them `phases::update_recovery_...`. `phases::every_earlier_update_...` was counted here by mistake: it still read a retired table, so it failed either way. It is ported now, and was not part of this check. |
| `native_stream_authority` | A withdrawn format ends the routes that use it | Five in `established_route`, among them `a_loss_ends_exactly_...` and `a_temporary_read_...` |
| | Withdrawn Data stops a message | `data_reads::native_data_read_ends_when_data_is_withdrawn_...` |
| | A person who left loses the route | `established_route::a_loss_ends_exactly_...` |
| | Permission to subscribe | `reconciliation::native_reconciliation_fresh_source_...` |
| | A flow observation matches its connection | `flow_facts::original_flow_fact_...`, `flow_facts::activation::session_activation_excludes_...` |
| | A lost connection wakes the owner | `flow_facts::reconnect_wakes::seed_and_later_loss_...` |
| | Another person's epoch, a new participant's identity, the format-by-format answer, the order of media | One each of the three tests on the old rule, and the order test |
| | The connection's own offer, its direction, the recorded result, a lost change, a late answer | `negotiated_media` (both tests) and `an_audio_only_connection_gains_no_video_...` |

`session_commands_do_not_wait_...` is no longer listed for the write proof. It
failed about half the time with every check in place: ending an accepted call
keeps no lock on its issuer, so the revocation it waited for was already through.
It now checks for that action that the revocation ends the admission in use.

These checks could be taken away without a failure, because another check refuses
the same case: the issuer, state and current-binding checks of an enrollment, the
credential issue limits behind it, the cancellation, permission, endpoint revision
and expiry checks of a private consultation's parent, one membership check of a
stream command, and one ownership check of a reconciliation read.

## Removed tests

The Store no longer starts a Session, ends one after the reconnect grace, or
writes either. Both independent reviews of PR 27 agreed to remove six old tests of
those writes. A seventh, `reconnect_expiry_storage_failure_...`, stays in
`flow_facts/moved_out.rs` and fails. It found that a refused save after the
reconnect grace loses the end of the Session, and goes when that is repaired and
tested on a server.

`reconcile_session_reconnect`, `reconnect_turn`, `reconnect_observation` and
`session_started_template` have no caller in the product. About forty other
unported tests still call them, so they go with the last of those.

| Removed test (`flow_facts::moved_out::`) | Covered by |
| --- | --- |
| `session_activation_waits_for_each_accepted_participant_...`, `session_activation_requires_participant_coverage_...`, `session_activation_does_not_require_expired_parent_intent_...` | connect-service `start_counts_current_participant_epochs_not_the_number_of_ready_devices` |
| `connected_reconnect_boundary_clearing_...`, `reconnect_connected_native_activation_...` | connect-session-runtime `membership_is_not_public_presence_and_duplicates_never_restart_grace`; connect-service `loss_waits_for_validated_grace_expiry_and_a_reconnect_keeps_the_appearance` |
| `expired_grace_waits_only_for_a_current_negotiation_...` | connect-session-runtime `only_a_current_unexpired_offer_defers_reconnect_expiry`; connect-service `reconnect_failed_pending_offer_ends_once_and_blocks_new_offers_after_deadline` |

## Code that nothing reaches any more

Found while porting, and left in place for the owner of that code:
`native_queued_capture_ledger`, `native_data_control_ledger`, `data_control_plan`
and the description rows in `native_stream_snapshots`.

## Tests that passed without checking anything

These compared old tables that stay empty, so nothing could fail them. They now
read the owner or the signed facts.

- `enrollment::tests`: `expiry_refuses_new_claim...`,
  `bounded_pending_and_receipt_capacity...`, `original_recovery_refuses...`,
  `pending_approval_birth...` and `enrollment_cannot_create_a_delegating_issuer...`
- `user_delegation::tests::installed_consent_pins_both_credentials_...`
- `peer_authority::tests`: `peer_sql_wait_rechecks_real_key_expiry_...`,
  `conversation_create_source_expiring_behind_sql_wait_...` and
  `session_control::session_control_requires_exact_current_owned_peer_proof_...`

`additive_upgrade_requires_settled_current_native_slots...` proved only stored
rows. The live route tests above now cover what it did not.

The remaining direct SQL changes in the nine groups assert their row count. Some
assert zero on purpose, to show that no old row reaches a signed command.
