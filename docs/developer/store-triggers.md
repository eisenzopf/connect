# Triggers that remain in the Store

The [storage design](connect-durable-schema.md#journal-only-target-for-all-transaction-families) allows no triggers and writes only to the two journal tables. Every trigger below therefore breaks it. None is a permanent exception. Each one belongs to a legacy Store table, and it is deleted in the change that drops that table.

The two `durable_journal_*` tables, and every other `connect-durable` table, have no trigger. Opening a file whose durable tables carry one is refused.

## Writer guards

`connect_writer_<table>_insert`, `_update` and `_delete` ([generator](../../crates/connect-store/src/authority_writer_boundary/schema.rs)) refuse a write that has no writer lease covering the row. They also report route and Session changes to memory. Some tables have a fourth one, `connect_writer_<table>_selected_rtp_inserted`. For each of them, `connect_session_prepare_<table>_<action>` and `connect_session_confirm_<table>_<action>` ([generator](../../crates/connect-store/src/authority_writer_boundary/session_owner_commit.rs)) are added on the writer's connection when the guard reports such a change. They write only to a TEMP table in memory. All of them leave with `<table>`.

## Triggers by table

"Writers" counts the places in Rust that still write the table directly. A table with none waits only for its readers to move to the journal. A connection-local trigger is a TEMP trigger on the writer's connection. A name seal refuses new IDs in a table whose IDs moved to the journal.

| Legacy table | Writers | Triggers that leave with it |
| --- | --- | --- |
| `artifact_audiences` | 0 | `connect_parent_v161_artifact_audiences_insert`, `connect_parent_v161_artifact_audiences_update` |
| `artifacts` | 0 | `artifact_state_revision`, `freeze_artifact_audience`, `register_artifact_source` |
| `audience_resources` | 1 | `connect_parent_v161_audience_resources_identity`, `connect_parent_v161_audience_resources_fixed`. Connection-local: connect_membership_owner_insert_NEW, _delete_OLD, _update_OLD and _update_NEW. |
| `client_enrollments` | 5 | `enrollment_intent_immutable`. Connection-local: connect_direct_issuer_enrollment, connect_direct_issuer_enrollment_bind. |
| `connection_offers` | 4 | `connection_offer_immutable`, `protected_initial_offer`, `protected_offer_changed` |
| `connections` | 38 | `connect_parent_v161_connections_insert`, `connect_parent_v161_connections_update`, `connection_lineage_generation`, `connection_owner_immutable`. Name seal: retired_connections_create_v1 and _rename_v1. Connection-local: connect_owner_connection_insert, connect_owner_connection_delete, connect_owner_connection_membership, connect_owner_stream_revision, connect_prior_slot_state_v1 and connect_prior_slot_delete_v1 (only in a file with imported connections). |
| `context_deliveries` | 20 | `context_state_revision`, `freeze_context_audience`, `native_assistant_delivery_custody`, `native_assistant_delivery_selection`, `native_assistant_update_custody`, `native_assistant_update_selection`, `private_provider_delivery_outcome`, `private_provider_delivery_selection` |
| `conversation_closure_facts` | 0 | `conversation_closure_fact_immutable`, `conversation_closure_fact_reserved` |
| `conversations` | 0 | `connect_parent_v161_creator_insert`, `connect_parent_v161_creator_tenant`, `closed_conversation_revision`, `conversation_close_time`, `conversation_closed_details`, `conversation_closure_state_immutable`, `conversation_creator_immutable`, `conversation_opened_time`. Connection-local: connect_room_projection. |
| `credential_signing_keys` | 1 | `credential_key_binding_immutable`, `credential_key_owner_required` |
| `credentials` | 6 | `connect_parent_v161_credentials_media_delete`, `connect_parent_v161_credentials_media_move`, `connect_parent_v161_incoming_credential`, `credential_owner_immutable`. Connection-local: connect_signed_credential_update. |
| `devices` | 2 | `device_owner_immutable` |
| `endpoints` | 4 | `endpoint_owner_immutable`. Connection-local: connect_owner_endpoint_revision, connect_native_endpoint_insert, connect_native_endpoint_verify. |
| `history_share_items` | 0 | `connect_parent_v161_history_share_items_insert`, `connect_parent_v161_history_share_items_update` |
| `identities` | 3 | `connect_parent_v161_creator_delete`, `connect_parent_v161_creator_move`, `connect_parent_v161_identities_media_delete`, `connect_parent_v161_identities_media_move`. Connection-local: connect_signed_principal_update. |
| `incoming_contact_audit` | 0 | `connect_parent_v161_incoming_contact_audit_actor`, `incoming_contact_audit_fixed`, `incoming_contact_audit_retained` |
| `incoming_contact_deliveries` | 0 | `connect_parent_v161_incoming_contact_deliveries_actor`, `connect_parent_v161_incoming_call`, `incoming_contact_delivery_binding`, `incoming_contact_delivery_fixed`, `incoming_contact_delivery_retained` |
| `incoming_contact_holds` | 0 | `incoming_contact_hold_fixed`, `incoming_contact_hold_retained` |
| `incoming_contact_receipts` | 0 | `incoming_contact_receipt_fixed`, `incoming_contact_receipt_retained` |
| `incoming_contact_rejections` | 0 | `connect_parent_v161_incoming_contact_rejections_actor`, `incoming_contact_rejection_binding`, `incoming_contact_rejection_fixed`, `incoming_contact_rejection_retained` |
| `incoming_contact_resources` | 0 | `incoming_contact_resource_fixed`, `incoming_contact_resource_retained` |
| `initial_telephone_answers` | 5 | `initial_telephone_acceptance_binding`, `initial_telephone_acceptance_kind`, `initial_telephone_answer_binding`, `initial_telephone_answer_immutable`, `initial_telephone_answer_retained`, `initial_telephone_answer_starts_unaccepted`, `private_telephone_connected_binding` |
| `initial_telephone_operations` | 5 | `connect_parent_v161_initial_telephone_operations_insert`, `connect_parent_v161_initial_telephone_operations_update`, `initial_telephone_binding`, `initial_telephone_immutable`, `initial_telephone_no_second_host`, `initial_telephone_retained` |
| `initial_telephone_private_acceptances` | 1 | `connect_parent_v161_initial_telephone_private_acceptances_insert`, `connect_parent_v161_initial_telephone_private_acceptances_update`, `private_telephone_acceptance_binding`, `private_telephone_acceptance_immutable`, `private_telephone_acceptance_retained` |
| `initial_telephone_receive_projections` | 1 | `connect_parent_v161_initial_telephone_receive_projections_insert`, `connect_parent_v161_initial_telephone_receive_projections_update`, `initial_receive_projection_immutable`, `initial_receive_projection_retained`, `initial_receive_source_binding` |
| `journal` | 3 | `connect_parent_v161_journal_update`, `journal_append_only`, `journal_fact_immutable`, `journal_fact_required` |
| `media_end_intents` | 0 | `connect_parent_v161_media_end_issuer`, `connect_parent_v161_media_end_intents_fixed` |
| `message_audiences` | 0 | `connect_parent_v161_message_audiences_insert`, `connect_parent_v161_message_audiences_update`, `queued_native_receipt` |
| `messages` | 0 | `connect_parent_v161_messages_insert`, `connect_parent_v161_messages_update`, `explicit_message_metadata`, `freeze_message_audience`, `register_message_source` |
| `native_assistant_context_updates` | 6 | `native_assistant_update_binding`, `native_assistant_update_identity`, `native_assistant_update_retained` |
| `native_assistant_initializations` | 2 | `native_assistant_initialization_binding`, `native_assistant_initialization_identity`, `native_assistant_initialization_retained` |
| `native_assistant_providers` | 13 | `native_assistant_device_binding`, `native_assistant_provider_binding`, `native_assistant_provider_immutable`, `native_assistant_provider_retained`, `native_assistant_ready_record_immutable` |
| `native_connection_flow_facts` | 0 | `connect_parent_v161_native_connection_flow_facts_insert`, `connect_parent_v161_native_connection_flow_facts_update`, `native_connection_flow_fact_immutable`, `native_connection_flow_fact_reserved` |
| `native_connection_lifetimes` | 2 | `native_lifetime_binding`, `native_lifetime_immutable`, `native_lifetime_retained`. Connection-local: connect_owner_lifetime_insert, connect_owner_lifetime_delete, connect_owner_lifetime_state. |
| `native_consultation_attempts` | 0 | `native_consultation_attempt_binding`, `native_consultation_attempt_immutable`, `native_consultation_attempt_retained`, `native_consultation_media_failure`, `native_consultation_media_observation`. Connection-local: connect_owner_movement_native_consultation_attempts. |
| `native_consultation_joins` | 0 | `connect_parent_v161_native_consultation_joins_insert`, `connect_parent_v161_native_consultation_joins_update`, `consultation_join_binding`, `consultation_join_immutable`, `consultation_join_retained` |
| `native_consultation_legs` | 1 | `native_consultation_leg_immutable`, `native_consultation_leg_retained`, `native_consultation_no_sip_candidate`. Connection-local: connect_owner_private_leg_insert, connect_owner_private_leg_delete. |
| `native_consultation_returns` | 0 | `native_return_binding`, `native_return_immutable`, `native_return_retained`. Connection-local: connect_owner_movement_native_consultation_returns. |
| `native_data_messages` | 0 | `native_data_message_binding`, `native_data_message_immutable`, `native_data_message_retained` |
| `native_data_recipients` | 0 | `connect_parent_v161_native_data_recipients_insert`, `connect_parent_v161_native_data_recipients_update`, `native_data_recipient_binding`, `native_data_recipient_immutable`, `native_data_recipient_retained` |
| `native_data_writes` | 2 | `native_data_write_binding`, `native_data_write_immutable`, `native_data_write_retained` |
| `native_dtmf_established_gateways` | 0 | `native_dtmf_established_gateway_binding`, `native_dtmf_established_gateway_immutable`, `native_dtmf_established_gateway_retained` |
| `native_dtmf_gateways` | 0 | `native_dtmf_gateway_binding`, `native_dtmf_gateway_immutable`, `native_dtmf_gateway_retained` |
| `native_dtmf_recipients` | 0 | `native_dtmf_recipient_binding`, `native_dtmf_recipient_immutable`, `native_dtmf_recipient_retained` |
| `native_dtmf_sources` | 0 | `native_dtmf_source_binding`, `native_dtmf_source_immutable`, `native_dtmf_source_retained` |
| `native_handoffs` | 4 | `native_handoff_binding`, `native_handoff_immutable`, `native_handoff_retained`. Name seal: retired_native_handoffs_create_v1 and _rename_v1. Connection-local: connect_owner_movement_native_handoffs. |
| `native_media_credential_bindings` | 5 | `native_media_credential_binding_immutable`, `native_media_credential_binding_insert`, `native_media_credential_binding_retained` |
| `native_offer_operations` | 2 | `connect_parent_v161_native_offer_operations_insert`, `connect_parent_v161_native_offer_operations_update`, `native_offer_attempt_binding`, `native_offer_binding`, `native_offer_origin_immutable`, `native_offer_retained` |
| `native_offer_rejections` | 1 | `native_offer_rejection_binding`, `native_offer_rejection_immutable`, `native_offer_rejection_retained` |
| `native_offer_runtime_admissions` | 1 | `native_offer_runtime_immutable`, `native_offer_runtime_reserved` |
| `native_private_lifetimes` | 0 | `native_private_lifetime_binding`, `native_private_lifetime_immutable`, `native_private_lifetime_retained` |
| `native_replacement_audiences` | 2 | `native_replacement_audience_binding`, `native_replacement_audience_effect`, `native_replacement_audience_immutable`, `native_replacement_audience_retained` |
| `native_replacement_candidates` | 1 | `native_candidate_claim_binding`, `native_candidate_claim_immutable`, `native_candidate_claim_retained` |
| `native_replacement_lifetimes` | 1 | `native_replacement_lifetime_binding`, `native_replacement_lifetime_immutable`, `native_replacement_lifetime_retained` |
| `native_replacement_media_steps` | 0 | `native_replacement_media_binding`, `native_replacement_media_immutable`, `native_replacement_media_retained` |
| `native_replacement_public_video_bridge` | 1 | `public_video_bridge_insert`, `public_video_bridge_retained_delete`, `public_video_bridge_retained_update`. Connection-local: connect_change_native_replacement_public_video_bridge. |
| `native_replacement_public_video_phases` | 1 | `public_video_phase_insert`, `public_video_phase_retained_delete`, `public_video_phase_retained_update`. Connection-local: connect_change_native_replacement_public_video_phases. |
| `native_replacement_public_video_reservations` | 1 | `public_video_reservation_insert`, `public_video_reservation_retained_delete`, `public_video_reservation_retained_update` |
| `native_replacement_public_video_terminals` | 1 | `public_video_terminal_insert`, `public_video_terminal_retained_delete`, `public_video_terminal_retained_update`. Connection-local: connect_change_native_replacement_public_video_terminals. |
| `native_replacement_steps` | 14 | `native_replacement_step_binding`, `native_replacement_step_immutable`, `native_replacement_step_retained` |
| `native_replacements` | 1 | `native_replacement_binding`, `native_replacement_immutable`, `native_replacement_retained`. Name seal: retired_native_replacements_create_v1 and _rename_v1. Connection-local: connect_owner_movement_native_replacements. |
| `native_stream_operations` | 4 | `connect_parent_v161_native_stream_operations_insert`, `connect_parent_v161_native_stream_operations_update`, `native_stream_attempt_binding`, `native_stream_binding`, `native_stream_origin_immutable`, `native_stream_retained` |
| `native_stream_snapshots` | 3 | `native_stream_snapshot_monotonic`, `native_stream_snapshot_reserved` |
| `native_webrtc_ice_operations` | 0 | `native_webrtc_ice_operation_binding`, `native_webrtc_ice_operation_immutable`, `native_webrtc_ice_operation_retained` |
| `native_webrtc_ice_state` | 0 | `native_webrtc_ice_generation_commit`, `native_webrtc_ice_initial_binding`, `native_webrtc_ice_state_retained` |
| `operation_connections` | 1 | `operation_connection_binding`, `operation_connection_immutable` |
| `operation_control_receipts` | 1 | `connect_parent_v161_operation_control_receipts_insert`, `connect_parent_v161_operation_control_receipts_update`, `control_receipt_binding`, `control_receipt_immutable`, `control_receipt_retained` |
| `operation_effects` | 70 | `native_offer_rejection_no_effect`, `operation_compensation_binding`, `operation_effect_immutable`, `protected_replacement_changed`, `protected_replacement_descriptor`. Name seal: retired_consult_effect_create_v1, _rename_v1 and _delete_v1. |
| `operation_endpoints` | 3 | `operation_endpoint_immutable` |
| `operation_members` | 6 | `connect_parent_v161_operation_members_insert`, `connect_parent_v161_operation_members_update`, `operation_member_binding`, `operation_member_immutable` |
| `operation_observations` | 7 | none. Connection-local: original_model_no_update, original_model_no_delete, original_model_no_replace. |
| `operations` | 73 | `connect_parent_v161_operations_identity`, `control_result_immutable`, `native_offer_record_immutable`, `native_offer_rejection_record_immutable`, `native_stream_record_immutable`, `operation_deadline_immutable`, `operation_intent_immutable`, `operation_result_immutable`, `operation_state_edges`, `protected_wire_sdp`, `signal_intent_evidence`. Name seal: retired_operations_insert_v1, _reassign_v1 and _delete_v1. Connection-local: connect_change_operation_state, connect_owner_cancel, connect_owner_original_deleted, connect_terminal_movement_guard. |
| `participants` | 0 | `connect_parent_v161_referenced`, `connect_parent_v161_owned`, `participant_epoch_monotonic`, `participant_owner_immutable`, `participant_readmission_reason` |
| `peer_signing_keys` | 4 | `peer_key_owner_immutable` |
| `private_content_sources` | 1 | `private_content_source_binding`, `private_content_source_immutable`, `private_content_source_retained` |
| `private_provider_contexts` | 10 | `private_provider_binding`, `private_provider_immutable`, `private_provider_retained` |
| `provider_dispatch` | 2 | `provider_dispatch_immutable`, `provider_dispatch_retained` |
| `provider_jobs` | 16 | `observed_provider_receipt`, `queued_provider_receipt` |
| `provider_message_endpoints` | 1 | `provider_message_endpoint_binding`, `provider_message_endpoint_immutable`, `provider_message_endpoint_retained` |
| `provider_session_voice` | 10 | `connect_parent_v161_provider_session_voice_insert`, `connect_parent_v161_provider_session_voice_update`, `provider_voice_assistant_binding`, `provider_voice_binding_immutable`, `provider_voice_create_effect_binding`, `provider_voice_direction_immutable`, `provider_voice_end_effect_binding`, `provider_voice_inbound_binding`, `provider_voice_no_second_host`, `provider_voice_quarantine_no_implicit_binding`, `provider_voice_retained`, `provider_voice_source_binding` |
| `provider_voice_ingress` | 0 | `provider_voice_ingress_account_owner`, `provider_voice_ingress_immutable`, `provider_voice_ingress_retained` |
| `provider_voice_quarantine_resolutions` | 1 | `provider_voice_resolution_binding`, `provider_voice_resolution_immutable`, `provider_voice_resolution_retained` |
| `receipt_preferences` | 0 | `connect_parent_v161_receipt_preferences_insert`, `connect_parent_v161_receipt_preferences_update` |
| `received_dtmf_recipients` | 1 | `received_dtmf_recipient_binding`, `received_dtmf_recipient_immutable`, `received_dtmf_recipient_retained` |
| `received_dtmf_sources` | 1 | `received_dtmf_source_binding`, `received_dtmf_source_immutable`, `received_dtmf_source_retained`, `received_signal_evidence` |
| `record_ready_audiences` | 0 | `connect_parent_v161_record_ready_audiences_insert`, `connect_parent_v161_record_ready_audiences_update`, `record_ready_audience_immutable`, `record_ready_audience_reserved` |
| `record_ready_facts` | 1 | `record_ready_fact_immutable`, `record_ready_fact_reserved`, `record_ready_hint`, `record_ready_source_binding`. Connection-local: connect_change_record_ready_facts. |
| `record_retention_jobs` | 3 | `retention_job_immutable`, `retention_job_retained` |
| `resource_audiences` | 3 | `connect_parent_v161_resource_audiences_insert`, `connect_parent_v161_resource_audiences_update` |
| `session_record_audiences` | 1 | `connect_parent_v161_session_record_audiences_insert`, `connect_parent_v161_session_record_audiences_update`, `session_record_audience_immutable`, `session_record_audience_retained` |
| `session_record_intents` | 2 | `freeze_record_retention`, `register_ready_record_source`, `session_record_intent_immutable`, `session_record_intent_retained` |
| `session_record_mutation_authority` | 1 | `record_mutation_authority_immutable`, `record_mutation_authority_retained` |
| `session_record_retention` | 0 | `frozen_record_retention_immutable`, `frozen_record_retention_retained` |
| `session_records` | 2 | `session_record_owner_immutable` |
| `sip_consultation_reservations` | 1 | `connect_parent_v161_sip_consultation_reservations_insert`, `connect_parent_v161_sip_consultation_reservations_update`, `sip_consultation_reservation_binding`, `sip_consultation_reservation_immutable`, `sip_consultation_reservation_retained` |
| `sip_legs` | 0 | `connect_parent_v161_sip_issuer`, `connect_parent_v161_sip_legs_identity`, `connect_parent_v161_sip_legs_fixed`, `freeze_sip_audience`, `sip_state_revision` |
| `tasks` | 0 | `freeze_task_epoch`, `task_owner_epoch_immutable` |
| `telephone_connection_lifetimes` | 2 | `telephone_connection_lifetime_binding`, `telephone_connection_lifetime_immutable`, `telephone_connection_lifetime_retained` |
| `telephone_replacement_commits` | 2 | `telephone_replacement_commit_binding`, `telephone_replacement_commit_immutable`, `telephone_replacement_commit_retained` |
| `telephone_replacement_phases` | 2 | `telephone_replacement_phase_binding`, `telephone_replacement_phase_immutable`, `telephone_replacement_phase_retained` |
| `telephone_replacement_resources` | 2 | `telephone_replacement_resources_binding`, `telephone_replacement_resources_immutable`, `telephone_replacement_resources_retained` |
| `telephone_route_publications` | 1 | `telephone_route_publication_binding`, `telephone_route_publication_immutable`, `telephone_route_publication_retained` |
| `tenant_record_readers` | 2 | `tenant_record_reader_owner_immutable`, `tenant_record_reader_retained` |
| `user_delegations` | 1 | `user_delegation_immutable`, `user_delegation_retained`. Connection-local: connect_direct_issuer_delegation. |
| `voice_calls` | 0 | `call_state_revision`, `freeze_call_audience` |

The table lists 356 stored triggers from [the writer inventory](connect-writer-inventory.json), which its checker compares with the source. The connection-local triggers and the name seals come from reading [the Session owner changes](../../crates/connect-store/src/authority_writer_boundary/session_owner_changes.rs), [the Store changes](../../crates/connect-store/src/authority_writer_boundary/store_changes.rs), [the route changes](../../crates/connect-store/src/authority_writer_boundary/route_changes.rs), [the prior slots](../../crates/connect-store/src/authority_writer_boundary/occupancy.rs), [the handoff model](../../crates/connect-store/src/transitions/handoff_model.rs) and [the name seals](../../crates/connect-store/src/operations/application/history.rs).

## The ordinary journal

`journal` keeps its writer guard until the table goes. `journal_append_only` refuses any INSERT that [the append](../../crates/connect-store/src/journal_append.rs) did not issue, and reads no row. The append checks each row itself, in the same statement.

## Schema number 163

Commit 33acba1f edited migration 162 in place, so in builds of it and of d8ce5a78 two database shapes shared the number 162. Migration 162 has its earlier text again, and migration 163 carries the trigger changes. A file that any earlier build created is refused at open. Connect is pre-alpha, so there is no upgrade path. Create the installation again.
