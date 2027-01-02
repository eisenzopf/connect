//! The controlled target and its actual two-statement outcome job.
use super::*;

pub(super) struct Move {
    pub(super) db: Arc<d::Durable>,
    handle: d::Accepted,
    signal: d::EffectKey,
    recipient: String,
    pub(super) origin: Arc<NativeMediaOrigin>,
    pub(super) body: serde_json::Value,
}
impl Move {
    pub(super) async fn accepted(s: &mut Scene) -> Self {
        Self::accepted_from(s, None, Some(17)).await
    }

    /// A move after a completed handoff starts at that handoff's own revision.
    pub(super) async fn accepted_after_handoff(s: &mut Scene) -> Self {
        Self::accepted_from(s, None, None).await
    }

    /// A second private move carries the confirmed predecessor's topology
    /// floor even before a Session-level projection runs.
    pub(super) async fn accepted_for(
        s: &mut Scene,
        private: Option<(&str, Arc<crate::NativePrivateReplacement>)>,
    ) -> Self {
        let revision = private.is_none().then_some(17);
        Self::accepted_from(s, private, revision).await
    }

    /// `revision` is the topology revision the move starts from. None takes
    /// the one this Session has.
    async fn accepted_from(
        s: &mut Scene,
        private: Option<(&str, Arc<crate::NativePrivateReplacement>)>,
        revision: Option<u64>,
    ) -> Self {
        let store = &s.f.store;
        let parent = private.as_ref().map(|(id, _)| id.to_string());
        let actual = private.as_ref().map(|(_, grant)| {
            grant
                .receivers
                .iter()
                .map(|receiver| receiver.test_cut())
                .collect::<std::collections::BTreeMap<_, _>>()
        });
        let (journal, revision) = {
            let read = store
                .try_native_media_read(&s.source, private.as_ref().map(|_| s.retained.as_ref()))
                .unwrap();
            let session = &read.target().session;
            let revision = revision.unwrap_or(session.session.topology_revision);
            (session.conversation_k, revision)
        };
        let db = store.test_writer().unwrap();
        let original = &s.original;
        let (tenant, principal) = original.durable_keys;
        let owner = d::PrincipalKey::new(d::TenantKey::new(tenant), principal);
        let operation = original.operation.clone();
        let source = d::OperationSource {
            conversation_id: original.conversation.clone(),
            session_id: original.session.clone(),
            connection_id: Some(original.source.clone()),
            expected_revision: Some(revision),
            authority: Some(d::OperationAuthority::Replacement(
                d::ReplacementAuthority {
                    private_consultation: parent.clone(),
                    transport: Some(d::ReplacementTransport::Native),
                    actor_participant_id: original.participant.clone(),
                    actor_epoch: original.epoch,
                    initiator_identity: original.initiator.clone(),
                    retained_identity: original.retained_owner.clone(),
                    source_connection_id: original.source.clone(),
                    retained_connection_id: original.retained.clone(),
                    candidate_connection_id: None,
                    video: None,
                },
            )),
        };
        let handle = db
            .write(move |tx| {
                let d::Accept::New(handle) = tx.accept_with_source(
                    d::AcceptIntent {
                        owner,
                        command: d::Command::ConnectionReplace,
                        operation_id: operation.as_bytes(),
                        digest: &[6; 32],
                        session: None,
                        terminal_reserve: Some(5),
                        expires_at: None,
                        journal: Some(journal),
                    },
                    Some(&source),
                )?
                else {
                    panic!("replay")
                };
                Ok(handle)
            })
            .await
            .unwrap()
            .value;
        s.original.record = db.ids().encode(handle.op());
        let c = &mut s.connection;
        c.connection_id = format!("replacement_{}", s.original.record);
        let crate::PeerCommand::NativeConnectionOffer(intent) = &mut s.request.command else {
            unreachable!()
        };
        intent.connection_id.clone_from(&c.connection_id);
        intent.offer["replacement_preparation"]["operation_record_id"] = json!(s.original.record);
        // The movement ledger only permits a DeviceSignal after each
        // accepted setup ticket was independently confirmed by the writer.
        use d::movement_ledger::{Setup, Step};
        for step in [Step::Prepare, Step::Allocate, Step::Start] {
            let setup = Setup {
                step,
                target: c.connection_id.clone(),
                generation: c.generation,
                endpoint: c.endpoint_id.clone(),
                device: s.request.device.id.clone(),
                binding: (step != Step::Prepare).then_some(1),
                request: [6; 32],
            };
            let record = s.original.record.clone();
            let revision = handle.revision();
            let ticket = db
                .write(move |tx| tx.begin_setup(&record, revision, setup))
                .await
                .unwrap()
                .value;
            db.write(move |tx| tx.confirm_setup(ticket)).await.unwrap();
        }
        let (handle, signal) = db
            .write(move |tx| {
                tx.begin_effect_kept(
                    &handle,
                    d::EffectIntent {
                        provider: d::Provider::DeviceSignal,
                        provider_ref: None,
                    },
                )
            })
            .await
            .unwrap()
            .value;
        let c = &s.connection;
        let proof = s.admit();
        let session = proof.runtime_session_witness().unwrap();
        let credentials = store.runtime_target_witness(&proof).unwrap();
        let origin = store
            .runtime_successor_with_scope(
                &s.source,
                &credentials,
                &session,
                c,
                &s.original.target.as_ref().unwrap().runtime_connection_id,
                private.map(|(_, grant)| grant),
            )
            .unwrap();
        drop(proof);
        let mark = NativeActivationBoundary {
            profile: PROFILE.into(),
            operation_record_id: s.original.record.clone(),
            operation_id: s.original.operation.clone(),
            source_connection_id: s.original.source.clone(),
            target_connection_id: c.connection_id.clone(),
            target_generation: c.generation,
            stream_revision: 5,
            audience: if let Some(original_operation) = parent {
                NativeActivationAudience::PrivateConsultation { original_operation }
            } else {
                NativeActivationAudience::Public {
                    streams: vec![NativeSequenceCut {
                        stream_id: "audio".into(),
                        stream_local_id: 1,
                        stream_generation: 1,
                        physical_incarnation: "00000000000000000000000000000001".into(),
                        sequence_space: "native-outer-u32".into(),
                        public_sequence_floor: 4,
                        cursor_ordinal: 4,
                        submission_observed: false,
                    }],
                }
            },
        };
        mark.validate().unwrap();
        let mut body = json!({"activation_state":"ready","session_revision":revision+1,"connection_id":c.connection_id,
            "replaces":s.original.source,"generation":c.generation,"participant_id":c.participant_id,
            "membership_epoch":c.membership_epoch,"endpoint_id":c.endpoint_id,"device_id":s.request.device.id,
            "admitted_connection_ids":[c.connection_id],"retained_connection_ids":[s.original.retained],
            "retired_connection_ids":[s.original.source],"native_activation":mark,
            "physical_readiness":{"streams":["audio"]}});
        if let Some(capture) = origin.private_successor_capture() {
            body["private_successor"] = capture;
            body["private_receiver_revisions"] = json!(actual);
        }
        Self {
            db,
            handle,
            signal,
            recipient: s.original.owner.clone(),
            origin,
            body,
        }
    }
    /// The last step was sent and its answer was lost.
    pub(super) async fn unknown(self) {
        let Self {
            db,
            handle,
            signal,
            recipient,
            ..
        } = self;
        let id = db.ids().encode(handle.op());
        let closed = db
            .write(move |tx| {
                let closed = tx.close_operation(
                    handle.op(),
                    d::OperationState::Committing,
                    handle.revision(),
                    d::Close::Unknown,
                )?;
                tx.lose_effect_outcome(signal)?;
                journal(tx, id, recipient, &closed, "unknown")?;
                Ok(closed)
            })
            .await
            .unwrap()
            .value;
        assert_eq!(closed.state, d::OperationState::Unknown);
    }
    pub(super) async fn commit(self) -> d::SuccessorPublication {
        let Self {
            db,
            handle,
            signal,
            recipient,
            body,
            ..
        } = self;
        let id = db.ids().encode(handle.op());
        db.write(move |tx| {
            let bytes = serde_json::to_vec(&body).unwrap();
            let record = tx.finish_kept(&handle, d::Outcome::Succeeded(Some(&bytes)))?;
            tx.settle_effect(signal, d::Settlement::Confirmed, None)?;
            journal(tx, id, recipient, &record, "completed")?;
            tx.successor_publication(&handle, record)
        })
        .await
        .unwrap()
        .value
    }
}

/// The caller's own fact, written with the outcome.
fn journal(
    tx: &mut d::Tx<'_>,
    id: String,
    recipient: String,
    record: &d::OperationRecord,
    state: &str,
) -> d::Result<()> {
    let source = record.source.as_ref().unwrap();
    let scope = source.replacement().unwrap();
    tx.append_transition_journal(&[crate::RuntimeJournalEntry::operation(
        format!("rt-{id}-{}-0", record.revision),
        recipient,
        source.conversation_id.clone(),
        "operation_updated".into(),
        json!({
            "record_id":id,
            "operation_id":std::str::from_utf8(&record.operation_id).unwrap(),
            "session_id":source.session_id,
            "connection_id":scope.source_connection_id,
            "command_type":"connection.replace",
            "replacement_subjects":[scope.initiator_identity,scope.retained_identity],
            "state":state,"code":null
        })
        .to_string(),
        record.revision,
        Some((scope.actor_participant_id.clone(), scope.actor_epoch)),
    )])
    .map(drop)
}
