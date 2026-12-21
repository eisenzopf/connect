//! The controlled target and its actual two-statement outcome job.
use super::*;

fn open(s: &Scene) -> Arc<d::Durable> {
    if let Some(writer) = s.f.store.test_writer() {
        return writer;
    }
    let writer = Arc::new(
        d::Durable::open(
            s.f.store.path(),
            d::Config {
                meter: true,
                installation_id: [8; 16],
                id_secret: [4; 32],
                owner_epoch: 1,
                transition_journal: Some(d::TransitionJournal::new(
                    crate::register_runtime_journal_writer,
                    |c, k| crate::conversation_id_in(c, k).map_err(|_| d::Error::Storage),
                    |c, rows| {
                        crate::append_runtime_journal_in(c, rows).map_err(|_| d::Error::Storage)
                    },
                    crate::RuntimeJournalEntry::bound_bytes,
                )),
                ..Default::default()
            },
        )
        .unwrap(),
    );
    s.f.store.bind_session_writer(&writer).unwrap();
    writer
}

pub(super) struct Move {
    pub(super) db: Arc<d::Durable>,
    handle: d::Accepted,
    signal: d::EffectKey,
    pub(super) origin: Arc<NativeMediaOrigin>,
    pub(super) body: serde_json::Value,
}
impl Move {
    pub(super) async fn accepted(s: &mut Scene) -> Self {
        let store = &s.f.store;
        let journal = store
            .try_native_media_read(&s.source, None)
            .unwrap()
            .target()
            .session
            .conversation_k;
        let db = open(s);
        let original = &s.original;
        let principal = original.owner.clone();
        let operation = original.operation.clone();
        let source = d::OperationSource {
            conversation_id: original.conversation.clone(),
            session_id: original.session.clone(),
            connection_id: Some(original.source.clone()),
            expected_revision: Some(17),
            authority: Some(d::OperationAuthority::Replacement(
                d::ReplacementAuthority {
                    private_consultation: None,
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
        let (handle, signal) = db
            .write(move |tx| {
                let tenant = tx.provision_tenant("tenant")?;
                tx.provision_principal(tenant, "retained")?;
                let owner = tx.provision_principal(tenant, &principal)?;
                assert_eq!((tenant.get(), owner.get()), (1, 2));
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
        s.original.record = db.ids().encode(handle.op());
        let c = &mut s.connection;
        c.connection_id = format!("replacement_{}", s.original.record);
        let crate::PeerCommand::NativeConnectionOffer(intent) = &mut s.request.command else {
            unreachable!()
        };
        intent.connection_id.clone_from(&c.connection_id);
        intent.offer["replacement_preparation"]["operation_record_id"] = json!(s.original.record);
        let c = &s.connection;
        let proof = s.admit();
        let session = proof.runtime_session_witness().unwrap();
        let credentials = store.runtime_target_witness(&proof).unwrap();
        let origin = store
            .runtime_successor_origin(&s.source, &credentials, &session, c, CORE)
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
            audience: NativeActivationAudience::Public {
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
            },
        };
        mark.validate().unwrap();
        let body = json!({"activation_state":"ready","session_revision":18,"connection_id":c.connection_id,
            "replaces":s.original.source,"generation":c.generation,"participant_id":c.participant_id,
            "membership_epoch":c.membership_epoch,"endpoint_id":c.endpoint_id,"device_id":s.request.device.id,
            "admitted_connection_ids":[c.connection_id],"retained_connection_ids":[s.original.retained],
            "retired_connection_ids":[s.original.source],"native_activation":mark});
        Self {
            db,
            handle,
            signal,
            origin,
            body,
        }
    }
    pub(super) async fn commit(self) -> d::SuccessorPublication {
        let Self {
            db,
            handle,
            signal,
            body,
            ..
        } = self;
        db.write(move |tx| {
            let bytes = serde_json::to_vec(&body).unwrap();
            let record = tx.finish_kept(&handle, d::Outcome::Succeeded(Some(&bytes)))?;
            tx.settle_effect(signal, d::Settlement::Confirmed, None)?;
            tx.successor_publication(&handle, record)
        })
        .await
        .unwrap()
        .value
    }
}
