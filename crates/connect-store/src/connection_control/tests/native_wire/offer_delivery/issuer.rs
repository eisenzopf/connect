//! The original guest grant and committed dispatch on the Store file.
use super::*;

pub(super) async fn original(
    f: &Fixture,
) -> (
    Arc<d::Durable>,
    Arc<OfferAudience>,
    Arc<d::Accepted>,
    d::EffectKey,
    crate::SessionOfferLease,
) {
    let db = writer(f);
    let guest = f.store.revalidate(&f.keys[1]).unwrap().identity_id;
    let (tenant, key) = f.store.identity_durable_keys(&guest).unwrap().keys.unwrap();
    let owner = d::PrincipalKey::new(d::TenantKey::new(tenant), key);
    f.store.load_runtime_memberships().unwrap();
    let request = f.native_request_for(1, 600, "delivery");
    dispatch(f, db, 1, owner, &request).await
}

pub(super) async fn dispatch(
    f: &Fixture,
    db: Arc<d::Durable>,
    member: usize,
    owner: d::PrincipalKey,
    request: &crate::PeerAuthorityRequest,
) -> (
    Arc<d::Durable>,
    Arc<OfferAudience>,
    Arc<d::Accepted>,
    d::EffectKey,
    crate::SessionOfferLease,
) {
    dispatch_to(f, db, member, owner, request, 4).await
}

pub(super) async fn dispatch_to(
    f: &Fixture,
    db: Arc<d::Durable>,
    member: usize,
    owner: d::PrincipalKey,
    request: &crate::PeerAuthorityRequest,
    recipients: usize,
) -> (
    Arc<d::Durable>,
    Arc<OfferAudience>,
    Arc<d::Accepted>,
    d::EffectKey,
    crate::SessionOfferLease,
) {
    let proof = f
        .store
        .admit_session_offer_peer(
            request,
            &crate::AuthorityWait::new(std::time::Duration::from_secs(1)),
        )
        .unwrap();
    let plan = f.store.plan_session_offer(&f.keys[member], &proof).unwrap();
    let audience = plan.audience().unwrap();
    assert_eq!(audience.recipients().len(), recipients);
    let wire = plan.intent();
    let digest = d::offer_audience_digest(
        &hex::decode(plan.digest().unwrap())
            .unwrap()
            .try_into()
            .unwrap(),
        plan.recipients(),
    );
    let source = d::OperationSource {
        conversation_id: wire.conversation_id.clone(),
        session_id: wire.session_id.clone(),
        connection_id: Some(wire.connection_id.clone()),
        expected_revision: wire.expected_revision,
        authority: Some(d::OperationAuthority::Offer(d::OfferAuthority {
            actor_participant_id: f.pids[member].clone(),
            actor_epoch: 1,
            initiator_identity: plan.view().session.actor.identity_id.clone(),
        })),
    };
    let journal = plan.view().session.conversation_k;
    let until = proof.expires_at() * 1000;
    let recipients = audience.journal_recipients().unwrap();
    let (view, wire, names) = (
        plan.view().clone(),
        wire.clone(),
        plan.recipients().to_vec(),
    );
    let request_digest: [u8; 32] = hex::decode(plan.digest().unwrap())
        .unwrap()
        .try_into()
        .unwrap();
    let ids = db.ids().clone();
    let unit = f.store.runtime_journal_unit().unwrap();
    let handle = db
        .write_retained(move |tx| {
            let d::Accept::New(handle) = tx.accept_device_with_source(
                d::AcceptIntent {
                    owner,
                    operation_id: wire.operation_id.as_bytes(),
                    command: d::Command::ConnectionOffer,
                    digest: &digest,
                    session: None,
                    terminal_reserve: Some(1 + names.len() as u16),
                    expires_at: Some(until),
                    journal: Some(journal),
                },
                &source,
                d::device_ledger::Scope {
                    target: Some((&view.connection.endpoint_id, &view.device_id)),
                    request_digest: &request_digest,
                    subjects: &names,
                    recipients: Some(&recipients),
                },
            )?
            else {
                panic!()
            };
            let mut body = owner_body(
                &ids,
                handle.op(),
                handle.revision(),
                &source,
                &wire.operation_id,
            );
            body["state"] = "accepted".into();
            body["offer_subjects"] = serde_json::json!(names);
            tx.append_transition_journal(&[owner_event(&source, handle.revision(), true, &body)])?;
            Ok(handle)
        })
        .await
        .unwrap()
        .value;
    let (handle, effect) = db
        .write_retained(move |tx| {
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
    drop(unit);
    let dispatch = db.claim_offer(&handle, effect).unwrap();
    let lease = f
        .store
        .session_offer_lease(&plan, &proof, dispatch)
        .unwrap();
    (db, audience, Arc::new(handle), effect, lease)
}

fn owner_body(
    ids: &d::IdCodec,
    op: d::OpKey,
    accepted: u64,
    source: &d::OperationSource,
    operation: &str,
) -> serde_json::Value {
    serde_json::json!({
        "record_id":ids.encode(op),"operation_id":operation,
        "session_id":source.session_id,"connection_id":source.connection_id,
        "command_type":"connection.offer","accepted_revision":accepted,
    })
}

fn owner_event(
    source: &d::OperationSource,
    revision: u64,
    accepted: bool,
    body: &serde_json::Value,
) -> crate::RuntimeJournalEntry {
    let actor = source.offer().unwrap();
    crate::RuntimeJournalEntry::operation(
        format!("rt-{}-{revision}-0", body["record_id"].as_str().unwrap()),
        actor.initiator_identity.clone(),
        source.conversation_id.clone(),
        if accepted {
            "operation_accepted"
        } else {
            "operation_updated"
        }
        .into(),
        body.to_string(),
        revision,
        Some((actor.actor_participant_id.clone(), actor.actor_epoch)),
    )
}

/// The owner's own event of a settled offer, as the service writes it before
/// the connection events of the same commit.
pub(super) fn settled(
    ids: &d::IdCodec,
    row: &d::OperationRecord,
    state: &str,
) -> crate::RuntimeJournalEntry {
    let source = row.source.as_deref().unwrap();
    let operation = std::str::from_utf8(&row.operation_id).unwrap();
    let mut body = owner_body(ids, row.op, row.accepted_revision, source, operation);
    body["state"] = state.into();
    owner_event(source, row.revision, false, &body)
}

pub(super) fn writer(f: &Fixture) -> Arc<d::Durable> {
    if let Some(writer) = f.store.test_writer() {
        return writer;
    }
    let config = d::Config {
        // The fixture's Session host already journals to this installation.
        installation_id: [4; 16],
        id_secret: [3; 32],
        meter: true,
        // As an installation opens it: the journal writer registers the
        // participant directory its journal triggers check.
        transition_journal: Some(
            f.store
                .session_capacity(crate::runtime_transition_journal())
                .unwrap(),
        ),
        ..Default::default()
    };
    let db = Arc::new(d::Durable::open(f.store.path(), config).unwrap());
    f.store.bind_session_writer(&db).unwrap();
    db
}

#[test]
fn installed_handoff_offer_is_target_only_and_requires_exact_muted_audio_grant() {
    let mut f = Fixture::new();
    let _writer = writer(&f);
    f.store.load_runtime_memberships().unwrap();
    let identity = f.store.revalidate(&f.keys[1]).unwrap().identity_id;
    let mut scope = Scope::collaboration(vec!["*".into()]);
    scope.operations.push("session.handoff".into());
    f.keys[1] = f
        .store
        .issue(&identity, scope, crate::now() + 600)
        .unwrap()
        .id;
    let mut signed = f.native_request_for(1, 600, "muted");
    let mut denied = f.native_request_for(2, 600, "ungranted");
    for request in [&mut signed, &mut denied] {
        let crate::PeerCommand::NativeConnectionOffer(wire) = &mut request.command else {
            panic!()
        };
        wire.offer["handoff_preparation"] =
            serde_json::json!({"profile":"connect-handoff-preparation-v1"});
    }
    f.store.endpoint_directory().unwrap();
    let _occupied = f.store.connection().unwrap();
    let admit = |request: &crate::PeerAuthorityRequest| {
        f.store.admit_session_offer_peer(
            request,
            &crate::AuthorityWait::new(std::time::Duration::from_secs(1)),
        )
    };
    assert!(admit(&denied).is_err());
    let proof = admit(&signed).unwrap();
    assert!(proof.admitted_session_offer());
    let prepared = f.store.plan_session_offer(&f.keys[1], &proof).unwrap();
    assert_eq!(prepared.audience().unwrap().recipients(), &[identity]);
    assert!(prepared.view().handoff_preparation);
    assert!(prepared.view().private_consultation.is_none());
    assert_eq!(prepared.view().endpoint_capabilities, ["audio"]);
    drop(proof);
    for tamper in ["stream", "profile", "coexist"] {
        let mut changed = signed.clone();
        let crate::PeerCommand::NativeConnectionOffer(wire) = &mut changed.command else {
            panic!()
        };
        match tamper {
            "stream" => wire.offer["streams_offered"][0]["direction"] = "recvonly".into(),
            "profile" => wire.offer["handoff_preparation"]["extra"] = true.into(),
            _ => {
                wire.offer["private_consultation"] = serde_json::json!({"profile":"connect-private-audio-v1","operation_record_id":"other"})
            }
        }
        assert!(admit(&changed).is_err(), "{tamper}");
    }
}
