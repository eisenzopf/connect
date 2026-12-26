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
    let until = proof.expires_at() * 1000;
    let (handle, effect) = accept(f, &db, owner, &plan, until).await.unwrap();
    let dispatch = db.claim_offer(&handle, effect).unwrap();
    let lease = f
        .store
        .session_offer_lease(&plan, &proof, dispatch)
        .unwrap();
    (db, audience, Arc::new(handle), effect, lease)
}

/// Accept a planned offer on the device ledger and start its device effect.
pub(in super::super) async fn accept(
    f: &Fixture,
    db: &d::Durable,
    owner: d::PrincipalKey,
    plan: &crate::PreparedOffer,
    until: i64,
) -> d::Result<(d::Accepted, d::EffectKey)> {
    let audience = plan.audience().unwrap();
    let addresses = audience.journal_recipients().unwrap();
    let names = plan.recipients().to_vec();
    let endpoint = plan.view().connection.endpoint_id.clone();
    let device = plan.view().device_id.clone();
    let wire = plan.intent();
    let mut request_digest = [0; 32];
    hex::decode_to_slice(plan.digest().unwrap(), &mut request_digest).unwrap();
    let digest = d::offer_audience_digest(&request_digest, &names);
    let source = d::OperationSource {
        conversation_id: wire.conversation_id.clone(),
        session_id: wire.session_id.clone(),
        connection_id: Some(wire.connection_id.clone()),
        expected_revision: wire.expected_revision,
        authority: Some(d::OperationAuthority::Offer(d::OfferAuthority {
            actor_participant_id: plan.view().session.actor.participant_id.clone(),
            actor_epoch: plan.view().session.actor.membership_epoch,
            initiator_identity: plan.view().session.actor.identity_id.clone(),
        })),
    };
    let operation = wire.operation_id.clone();
    let journal = plan.view().session.conversation_k;
    let ids = db.ids().clone();
    let unit = f.store.runtime_journal_unit().unwrap();
    // The admission and the caller's accepted event are one transaction. The
    // device effect starts in the next, as in the installed offer journal.
    let accepted = db
        .write_retained(move |tx| {
            let accepted = tx.accept_device_with_source(
                d::AcceptIntent {
                    owner,
                    operation_id: operation.as_bytes(),
                    command: d::Command::ConnectionOffer,
                    digest: &digest,
                    session: None,
                    terminal_reserve: Some(1 + names.len() as u16),
                    expires_at: Some(until),
                    journal: Some(journal),
                },
                &source,
                d::device_ledger::Scope {
                    target: Some((&endpoint, &device)),
                    request_digest: &request_digest,
                    subjects: &names,
                    recipients: Some(&addresses),
                },
            )?;
            let d::Accept::New(handle) = accepted else {
                panic!("duplicate test offer")
            };
            let mut body = operation_body(&ids, handle.op(), &operation, &source, "accepted");
            body["offer_subjects"] = serde_json::json!(names);
            tx.append_transition_journal(&[operation_event(&source, handle.revision(), &body)])?;
            Ok(handle)
        })
        .await?
        .value;
    drop(unit);
    let begun = db
        .write_retained(move |tx| {
            tx.begin_effect_kept(
                &accepted,
                d::EffectIntent {
                    provider: d::Provider::DeviceSignal,
                    provider_ref: None,
                },
            )
        })
        .await?;
    Ok(begun.value)
}

fn operation_body(
    ids: &d::IdCodec,
    op: d::OpKey,
    operation: &str,
    source: &d::OperationSource,
    state: &str,
) -> serde_json::Value {
    serde_json::json!({
        "record_id":ids.encode(op),"operation_id":operation,
        "session_id":source.session_id,"connection_id":source.connection_id,
        "command_type":"connection.offer","accepted_revision":1,"state":state,
    })
}

fn operation_event(
    source: &d::OperationSource,
    revision: u64,
    body: &serde_json::Value,
) -> RuntimeJournalEntry {
    let actor = source.offer().unwrap();
    let kind = if revision == 1 {
        "operation_accepted"
    } else {
        "operation_updated"
    };
    RuntimeJournalEntry::operation(
        format!("rt-{}-{revision}-0", body["record_id"].as_str().unwrap()),
        actor.initiator_identity.clone(),
        source.conversation_id.clone(),
        kind.into(),
        body.to_string(),
        revision,
        Some((actor.actor_participant_id.clone(), actor.actor_epoch)),
    )
}

/// The terminal of a registered offer: its row, its device registration, the
/// caller's event and one connection event for each original recipient.
pub(in super::super) fn settle(
    tx: &mut d::Tx<'_>,
    ids: &d::IdCodec,
    audience: &OfferAudience,
    handle: &d::Accepted,
    effect: d::EffectKey,
    outcome: Option<&[u8]>,
) -> d::Result<d::OperationRecord> {
    let (outcome, settlement, state) = match outcome {
        Some(body) => (
            d::Outcome::Succeeded(Some(body)),
            d::Settlement::Confirmed,
            "completed",
        ),
        None => (
            d::Outcome::Cancelled(None),
            d::Settlement::Failed,
            "cancelled",
        ),
    };
    let row = tx.finish_kept(handle, outcome)?;
    tx.settle_effect(effect, settlement, None)?;
    tx.record_device_registration(&row, 1)?;
    let source = row.source.as_deref().unwrap();
    let operation = std::str::from_utf8(&row.operation_id).unwrap();
    let body = operation_body(ids, row.op, operation, source, state);
    let mut entries = vec![operation_event(source, row.revision, &body)];
    entries.extend(audience.connection_events(ids, &row, None).unwrap());
    tx.append_transition_journal(&entries)?;
    Ok(row)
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
