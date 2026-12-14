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
    let identity = guest.clone();
    let owner = db
        .write(move |tx| {
            let tenant = tx.provision_tenant("tnt_default")?;
            tx.provision_principal(tenant, &identity)
        })
        .await
        .unwrap()
        .value;
    f.store
        .record_identity_durable_keys(&guest, owner.tenant().get(), owner.get())
        .unwrap();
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
    let operation = wire.operation_id.clone();
    let journal = plan.view().session.conversation_k;
    let until = proof.expires_at() * 1000;
    let (handle, effect) = db
        .write(move |tx| {
            let d::Accept::New(handle) = tx.accept_with_source(
                d::AcceptIntent {
                    owner,
                    operation_id: operation.as_bytes(),
                    command: d::Command::ConnectionOffer,
                    digest: &digest,
                    session: None,
                    terminal_reserve: Some(5),
                    expires_at: Some(until),
                    journal: Some(journal),
                },
                Some(&source),
            )?
            else {
                panic!()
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
    let dispatch = db.claim_offer(&handle, effect).unwrap();
    let lease = f
        .store
        .session_offer_lease(&plan, &proof, dispatch)
        .unwrap();
    (db, audience, Arc::new(handle), effect, lease)
}

pub(super) fn writer(f: &Fixture) -> Arc<d::Durable> {
    let config = d::Config {
        installation_id: [9; 16],
        id_secret: [8; 32],
        meter: true,
        transition_journal: Some(d::TransitionJournal::new(
            crate::register_runtime_journal_writer,
            |c, k| crate::conversation_id_in(c, k).map_err(|_| d::Error::Storage),
            |c, entries| {
                crate::append_runtime_journal_in(c, entries).map_err(|_| d::Error::Storage)
            },
            RuntimeJournalEntry::bound_bytes,
        )),
        ..Default::default()
    };
    let db = Arc::new(d::Durable::open(f.store.path(), config).unwrap());
    f.store.bind_session_writer(&db).unwrap();
    db
}
