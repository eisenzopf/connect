//! Both ordinary workers take a retirement token from Policy::register.
//! A second origin must not obtain the incumbent's token even when all
//! public identifiers, the credential, negotiated plan and generation match.
use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reallocation_cannot_take_the_registered_physical_retirement_token() {
    let dir = tempfile::tempdir().unwrap();
    let world = TestStore::create(&dir.path().join("registration.sqlite"));
    let (db, proof) = signed_setup(&world).await;
    let store = world.store.clone();
    let base = crate::canonical_native::base_profile().unwrap();
    let actor = crate::authentication::canonical_principal(&proof.metadata).unwrap();
    let prepared = store.plan_session_offer(&world.key, &proof).unwrap();
    let admission = Admission::from_signed(&prepared, proof.expires_at()).unwrap();
    let Reservation::New(open) = admission.reserve(&db, store.clone()).await.unwrap().value else {
        panic!("new offer")
    };
    let _live = readiness::register_for(&open, prepared.session_tenant().unwrap());
    open.begin().wait().await.unwrap();
    let (handle, signal) = open.begun().unwrap();
    let lease = store
        .session_offer_lease(&prepared, &proof, db.claim_offer(handle, signal).unwrap())
        .unwrap();
    let origin = lease.origin();
    let read = store
        .native_media_read_with_peer(origin, None, &proof)
        .unwrap();
    let _packet_scope = store.retain_packet_observers().unwrap();
    let policy = crate::canonical_media::Policy::new(store.clone(), 8);
    let id = rvoip_core::ids::ConnectionId::from_string(origin.runtime_connection_id());
    let register = |attempt| policy.register(attempt, actor.clone(), &base, &read);
    let original = register(origin.clone()).unwrap();
    assert!(Arc::ptr_eq(&original.origin, origin));
    assert!(!original.plan.selected().is_empty());

    // A fresh allocation with a bit-identical view cannot be the Arc that
    // Transport::start will bind, even though reusing the old Arc is safe.
    let foreign = Arc::new(origin.as_ref().clone());
    assert!(!Arc::ptr_eq(origin, &foreign));
    if let Ok(unrelated) = register(foreign) {
        assert!(Arc::ptr_eq(
            &original.physical_retirement,
            &unrelated.physical_retirement
        ));
        policy.remove_physical(&id, &unrelated.physical_retirement);
        assert!(policy.entry(&id).is_err());
        panic!("unissued origin obtained the incumbent retirement token");
    }
    assert!(Arc::ptr_eq(&policy.entry(&id).unwrap(), &original));
    assert!(Arc::ptr_eq(&register(origin.clone()).unwrap(), &original));
    policy.remove_physical(&id, &original.physical_retirement);
    assert!(policy.entry(&id).is_err());
}

async fn signed_setup(
    world: &TestStore,
) -> (Arc<durable::Durable>, connect_store::PeerAuthorityGuard) {
    let store = world.store.clone();
    let db = Arc::new(durable_open::open_for_store(&store, true).unwrap());
    store.bind_session_writer(&db).unwrap();
    crate::session_runtime::durable_keys::provision(&store, &db, &world.owner)
        .await
        .unwrap();
    let (_, _, _, mut request) = planned(world, &db).await;
    let base = crate::canonical_native::base_profile().unwrap();
    let PeerCommand::NativeConnectionOffer(offer) = &mut request.command else {
        panic!()
    };
    offer.offer["capabilities"] = serde_json::to_value(base.capabilities()).unwrap();
    let proof = store
        .admit_session_offer_peer(
            &request,
            &AuthorityWait::new(std::time::Duration::from_secs(2)),
        )
        .unwrap();
    (db, proof)
}

#[cfg(feature = "test-support")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn signal_only_custody_cannot_qualify_an_incumbent_or_retained_media_leg() {
    let dir = tempfile::tempdir().unwrap();
    let world = TestStore::create(&dir.path().join("signal-only.sqlite"));
    let store = world.store.clone();
    let (db, proof) = signed_setup(&world).await;
    let base = crate::canonical_native::base_profile().unwrap();
    let actor = crate::authentication::canonical_principal(&proof.metadata).unwrap();
    let prepared = store.plan_session_offer(&world.key, &proof).unwrap();
    let admission = Admission::from_signed(&prepared, proof.expires_at()).unwrap();
    let Reservation::New(open) = admission.reserve(&db, store.clone()).await.unwrap().value else {
        panic!("new offer")
    };
    let live = readiness::register_for(&open, prepared.session_tenant().unwrap());
    open.begin().wait().await.unwrap();
    let (handle, signal) = open.begun().unwrap();
    let lease = store
        .session_offer_lease(&prepared, &proof, db.claim_offer(handle, signal).unwrap())
        .unwrap();
    let origin = lease.origin();
    let read = store
        .native_media_read_with_peer(origin, None, &proof)
        .unwrap();
    let _packet_scope = store.retain_packet_observers().unwrap();
    let policy = crate::canonical_media::Policy::new(store.clone(), 8);
    let entry = policy
        .register(origin.clone(), actor, &base, &read)
        .unwrap();
    drop(read);
    drop(proof);
    open.registered(&lease).unwrap();
    live.committing().unwrap();
    let mut observed = readiness::observation(&open);
    observed.runtime_connection_id = prepared.view().runtime_connection_id.clone();
    observed.endpoint_id = prepared.view().connection.endpoint_id.clone();
    let row = open
        .ready(store.clone(), &observed, &readiness::bindings())
        .unwrap()
        .wait()
        .await
        .unwrap()
        .value;
    lease.publish_ready(&row).unwrap();
    live.publish(row).unwrap();
    assert!(policy.connection_lifetime_current(origin, None).unwrap());
    assert!(policy.connection_custody_current(origin).unwrap());
    let admin = store.revalidate(&world.key).unwrap();
    store
        .set_credential_operations_for_test(
            &admin,
            &world.owner,
            &world.key,
            &[
                "conversation.get".into(),
                "conversation.subscribe".into(),
                "dtmf.receive".into(),
            ],
        )
        .unwrap();
    assert!(policy.connection_custody_current(origin).unwrap());
    assert_eq!(
        policy
            .connection_lifetime_current(origin, None)
            .unwrap_err()
            .code,
        "forbidden"
    );
    assert!(Arc::ptr_eq(origin, &entry.origin));
    lease.retire();
    assert!(policy.connection_custody_current(origin).is_err());
    assert!(policy.connection_lifetime_current(origin, None).is_err());
}
