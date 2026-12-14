//! A controller may be unable to supply descriptors at the exact commit.
//! Until a later capture, the old selection cannot activate the Session.
use super::*;
use crate::connection_control::tests::control_receipt::Attempt;
use connect_protocol::native_streams::{CodecBinding, Command, Intent, SelectionObservation};
use serde_json::json;
use std::time::Duration;

async fn select(
    f: &Fixture,
    db: &Arc<d::Durable>,
    lease: &crate::SessionOfferLease,
    signed: &mut crate::PeerAuthorityRequest,
    operation: &str,
    missing: bool,
) {
    let origin = lease.origin();
    let expected = if missing { 5 } else { 6 };
    signed.command = crate::PeerCommand::NativeStream(Intent {
        command: Command::Subscribe,
        operation_id: operation.into(),
        payload: json!({"subscriptions":[{"strm_id":"remote-audio"}]}),
        conversation_id: f.cid.clone(),
        session_id: "session".into(),
        connection_id: origin.connection_id().into(),
        by_participant: None,
        expected_revision: Some(expected),
    });
    let proof = f
        .store
        .admit_session_control_peer(
            signed,
            &crate::AuthorityWait::new(Duration::from_secs(1)),
            None,
        )
        .unwrap()
        .unwrap();
    let plan = f.store.prepare_session_control(&proof).unwrap();
    let mut slot = plan.reserve(&f.store, &proof).unwrap();
    let issued = Attempt::begin(db, &plan).await;
    issued.dispatch(&mut slot, &plan).unwrap();
    let observed = SelectionObservation {
        command_type: Command::Subscribe,
        connection_id: origin.connection_id().into(),
        connection_generation: origin.generation(),
        expected_revision: expected,
        stream_revision: 6,
        resources_changed: missing,
        stream_bindings: (!missing).then(|| {
            vec![CodecBinding {
                stream_id: "audio".into(),
                medium: "audio".into(),
                direction: "sendrecv".into(),
                codec: json!({"name":"pcma","params":{"payload_type":8}}),
                stream_local_id: 8,
                stream_generation: 2,
                connection_generation: origin.generation(),
            }]
        }),
    };
    let (row, mut receipt) = issued.finish(&observed, false).await;
    slot.publish(&plan, &mut receipt, &row).unwrap();
}

#[tokio::test]
async fn fresh_selection_wakes_an_activation_missing_its_captured_ports() {
    let mut f = Fixture::new();
    let actor = f.store.revalidate(&f.keys[0]).unwrap().identity_id;
    let mut scope = Scope::collaboration(vec!["*".into()]);
    if !scope.operations.iter().any(|op| op == "stream.subscribe") {
        scope.operations.push("stream.subscribe".into());
    }
    f.keys[0] = f.store.issue(&actor, scope, crate::now() + 600).unwrap().id;
    let _watcher = f.store.start_media_authorization_watcher().unwrap();
    let (db, mut signed) = roster(&f).await;
    f.store.endpoint_directory().unwrap();
    let mut leases = Vec::new();
    for (i, (owner, request)) in signed.iter_mut().enumerate() {
        let (_, audience, handle, effect, lease) =
            issuer::dispatch(&f, db.clone(), i, *owner, request).await;
        collision::confirm(&f, &db, audience, handle, effect, &lease).await;
        flow(&f, &lease).unwrap();
        if i == 0 {
            select(&f, &db, &lease, request, "capture-missing", true).await;
            assert!(f
                .store
                .observed_session_offers(&f.cid, "session", None)
                .unwrap()
                .is_empty());
        }
        leases.push(lease);
    }
    f.store.reconnect_turn("session").unwrap();
    assert_eq!(f.count("session_started_facts"), 0);
    assert_eq!(f.count("session_participant_facts"), 4);
    let changes = Arc::new(Changes::default());
    f.store
        .register_store_changes(&(changes.clone() as Arc<dyn crate::StoreChangeSignal>))
        .unwrap();
    select(
        &f,
        &db,
        &leases[0],
        &mut signed[0].1,
        "capture-confirmed",
        false,
    )
    .await;
    assert_eq!(changes.0.load(Ordering::Relaxed), 1);
    select(
        &f,
        &db,
        &leases[0],
        &mut signed[0].1,
        "capture-refreshed",
        false,
    )
    .await;
    assert_eq!(changes.0.load(Ordering::Relaxed), 1);
    f.store.reconnect_turn("session").unwrap();
    f.store.reconnect_turn("session").unwrap();
    let start = f
        .store
        .session_started_template(&f.cid, "session")
        .unwrap()
        .0;
    let list = start.negotiated_capabilities["connections"]
        .as_array()
        .unwrap();
    let host = list
        .iter()
        .find(|c| c["connid"] == leases[0].origin().connection_id())
        .unwrap();
    assert_eq!(host["capabilities"]["audio_codecs"][0]["name"], "g.711-a");
    assert_eq!(f.count("session_started_facts"), 1);
    assert_eq!(f.count("session_participant_facts"), 4);
    assert_eq!(f.count("connections"), 0);
    drop(leases);
    Arc::try_unwrap(db).ok().unwrap().close();
}
