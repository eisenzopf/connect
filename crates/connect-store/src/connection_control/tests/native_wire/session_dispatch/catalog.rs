//! A declaration is metadata only. The original device owns one live catalog.
use super::*;
use crate::connection_control::tests::control_receipt::Attempt;
use connect_protocol::{
    native_capabilities::Advertisement,
    native_streams::{Command, Intent},
};
use std::time::Duration;

#[tokio::test]
async fn only_confirmed_current_descriptors_can_reach_another_signed_device() {
    let mut f = Fixture::new();
    let host_id = f.store.revalidate(&f.keys[0]).unwrap().identity_id;
    let mut scope = Scope::collaboration(vec!["*".into()]);
    if !scope
        .operations
        .iter()
        .any(|op| op == "capability.advertise")
    {
        scope.operations.push("capability.advertise".into());
    }
    f.keys[0] = f
        .store
        .issue(&host_id, scope, crate::now() + 600)
        .unwrap()
        .id;
    let db = open(&f);
    let _watch = f.store.start_media_authorization_watcher().unwrap();
    f.store.bind_session_writer(&db).unwrap();
    f.store.load_runtime_memberships().unwrap();
    f.store.endpoint_directory().unwrap();
    let (host, guest) = (
        f.durable_principal(&db, 0).await,
        f.durable_principal(&db, 1).await,
    );
    let (issuer, mut signed) = role_wake::activate_signed(&f, &db, host, 0).await;
    let (listener, _) = role_wake::activate_signed(&f, &db, guest, 1).await;
    let origin = issuer.origin();
    let delivery = |record: &str, body: &serde_json::Value| {
        f.store
            .try_native_capability_delivery_read(listener.origin(), origin, record, body)
    };
    let mut prior = None::<(String, serde_json::Value)>;
    for (name, descriptor) in [
        ("declare", serde_json::json!({"future":{"keep":[1,true]}})),
        ("withdraw", serde_json::json!({})),
    ] {
        let payload = serde_json::json!({"by_participant": origin.participant_id(),
            "trigger":"network-adapt","capabilities":descriptor});
        let wire = Intent {
            command: Command::Advertise,
            operation_id: name.into(),
            session_id: origin.session_id().into(),
            conversation_id: origin.conversation_id().into(),
            connection_id: origin.connection_id().into(),
            by_participant: Some(origin.participant_id().into()),
            expected_revision: Some(1),
            payload: payload.clone(),
        };
        signed.command = crate::PeerCommand::NativeStream(wire);
        let proof = f
            .store
            .admit_session_control_peer(
                &signed,
                &crate::AuthorityWait::new(Duration::from_secs(1)),
                None,
            )
            .unwrap()
            .unwrap();
        let control = f.store.prepare_session_control(&proof).unwrap();
        let mut slot = control.reserve(&f.store, &proof).unwrap();
        let issue = Attempt::begin(&db, &control).await;
        let observed =
            Advertisement::observed(origin.connection_id(), origin.generation(), 1, &payload)
                .unwrap();
        let (rolled_back, mut aborted) = issue.finish(&observed, true).await;
        let _busy = f.store.connection().unwrap();
        assert!(control
            .local_update_read(&f.store, &proof)
            .unwrap()
            .current());
        issue.dispatch(&mut slot, &control).unwrap();
        assert!(slot.publish(&control, &mut aborted, &rolled_back).is_err());
        let (row, mut confirmed) = issue.finish(&observed, false).await;
        let id = db.ids().encode(row.op);
        assert!(!f
            .store
            .native_capability_is_latest(origin, &id, &payload)
            .unwrap());
        let mut wrong = observed.clone();
        wrong.trigger = "operator-policy".into();
        assert!(control.require_advertisement(&wrong).is_err());
        let mut forged = row.clone();
        forged.outcome = Some(serde_json::to_vec(&wrong).unwrap());
        assert!(slot.publish(&control, &mut confirmed, &forged).is_err());
        assert!(delivery(&id, &payload).is_err());
        slot.publish(&control, &mut confirmed, &row).unwrap();
        assert!(slot.publish(&control, &mut confirmed, &row).is_err());
        assert!(delivery(&id, &payload).unwrap().current());
        assert!(delivery("other", &payload).is_err());
        assert!(delivery(&id, &serde_json::to_value(wrong).unwrap()).is_err());
        assert!(f
            .store
            .try_native_capability_delivery_read(origin, origin, &id, &payload)
            .is_err());
        if let Some((old, body)) = prior {
            assert!(delivery(&old, &body).is_err());
            assert!(!f
                .store
                .native_capability_is_latest(origin, &old, &body)
                .unwrap());
        }
        prior = Some((id, payload));
    }
    let (id, payload) = prior.unwrap();
    // A queued write must lose authority on retirement even if the Store's
    // command connection is unavailable for the entire interval.
    let _busy = f.store.connection().unwrap();
    let read = delivery(&id, &payload).unwrap();
    assert!(read.current());
    assert!(origin.session_descriptor_candidate(listener.origin()));
    assert!(!origin.session_descriptor_candidate(origin));
    listener.retire();
    assert!(!origin.session_descriptor_candidate(listener.origin()));
    assert!(!read.current());
    assert!(delivery(&id, &payload).is_err());
    issuer.retire();
    assert_eq!(
        origin.session_advertisement_current(&id, &payload),
        Some(false)
    );
}
