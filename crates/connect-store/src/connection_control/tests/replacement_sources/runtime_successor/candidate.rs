//! Real ordinary offer and signing key. Selection proves neither readiness
//! nor that the Session worker granted retirement.
use super::*;
use crate::{AuthorityWait, PeerCommand, RuntimeController};
use std::time::Duration;

#[test]
fn a_pending_offer_supplies_only_its_own_ordinary_attempt_and_bound_target() {
    let mut scope = Scope::collaboration(vec!["*".into()]);
    scope.operations.push("connection.replace".into());
    let scene = Scene::with_scope(scope);
    let store = &scene.f.store;
    let mut ordinary = scene.request.clone();
    let PeerCommand::NativeConnectionOffer(intent) = &mut ordinary.command else {
        panic!("offer")
    };
    intent.operation_id = "provisional".into();
    intent.connection_id = "explicit-candidate".into();
    intent
        .offer
        .as_object_mut()
        .unwrap()
        .remove("replacement_preparation");
    let credential = &ordinary.credentials[0];
    let proof = scene.f.admit(&ordinary);
    store
        .prepare_native_offer_with_peer(credential, &proof, Some(EndpointTransport::Quic))
        .unwrap();
    let (lease, _) = store
        .begin_native_offer_with_peer(credential, &proof)
        .unwrap()
        .unwrap();
    let origin = store
        .native_media_origin_with_peer(credential, &proof, &lease)
        .unwrap();
    assert!(store
        .runtime_candidate(&scene.source, &lease, &proof)
        .is_err());
    let candidate = store.runtime_candidate(&origin, &lease, &proof).unwrap();
    assert!(candidate.current());
    assert_eq!(candidate.origin().offer_record_id(), lease.record_id());
    assert_eq!(candidate.endpoint().id, scene.connection.endpoint_id);
    drop(proof);
    let mut pair = RuntimeController {
        source: scene.source.clone(),
        retained: scene.retained.clone(),
        candidate: Some(candidate.clone()),
        target: candidate.endpoint().clone(),
        tenant: scene.original.tenant.clone(),
        durable_keys: scene.original.durable_keys,
        initiator: scene.original.initiator.clone(),
        retained_owner: scene.original.retained_owner.clone(),
    };
    let command = TransitionCommand {
        operation_id: "explicit-move".into(),
        conversation_id: scene.f.cid.clone(),
        session_id: scene.original.session.clone(),
        connection_id: Some(scene.original.source.clone()),
        expected_revision: 3,
        intent: TransitionIntent::Replace {
            retained_connid: scene.original.retained.clone(),
            candidate_connid: Some(origin.connection_id().into()),
            endpoint_id: None,
            video: None,
        },
        payload_extensions: Default::default(),
    };
    let admit = |pair: &RuntimeController, command: &TransitionCommand| {
        let request = PeerAuthorityRequest {
            command: PeerCommand::Transition(command.clone()),
            ..ordinary.clone()
        };
        store.admit_runtime_controller_peer(
            &request,
            &AuthorityWait::new(Duration::from_secs(1)),
            pair,
        )
    };
    let count = || {
        [
            "operations",
            "native_replacements",
            "native_replacement_candidates",
            "operation_effects",
            "journal",
        ]
        .map(|table| scene.f.count(table))
    };
    let before = count();
    let held = store.connection().unwrap();
    let guard = admit(&pair, &command).unwrap();
    assert!(guard.runtime_controller_witness().unwrap().current());
    drop(guard);
    let mut forged = command.clone();
    if let TransitionIntent::Replace {
        candidate_connid, ..
    } = &mut forged.intent
    {
        *candidate_connid = Some("unrelated".into());
    }
    assert!(admit(&pair, &forged).is_err());
    pair.candidate = None;
    assert!(admit(&pair, &command).is_err());
    pair.candidate = Some(candidate.clone());
    drop(held);
    assert_eq!(count(), before);
    scene.revoke(credential);
    assert!(!candidate.current());
    assert!(admit(&pair, &command).is_err());
}
