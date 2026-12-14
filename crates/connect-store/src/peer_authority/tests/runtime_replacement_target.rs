use super::*;
use connect_protocol::connection_control::OfferIntent;
use serde_json::json;

fn configured() -> (Fixture, RuntimeReplacement, PeerAuthorityRequest, String) {
    let (f, mut original) = setup();
    let endpoint: String = f
        .store
        .connection()
        .unwrap()
        .query_row(
            "SELECT id FROM endpoints WHERE device_id='device'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let controller = f
        .store
        .issue(&f.identity, Scope::operator(), crate::now() + 300)
        .unwrap()
        .id;
    original.target = Some(RuntimeTarget {
        endpoint: endpoint.clone(),
        endpoint_revision: 1,
        device: "device".into(),
        route_owner: f.identity.clone(),
        generation: None,
        transport: EndpointTransport::Quic,
        controller: controller.clone(),
        expires_at: crate::now() + 40,
    });
    let mut request = f.request.clone();
    request.command = PeerCommand::NativeConnectionOffer(OfferIntent {
        operation_id: "move".into(),
        conversation_id: original.conversation.clone(),
        session_id: original.session.clone(),
        connection_id: "replacement_original".into(),
        by_participant: Some(original.participant.clone()),
        expected_revision: Some(0),
        offer: json!({"substrate":"quic","replacement_preparation":{
            "profile":"connect-replacement-preparation-v1","operation_record_id":"original"}}),
    });
    let admit = |request: &PeerAuthorityRequest, original: &RuntimeReplacement| {
        f.store.admit_runtime_peer(request, &wait(), original)
    };
    assert!(admit(&request, &original).is_err());
    f.store
        .execute_provisioning(
            &f.admin,
            ProvisioningCommand::VerifyEndpoint {
                operation_id: "verify".into(),
                endpoint_id: endpoint,
                expected_revision: 0,
                evidence_ref: "fixture".into(),
            },
        )
        .unwrap();
    // The current endpoint by name alone cannot replace an admitted generation.
    assert!(admit(&request, &original).is_err());
    let directory = f.store.endpoint_directory().unwrap();
    let target = original.target.as_mut().unwrap();
    target.generation = Some(directory.verified(&target.endpoint).unwrap());
    (f, original, request, controller)
}

#[test]
fn target_requires_the_signed_device_bound_endpoint_current_controller_and_original_record() {
    let (f, mut original, request, controller) = configured();
    let admit = |request: &PeerAuthorityRequest, original: &RuntimeReplacement| {
        f.store.admit_runtime_peer(request, &wait(), original)
    };
    let held = f.store.connection().unwrap();
    let guard = admit(&request, &original).unwrap();
    assert_eq!(guard.replacement_record(), Some("original"));
    assert_eq!(
        guard.native_member(),
        Some((original.participant.as_str(), original.epoch))
    );
    assert!(guard.expires_at() <= original.target.as_ref().unwrap().expires_at);
    assert_eq!(guard.key_id(), "key");
    let witness = f.store.runtime_target_witness(&guard).unwrap();
    assert!(witness.current());
    drop(guard);
    drop(held);
    for profile in [
        "connect-replacement-media-v1",
        "connect-replacement-ready-v1",
    ] {
        let mut phase = request.clone();
        let PeerCommand::NativeConnectionOffer(intent) = &mut phase.command else {
            unreachable!()
        };
        let marker = &mut intent.offer["replacement_preparation"];
        marker["profile"] = json!(profile);
        if profile == "connect-replacement-ready-v1" {
            marker["readiness"] = json!({"nonce":"n","source_generation":1,"target_generation":2,
                "stream_revision":2,"audio":{"stream_id":"a","decoded_samples":960}});
        }
        assert!(admit(&phase, &original).unwrap().current());
    }
    for n in 0..11 {
        let mut forged = request.clone();
        let PeerCommand::NativeConnectionOffer(intent) = &mut forged.command else {
            unreachable!()
        };
        let marker = &mut intent.offer["replacement_preparation"];
        match n {
            0 => forged.device.id = "new".into(),
            1 => forged.key_id = "rotated".into(),
            2 => forged.credentials = vec![controller.clone()],
            3 => intent.operation_id = "other".into(),
            4 => intent.connection_id = "other".into(),
            5 => intent.by_participant = Some("other".into()),
            6 => intent.expected_revision = Some(1),
            7 => marker["operation_record_id"] = json!("other"),
            8 => marker["profile"] = json!("unknown"),
            9 => intent.offer["handoff_preparation"] = json!({}),
            _ => intent.offer["substrate"] = json!("webtransport"),
        }
        assert!(admit(&forged, &original).is_err(), "forged case {n}");
    }
    original.target.as_mut().unwrap().route_owner = original.retained_owner.clone();
    assert!(admit(&request, &original).is_err());
    original.target.as_mut().unwrap().route_owner = f.identity.clone();
    original.target.as_mut().unwrap().endpoint_revision += 1;
    assert!(admit(&request, &original).is_err());
    original.target.as_mut().unwrap().endpoint_revision -= 1;
    assert!(admit(&request, &original).unwrap().current());
    assert!(witness.current());
    f.store
        .revoke(&f.store.revalidate(&f.admin).unwrap(), &controller)
        .unwrap();
    assert!(admit(&request, &original).is_err());
    assert!(!witness.current());
    assert_no_legacy(&f);
}

#[test]
fn target_witness_drops_all_guards_and_only_tracks_the_required_keys() {
    for fault in ["key", "device", "target", "expiry"] {
        let (f, original, request, _) = configured();
        let foreign = Fixture::new(600);
        let mut guard = f
            .store
            .admit_runtime_peer(&request, &wait(), &original)
            .unwrap();
        if fault == "expiry" {
            guard.limit_expiry(crate::now() + 2).unwrap();
        }
        let deadline = guard.expires_at();
        let witness = f.store.runtime_target_witness(&guard).unwrap();
        let clone = witness.clone();
        assert!(witness.current());
        assert!(foreign.store.runtime_target_witness(&guard).is_err());
        drop(guard);
        let admin = f.store.revalidate(&f.admin).unwrap();
        let unrelated = f
            .store
            .issue(&f.identity, Scope::operator(), crate::now() + 300)
            .unwrap()
            .id;
        f.store.revoke(&admin, &unrelated).unwrap();
        assert!(witness.current());
        match fault {
            "key" => {
                f.store
                    .execute_provisioning(
                        &f.admin,
                        ProvisioningCommand::RevokeSigningKey {
                            operation_id: "retire-key".into(),
                            key_id: "key".into(),
                            expected_revision: 0,
                        },
                    )
                    .unwrap();
            }
            "device" => {
                f.store
                    .execute_provisioning(
                        &f.admin,
                        ProvisioningCommand::RevokeDevice {
                            operation_id: "retire-device".into(),
                            device_id: "device".into(),
                            expected_revision: 0,
                        },
                    )
                    .unwrap();
            }
            "target" => f.store.revoke(&admin, &f.user).unwrap(),
            _ => {
                while crate::now() < deadline {
                    std::thread::sleep(Duration::from_millis(10));
                }
            }
        }
        assert!(!witness.current() && !clone.current(), "{fault}");
    }
}

#[test]
fn controller_generation_cannot_revive_after_permission_loss_or_owner_retirement() {
    let (f, _) = setup();
    let actor = f.store.revalidate(&f.user).unwrap();
    let until = actor.expires_at;
    let pin = || f.store.observe_runtime_controller(&actor, until, &wait());
    let (_, first) = pin().unwrap();
    assert!(first.current());
    assert!(f
        .store
        .observe_runtime_controller(&actor, crate::now(), &wait())
        .is_err());
    let admin = f.store.revalidate(&f.admin).unwrap();
    f.store
        .set_credential_operations_for_test(&admin, &f.identity, &f.user, &["operation.get".into()])
        .unwrap();
    assert!(!first.current());
    assert!(pin().is_err());
    f.store
        .set_credential_operations_for_test(&admin, &f.identity, &f.user, &actor.scope.operations)
        .unwrap();
    let (_, second) = pin().unwrap();
    assert!(!first.current() && second.current());
    drop(first);
    f.store.require_runtime_owner().unwrap().retire();
    assert!(!second.current());
}
