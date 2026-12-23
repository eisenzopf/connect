//! Controlled metadata custody. Physical quarantine is qualified by server tests.
use super::*;
fn candidate(f: &Fixture, origin: &crate::NativeConsultationOrigin) -> PrepareRequest {
    let mut request = f.request(2, "private-candidate");
    request.intent.offer["private_consultation"] =
        json!({"profile":"connect-private-audio-v1","operation_record_id":origin.record_id()});
    request
}
/// Withdraw or renew the invited endpoint with the real commands. A renewed
/// verification keeps the endpoint usable but advances its revision.
fn change_endpoint(f: &Fixture, endpoint: &str, change: &str) {
    use connect_protocol::provisioning::{ProvisioningCommand, ProvisioningOutcome};
    let operation_id = format!("{change}-{endpoint}");
    let command = match change {
        "renew" => ProvisioningCommand::VerifyEndpoint {
            operation_id,
            endpoint_id: endpoint.into(),
            expected_revision: 1,
            evidence_ref: "controlled-store-fixture".into(),
        },
        "revoke" => ProvisioningCommand::RevokeEndpoint {
            operation_id,
            endpoint_id: endpoint.into(),
            expected_revision: 1,
        },
        _ => ProvisioningCommand::RevokeDevice {
            operation_id,
            device_id: "device-2".into(),
            expected_revision: 0,
        },
    };
    let done = f.store.execute_provisioning(&f.admin, command).unwrap();
    if change == "renew" {
        assert!(matches!(
            done,
            ProvisioningOutcome::Endpoint { revision: 2, .. }
        ));
    }
}
/// Move the expiry of the consulting person's own credential.
fn expire_consulter(f: &Fixture, at: i64) {
    let identity = f.store.revalidate(&f.keys[0]).unwrap().identity_id;
    f.store
        .observe_credential_for_test(&identity, &f.keys[0], None, Some(at));
}
#[test]
fn private_native_leg_registration_precedes_allocation_and_pins_the_exact_original_context() {
    let (f, _, _, origin) = consultation_reads::fixture();
    let request = candidate(&f, &origin);
    let before = (
        f.count("connections"),
        f.count("operations"),
        f.count("operation_effects"),
        f.count("journal"),
    );
    f.store
        .register_native_consultation_leg(&origin, request.intent.clone(), &request.endpoint_id)
        .unwrap();
    f.store
        .register_native_consultation_leg(&origin, request.intent.clone(), &request.endpoint_id)
        .unwrap();
    let saved = || -> (u64, String, String) {
        f.store
            .connection()
            .unwrap()
            .query_row(
                "SELECT COUNT(*),max(endpoint_id),max(offer_json)
                 FROM issued_native_consultation_legs WHERE operation_record_id=?1",
                [origin.record_id()],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .unwrap()
    };
    let registered = saved();
    assert_eq!((registered.0, &registered.1), (1, &request.endpoint_id));
    assert_eq!(
        before,
        (
            f.count("connections"),
            f.count("operations"),
            f.count("operation_effects"),
            f.count("journal")
        )
    );
    let mut changed = request.clone();
    changed.intent.offer["extra"] = json!(true);
    assert!(f
        .store
        .register_native_consultation_leg(&origin, changed.intent, &request.endpoint_id)
        .is_err());
    assert!(f
        .store
        .register_native_consultation_leg(&origin, request.intent.clone(), &f.endpoints[1])
        .is_err());
    let mut av = request.clone();
    av.intent.offer["streams_offered"][0]["kind"] = json!("video");
    assert!(f
        .store
        .register_native_consultation_leg(&origin, av.intent, &request.endpoint_id)
        .is_err());
    // No refused attempt changed the one registration.
    assert_eq!(saved(), registered);
}
#[test]
fn private_native_leg_preparation_hides_candidate_metadata_from_remote_and_unselected_members() {
    let (f, _, _, origin) = consultation_reads::fixture();
    let request = candidate(&f, &origin);
    let mut unregistered = request.clone();
    unregistered.intent.connection_id = "unregistered-private".into();
    assert!(f.apply(2, unregistered).is_err());
    f.store
        .register_native_consultation_leg(&origin, request.intent.clone(), &request.endpoint_id)
        .unwrap();
    f.apply(2, request.clone()).unwrap();
    for index in 0..4 {
        let snapshot = f
            .store
            .conversation_snapshot(&f.keys[index], &f.cid, Default::default())
            .unwrap();
        let events = f
            .store
            .conversation_events(&f.keys[index], &f.cid, Default::default())
            .unwrap();
        let raw = serde_json::to_string(&(snapshot, events)).unwrap();
        assert_eq!(
            raw.contains(&request.intent.connection_id),
            index == 0 || index == 2,
            "identity {index}"
        );
    }
    let c = f.store.connection().unwrap();
    assert!(super::super::private_consultation::observation_allowed(
        &c,
        &request.intent.connection_id,
        &[(f.pids[0].clone(), 1), (f.pids[2].clone(), 1)]
    )
    .unwrap());
    assert!(!super::super::private_consultation::observation_allowed(
        &c,
        &request.intent.connection_id,
        &[(f.pids[1].clone(), 1)]
    )
    .unwrap());
    assert!(!super::super::private_consultation::observation_allowed(
        &c,
        &request.intent.connection_id,
        &[(f.pids[2].clone(), 2)]
    )
    .unwrap());
}
#[test]
fn private_native_leg_refuses_changed_parent_authority_and_cannot_convert_an_existing_public_slot()
{
    let (f, sources, _, origin) = consultation_reads::fixture();
    let request = candidate(&f, &origin);
    let mut old = request.clone();
    old.intent.connection_id = sources[2].connection_id().into();
    assert!(f
        .store
        .register_native_consultation_leg(&origin, old.intent, &request.endpoint_id)
        .is_err());
    f.store
        .register_native_consultation_leg(&origin, request.intent.clone(), &request.endpoint_id)
        .unwrap();
    let admin = f.store.revalidate(&f.admin).unwrap();
    f.store.revoke(&admin, &f.keys[0]).unwrap();
    assert!(f.apply(2, request.clone()).is_err());
    assert!(f
        .store
        .register_native_consultation_leg(&origin, request.intent.clone(), &request.endpoint_id)
        .is_err());
    assert_eq!(f.count("connections"), 3);
}
#[test]
fn private_native_leg_fences_signed_candidate_and_physical_context_receive_views() {
    let (f, sources, _, origin) = consultation_reads::fixture();
    let request = candidate(&f, &origin);
    f.store
        .register_native_consultation_leg(&origin, request.intent.clone(), &request.endpoint_id)
        .unwrap();
    let signed = crate::PeerAuthorityRequest {
        credentials: vec![f.keys[2].clone()],
        device: crate::PeerDeviceClaim {
            id: "device-2".into(),
            kind: "desktop".into(),
            platform: "isolated-store-fixture".into(),
        },
        key_id: "native-key-2".into(),
        algorithm: "EdDSA".into(),
        command: crate::PeerCommand::NativeConnectionOffer(request.intent.clone()),
    };
    let proof = f.admit(&signed);
    f.store
        .prepare_native_offer_with_peer(
            &f.keys[2],
            &proof,
            Some(connect_protocol::provisioning::EndpointTransport::Quic),
        )
        .unwrap();
    let (lease, _) = f
        .store
        .begin_native_offer_with_peer(&f.keys[2], &proof)
        .unwrap()
        .unwrap();
    let candidate = f
        .store
        .native_media_origin_with_peer(&f.keys[2], &proof, &lease)
        .unwrap();
    let read = f.store.try_native_media_read(&candidate, None).unwrap();
    assert_eq!(
        read.target().private_consultation.as_deref(),
        Some(origin.record_id())
    );
    assert_eq!(read.target().endpoint_capabilities, vec!["audio"]);
    drop(read);
    assert!(f
        .store
        .try_native_media_read(&candidate, Some(&sources[0]))
        .is_ok());
    // The old public context of the very same logical Participant is excluded.
    assert!(f
        .store
        .try_native_media_read(&candidate, Some(&sources[2]))
        .is_err());
    assert!(f
        .store
        .try_native_media_read(&sources[2], Some(&candidate))
        .is_err());
    assert!(f
        .store
        .try_native_media_read(&sources[1], Some(&candidate))
        .is_err());
}

#[test]
fn private_native_leg_has_one_reserved_candidate_and_fences_changed_endpoint_revision() {
    let (f, _, _, origin) = consultation_reads::fixture();
    let request = candidate(&f, &origin);
    f.store
        .register_native_consultation_leg(&origin, request.intent.clone(), &request.endpoint_id)
        .unwrap();
    let mut second = request.clone();
    second.intent.connection_id = "another-private-candidate".into();
    second.intent.operation_id = "another-private-offer".into();
    assert!(f
        .store
        .register_native_consultation_leg(&origin, second.intent, &request.endpoint_id)
        .is_err());
    change_endpoint(&f, &request.endpoint_id, "renew");
    assert!(f
        .store
        .register_native_consultation_leg(&origin, request.intent.clone(), &request.endpoint_id)
        .is_err());
    assert!(f.apply(2, request).is_err());
    assert_eq!(f.count("issued_native_consultation_legs"), 1);
    assert_eq!(f.count("connections"), 3);
}
#[test]
fn private_native_leg_parent_cancellation_refuses_later_candidate_preparation_and_observation_source(
) {
    let (f, _, command, origin) = consultation_reads::fixture();
    let request = candidate(&f, &origin);
    f.store
        .register_native_consultation_leg(&origin, request.intent.clone(), &request.endpoint_id)
        .unwrap();
    f.store
        .execute_operation_action(
            &f.keys[0],
            connect_protocol::transitions::OperationAction::Cancel {
                target_operation_id: command.operation_id,
                operation_id: "cancel-registered-leg".into(),
                reason: None,
            },
        )
        .unwrap();
    assert!(f.apply(2, request.clone()).is_err());
    let c = f.store.connection().unwrap();
    assert!(
        !super::super::private_consultation::observation_source_current(
            &f.store,
            &c,
            &request.intent.connection_id
        )
        .unwrap()
    );
    drop(c);
    assert_eq!(f.count("connections"), 3);
}

#[test]
fn private_native_leg_owned_intervals_cannot_outlive_the_original_consultation_source() {
    let (f, _, _, origin) = consultation_reads::fixture();
    let request = candidate(&f, &origin);
    f.store
        .register_native_consultation_leg(&origin, request.intent.clone(), &request.endpoint_id)
        .unwrap();
    let expiry = crate::now() + 40;
    expire_consulter(&f, expiry);
    let signed = crate::PeerAuthorityRequest {
        credentials: vec![f.keys[2].clone()],
        device: crate::PeerDeviceClaim {
            id: "device-2".into(),
            kind: "desktop".into(),
            platform: "isolated-store-fixture".into(),
        },
        key_id: "native-key-2".into(),
        algorithm: "EdDSA".into(),
        command: crate::PeerCommand::NativeConnectionOffer(request.intent.clone()),
    };
    let proof = f.admit(&signed);
    assert_eq!(proof.expires_at(), expiry);
    f.store
        .prepare_native_offer_with_peer(
            &f.keys[2],
            &proof,
            Some(connect_protocol::provisioning::EndpointTransport::Quic),
        )
        .unwrap();
    let (lease, _) = f
        .store
        .begin_native_offer_with_peer(&f.keys[2], &proof)
        .unwrap()
        .unwrap();
    let candidate = f
        .store
        .native_media_origin_with_peer(&f.keys[2], &proof, &lease)
        .unwrap();
    drop(proof);
    // Credential expiry can narrow independently of the already issued native
    // origin; fresh reads must clip again rather than rely on its old deadline.
    let narrowed = crate::now() + 5;
    expire_consulter(&f, narrowed);
    let read = f.store.try_native_media_read(&candidate, None).unwrap();
    assert_eq!(read.expires_at(), narrowed);
    assert!(read.current());
}

#[test]
fn registered_native_presence_preserves_original_endpoint_device_before_allocation() {
    use super::super::private_consultation::{for_connection, observation_source_current, Purpose};
    for fault in ["renew", "revoke", "device"] {
        let (f, _, _, origin) = consultation_reads::fixture();
        let request = candidate(&f, &origin);
        f.store
            .register_native_consultation_leg(&origin, request.intent.clone(), &request.endpoint_id)
            .unwrap();
        assert!(for_connection(
            &f.store,
            &f.store.connection().unwrap(),
            &request.intent.connection_id,
            Purpose::Presence
        )
        .unwrap()
        .is_some());
        change_endpoint(&f, &request.endpoint_id, fault);
        let c = f.store.connection().unwrap();
        for purpose in [Purpose::Presence, Purpose::Media, Purpose::Signal] {
            assert!(
                for_connection(&f.store, &c, &request.intent.connection_id, purpose).is_err(),
                "fault {fault}"
            );
        }
        assert!(!observation_source_current(&f.store, &c, &request.intent.connection_id).unwrap());
    }
}
