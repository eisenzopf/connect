//! Compare initial signed offers with the independent Binding path. Both
//! orders must work with an already loaded key row.
use super::*;
use connect_protocol::provisioning::ProvisioningCommand;

fn check(f: &Fixture, request: &PeerAuthorityRequest, expected: Option<&str>) {
    for binding in [false, true, false] {
        let mut request = request.clone();
        if binding {
            request.command = crate::PeerCommand::Binding;
        }
        let wait = AuthorityWait::new(Duration::from_secs(3));
        let result = f.store.admit_session_offer_peer(&request, &wait);
        match expected {
            Some(code) => assert_eq!(result.err().unwrap().code, code, "binding={binding}"),
            None => {
                let proof = result.unwrap();
                assert!(proof.current());
                assert_eq!(proof.key_id(), request.key_id);
                assert_eq!(proof.native_member().is_some(), !binding);
                assert_eq!(proof.admitted_session_offer(), !binding);
            }
        }
    }
}

#[test]
fn session_offer_routing_is_bound_to_the_admission_not_the_offer_fields() {
    let f = Fixture::new();
    let request = f.native_request_for(1, 600, "dispatch");
    let admit = || {
        f.store
            .admit_session_offer_peer(&request, &AuthorityWait::new(Duration::from_secs(3)))
            .unwrap()
    };
    let initial = admit();
    // The installed Session owner issues every ordinary offer from the start.
    assert!(initial.admitted_session_offer());
    drop(initial);
    let writer = open(&f);
    f.store.bind_session_writer(&writer).unwrap();
    f.store.load_runtime_memberships().unwrap();
    assert!(admit().admitted_session_offer());
    assert!(!f.admit(&request).admitted_session_offer());
}

#[test]
fn exact_device_and_signing_tuple_are_checked_even_after_a_valid_grant() {
    let f = Fixture::new();
    let writer = open(&f);
    f.store.bind_session_writer(&writer).unwrap();
    f.store.load_runtime_memberships().unwrap();
    let good = f.native_request_for(1, 600, "signed");
    let foreign = f.native_request_for(2, 600, "other");
    let actor = f.store.revalidate(&f.keys[1]).unwrap().identity_id;
    let unbound = f
        .store
        .issue(&actor, crate::Scope::operator(), crate::now() + 600)
        .unwrap();
    check(&f, &good, None);
    for defect in [
        "kind",
        "platform",
        "device",
        "key",
        "algorithm",
        "credential",
        "second",
    ] {
        let mut bad = good.clone();
        match defect {
            "kind" => bad.device.kind.push_str("-changed"),
            "platform" => bad.device.platform.push_str("-changed"),
            "device" => bad.device = foreign.device.clone(),
            "key" => bad.key_id = foreign.key_id.clone(),
            "algorithm" => bad.algorithm = "ES256".into(),
            "credential" => bad.credentials[0] = unbound.id.clone(),
            "second" => bad.credentials.push(f.keys[2].clone()),
            _ => unreachable!(),
        }
        check(&f, &bad, Some("forbidden"));
        check(&f, &good, None);
    }
}

#[test]
fn revocation_fences_the_joined_device_and_key_with_the_same_warmed_credential() {
    for kind in ["key", "device", "credential", "identity"] {
        let f = Fixture::new();
        let writer = open(&f);
        f.store.bind_session_writer(&writer).unwrap();
        f.store.load_runtime_memberships().unwrap();
        let request = f.native_request_for(1, 600, "signed");
        let actor = f.store.revalidate(&f.keys[1]).unwrap().identity_id;
        let operation_id = "revoke-signer".into();
        let command = match kind {
            "key" => ProvisioningCommand::RevokeSigningKey {
                operation_id,
                key_id: request.key_id.clone(),
                expected_revision: 0,
            },
            "device" => ProvisioningCommand::RevokeDevice {
                operation_id,
                device_id: request.device.id.clone(),
                expected_revision: 0,
            },
            "credential" => ProvisioningCommand::RevokeCredential {
                operation_id,
                credential_id: f.keys[1].clone(),
            },
            _ => ProvisioningCommand::RevokeIdentity {
                operation_id,
                identity_id: actor,
                expected_revision: 0,
            },
        };
        check(&f, &request, None);
        f.store.execute_provisioning(&f.admin, command).unwrap();
        let expected = if matches!(kind, "credential" | "identity") {
            "unauthorized"
        } else {
            "forbidden"
        };
        check(&f, &request, Some(expected));
    }
}
