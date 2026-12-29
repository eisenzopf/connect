//! Telephone policy and phase custody; no SIP/PSTN network or media claim.
mod roles;
mod runtime;
use super::*;
use crate::{
    NativeReplacementOrigin, NativeReplacementPreparationLease, TelephoneReplacementPolicy,
};

fn policy() -> TelephoneReplacementPolicy {
    TelephoneReplacementPolicy {
        route_reference: "config_sip_outbound".into(),
        sip_authority: "carrier.example:5060".into(),
        confirmation_digits: "42#".into(),
        timeout_seconds: 30,
    }
}
/// The first member's verified telephone, and the route administrator who
/// provisioned it. This admits no movement.
fn destination(f: &Fixture) -> (String, String) {
    destination_of(f, 0)
}
/// A phone of the given member, reached over somebody else's route.
fn destination_of(f: &Fixture, member: usize) -> (String, String) {
    let identity = f.store.revalidate(&f.keys[member]).unwrap().identity_id;
    let ProvisioningOutcome::Identity {
        identity_id: route_owner,
        ..
    } = f
        .store
        .execute_provisioning(
            &f.admin,
            ProvisioningCommand::Identity {
                operation_id: "create-callback-route-owner".into(),
                alias: "callback-route-owner".into(),
                kind: IdentityKind::System,
                display_name: None,
            },
        )
        .unwrap()
    else {
        panic!()
    };
    let route_admin = f
        .store
        .issue(&route_owner, Scope::operator(), crate::now() + 600)
        .unwrap()
        .id;
    let ProvisioningOutcome::Endpoint { endpoint_id, .. } = f
        .store
        .execute_provisioning(
            &route_admin,
            ProvisioningCommand::Endpoint {
                operation_id: "provision-callback".into(),
                identity_id: identity,
                device: DeviceSpec {
                    id: "telephone-device".into(),
                    kind: "telephone".into(),
                    platform: "isolated-policy-fixture".into(),
                },
                transport: EndpointTransport::Telephone,
                address: "+14155550123".into(),
                capabilities: vec!["audio".into()],
                secret_ref: Some("config_sip_outbound".into()),
            },
        )
        .unwrap()
    else {
        panic!()
    };
    f.store
        .execute_provisioning(
            &route_admin,
            ProvisioningCommand::VerifyEndpoint {
                operation_id: "verify-callback".into(),
                endpoint_id: endpoint_id.clone(),
                expected_revision: 0,
                evidence_ref: "isolated-policy".into(),
            },
        )
        .unwrap();
    (endpoint_id, route_admin)
}
fn setup_runtime(
    dial: bool,
) -> (
    Fixture,
    NativeReplacementOrigin,
    Vec<std::sync::Arc<crate::NativeMediaOrigin>>,
    String,
    String,
) {
    setup_policy(dial, true)
}
fn setup_policy(
    dial: bool,
    lifecycle_permissions: bool,
) -> (
    Fixture,
    NativeReplacementOrigin,
    Vec<std::sync::Arc<crate::NativeMediaOrigin>>,
    String,
    String,
) {
    // This Store fixture establishes a standalone route first. Signal fixtures
    // mount the writer after publication. Mounting it here starts the recovery
    // fence and correctly refuses standalone replacement admission.
    let (f, _, _, mut command, sources) = fixture_with_sources();
    let (endpoint_id, route_admin) = destination(&f);
    command.intent = TransitionIntent::Replace {
        endpoint_id: Some(endpoint_id.clone()),
        candidate_connid: None,
        retained_connid: sources[1].connection_id().into(),
        video: None,
    };
    command.payload_extensions.insert(
        "destination".into(),
        json!("sip:+19999999999@attacker.invalid"),
    );
    command
        .payload_extensions
        .insert("confirmation_digits".into(), json!("1"));
    let mut scope = Scope::collaboration(vec!["*".into()]);
    scope.operations.push("connection.replace".into());
    if lifecycle_permissions {
        scope
            .operations
            .extend(["operation.cancel".into(), "operation.execute".into()]);
    }
    if !dial {
        scope.operations.retain(|op| op != "sip_dial");
    }
    let identity = f.store.revalidate(&f.keys[0]).unwrap().identity_id;
    let key = f
        .store
        .issue(&identity, scope, crate::now() + 600)
        .unwrap()
        .id;
    f.store
        .admit_transition_command(&key, command.clone())
        .unwrap();
    let origin = f.store.native_replacement_origin(&key, command).unwrap();
    (f, origin, sources, endpoint_id, route_admin)
}
fn prepare(
    f: &Fixture,
    origin: &NativeReplacementOrigin,
    sources: &[std::sync::Arc<crate::NativeMediaOrigin>],
    policy: &TelephoneReplacementPolicy,
) -> Result<Option<NativeReplacementPreparationLease>> {
    let read = f.store.try_native_replacement_preparation_read(
        origin,
        &crate::NativeReplacementSourceOrigin::Native(sources[0].clone()),
        &sources[1],
    )?;
    f.store
        .prepare_native_replacement(read, policy.request("telephone-next".into(), 1))
}
#[test]
fn telephone_replacement_policy_rejects_ambiguous_routing_and_confirmation() {
    for authority in [
        "",
        "user@carrier.example",
        "carrier.example;lr",
        "carrier.example?x=1",
        "carrier.example/path",
        "carrier.example\r\nInjected:x",
        "carrier.example:0",
        "carrier.example:65536",
        "carrier.example:+5060",
        "carrier.example:",
        "carrier.example:5060:5061",
        "-carrier.example",
        "carrier..example",
        "Carrier.example",
    ] {
        let mut p = policy();
        p.sip_authority = authority.into();
        assert!(p.validate().is_err(), "{authority:?}");
    }
    for authority in [
        "carrier.example",
        "localhost:5060",
        "127.0.0.1:5060",
        "[::1]:5060",
    ] {
        let mut p = policy();
        p.sip_authority = authority.into();
        p.validate().unwrap();
    }
    for digits in ["", "x", "12345678901234567", "42\n"] {
        let mut p = policy();
        p.confirmation_digits = digits.into();
        assert!(p.validate().is_err());
    }
    for seconds in [0, 61, u32::MAX] {
        let mut p = policy();
        p.timeout_seconds = seconds;
        assert!(p.validate().is_err());
    }
    assert_eq!(
        format!("{:?}", policy()),
        "TelephoneReplacementPolicy(redacted)"
    );
}
