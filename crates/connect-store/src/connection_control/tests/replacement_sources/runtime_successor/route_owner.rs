//! Who provisioned a person's own device has no part in moving to it. Only a
//! route through another account, such as a telephone, needs that account.
use super::*;
use crate::{
    AuthorityMode, AuthorityScope, AuthorityWait, PeerAuthorityGuard, PeerCommand,
    RuntimeController,
};
use connect_protocol::provisioning::IdentityKind;
use std::time::Duration;

struct Operator {
    identity: String,
    credential: String,
}

impl Operator {
    fn new(f: &Fixture) -> Self {
        let ProvisioningOutcome::Identity { identity_id, .. } = f
            .store
            .execute_provisioning(
                &f.admin,
                ProvisioningCommand::Identity {
                    operation_id: "create-device-operator".into(),
                    alias: "device-operator".into(),
                    kind: IdentityKind::System,
                    display_name: None,
                },
            )
            .unwrap()
        else {
            panic!("identity outcome")
        };
        let credential = f
            .store
            .issue(&identity_id, Scope::operator(), crate::now() + 600)
            .unwrap()
            .id;
        Self {
            identity: identity_id,
            credential,
        }
    }

    /// A verified endpoint of the first member, provisioned by this operator.
    fn endpoint(&self, f: &Fixture, transport: EndpointTransport) -> String {
        let name = transport.as_str().to_owned();
        let telephone = transport == EndpointTransport::Telephone;
        let ProvisioningOutcome::Endpoint { endpoint_id, .. } = f
            .store
            .execute_provisioning(
                &self.credential,
                ProvisioningCommand::Endpoint {
                    operation_id: format!("operator-{name}"),
                    identity_id: member(f, 0),
                    device: DeviceSpec {
                        id: format!("operator-device-{name}"),
                        kind: if telephone { "telephone" } else { "desktop" }.into(),
                        platform: "isolated-store-fixture".into(),
                    },
                    address: match transport {
                        EndpointTransport::Telephone => "+15551230000".into(),
                        EndpointTransport::Quic => "quic://localhost:4557".into(),
                        _ => format!("https://localhost:7443/{name}"),
                    },
                    transport,
                    capabilities: vec!["audio".into()],
                    secret_ref: telephone.then(|| "initial-trunk".into()),
                },
            )
            .unwrap()
        else {
            panic!("endpoint outcome")
        };
        verify_endpoint(&f.store, &self.credential, &endpoint_id);
        endpoint_id
    }

    fn revoke(&self, f: &Fixture) {
        f.store
            .execute_provisioning(
                &f.admin,
                ProvisioningCommand::RevokeIdentity {
                    operation_id: "revoke-device-operator".into(),
                    identity_id: self.identity.clone(),
                    expected_revision: 0,
                },
            )
            .unwrap();
        assert!(f.store.revalidate(&self.credential).is_err());
    }
}

fn member(f: &Fixture, index: usize) -> String {
    f.store.revalidate(&f.keys[index]).unwrap().identity_id
}

/// A device's own permission names the people of the call and nobody else.
fn limited(recipients: Vec<String>) -> Scope {
    let mut scope = listener();
    scope.recipients = recipients;
    scope.operations.push("connection.replace".into());
    scope
}

/// The operator's native device is the target of the pending move. Neither
/// the moving credential nor the device's own one names the operator.
fn scene(extra: Option<EndpointTransport>, name_operator: bool) -> (Scene, Operator, String) {
    let may_dial = extra == Some(EndpointTransport::Telephone);
    scene_for(extra, name_operator, may_dial)
}

fn scene_for(
    extra: Option<EndpointTransport>,
    name_operator: bool,
    may_dial: bool,
) -> (Scene, Operator, String) {
    let (f, _, _, command, origins) = fixture_with_sources();
    let operator = Operator::new(&f);
    let native = operator.endpoint(&f, EndpointTransport::Quic);
    let next = extra.map_or_else(String::new, |t| operator.endpoint(&f, t));
    let mut recipients: Vec<_> = (1..f.keys.len()).map(|index| member(&f, index)).collect();
    if name_operator {
        recipients.push(operator.identity.clone());
    }
    let mut scope = limited(recipients);
    if !may_dial {
        scope.operations.retain(|op| op != "sip_dial");
    }
    let controller = f
        .store
        .issue(&member(&f, 0), scope.clone(), crate::now() + 600)
        .unwrap()
        .id;
    let scene = Scene::from_parts(
        f,
        origins[0].clone(),
        origins[1].clone(),
        scope,
        (controller, native, command.operation_id),
        1,
    );
    (scene, operator, next)
}

/// As `scene`, with a telephone to move on to and a mover who may dial or not.
fn dialling_scene(name_operator: bool, may_dial: bool) -> (Scene, Operator, String) {
    scene_for(Some(EndpointTransport::Telephone), name_operator, may_dial)
}

/// Ask to move the call on from its installed native device to `endpoint`.
struct Next {
    request: PeerAuthorityRequest,
    pair: RuntimeController,
}

impl Next {
    fn new(scene: &Scene, endpoint: &str) -> Self {
        let store = &scene.f.store;
        let proof = scene.admit();
        let source = store
            .runtime_successor_origin(
                &scene.source,
                &store.runtime_target_witness(&proof).unwrap(),
                &proof.runtime_session_witness().unwrap(),
                &scene.connection,
                CORE,
            )
            .unwrap();
        drop(proof);
        let pair = RuntimeController {
            candidate: None,
            source: source.into(),
            retained: scene.retained.clone().into(),
            target: store
                .endpoint_directory()
                .unwrap()
                .verified(endpoint)
                .unwrap(),
            tenant: scene.original.tenant.clone(),
            durable_keys: scene.original.durable_keys,
            initiator: scene.original.initiator.clone(),
            retained_owner: scene.original.retained_owner.clone(),
        };
        let mut request = scene.request.clone();
        request.command = PeerCommand::Transition(TransitionCommand {
            operation_id: "move-on".into(),
            conversation_id: scene.f.cid.clone(),
            session_id: pair.source.session_id().into(),
            connection_id: Some(pair.source.connection_id().into()),
            expected_revision: 4,
            intent: TransitionIntent::Replace {
                endpoint_id: Some(endpoint.into()),
                candidate_connid: None,
                retained_connid: pair.retained.connection_id().into(),
                video: None,
            },
            payload_extensions: Default::default(),
        });
        Self { request, pair }
    }

    fn admit(&self, scene: &Scene) -> connect_protocol::Result<PeerAuthorityGuard> {
        scene.f.store.admit_runtime_controller_peer(
            &self.request,
            &AuthorityWait::new(Duration::from_secs(1)),
            &self.pair,
        )
    }
}

#[test]
fn a_move_to_ones_own_device_needs_no_permission_for_the_operator_who_provisioned_it() {
    for transport in [EndpointTransport::Webtransport, EndpointTransport::Webrtc] {
        let (scene, operator, endpoint) = scene(Some(transport), false);
        let next = Next::new(&scene, &endpoint);
        assert_eq!(next.pair.target.route_owner, operator.identity);
        next.admit(&scene).unwrap();
        // The person retained in the call is still required.
        let mut other = next.pair.clone();
        other.retained_owner = operator.identity.clone();
        let refused = scene.f.store.admit_runtime_controller_peer(
            &next.request,
            &AuthorityWait::new(Duration::from_secs(1)),
            &other,
        );
        assert_eq!(refused.err().unwrap().code, "forbidden");
    }
}

#[test]
fn a_move_to_a_telephone_still_needs_permission_for_the_account_behind_it() {
    for named in [false, true] {
        let (scene, _, endpoint) = dialling_scene(named, true);
        let admitted = Next::new(&scene, &endpoint).admit(&scene);
        assert_eq!(admitted.is_ok(), named);
        if let Err(error) = admitted {
            assert_eq!(error.code, "forbidden");
        }
    }
}

#[test]
fn a_move_to_a_telephone_needs_the_movers_own_permission_to_dial() {
    for may_dial in [false, true] {
        let (scene, _, endpoint) = dialling_scene(true, may_dial);
        // The move accepted earlier, to a personal device, needs no dialling.
        scene.admit();
        let admitted = Next::new(&scene, &endpoint).admit(&scene);
        assert_eq!(admitted.is_ok(), may_dial);
        if let Err(error) = admitted {
            assert_eq!(error.code, "forbidden");
        }
    }
}

#[test]
fn a_revoked_operator_ends_its_telephone_routes_but_no_personal_device() {
    for transport in [
        EndpointTransport::Webtransport,
        EndpointTransport::Webrtc,
        EndpointTransport::Telephone,
    ] {
        let personal = transport != EndpointTransport::Telephone;
        let (scene, operator, endpoint) = scene(Some(transport), true);
        let next = Next::new(&scene, &endpoint);
        next.admit(&scene).unwrap();
        operator.revoke(&scene.f);
        let directory = scene.f.store.endpoint_directory().unwrap();
        assert_eq!(next.pair.target.withdrawn(), !personal);
        assert_eq!(directory.current(&next.pair.target), personal);
        assert_eq!(directory.verified(&endpoint).is_some(), personal);
        assert_eq!(next.admit(&scene).is_ok(), personal);
    }
}

#[test]
fn a_revoked_device_is_refused_as_the_target_of_a_move() {
    for transport in [EndpointTransport::Webtransport, EndpointTransport::Webrtc] {
        let device = format!("operator-device-{}", transport.as_str());
        let (scene, operator, endpoint) = scene(Some(transport), false);
        let next = Next::new(&scene, &endpoint);
        next.admit(&scene).unwrap();
        scene
            .f
            .store
            .execute_provisioning(
                &operator.credential,
                ProvisioningCommand::RevokeDevice {
                    operation_id: "revoke-target-device".into(),
                    device_id: device,
                    expected_revision: 0,
                },
            )
            .unwrap();
        assert!(next.pair.target.withdrawn());
        assert_eq!(next.admit(&scene).err().unwrap().code, "forbidden");
    }
}

#[test]
fn a_running_call_a_new_call_and_an_accepted_move_outlive_the_operator_but_not_the_person() {
    let (scene, operator, endpoint) = scene(Some(EndpointTransport::Webrtc), false);
    let store = &scene.f.store;
    let running = Next::new(&scene, &endpoint)
        .pair
        .source
        .device()
        .unwrap()
        .clone();
    let target = scene.original.target.as_ref().unwrap();
    let person = member(&scene.f, 0);
    let directory = store.endpoint_directory().unwrap();
    let choose = || {
        directory.native(
            &scene.original.tenant,
            &person,
            &target.device,
            &EndpointTransport::Quic,
        )
    };
    let device = choose().unwrap();
    assert_eq!(device.route_owner, operator.identity);
    operator.revoke(&scene.f);
    assert_eq!(running.runtime_successor_current(), Some(true));
    assert!(Arc::ptr_eq(&choose().unwrap(), &device));
    scene.admit();
    // A server started later reads the same device from its records.
    let read = || {
        let c = store.connection().unwrap();
        crate::endpoint_directory::current_in(&c, &target.endpoint).unwrap()
    };
    assert_eq!(read().unwrap().route_owner, operator.identity);
    store
        .execute_provisioning(
            &scene.f.admin,
            ProvisioningCommand::RevokeIdentity {
                operation_id: "revoke-device-person".into(),
                identity_id: person.clone(),
                expected_revision: 0,
            },
        )
        .unwrap();
    assert_eq!(running.runtime_successor_current(), Some(false));
    assert!(choose().is_err());
    assert!(device.withdrawn());
    assert!(read().is_none());
}

#[test]
fn a_change_to_the_operator_holds_up_a_telephone_move_but_none_to_a_personal_device() {
    for transport in [
        EndpointTransport::Webtransport,
        EndpointTransport::Webrtc,
        EndpointTransport::Telephone,
    ] {
        let personal = transport != EndpointTransport::Telephone;
        let (scene, operator, endpoint) = scene(Some(transport), true);
        let next = Next::new(&scene, &endpoint);
        let changing = scene
            .f
            .store
            .acquire_authority(
                &[AuthorityScope::identity(&operator.identity, AuthorityMode::Write).unwrap()],
                &AuthorityWait::new(Duration::from_secs(1)),
            )
            .unwrap();
        // The accepted move, whose target is the operator's native device.
        scene.admit();
        let admitted = next.admit(&scene);
        assert_eq!(admitted.is_ok(), personal);
        if let Err(error) = admitted {
            assert_eq!(error.code, "authority-busy");
        }
        drop(changing);
        next.admit(&scene).unwrap();
    }
}
