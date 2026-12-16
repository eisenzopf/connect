//! Participant policy must see the same installed resources as the assistant.
use super::*;
use crate::{EndpointProfile, EndpointRuntime, Scope, VoiceRoute};
use connect_protocol::{
    conversations::CreateRequest,
    provisioning::{DeviceSpec, ProvisioningCommand, ProvisioningOutcome},
    Operation, Outcome,
};

#[test]
fn installed_provider_route_uses_current_device_and_rejects_stale_selection() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("routing.sqlite3");
    let store = Store::initialize(&path, Default::default()).unwrap();
    let host = store.create_identity("host").unwrap().id;
    let target = store.create_identity("target").unwrap().id;
    let admin = store
        .issue(&host, Scope::operator(), crate::now() + 600)
        .unwrap()
        .id;
    let key = store
        .issue(
            &target,
            Scope::collaboration(vec!["*".into()]),
            crate::now() + 600,
        )
        .unwrap()
        .id;
    let _writer = crate::artifacts::bind_test_writer(&store, &[&host, &target]);
    store.load_runtime_memberships().unwrap();
    let Outcome::Conversation(room) = store
        .execute(
            &admin,
            &Operation::Create {
                request_id: "open".into(),
                request: CreateRequest::persistent(vec![target.clone()]),
            },
        )
        .unwrap()
    else {
        panic!("room")
    };
    let pid = room
        .participants
        .iter()
        .find(|p| p.identity_id == target)
        .unwrap()
        .participant_id
        .clone();
    let address = "12345678-1234-1234-1234-123456789012";
    let secret = "fixture_voice_secret";
    let device = "assistant-provider-service";
    let ProvisioningOutcome::Endpoint { endpoint_id, .. } = store
        .execute_provisioning(
            &admin,
            ProvisioningCommand::Endpoint {
                operation_id: "issue".into(),
                identity_id: target.clone(),
                device: DeviceSpec {
                    id: device.into(),
                    kind: "service".into(),
                    platform: "loopback-fixture".into(),
                },
                transport: EndpointTransport::VapiVoice,
                address: address.into(),
                capabilities: vec!["audio".into()],
                secret_ref: Some(secret.into()),
            },
        )
        .unwrap()
    else {
        panic!("endpoint")
    };
    store
        .configure_voice_route(
            &admin,
            &VoiceRoute {
                id: "assistant-voice".into(),
                conversation_id: room.id.clone(),
                identity_id: target,
                assistant_id: address.into(),
                phone_number_id: "12345678-1234-1234-1234-123456789013".into(),
                destinations: vec!["+15555550100".into()],
                enabled: true,
            },
        )
        .unwrap();
    let runtime = DiscoveryRuntime {
        endpoints: EndpointRuntime::new(vec![EndpointProfile {
            transport: EndpointTransport::VapiVoice,
            media: vec![RouteMedium::Audio],
        }])
        .unwrap()
        .with_secret_refs(vec![(EndpointTransport::VapiVoice, secret.into())])
        .unwrap(),
        ..Default::default()
    };
    let request = ParticipantRouteRequest {
        conversation_id: room.id,
        participant_id: pid,
        purpose: RoutePurpose::Session,
        direction: RouteDirection::Incoming,
        media: vec![RouteMedium::Audio],
        transports: vec![EndpointTransport::VapiVoice],
        preferred_device_id: Some(device.into()),
        failover: FailoverPolicy::None,
        reachability: ReachabilityPolicy::AllowUnknown,
    };
    let route = || store.participant_route(&key, request.clone(), &runtime);
    assert_eq!(route().unwrap().reason, RouteReason::Unverified);
    store
        .execute_provisioning(
            &admin,
            ProvisioningCommand::VerifyEndpoint {
                operation_id: "verify".into(),
                endpoint_id: endpoint_id.clone(),
                expected_revision: 0,
                evidence_ref: "loopback".into(),
            },
        )
        .unwrap();
    let selected = route().unwrap();
    assert_eq!(selected.reason, RouteReason::AttemptAllowed);
    assert_eq!(selected.selected.as_ref().unwrap().endpoint_id, endpoint_id);
    let disclose = || store.authorize_selected_endpoint(&key, request.clone(), &selected, &runtime);
    let binding = disclose().unwrap();
    assert_eq!(binding.address, address);
    assert_eq!(binding.secret_ref.as_deref(), Some(secret));
    assert_eq!(
        store
            .participant_route(&admin, request.clone(), &runtime)
            .err()
            .unwrap()
            .code,
        "forbidden"
    );
    let stored:i64=store.connection().unwrap().query_row(
        "SELECT (SELECT count(*) FROM main.devices WHERE id=?1)+(SELECT count(*) FROM main.endpoints WHERE id=?2)",
        params![device,endpoint_id],|r|r.get(0)).unwrap();
    assert_eq!(stored, 0);
    store
        .execute_provisioning(
            &admin,
            ProvisioningCommand::RevokeDevice {
                operation_id: "retire".into(),
                device_id: device.into(),
                expected_revision: 0,
            },
        )
        .unwrap();
    assert_eq!(route().err().unwrap().code, "forbidden");
    assert_eq!(disclose().err().unwrap().code, "forbidden");
}
