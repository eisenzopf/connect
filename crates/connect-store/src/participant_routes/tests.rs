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
    let store = Store::initialize_owned_for_test(&path, Default::default()).unwrap();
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
    // The participant router and address disclosure must resolve from the
    // installed authorities, even if every SQLite data read is refused.
    use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
    store
        .connection()
        .unwrap()
        .authorizer(Some(|action: AuthContext<'_>| match action.action {
            AuthAction::Read { .. } => Authorization::Deny,
            _ => Authorization::Allow,
        }));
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
    store
        .connection()
        .unwrap()
        .authorizer(None::<fn(AuthContext<'_>) -> Authorization>);
    let mut voice = crate::voice::route(&store.connection().unwrap(), "assistant-voice").unwrap();
    voice.enabled = false;
    store.configure_voice_route(&admin, &voice).unwrap();
    assert_eq!(route().unwrap().reason, RouteReason::Unconfigured);
    assert!(disclose().is_err());
    voice.enabled = true;
    store.configure_voice_route(&admin, &voice).unwrap();
    assert_eq!(route().unwrap(), selected);
    assert!(disclose().is_ok());
    let stored:i64=store.connection().unwrap().query_row(
        "SELECT (SELECT count(*) FROM main.devices WHERE id=?1)+(SELECT count(*) FROM main.endpoints WHERE id=?2)+(SELECT count(*) FROM main.voice_routes)",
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

#[test]
fn mounted_availability_is_published_after_append_and_replays_once() {
    use connect_protocol::AvailabilityState;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("availability.sqlite3");
    let store = Store::initialize_owned_for_test(&path, Default::default()).unwrap();
    let owner = store.create_identity("room-owner").unwrap().id;
    let credential = store
        .issue(&owner, Scope::operator(), crate::now() + 600)
        .unwrap()
        .id;
    let writer = crate::artifacts::bind_test_writer(&store, &[&owner]);
    store.load_runtime_memberships().unwrap();
    let operation = Operation::AvailabilitySet {
        request_id: "visible-presence".into(),
        state: AvailabilityState::Unavailable,
        preferred_route: Some("desk".into()),
        expires_at: crate::now() + 300,
    };
    store.connection().unwrap().execute_batch("CREATE TEMP TRIGGER refuse_route BEFORE INSERT ON main.durable_journal_facts WHEN NEW.subject_kind=49 BEGIN SELECT RAISE(ABORT,'fixture'); END;").unwrap();
    assert!(store.execute(&credential, &operation).is_err());
    assert_eq!(
        crate::availability::get(&store.connection().unwrap(), &owner)
            .unwrap()
            .state,
        "unknown"
    );
    store
        .connection()
        .unwrap()
        .execute_batch("DROP TRIGGER refuse_route")
        .unwrap();
    let Outcome::Availability(accepted) =
        crate::append_budget::measure(&store, "routing availability", (1, 0), || {
            store.execute(&credential, &operation).unwrap()
        })
    else {
        panic!("expected availability")
    };
    assert_eq!(accepted.state, "unavailable");
    let backup = dir.path().join("presence-backup.sqlite3");
    store.backup(&backup).unwrap();
    let restored = dir.path().join("presence-restore.sqlite3");
    std::fs::copy(&backup, &restored).unwrap();
    Store::protected_sdp_snapshot(&backup, Some(writer.ids()), Some(&restored)).unwrap();
    let reopened = Store::open_owned_for_test(&restored, Default::default()).unwrap();
    let _writer = crate::artifacts::bind_test_writer(&reopened, &[]);
    reopened.load_runtime_memberships().unwrap();
    assert_eq!(
        crate::availability::get(&reopened.connection().unwrap(), &owner).unwrap(),
        accepted
    );
    let Outcome::Availability(replayed) = reopened.execute(&credential, &operation).unwrap() else {
        panic!("expected replay")
    };
    assert_eq!(accepted, replayed);
    let totals:(i64,i64,i64)=reopened.connection().unwrap().query_row("SELECT (SELECT count(*) FROM main.availability),(SELECT count(*) FROM main.operations WHERE operation_id='visible-presence'),(SELECT count(*) FROM durable_journal_facts WHERE subject_kind=49)",[], |r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).unwrap();
    assert_eq!(totals, (0, 0, 1));
}

#[test]
fn sms_authority_renewal_uses_no_append_and_stop_survives_recovery() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("grants.sqlite3");
    let store = Store::initialize_owned_for_test(&path, Default::default()).unwrap();
    let owner = store.create_identity("operator").unwrap().id;
    let writer = crate::artifacts::bind_test_writer(&store, &[&owner]);
    store.load_runtime_memberships().unwrap();
    let now = crate::now();
    let phone = "+15555550122";
    let sender = "+15555550998";
    let snapshot = crate::SmsGrantSnapshot {
        revision: 8,
        grants: vec![crate::SmsGrant {
            id: "agenda".into(),
            phone: phone.into(),
            sender: sender.into(),
            conversation_id: "room".into(),
            purpose: "status".into(),
            consent_id: "consent".into(),
            disclosure_version: "v1".into(),
            disclosure_text: "grant".into(),
            submitted_at: now - 5,
            approved_at: now - 1,
            expires_at: now + 600,
        }],
    };
    let granted = |s: &Store| {
        crate::sms_eligibility::eligible(&s.connection().unwrap(), phone, sender, "room").unwrap()
    };
    store.refresh_sms_grants("calendar", &snapshot).unwrap();
    assert_eq!(granted(&store), Ok("calendar:agenda".into()));
    store.expire_sms_authorities().unwrap();
    assert_eq!(granted(&store), Err("enrollment-required-or-expired"));
    store.refresh_sms_grants("calendar", &snapshot).unwrap();
    assert_eq!(granted(&store), Ok("calendar:agenda".into()));
    assert!(store
        .receive_sms_control("stop", "h1", phone, sender, "STOP", now)
        .unwrap());
    assert!(!store
        .receive_sms_control("stop", "h1", phone, sender, "STOP", now)
        .unwrap());
    assert!(store
        .receive_sms_control("stop", "h2", phone, sender, "STOP", now)
        .is_err());
    assert!(store
        .receive_sms_control("start", "h3", phone, sender, "START", now)
        .unwrap());
    assert_eq!(granted(&store), Err("opted-out"));
    let backup = dir.path().join("grants-backup.sqlite3");
    store.backup(&backup).unwrap();
    let restored = dir.path().join("grants-restore.sqlite3");
    std::fs::copy(&backup, &restored).unwrap();
    Store::protected_sdp_snapshot(&backup, Some(writer.ids()), Some(&restored)).unwrap();
    let reopened = Store::open_owned_for_test(&restored, Default::default()).unwrap();
    let _writer = crate::artifacts::bind_test_writer(&reopened, &[]);
    reopened.load_runtime_memberships().unwrap();
    reopened.refresh_sms_grants("calendar", &snapshot).unwrap();
    assert_eq!(granted(&reopened), Err("opted-out"));
    let totals:(i64,i64,i64)=reopened.connection().unwrap().query_row("SELECT (SELECT count(*) FROM main.sms_grants),(SELECT count(*) FROM main.sms_controls),(SELECT count(*) FROM durable_journal_facts WHERE subject_kind=49)",[], |r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).unwrap();
    assert_eq!(totals, (0, 0, 3));
}

#[test]
fn installation_manifest_needs_no_tenant_and_remains_immutable_on_restart() {
    use connect_connector_api::{
        manifest::{ConnectorOperation, Manifest},
        VAPI,
    };
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("registration.sqlite3");
    let store = Store::initialize_owned_for_test(&path, Default::default()).unwrap();
    let writer = crate::artifacts::bind_test_writer(&store, &[]);
    let contract = Manifest::messaging(VAPI);
    store.register_connector_manifest(VAPI, &contract).unwrap();
    store.register_connector_manifest(VAPI, &contract).unwrap();
    store
        .require_connector_operation(VAPI.name, ConnectorOperation::MessageSend)
        .unwrap();
    assert_eq!(
        store
            .require_connector_operation(VAPI.name, ConnectorOperation::VoiceStart)
            .unwrap_err()
            .code,
        "unsupported-connector-operation"
    );
    let backup = dir.path().join("registration-backup.sqlite3");
    store.backup(&backup).unwrap();
    let restored = dir.path().join("registration-restore.sqlite3");
    std::fs::copy(&backup, &restored).unwrap();
    Store::protected_sdp_snapshot(&backup, Some(writer.ids()), Some(&restored)).unwrap();
    let reopened = Store::open_owned_for_test(&restored, Default::default()).unwrap();
    let _writer = crate::artifacts::bind_test_writer(&reopened, &[]);
    reopened
        .register_connector_manifest(VAPI, &contract)
        .unwrap();
    let mut changed = contract;
    changed.limits.event_bytes -= 1;
    assert_eq!(
        reopened
            .register_connector_manifest(VAPI, &changed)
            .unwrap_err()
            .code,
        "conflict"
    );
    let totals:(i64,i64)=reopened.connection().unwrap().query_row("SELECT (SELECT count(*) FROM main.connector_manifests),(SELECT count(*) FROM durable_journal_facts WHERE subject_kind=49)",[], |r|Ok((r.get(0)?,r.get(1)?))).unwrap();
    assert_eq!(totals, (0, 1));
}

#[test]
fn adopted_slot_capture_never_reads_sql_after_bootstrap() {
    use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
    let c = Connection::open_in_memory().unwrap();
    c.execute_batch(r#"
        CREATE TABLE connections(id,session_id,participant_id,membership_epoch,endpoint_id,generation,revision,state,replaces,readiness_json,observed_runtime_id,identity_id,tenant_id);
        CREATE TABLE native_stream_snapshots(connection_id,generation,stream_revision,available,projection_json);
        CREATE TABLE connection_offers(connection_id,runtime_connection_id,offer_json);
        CREATE TABLE native_consultation_legs(connection_id,audience_json);
        CREATE TABLE sip_consultation_reservations(connection_id,audience_json);
        INSERT INTO connections VALUES ('slot','session','p',2,'ep',3,4,'offered',NULL,NULL,NULL,'person','tenant');
        INSERT INTO native_stream_snapshots VALUES ('slot',3,7,0,'{}');
        INSERT INTO connection_offers VALUES ('slot','physical','{"handoff_preparation":{"profile":"connect-handoff-preparation-v1"}}');
        INSERT INTO native_consultation_legs VALUES ('slot','[["p","person",2],["p2","peer",1]]');
    "#).unwrap();
    let d = super::physical::Directory::default();
    d.bootstrap(&c).unwrap();
    c.authorizer(Some(|action: AuthContext<'_>| match action.action {
        AuthAction::Read { .. } => Authorization::Deny,
        _ => Authorization::Allow,
    }));
    let all = d.connections(&c, "session", None).unwrap();
    assert_eq!(all.len(), 1);
    assert_eq!(all[0].0.generation, 3);
    assert_eq!(all[0].0.stream_revision, None);
    assert_eq!(d.connections(&c, "session", Some("slot")).unwrap(), all);
    assert!(d.connections(&c, "other", Some("slot")).unwrap().is_empty());
    assert_eq!(d.stream("slot").unwrap().unwrap().1, 7);
    assert_eq!(d.audience("slot").unwrap().unwrap()[0].2, 2);
    assert_eq!(d.preparation("slot").unwrap().unwrap().3, "physical");
}
