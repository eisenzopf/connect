//! Shared isolated signed identities for native media integration targets.
use super::*;
pub(crate) async fn ready_endpoint_with_capabilities(f: &Fixture, capabilities: Vec<String>) {
    let admin = f.server.store.authenticate(&f.admin).unwrap().credential_id;
    let outcome = f
        .server
        .store
        .execute_provisioning(
            &admin,
            ProvisioningCommand::Endpoint {
                operation_id: "native-audio-endpoint".into(),
                identity_id: f.client.identity_id.clone(),
                device: DeviceSpec {
                    id: f.client.device_id.clone(),
                    kind: f.client.device_kind.clone(),
                    platform: f.client.device_platform.clone(),
                },
                transport: EndpointTransport::Quic,
                address: format!("quic://localhost:{}/native-audio", f.server.address.port()),
                capabilities,
                secret_ref: None,
            },
        )
        .unwrap();
    let ProvisioningOutcome::Endpoint { endpoint_id, .. } = outcome else {
        panic!()
    };
    f.server
        .store
        .execute_provisioning(
            &admin,
            ProvisioningCommand::VerifyEndpoint {
                operation_id: "native-audio-verified".into(),
                endpoint_id,
                expected_revision: 0,
                evidence_ref: "local-designated-runtime-test".into(),
            },
        )
        .unwrap();
}
pub(crate) fn party_with_scope(
    f: &Fixture,
    identity: &str,
    index: usize,
    capabilities: Vec<String>,
    scope: Scope,
) -> CanonicalClientConfig {
    party_with_scope_until(
        f,
        identity,
        index,
        capabilities,
        scope,
        chrono::Utc::now().timestamp() + 600,
    )
}
pub(crate) fn party_with_scope_until(
    f: &Fixture,
    identity: &str,
    index: usize,
    capabilities: Vec<String>,
    scope: Scope,
    expires_at: i64,
) -> CanonicalClientConfig {
    provision_native_party(f, identity, index, capabilities, scope, expires_at).0
}
pub(crate) fn provision_native_party(
    f: &Fixture,
    identity: &str,
    index: usize,
    capabilities: Vec<String>,
    scope: Scope,
    expires_at: i64,
) -> (CanonicalClientConfig, String) {
    let admin = f.server.store.authenticate(&f.admin).unwrap().credential_id;
    let credential = f.server.store.issue(identity, scope, expires_at).unwrap();
    let mut config = f.client.clone();
    config.identity_id = identity.into();
    config.credential = credential.token;
    config.device_id = format!("native-party-device-{index}");
    config.signing_key_id = format!("native-party-key-{index}");
    config.signing_private_key = f.temp.path().join(format!("native-party-{index}.der"));
    let public = signing(&config.signing_private_key, &config.signing_algorithm);
    let ProvisioningOutcome::Endpoint { endpoint_id, .. } = f
        .server
        .store
        .execute_provisioning(
            &admin,
            ProvisioningCommand::Endpoint {
                operation_id: format!("native-party-endpoint-{index}"),
                identity_id: identity.into(),
                device: DeviceSpec {
                    id: config.device_id.clone(),
                    kind: config.device_kind.clone(),
                    platform: config.device_platform.clone(),
                },
                transport: EndpointTransport::Quic,
                address: format!(
                    "quic://localhost:{}/native-party-{index}",
                    f.server.address.port()
                ),
                capabilities,
                secret_ref: None,
            },
        )
        .unwrap()
    else {
        panic!()
    };
    f.server
        .store
        .execute_provisioning(
            &admin,
            ProvisioningCommand::VerifyEndpoint {
                operation_id: format!("native-party-verify-{index}"),
                endpoint_id: endpoint_id.clone(),
                expected_revision: 0,
                evidence_ref: "local-designated-native-test".into(),
            },
        )
        .unwrap();
    f.server
        .store
        .execute_provisioning(
            &admin,
            ProvisioningCommand::SigningKey {
                operation_id: format!("native-party-enroll-{index}"),
                identity_id: identity.into(),
                credential_id: credential.id,
                device_id: config.device_id.clone(),
                key_id: config.signing_key_id.clone(),
                algorithm: if config.signing_algorithm == "ES256" {
                    SigningAlgorithm::ES256
                } else {
                    SigningAlgorithm::EdDSA
                },
                public_key: URL_SAFE_NO_PAD.encode(public),
                not_before: chrono::Utc::now().timestamp() - 1,
                expires_at,
                expected_revision: None,
            },
        )
        .unwrap();
    std::fs::write(endpoint_note(f, &config.device_id), &endpoint_id).unwrap();
    (config, endpoint_id)
}

fn endpoint_note(f: &Fixture, device: &str) -> std::path::PathBuf {
    f.temp.path().join(format!("{device}.endpoint"))
}

/// The endpoint provisioning returned for this fixture device. The running
/// server keeps provisioned endpoints in its signed journal, not in SQL rows.
pub(crate) fn endpoint_of(f: &Fixture, device: &str) -> String {
    std::fs::read_to_string(endpoint_note(f, device)).expect("provisioned native party")
}

fn reader(f: &Fixture) -> (String, String) {
    let store = &f.server.store;
    let credential = store
        .authenticate(&f.client.credential)
        .unwrap()
        .credential_id;
    let rooms = store
        .list_conversations(&credential, serde_json::from_value(json!({})).unwrap())
        .unwrap()
        .conversations;
    let mut found = rooms.iter().filter(|room| {
        store
            .session_view(&credential, &room.id, "native-session")
            .is_ok()
    });
    let room = found.next().expect("one room holds the native session");
    assert!(found.next().is_none());
    (credential, room.id.clone())
}

/// The Session as its owner reports it now.
pub(crate) fn session_now(f: &Fixture) -> connect_protocol::session_control::SessionView {
    let (credential, room) = reader(f);
    f.server
        .store
        .session_view(&credential, &room, "native-session")
        .unwrap()
}

/// A read that meets a change says to retry, and so does this one, for a while.
fn snapshot_now(f: &Fixture) -> connect_protocol::events::SnapshotPage {
    let (credential, room) = reader(f);
    snapshot_for(f, &credential, &room)
}

fn snapshot_for(
    f: &Fixture,
    credential: &str,
    room: &str,
) -> connect_protocol::events::SnapshotPage {
    let until = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        let read = f.server.store.conversation_snapshot(
            credential,
            room,
            serde_json::from_value(json!({})).unwrap(),
        );
        match read {
            Err(error) if error.code == "authority-busy" && std::time::Instant::now() < until => {
                std::thread::sleep(Duration::from_millis(10));
            }
            read => return read.unwrap(),
        }
    }
}

/// The receiver revision of a ready connection as its owner reports it now.
pub(crate) fn connection_stream_revision(f: &Fixture, id: &str) -> u64 {
    stream_revision_in(snapshot_now(f), id)
}

/// The same, as the person whose connection it is reads it.
pub(crate) fn own_stream_revision(f: &Fixture, token: &str, id: &str) -> u64 {
    let (_, room) = reader(f);
    let credential = f.server.store.authenticate(token).unwrap().credential_id;
    stream_revision_in(snapshot_for(f, &credential, &room), id)
}

fn stream_revision_in(page: connect_protocol::events::SnapshotPage, id: &str) -> u64 {
    page.items
        .into_iter()
        .find_map(|item| match item {
            connect_protocol::events::SnapshotItem::Connection(c) if c.connection_id == id => {
                c.stream_revision
            }
            _ => None,
        })
        .unwrap_or_else(|| panic!("no ready connection {id}"))
}

/// A participant's Session role as the Session's owner reports it now.
pub(crate) fn session_role(f: &Fixture, participant: &str) -> String {
    let page = snapshot_now(f);
    page.items
        .into_iter()
        .find_map(|item| match item {
            connect_protocol::events::SnapshotItem::SessionParticipant(p)
                if p.session_id == "native-session" && p.participant_id == participant =>
            {
                Some(p.role)
            }
            _ => None,
        })
        .unwrap_or_else(|| panic!("no Session participant {participant}"))
}
