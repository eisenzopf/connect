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

/// The receiver revision of a ready connection as its owner reports it now.
pub(crate) fn connection_stream_revision(f: &Fixture, id: &str) -> u64 {
    let (credential, room) = reader(f);
    let page = f
        .server
        .store
        .conversation_snapshot(
            &credential,
            &room,
            serde_json::from_value(json!({})).unwrap(),
        )
        .unwrap();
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

/// This connection as the people in the room see it now, while it is listed.
pub(crate) fn connection_now(
    f: &Fixture,
    id: &str,
) -> Option<connect_protocol::events::ConnectionState> {
    use connect_protocol::events::SnapshotItem;
    let (credential, room) = reader(f);
    f.server
        .store
        .conversation_snapshot(&credential, &room, Default::default())
        .unwrap()
        .items
        .into_iter()
        .find_map(|item| match item {
            SnapshotItem::Connection(c) if c.connection_id == id => Some(c),
            _ => None,
        })
}

/// One more change saved by the journal's own writer, which touches nobody's
/// call: a new identity. An end that is still owed is written again after it.
pub(crate) async fn another_saved_change(f: &Fixture) {
    f.server.durable_identity("another-saved-change").await;
}
