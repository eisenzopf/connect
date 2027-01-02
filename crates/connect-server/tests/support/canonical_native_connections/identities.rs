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

/// A read taken while someone saves is refused as busy, and a client asks
/// again. Every other refusal is an answer.
pub(crate) fn unless_busy<T>(
    mut ask: impl FnMut() -> connect_protocol::Result<T>,
) -> connect_protocol::Result<T> {
    let until = std::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        match ask() {
            Err(error) if error.code == "authority-busy" && std::time::Instant::now() < until => {
                std::thread::sleep(std::time::Duration::from_millis(10));
            }
            answer => return answer,
        }
    }
}

fn reader(f: &Fixture) -> (String, String) {
    reader_of(&f.server.store, &f.client.credential)
}

fn reader_of(store: &connect_store::Store, credential: &str) -> (String, String) {
    let credential = unless_busy(|| store.authenticate(credential))
        .unwrap()
        .credential_id;
    let rooms = unless_busy(|| {
        store.list_conversations(&credential, serde_json::from_value(json!({})).unwrap())
    })
    .unwrap()
    .conversations;
    let mut found = rooms.iter().filter(|room| {
        unless_busy(|| store.session_view(&credential, &room.id, "native-session")).is_ok()
    });
    let room = found.next().expect("one room holds the native session");
    assert!(found.next().is_none());
    (credential, room.id.clone())
}

/// The Session as its owner reports it now.
pub(crate) fn session_now(f: &Fixture) -> connect_protocol::session_control::SessionView {
    let (credential, room) = reader(f);
    let store = &f.server.store;
    unless_busy(|| store.session_view(&credential, &room, "native-session")).unwrap()
}

/// The same beside the server, for a wait during which the server must write.
/// `session_now` stops this thread while somebody saves. If the server runs on
/// it too, it can't finish what the read waits for, such as a notice.
pub(crate) async fn session_beside(f: &Fixture) -> connect_protocol::session_control::SessionView {
    let store = f.server.store.clone();
    let credential = f.client.credential.clone();
    tokio::task::spawn_blocking(move || {
        let (credential, room) = reader_of(&store, &credential);
        unless_busy(|| store.session_view(&credential, &room, "native-session")).unwrap()
    })
    .await
    .unwrap()
}

/// The receiver revision of a ready connection as its owner reports it now.
pub(crate) fn connection_stream_revision(f: &Fixture, id: &str) -> u64 {
    unless_busy(|| try_connection_stream_revision(f, id)).unwrap()
}

/// The same, once no write lands during the read. The server that finishes
/// that write runs beside this test, so the wait lets it.
pub(crate) async fn settled_stream_revision(f: &Fixture, id: &str) -> u64 {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        match try_connection_stream_revision(f, id) {
            Err(error) if error.code == "authority-busy" => {
                assert!(tokio::time::Instant::now() < deadline, "{id}: {error}");
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            revision => return revision.unwrap(),
        }
    }
}

fn try_connection_stream_revision(f: &Fixture, id: &str) -> connect_protocol::Result<u64> {
    let (credential, room) = reader(f);
    stream_revision_for(f, &credential, &room, id)
}

/// The same, as the person whose connection it is reads it.
pub(crate) fn own_stream_revision(f: &Fixture, token: &str, id: &str) -> u64 {
    let (_, room) = reader(f);
    let credential = unless_busy(|| f.server.store.authenticate(token))
        .unwrap()
        .credential_id;
    unless_busy(|| stream_revision_for(f, &credential, &room, id)).unwrap()
}

fn stream_revision_for(
    f: &Fixture,
    credential: &str,
    room: &str,
    id: &str,
) -> connect_protocol::Result<u64> {
    let page = f.server.store.conversation_snapshot(
        credential,
        room,
        serde_json::from_value(json!({})).unwrap(),
    )?;
    let revision = page
        .items
        .into_iter()
        .find_map(|item| match item {
            connect_protocol::events::SnapshotItem::Connection(c) if c.connection_id == id => {
                c.stream_revision
            }
            _ => None,
        })
        .unwrap_or_else(|| panic!("no ready connection {id}"));
    Ok(revision)
}

/// A participant's Session role as the Session's owner reports it now.
pub(crate) fn session_role(f: &Fixture, participant: &str) -> String {
    let (credential, room) = reader(f);
    let store = &f.server.store;
    let page = unless_busy(|| {
        let page = serde_json::from_value(json!({})).unwrap();
        store.conversation_snapshot(&credential, &room, page)
    })
    .unwrap();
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

/// This connection as the people in the room see it now, while it is listed.
pub(crate) fn connection_now(
    f: &Fixture,
    id: &str,
) -> Option<connect_protocol::events::ConnectionState> {
    use connect_protocol::events::SnapshotItem;
    let (credential, room) = reader(f);
    unless_busy(|| {
        f.server
            .store
            .conversation_snapshot(&credential, &room, Default::default())
    })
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
    let alias = format!("saved-change-{}", chrono::Utc::now().timestamp_micros());
    f.server.durable_identity(&alias).await;
}
