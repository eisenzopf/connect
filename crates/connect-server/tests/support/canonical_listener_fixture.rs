//! Shared isolated production listener and signed identity setup.
// Independent harnesses exercise different subsets of this shared setup.
#![allow(dead_code)]
use super::*;
pub(super) async fn with_matching_media_writer<T>(
    f: &Fixture,
    conversation: &str,
    until: tokio::time::Instant,
    observe: impl std::future::Future<Output = T>,
) -> std::thread::Result<T> {
    use connect_store::{AuthorityMode, AuthorityScope, AuthorityWait};
    use futures_util::FutureExt;
    use std::panic::AssertUnwindSafe;
    use tokio::sync::oneshot;

    let scope = AuthorityScope::conversation(conversation, AuthorityMode::Write).unwrap();
    let store = f.server.store.clone();
    let (entered, waiting) = oneshot::channel();
    let (release, retained) = oneshot::channel::<()>();
    let writer = tokio::task::spawn_blocking(move || {
        let wait = AuthorityWait::new(until.saturating_duration_since(tokio::time::Instant::now()));
        let held = store.acquire_authority(&[scope], &wait)?;
        let _ = entered.send(());
        let _ = retained.blocking_recv();
        drop(held);
        connect_protocol::Result::Ok(())
    });
    let observation = AssertUnwindSafe(async {
        tokio::time::timeout_at(until, waiting)
            .await
            .expect("matching conversation writer acquisition cutoff")
            .expect("matching conversation writer entered");
        observe.await
    })
    .catch_unwind()
    .await;
    drop(release);
    writer.await.unwrap().unwrap();
    observation
}

pub(super) struct Fixture {
    pub(super) temp: tempfile::TempDir,
    pub(super) config: CanonicalServerConfig,
    pub(super) server: RunningCanonicalServer,
    pub(super) client: CanonicalClientConfig,
    pub(super) peer: ClientConfig,
    pub(super) admin: String,
    pub(super) key_revision: u64,
}
pub(super) fn signing(path: &Path, algorithm: &str) -> Vec<u8> {
    let pair = rcgen::KeyPair::generate_for(if algorithm == "ES256" {
        &rcgen::PKCS_ECDSA_P256_SHA256
    } else {
        &rcgen::PKCS_ED25519
    })
    .unwrap();
    std::fs::write(path, pair.serialize_der()).unwrap();
    pair.public_key_raw().to_vec()
}
impl Fixture {
    pub(super) async fn new(algorithm: &str, connections: usize) -> Self {
        Self::with_membership_scope(algorithm, connections, false).await
    }
    pub(super) async fn with_membership_scope(
        algorithm: &str,
        connections: usize,
        all: bool,
    ) -> Self {
        Self::with_scopes(algorithm, connections, all, false, false).await
    }
    /// Restart with another reconnect grace. The running Session owner keeps
    /// the value that the server started with.
    pub(super) async fn with_reconnect_grace(mut self, seconds: u32) -> Self {
        self.server.shutdown().await.unwrap();
        self.config.session_reconnect_grace_seconds = seconds;
        self.server = RunningCanonicalServer::start(self.config.clone())
            .await
            .unwrap();
        self.client.endpoint = self.server.address;
        self
    }
    pub(super) async fn with_native_stream_scope(algorithm: &str, connections: usize) -> Self {
        Self::with_scopes(algorithm, connections, true, true, false).await
    }
    pub(super) async fn with_native_end_scope(algorithm: &str, connections: usize) -> Self {
        Self::with_scopes(algorithm, connections, true, true, true).await
    }
    pub(super) async fn with_native_handoff_profile(rust_owner: bool) -> Self {
        Self::with_mcp_config_in(
            "EdDSA",
            16,
            true,
            true,
            true,
            &[
                "session.consult",
                "session.handoff",
                "session.consult.return",
                "operation.cancel",
            ],
            None,
            None,
            false,
            rust_owner,
        )
        .await
    }
    pub(super) async fn with_ephemeral_native_end_scope(
        algorithm: &str,
        connections: usize,
    ) -> Self {
        Self::with_mcp_config_in(
            algorithm,
            connections,
            true,
            true,
            true,
            &[],
            None,
            None,
            true,
            false,
        )
        .await
    }
    pub(super) async fn with_scopes(
        algorithm: &str,
        connections: usize,
        all: bool,
        native_streams: bool,
        native_end: bool,
    ) -> Self {
        Self::with_extra_scopes(algorithm, connections, all, native_streams, native_end, &[]).await
    }
    pub(super) async fn with_native_dtmf_scope(algorithm: &str, connections: usize) -> Self {
        Self::with_extra_scopes(
            algorithm,
            connections,
            true,
            true,
            true,
            &["dtmf.send", "dtmf.receive", "operation.cancel"],
        )
        .await
    }
    pub(super) async fn with_extra_scopes(
        algorithm: &str,
        connections: usize,
        all: bool,
        native_streams: bool,
        native_end: bool,
        extra: &[&str],
    ) -> Self {
        Self::with_mcp_config(
            algorithm,
            connections,
            all,
            native_streams,
            native_end,
            extra,
            None,
        )
        .await
    }
    pub(super) async fn with_configured_mcp(algorithm: &str, extra: &[&str]) -> Self {
        Self::with_mcp_config(
            algorithm,
            8,
            true,
            false,
            false,
            extra,
            Some(connect_server::config::McpConfig {
                bind: "127.0.0.1:0".parse().unwrap(),
                binding: None,
            }),
        )
        .await
    }
    pub(super) async fn with_native_mcp(algorithm: &str, connections: usize) -> Self {
        Self::with_mcp_config(
            algorithm,
            connections,
            true,
            true,
            true,
            &[],
            Some(connect_server::config::McpConfig {
                bind: "127.0.0.1:0".parse().unwrap(),
                binding: None,
            }),
        )
        .await
    }
    pub(super) async fn with_native_mcp_in(
        algorithm: &str,
        connections: usize,
        parent: &Path,
    ) -> Self {
        Self::with_mcp_config_in(
            algorithm,
            connections,
            true,
            true,
            true,
            &[],
            Some(connect_server::config::McpConfig {
                bind: "127.0.0.1:0".parse().unwrap(),
                binding: None,
            }),
            Some(parent),
            false,
            false,
        )
        .await
    }
    async fn with_mcp_config(
        algorithm: &str,
        connections: usize,
        all: bool,
        native_streams: bool,
        native_end: bool,
        extra: &[&str],
        mcp: Option<connect_server::config::McpConfig>,
    ) -> Self {
        Self::with_mcp_config_in(
            algorithm,
            connections,
            all,
            native_streams,
            native_end,
            extra,
            mcp,
            None,
            false,
            false,
        )
        .await
    }
    async fn with_mcp_config_in(
        algorithm: &str,
        connections: usize,
        all: bool,
        native_streams: bool,
        native_end: bool,
        extra: &[&str],
        mcp: Option<connect_server::config::McpConfig>,
        parent: Option<&Path>,
        ephemeral: bool,
        native_session_observe_owner: bool,
    ) -> Self {
        let mut directory = tempfile::Builder::new();
        #[cfg(unix)]
        if ephemeral {
            use std::os::unix::fs::PermissionsExt;
            directory.permissions(std::fs::Permissions::from_mode(0o700));
        }
        let mut temp = match parent {
            Some(parent) => directory.tempdir_in(parent).unwrap(),
            None => directory.tempdir().unwrap(),
        };
        if parent.is_some()
            || std::env::var("CONNECT_GATE6_KEEP_LISTENER_STATE").as_deref() == Ok("1")
        {
            // Explicit diagnostic runs retain their isolated journal/state for
            // original-operation inspection after failure; default tests clean up.
            temp.disable_cleanup(true);
        }
        let state = temp.path().join("state");
        init::initialize(&state, !ephemeral, "127.0.0.1:0".parse().unwrap()).unwrap();
        let old = ServerConfig::load(&state.join("server.toml")).unwrap();
        let private = temp.path().join("canonical-server.der");
        let public = signing(&private, algorithm);
        let public_path = temp.path().join("canonical-server.pub");
        std::fs::write(&public_path, public).unwrap();
        let mut limits = old.limits;
        limits.connections = connections;
        let mut config = CanonicalServerConfig {
            orchestration_model: None,
            ephemeral_bootstrap_directory: None,
            https: Vec::new(),
            webrtc: None,
            network_profile: Default::default(),
            webtransport: None,
            websocket: None,
            session_reconnect_grace_seconds: 30,
            native_session_observe_owner,
            bind: old.bind,
            database: old.database,
            certificate: old.certificate.clone(),
            private_key: old.private_key,
            signing_key_id: "canonical-server".into(),
            signing_algorithm: algorithm.into(),
            signing_private_key: private,
            signing_key_not_before: chrono::Utc::now() - chrono::Duration::seconds(1),
            signing_key_expires_at: chrono::Utc::now() + chrono::Duration::hours(1),
            http_bind: Some("127.0.0.1:0".parse().unwrap()),
            mcp,
            record_https: None,
            record_retention: Default::default(),
            user_assurance: Vec::new(),
            telephone: None,
            public_vapi: None,
            provider_voice: None,
            provider_messages: None,
            limits,
        };
        if ephemeral {
            config.database = temp.path().join("memory.sqlite3");
            config.ephemeral_bootstrap_directory = Some(temp.path().into());
            config.bind = std::net::UdpSocket::bind("127.0.0.1:0")
                .unwrap()
                .local_addr()
                .unwrap();
            config.http_bind = None;
        }
        let server = RunningCanonicalServer::start(config.clone()).await.unwrap();
        let (client_identity, peer, admin) = if ephemeral {
            let bootstrap =
                CanonicalClientConfig::load(&server.ephemeral_operator_config().unwrap()).unwrap();
            let client = server.durable_identity("reviews").await;
            let peer = server.durable_identity("agent").await;
            let peer_key = server
                .store
                .issue(
                    &peer.id,
                    Scope::collaboration(vec![client.id.clone()]),
                    chrono::Utc::now().timestamp() + 3600,
                )
                .unwrap();
            let peer = ClientConfig {
                endpoint: server.address,
                server_name: bootstrap.server_name,
                trust_certificate: old.certificate.clone(),
                credential: peer_key.token,
                identity_id: peer.id,
                credential_id: peer_key.id,
                timeout_ms: 5000,
            };
            (client.id, peer, bootstrap.credential)
        } else {
            let client = ClientConfig::load(&state.join("reviews.toml")).unwrap();
            let peer = ClientConfig::load(&state.join("agent.toml")).unwrap();
            let admin = ClientConfig::load(&state.join("operator.toml"))
                .unwrap()
                .credential;
            (client.identity_id, peer, admin)
        };
        let mut scope = Scope::collaboration(if all {
            vec!["*".into()]
        } else {
            vec![client_identity.clone(), peer.identity_id.clone()]
        });
        if native_streams {
            scope
                .operations
                .extend(["stream.subscribe".into(), "stream.unsubscribe".into()]);
        }
        if native_end {
            scope.operations.push("connection.end".into());
        }
        scope
            .operations
            .extend(extra.iter().map(|v| (*v).to_owned()));
        let issued = server
            .store
            .issue(
                &client_identity,
                scope,
                chrono::Utc::now().timestamp() + 3600,
            )
            .unwrap();
        let private = temp.path().join("canonical-client.der");
        let public = signing(&private, algorithm);
        let admin_actor = server.store.authenticate(&admin).unwrap();
        server
            .store
            .execute_provisioning(
                &admin_actor.credential_id,
                ProvisioningCommand::Endpoint {
                    operation_id: "enroll-device".into(),
                    identity_id: client_identity.clone(),
                    device: DeviceSpec {
                        id: "canonical-device".into(),
                        kind: "desktop".into(),
                        platform: "runtime-test".into(),
                    },
                    transport: EndpointTransport::Quic,
                    address: format!(
                        "quic://localhost:{}/canonical-device",
                        server.address.port()
                    ),
                    capabilities: vec!["data".into()],
                    secret_ref: None,
                },
            )
            .unwrap();
        let enrolled = server
            .store
            .execute_provisioning(
                &admin_actor.credential_id,
                ProvisioningCommand::SigningKey {
                    operation_id: "enroll-key".into(),
                    identity_id: client_identity.clone(),
                    credential_id: issued.id.clone(),
                    device_id: "canonical-device".into(),
                    key_id: "canonical-client".into(),
                    algorithm: if algorithm == "ES256" {
                        SigningAlgorithm::ES256
                    } else {
                        SigningAlgorithm::EdDSA
                    },
                    public_key: URL_SAFE_NO_PAD.encode(public),
                    not_before: chrono::Utc::now().timestamp() - 1,
                    expires_at: chrono::Utc::now().timestamp() + 3600,
                    expected_revision: None,
                },
            )
            .unwrap();
        let ProvisioningOutcome::SigningKey {
            revision: key_revision,
            ..
        } = enrolled
        else {
            panic!("signing enrollment")
        };
        let client = CanonicalClientConfig {
            network_profile: Default::default(),
            endpoint: server.address,
            server_name: "localhost".into(),
            trust_certificate: old.certificate,
            credential: issued.token,
            identity_id: client_identity,
            device_id: "canonical-device".into(),
            device_kind: "desktop".into(),
            device_platform: "runtime-test".into(),
            signing_key_id: "canonical-client".into(),
            signing_algorithm: algorithm.into(),
            signing_private_key: private,
            server_key_id: config.signing_key_id.clone(),
            server_algorithm: algorithm.into(),
            server_public_key: public_path,
            server_key_not_before: config.signing_key_not_before,
            server_key_expires_at: config.signing_key_expires_at,
            timeout_ms: 5000,
        };
        Self {
            temp,
            config,
            server,
            client,
            peer,
            admin,
            key_revision,
        }
    }
}
/// Moves the client's signing key to another credential of the same person.
/// Answers the key's new revision.
pub(super) fn bind(f: &Fixture, credential: &str, revision: u64, operation: &str) -> u64 {
    let der = std::fs::read(&f.client.signing_private_key).unwrap();
    let key = rcgen::KeyPair::try_from(der.as_slice()).unwrap();
    let admin = f.server.store.authenticate(&f.admin).unwrap();
    let current = f.server.store.authenticate(&f.client.credential).unwrap();
    let bound = f
        .server
        .store
        .resolve_peer_signing_key(
            &current.credential_id,
            "tnt_default",
            &f.client.signing_key_id,
            &f.client.signing_algorithm,
        )
        .unwrap();
    let ProvisioningOutcome::SigningKey { revision, .. } = f
        .server
        .store
        .execute_provisioning(
            &admin.credential_id,
            ProvisioningCommand::SigningKey {
                operation_id: operation.into(),
                identity_id: f.client.identity_id.clone(),
                credential_id: credential.into(),
                device_id: f.client.device_id.clone(),
                key_id: f.client.signing_key_id.clone(),
                algorithm: if f.client.signing_algorithm == "ES256" {
                    SigningAlgorithm::ES256
                } else {
                    SigningAlgorithm::EdDSA
                },
                public_key: URL_SAFE_NO_PAD.encode(key.public_key_raw()),
                not_before: bound.not_before,
                expires_at: bound.expires_at,
                expected_revision: Some(revision),
            },
        )
        .unwrap()
    else {
        panic!()
    };
    revision
}
pub(super) fn canonical_http_config(
    f: &Fixture,
) -> connect_client::application::ApplicationClientConfig {
    connect_client::application::ApplicationClientConfig {
        endpoint: f.server.http_address.unwrap(),
        credential: f.client.credential.clone(),
        expires_at: chrono::Utc::now() + chrono::Duration::minutes(10),
        timeout_ms: 10_000,
    }
}

/// The one fixture path for identities created straight through the Store:
/// create, then assign connect-durable keys with the real provisioning
/// function, as identity creation does in the product.
pub(super) trait DurableIdentity {
    async fn durable_identity(&self, alias: &str) -> connect_protocol::Identity;
}
impl DurableIdentity for RunningCanonicalServer {
    async fn durable_identity(&self, alias: &str) -> connect_protocol::Identity {
        let identity = self.store.create_identity(alias).unwrap();
        self.service
            .provision_identity_durable_keys(&identity.id)
            .await
            .unwrap();
        identity
    }
}
