//! Production local canonical connect/2 listener. Uses the durable service;
//! unsupported media/task families remain explicit refusals, never stock fallthrough.
use anyhow::{Context, Result};
use connect_service::{CanonicalHandler, Service, StoreKeyResolver, StoreValidator};
use connect_store::Store;
use rvoip_auth_core::sig9421::{Sig9421Signer, Sig9421Verifier};
use rvoip_uctp::v2::{
    auth_dispatch::AuthenticationMethods,
    auth_peer::PeerConfig,
    server::{CanonicalProfile, ProfileServer},
    RAW_QUIC_ALPN,
};
use serde::{Deserialize, Serialize};
use std::{
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio::task::{JoinHandle, JoinSet};
use tokio_util::sync::CancellationToken;

mod datagram_io;
mod model;
use datagram_io::DatagramIo;

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CanonicalServerConfig {
    /// Chart distributed with this release. Embedded hosts may omit the path.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub orchestration_model: Option<PathBuf>,
    #[serde(default)]
    pub network_profile: connect_protocol::native_network::NativeNetworkProfile,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub webtransport: Option<crate::canonical_webtransport::CanonicalWebTransportConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub websocket: Option<crate::canonical_websocket::CanonicalWebSocketConfig>,
    /// Explicit bounded local WebRTC media; WSS alone remains control-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub webrtc: Option<crate::canonical_webrtc::CanonicalWebRtcConfig>,
    /// Enroll eligible direct, three-party native PCMU consultations in the Rust Session owner.
    #[serde(default)]
    pub native_session_observe_owner: bool,
    pub bind: SocketAddr,
    pub database: PathBuf,
    /// A private existing directory for a fresh loopback operator bootstrap.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ephemeral_bootstrap_directory: Option<PathBuf>,
    pub certificate: PathBuf,
    pub private_key: PathBuf,
    pub signing_key_id: String,
    pub signing_algorithm: String,
    pub signing_private_key: PathBuf,
    pub signing_key_not_before: chrono::DateTime<chrono::Utc>,
    pub signing_key_expires_at: chrono::DateTime<chrono::Utc>,
    pub http_bind: Option<SocketAddr>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub https: Vec<crate::hosting::HttpsListenerConfig>,
    /// Protected local MCP control; disabled unless explicitly configured.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mcp: Option<crate::config::McpConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub record_https: Option<crate::transports::record_https::RecordHttpsConfig>,
    #[serde(default)]
    pub record_retention: connect_protocol::record_retention::Policy,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub user_assurance: Vec<connect_protocol::user_delegation::UserAssuranceRule>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub telephone: Option<crate::canonical_telephone::CanonicalTelephoneConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub public_vapi: Option<crate::canonical_assistants::CanonicalPublicVapiConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider_voice: Option<crate::canonical_provider_voice::CanonicalProviderVoiceConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider_messages: Option<crate::canonical_messages::CanonicalMessagesConfig>,
    #[serde(default)]
    pub limits: connect_protocol::Limits,
    #[serde(default = "default_session_reconnect_grace")]
    pub session_reconnect_grace_seconds: u32,
}
fn default_session_reconnect_grace() -> u32 {
    30
}
impl CanonicalServerConfig {
    pub fn load(path: &Path) -> Result<Self> {
        let raw = std::fs::read_to_string(path).context("Read canonical server configuration")?;
        let mut value: Self = toml::from_str(&raw)
            .map_err(|_| anyhow::anyhow!("Invalid canonical server configuration"))?;
        for p in [
            &mut value.database,
            &mut value.certificate,
            &mut value.private_key,
            &mut value.signing_private_key,
        ] {
            if p.is_relative() {
                *p = path.parent().unwrap_or(Path::new(".")).join(&*p);
            }
        }
        if let Some(chart) = &mut value.orchestration_model {
            if chart.is_relative() {
                *chart = path.parent().unwrap_or(Path::new(".")).join(&*chart);
            }
        }
        if let Some(directory) = &mut value.ephemeral_bootstrap_directory {
            if directory.is_relative() {
                *directory = path.parent().unwrap_or(Path::new(".")).join(&*directory);
            }
        }
        if let Some(hosting) = &mut value.public_vapi {
            hosting.resolve_paths(path.parent().unwrap_or(Path::new(".")));
        }
        value.validate()?;
        Ok(value)
    }
    pub(crate) fn require_durable_database(&self) -> Result<()> {
        anyhow::ensure!(
            self.ephemeral_bootstrap_directory.is_none(),
            "Offline administration requires a durable server configuration"
        );
        Ok(())
    }

    pub fn validate(&self) -> Result<()> {
        anyhow::ensure!(self.https.len() <= 4, "HTTPS surface capacity exceeded");
        let mut surfaces = std::collections::HashSet::new();
        for listener in &self.https {
            listener.validate(self.network_profile)?;
            anyhow::ensure!(surfaces.insert(listener.surface), "Duplicate HTTPS surface");
        }
        if let Some(mcp) = &self.mcp {
            mcp.validate()?;
        }
        anyhow::ensure!(
            self.user_assurance.len() <= 64,
            "Assurance policy capacity exceeded"
        );
        for rule in &self.user_assurance {
            rule.validate()?;
        }
        self.record_retention.validate()?;
        if self.ephemeral_bootstrap_directory.is_some() {
            anyhow::ensure!(
                self.network_profile
                    == connect_protocol::native_network::NativeNetworkProfile::Local
                    && self.bind.port() != 0
                    && self.http_bind.is_none_or(|address| address.port() != 0),
                "Ephemeral startup requires concrete loopback bootstrap endpoints"
            );
            anyhow::ensure!(
                self.provider_messages.is_none()
                    && self.provider_voice.is_none()
                    && self.public_vapi.is_none()
                    && self.telephone.is_none(),
                "External providers and SIP require durable runtime state"
            );
        }
        if let Some(webtransport) = &self.webtransport {
            webtransport.validate(self.network_profile)?;
        }
        if let Some(websocket) = &self.websocket {
            websocket.validate(self.network_profile)?;
        }
        if let Some(webrtc) = &self.webrtc {
            webrtc.validate(
                self.network_profile,
                self.websocket.is_some(),
                self.limits.connections,
            )?;
        }
        anyhow::ensure!(
            self.session_reconnect_grace_seconds <= 300,
            "Invalid Session reconnect grace"
        );
        if let Some(messages) = &self.provider_messages {
            messages.validate(self.limits.connections)?;
        }
        if let Some(records) = &self.record_https {
            records.validate()?;
        }
        let now = chrono::Utc::now();
        anyhow::ensure!(
            self.network_profile.permits_listener(self.bind)
                && self.http_bind.is_none_or(|a| a.ip().is_loopback()),
            "Canonical native listener requires its explicit network profile; plaintext HTTP remains loopback"
        );
        anyhow::ensure!(
            (1..=1024).contains(&self.limits.connections)
                && (1..=60_000).contains(&self.limits.request_timeout_ms),
            "Invalid canonical listener bounds"
        );
        anyhow::ensure!(
            matches!(self.signing_algorithm.as_str(), "EdDSA" | "ES256"),
            "Invalid canonical signing algorithm"
        );
        anyhow::ensure!(
            self.signing_key_not_before <= now
                && self.signing_key_expires_at > now
                && self.signing_key_not_before < self.signing_key_expires_at,
            "Canonical signing key is not current"
        );
        rvoip_uctp::v2::Identifier::try_from(self.signing_key_id.clone())
            .map_err(|_| anyhow::anyhow!("Invalid canonical signing key ID"))?;
        if let Some(telephone) = &self.telephone {
            telephone.validate(self.network_profile, self.limits.connections)?;
        }
        if let Some(voice) = &self.provider_voice {
            voice.validate(self.limits.connections)?;
        }
        if let Some(hosting) = &self.public_vapi {
            hosting.validate(self.limits.connections)?;
        }
        Ok(())
    }
}
/// Trusted process-local adapters; never accepted from public configuration JSON.
#[derive(Default)]
pub struct CanonicalConnectors {
    pub messages: Option<Vec<Arc<dyn connect_connector_api::Connector>>>,
    pub sms_policy: Option<Arc<dyn crate::SmsPolicy>>,
    pub media: Vec<crate::connector_media::LiveTransport>,
    pub message_routes: Vec<crate::canonical_messages::MessageRoute>,
}
/// Owns the installation, native intake, authenticated peers, idle policy and
/// optional HTTP facade. Dropping it fences the installation and every peer.
pub struct RunningCanonicalServer {
    installation: crate::installation::InstallationLock,
    ephemeral_bootstrap: Option<tempfile::TempDir>,
    endpoint: Arc<quinn::Endpoint>,
    datagram_io: DatagramIo,
    tls_identity: Arc<crate::tls::ReloadableServerTls>,
    profile: ProfileServer,
    webtransport: Option<ProfileServer>,
    websocket: Option<crate::canonical_websocket_listener::Listener>,
    _resource_observers: Vec<Arc<connect_service::readiness::ResourceObserver>>,
    maximum_rtt_ms: Arc<AtomicU64>,
    stop: CancellationToken,
    intake: Option<JoinHandle<Result<()>>>,
    http: Option<crate::HttpListener>,
    https: Vec<crate::HttpListener>,
    mcp: Option<connect_mcp::RunningMcp>,
    record_https: Option<crate::transports::record_https::RecordHttpsListener>,
    idle: Option<crate::conversation_policy::Worker>,
    records: Option<crate::record_outcomes::Worker>,
    telephone: Option<crate::canonical_telephone::TelephoneTransport>,
    public_assistants: Option<crate::canonical_assistants::Hosting>,
    provider_voice: Option<crate::canonical_provider_voice::Worker>,
    provider_messages: Option<crate::canonical_messages::Host>,
    webrtc_host: Option<Arc<crate::canonical_webrtc::SignalingHost>>,
    contributed_media: Option<crate::connector_media::Host>,
    pub telnyx_callback_address: Option<SocketAddr>,
    pub address: SocketAddr,
    pub http_address: Option<SocketAddr>,
    pub https_endpoints: Vec<crate::hosting::HttpsEndpoint>,
    pub mcp_address: Option<SocketAddr>,
    pub webtransport_url: Option<String>,
    pub websocket_address: Option<SocketAddr>,
    pub websocket_url: Option<String>,
    pub record_https_address: Option<SocketAddr>,
    pub store: Arc<Store>,
    pub service: Arc<Service>,
}
impl RunningCanonicalServer {
    /// Protected operator access to the installed voice reconciliation owner.
    pub fn provider_voice_worker(&self) -> Option<&crate::canonical_provider_voice::Worker> {
        self.provider_voice.as_ref()
    }
    /// The message worker this server owns, for the host program's own
    /// request for a status pass (`Worker::request_reconciliation`).
    #[cfg(unix)]
    pub fn provider_message_worker(&self) -> Option<&crate::providers::Worker> {
        self.provider_messages
            .as_ref()
            .and_then(|host| host.worker())
    }

    /// Fixture observation only; startup and actual media use the production host.
    #[cfg(any(test, feature = "test-support"))]
    pub fn test_webrtc_host(&self) -> Option<Arc<crate::canonical_webrtc::SignalingHost>> {
        self.webrtc_host.clone()
    }
    pub async fn start(config: CanonicalServerConfig) -> Result<Self> {
        Box::pin(Self::start_with_connectors(
            config,
            CanonicalConnectors::default(),
        ))
        .await
    }
    /// Protected adapter composition; public clients cannot inject credentials
    /// or providers. The same exact config/account/Endpoint checks still run.
    pub async fn start_with_message_drivers(
        config: CanonicalServerConfig,
        drivers: Option<Vec<Arc<dyn connect_connector_api::Connector>>>,
        policy: Option<Arc<dyn crate::SmsPolicy>>,
    ) -> Result<Self> {
        Box::pin(Self::start_with_connectors(
            config,
            CanonicalConnectors {
                messages: drivers,
                sms_policy: policy,
                media: vec![],
                message_routes: vec![],
            },
        ))
        .await
    }
    /// Own contributed transports on the same canonical Core before intake.
    /// Startup refusal observes bounded cleanup; cancellation requests fencing.
    pub async fn start_with_connectors(
        config: CanonicalServerConfig,
        connectors: CanonicalConnectors,
    ) -> Result<Self> {
        let media = crate::connector_media::Host::new(connectors.media);
        // Startup includes large native/provider futures. Heap-own each async
        // composition boundary so adding an adapter cannot exhaust peer/test stacks.
        match Box::pin(Self::start_inner(
            config,
            connectors.messages,
            connectors.sms_policy,
            connectors.message_routes,
            &media,
        ))
        .await
        {
            Ok(mut server) => {
                server.contributed_media = Some(media);
                Ok(server)
            }
            Err(error) => {
                media.drain().await.context(
                    "Canonical startup refused and contributed media cleanup is unconfirmed",
                )?;
                Err(error)
            }
        }
    }
    async fn start_inner(
        config: CanonicalServerConfig,
        drivers: Option<Vec<Arc<dyn connect_connector_api::Connector>>>,
        policy: Option<Arc<dyn crate::SmsPolicy>>,
        message_routes: Vec<crate::canonical_messages::MessageRoute>,
        contributed_media: &crate::connector_media::Host,
    ) -> Result<Self> {
        anyhow::ensure!(
            (drivers.is_none() && message_routes.is_empty()) || config.provider_messages.is_some(),
            "Message injection requires protected hosting configuration"
        );
        config.validate()?;
        let chart = model::load(config.orchestration_model.as_deref()).await?;
        let webrtc_host = config
            .webrtc
            .as_ref()
            .map(|profile| profile.host(config.network_profile))
            .transpose()?;
        // All key/TLS validation precedes installation recovery and binding.
        let tls_identity = Arc::new(crate::tls::ReloadableServerTls::load(
            &config.certificate,
            &config.private_key,
        )?);
        for listener in &config.https {
            crate::tls::validate_name(&config.certificate, &listener.name())?;
        }
        let mut tls = (*tls_identity.config()).clone();
        let mut websocket_tls = tls.clone();
        websocket_tls.alpn_protocols = vec![b"http/1.1".to_vec()];
        let websocket_tls = Arc::new(websocket_tls);
        tls.alpn_protocols = vec![RAW_QUIC_ALPN.to_vec()];
        if config.webtransport.is_some() {
            tls.alpn_protocols.push(b"h3".to_vec());
        }
        let secret = read_key(&config.signing_private_key)?;
        let signer = Arc::new(
            match config.signing_algorithm.as_str() {
                "EdDSA" => Sig9421Signer::ed25519(&config.signing_key_id, &secret),
                "ES256" => Sig9421Signer::es256(&config.signing_key_id, &secret),
                _ => unreachable!("validated algorithm"),
            }
            .map_err(|_| anyhow::anyhow!("Invalid canonical signing key"))?,
        );
        let configured_assistants = crate::canonical_assistants::Loaded::load(&config)?;
        let database = config.database.clone();
        let limits = config.limits.clone();
        let record_retention = config.record_retention.clone();
        let reconnect_grace = config.session_reconnect_grace_seconds;
        let ephemeral_config = config
            .ephemeral_bootstrap_directory
            .is_some()
            .then(|| (config.clone(), tls_identity.clone()));
        let (installation, store, ephemeral_bootstrap) =
            tokio::task::spawn_blocking(move || -> Result<_> {
                let (installation, store, bootstrap) = if let Some((config, tls)) = ephemeral_config
                {
                    let installation =
                        crate::installation::InstallationLock::acquire_ephemeral(&database)?;
                    let store =
                        Store::initialize_ephemeral(&database, limits, installation.proof())?;
                    (
                        installation,
                        store,
                        Some((config, secret, tls.loopback_bootstrap_trust()?)),
                    )
                } else {
                    let installation = crate::installation::InstallationLock::acquire(&database)?;
                    let store =
                        Store::open_with_ownership(&database, limits, installation.proof())?;
                    while store.fence_transition_workers(1000)? > 0 {}
                    while store.recover_transition_work(1000)? > 0 {}
                    while store.recover_native_credential_refreshes(1000)? > 0 {}
                    (installation, store, None)
                };
                store.integrity_check()?;
                store.stage_record_retention_for_activation(&record_retention)?;
                store.configure_session_reconnect_grace(reconnect_grace)?;
                store.reconcile_interrupted_video_connections()?;
                Ok((installation, Arc::new(store), bootstrap))
            })
            .await?
            .context("Open the installation and recover its Store")?;
        // Restore the single journal owner before assistant validation.
        // No listener or provider can use a partly validated host.
        let startup_store = store.clone();
        let messages = config.provider_messages.clone();
        let assurance = config.user_assurance.clone();
        let native_owner = config.native_session_observe_owner;
        let (service, prepared_assistants) = tokio::task::spawn_blocking(move || {
            Service::with_canonical_discovery(
                startup_store,
                chart,
                native_owner,
                assurance,
                |mounted| -> Result<_> {
                    let prepared = configured_assistants
                        .map(|hosting| hosting.prepare(mounted))
                        .transpose()?;
                    let mut runtime = match &prepared {
                        Some(hosting) => hosting.runtime.clone(),
                        None => crate::canonical_assistants::native_runtime()?,
                    };
                    if let Some(messages) = messages {
                        runtime = messages.runtime(runtime)?;
                    }
                    // No worker of this server dials a task's older kinds of
                    // call, so they are neither offered nor accepted here.
                    runtime.queued_calls_unperformed = true;
                    Ok((runtime, prepared))
                },
            )
        })
        .await?
        .context("Restore canonical service discovery")?;
        // This server runs no worker for these two older kinds of call. It still
        // says what the last start left open, so that a person can release it.
        let calls = store.clone();
        tokio::task::spawn_blocking(move || -> connect_protocol::Result<()> {
            calls.recover_sip_legs()?;
            calls.recover_voice_calls()
        })
        .await?
        .context("Settle the calls of an earlier start")?;
        let ephemeral_bootstrap =
            if let Some((settings, signing_secret, certificate)) = ephemeral_bootstrap {
                let store = store.clone();
                Some(
                    tokio::task::spawn_blocking(move || {
                        crate::cli::canonical_init::prepare_ephemeral_operator(
                            &store,
                            &settings,
                            &signing_secret,
                            &certificate,
                        )
                    })
                    .await??,
                )
            } else {
                None
            };
        let media_diagnostics = service
            .canonical_runtime_media_diagnostics()
            .context("Canonical Core media diagnostics unavailable")?;
        service.readiness.set_media_snapshot(Arc::new(move || {
            crate::media_diagnostics::snapshot(media_diagnostics.snapshot())
        }));
        if let Some(host) = &webrtc_host {
            service.install_canonical_webrtc(host.clone())?;
        }
        contributed_media.install(&service)?;
        let record_https = match &config.record_https {
            Some(records) => Some(
                crate::transports::record_https::RecordHttpsListener::bind(
                    records,
                    service.clone(),
                    tls.clone(),
                    &config.certificate,
                )
                .await?,
            ),
            None => None,
        };
        let record_https_address = record_https.as_ref().map(|r| r.address);
        let record_references = record_https.as_ref().map(|r| r.registry.clone());
        let authority = service
            .canonical_peer_authority(config.limits.connections, record_references)
            .await
            .map_err(|_| anyhow::anyhow!("Cannot establish canonical authority"))?;
        let routes =
            rvoip_uctp::v2::reachability::ReachabilityRegistry::new(config.limits.connections)
                .map_err(|_| anyhow::anyhow!("Invalid canonical route capacity"))?;
        // Installing invitation routes starts reconnect and lifecycle workers.
        // Finish replay first so neither can consume a partial Session directory
        // or mask a replay error by cancelling startup.
        service
            .activate_session_journal()
            .await
            .context("Activate the Session journal")?;
        service
            .install_canonical_invitation_routes(routes.clone())
            .context("Install invitation routes")?;
        let route_authority = authority.clone();
        let peer = Arc::new(PeerConfig {
            methods: Arc::new(AuthenticationMethods::new(Some(StoreValidator::canonical(
                store.clone(),
            )))),
            verifier: Arc::new(Sig9421Verifier::new(StoreKeyResolver::new(store.clone()))),
            signer,
            authority,
            pending_capacity: config.limits.connections.min(256),
        });
        let profile = CanonicalProfile::new(
            peer,
            CanonicalHandler::new(service.clone()),
            config.limits.connections,
        )
        .map_err(|_| anyhow::anyhow!("Invalid canonical profile"))?
        .with_physical_handlers(CanonicalHandler::physical_factory(service.clone()))
        .with_reachability(
            routes,
            route_authority,
            std::time::Duration::from_secs(60),
            10,
        )
        .map_err(|_| anyhow::anyhow!("Invalid canonical invitation routes"))?;
        // Install on this exact Core before either HTTP or native intake opens.
        // The owner also drains SIP when any later startup step fails.
        if let (Some(telephone), Some(voice)) = (&config.telephone, &config.provider_voice) {
            let mut sip_targets = std::collections::BTreeSet::new();
            for route in &telephone.initial {
                sip_targets.insert(store.revalidate(&route.endpoint_credential_id)?.identity_id);
            }
            for route in &voice.routes {
                let (_, target) = store.provider_session_voice_binding(route)?;
                anyhow::ensure!(
                    !sip_targets.contains(&target),
                    "Ambiguous automatic telephone provider for one identity"
                );
            }
        }
        let provider_voice = config
            .provider_voice
            .as_ref()
            .map(|voice| crate::canonical_provider_voice::Worker::start(voice, &service))
            .transpose()?;
        let provider_messages = match &config.provider_messages {
            Some(messages) => Some(
                crate::canonical_messages::Host::start(
                    messages,
                    service.clone(),
                    drivers,
                    policy,
                    message_routes,
                )
                .await?,
            ),
            None => None,
        };
        let telnyx_callback_address = provider_messages
            .as_ref()
            .and_then(|h| h.callback_address());
        let telephone = match &config.telephone {
            Some(telephone) => Some(
                crate::canonical_telephone::TelephoneTransport::start(
                    telephone,
                    config.network_profile,
                    &store,
                    &service,
                )
                .await
                .context("Start telephone transport")?,
            ),
            None => None,
        };
        crate::restored_copy::report_unfinished(&store);
        let mut transport = quinn::TransportConfig::default();
        if config.webtransport.is_some() {
            // HTTP/3 owns control/QPACK streams plus the CONNECT and canonical
            // signaling streams. Bound unread stream credit across both ALPNs.
            transport.max_concurrent_bidi_streams(8u32.into());
            transport.max_concurrent_uni_streams(8u32.into());
            transport.stream_receive_window((64 * 1024u32).into());
            transport.receive_window((512 * 1024u32).into());
        } else {
            transport.max_concurrent_bidi_streams(1u32.into());
            transport.max_concurrent_uni_streams(0u32.into());
        }
        transport.datagram_receive_buffer_size(Some(64 * 1024));
        transport.datagram_send_buffer_size(64 * 1024);
        transport.max_idle_timeout(Some(Duration::from_secs(30).try_into()?));
        let datagram_io = DatagramIo::start().context("Start canonical QUIC I/O")?;
        let endpoint = Arc::new(
            datagram_io
                .bind(config.bind, tls.clone(), transport)
                .context("Bind canonical QUIC endpoint")?,
        );
        let startup = crate::startup::EndpointStartup::new(&endpoint);
        let address = endpoint.local_addr()?;
        let public_assistants = prepared_assistants
            .map(|hosting| hosting.install(&service, address))
            .transpose()?;
        if public_assistants.is_none() {
            service.readiness.unconfigured("public-assistant-host");
        }
        let (sender, receiver) = tokio::sync::mpsc::channel(config.limits.connections);
        let (wt_sender, wt_receiver) = tokio::sync::mpsc::channel(config.limits.connections);
        let webtransport_url = config.webtransport.as_ref().map(|c| c.contact(address));
        let webtransport = match &config.webtransport {
            Some(wt) => Some(
                rvoip_webtransport::canonical::start_original(
                    wt_receiver,
                    profile.clone(),
                    wt.contact(address),
                    wt.mount_path.clone(),
                    Some(wt.allowed_origins.iter().cloned().collect()),
                )
                .map_err(|_| anyhow::anyhow!("Cannot start canonical WebTransport supervisor"))?,
            ),
            None => {
                drop(wt_receiver);
                None
            }
        };
        let websocket_profile = profile.clone();
        let profile = rvoip_quic::canonical::start_original(
            receiver,
            profile,
            format!("quic://localhost:{}", address.port()),
        )
        .map_err(|_| anyhow::anyhow!("Cannot start canonical supervisor"))?;
        let stop = CancellationToken::new();
        let cancelled = stop.clone();
        let accepted = endpoint.clone();
        let peers = profile.clone();
        let wt_peers = webtransport.clone();
        let key_deadline = tokio::time::Instant::now()
            + (config.signing_key_expires_at - chrono::Utc::now())
                .to_std()
                .context("Canonical signing key expired during startup")?;
        let linked_endpoint = endpoint.clone();
        let linked_native = profile.clone();
        let linked_wt = webtransport.clone();
        let stop_other_transports: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
            linked_native.begin_shutdown();
            if let Some(wt) = &linked_wt {
                wt.begin_shutdown();
            }
            linked_endpoint.close(0u32.into(), b"canonical linked intake stopped");
        });
        let websocket = match &config.websocket {
            Some(ws) => Some(
                crate::canonical_websocket_listener::Listener::start(
                    ws,
                    websocket_tls,
                    websocket_profile,
                    stop.clone(),
                    key_deadline,
                    &service,
                    stop_other_transports,
                )
                .await?,
            ),
            None => None,
        };
        let websocket_address = websocket.as_ref().map(|ws| ws.address);
        let websocket_url = websocket.as_ref().map(|ws| ws.contact.clone());
        let ws_peers = websocket.as_ref().map(|ws| ws.control());

        // The root owns these read-only probes. Service readiness holds Weak
        // references only; no diagnostics path retains a listener lifetime.
        let mut resource_observers = Vec::new();
        let capacity = config.limits.connections as u32;
        for (kind, owner) in [
            (
                connect_protocol::ResourcePoolKind::NativeQuic,
                Some(profile.clone()),
            ),
            (
                connect_protocol::ResourcePoolKind::WebTransport,
                webtransport.clone(),
            ),
            (
                connect_protocol::ResourcePoolKind::WebSocket,
                ws_peers.clone(),
            ),
        ] {
            if let Some(owner) = owner {
                resource_observers.push(service.readiness.register_resource_pool(
                    kind,
                    move || {
                        let stats = owner.stats();
                        Some(connect_protocol::ResourceUsage {
                            used: stats.active_physical.min(u32::MAX as usize) as u32,
                            limit: capacity,
                            accepted: stats.accepted_physical as u64,
                            rejected: stats.rejected_physical as u64,
                            draining: owner.is_draining(),
                        })
                    },
                )?);
            }
        }

        let discovery = connect_protocol::canonical_discovery::TransportDiscovery {
            profile: connect_protocol::canonical_http::PROFILE.into(),
            max_control_envelope_bytes: rvoip_uctp::v2::MAX_ENVELOPE_BYTES as u32,
            max_physical_peers: config.limits.connections as u32,
            webtransport: config.webtransport.as_ref().map(|wt| {
                connect_protocol::canonical_discovery::WebTransportEndpoint {
                    url: wt.contact(address),
                    origin_required: true,
                    datagrams:
                        connect_protocol::canonical_discovery::DatagramNegotiation::PerSession,
                }
            }),
            websocket: websocket_url.clone().map(|url| {
                connect_protocol::canonical_discovery::WebSocketEndpoint {
                    url,
                    origin_required: true,
                }
            }),
        };
        let http = match config.http_bind {
            Some(address) => Some(
                crate::HttpListener::bind_canonical(address, service.clone(), discovery.clone())
                    .await?,
            ),
            None => None,
        };
        let http_address = http.as_ref().map(|h| h.address);
        let mut https = Vec::new();
        let mut https_endpoints = Vec::new();
        for config in &config.https {
            let listener = crate::HttpListener::bind_https(
                config,
                service.clone(),
                discovery.clone(),
                tls.clone(),
            )
            .await?;
            https_endpoints.push(crate::hosting::HttpsEndpoint {
                surface: config.surface,
                address: listener.address,
                origin: config.contact(listener.address),
            });
            https.push(listener);
        }
        let mcp = if let Some(config) = &config.mcp {
            let auth: Arc<dyn connect_mcp::McpAuthenticator> = match &config.binding {
                Some(binding) => Arc::new(connect_mcp::FixedBindingAuth::new(
                    service.clone(),
                    binding.clone(),
                )?),
                None => Arc::new(connect_mcp::LocalAuth::new(service.clone())),
            };
            let capacity = connect_mcp::McpCapacity::with_connection_limit(
                service.store.limits().connections,
            )?;
            resource_observers.push(capacity.observe_requests(&service, stop.clone())?);
            resource_observers.push(capacity.observe_connections(&service, stop.clone())?);
            Some(
                capacity
                    .start_primary(service.clone(), auth, config.bind)
                    .await?,
            )
        } else {
            service.readiness.unconfigured("mcp");
            None
        };
        let mcp_address = mcp.as_ref().map(|mcp| mcp.address);
        let maximum_rtt_ms = Arc::new(AtomicU64::new(0));
        let observed_rtt = maximum_rtt_ms.clone();
        let ingress = connect_service::resources::ResourceBudget::new(config.limits.connections)?;
        resource_observers.push(ingress.observe(
            &service.readiness,
            connect_protocol::ResourcePoolKind::QuicIngress,
            stop.clone(),
        )?);
        let readiness = service.readiness.clone();
        let intake = crate::worker::spawn(
            readiness,
            "canonical-intake",
            stop.clone(),
            async move {
                struct Intake(
                    Arc<quinn::Endpoint>,
                    ProfileServer,
                    Option<ProfileServer>,
                    Option<ProfileServer>,
                );
                impl Drop for Intake {
                    fn drop(&mut self) {
                        self.1.begin_drain();
                        if let Some(wt) = &self.2 {
                            wt.begin_drain();
                        }
                        if let Some(ws) = &self.3 {
                            ws.begin_shutdown();
                        }
                        self.0.close(0u32.into(), b"canonical intake stopped");
                    }
                }
                let _owned = Intake(
                    accepted.clone(),
                    peers.clone(),
                    wt_peers.clone(),
                    ws_peers.clone(),
                );
                let mut handshakes = JoinSet::new();
                loop {
                    tokio::select! {biased;
                        _=cancelled.cancelled()=>break,
                        _=tokio::time::sleep_until(key_deadline)=>{accepted.close(0u32.into(),b"canonical signing key expired");let _=peers.shutdown().await;if let Some(wt)=&wt_peers {let _=wt.shutdown().await;}anyhow::bail!("Canonical signing key expired");},
                        done=handshakes.join_next(),if !handshakes.is_empty()=>{if done.is_some_and(|r|r.is_err()){anyhow::bail!("Canonical TLS admission task failed");}},
                        incoming=accepted.accept()=>{
                            let Some(incoming)=incoming else{break;};
                            let Ok(slot)=ingress.clone().try_acquire_owned() else {incoming.refuse();continue;};
                            let sender=sender.clone();let wt_sender=wt_sender.clone();let cancelled=cancelled.clone();let observed_rtt=observed_rtt.clone();
                            handshakes.spawn(async move{
                                let _slot=slot;
                                // Consume the original nonclone pre-handshake Incoming inside
                                // UCTP. No cloneable raw Connection crosses this boundary.
                                let connection=tokio::select!{biased;_=cancelled.cancelled()=>return,result=tokio::time::timeout(Duration::from_secs(5),rvoip_uctp::substrate::AcceptedNativeConnection::accept_original(incoming))=>match result{Ok(Ok(c))=>c,_=>return}};
                                let observation=connection.observation();
                                struct ObservedPath(rvoip_uctp::substrate::OriginalNativeConnectionObservation,Arc<AtomicU64>);
                                impl Drop for ObservedPath{fn drop(&mut self){self.1.fetch_max(self.0.rtt().as_millis().min(u64::MAX as u128) as u64,Ordering::AcqRel);}}
                                let _path=ObservedPath(observation.clone(),observed_rtt);
                                let alpn = observation.negotiated_alpn();
                                let target = if alpn.as_deref()==Some(RAW_QUIC_ALPN) { &sender } else if alpn.as_deref()==Some(b"h3".as_slice()) { if observation.maximum_datagram_bytes().is_none() { connection.close(0u32.into(),b"WebTransport requires QUIC datagrams"); return; } &wt_sender } else { connection.close(0u32.into(),b"unsupported canonical transport"); return; };
                                if let Err(error)=target.try_send(connection){error.into_inner().close(0u32.into(),b"canonical admission full");return;}
                                // The same physical slot and task retain only a scalar/close
                                // observation through the entire original peer lifetime.
                                tokio::select!{biased;_=cancelled.cancelled()=>{observation.close(0u32.into(),b"canonical admission stopped");},_=observation.closed()=>{}}
                            });
                        },
                    }
                }
                handshakes.abort_all();
                while handshakes.join_next().await.is_some() {}
                Ok(())
            },
        );
        let idle = Some(crate::conversation_policy::Worker::start(service.clone()));
        let records = Some(crate::record_outcomes::Worker::start(service.clone()));
        let server = Self {
            installation,
            ephemeral_bootstrap,
            endpoint,
            datagram_io,
            tls_identity,
            profile,
            webtransport,
            websocket,
            websocket_address,
            websocket_url,
            webtransport_url,
            _resource_observers: resource_observers,
            maximum_rtt_ms,
            stop,
            intake: Some(intake),
            http,
            https,
            mcp,
            record_https,
            idle,
            records,
            telephone,
            public_assistants,
            provider_voice,
            provider_messages,
            webrtc_host,
            contributed_media: None,
            telnyx_callback_address,
            address,
            http_address,
            https_endpoints,
            mcp_address,
            record_https_address,
            store,
            service,
        };
        startup.finish();
        Ok(server)
    }
    /// Path to this runtime's private, newly provisioned client configuration.
    pub fn ephemeral_operator_config(&self) -> Option<PathBuf> {
        self.ephemeral_bootstrap
            .as_ref()
            .map(|root| root.path().join("operator.toml"))
    }

    /// Trusted process-owner action only; never an authenticated peer command.
    /// Reload TLS from the original configured paths without changing envelope
    /// signing keys, enrolled trust or any existing peer's application authority.
    pub async fn reload_tls_certificates(&self) -> Result<crate::tls::TlsReload> {
        anyhow::ensure!(!self.stop.is_cancelled(), "Canonical server is stopping");
        let identity = self.tls_identity.clone();
        tokio::task::spawn_blocking(move || identity.reload()).await?
    }
    /// Protected runtime inspection. No configuration or provider key is exposed.
    pub fn public_assistant_host(
        &self,
    ) -> Option<&Arc<crate::assistant_vapi::PublicVapiCoordinator>> {
        self.public_assistants.as_ref().map(|h| &h.0)
    }
    /// SIP sessions and media ports held by the telephone listener, if one
    /// is configured.
    #[cfg(feature = "test-support")]
    pub async fn telephone_held_for_test(&self) -> Option<(usize, usize)> {
        self.telephone.as_ref()?.held_for_test().await
    }
    pub async fn shutdown(mut self) -> Result<()> {
        // End old receivers of finished device moves before their transports
        // close, so that they record a shutdown and not a lost permission.
        self.service.end_receiver_drains();
        self.stop.cancel();
        if let Some(http) = &self.http {
            http.begin_shutdown()
        }
        for listener in &self.https {
            listener.begin_shutdown();
        }
        if let Some(records) = &self.record_https {
            records.begin_shutdown()
        }
        if let Some(ws) = &self.websocket {
            ws.begin_shutdown();
        }
        self.profile.begin_drain();
        if let Some(wt) = &self.webtransport {
            wt.begin_drain();
        }
        let mut failures = Vec::new();
        if let Some(media) = &self.contributed_media {
            media.cancel();
            if media.drain().await.is_err() {
                failures.push("contributed media");
            }
        }
        if let Some(mcp) = self.mcp.take() {
            if mcp.shutdown().await.is_err() {
                failures.push("MCP");
            }
        }
        if let Some(messages) = self.provider_messages.take() {
            if messages.shutdown().await.is_err() {
                failures.push("provider messages");
            }
        }

        let public_session_failure = self.service.drain_session_initialization().await.err();
        if public_session_failure.is_some() {
            failures.push("public Session jobs");
        }
        if self
            .service
            .drain_consultation_initialization()
            .await
            .is_err()
        {
            failures.push("private consultation jobs");
        }
        self.endpoint
            .close(0u32.into(), b"canonical server shutdown");
        if self.profile.shutdown().await.is_err() {
            failures.push("canonical peers");
        }
        if let Some(wt) = &self.webtransport {
            if wt.shutdown().await.is_err() {
                failures.push("WebTransport peers");
            }
        }
        if let Some(ws) = self.websocket.take() {
            if ws.shutdown().await.is_err() {
                failures.push("WebSocket peers/intake");
            }
        }
        if let Some(voice) = self.provider_voice.take() {
            if voice.shutdown().await.is_err() {
                failures.push("provider telephone");
            }
        }
        if self.service.drain_canonical_runtime().await.is_err() {
            failures.push("canonical runtime retirement");
        }
        if let Some(webrtc) = self.webrtc_host.take() {
            if webrtc.join_io().await.is_err() {
                failures.push("canonical WebRTC I/O");
            }
        }
        if let Some(mut telephone) = self.telephone.take() {
            if telephone.shutdown().await.is_err() {
                failures.push("telephone");
            }
        }
        if crate::worker::drain(
            self.intake.take().into_iter().collect(),
            Duration::from_secs(5),
        )
        .await
        .is_err()
        {
            failures.push("canonical intake");
        }
        if let Some(records) = self.record_https.take() {
            if records.shutdown().await.is_err() {
                failures.push("record HTTPS");
            }
        }
        if let Some(http) = self.http.take() {
            if http.shutdown().await.is_err() {
                failures.push("HTTP");
            }
        }
        for listener in self.https.drain(..) {
            if listener.shutdown().await.is_err() {
                failures.push("public HTTPS");
            }
        }
        if let Some(idle) = self.idle.take() {
            if idle.shutdown().await.is_err() {
                failures.push("conversation policy");
            }
        }
        if let Some(records) = self.records.take() {
            if records.shutdown().await.is_err() {
                failures.push("Session records");
            }
        }
        // Current installation authority covers the actual owned drains. Stop
        // the policy worker before retirement so an in-flight check cannot
        // mistake requested shutdown for a runtime ownership failure.
        self.installation.retire();
        // Quinn retains closed paths for 3 PTOs. Its RTT estimator maintains
        // variance <= 2 * smoothed RTT, so the RTT part of that interval is
        // bounded by 3 * (RTT + 4 * 2 * RTT). Include local profile ACK delay,
        // millisecond rounding and scheduling margin. This is separate from
        // worker drain and remains capped even for an unresponsive peer.
        let maximum_rtt_ms = self.maximum_rtt_ms.load(Ordering::Acquire);
        let protocol_drain_budget =
            Duration::from_millis(maximum_rtt_ms.saturating_mul(27).saturating_add(250))
                .clamp(Duration::from_secs(5), Duration::from_secs(30));
        let protocol_drain_started = tokio::time::Instant::now();
        let protocol_timed_out =
            tokio::time::timeout(protocol_drain_budget, self.endpoint.wait_idle())
                .await
                .is_err();
        let open_connections = self.endpoint.open_connections();
        if self.datagram_io.join().await.is_err() {
            failures.push("canonical QUIC I/O");
        }
        if protocol_timed_out {
            anyhow::bail!("Canonical protocol drain timed out after owned workers stopped: open={}, maximum observed RTT={}ms, protocol allowance={}ms; other failures={}",open_connections,maximum_rtt_ms,protocol_drain_budget.as_millis(),failures.join(", "));
        }
        tracing::debug!(
            elapsed_ms = protocol_drain_started.elapsed().as_millis(),
            allowance_ms = protocol_drain_budget.as_millis(),
            "Canonical protocol drain complete"
        );
        anyhow::ensure!(
            failures.is_empty(),
            "Canonical shutdown failed: {}; public Session failure: {:?}",
            failures.join(", "),
            public_session_failure
        );
        Ok(())
    }
}
impl Drop for RunningCanonicalServer {
    fn drop(&mut self) {
        if let Some(media) = &self.contributed_media {
            media.cancel();
        }
        self.service.cancel_session_initialization();
        self.service.cancel_consultation_initialization();
        self.installation.retire();
        self.service.end_receiver_drains();
        self.stop.cancel();
        if let Some(ws) = &self.websocket {
            ws.begin_shutdown();
        }
        self.profile.begin_drain();
        if let Some(wt) = &self.webtransport {
            wt.begin_drain();
        }
        self.endpoint
            .close(0u32.into(), b"canonical server dropped");
        self.datagram_io.finish_closing((*self.endpoint).clone());
        if let Some(task) = &self.intake {
            task.abort();
        }
    }
}
fn read_key(path: &Path) -> Result<Vec<u8>> {
    use std::io::Read;
    let file = std::fs::File::open(path).context("Read canonical signing key")?;
    let mut bytes = Vec::new();
    file.take(16_385).read_to_end(&mut bytes)?;
    anyhow::ensure!(
        !bytes.is_empty() && bytes.len() <= 16_384,
        "Invalid canonical signing key size"
    );
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    #[test]
    fn configuration_errors_do_not_echo_private_file_contents() {
        let temp = tempfile::tempdir().expect("private config directory");
        let path = temp.path().join("server.toml");
        let canary = "private-config-canary-never-print";
        std::fs::write(&path, format!("credential = {canary:?}")).expect("write malformed config");
        let Err(error) = super::CanonicalServerConfig::load(&path) else {
            panic!("invalid configuration accepted")
        };
        assert!(!format!("{error:#}").contains(canary));
    }
}

pub use crate::transports::record_https::RecordHttpsConfig;
