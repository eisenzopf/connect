use crate::{config::ServerConfig, tls};
use anyhow::{Context, Result};
use connect_service::{Service, StoreSessionBindingResolver, StoreValidator};
use connect_store::Store;
use rvoip_core::adapter::ConnectionAdapter;
use rvoip_quic::{UctpQuicAdapter, UctpQuicConfig};
use rvoip_vapi::{VapiAdapter, VapiApiKey};
use std::{sync::Arc, time::Duration};

/// Owned server runtime with bounded shutdown for every listener and worker.
pub struct RunningServer {
    _installation: crate::installation::InstallationLock,
    endpoint: Arc<quinn::Endpoint>,
    adapter: Arc<UctpQuicAdapter>,
    /// Actual native UCTP/QUIC listener address.
    pub address: std::net::SocketAddr,
    /// Actual optional WebSocket control-parity listener address.
    pub websocket_address: Option<std::net::SocketAddr>,
    websocket: Option<crate::transports::websocket::Listener>,
    /// Shared durable store.
    pub store: Arc<Store>,
    /// Shared authenticated application service.
    pub service: Arc<Service>,
    /// Actual optional loopback HTTP API address.
    pub http_address: Option<std::net::SocketAddr>,
    http: Option<crate::transports::http::Listener>,
    /// Actual optional Telnyx webhook-only listener address.
    pub webhook_address: Option<std::net::SocketAddr>,
    webhook: Option<crate::transports::http::Listener>,
    providers: Option<crate::providers::Worker>,
    conversation_policy: Option<crate::conversation_policy::Worker>,
    voice: Option<crate::voice::Worker>,
    media_lifecycle: Option<crate::media_lifecycle::MediaLifecycle>,
    sip_outbound: Option<crate::sip_outbound::Worker>,
    media_transports: crate::media_transports::MediaTransports,
    /// Actual optional SIP listener address.
    pub sip_address: Option<std::net::SocketAddr>,
    /// Actual optional authenticated WebRTC signaling address.
    pub webrtc_address: Option<std::net::SocketAddr>,
    /// Actual optional loopback Streamable HTTP MCP listener address.
    pub mcp_address: Option<std::net::SocketAddr>,
    mcp: Option<connect_mcp::RunningMcp>,
    pub(crate) mcp_capacity: connect_mcp::McpCapacity,
}
impl RunningServer {
    #[cfg(unix)]
    pub(crate) fn telephone_worker(&self) -> Option<&crate::voice::Worker> {
        self.voice.as_ref()
    }
    #[cfg(unix)]
    pub(crate) fn message_worker(&self) -> Option<&crate::providers::Worker> {
        self.providers.as_ref()
    }
    pub(crate) fn media_registrar(&self) -> Result<crate::media_lifecycle::MediaRegistrar> {
        Ok(self
            .media_lifecycle
            .as_ref()
            .context("Media lifecycle is unavailable")?
            .registrar())
    }
    /// Safe aggregate diagnostic: queue occupancy only, no message contents.
    pub fn websocket_output_high_water(&self) -> usize {
        self.websocket.as_ref().map_or(0, |w| w.output_high_water())
    }
    /// Start the native listener without provider workers or optional facades.
    pub async fn start(config: ServerConfig) -> Result<Self> {
        Self::start_local(config, None, false).await
    }
    /// Additional local interfaces are opt-in. No public listener is opened.
    /// Start native and optional HTTP interfaces with explicit provider-worker policy.
    pub async fn start_local(
        config: ServerConfig,
        http_bind: Option<std::net::SocketAddr>,
        providers: bool,
    ) -> Result<Self> {
        Self::start_interfaces(config, http_bind, None, providers).await
    }
    /// Start native, HTTP, and webhook interfaces under one owned runtime.
    pub async fn start_interfaces(
        config: ServerConfig,
        http_bind: Option<std::net::SocketAddr>,
        webhook_bind: Option<std::net::SocketAddr>,
        providers: bool,
    ) -> Result<Self> {
        Self::start_interfaces_inner(config, http_bind, webhook_bind, providers, None).await
    }

    /// Dependency-injected Vapi media path with provider polling disabled.
    /// The caller selects the adapter and is responsible for its endpoint and
    /// account effects; the local provider harness supplies loopback fixtures.
    #[doc(hidden)]
    pub async fn start_with_vapi_media(
        config: ServerConfig,
        http_bind: Option<std::net::SocketAddr>,
        vapi_media: Arc<VapiAdapter>,
    ) -> Result<Self> {
        Self::start_interfaces_inner(config, http_bind, None, false, Some(vapi_media)).await
    }

    async fn start_interfaces_inner(
        config: ServerConfig,
        http_bind: Option<std::net::SocketAddr>,
        webhook_bind: Option<std::net::SocketAddr>,
        providers: bool,
        injected_vapi_media: Option<Arc<VapiAdapter>>,
    ) -> Result<Self> {
        config.validate()?;
        let database = config.database.clone();
        let limits = config.limits.clone();
        // File gates and SQLite startup maintenance run off the async executor.
        // Cancellation drops the completed result only after blocking work settles.
        let (installation, store) = tokio::task::spawn_blocking(move || -> Result<_> {
            let installation = crate::installation::InstallationLock::acquire(&database)?;
            let store = Arc::new(Store::open_with_ownership(
                &database,
                limits,
                installation.proof(),
            )?);
            // Also fence old leases on a same-process restart. Reading a second
            // Store handle alone does not disrupt the currently running worker.
            while store.fence_transition_workers(1000)? > 0 {}
            while store.recover_transition_work(1000)? > 0 {}
            store.integrity_check()?;
            store.reconcile_interrupted_video_connections()?;
            Ok((installation, store))
        })
        .await??;
        let telnyx_key = if providers {
            crate::secrets::optional("TELNYX_API_KEY")?
        } else {
            None
        };
        let vapi_key = if providers {
            crate::secrets::optional("VAPI_PRIVATE_KEY")?
        } else {
            None
        };
        let mut discovery = connect_store::DiscoveryRuntime {
            endpoints: Default::default(),
            native_audio: true,
            native_video: true,
            sip: config
                .sip
                .as_ref()
                .is_some_and(|sip| sip.outbound.is_some()),
            providers: if providers {
                [
                    ("telnyx", telnyx_key.is_some()),
                    ("vapi", vapi_key.is_some()),
                ]
                .into_iter()
                .filter(|(_, present)| *present)
                .map(|(name, _)| name.to_owned())
                .collect()
            } else {
                Vec::new()
            },
            vapi_audio: injected_vapi_media.is_some() || vapi_key.is_some(),
            browser: config.webrtc.as_ref().map(|w| connect_store::BrowserRoute {
                credential_id: w.route.credential_id.clone(),
                binding: connect_protocol::BrowserBinding {
                    conversation_id: w.route.conversation_id.clone(),
                    participant_id: w.route.assistant_identity_id.clone(),
                    session_id: w.route.session_id.clone(),
                    signaling_url: format!("ws://{}", w.bind),
                },
            }),
            // This server's own workers dial a task's queued calls.
            queued_calls_unperformed: false,
        };
        {
            use connect_protocol::{
                provisioning::EndpointTransport as T, routing::RouteMedium as M,
            };
            use connect_store::EndpointProfile;
            let mut profiles = vec![EndpointProfile {
                transport: T::Quic,
                media: vec![M::Audio, M::Video, M::Messages, M::Files],
            }];
            if discovery.browser.is_some() {
                profiles.push(EndpointProfile {
                    transport: T::Webrtc,
                    media: vec![M::Audio, M::Video],
                });
            }
            if discovery.sip {
                profiles.push(EndpointProfile {
                    transport: T::Sip,
                    media: vec![M::Audio],
                });
            }
            if discovery.vapi_audio {
                profiles.push(EndpointProfile {
                    transport: T::VapiVoice,
                    media: vec![M::Audio],
                });
            }
            if discovery.providers.iter().any(|p| p == "vapi") {
                profiles.push(EndpointProfile {
                    transport: T::Telephone,
                    media: vec![M::Audio],
                });
                profiles.push(EndpointProfile {
                    transport: T::VapiChat,
                    media: vec![M::Messages],
                });
            }
            if discovery.providers.iter().any(|p| p == "telnyx") {
                profiles.push(EndpointProfile {
                    transport: T::Sms,
                    media: vec![M::Messages],
                });
            }
            let mut refs = vec![];
            if discovery.providers.iter().any(|p| p == "vapi") {
                refs.extend([
                    (T::Telephone, "env_VAPI_PRIVATE_KEY".into()),
                    (T::VapiChat, "env_VAPI_PRIVATE_KEY".into()),
                ]);
            }
            if discovery.vapi_audio {
                refs.push((T::VapiVoice, "env_VAPI_PRIVATE_KEY".into()));
            }
            if discovery.providers.iter().any(|p| p == "telnyx") {
                refs.push((T::Sms, "env_TELNYX_API_KEY".into()));
            }
            if discovery.sip {
                refs.push((T::Sip, "config_sip_outbound".into()));
            }
            discovery.endpoints = connect_store::EndpointRuntime::new(profiles)
                .and_then(|r| r.with_secret_refs(refs))
                .map_err(|e| anyhow::anyhow!("Endpoint profile: {}", e.code))?;
        }
        let readiness = Arc::new(connect_service::readiness::OperationalReadiness::default());
        // Offline initialization mounts only the writer. A live listener
        // needs the routed Session command owner before admitting any task.
        let startup = store.clone();
        let health = readiness.clone();
        let (mut service, orchestrator) = tokio::task::spawn_blocking(move || {
            Service::connector_host(
                startup,
                discovery,
                health,
                crate::media_profile::orchestrator_config(),
            )
        })
        .await??;
        service.activate_session_journal().await?;
        let media_diagnostics = orchestrator.media_diagnostics();
        readiness.set_media_snapshot(Arc::new(move || {
            crate::media_diagnostics::snapshot(media_diagnostics.snapshot())
        }));
        let session_resolver =
            StoreSessionBindingResolver::new(store.clone(), orchestrator.clone())?;
        let vapi_media = if injected_vapi_media.is_some() {
            injected_vapi_media
        } else if providers {
            vapi_key
                .as_ref()
                .map(|value| {
                    let key =
                        VapiApiKey::new(value.expose().to_owned()).map_err(anyhow::Error::from)?;
                    let mut config = crate::media_profile::vapi_config(key);
                    config.api_base = connect_connectors::vapi_api_base()?;
                    if config.api_base.scheme() == "http" {
                        // The shared parser admits only explicit local simulator
                        // origins here; public provider origins still require TLS.
                        config = config.with_loopback_test_transport();
                    }
                    VapiAdapter::new(config).map_err(anyhow::Error::from)
                })
                .transpose()?
        } else {
            None
        };
        let media_lifecycle = crate::media_lifecycle::MediaLifecycle::start(
            orchestrator.clone(),
            store.clone(),
            readiness.clone(),
            vapi_media,
            crate::media_ingress::InboundMediaRoutes {
                sip: config.sip.as_ref().map(|value| value.route.clone()),
                webrtc: config.webrtc.as_ref().map(|value| value.route.clone()),
            },
        )?;
        if config.sip.is_some() && !store.takes_incoming_calls() {
            crate::restored_copy::refuse(&readiness, "sip-incoming");
        }
        let media_transports = crate::media_transports::MediaTransports::start(
            &config,
            &orchestrator,
            store.clone(),
            readiness.clone(),
        )
        .await?;
        if let Some(address) = media_transports.webrtc_address {
            Arc::get_mut(&mut service)
                .context("Connector service shared before discovery was ready")?
                .bind_browser_signaling_url(format!("ws://{address}"));
        }
        let mcp_capacity =
            connect_mcp::McpCapacity::with_connection_limit(service.store.limits().connections)?;
        let mcp = if let Some(mcp) = &config.mcp {
            let auth: Arc<dyn connect_mcp::McpAuthenticator> = match &mcp.binding {
                Some(binding) => Arc::new(connect_mcp::FixedBindingAuth::new(
                    service.clone(),
                    binding.clone(),
                )?),
                None => Arc::new(connect_mcp::LocalAuth::new(service.clone())),
            };
            Some(
                mcp_capacity
                    .start_primary(service.clone(), auth, mcp.bind)
                    .await?,
            )
        } else {
            readiness.unconfigured("mcp");
            None
        };
        let mcp_address = mcp.as_ref().map(|listener| listener.address);
        let sip_outbound = if config.sip.is_some() {
            Some(crate::sip_outbound::Worker::start(
                store.clone(),
                readiness.clone(),
                orchestrator.clone(),
                session_resolver.clone(),
                media_lifecycle.registrar(),
            )?)
        } else {
            None
        };
        let sip_address = media_transports.sip_address;
        let webrtc_address = media_transports.webrtc_address;
        let configured_public_key = if http_bind.is_some() || webhook_bind.is_some() {
            crate::secrets::optional("TELNYX_PUBLIC_KEY")?
        } else {
            None
        };
        let public_key = if let Some(key) = configured_public_key {
            Some(key.expose().to_owned())
        } else if providers
            && (http_bind.is_some() || webhook_bind.is_some())
            && telnyx_key.is_some()
        {
            Some(
                connect_connectors::setup::public_key_with_client(
                    &connect_connectors::Telnyx::new(
                        telnyx_key
                            .as_ref()
                            .context("Missing Telnyx secret")?
                            .expose(),
                        connect_connectors::telnyx_api_base()?.as_str(),
                    )?,
                )
                .await?,
            )
        } else {
            None
        };
        let http = if let Some(bind) = http_bind {
            Some(
                crate::transports::http::Listener::bind(
                    bind,
                    service.clone(),
                    public_key.as_deref(),
                )
                .await?,
            )
        } else {
            None
        };
        let http_address = http.as_ref().map(|h| h.address);
        let webhook = if let Some(bind) = webhook_bind {
            Some(
                crate::transports::http::Listener::bind_webhooks(
                    bind,
                    service.clone(),
                    public_key.as_deref(),
                )
                .await?,
            )
        } else {
            None
        };
        let webhook_address = webhook.as_ref().map(|h| h.address);
        let voice = if vapi_key.is_some() {
            Some(crate::voice::Worker::start(service.clone())?)
        } else {
            None
        };
        crate::restored_copy::report_unfinished(&store);
        let providers = if providers {
            Some(crate::providers::Worker::start(service.clone()).await?)
        } else {
            None
        };
        let validator = StoreValidator::unbound_transport(store.clone());
        let websocket = if let Some(address) = config.websocket_bind {
            Some(
                crate::transports::websocket::Listener::bind(
                    address,
                    service.clone(),
                    validator.clone(),
                    config.limits.connections,
                    config.limits.request_timeout_ms,
                )
                .await
                .context("Cannot bind loopback WS parity listener")?,
            )
        } else {
            None
        };
        let websocket_address = websocket.as_ref().map(|w| w.address);
        // Bind native transport after optional listener admission. A rejected
        // optional listener must not leave a substrate accept task holding QUIC.
        let mut transport = quinn::TransportConfig::default();
        // Encoded-video loss detection is a physical-connection setting, so
        // reliable control shares the same reordering tolerance. Authorization
        // and application deadlines remain independent and unchanged.
        let datagram_capacity = rvoip_quic::apply_encoded_video_transport_budget(&mut transport);
        orchestrator
            .media_diagnostics()
            .configure_quic_send_buffer(datagram_capacity);
        transport.max_idle_timeout(Some(Duration::from_secs(30).try_into()?));
        let endpoint = Arc::new(
            rvoip_uctp::substrate::make_server_endpoint(
                config.bind,
                tls::server_config(&config.certificate, &config.private_key)?,
                transport,
            )
            .context("Cannot bind QUIC listener; choose an unused local port")?,
        );
        let address = endpoint.local_addr()?;
        let startup = crate::startup::EndpointStartup::new(&endpoint);
        let mut routes = rvoip_uctp::substrate::dispatch_by_alpn(
            endpoint.clone(),
            &[rvoip_uctp::UCTP_RAW_QUIC_ALPN_BYTES],
        )?;
        let rx = routes
            .take(rvoip_uctp::UCTP_RAW_QUIC_ALPN_BYTES)
            .context("Missing UCTP ALPN route")?;
        let mut cfg = UctpQuicConfig::new(endpoint.clone(), rx, validator)
            .with_local_capabilities(crate::media_profile::native_capabilities())
            .with_application_handler(service.clone())
            .with_session_binding_resolver(session_resolver)
            .with_subscription_handler(
                rvoip_uctp::state::OrchestratorSubscriptionHandler::with_accepted_codecs(
                    orchestrator.clone(),
                    orchestrator.publisher_registry(),
                    rvoip_uctp::state::DEFAULT_ACCEPTED_CODECS
                        .iter()
                        .copied()
                        .chain(std::iter::once("vp8")),
                ),
            )
            .with_orchestrator(orchestrator.clone());
        cfg.max_concurrent_connections = config.limits.connections;
        cfg.coordinator_caps.scope_policy = connect_service::native_media_scope_policy();
        cfg.coordinator_caps.signaling_send_timeout =
            Duration::from_millis(config.limits.request_timeout_ms);
        let adapter = UctpQuicAdapter::new(cfg).await?;
        orchestrator.register(adapter.clone() as Arc<dyn ConnectionAdapter>)?;
        readiness.set(
            "native-control",
            connect_protocol::ReadinessState::Ready,
            "listener-bound",
        );
        let conversation_policy = Some(crate::conversation_policy::Worker::start(service.clone()));
        let server = Self {
            _installation: installation,
            endpoint,
            adapter,
            address,
            websocket_address,
            websocket,
            store,
            service,
            webhook,
            webhook_address,
            http_address,
            http,
            providers,
            conversation_policy,
            voice,
            media_lifecycle: Some(media_lifecycle),
            sip_outbound,
            media_transports,
            sip_address,
            webrtc_address,
            mcp_address,
            mcp,
            mcp_capacity,
        };
        startup.finish();
        Ok(server)
    }
    /// Stop intake, terminate media legs, and drain all owned resources.
    pub async fn shutdown(mut self) -> Result<()> {
        let began = std::time::Instant::now();
        let stage = |phase: &str| {
            tracing::debug!(
                phase,
                elapsed_ms = began.elapsed().as_millis(),
                "server shutdown stage"
            )
        };
        self.adapter.begin_drain();
        stage("intake-closed");
        // Start physical native drain with intake shutdown, so it overlaps the
        // owned facade/peer cleanup rather than adding a second serial deadline.
        self.endpoint.close(0u32.into(), b"server shutdown");
        let mut failures = Vec::new();
        stage("mcp");
        if let Some(mcp) = self.mcp.take() {
            if let Err(error) = mcp.shutdown().await {
                failures.push(error.to_string());
            }
        }
        stage("voice");
        if let Some(voice) = self.voice.take() {
            if let Err(error) = voice.shutdown().await {
                failures.push(error.to_string());
            }
        }
        stage("webhook");
        if let Some(webhook) = self.webhook.take() {
            if let Err(error) = webhook.shutdown().await {
                failures.push(error.to_string());
            }
        }
        stage("http");
        if let Some(http) = self.http.take() {
            if let Err(error) = http.shutdown().await {
                failures.push(error.to_string());
            }
        }
        stage("providers");
        if let Some(policy) = self.conversation_policy.take() {
            if let Err(error) = policy.shutdown().await {
                failures.push(error.to_string());
            }
        }
        if let Some(providers) = self.providers.take() {
            if let Err(error) = providers.shutdown().await {
                failures.push(error.to_string());
            }
        }
        stage("sip-outbound");
        if let Some(sip_outbound) = self.sip_outbound.take() {
            if let Err(error) = sip_outbound.shutdown().await {
                failures.push(error.to_string());
            }
        }
        stage("media-lifecycle");
        if let Some(media_lifecycle) = self.media_lifecycle.take() {
            if let Err(error) = media_lifecycle.shutdown().await {
                failures.push(error.to_string());
            }
        }
        stage("media-transports");
        self.media_transports.shutdown(&mut failures).await;
        // Session shutdown owns the shared Core. Drain prepared outbound
        // connections and lifecycle workers once, under its absolute deadline.
        stage("session-journal");
        if let Err(error) = self.service.drain_canonical_runtime().await {
            failures.push(format!("Session journal drain failed ({})", error.code));
        }
        stage("websocket");
        if let Some(websocket) = self.websocket.take() {
            if let Err(error) = websocket.shutdown().await {
                failures.push(error.to_string());
            }
        }
        stage("quic-idle");
        if tokio::time::timeout(Duration::from_secs(5), self.endpoint.wait_idle())
            .await
            .is_err()
        {
            tracing::warn!(
                open_connections = self.endpoint.open_connections(),
                "Native endpoint protocol drain exceeded five seconds"
            );
            failures.push("QUIC shutdown exceeded 5 seconds".into());
        }
        stage("complete");
        anyhow::ensure!(failures.is_empty(), "{}", failures.join("; "));
        Ok(())
    }
}
impl Drop for RunningServer {
    fn drop(&mut self) {
        self._installation.retire();
        self.adapter.begin_drain();
        self.endpoint.close(0u32.into(), b"server dropped");
    }
}
