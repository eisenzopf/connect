//! Shared ready reporting and shutdown signals for local server commands.
use crate::runtime::RunningServer;
use anyhow::Result;

/// Report bound interfaces without credentials or private state.
pub fn report(server: &RunningServer) {
    #[cfg(unix)]
    if server.telephone_worker().is_some() {
        println!("voice_reconciliation=SIGUSR1 pid={}", std::process::id());
    }
    #[cfg(unix)]
    if server.message_worker().is_some_and(|w| w.checks_status()) {
        println!("message_reconciliation=SIGUSR1 pid={}", std::process::id());
    }
    if let Some(address) = server.webhook_address {
        println!("webhook_only={address}");
    }
    if let Some(address) = server.http_address {
        println!("http_json={address}");
    }
    if let Some(address) = server.mcp_address {
        println!("mcp_streamable_http=http://{address}/mcp");
    }
    println!(
        "ready transport=quic alpn={} profile={} address={} schema={} websocket_parity={}",
        rvoip_uctp::UCTP_RAW_QUIC_ALPN,
        connect_protocol::PROFILE,
        server.address,
        connect_store::SCHEMA_VERSION,
        server
            .websocket_address
            .map(|a| a.to_string())
            .unwrap_or_else(|| "disabled".into())
    );
}

/// Install Unix shutdown handlers before reporting ready. Keeping the handles
/// across setup and serving makes cancellation safe at either boundary.
pub(crate) struct Shutdown {
    #[cfg(unix)]
    interrupt: tokio::signal::unix::Signal,
    #[cfg(unix)]
    terminate: tokio::signal::unix::Signal,
    #[cfg(unix)]
    reconcile: Option<tokio::signal::unix::Signal>,
}
impl Shutdown {
    pub(crate) fn install() -> Result<Self> {
        Ok(Self {
            #[cfg(unix)]
            interrupt: tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())?,
            #[cfg(unix)]
            terminate: tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?,
            #[cfg(unix)]
            reconcile: None,
        })
    }
    // Install the operator signal only when a worker can act on it.
    pub(crate) fn for_server(server: &RunningServer) -> Result<Self> {
        let shutdown = Self::install()?;
        #[cfg(unix)]
        if server.telephone_worker().is_some() || server.message_worker().is_some() {
            let mut shutdown = shutdown;
            shutdown.reconcile = Some(tokio::signal::unix::signal(
                tokio::signal::unix::SignalKind::user_defined1(),
            )?);
            return Ok(shutdown);
        }
        #[cfg(not(unix))]
        let _ = server;
        Ok(shutdown)
    }
    pub(crate) async fn signal(&mut self) -> Result<()> {
        #[cfg(unix)]
        tokio::select! {
            _ = self.interrupt.recv() => {},
            _ = self.terminate.recv() => {},
        }
        #[cfg(not(unix))]
        tokio::signal::ctrl_c().await?;
        Ok(())
    }
    pub(crate) async fn wait(&mut self, server: &RunningServer) -> Result<()> {
        #[cfg(unix)]
        loop {
            tokio::select! { biased;
                _ = self.interrupt.recv() => break,
                _ = self.terminate.recv() => break,
                _ = server.service.readiness.failed() => {
                    tracing::error!("Worker failed; draining server without retrying uncertain work");
                    break;
                }
                Some(()) = async {
                    match self.reconcile.as_mut() {
                        Some(signal) => signal.recv().await,
                        None => std::future::pending().await,
                    }
                } => {
                    if let Some(worker) = server.telephone_worker() {
                        match worker.request_reconciliation() {
                            Ok(count) => tracing::info!(scheduled=count,"Requested telephone reconciliation"),
                            Err(_) => tracing::warn!("Telephone reconciliation is unavailable"),
                        }
                    }
                    check_messages(server.message_worker());
                }
            }
        }
        #[cfg(not(unix))]
        {
            tokio::select! {
                result = tokio::signal::ctrl_c() => result?,
                _ = server.service.readiness.failed() => {}
            }
        }
        Ok(())
    }
}

/// One operator signal asks for one bounded status pass over uncertain messages.
#[cfg(unix)]
fn check_messages(worker: Option<&crate::providers::Worker>) {
    let Some(worker) = worker else { return };
    match worker.request_reconciliation() {
        Ok(()) => tracing::info!("Requested message reconciliation"),
        Err(error) => {
            tracing::warn!(reason = %error, "Message reconciliation is unavailable")
        }
    }
}

/// Serve until shutdown and drain even when registering signal handlers fails.
pub async fn run(server: RunningServer) -> Result<()> {
    let result = async {
        let mut shutdown = Shutdown::for_server(&server)?;
        report(&server);
        shutdown.wait(&server).await
    }
    .await;
    let shutdown = server.shutdown().await;
    result.and(shutdown)?;
    println!("stopped");
    Ok(())
}

/// Everything `connect serve` does: load the installation's configuration,
/// start the server and serve until an operator signal or a failure stops it.
/// `connectors` holds the adapters the program's owner compiled in; the
/// shipped program passes none. A host program with its own adapters calls
/// this one function and so has the same signals, reload and clean stop.
pub async fn serve_canonical(
    config: &std::path::Path,
    http_bind: Option<std::net::SocketAddr>,
    connectors: crate::canonical::CanonicalConnectors,
) -> Result<()> {
    let mut config = crate::canonical::CanonicalServerConfig::load(config)?;
    if let Some(address) = http_bind {
        config.http_bind = Some(address);
    }
    // Start-up holds large futures; keep them off the caller's stack.
    let server = Box::pin(
        crate::canonical::RunningCanonicalServer::start_with_connectors(config, connectors),
    )
    .await?;
    run_canonical(server).await
}

/// Run the signed canonical listener with owned shutdown on signals/failure.
pub async fn run_canonical(server: crate::canonical::RunningCanonicalServer) -> Result<()> {
    let result = async {
        let mut shutdown = Shutdown::install()?;
        #[cfg(unix)]
        let mut reload=tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup())?;
        #[cfg(unix)]
        if server.provider_voice_worker().is_some() || server.provider_message_worker().is_some() {
            shutdown.reconcile = Some(tokio::signal::unix::signal(
                tokio::signal::unix::SignalKind::user_defined1(),
            )?);
        }
        println!("ready transport=quic alpn={} profile=connect/2 address={} schema={}",
            std::str::from_utf8(rvoip_uctp::v2::RAW_QUIC_ALPN).unwrap_or("invalid"), server.address, connect_store::SCHEMA_VERSION);
        if let Some(path) = server.ephemeral_operator_config() {
            println!("ephemeral_operator_config={}", path.display());
        }
        #[cfg(unix)]
        if server.provider_message_worker().is_some_and(|w| w.checks_status()) {
            println!("message_reconciliation=SIGUSR1 pid={}", std::process::id());
        }
        if let Some(address)=server.http_address { println!("http_json={address}"); }
        if let Some(address)=server.mcp_address { println!("mcp_streamable_http=http://{address}/mcp"); }
        for endpoint in &server.https_endpoints {
            println!("https_surface={:?} origin={} address={}",endpoint.surface,endpoint.origin,endpoint.address);
        }
        if let Some(url)=&server.webtransport_url {println!("webtransport={url}");}
        if let Some(url)=&server.websocket_url {println!("websocket={url}");}
        #[cfg(unix)]
        loop {
            tokio::select! { biased;
                _=shutdown.interrupt.recv()=>break,
                _=shutdown.terminate.recv()=>break,
                _=server.service.readiness.failed()=>break,
                Some(()) = async {
                    match shutdown.reconcile.as_mut() {
                        Some(signal) => signal.recv().await,
                        None => std::future::pending().await,
                    }
                } => {
                    if let Some(worker) = server.provider_voice_worker() {
                        match worker.request_reconciliation() {
                            Ok(count) => tracing::info!(profiles=count, "Requested provider voice reconciliation"),
                            Err(_) => tracing::warn!("Provider voice reconciliation is unavailable"),
                        }
                    }
                    check_messages(server.provider_message_worker());
                }
                _=reload.recv()=>match server.reload_tls_certificates().await {
                    Ok(result)=>println!("tls_reload revision={} changed={}",result.revision,result.changed),
                    Err(error)=>tracing::warn!(reason=%error,"TLS reload refused; last valid identity retained"),
                }
            }
        }
        #[cfg(not(unix))]
        tokio::select! { result=tokio::signal::ctrl_c()=>result?, _=server.service.readiness.failed()=>{} }
        Ok(())
    }.await;
    let stopped = server.shutdown().await;
    result.and(stopped)?;
    println!("stopped");
    Ok(())
}
