//! The browser SDK's functions for the application HTTP interface, in real
//! Chrome against a real server. Each function's answer is compared with the
//! same operation sent over plain HTTP by the same caller, refusals included.
//! One test for each group of docs/developer/sdk-http-parity.md, on
//! WebTransport and on WSS.
#![recursion_limit = "256"]
#![allow(clippy::unwrap_used, dead_code)]
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use connect_client::{canonical::CanonicalClientConfig, ClientConfig};
use connect_protocol::{enrollment::*, provisioning::*};
use connect_server::{
    canonical::{CanonicalServerConfig, RunningCanonicalServer},
    cli::init,
    config::ServerConfig,
    hosting::{HttpSurface, HttpsListenerConfig},
};
use connect_store::Scope;
use serde_json::{json, Value};
use std::{path::Path, time::Duration};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
#[path = "support/canonical_listener_fixture.rs"]
mod canonical_listener_fixture;
use canonical_listener_fixture::*;
#[path = "support/installed_sdks.rs"]
mod installed_sdks;
#[path = "support/sdk_http_browser/mod.rs"]
mod sdk_http_browser;

/// The installation while no server runs on it: what a preparing step gets.
/// `config` names its state, and the step may put another copy in place.
struct Stopped<'a> {
    config: &'a mut CanonicalServerConfig,
    state: &'a Path,
    owner: &'a CanonicalClientConfig,
    peer: &'a ClientConfig,
    administrator: &'a str,
}
/// A step on the stopped installation, before the run's server starts on it.
type Prepare = Box<
    dyn for<'a> FnOnce(
        Stopped<'a>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + 'a>>,
>;

struct Hosted {
    f: Fixture,
    http: reqwest::Client,
}
impl Hosted {
    /// A real server with its HTTPS application listener, WebTransport and
    /// WSS, which all admit the page's origin.
    async fn start(page: &str, prepare: Option<Prepare>) -> Self {
        use chrono::Datelike;
        let origins = vec![page.to_owned()];
        let mut f = Fixture::new("EdDSA", 8).await;
        f.server.shutdown().await.unwrap();
        let mut ca = rcgen::CertificateParams::default();
        ca.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        ca.key_usages = vec![rcgen::KeyUsagePurpose::KeyCertSign];
        ca.distinguished_name
            .push(rcgen::DnType::CommonName, "SDK parity fixture root");
        let issuer =
            rcgen::CertifiedIssuer::self_signed(ca, rcgen::KeyPair::generate().unwrap()).unwrap();
        let mut leaf =
            rcgen::CertificateParams::new(vec!["localhost".into(), "127.0.0.1".into()]).unwrap();
        leaf.distinguished_name
            .push(rcgen::DnType::CommonName, "SDK parity fixture leaf");
        leaf.use_authority_key_identifier_extension = true;
        leaf.extended_key_usages = vec![rcgen::ExtendedKeyUsagePurpose::ServerAuth];
        let today = chrono::Utc::now().date_naive();
        let before = today - chrono::Duration::days(1);
        let after = today + chrono::Duration::days(7);
        leaf.not_before =
            rcgen::date_time_ymd(before.year(), before.month() as u8, before.day() as u8);
        leaf.not_after = rcgen::date_time_ymd(after.year(), after.month() as u8, after.day() as u8);
        let pair = rcgen::KeyPair::generate().unwrap();
        let cert = leaf.signed_by(&pair, &issuer).unwrap();
        std::fs::write(&f.config.certificate, cert.pem()).unwrap();
        std::fs::write(&f.config.private_key, pair.serialize_pem()).unwrap();
        f.config.https = [
            HttpSurface::Application,
            HttpSurface::Administration,
            HttpSurface::Health,
        ]
        .into_iter()
        .map(|surface| HttpsListenerConfig {
            bind: "127.0.0.1:0".parse().unwrap(),
            surface,
            public_origin: None,
            allowed_origins: if surface == HttpSurface::Application {
                origins.clone()
            } else {
                vec![]
            },
            trusted_proxies: vec![],
            telnyx_callbacks: None,
        })
        .collect();
        f.config.webtransport = Some(
            connect_server::canonical_webtransport::CanonicalWebTransportConfig {
                mount_path: "/connect".into(),
                allowed_origins: origins.clone(),
                advertised_url: None,
            },
        );
        f.config.websocket = Some(
            connect_server::canonical_websocket::CanonicalWebSocketConfig {
                bind: "127.0.0.1:0".parse().unwrap(),
                mount_path: "/connect".into(),
                allowed_origins: origins,
                advertised_url: None,
            },
        );
        if let Some(prepare) = prepare {
            prepare(Stopped {
                config: &mut f.config,
                state: f.temp.path(),
                owner: &f.client,
                peer: &f.peer,
                administrator: &f.admin,
            })
            .await;
        }
        f.server = RunningCanonicalServer::start(f.config.clone())
            .await
            .unwrap();
        let root = f.temp.path().join("sdk-parity-root.pem");
        std::fs::write(&root, issuer.pem()).unwrap();
        f.client.trust_certificate = root;
        let mut http = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(7))
            .pool_max_idle_per_host(0)
            .add_root_certificate(reqwest::Certificate::from_pem(issuer.pem().as_bytes()).unwrap());
        // A preparing step may have put a certificate of its own in place
        // (the record address wants a self-signed one in DER form).
        let own = std::fs::read(&f.config.certificate).unwrap();
        if !own.starts_with(b"-----") {
            http = http.add_root_certificate(reqwest::Certificate::from_der(&own).unwrap());
        }
        let http = http.build().unwrap();
        Self { f, http }
    }
    fn url(&self, surface: HttpSurface, path: &str) -> String {
        format!(
            "{}{path}",
            self.f
                .server
                .https_endpoints
                .iter()
                .find(|e| e.surface == surface)
                .unwrap()
                .origin
        )
    }
}
