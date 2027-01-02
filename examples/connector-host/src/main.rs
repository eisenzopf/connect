// Checking the future that `serve_canonical` returns makes the compiler evaluate auto traits
// through the telephone stack's nested SIP message types, deeper than its default limit of 128.
// Without this line a release build stops with "overflow evaluating the requirement
// `rvoip_sip_core::types::via::ViaHeader: Sync`". The server's own `main.rs` sets the same limit.
#![recursion_limit = "256"]
//! A server program that carries one contributed message connector.
//!
//! `connect serve` runs only the connectors compiled into it. A contributor
//! who writes a connector builds a program like this one: it names the
//! connector and calls the same function `connect serve` calls. The
//! installation is made by `connect init`, and its `server.toml` names the
//! connector's account, endpoint and routes under `[provider_messages]`.
//!
//! ```sh
//! cargo run --release --locked --manifest-path examples/connector-host/Cargo.toml -- \
//!   --config state/server.toml --fixture state/provider.json
//! ```
//!
//! This package depends on the server crate as any program outside the
//! workspace does, so it carries no test feature. The server crate also
//! builds this file as its example `connector_host`, for its own tests.
use anyhow::{bail, Context, Result};
use connect_connector_template::LocalProvider;
use connect_server::{canonical::CanonicalConnectors, cli::serve::serve_canonical};
use std::{path::PathBuf, sync::Arc};

#[tokio::main]
async fn main() -> Result<()> {
    // Logs go to standard error, as with `connect serve`.
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "connect_server=info".into()),
        )
        .init();
    let mut config = None;
    let mut fixture = None;
    let mut http_bind = None;
    let mut arguments = std::env::args().skip(1);
    while let Some(name) = arguments.next() {
        let value = arguments
            .next()
            .with_context(|| format!("{name} needs a value"))?;
        match name.as_str() {
            "--config" => config = Some(PathBuf::from(value)),
            "--fixture" => fixture = Some(PathBuf::from(value)),
            "--http-bind" => http_bind = Some(value.parse().context("--http-bind")?),
            _ => bail!("Unknown argument {name}"),
        }
    }
    let config = config.context("--config <server.toml> is required")?;
    let fixture = fixture.context("--fixture <provider.json> is required")?;
    // The template keeps its stand-in provider's ledger in this file. A real
    // connector opens its provider client here instead.
    let connector = LocalProvider::open_fixture(fixture)
        .map_err(|failure| anyhow::anyhow!("Connector did not open: {failure:?}"))?;
    serve_canonical(
        &config,
        http_bind,
        CanonicalConnectors {
            messages: Some(vec![Arc::new(connector)]),
            ..Default::default()
        },
    )
    .await
}
