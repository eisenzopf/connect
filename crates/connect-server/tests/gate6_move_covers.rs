#![recursion_limit = "256"]
//! New tests of device moves, in place of old tests that read retired tables: with sound and picture over WebRTC, and
//! given right after a client fell back from HTTP/3 to WebSocket.
//! Needs --features test-support,fault-injection, CONNECT_GATE6_FFMPEG for the pictures, and RUST_MIN_STACK=67108864.
//! A program of its own, so that the evidence of gate6_canonical_webtransport stays valid.
// Copied imports and helpers that not every test here needs.
#![allow(dead_code, unused_imports)]
#![allow(clippy::unwrap_used)]
#![cfg(all(feature = "test-support", feature = "fault-injection"))]
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use connect_client::{
    canonical::{CanonicalClient, CanonicalClientConfig, CommandScope},
    session_control::{Action, Request},
    ClientConfig,
};
use connect_protocol::{
    connection_control::OfferIntent,
    provisioning::*,
    transitions::{
        HoldTreatment, OutgoingDisposition, RoleScope, TransitionCommand, TransitionIntent,
    },
};
use connect_server::{
    canonical::{CanonicalServerConfig, RunningCanonicalServer},
    cli::init,
    config::ServerConfig,
};
use connect_store::Scope;
use rvoip_auth_core::sig9421::{
    ResolvedVerificationKey, Sig9421Signer, Sig9421Verifier, SignatureVerificationContext,
    StaticKeyResolver,
};
use rvoip_uctp::{
    substrate::{
        observe_native_media_datagram, pack_rtp_datagram, ObservedNativeMediaDatagram, RtpDatagram,
        RtpMediaPayload,
    },
    v2::Envelope,
};
use serde_json::{json, Value};
use std::{
    path::Path,
    sync::{
        atomic::{AtomicU8, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};
use tokio::time::Instant;
#[path = "support/canonical_listener_fixture.rs"]
mod canonical_listener_fixture;
use canonical_listener_fixture::*;

const ORIGIN: &str = "https://browser.fixture.invalid";
const MOUNT: &str = "/connect";
async fn fixture_with_end(algorithm: &str, end: bool) -> Fixture {
    fixture_for(algorithm, end, 8).await
}
/// With room for this many connections.
async fn fixture_for(algorithm: &str, end: bool, connections: usize) -> Fixture {
    let f = if end {
        Fixture::with_native_end_scope(algorithm, connections).await
    } else {
        Fixture::with_native_stream_scope(algorithm, connections).await
    };
    let Fixture {
        temp,
        mut config,
        server,
        mut client,
        peer,
        admin,
        key_revision,
    } = f;
    server.shutdown().await.unwrap();
    config.webtransport = Some(
        connect_server::canonical_webtransport::CanonicalWebTransportConfig {
            mount_path: MOUNT.into(),
            allowed_origins: vec![ORIGIN.into()],
            advertised_url: None,
        },
    );
    let server = RunningCanonicalServer::start(config.clone()).await.unwrap();
    client.endpoint = server.address;
    assert_eq!(
        server.webtransport_url.as_deref(),
        Some(format!("https://{}{MOUNT}", server.address).as_str())
    );
    Fixture {
        temp,
        config,
        server,
        client,
        peer,
        admin,
        key_revision,
    }
}
fn envelope(kind: &str, payload: Value) -> Value {
    json!({"v":2,"type":kind,"id":format!("env_{}",uuid::Uuid::new_v4().simple()),"ts":chrono::Utc::now(),"payload":payload})
}

#[path = "gate6_move_covers/call.rs"]
mod call;

// The helpers of gate6_canonical_transitions, used where they stand. replace_support brings one small test of its own.
#[path = "gate6_move_covers/after_fallback.rs"]
mod after_fallback;
#[path = "support/canonical_native_connections/identities.rs"]
mod canonical_native_connections;
#[path = "behaviour/private_support.rs"]
mod private_support;
#[path = "behaviour/replace_support.rs"]
mod replace_support;
