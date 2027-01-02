//! A public handoff must reach both the journal reservation and the physical
//! Session owner. A Store-only completion cannot satisfy this test.
#![cfg(feature = "test-support")]
#![recursion_limit = "256"]
#![allow(clippy::unwrap_used)]
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use connect_client::{
    canonical::{CanonicalClient, CanonicalClientConfig},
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
use rvoip_uctp::substrate::{
    observe_native_media_datagram, pack_rtp_datagram, ObservedNativeMediaDatagram, RtpDatagram,
    RtpMediaPayload,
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
#[path = "support/canonical_native_connections/identities.rs"]
mod canonical_native_connections;
#[path = "behaviour/private_support.rs"]
#[allow(dead_code)]
mod private_support;
#[path = "behaviour/replace_support.rs"]
#[allow(dead_code)]
mod replace_support;
use private_support::*;

use replace_support::SESSION;

const AGENT_PRIVATE: u8 = 0x22;
const CONSULTANT_PRIVATE: u8 = 0x44;
const NEW_SPEAKER: u8 = 0x64;

/// Count actual decoded RTP payloads, not an offer, a local send or a
/// notification. Reject any private speech released to the retained caller.
async fn heard(client: &CanonicalClient, wanted: u8, forbidden: &[u8]) {
    let mut reader = client.claim_native_datagrams().unwrap();
    let mut count = 0;
    while count < 20 {
        let bytes = match reader.receive().await {
            Ok(bytes) => bytes,
            Err(connect_client::ClientError::Timeout) => continue,
            Err(error) => panic!("RTP reader for {wanted:#x}: {error:?}"),
        };
        if let Ok(ObservedNativeMediaDatagram::Rtp(packet)) = observe_native_media_datagram(&bytes)
        {
            let payload = packet.rtp.into_packet().payload;
            if let Some(&mark) = payload.first() {
                assert!(
                    !forbidden.contains(&mark),
                    "private speech escaped: {mark:#x}"
                );
                if mark == wanted {
                    count += 1;
                }
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_heard_private_consultation_transfers_the_same_call() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_test_writer()
        .try_init();
    let mut call = replace_support::call().await;
    let (mut desk, mut consultant) = Desk::new(&mut call).await;
    // A separately enrolled, signed controlling device of the same agent.
    // Only receipt reads use this credential over HTTP.
    let mut scope = Scope::collaboration(vec!["*".into()]);
    scope
        .operations
        .extend(["session.handoff".into(), "operation.get".into()]);
    let config = canonical_native_connections::party_with_scope(
        &call.f,
        &call.f.client.identity_id,
        223,
        vec!["audio".into()],
        scope,
    );
    let mut http = replace_support::http_as(&call.f, &config.credential).await;
    let mut signed = CanonicalClient::open(config).await.unwrap();
    let service = &call.f.server.service;
    let caller = AtomicU8::new(0x33);
    let agent = AtomicU8::new(0x11);
    let incoming = AtomicU8::new(CONSULTANT_PRIVATE);
    let epoch = Instant::now() + Duration::from_millis(20);
    let story = async {
        let leg = desk
            .consult(&call, &mut consultant, "consult", "consulted")
            .await;
        let follow = async {
            desk.settled(&call, "consult").await;
            agent.store(AGENT_PRIVATE, Ordering::Release);
            tokio::time::timeout(Duration::from_secs(5), async {
                tokio::join!(
                    heard(&consultant, AGENT_PRIVATE, &[]),
                    heard(&call.old, CONSULTANT_PRIVATE, &[]),
                );
            })
            .await
            .expect("no duplex private speech");
            let phase = || {
                service
                    .live_consultation_for_test(SESSION, &leg.record)
                    .unwrap()
                    .map(|(state, _)| state)
            };
            assert_eq!(phase(), Some("private"));

            let mut decisions = service
                .switch_faults_for_test()
                .unwrap()
                .watch_consultations();
            // Use a fresh public marker only after publication. In between
            // the speaker sends neutral audio on the same SSRC, since the
            // physical switch can precede its report.
            incoming.store(0x54, Ordering::Release);
            let command = desk.handoff_command(&call, &leg, "handoff").await;
            let accepted = signed.transition(command.clone()).await.unwrap();
            let admission = serde_json::to_value(accepted).unwrap();
            let record = admission["record_id"].as_str().unwrap();
            assert_eq!(admission["operation_id"], command.operation_id);
            assert_eq!(admission["command_type"], "session.handoff");
            assert_ne!(leg.record, record);
            assert_ne!(record, command.operation_id);
            // All three decisions belong to this particular consultation.
            // Reaching the Store's first admission alone isn't enough.
            // The media worker carries the durable decision asynchronously.
            // It and the owner-turn observation may arrive in either order.
            let mut starts = std::collections::BTreeSet::from([
                "ORCH-HANDOFF/begin-linked-heard",
                "ORCH-HANDOFF/begin-linked-ephemeral-heard",
            ]);
            tokio::time::timeout(Duration::from_secs(10), async {
                while let Some((original, row)) = decisions.recv().await {
                    assert_eq!(original, leg.record);
                    if row == "ORCH-CONSULT/handoff-published" {
                        assert!(starts.is_empty(), "missing admission: {starts:?}");
                        return;
                    }
                    assert!(starts.remove(row), "unexpected/duplicate decision: {row}");
                }
                panic!("decision stream closed before publication");
            })
            .await
            .expect("no handoff publication");
            assert_eq!(phase(), None);
            let done = replace_support::wait_state(
                (&call.f, &call.f.client.identity_id),
                &mut http,
                &call.cid,
                Some(PRIMARY),
                &command.operation_id,
                &["completed"],
                Duration::from_secs(20),
            )
            .await;
            assert_eq!(done["record_id"], record);
            let replay = signed.transition(command).await.unwrap();
            assert_eq!(serde_json::to_value(replay).unwrap(), done);
            // The replay must leave the successor audible on the same call.
            incoming.store(NEW_SPEAKER, Ordering::Release);
            decisions
        };
        let (mut decisions, ()) = tokio::select! {
            result = async {
                tokio::join!(
                    follow,
                    heard(&call.retained, NEW_SPEAKER, &[AGENT_PRIVATE, CONSULTANT_PRIVATE]),
                )
            } => result,
            () = speaker(&consultant, leg.handle, &incoming, epoch) => unreachable!(),
        };
        assert!(
            matches!(
                decisions.try_recv(),
                Err(tokio::sync::mpsc::error::TryRecvError::Empty)
            ),
            "replay started another switch or lost its observer"
        );
    };
    tokio::select! {
        result = tokio::time::timeout(Duration::from_secs(45), story) =>
            result.expect("linked handoff never delivered the successor's speech"),
        () = speaker(&call.retained, call.retained_handle, &caller, epoch) => unreachable!(),
        () = speaker(&call.old, call.old_handle, &agent, epoch) => unreachable!(),
    }
    let _ = signed.shutdown().await;
    let _ = consultant.shutdown().await;
    let _ = call.old.shutdown().await;
    let _ = call.retained.shutdown().await;
    call.f.server.shutdown().await.unwrap();
}
