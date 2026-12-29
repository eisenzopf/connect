//! A signed, linked handoff has physically switched. Hold only its answer,
//! revoke the exact incoming device credential, then release the real
//! report. Neither an ordinary disconnect nor member removal proves this.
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

async fn heard(client: &CanonicalClient, wanted: u8) {
    let mut reader = client.claim_native_datagrams().unwrap();
    let mut count = 0;
    while count < 20 {
        let bytes = reader.receive().await.expect("private audio stopped");
        if let Ok(ObservedNativeMediaDatagram::Rtp(packet)) = observe_native_media_datagram(&bytes)
        {
            if packet.rtp.into_packet().payload.first() == Some(&wanted) {
                count += 1;
            }
        }
    }
}

const REVOKED: u8 = 0x64;

/// Keep reading the retained endpoint after settlement. REVOKED is sent
/// only after the credential has been withdrawn. Pre-fence queued speech
/// cannot be mistaken for a live successor, and a dead reader cannot pass.
async fn still_silent_at_caller(client: &CanonicalClient) {
    let mut reader = client.claim_native_datagrams().unwrap();
    let until = Instant::now() + Duration::from_millis(500);
    loop {
        let Ok(read) = tokio::time::timeout_at(until, reader.receive()).await else {
            return;
        };
        let bytes = read.expect("retained endpoint disappeared");
        if let Ok(ObservedNativeMediaDatagram::Rtp(packet)) = observe_native_media_datagram(&bytes)
        {
            if let Some(&mark) = packet.rtp.into_packet().payload.first() {
                assert!(
                    ![REVOKED, CONSULTANT_PRIVATE, AGENT_PRIVATE].contains(&mark),
                    "unauthorized speech at the retained caller: {mark:#x}"
                );
            }
        }
    }
}

async fn revoke_successor(caller_left: bool) {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_test_writer()
        .try_init();
    let mut call = replace_support::call().await;
    let (mut desk, mut consultant) = Desk::new(&mut call).await;
    // A separately enrolled, signed controlling device of the same agent.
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
    let credential = config.credential.clone();
    let mut signed = CanonicalClient::open(config).await.unwrap();
    let service = &call.f.server.service;
    let caller = AtomicU8::new(0x33);
    let agent = AtomicU8::new(0x11);
    let incoming = AtomicU8::new(CONSULTANT_PRIVATE);
    let epoch = Instant::now() + Duration::from_millis(20);
    let story = async {
        heard(&call.retained, 0x11).await;
        let leg = desk
            .consult(&call, &mut consultant, "consult", "consulted")
            .await;
        let follow = async {
            desk.settled(&call, "consult").await;
            agent.store(AGENT_PRIVATE, Ordering::Release);
            tokio::time::timeout(Duration::from_secs(5), async {
                tokio::join!(
                    heard(&consultant, AGENT_PRIVATE),
                    heard(&call.old, CONSULTANT_PRIVATE),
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

            let fenced = service
                .handoff_admission_fence_for_test(SESSION, &desk.target, &leg.connection)
                .expect("no unique live Session admission for the consultant");
            assert!(!fenced());
            let pause = service
                .pause_canonical_replacement_projection_for_test(&format!(
                    "linked-handoff-report:{}",
                    leg.record
                ))
                .unwrap();
            let mut decisions = service
                .switch_faults_for_test()
                .unwrap()
                .watch_consultations();
            incoming.store(0x54, Ordering::Release);
            let command = desk.handoff_command(&call, &leg, "handoff").await;
            let accepted = signed.transition(command.clone()).await.unwrap();
            let admission = serde_json::to_value(accepted).unwrap();
            let record = admission["record_id"].as_str().unwrap();
            assert_eq!(admission["operation_id"], command.operation_id);
            assert_eq!(admission["command_type"], "session.handoff");
            assert_ne!(leg.record, record);
            tokio::time::timeout(Duration::from_secs(10), pause.entered())
                .await
                .expect("no real handoff publication");
            let mut starts = std::collections::BTreeSet::from([
                "ORCH-HANDOFF/begin-linked-heard",
                "ORCH-HANDOFF/begin-linked-ephemeral-heard",
            ]);
            while !starts.is_empty() {
                let (original, row) = decisions.recv().await.unwrap();
                assert_eq!(original, leg.record);
                assert!(starts.remove(row), "unexpected decision {row}");
            }
            assert_eq!(phase(), Some("committing"));
            if caller_left {
                // Only the retained remote leaves. The successor device is
                // still connected and has its full membership at this point.
                call.retained.close();
                let (original, row) = decisions.recv().await.unwrap();
                assert_eq!(original, leg.record);
                assert_eq!(row, "ORCH-CONSULT/remote-fenced");
                assert_eq!(phase(), Some("committing"));
            }

            assert!(
                !fenced(),
                "caller departure revoked the unrelated successor"
            );
            // The enrolled consultant stays a member. Revoke only their
            // device key through the real durable credential writer.
            let store = call.f.server.store.clone();
            let admin = call.f.admin.clone();
            let token = desk.config.credential.clone();
            tokio::task::spawn_blocking(move || {
                let actor = store.authenticate(&admin).unwrap();
                let device = store.authenticate(&token).unwrap().credential_id;
                store.revoke(&actor, &device).unwrap();
                assert!(store.authenticate(&token).is_err());
            })
            .await
            .unwrap();
            assert!(fenced(), "revocation did not reach the original admission");
            incoming.store(REVOKED, Ordering::Release);
            assert_eq!(phase(), Some("committing"));
            assert!(matches!(
                decisions.try_recv(),
                Err(tokio::sync::mpsc::error::TryRecvError::Empty)
            ));
            pause.release();
            pause.left().await;
            let (original, row) = tokio::time::timeout(Duration::from_secs(5), decisions.recv())
                .await
                .expect("missing handoff decision")
                .unwrap();
            assert_eq!(original, leg.record);
            let expected = if caller_left {
                "ORCH-CONSULT/handoff-revoked-at-cut"
            } else {
                "ORCH-CONSULT/handoff-revoked-at-cut-remote-live"
            };
            assert_eq!(row, expected);
            assert_eq!(phase(), None);

            // contracts/connection-handoff.md requires the proven switch
            // to complete even though its new speaker is now fenced.
            let done = replace_support::wait_state(
                (&call.f, &call.f.client.identity_id),
                &mut http,
                &call.cid,
                Some(PRIMARY),
                &command.operation_id,
                &["completed"],
                Duration::from_secs(15),
            )
            .await;
            assert_eq!(done["record_id"], record);
            assert_eq!(done["command_type"], "session.handoff");
            assert_eq!(
                done["result"]["admitted_connection_ids"],
                json!([leg.connection])
            );
            assert_eq!(done["result"]["retained_connection_ids"], json!([REMOTE]));
            let replay = signed.transition(command.clone()).await.unwrap();
            assert_eq!(serde_json::to_value(replay).unwrap(), done);
            assert!(fenced(), "replay revived the withdrawn credential");
            if !caller_left {
                still_silent_at_caller(&call.retained).await;
            }
            // The wire status does not expose effects. Read this same
            // record with the issuing credential through the Store API.
            let store = call.f.server.store.clone();
            let operation_id = command.operation_id.clone();
            let receipt = tokio::task::spawn_blocking(move || {
                let key = store.authenticate(&credential).unwrap().credential_id;
                store
                    .execute_operation_action(
                        &key,
                        connect_protocol::transitions::OperationAction::Get { operation_id },
                    )
                    .unwrap()
            })
            .await
            .unwrap();
            assert_eq!(receipt.record_id, record);
            assert_eq!(receipt.state.as_str(), "completed");
            assert_eq!(done["revision"], receipt.revision);
            assert_eq!(receipt.result.as_ref(), Some(&done["result"]));
            assert_eq!(receipt.effects.len(), 1);
            let effect = &receipt.effects[0];
            assert_eq!(effect.provider, "native-handoff");
            assert_eq!(effect.correlation_key, record);
            assert_eq!(effect.attempt, 1);
            assert_eq!(effect.state.as_str(), "confirmed");
            assert!(matches!(
                decisions.try_recv(),
                Err(tokio::sync::mpsc::error::TryRecvError::Empty)
            ));
        };
        tokio::select! {
            () = follow => {}
            () = speaker(&consultant, leg.handle, &incoming, epoch) => unreachable!(),
        }
    };
    tokio::select! {
        result = tokio::time::timeout(Duration::from_secs(45), story) =>
            result.expect("handoff with revoked successor did not finish"),
        () = speaker(&call.retained, call.retained_handle, &caller, epoch) => unreachable!(),
        () = speaker(&call.old, call.old_handle, &agent, epoch) => unreachable!(),
    }
    let _ = signed.shutdown().await;
    let _ = consultant.shutdown().await;
    let _ = call.old.shutdown().await;
    let _ = call.retained.shutdown().await;
    call.f.server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn signed_handoff_credential_revocation_at_cut_with_the_caller_gone() {
    revoke_successor(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn signed_handoff_credential_revocation_at_cut_with_the_caller_present() {
    revoke_successor(false).await;
}
