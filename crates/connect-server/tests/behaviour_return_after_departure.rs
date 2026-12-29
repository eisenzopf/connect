//! Public consultation returns after a physical departure between durable
//! admission and submission to Core. The chart must distinguish a restored
//! call from one where the caller is now alone.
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

use replace_support::{http_as, scope, wait_state, SESSION};

/// The agent's controller and their speaking device have independent keys.
/// The controller's admitted return stays valid after that device hangs up.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_return_admitted_before_the_agents_device_ends_leaves_the_caller_alone() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_test_writer()
        .try_init();
    let mut call = replace_support::call().await;
    let (mut desk, mut consultant) = Desk::new(&mut call).await;
    let service = &call.f.server.service;
    let store = call.f.server.store.clone();
    let mut decisions = service
        .switch_faults_for_test()
        .unwrap()
        .watch_consultations();
    let observer = store
        .issue(
            &call.f.peer.identity_id,
            Scope::communications(vec!["*".into()]),
            chrono::Utc::now().timestamp() + 600,
        )
        .unwrap();
    let alone = || {
        store
            .session_presence(&observer.id, &call.cid, SESSION)
            .unwrap()
            .into_iter()
            .filter(|p| p.alone)
            .map(|p| p.participant_id)
            .collect::<Vec<_>>()
    };

    let epoch = Instant::now() + Duration::from_millis(20);
    let caller = AtomicU8::new(0x33);
    let agent = AtomicU8::new(0x11);
    let private = AtomicU8::new(0x44);
    let open = async {
        let leg = desk
            .consult(&call, &mut consultant, "consult", "consulted")
            .await;
        tokio::select! {
            () = desk.settled(&call, "consult") => {}
            () = speaker(&consultant, leg.handle, &private, epoch) => unreachable!(),
        }
        leg
    };
    let leg = tokio::select! {
        leg = open => leg,
        () = speaker(&call.retained, call.retained_handle, &caller, epoch) => unreachable!(),
        () = speaker(&call.old, call.old_handle, &agent, epoch) => unreachable!(),
    };
    assert!(
        alone().is_empty(),
        "a caller on hold must not be shown as alone"
    );
    let record = &leg.record;
    let phase = || {
        service
            .live_consultation_for_test(SESSION, record)
            .unwrap()
            .map(|(state, _)| state)
    };
    assert_eq!(phase(), Some("private"));

    // Stop at the real writer's admission boundary. Only the subsequent
    // identical request through HTTP queues the actual physical restore.
    let command = desk.return_command(&call, &leg, "return").await;
    let admitted = tokio::task::spawn_blocking({
        let store = store.clone();
        let key = desk.key.clone();
        let request = command.clone();
        move || store.admit_transition_command(&key, request)
    })
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        admitted.state,
        connect_protocol::transitions::OperationState::Accepted
    );
    assert!(admitted.effects.is_empty());
    assert_eq!(phase(), Some("restoring"));

    let mut device = http_as(&call.f, &call.f.client.credential).await;
    call.old
        .send_value(
            "connection.end",
            json!({"reason_code":1000,"reason":"finished"}),
            scope(&call.cid, Some(PRIMARY), Some("agent-ends")),
        )
        .await
        .unwrap();
    wait_state(
        (&call.f, &call.f.client.identity_id),
        &mut device,
        &call.cid,
        Some(PRIMARY),
        "agent-ends",
        &["completed"],
        Duration::from_secs(10),
    )
    .await;
    assert_eq!(phase(), Some("restoring"));
    let replay = desk.controller.transition(command).await.unwrap();
    assert_eq!(
        serde_json::to_value(replay).unwrap()["record_id"],
        admitted.record_id
    );

    tokio::time::timeout(Duration::from_secs(15), async {
        while let Some((original, row)) = decisions.recv().await {
            if original == *record && row.starts_with("ORCH-RETURN/") && !row.ends_with("/begin") {
                assert_eq!(row, "ORCH-RETURN/restored-remote-alone");
                return;
            }
        }
        panic!("the Session did not report the return");
    })
    .await
    .expect("no decision for this return");
    let done = desk.ended(&call, "return", "completed").await;
    assert_eq!(done["record_id"], admitted.record_id);
    assert_eq!(phase(), None);
    assert_eq!(alone(), [call.peer_participant.clone()]);
    for id in [PRIMARY, leg.connection.as_str()] {
        assert!(store
            .held_origin_for_test(SESSION, id)
            .is_err_and(|e| e.code == "forbidden"));
    }
    let _ = consultant.shutdown().await;
    let _ = call.old.shutdown().await;
    let _ = call.retained.shutdown().await;
    call.f.server.shutdown().await.unwrap();
}
