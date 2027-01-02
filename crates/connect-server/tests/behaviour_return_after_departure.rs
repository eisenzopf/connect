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

#[derive(Clone, Copy)]
enum Departure {
    ConsultantDuringSwitch,
    ConsultantDuringReturn,
    BothDuringReturn,
}

/// Deliver a real signed hang-up and wait independently for the corresponding
/// operation. Sending alone would race the deferred Core answer.
async fn hang_up(
    call: &Fixture,
    cid: &str,
    endpoint: &mut CanonicalClient,
    credential: &str,
    identity: &str,
    connection: &str,
    operation: &str,
) {
    let mut reader = http_as(call, credential).await;
    endpoint
        .send_value(
            "connection.end",
            json!({"reason_code":1000,"reason":"finished"}),
            scope(cid, Some(connection), Some(operation)),
        )
        .await
        .unwrap();
    wait_state(
        (call, identity),
        &mut reader,
        cid,
        Some(connection),
        operation,
        &["completed"],
        Duration::from_secs(10),
    )
    .await;
}

/// Keep the actual Core answer until the Session has processed a departure.
/// A successful switch still completes its own original. Only the Session can
/// decide whether a call remains and who must be isolated first.
async fn after_switch(which: Departure) {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_test_writer()
        .try_init();
    let mut call = replace_support::call().await;
    let (mut desk, mut consultant) = Desk::new(&mut call).await;
    let service = &call.f.server.service;
    let store = call.f.server.store.clone();
    let observer = store
        .issue(
            &call.f.peer.identity_id,
            Scope::communications(vec!["*".into()]),
            chrono::Utc::now().timestamp() + 600,
        )
        .unwrap();
    let returning = !matches!(which, Departure::ConsultantDuringSwitch);
    let epoch = Instant::now() + Duration::from_millis(20);
    let caller = AtomicU8::new(0x33);
    let agent = AtomicU8::new(0x11);
    let private = AtomicU8::new(0x44);
    let prepare = async {
        let offered = desk
            .offer(&call, &mut consultant, "consult", "consulted")
            .await;
        let pause = service
            .pause_consultation_report_for_test(&offered.record, returning)
            .unwrap();
        let leg = desk.join(&call, &mut consultant, offered).await;
        let at_cut = async {
            let record = if returning {
                desk.settled(&call, "consult").await;
                let command = desk.return_command(&call, &leg, "return").await;
                let admitted = desk.controller.transition(command).await.unwrap();
                serde_json::to_value(admitted).unwrap()["record_id"]
                    .as_str()
                    .unwrap()
                    .to_owned()
            } else {
                leg.record.clone()
            };
            tokio::time::timeout(Duration::from_secs(15), pause.entered())
                .await
                .expect("no real Core answer to delay");
            record
        };
        let record = tokio::select! {
            record = at_cut => record,
            () = speaker(&consultant, leg.handle, &private, epoch) => unreachable!(),
        };
        (leg, pause, record)
    };
    let (leg, pause, record) = tokio::select! {
        result = prepare => result,
        () = speaker(&call.retained, call.retained_handle, &caller, epoch) => unreachable!(),
        () = speaker(&call.old, call.old_handle, &agent, epoch) => unreachable!(),
    };
    let phase = || {
        service
            .live_consultation_for_test(SESSION, &leg.record)
            .unwrap()
            .map(|(state, _)| state)
    };
    let waiting = Some(if returning { "restoring" } else { "publishing" });
    assert_eq!(phase(), waiting);
    let mut decisions = service
        .switch_faults_for_test()
        .unwrap()
        .watch_consultations();
    hang_up(
        &call.f,
        &call.cid,
        &mut consultant,
        &desk.config.credential,
        &desk.identity,
        &leg.connection,
        "consultant-ends",
    )
    .await;
    let both = matches!(which, Departure::BothDuringReturn);
    if both {
        hang_up(
            &call.f,
            &call.cid,
            &mut call.old,
            &call.f.client.credential,
            &call.f.client.identity_id,
            PRIMARY,
            "agent-ends",
        )
        .await;
    }
    assert_eq!(phase(), waiting, "loss alone must not guess Core's result");
    pause.release();
    let expected: &[&str] = match which {
        Departure::ConsultantDuringSwitch => &[
            "ORCH-CONSULT/applied-party-gone",
            "ORCH-CONSULT/candidate-isolated",
            "ORCH-CONSULT/hold-ended",
        ],
        Departure::ConsultantDuringReturn => &["ORCH-RETURN/restored-with-agent-consultant-gone"],
        Departure::BothDuringReturn => &["ORCH-RETURN/restored-remote-alone-consultant-gone"],
    };
    tokio::time::timeout(Duration::from_secs(20), async {
        pause.left().await;
        for &row in expected {
            let (original, observed) = decisions.recv().await.expect("consultation decision");
            assert_eq!(original, leg.record);
            assert_eq!(observed, row);
        }
    })
    .await
    .expect("missing Session decision after real Core answer");

    let operation = if returning { "return" } else { "consult" };
    let done = desk.ended(&call, operation, "completed").await;
    assert_eq!(done["record_id"], record);
    assert_eq!(phase(), None);
    let alone = store
        .session_presence(&observer.id, &call.cid, SESSION)
        .unwrap()
        .into_iter()
        .filter(|p| p.alone)
        .map(|p| p.participant_id)
        .collect::<Vec<_>>();
    if both {
        assert_eq!(alone, [call.peer_participant.clone()]);
    } else {
        assert!(alone.is_empty(), "the agent is still connected");
    }
    assert!(store
        .held_origin_for_test(SESSION, &leg.connection)
        .is_err_and(|e| e.code == "forbidden"));
    let _ = consultant.shutdown().await;
    let _ = call.old.shutdown().await;
    let _ = call.retained.shutdown().await;
    call.f.server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn private_switch_report_after_consultant_departure() {
    after_switch(Departure::ConsultantDuringSwitch).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn restore_report_after_consultant_departure() {
    after_switch(Departure::ConsultantDuringReturn).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn restore_report_after_both_departures() {
    after_switch(Departure::BothDuringReturn).await;
}
