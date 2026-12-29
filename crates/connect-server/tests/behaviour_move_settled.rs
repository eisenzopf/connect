//! YAML-281. A restored call still has its agent while a genuine change of
//! device is preparing. Losing that agent before the new device connects
//! must settle the move and tell the retained caller that they are alone.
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

use connect_store::{StoreChange, StoreChangeSignal};
use tokio::sync::mpsc;
use tokio::time::timeout;

const MOVE: &str = "move-while-returning";
const SOON: Duration = Duration::from_secs(8);

/// The notification only wakes the authorized read below. An accepted
/// operation without a prepared native endpoint is not sufficient evidence.
struct Preparation {
    owner: String,
    ready: mpsc::Sender<String>,
}
impl StoreChangeSignal for Preparation {
    fn changed(&self, change: &StoreChange) {
        if let StoreChange::Operation(row) = change {
            if row.owner_id == self.owner
                && row.operation_id == MOVE
                && row.state == "preparing"
                && row.progress
            {
                let _ = self.ready.try_send(row.record_id.clone());
            }
        }
    }
}

async fn decided(
    observations: &mut mpsc::Receiver<(String, &'static str)>,
    consultation: &str,
    expected: &str,
) {
    let (id, row) = timeout(SOON, observations.recv())
        .await
        .unwrap_or_else(|_| panic!("missing {expected}"))
        .expect("decision source closed");
    assert_eq!(id, consultation);
    assert_eq!(row, expected);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_departing_agent_with_a_pending_move_leaves_the_caller_alone_after_return() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_test_writer()
        .try_init();

    let mut call = replace_support::call().await;
    let (desk, mut consultant) = Desk::new(&mut call).await;
    let service = &call.f.server.service;
    let store = &call.f.server.store;
    let owner = &call.f.client.identity_id;
    // The controller remains authorized when the speaking device leaves.
    let mut scope = Scope::collaboration(vec!["*".into()]);
    scope.operations.extend(
        [
            "session.consult",
            "session.consult.return",
            "connection.replace",
            "operation.get",
        ]
        .map(str::to_owned),
    );
    let control = canonical_native_connections::party_with_scope(
        &call.f,
        owner,
        223,
        vec!["audio".into()],
        scope,
    );
    let mut http = replace_support::http_as(&call.f, &control.credential).await;
    let mut signed = CanonicalClient::open(control).await.unwrap();
    let (_, endpoint) = replace_support::replacement_device(&call.f, 230);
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
    let mut events = service
        .switch_faults_for_test()
        .unwrap()
        .watch_consultations();
    let epoch = Instant::now() + Duration::from_millis(20);
    let caller = AtomicU8::new(0x33);
    let agent = AtomicU8::new(0x11);
    let private = AtomicU8::new(0x44);
    let open = async {
        let consult = desk.request(&call, "consult").await;
        let accepted = signed.transition(consult.clone()).await.unwrap();
        let record = accepted.record_id.unwrap().as_str().to_owned();
        let asked = Asked { consult, record };
        let offered = Desk::claim(&call, &mut consultant, &asked, "consulted").await;
        offered.answer(&mut consultant).await.unwrap();
        let leg = desk.leg(offered, Value::Null);
        let done = tokio::select! {
            result = replace_support::wait_state((&call.f, owner), &mut http, &call.cid,
                Some(PRIMARY), "consult", &["completed"], Duration::from_secs(20)) => result,
            () = speaker(&consultant, leg.handle, &private, epoch) => unreachable!(),
        };
        assert_eq!(done["record_id"], leg.record);
        leg
    };
    let leg = tokio::select! {
        leg = open => leg,
        () = speaker(&call.retained, call.retained_handle, &caller, epoch) => unreachable!(),
        () = speaker(&call.old, call.old_handle, &agent, epoch) => unreachable!(),
    };
    let phase = || {
        service
            .live_consultation_for_test(SESSION, &leg.record)
            .unwrap()
            .map(|(state, _)| state)
    };
    for row in [
        "ORCH-CONSULT/session.consult-durable",
        "ORCH-CONSULT/consult.reserved",
        "ORCH-CONSULT/consult.prepared",
        "ORCH-CONSULT/applied-parties-present",
    ] {
        decided(&mut events, &leg.record, row).await;
    }
    assert_eq!(phase(), Some("private"));
    assert!(alone().is_empty());

    // The first pause holds Core's actual successful answer after dropping
    // its readers. The second holds the return's topology write, so its new
    // revision cannot invalidate the move before the real endpoint loss.
    let report = service
        .pause_consultation_report_for_test(&leg.record, true)
        .unwrap();
    let recording = service
        .pause_canonical_private_return_recording_for_test("return")
        .unwrap();
    let command = desk.return_command(&call, &leg, "return").await;
    let returning = signed.transition(command).await.unwrap();
    let return_record = returning.record_id.unwrap();
    timeout(SOON, report.entered())
        .await
        .expect("no actual Core restore");
    decided(&mut events, &leg.record, "ORCH-RETURN/begin").await;
    assert_eq!(phase(), Some("restoring"));

    let (ready, mut progress) = mpsc::channel(1);
    let wake: Arc<dyn StoreChangeSignal> = Arc::new(Preparation {
        owner: owner.clone(),
        ready,
    });
    store.register_store_changes(&wake).unwrap();
    let moving = replace_support::command(
        &call,
        MOVE,
        &endpoint,
        replace_support::topology_revision(&call).await,
    );
    let submitted = signed.transition(moving).await.unwrap();
    let record = submitted.record_id.unwrap();
    assert_ne!(record, return_record);
    if let Ok(hint) = timeout(SOON, progress.recv()).await {
        assert_eq!(hint.expect("closed preparation signal"), record.as_str());
    }
    let observed = http
        .request_value(
            "operation.get",
            json!({"operation_id":MOVE}),
            replace_support::scope(&call.cid, Some(PRIMARY), None),
        )
        .await
        .unwrap();
    observed.ack().unwrap();
    assert_eq!(observed.frames.len(), 2);
    let frame = &observed.frames[0];
    assert_eq!(frame.kind(), "operation.updated");
    let pending = &frame.original()["payload"];
    assert_eq!(pending["operation_id"], MOVE);
    assert_eq!(pending["record_id"], record.as_str());
    assert_eq!(pending["state"], "preparing");
    assert_eq!(pending["native_replacement_prepared"], true);

    report.release();
    timeout(SOON, recording.entered())
        .await
        .expect("return not awaiting recording");
    decided(&mut events, &leg.record, "ORCH-RETURN/restored-with-agent").await;
    // Public is retained only while this agent's move is still pending.
    assert_eq!(phase(), Some("public"));
    assert!(alone().is_empty());
    // Serialize the competing preparation refusal, never the physical
    // departure. The signed incumbent closes the real QUIC connection.
    // Only the server's confirmed release can retire its exact attachment.
    let losing_device = service.while_native_refusal_held_for_test(record.as_str(), async {
        call.old.close();
        decided(
            &mut events,
            &leg.record,
            "ORCH-CONSULT/move-settled-remote-alone",
        )
        .await;
        assert_eq!(phase(), None);
    });
    tokio::select! {
        biased;
        () = recording.left() => panic!("return recording raced the departure"),
        () = losing_device => {}
    }
    recording.release();
    let done = replace_support::wait_state(
        (&call.f, owner),
        &mut http,
        &call.cid,
        Some(PRIMARY),
        "return",
        &["completed"],
        Duration::from_secs(20),
    )
    .await;
    assert_eq!(done["record_id"], return_record.as_str());
    let failed = replace_support::wait_state(
        (&call.f, owner),
        &mut http,
        &call.cid,
        Some(PRIMARY),
        MOVE,
        &["failed"],
        Duration::from_secs(20),
    )
    .await;
    assert_eq!(failed["record_id"], record.as_str());
    assert_eq!(alone(), [call.peer_participant.clone()]);
    assert!(matches!(
        events.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));

    let _ = signed.shutdown().await;
    let _ = consultant.shutdown().await;
    let _ = call.old.shutdown().await;
    let _ = call.retained.shutdown().await;
    call.f.server.shutdown().await.unwrap();
}
