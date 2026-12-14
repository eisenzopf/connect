#![recursion_limit = "256"]
#![cfg(feature = "test-support")]
#![allow(dead_code)]
//! Isolated Store and durable worker trace on one signed receiver. No other
//! tests share its process-wide counters or alter the subscription program.
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use connect_client::{
    canonical::CanonicalClientConfig,
    sdk::{
        self, Client, ConversationPolicy, Direction, Medium, MutationOptions,
        NativeReconciliationPhase as Phase, NonEmpty, RequestOptions, StreamSelector,
    },
    ClientConfig,
};
use connect_protocol::provisioning::*;
use connect_server::{
    canonical::{CanonicalServerConfig, RunningCanonicalServer},
    cli::init,
    config::ServerConfig,
};
use connect_store::native_handoff_pilot_for_test::{statement_probe, PilotRun};
use connect_store::Scope;
use serde_json::json;
use std::{path::Path, time::Duration};
use tokio::time::Instant;

#[path = "support/canonical_listener_fixture.rs"]
mod canonical_listener_fixture;
use canonical_listener_fixture::*;
#[path = "support/canonical_native_connections/identities.rs"]
mod identities;
#[path = "support/sdk_handles/media_checks.rs"]
mod media;
#[path = "support/sdk_handles/selection_packets.rs"]
mod packets;
use packets::{drain, receive, revision, send, stream};
#[path = "behaviour/session_future_room.rs"]
mod room;
use room::one;

const CAMERA: &str = "later-camera";

fn options() -> RequestOptions {
    RequestOptions::new(Duration::from_secs(10)).unwrap()
}

fn mutation(id: &str) -> MutationOptions {
    MutationOptions {
        operation_id: id.parse().unwrap(),
        request: options(),
        extensions: None,
    }
}

async fn next_commit(
    target: &sdk::Connection,
    subscriber: &Client,
    selector: &sdk::OperationSnapshot,
    prior: Option<&sdk::OperationKey>,
) -> (sdk::OperationKey, sdk::StreamSelectionReceipt) {
    let until = Instant::now() + Duration::from_secs(8);
    loop {
        let current = target.native_reconciliation().unwrap();
        if let Some(hint) = &current {
            if hint.phase == Phase::Recorded && Some(&hint.key) != prior {
                assert!(hint.bindings_adopted);
                assert_eq!(hint.subscription_record_id, selector.record_id);
                assert_eq!(hint.key.scope, selector.key.scope);
                let observed = hint.operation(subscriber).wait(options()).await.unwrap();
                assert_eq!(observed.snapshot.key, hint.key);
                assert_eq!(observed.snapshot.record_id, hint.record_id);
                assert!(observed.snapshot.record_id.is_some());
                return (observed.snapshot.key, observed.value);
            }
        }
        assert!(
            Instant::now() < until,
            "missing next materialization after {prior:?}, current {current:?}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

fn camera_handle(value: &sdk::StreamSelectionReceipt) -> u16 {
    value
        .bindings
        .as_ref()
        .unwrap()
        .iter()
        .find(|b| {
            b.parameters.id.as_str() == CAMERA
                && b.parameters.medium == Medium::Video
                && b.parameters.direction == Direction::Recvonly
        })
        .unwrap()
        .parameters
        .stream_local_id
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unchanged_selector_is_idle_then_a_camera_and_its_new_publisher_both_commit() {
    let pilot = PilotRun::start();
    let probe = statement_probe::Probe::start();
    let f = Fixture::with_native_end_scope("EdDSA", 16).await;
    let (publisher, sending, subscriber, receiving) = room::open(&f).await;
    let (source, target, participant) = room::peers(&sending, &receiving).await;
    f.server
        .store
        .check_native_handoff_pilot_sql_tracing_for_test()
        .unwrap();
    let calibration = pilot.report();
    assert!(
        calibration.calibrated && calibration.traced_writers > 0 && calibration.traced_readers > 0
    );
    assert_eq!(
        calibration.connection_read_canaries,
        calibration.traced_writers + calibration.traced_readers
    );
    assert!(probe.take().statements > 0);
    pilot.reset_after_calibration();
    let original = target
        .subscribe(
            one(StreamSelector::Participant {
                participant_id: participant.participant_id.clone(),
                kinds: None,
            }),
            revision(1),
            mutation("idle-participant"),
        )
        .await
        .unwrap()
        .wait(options())
        .await
        .unwrap();
    assert_eq!(original.value.stream_revision, revision(2));
    assert!(original.snapshot.record_id.is_some());
    // First prove an actual successful catalog read, not an unstarted observer.
    let until = Instant::now() + Duration::from_secs(3);
    while pilot.mark_instant("session_unchanged_selection").is_none() {
        assert!(
            Instant::now() < until,
            "no empty catalog decision, latest {:?}",
            target.native_reconciliation()
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let before = pilot.report();
    let explicit = probe.take();
    assert!(explicit.commits > 0);
    tokio::time::sleep(Duration::from_millis(600)).await;
    let after = pilot.report();
    let idle = probe.take();
    let store = after.sql.since(before.sql);
    eprintln!("explicit Store {:?} durable {explicit:?}, unchanged reads {}, idle Store {store:?} durable {idle:?}",before.sql,after.marks["session_unchanged_selection"].hits);
    assert!(!after.marks.contains_key("native_reconciliation_policy"));
    assert!(target.native_reconciliation().unwrap().is_none());
    assert_eq!(idle, statement_probe::Counts::default());
    assert_eq!(store.statements, 0);

    let camera = room::publish(&sending, &participant).await;
    let (first, initial) = next_commit(&target, &subscriber, &original.snapshot, None).await;
    assert!(initial.resources_changed);
    assert_eq!(initial.stream_revision, revision(3));
    let handle = camera_handle(&initial);
    assert!(pilot
        .report()
        .marks
        .contains_key("native_reconciliation_policy"));
    // Keep the receiver and its VP8 port. A different physical publisher for
    // the same logical camera still needs a fresh direct routing commit.
    camera
        .end(
            200,
            "change publisher".into(),
            None,
            mutation("first-source-end"),
        )
        .await
        .unwrap()
        .wait(options())
        .await
        .unwrap();
    let again = sending
        .offer_connection(
            "another-camera-source".parse().unwrap(),
            one(stream(CAMERA, Medium::Video, Direction::Sendonly, "vp8")),
            mutation("another-source"),
        )
        .await
        .unwrap()
        .wait(options())
        .await
        .unwrap()
        .value;
    let (second, restored) =
        next_commit(&target, &subscriber, &original.snapshot, Some(&first)).await;
    assert_ne!(first, second);
    assert!(!restored.resources_changed);
    assert_eq!(camera_handle(&restored), handle);
    let voice = source.stream_by_id("voice".parse().unwrap());
    let audio = target.stream_by_id("monitor-audio".parse().unwrap());
    let outgoing = again.stream_by_id(CAMERA.parse().unwrap());
    let incoming = target.stream_by_id(CAMERA.parse().unwrap());
    drain(&audio).await;
    drain(&incoming).await;
    let (_, av) = tokio::join!(
        send(voice, outgoing, 100, Instant::now()),
        receive(audio, incoming, true)
    );
    let loud = media::decoded_audio(f.temp.path(), &av.0);
    let pixels = media::decoded_video(f.temp.path(), &av.1.unwrap());
    eprintln!("new physical source, retained port {handle}, {loud} loud PCMU samples and {pixels} RGB bytes");
    subscriber.close(options()).await.unwrap();
    publisher.close(options()).await.unwrap();
    f.server.shutdown().await.unwrap();
}
