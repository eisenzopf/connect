#![recursion_limit = "256"]
//! A signed participant selector predates its camera. Both clients own real
//! QUIC media. Every receipt and live binding is read through the public SDK.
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
use packets::{audio_only, drain, receive, revision, send, stream};
#[path = "behaviour/session_future_room.rs"]
mod room;
use room::{offer, one};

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

async fn materialize(
    subscriber: &Client,
    target: &sdk::Connection,
    selector: &sdk::OperationSnapshot,
) -> sdk::StreamSelectionReceipt {
    let until = Instant::now() + Duration::from_secs(8);
    let status = loop {
        let observed = target.native_reconciliation().unwrap();
        if let Some(status) = &observed {
            assert_eq!(status.key.scope, selector.key.scope);
            assert_ne!(status.key.operation_id, selector.key.operation_id);
            assert_eq!(status.key.command, "stream.reconcile");
            assert_eq!(status.expected_revision, 2);
            if status.phase == Phase::Recorded {
                break observed.unwrap();
            }
        }
        assert!(
            Instant::now() < until,
            "no recorded reconciliation for {:?} after camera publication, observed {observed:?}, local {:?}",
            selector.record_id, target.native_negotiation().unwrap()
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    assert!(status.bindings_adopted);
    assert_eq!(status.subscription_record_id, selector.record_id);
    assert!(status.record_id.is_some());
    assert_ne!(status.record_id, selector.record_id);
    let completed = status.operation(subscriber).wait(options()).await.unwrap();
    assert_eq!(completed.snapshot.key, status.key);
    assert_eq!(completed.snapshot.record_id, status.record_id);
    assert_eq!(completed.snapshot.state, sdk::OperationState::Completed);
    let receipt = completed.value;
    assert!(receipt.resources_changed);
    assert_eq!(receipt.connection.id(), target.id());
    assert_eq!(receipt.connection_generation, 1);
    assert_eq!(receipt.stream_revision, revision(3));
    let camera = receipt
        .bindings
        .as_ref()
        .unwrap()
        .iter()
        .find(|b| b.parameters.id.as_str() == CAMERA)
        .unwrap();
    assert_eq!(camera.connection_generation, 1);
    assert_eq!(camera.stream_generation, 1);
    assert_eq!(camera.parameters.direction, Direction::Recvonly);
    assert_eq!(camera.parameters.medium, Medium::Video);
    let live = target.native_negotiation().unwrap().unwrap();
    assert_eq!(live.stream_revision, receipt.stream_revision);
    let bound = live
        .streams
        .iter()
        .find(|s| s.id.as_str() == CAMERA)
        .unwrap();
    assert!(bound.stream_local_id.is_some());
    assert_eq!(bound.stream_local_id, camera.parameters.stream_local_id);
    assert_eq!(bound.codec, camera.parameters.codec);
    eprintln!(
        "reconcile {:?}, record {:?}, original {:?}",
        status.key.operation_id, status.record_id, selector.record_id
    );
    receipt
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn signed_participant_selection_follows_a_later_camera_and_honors_removal() {
    let f = Fixture::with_native_end_scope("EdDSA", 16).await;
    let (publisher, sending, subscriber, receiving) = room::open(&f).await;
    let source = offer(
        &sending,
        "audio-source",
        one(stream(
            "voice",
            Medium::Audio,
            Direction::Sendonly,
            "g.711-mu",
        )),
    )
    .await;
    let target = offer(
        &receiving,
        "monitor",
        NonEmpty {
            first: stream(
                "monitor-audio",
                Medium::Audio,
                Direction::Recvonly,
                "g.711-mu",
            ),
            rest: vec![stream(
                "monitor-video",
                Medium::Video,
                Direction::Recvonly,
                "vp8",
            )],
        },
    )
    .await;
    let participant = source.refresh(options()).await.unwrap();
    let selector = || {
        one(StreamSelector::Participant {
            participant_id: participant.participant_id.clone(),
            kinds: None,
        })
    };
    let original = target
        .subscribe(selector(), revision(1), mutation("select-participant"))
        .await
        .expect("submit participant selector")
        .wait(options())
        .await
        .expect("selector receipt");
    assert_eq!(
        original.snapshot.key.operation_id.as_str(),
        "select-participant"
    );
    assert_eq!(original.snapshot.key.command, "stream.subscribe");
    let scope = &original.snapshot.key.scope;
    assert_eq!(scope.connection_id.as_ref(), Some(target.id()));
    assert_eq!(scope.session_id.as_ref(), Some(target.session_id()));
    assert_eq!(
        scope.conversation_id.as_ref(),
        Some(target.conversation_id())
    );
    assert_eq!(original.snapshot.state, sdk::OperationState::Completed);
    assert!(original.snapshot.record_id.is_some());
    assert_eq!(original.value.stream_revision, revision(2));
    let before = target.native_negotiation().unwrap().unwrap();
    assert_eq!(before.stream_revision, revision(2));
    assert!(!before.streams.iter().any(|s| s.id.as_str() == CAMERA));
    assert!(target.native_reconciliation().unwrap().is_none());
    let voice = source.stream_by_id("voice".parse().unwrap());
    let monitor = before
        .streams
        .iter()
        .find(|s| s.medium == Medium::Audio && s.direction == Direction::Recvonly)
        .expect("monitor audio binding");
    let audio = target.stream_by_id(monitor.id.clone());
    drain(&audio).await;
    let clock = Instant::now();
    audio_only(voice.clone(), audio.clone(), 0, clock, f.temp.path()).await;
    eprintln!(
        "prior selector {:?} at revision 2 with decoded PCMU, no camera",
        original.snapshot.record_id
    );

    // The SDK must authorize the server's actual new offer using the original
    // record. There is no second subscription between publication and playback.
    let camera = offer(
        &sending,
        "camera-source",
        one(stream(CAMERA, Medium::Video, Direction::Sendonly, "vp8")),
    )
    .await;
    let published = camera.refresh(options()).await.unwrap();
    assert_eq!(published.participant_id, participant.participant_id);
    assert_eq!(published.membership_epoch, participant.membership_epoch);
    assert_ne!(published.id, participant.id);
    eprintln!(
        "new matching camera {:?} at epoch {}",
        published.id, published.membership_epoch
    );
    let receipt = materialize(&subscriber, &target, &original.snapshot).await;
    let camera_tx = camera.stream_by_id(CAMERA.parse().unwrap());
    let camera_rx = target.stream_by_id(CAMERA.parse().unwrap());
    drain(&audio).await;
    let (_, av) = tokio::join!(
        send(voice.clone(), camera_tx.clone(), 100, clock),
        receive(audio.clone(), camera_rx.clone(), true)
    );
    let loud = media::decoded_audio(f.temp.path(), &av.0);
    let pixels = media::decoded_video(f.temp.path(), &av.1.unwrap());
    eprintln!("materialized at revision 3 with {loud} loud samples, {pixels} RGB bytes");

    let removed = target
        .unsubscribe(
            one(CAMERA.parse().unwrap()),
            receipt.stream_revision,
            mutation("remove-camera"),
        )
        .await
        .unwrap()
        .wait(options())
        .await
        .unwrap();
    assert!(!removed.value.resources_changed);
    assert!(removed.snapshot.record_id.is_some());
    assert_ne!(removed.snapshot.record_id, original.snapshot.record_id);
    assert_eq!(removed.value.stream_revision, revision(4));
    // A fresh signature replaying the old logical ID can observe the old
    // operation. It cannot clear this newer explicit exclusion or move revision.
    let replay = target
        .subscribe(selector(), revision(1), mutation("select-participant"))
        .await
        .unwrap()
        .wait(options())
        .await
        .unwrap();
    assert_eq!(replay.snapshot.record_id, original.snapshot.record_id);
    assert_eq!(replay.value.stream_revision, revision(2));
    assert_eq!(
        target
            .native_negotiation()
            .unwrap()
            .unwrap()
            .stream_revision,
        revision(4)
    );
    drain(&audio).await;
    drain(&camera_rx).await;
    let (_, av) = tokio::join!(
        send(voice.clone(), camera_tx.clone(), 200, clock),
        receive(audio.clone(), camera_rx.clone(), false)
    );
    assert!(av.1.is_none());
    media::decoded_audio(f.temp.path(), &av.0);

    // Positive recovery on the same handles rules out a dead transmitter.
    let restored = target
        .subscribe(
            one(StreamSelector::Stream(CAMERA.parse().unwrap())),
            revision(4),
            mutation("restore-camera"),
        )
        .await
        .unwrap()
        .wait(options())
        .await
        .unwrap()
        .value;
    assert!(!restored.resources_changed);
    assert_eq!(restored.stream_revision, revision(5));
    drain(&audio).await;
    let (_, av) = tokio::join!(
        send(voice, camera_tx, 300, clock),
        receive(audio, camera_rx, true)
    );
    media::decoded_audio(f.temp.path(), &av.0);
    media::decoded_video(f.temp.path(), &av.1.unwrap());
    subscriber.close(options()).await.unwrap();
    publisher.close(options()).await.unwrap();
    f.server.shutdown().await.unwrap();
}
