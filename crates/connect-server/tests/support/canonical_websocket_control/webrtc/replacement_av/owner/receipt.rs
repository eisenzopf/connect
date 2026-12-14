//! A completed observation is a read-only acknowledgement on the same
//! live peer. Neither renewed envelope IDs nor a second socket confer it.
use super::*;
pub(super) async fn observe(
    f: &Fixture,
    target_config: &CanonicalClientConfig,
    target_peer: &mut Peer,
    cid: &str,
    operation: &str,
    record: &str,
    candidate: &str,
    stream: &str,
    revision: u64,
    ready: Value,
    public_ready: Value,
    decoded_samples: u64,
    host: &Arc<SignalingHost>,
) {
    // Keep the absolute five-second delivery deadline. On a miss,
    // observe the authenticated original to distinguish a pending public
    // frame from a post-publication failure. Neither is a successful cut.
    let released = tokio::select! {
        biased;
        _ = tokio::time::sleep(Duration::from_secs(5)) => {
            let status = signed_original_status(target_peer, cid, operation).await;
            assert_eq!(status["record_id"],record);
            panic!("No release within five seconds, original state={} phase={} prepared={} routes={}",
                status["state"], status["webrtc_public_video_phase"]["phase"],
                status["native_replacement_prepared"], host.adapter().route_count());
        }
        frame = target_peer.read() => frame,
    };
    assert_eq!(
        released.kind(),
        "connection.ready",
        "{:?}",
        released.original()
    );
    let release = &released.original()["payload"]["receiver_video_release"];
    let floor: connect_protocol::replacement_receiver_video_release::ReceiverVideoRelease =
        serde_json::from_value(release.clone()).unwrap();
    floor.validate().unwrap();
    assert_eq!(floor.operation_record_id, record);
    assert_eq!(floor.operation_id, operation);
    assert_eq!(floor.target_connection_id, candidate);
    assert_eq!(floor.stream_id, stream);
    eprintln!(
        "released B: last OLD ordinal {}, first eligible native ordinal {}, {}",
        floor.original_frame.last_old_ordinal, floor.original_frame.ordinal, release["floor"]
    );
    target_peer
        .expect_release_repeat(&released, &public_ready)
        .await;
    let status = timeout(Duration::from_secs(5), async {
        loop {
            let view = signed_original_status(target_peer, cid, operation).await;
            assert_eq!(view["record_id"], record);
            match view["state"].as_str() {
                Some("preparing" | "committing") => {
                    tokio::time::sleep(Duration::from_millis(10)).await
                }
                Some("completed") => break view,
                _ => panic!("Unexpected result {view}"),
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(status["native_replacement_prepared"], false);
    assert_eq!(status["receiver_video_release"], *release);
    assert_eq!(status["result"]["session_revision"], revision + 1);
    replay(
        f,
        target_config,
        target_peer,
        cid,
        &status,
        ready,
        public_ready,
        decoded_samples,
    )
    .await;
    timeout(Duration::from_secs(5), async {
        while host.adapter().route_count() != 2 || host.available_slots() != 1 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(host.adapter().total_allocations(), 3);
}

async fn replay(
    f: &Fixture,
    target_config: &CanonicalClientConfig,
    target_peer: &mut Peer,
    cid: &str,
    status: &Value,
    ready: Value,
    public_ready: Value,
    decoded_samples: u64,
) {
    let record = status["record_id"].as_str().unwrap();
    let operation = status["operation_id"].as_str().unwrap();
    assert!(
        submit_original_ready(target_peer, renew(ready.clone()), cid, operation, record)
            .await
            .is_none()
    );
    assert!(submit_original_ready(
        target_peer,
        renew(public_ready.clone()),
        cid,
        operation,
        record
    )
    .await
    .is_none());
    let mut changed = renew(ready);
    changed["payload"]["replacement_preparation"]["readiness"]["audio"]["decoded_samples"] =
        json!(decoded_samples + 960);
    denied_ready(target_peer, changed).await;
    let mut foreign = Peer::open_config(f, target_config).await;
    denied_ready(&mut foreign, renew(public_ready.clone())).await;
    foreign.socket.close(None).await.unwrap();
    drop(foreign);
    let mut changed = renew(public_ready);
    changed["payload"]["replacement_preparation"]["public_video_readiness"]["decoded_frames"] =
        json!(2);
    denied_ready(target_peer, changed).await;
    assert_eq!(
        signed_original_status(target_peer, cid, operation).await,
        *status
    );
    eprintln!("receipt: exact private and public observations acknowledged; changed counts and a distinct signed socket refused");
}
