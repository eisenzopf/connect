//! A browser leaves before its call is admitted. Its real RTC peer goes away
//! at once, also while the conversation is held by another writer, and one
//! original attempt records the end.
use super::*;
use connect_store::{AuthorityMode, AuthorityScope, AuthorityWait};

async fn scenario(stop_while_held: bool) {
    let f = configured("EdDSA", 8, None).await;
    let host = SignalingHost::new(audio_config(), 1).unwrap();
    f.server
        .service
        .install_canonical_webrtc(host.clone())
        .unwrap();
    provision(&f).await;
    let cid = solo(&f).await;
    let caller = RvoipPeerConnection::new(&audio_config(), PeerRole::Offerer)
        .await
        .unwrap();
    let sdp = caller.create_offer_and_gather().await.unwrap();
    let mut ws = Peer::open(&f).await;
    let id = ws.send(offer(&cid, &sdp), true).await;
    let answer = ws.read().await;
    assert_eq!(answer.kind(), "connection.answer");
    assert_eq!(answer.original()["in_reply_to"], id);
    let sdp = answer.original()["payload"]["substrate_setup"]["sdp"].clone();
    caller
        .set_remote_answer(sdp.as_str().unwrap())
        .await
        .unwrap();
    caller.wait_connected(Duration::from_secs(5)).await.unwrap();
    let original = status(&f);
    assert_eq!(original.state, OperationState::Preparing);
    assert_eq!(host.adapter().total_allocations(), 1);
    let mut independent = CanonicalClient::open(f.client.clone()).await.unwrap();
    let held = f
        .server
        .store
        .acquire_authority(
            &[AuthorityScope::conversation(&cid, AuthorityMode::Write).unwrap()],
            &AuthorityWait::new(Duration::from_secs(1)),
        )
        .unwrap();

    ws.socket.close(None).await.unwrap();
    drop(ws);
    // Real WSS retirement closes this exact RTC route. No fake Closed
    // observer, direct Store settlement or alternate adapter is installed.
    tokio::time::timeout(Duration::from_secs(2), async {
        while host.available_slots() != 1 || host.adapter().route_count() != 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the RTC peer waits for the conversation");
    for _ in 0..3 {
        let request = independent.keepalive().await.unwrap();
        let reply = independent.receive().await.unwrap();
        assert_eq!(reply.kind(), "ack");
        assert_eq!(reply.original()["in_reply_to"], request);
    }
    if stop_while_held {
        let began = tokio::time::Instant::now();
        let drain = f.server.service.drain_canonical_runtime();
        let stopped = tokio::time::timeout(Duration::from_secs(4), drain).await;
        eprintln!("drain while held: {stopped:?} after {:?}", began.elapsed());
        drop(held);
    } else {
        drop(held);
        retired(&f, &host).await;
        let ended = status(&f);
        assert_eq!(ended.state, OperationState::Failed);
        assert_eq!(ended.effects.len(), original.effects.len());
        for (ended, original) in ended.effects.iter().zip(&original.effects) {
            assert_eq!(ended.attempt, original.attempt);
        }
    }
    assert_eq!(host.adapter().total_allocations(), 1);
    caller.close().await.unwrap();
    let independent = independent.shutdown().await;
    let server = f.server.shutdown().await;
    eprintln!("independent {independent:?}, server {server:?}");
    if !stop_while_held {
        independent.unwrap();
        server.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn original_rtc_cleanup_wait_retains_one_attempt_and_unrelated_control_progress() {
    scenario(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn original_rtc_cleanup_wait_reports_unsettled_custody_at_original_stop_cutoff() {
    scenario(true).await;
}
