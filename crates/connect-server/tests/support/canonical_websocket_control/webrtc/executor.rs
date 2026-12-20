//! A signed control worker waits for real primary SQL without stalling the
//! Tokio worker thread that also carries live media.
use super::*;
use std::sync::atomic::{AtomicBool, AtomicU64};

const HOLD: Duration = Duration::from_millis(400);

/// Hold the primary connection again and again, with short gaps. One hold
/// taken before the command would end in its admission, which never ran on
/// the executor; the gaps let the admission pass and reach the worker.
fn pulses(f: &Fixture, stop: &Arc<AtomicBool>) -> std::thread::JoinHandle<()> {
    let (store, stop) = (f.server.store.clone(), stop.clone());
    std::thread::spawn(move || {
        while !stop.load(Ordering::Acquire) {
            store
                .with_primary_sql_held_for_test(|| std::thread::sleep(HOLD))
                .unwrap();
            std::thread::sleep(Duration::from_millis(25));
        }
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn signed_control_waiting_for_sql_leaves_the_executor_running() {
    let f = configured_end_scope("EdDSA", 8, None, true).await;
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
    let original = offer(&cid, &sdp);
    let id = ws.send(original.clone(), true).await;
    let answer = ws.read().await;
    assert_eq!(answer.original()["in_reply_to"], id);
    assert_eq!(
        answer.kind(),
        "connection.answer",
        "{:?}",
        answer.original()
    );
    caller
        .set_remote_answer(
            answer.original()["payload"]["substrate_setup"]["sdp"]
                .as_str()
                .unwrap(),
        )
        .await
        .unwrap();
    caller.wait_connected(Duration::from_secs(5)).await.unwrap();
    let (silence, sender) = publish_marked(&caller, Arc::new(AtomicU8::new(0x80)), false);
    completed(&f, &f.client, "wss-webrtc-offer").await;

    let mut end = envelope(
        "connection.end",
        json!({"reason_code":0,"reason":"executor fixture"}),
    );
    for scope in ["cid", "sid", "connid"] {
        end[scope] = original[scope].clone();
    }
    end["operation_id"] = json!("wss-webrtc-end");
    end["expected_revision"] = json!(1);

    // The longest time this one worker thread ran nothing else.
    let longest = Arc::new(AtomicU64::new(0));
    let seen = longest.clone();
    let heartbeat = tokio::spawn(async move {
        loop {
            let before = std::time::Instant::now();
            tokio::time::sleep(Duration::from_millis(2)).await;
            seen.fetch_max(before.elapsed().as_millis() as u64, Ordering::AcqRel);
        }
    });
    let stop = Arc::new(AtomicBool::new(false));
    let holder = pulses(&f, &stop);
    let id = ws.send(end, true).await;
    let reply = ws.read().await;
    stop.store(true, Ordering::Release);
    tokio::task::spawn_blocking(move || holder.join().unwrap())
        .await
        .unwrap();
    heartbeat.abort();
    let longest = longest.load(Ordering::Acquire);
    eprintln!(
        "executor probe: longest gap {longest} ms, reply {}",
        reply.original()
    );
    assert_eq!(reply.original()["in_reply_to"], id);
    assert!(
        Duration::from_millis(longest) < HOLD / 2,
        "a control worker waiting for SQL stopped the executor for {longest} ms"
    );
    silence.cancel();
    sender.await.unwrap();
    ws.socket.close(None).await.unwrap();
    drop(ws);
    caller.close().await.unwrap();
    f.server.shutdown().await.unwrap();
}
