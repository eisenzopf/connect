//! Which signed commands a browser's own connection takes, whichever part of
//! the server owns that connection. The answers must not depend on the owner.
use super::*;

/// A browser never publishes a catalogue and never trickles a candidate: its
/// complete SDP is the only thing it negotiates. Neither command may open by
/// accident, and neither may disturb the call it names.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_browser_catalogue_and_a_trickled_candidate_are_refused_and_change_nothing() {
    let mut call = browser_call().await;
    let cid = call.cid.clone();
    let host = call._host.clone();
    let (routes, allocations) = (
        host.adapter().route_count(),
        host.adapter().total_allocations(),
    );
    let catalogue = scoped(
        &cid,
        0,
        "capability.advertise",
        "rtc-catalogue",
        2,
        json!({"by_participant":call.initiator,"capabilities":{"audio_codecs":[{"name":"pcmu"}]},"trigger":"endpoint-change"}),
    );
    refused(
        &mut call.sockets[0],
        catalogue,
        "unsupported-media-profile",
        501,
    )
    .await;
    let mut candidate = envelope(
        "connection.ice-candidate",
        json!({"candidate":"candidate:1 1 udp 2130706431 192.0.2.1 9 typ host","sdp_m_line_index":0,"sdp_mid":"0"}),
    );
    candidate["cid"] = json!(cid);
    candidate["sid"] = json!(SESSION);
    candidate["connid"] = json!(BROWSER[0]);
    let id = call.sockets[0].send(candidate, true).await;
    let answer = call.sockets[0].read().await;
    assert_eq!(answer.original()["in_reply_to"], id);
    assert_eq!(answer.kind(), "error", "{:?}", answer.original());
    assert_eq!(
        answer.original()["payload"]["code"],
        501,
        "{:?}",
        answer.original()
    );
    assert_eq!(host.adapter().route_count(), routes);
    assert_eq!(host.adapter().total_allocations(), allocations);
    // The same revision still takes an ordinary command.
    let mute = scoped(
        &cid,
        0,
        "connection.update",
        "rtc-after-refusals",
        2,
        json!({"action":"mute","streams":["rtc-audio-0"]}),
    );
    command(&mut call.sockets[0], mute).await;
    completed(&call.f, &call.f.client, "rtc-after-refusals").await;
    call.finish().await;
}

/// The answer never reached the page. Repeating the offer reports the one
/// original attempt, and a new offer does not wait for it to expire.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_browser_that_lost_its_answer_starts_again_at_once() {
    let f = configured_end_scope("EdDSA", 12, None, true).await;
    let host = host(&f).await;
    let other = canonical_webtransport_media::other(&f);
    provision_config(&f, &f.client, 0).await;
    provision_config(&f, &other, 1).await;
    let (cid, _, _) = canonical_webtransport_media::accepted(&f, &other).await;
    let mut ws = Peer::open(&f).await;
    let (lost, original) = proposal(&cid, 0, "sendrecv").await;
    ws.send(original.clone(), true).await;
    let answer = ws.read().await;
    assert_eq!(
        answer.kind(),
        "connection.answer",
        "{:?}",
        answer.original()
    );
    let pending = record(&f, &f.client, "rtc-offer-0");
    assert_eq!(pending.state, OperationState::Preparing);

    let mut again = original.clone();
    again["id"] = json!(uuid::Uuid::new_v4().to_string());
    let id = ws.send(again, true).await;
    let status = ws.read().await;
    assert_eq!(
        status.kind(),
        "operation.updated",
        "{:?}",
        status.original()
    );
    assert_eq!(status.original()["in_reply_to"], id);
    let seen = &status.original()["payload"];
    assert_eq!(seen["record_id"], pending.record_id);
    assert_eq!(seen["state"], "preparing");
    assert!(!seen.to_string().contains("v=0"));
    assert_eq!(ws.read().await.kind(), "ack");
    assert_eq!(host.adapter().total_allocations(), 1);
    lost.close().await.unwrap();

    // The original keeps its thirty seconds; the new name does not wait.
    let started = std::time::Instant::now();
    let (fresh, mut offer) = proposal(&cid, 0, "sendrecv").await;
    offer["connid"] = json!("rtc-connection-after-loss");
    offer["operation_id"] = json!("rtc-offer-after-loss");
    ws.send(offer, true).await;
    answered(&mut ws, &fresh).await;
    let (stop, sender) = publish(&fresh, 0x80);
    completed(&f, &f.client, "rtc-offer-after-loss").await;
    assert!(started.elapsed() < Duration::from_secs(10));
    assert_eq!(host.adapter().total_allocations(), 2);
    stop.cancel();
    sender.await.unwrap();
    fresh.close().await.unwrap();
    ws.socket.close(None).await.unwrap();
    f.server.shutdown().await.unwrap();
}
