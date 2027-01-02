//! A browser changes its network path and hangs up before anybody knows what
//! the change did. The person is gone at once, and the other one stays.
use super::browser_custody::{cut_off, successor_who_may};
use super::membership_change::{talk_as, Talk};
use super::*;
use connect_protocol::transitions::OperationAction;
use std::time::Instant;

const RESTART: &str = "restart";

/// The browser asks for a new path and gets the answer. Nothing has happened
/// at its own end yet.
async fn begun(talk: &mut Talk) -> String {
    let sdp = talk.browsers[0]
        .peer
        .restart_ice_and_gather()
        .await
        .unwrap();
    let request = ice::request(&talk.cid, 2, 0, RESTART, &sdp);
    ice::answer(&mut talk.sockets[0], request).await
}

async fn unknown(f: &Fixture) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while record(f, &f.client, RESTART).state != OperationState::Unknown {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the outcome is known");
}

/// The last word on a hang-up, and how long it took.
async fn hangs_up(ws: &mut Peer, cid: &str) -> (String, Duration) {
    let asked = Instant::now();
    let end = json!({"reason_code":1000,"reason":"finished"});
    let mut request = scoped(cid, 0, "connection.end", "hangs-up", 2, end);
    request.as_object_mut().unwrap().remove("expected_revision");
    let id = ws.send(request, true).await;
    loop {
        let frame = ws.read_frame().await;
        if frame.original()["in_reply_to"] != id.as_str() {
            continue;
        }
        let body = &frame.original()["payload"];
        let told = match frame.kind() {
            "error" => format!("refused {}", body["code"]),
            "operation.updated" => match body["state"].as_str().unwrap() {
                "accepted" | "preparing" | "ready" | "committing" => continue,
                state => state.to_owned(),
            },
            _ => continue,
        };
        return (told, asked.elapsed());
    }
}

/// The network change works, and the save of its result fails. Both people
/// still hear each other, and nobody will ever say how the change ended.
#[cfg(feature = "fault-injection")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_browser_hangs_up_after_a_restart_whose_result_was_not_saved() {
    let mut talk = super::membership_change::talk().await;
    talk.f.server.service.lose_ice_result_for_test().unwrap();
    let answer = begun(&mut talk).await;
    talk.browsers[0]
        .peer
        .set_remote_answer(&answer)
        .await
        .unwrap();
    unknown(&talk.f).await;
    super::browser_custody::both_hear(&mut talk.hears).await;
    let (told, took) = hangs_up(&mut talk.sockets[0], &talk.cid).await;
    eprintln!("hang-up after an unsaved restart: {told} after {took:?}");
    assert_eq!(told, "completed");
    assert!(took < Duration::from_secs(2), "{took:?}");
    cut_off(&mut talk.hears, Duration::from_secs(2)).await;
    talk.finish().await;
}

/// When the person cancels.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Cancels {
    /// As soon as the restart exists, its answer still being made.
    AtOnce,
    /// With the answer in hand, and hangs up this many milliseconds later.
    Answered(u64),
}

/// Two people talk, and the first one may cancel their own commands.
async fn talk_with_cancel() -> Talk {
    talk_as(|f| CanonicalClientConfig {
        credential: successor_who_may(f, &f.client, 600, &["operation.cancel"]),
        ..f.client.clone()
    })
    .await
}

/// Cancels the restart as soon as it exists.
async fn cancel(f: &Fixture) {
    let store = &f.server.store;
    let actor = store.authenticate(&f.client.credential).unwrap();
    let cancel = OperationAction::Cancel {
        operation_id: "cancels".into(),
        target_operation_id: RESTART.into(),
        reason: None,
    };
    let began = Instant::now();
    while let Err(error) = store.execute_operation_action(&actor.credential_id, cancel.clone()) {
        assert!(began.elapsed() < Duration::from_secs(5), "{error:?}");
        tokio::time::sleep(Duration::from_micros(200)).await;
    }
}

/// The server holds the first person's connection no longer.
async fn over(f: &Fixture) {
    tokio::time::timeout(Duration::from_secs(2), async {
        let store = &f.server.store;
        while store.held_origin_for_test(SESSION, BROWSER[0]).is_ok() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("the connection stayed");
}

/// The person cancels a restart that somebody still works on, and hangs up
/// at once or a moment later. The cancel alone may already have ended the
/// connection. Then the hang-up finds nothing, and says so at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_browser_hangs_up_after_it_cancelled_a_running_restart() {
    for when in [
        Cancels::AtOnce,
        Cancels::AtOnce,
        Cancels::AtOnce,
        Cancels::Answered(0),
        Cancels::Answered(50),
        Cancels::Answered(500),
    ] {
        let mut talk = talk_with_cancel().await;
        if when == Cancels::AtOnce {
            let browser = &talk.browsers[0].peer;
            let sdp = browser.restart_ice_and_gather().await.unwrap();
            let request = ice::request(&talk.cid, 2, 0, RESTART, &sdp);
            talk.sockets[0].send(request, true).await;
        } else {
            begun(&mut talk).await;
        }
        cancel(&talk.f).await;
        let cancelled = Instant::now();
        let state = record(&talk.f, &talk.f.client, RESTART).state;
        if let Cancels::Answered(pause) = when {
            tokio::time::sleep(Duration::from_millis(pause)).await;
        }
        let (told, took) = hangs_up(&mut talk.sockets[0], &talk.cid).await;
        eprintln!("{when:?}, restart {state:?}: hang-up {told} after {took:?}");
        assert!(took < Duration::from_secs(2), "{when:?}: {took:?}");
        assert!(["completed", "refused 403"].contains(&told.as_str()));
        over(&talk.f).await;
        eprintln!("{when:?}: over {:?} after the cancel", cancelled.elapsed());
        cut_off(&mut talk.hears, Duration::from_secs(2)).await;
        talk.finish().await;
    }
}

/// A cancelled restart may already have changed the path, so the server
/// closes that connection, as `webrtc-ice-restart.md` says. The person hears
/// of it and can come back with a new one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cancelled_restart_ends_its_connection_and_a_new_one_works() {
    let mut talk = talk_with_cancel().await;
    begun(&mut talk).await;
    cancel(&talk.f).await;
    let cancelled = Instant::now();
    over(&talk.f).await;
    eprintln!("over {:?} after the cancel", cancelled.elapsed());
    let told = loop {
        let frame = talk.sockets[0].read_frame().await;
        if frame.kind() == "session.participant.left" {
            break frame;
        }
    };
    eprintln!("the person is told {:?} after it", cancelled.elapsed());
    assert_eq!(told.original()["payload"]["reason"], "disconnected");
    let (fresh, mut offer) = proposal(&talk.cid, 0, "sendrecv").await;
    offer["connid"] = json!("rtc-connection-new");
    offer["operation_id"] = json!("rtc-offer-new");
    offer["payload"]["streams_offered"][0]["id"] = json!("rtc-audio-new");
    talk.sockets[0].send(offer, true).await;
    answered(&mut talk.sockets[0], &fresh).await;
    let (stop, sender) = publish(&fresh, 0x80);
    completed(&talk.f, &talk.f.client, "rtc-offer-new").await;
    while talk.hears[1].try_recv().is_ok() {}
    audible(&mut talk.hears[1], 1).await;
    stop.cancel();
    sender.await.unwrap();
    fresh.close().await.unwrap();
    talk.finish().await;
}
