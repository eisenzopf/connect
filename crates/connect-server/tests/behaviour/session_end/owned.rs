//! The SDK owns one physical client and a separate receive route per Connection.
use super::*;

async fn receiver(session: &sdk::Session, name: &str) -> sdk::Connection {
    let stream = sdk::OfferedStream {
        id: format!("{name}-audio").parse().unwrap(),
        direction: sdk::Direction::Recvonly,
        kind: sdk::Medium::Audio,
        codecs: sdk::NonEmpty {
            first: "g.711-mu".into(),
            rest: vec![],
        },
    };
    session
        .offer_connection(
            name.parse().unwrap(),
            sdk::NonEmpty {
                first: stream,
                rest: vec![],
            },
            mutation(&format!("{name}-offer")),
        )
        .await
        .unwrap()
        .wait(options())
        .await
        .unwrap()
        .value
}

/// Drive receive on its own task. The test can wait for its JoinHandle but
/// cannot re-poll the reader, so a missed wake cannot pass by inspection.
async fn parked(stream: sdk::Stream) -> tokio::task::JoinHandle<sdk::ErrorKind> {
    use std::future::{poll_fn, Future};
    let (signal, ready) = tokio::sync::oneshot::channel();
    let reader = tokio::spawn(async move {
        let mut armed = Some(signal);
        let receive = stream.receive_packet(options());
        tokio::pin!(receive);
        let outcome = poll_fn(|cx| {
            let state = receive.as_mut().poll(cx);
            if let Some(ready) = armed.take() {
                assert!(state.is_pending());
                ready.send(()).unwrap();
            }
            state
        })
        .await;
        match outcome {
            Err(error) => error.kind,
            Ok(_) => panic!("unselected stream received unexpected media"),
        }
    });
    ready.await.unwrap();
    reader
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_completed_session_end_wakes_only_that_sessions_pending_sdk_reader() {
    exercise(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn connection_end_is_an_independent_positive_wake_on_the_same_sdk_setup() {
    exercise(false).await;
}

async fn exercise(end_session: bool) {
    let Room {
        f,
        cid,
        host,
        guest,
        ..
    } = room(guest_scope(), vec![]).await;
    let owner = sdk::Client::from_authenticated_peer(host, "tnt_default".parse().unwrap()).unwrap();
    let room = owner.conversation_by_id(cid.parse().unwrap());
    let main = room.session_by_id(SESSION.parse().unwrap());
    let other = room
        .invite(
            "sdk-second-session".parse().unwrap(),
            vec![],
            sdk::SessionMedium::Voice,
            "conference".into(),
            json!({"audio":["g.711-mu"]}),
            mutation("second-invite"),
        )
        .await
        .unwrap()
        .wait(options())
        .await
        .unwrap()
        .value;
    let first = receiver(&main, "first-reader").await;
    let second = receiver(&other, "second-reader").await;
    let source = first.stream_by_id("first-reader-audio".parse().unwrap());
    let sibling = second.stream_by_id("second-reader-audio".parse().unwrap());
    let before = main.refresh(options()).await.unwrap();
    let receiving = parked(source).await;
    let independent = parked(sibling).await;
    assert!(first.native_negotiation().unwrap().is_some());
    assert!(second.native_negotiation().unwrap().is_some());
    let denied = main
        .end(
            200,
            "finished".into(),
            sdk::TopologyRevision::try_from(0).unwrap(),
            mutation("stale-reader-end"),
        )
        .await;
    assert!(
        matches!(denied, Err(e) if e.certainty == sdk::Certainty::Refused && e.kind == sdk::ErrorKind::Conflict)
    );
    assert!(first.native_negotiation().unwrap().is_some());
    assert!(!receiving.is_finished() && !independent.is_finished());
    if end_session {
        let terminal = main
            .end(
                200,
                "finished".into(),
                before.topology_revision,
                mutation("first-reader-end"),
            )
            .await
            .unwrap()
            .wait(options())
            .await
            .unwrap();
        assert_eq!(terminal.value.receipt_snapshot().unwrap().state, "ended");
    } else {
        first
            .end(
                200,
                "finished".into(),
                None,
                mutation("first-connection-end"),
            )
            .await
            .unwrap()
            .wait(options())
            .await
            .unwrap();
    }
    let observed = tokio::time::timeout(Duration::from_millis(500), receiving).await;
    assert!(!independent.is_finished());
    assert!(second.native_negotiation().unwrap().is_some());
    assert!(
        first.native_negotiation().unwrap().is_none(),
        "the terminal receipt must retire the matching SDK route, waiter outcome {observed:?}"
    );
    assert_eq!(
        observed.expect("pending read wakes on retirement").unwrap(),
        sdk::ErrorKind::ResyncRequired
    );
    second
        .end(200, "finished".into(), None, mutation("second-reader-end"))
        .await
        .unwrap()
        .wait(options())
        .await
        .unwrap();
    assert_eq!(
        tokio::time::timeout(Duration::from_millis(500), independent)
            .await
            .expect("sibling wakes on its own end")
            .unwrap(),
        sdk::ErrorKind::ResyncRequired
    );
    assert!(second.native_negotiation().unwrap().is_none());
    owner.close(options()).await.unwrap();
    guest.close();
    f.server.shutdown().await.unwrap();
}
