//! Reject an actual pending Data observer's scope after durable physical capture.
//! The shared failure audit requires known movement, no Ready, exact target
//! retirement, retained binding preservation and unchanged original replay.
use super::*;

#[tokio::test]
async fn production_native_data_observer_scope_failure_stops_known_move_without_ready_or_replay() {
    exercise_replacement_with_av_control(
        true,
        true,
        false,
        true,
        false,
        None,
        false,
        Some((false, false, false)),
        false,
        false,
        ActivationAudit::RefuseDataObserver,
    )
    .await;
}

/// A move hands over sound and picture. The new device opens its data stream
/// itself and both people choose the other's stream again. Then messages go
/// both ways, and somebody who only listens sends none, moved or not.
#[tokio::test]
async fn production_native_data_of_a_moved_device_is_sent() {
    data_after_move(Early::Nothing).await;
}

/// A message the new device sends before it opened its data stream is reported
/// as not sent, never arrives, and does not stand in the way of the next one.
#[tokio::test]
async fn production_native_data_sent_before_a_moved_device_opens_its_stream_blocks_no_later_one() {
    data_after_move(Early::Message).await;
}

/// The same for a control that Core never carries out. Media readers hold the
/// Conversation here, and must not keep its refusal from being recorded.
#[tokio::test]
async fn production_native_control_refused_beside_running_media_blocks_no_later_one() {
    data_after_move(Early::Control).await;
}

/// What the new device tries before it opens its data stream.
#[derive(Clone, Copy)]
pub(in super::super) enum Early {
    Nothing,
    Message,
    Control,
}

async fn data_after_move(early: Early) {
    exercise_replacement_with_av_control(
        true,
        true,
        false,
        true,
        false,
        None,
        false,
        Some((false, false, false)),
        false,
        false,
        ActivationAudit::DataAfterMove(early),
    )
    .await;
}

const READER: &str = "moved-data-reader";

/// See [`production_native_data_of_a_moved_device_is_sent`].
pub(in super::super) async fn after_move(
    f: &Fixture,
    peers: &mut [Peer],
    cid: &str,
    candidate: &str,
    early: Early,
) {
    let stayed = peers[0].participant.clone();
    let moved = peers[2].participant.clone();
    let from_moved = [candidate, "replacement-data", stayed.as_str()];
    let from_stayed = [READER, READER, moved.as_str()];
    // The person who stayed opens a data stream of their own.
    negotiate_media(
        &mut peers[0].client,
        cid,
        "moved-data-reader-offer",
        READER,
        json!([{"id":READER,"kind":"data","direction":"sendrecv","codec_preferences":["json"]}]),
        capabilities(),
    )
    .await;
    let mut refusal = None;
    if !matches!(early, Early::Nothing) {
        let revision = stream_revision(f, candidate);
        let client = &mut peers[2].client;
        if matches!(early, Early::Message) {
            send(client, cid, from_moved, "early").await.unwrap();
        } else {
            let mute = json!({"action":"mute","streams":["no-such-stream"]});
            let mut scope = scope(cid, candidate, Some("send-early".into()));
            scope.expected_revision = Some(revision);
            let request = client.send_value("connection.update", mute, scope).await;
            let answer = reply(client, &request.unwrap()).await.unwrap();
            assert_ne!(answer.kind(), "error", "{:?}", answer.original());
        }
        // Settled as not sent, with a reason: neither completed nor left open.
        let settled = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let state = operation(client, cid, candidate, "send-early").await;
                let payload = state.original()["payload"].clone();
                let state = payload["state"].as_str().unwrap();
                if !matches!(state, "accepted" | "preparing" | "committing") {
                    break payload;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("what was refused stays open");
        assert_eq!(settled["state"], "failed", "{settled}");
        if matches!(early, Early::Message) {
            assert_eq!(settled["problem"]["code"], "not-ready", "{settled}");
            refusal = Some(settled);
        }
    }
    // The three controls the contract leaves to the devices.
    let controls = [
        (
            2,
            candidate,
            "moved-opens-data",
            "connection.update",
            json!({"action":"unmute","streams":["replacement-data"]}),
        ),
        (
            2,
            candidate,
            "moved-selects-data",
            "stream.subscribe",
            json!({"subscriptions":[{"strm_id":READER}]}),
        ),
        (
            0,
            READER,
            "stayed-selects-data",
            "stream.subscribe",
            json!({"subscriptions":[{"strm_id":"replacement-data"}]}),
        ),
    ];
    for (peer, connection, operation, kind, input) in controls {
        let revision = stream_revision(f, connection);
        let client = &mut peers[peer].client;
        stream_control(client, cid, connection, operation, revision, kind, input).await;
    }
    if let Some(refusal) = refusal {
        // The same operation keeps its answer, open stream or not. Sent now,
        // it would arrive ahead of the next message.
        let client = &mut peers[2].client;
        let again = send(client, cid, from_moved, "early").await.unwrap();
        assert_eq!(again.original()["payload"], refusal);
    }
    delivered(peers, (2, 0), cid, from_moved, "first").await;
    delivered(peers, (2, 0), cid, from_moved, "second").await;
    delivered(peers, (0, 2), cid, from_stayed, "back").await;
    // The replaced device claims the stream on its old connection. The
    // message is never taken: an error, or an ended connection.
    let old = ["codec-target", "replacement-data", stayed.as_str()];
    if let Some(answer) = send(&mut peers[1].client, cid, old, "old").await {
        assert_eq!(answer.kind(), "error", "{:?}", answer.original());
    }
    // A listener on the moved device: refused, and still reads the other.
    listens(f, peers, cid, &moved).await;
    refused(&mut peers[2].client, cid, from_moved, "moved-listener").await;
    delivered(peers, (0, 2), cid, from_stayed, "to-listener").await;
    // The same for somebody who never moved.
    listens(f, peers, cid, &stayed).await;
    refused(&mut peers[0].client, cid, from_stayed, "listener").await;
    // Nothing arrives twice, and nothing refused arrives at all.
    for peer in [0, 2] {
        let client = &mut peers[peer].client;
        while let Ok(frame) =
            tokio::time::timeout(Duration::from_millis(500), client.receive_control()).await
        {
            let frame = frame.unwrap();
            assert!(!is_message(&frame), "{:?}", frame.original());
        }
    }
}

fn is_message(frame: &Envelope) -> bool {
    frame.kind() == "message.send" || !frame.original()["payload"]["body"].is_null()
}

fn body(name: &str) -> String {
    json!({"message":name}).to_string()
}

/// The answer to one request, read up to its closing `ack` so that no later
/// reader meets it. An error has none. `None` when the connection has ended.
async fn reply(client: &mut CanonicalClient, request: &str) -> Option<Envelope> {
    tokio::time::timeout(Duration::from_secs(5), async {
        let mut answer = None;
        loop {
            let frame = client.receive_control().await.ok()?;
            if frame.original()["in_reply_to"] != request {
                continue;
            }
            match frame.kind() {
                "ack" => return answer,
                "error" => return Some(frame),
                _ => answer = Some(frame),
            }
        }
    })
    .await
    .expect("a request got no answer and its connection stayed open")
}

fn scope(cid: &str, connection: &str, operation: Option<String>) -> CommandScope {
    CommandScope {
        conversation_id: Some(cid.into()),
        session_id: Some("native-session".into()),
        connection_id: Some(connection.into()),
        operation_id: operation,
        expected_revision: None,
    }
}

async fn send(
    client: &mut CanonicalClient,
    cid: &str,
    [connection, label, to]: [&str; 3],
    name: &str,
) -> Option<Envelope> {
    let input = json!({"msg_id":name,"label":label,"to":[to],
        "content_type":"application/json","body":body(name)});
    let scope = scope(cid, connection, Some(format!("send-{name}")));
    let request = client.send_value("message.send", input, scope).await.ok()?;
    reply(client, &request).await
}

async fn operation(
    client: &mut CanonicalClient,
    cid: &str,
    connection: &str,
    id: &str,
) -> Envelope {
    let request = client
        .send_value(
            "operation.get",
            json!({"operation_id":id}),
            scope(cid, connection, None),
        )
        .await
        .unwrap();
    reply(client, &request).await.unwrap()
}

/// Accepted by the server, and read whole by the person it is for.
async fn delivered(
    peers: &mut [Peer],
    (from, to): (usize, usize),
    cid: &str,
    route: [&str; 3],
    name: &str,
) {
    let answer = send(&mut peers[from].client, cid, route, name)
        .await
        .unwrap();
    assert_ne!(answer.kind(), "error", "{name}: {:?}", answer.original());
    let client = &mut peers[to].client;
    let frame = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let frame = client.receive_control().await.unwrap();
            if is_message(&frame) {
                break frame;
            }
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{name} was accepted and did not arrive"));
    let payload = &frame.original()["payload"];
    assert_eq!(payload["msg_id"], name, "{:?}", frame.original());
    assert_eq!(payload["body"], body(name), "{:?}", frame.original());
}

async fn refused(client: &mut CanonicalClient, cid: &str, route: [&str; 3], name: &str) {
    let answer = send(client, cid, route, name).await.unwrap();
    assert_eq!(answer.kind(), "error", "{name}: {:?}", answer.original());
    let reason = &answer.original()["payload"]["reason"];
    assert_eq!(reason, "forbidden", "{name}: {:?}", answer.original());
}

async fn listens(f: &Fixture, peers: &mut [Peer], cid: &str, person: &str) {
    let operation = format!("only-listens-{person}");
    let change = ("observer", operation.as_str());
    change_role(f, &mut peers[2].client, cid, person, change).await;
}

pub(in super::super) fn capabilities() -> Value {
    json!({"audio_codecs":[{"name":"pcmu","params":{"sample_rate":8000,"channels":1}}],"data_protocols":["json"],"max_streams_per_connection":8,"identity_assurance_offered":"identified"})
}

pub(in super::super) async fn setup() -> codecs::Running {
    let f = Fixture::with_native_end_scope("EdDSA", 16).await;
    ready_endpoint_with_capabilities(&f, vec!["audio".into(), "data".into()]).await;
    let config = party_with_capabilities(
        &f,
        &f.peer.identity_id,
        99,
        true,
        vec!["audio".into(), "data".into()],
    );
    let mut target = CanonicalClient::open(f.client.clone()).await.unwrap();
    let mut source = CanonicalClient::open(config.clone()).await.unwrap();
    let media = json!({"audio":["g.711-mu"],"data":["reliable-ordered"]});
    let cid = session_with_peer(
        &f,
        &mut target,
        Some(&mut source),
        "native",
        "mixed",
        media.clone(),
        media,
    )
    .await;
    let session = session_now(&f);
    assert_eq!(session.conversation_id, cid);
    assert!(
        session.media.iter().any(|kind| kind == "data"),
        "Data capability alone does not enable Session Data"
    );
    let t = negotiate_media(&mut target, &cid, "codec-target-offer", "codec-target", json!([{"id":"codec-monitor","kind":"audio","direction":"sendrecv","codec_preferences":["g.711-mu"]}]), capabilities()).await;
    let s = negotiate_media(&mut source, &cid, "codec-source-offer", "codec-source", json!([{"id":"codec-voice","kind":"audio","direction":"sendrecv","codec_preferences":["g.711-mu"]}]), capabilities()).await;
    codecs::assert_pcmu_source(&s, av::stream_handle(&s, "codec-voice"));
    wait_native_operation(&f, &f.client.credential, &cid, "codec-target-offer").await;
    wait_native_operation(&f, &config.credential, &cid, "codec-source-offer").await;
    stream_control(
        &mut target,
        &cid,
        "codec-target",
        "codec-select-voice",
        1,
        "stream.subscribe",
        json!({"subscriptions":[{"strm_id":"codec-voice"}]}),
    )
    .await;
    stream_control(
        &mut source,
        &cid,
        "codec-source",
        "codec-select-return",
        1,
        "stream.subscribe",
        json!({"subscriptions":[{"strm_id":"codec-monitor"}]}),
    )
    .await;
    codecs::Running {
        f,
        clients: vec![source, target],
        cid,
        sh: av::stream_handle(&s, "codec-voice"),
        th: av::stream_handle(&t, "codec-monitor"),
    }
}
