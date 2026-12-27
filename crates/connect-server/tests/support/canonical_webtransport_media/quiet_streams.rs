//! A person may offer a camera and a data stream beside their audio, as the
//! people of the release gate do. Nothing comes back on their own camera or
//! data stream. The call starts from everybody's audio all the same, and a
//! person in it can then ask to move to another device.
use super::*;
use connect_client::events::{SessionSnapshot, SnapshotItem};
use connect_protocol::transitions::{TransitionCommand, TransitionIntent};

const SESSION: &str = "http3-media-session";
const MOVE: &str = "quiet-move";

fn can() -> Value {
    let mut can = caps();
    can["video_codecs"] = json!([{"name":"vp8","params":{"sample_rate":90000,"channels":0}}]);
    can["data_protocols"] = json!(["binary"]);
    can
}

/// Confirm the media parameters that the server asks for.
async fn confirm(
    peer: &mut Http3Peer,
    cid: &str,
    connection: &str,
    operation: &str,
    asked: &Value,
) {
    let p = &asked["payload"];
    let streams: Vec<_> = p["substrate_setup"]["streams"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| {
            let direction = match s["direction"].as_str().unwrap() {
                "sendonly" => "recvonly",
                "recvonly" => "sendonly",
                _ => "sendrecv",
            };
            json!({"id":s["strm_id"],"kind":s["kind"],"direction":direction,"codec":s["codec"]})
        })
        .collect();
    let mut answer = envelope(
        "connection.answer",
        json!({"by_participant":p["by_participant"],"substrate":"webtransport","capabilities":can(),"streams_answered":streams,"substrate_setup":p["substrate_setup"]}),
    );
    scopes(&mut answer, cid, operation, connection);
    answer["in_reply_to"] = asked["id"].clone();
    peer.send(answer, true).await;
}

/// Send one command about `connection` and see it through. Returns the last
/// parameters that the server asked for, if the command changed any.
async fn command(
    peer: &mut Http3Peer,
    cid: &str,
    connection: &str,
    (kind, operation, revision): (&str, &str, u64),
    payload: Value,
) -> Option<Value> {
    let mut request = envelope(kind, payload);
    scopes(&mut request, cid, operation, connection);
    request["expected_revision"] = json!(revision);
    let mut waits_for = peer.send(request, true).await;
    let (mut asked, mut completed) = (None, false);
    let until = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let frame = peer.read().await;
        assert_ne!(frame.kind(), "error", "{:?}", frame.original());
        if frame.kind() == "connection.offer" {
            confirm(peer, cid, connection, operation, frame.original()).await;
            asked = Some(frame.original().clone());
        }
        if frame.original()["in_reply_to"] != waits_for {
            continue;
        }
        if frame.kind() == "operation.updated" {
            completed = frame.original()["payload"]["state"] == "completed";
        }
        // An offer is answered by its parameters and has no "ack".
        if frame.kind() == "connection.answer" || (frame.kind() == "ack" && !completed) {
            assert!(tokio::time::Instant::now() < until, "{operation}");
            tokio::time::sleep(Duration::from_millis(20)).await;
            let mut get = envelope("operation.get", json!({"operation_id":operation}));
            get["cid"] = json!(cid);
            waits_for = peer.send(get, true).await;
        } else if frame.kind() == "ack" {
            return asked;
        }
    }
}

fn audio(asked: &Value) -> u16 {
    let streams = asked["payload"]["substrate_setup"]["streams"].as_array();
    let audio = streams.unwrap().iter().find(|s| s["kind"] == "audio");
    audio.unwrap()["stream_local_id"].as_u64().unwrap() as u16
}

/// The call as this person reads it, and how often they were told before the
/// answer came that it has started, and that their own connection is ready.
async fn call(peer: &mut Http3Peer, cid: &str) -> (SessionSnapshot, [usize; 2]) {
    let mut request = envelope("conversation.get", json!({"limit":100}));
    request["cid"] = json!(cid);
    let id = peer.send(request, true).await;
    let (mut call, mut told) = (None, [0; 2]);
    loop {
        let frame = peer.read().await;
        told[0] += usize::from(frame.kind() == "session.started");
        told[1] += usize::from(frame.kind() == "connection.ready");
        if frame.original()["in_reply_to"] != id {
            continue;
        }
        assert_ne!(frame.kind(), "error", "{:?}", frame.original());
        if frame.kind() == "ack" {
            return (call.expect("the call in its Conversation"), told);
        }
        let items = frame.original()["payload"]["items"].as_array().cloned();
        for item in items.into_iter().flatten() {
            if let Ok(SnapshotItem::Session(session)) = serde_json::from_value(item) {
                call = Some(session);
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_webtransport_call_with_a_quiet_camera_and_data_stream_starts_and_moves() {
    let f = fixture("EdDSA").await;
    let kinds = || ["audio", "video", "data"].map(str::to_owned).to_vec();
    endpoint_caps(&f, &f.client, 0, kinds());
    let other = other_caps(&f, kinds());
    let media = json!({"audio":["g.711-mu"],"video":["vp8"],"data":["reliable-ordered"]});
    let (cid, first, second) = accepted_caps(&f, &other, "mixed", media).await;
    let mut peers = [
        Http3Peer::open(&f).await,
        Http3Peer::open_config(&f, &other).await,
    ];
    let connection = |index: usize| format!("quiet-connection-{index}");
    let mut voices = Vec::new();
    for (index, peer) in peers.iter_mut().enumerate() {
        let mut streams = vec![
            json!({"id":format!("quiet-voice-{index}"),"kind":"audio","direction":"sendrecv","codec_preferences":["g.711-mu"]}),
            json!({"id":format!("quiet-data-{index}"),"kind":"data","direction":"sendrecv","codec_preferences":["binary"]}),
        ];
        if index == 1 {
            streams.push(json!({"id":"quiet-camera","kind":"video","direction":"sendonly","codec_preferences":["vp8"]}));
        }
        let offer =
            json!({"substrate":"webtransport","capabilities":can(),"streams_offered":streams});
        let operation = format!("quiet-offer-{index}");
        let what = ("connection.offer", operation.as_str(), 0);
        let asked = command(peer, &cid, &connection(index), what, offer).await;
        voices.push(audio(&asked.expect("a new connection needs parameters")));
    }
    for (index, (peer, from)) in peers.iter_mut().zip([&second, &first]).enumerate() {
        let choice = json!({"subscriptions":[{"from_participant":from,"kinds":["audio"]}]});
        let operation = format!("quiet-hears-{index}");
        let what = ("stream.subscribe", operation.as_str(), 1);
        if let Some(asked) = command(peer, &cid, &connection(index), what, choice).await {
            voices[index] = audio(&asked);
        }
    }
    let (before, told) = call(&mut peers[0], &cid).await;
    assert_eq!((before.state.as_str(), told), ("accepted", [0; 2]));

    {
        let [a, b] = &peers;
        tokio::join!(
            decoded(a, b, voices[0], voices[1], 1, 16),
            decoded(b, a, voices[1], voices[0], 1001, 32),
        );
    }
    for peer in &mut peers {
        let mut told = [0; 2];
        let add = |all: &mut [usize; 2], more: [usize; 2]| {
            all.iter_mut().zip(more).for_each(|(a, b)| *a += b);
        };
        let until = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            let (now, more) = call(peer, &cid).await;
            add(&mut told, more);
            if now.state == "active" && told.iter().all(|times| *times > 0) {
                break;
            }
            assert!(
                tokio::time::Instant::now() < until,
                "audio flows both ways and the call is {}, told {told:?}",
                now.state
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
        add(&mut told, call(peer, &cid).await.1);
        assert_eq!(told, [1; 2], "started and ready, each told once");
    }

    let mut new = f.client.clone();
    new.device_id = "quiet-new-device".into();
    let endpoint = endpoint_caps(&f, &new, 2, kinds());
    let mut scope = Scope::collaboration(vec!["*".into()]);
    scope.operations.push("connection.replace".into());
    let until = chrono::Utc::now().timestamp() + 600;
    let store = &f.server.store;
    let key = store.issue(&f.client.identity_id, scope, until).unwrap();
    let mut http = canonical_http_config(&f);
    http.credential = key.token;
    let revision = call(&mut peers[0], &cid).await.0.topology_revision;
    let mut http = CanonicalHttpClient::open(http).await.unwrap();
    http.transition(TransitionCommand {
        operation_id: MOVE.into(),
        conversation_id: cid.clone(),
        session_id: SESSION.into(),
        connection_id: Some(connection(0)),
        expected_revision: revision,
        intent: TransitionIntent::Replace {
            endpoint_id: Some(endpoint),
            candidate_connid: None,
            retained_connid: connection(1),
            video: None,
        },
        payload_extensions: Default::default(),
    })
    .await
    .expect("a call that has started takes a move");
    let until = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let scope = connect_client::canonical::CommandScope {
            conversation_id: Some(cid.clone()),
            ..Default::default()
        };
        let now = http.operation_get(MOVE, scope).await.unwrap();
        if serde_json::to_value(now.state).unwrap() == "preparing" {
            break;
        }
        assert!(tokio::time::Instant::now() < until, "{now:?}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    for mut peer in peers {
        peer.close().await;
    }
    f.server.shutdown().await.unwrap();
}
