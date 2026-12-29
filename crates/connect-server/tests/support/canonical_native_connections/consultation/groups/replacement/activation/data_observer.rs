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

/// A device that took over a call sends a message on its own data stream,
/// as the device before it could.
#[tokio::test]
async fn production_native_data_of_a_moved_device_is_sent() {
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
        ActivationAudit::DataAfterMove,
    )
    .await;
}

/// See [`production_native_data_of_a_moved_device_is_sent`].
pub(in super::super) async fn after_move(
    f: &Fixture,
    peers: &mut [Peer],
    cid: &str,
    candidate: &str,
) {
    let to = peers[0].participant.clone();
    let scope = CommandScope {
        conversation_id: Some(cid.into()),
        session_id: Some("native-session".into()),
        connection_id: Some(candidate.into()),
        operation_id: Some("moved-device-sends-data".into()),
        expected_revision: None,
    };
    let input = json!({"msg_id":"moved-device-message","label":"replacement-data","to":[to],
        "content_type":"application/json","body":"{\"from\":\"the new device\"}"});
    let moved = &mut peers[2].client;
    let request = moved
        .send_value("message.send", input, scope)
        .await
        .unwrap();
    let answer = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let frame = moved.receive_control().await.unwrap();
            if frame.original()["in_reply_to"] == request {
                break frame;
            }
        }
    })
    .await
    .expect("the moved device's message got no answer within two seconds");
    eprintln!(
        "CONTRACT-OBSERVATION data after a move: answered {} {}",
        answer.kind(),
        answer.original()
    );
    let _ = f;
    assert_ne!(answer.kind(), "error", "{:?}", answer.original());
    // The device that was replaced claims the same data stream on its old
    // connection. Whatever is left of that connection, the message is never
    // taken: an error, or an ended connection, and nothing else.
    let scope = CommandScope {
        conversation_id: Some(cid.into()),
        session_id: Some("native-session".into()),
        connection_id: Some("codec-source".into()),
        operation_id: Some("replaced-device-sends-data".into()),
        expected_revision: None,
    };
    let input = json!({"msg_id":"replaced-device-message","label":"replacement-data",
        "to":[peers[0].participant.clone()],
        "content_type":"application/json","body":"{\"from\":\"the old device\"}"});
    let old = &mut peers[1].client;
    let outcome = match old.send_value("message.send", input, scope).await {
        Err(_) => "its connection has ended".to_string(),
        Ok(request) => {
            match tokio::time::timeout(Duration::from_secs(2), async {
                loop {
                    match old.receive_control().await {
                        Err(_) => break None,
                        Ok(frame) if frame.original()["in_reply_to"] == request => {
                            break Some(frame)
                        }
                        Ok(_) => {}
                    }
                }
            })
            .await
            {
                Ok(None) => "its connection has ended".to_string(),
                Ok(Some(frame)) => {
                    assert_eq!(frame.kind(), "error", "{:?}", frame.original());
                    format!("refused: {}", frame.original()["payload"])
                }
                Err(_) => panic!(
                    "the replaced device's message got no answer and its connection stayed open"
                ),
            }
        }
    };
    eprintln!("CONTRACT-OBSERVATION data of the replaced device after the move: {outcome}");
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
