//! The SDK owns one signed reader. The declaration's ACK, real live
//! membership events, and subsequent commands must stay independently usable.
use super::*;
use connect_protocol::events::JournalData;
use std::collections::BTreeSet;

async fn advertise(
    client: &Client,
    target: &sdk::Connection,
    participant: &sdk::ConnectionSnapshot,
    id: &str,
    descriptor: serde_json::Value,
) -> serde_json::Value {
    let raw = client.raw();
    let request = raw.validate(json!({
        "v":2,"type":"capability.advertise","id":"local","ts":chrono::Utc::now(),
        "cid":target.conversation_id().as_str(),"sid":target.session_id().as_str(),
        "connid":target.id().as_str(),"operation_id":id,"expected_revision":2,
        "payload":{"by_participant":participant.participant_id.as_str(),"trigger":"endpoint-change",
                   "capabilities":descriptor}
    })).unwrap();
    let replies = raw.request(request, options()).await.unwrap_or_else(|e| {
        panic!(
            "{id} lost catalog reply. {:?} {:?} {:?}",
            e.kind, e.certainty, e.problem
        )
    });
    assert_eq!(replies.len(), 2);
    assert_eq!(replies[0].kind(), "operation.updated");
    assert_eq!(replies[1].kind(), "ack");
    let update = replies[0].to_json();
    let ack = replies[1].to_json();
    assert_eq!(update["in_reply_to"], ack["in_reply_to"]);
    assert!(ack["in_reply_to"].as_str().is_some_and(|s| !s.is_empty()));
    for frame in [&update, &ack] {
        assert_eq!(frame["cid"], target.conversation_id().as_str());
        assert_eq!(frame["sid"], target.session_id().as_str());
        assert_eq!(frame["connid"], target.id().as_str());
        assert_eq!(frame["operation_id"], id);
    }
    let observed = &update["payload"];
    assert_eq!(observed["state"], "completed");
    assert_eq!(observed["result"]["capabilities"], descriptor);
    assert_eq!(observed["result"]["stream_revision"], 2);
    assert_eq!(observed["result"]["resources_changed"], false);
    assert!(observed["record_id"]
        .as_str()
        .is_some_and(|s| !s.is_empty()));
    observed["record_id"].clone()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn signed_sdk_owns_catalog_replies_while_delivering_both_joins_and_start() {
    let f = Fixture::with_native_end_scope("EdDSA", 16).await;
    let (host, sending, guest, receiving, _) = room::open_with(&f, &["capability.advertise"]).await;
    // Joining is evidence of actual ingress. Give each participant a
    // sender and an explicitly subscribed receiver, as in the direct peer case.
    let voice = |id| one(stream(id, Medium::Audio, Direction::Sendrecv, "g.711-mu"));
    let source = room::offer(&sending, "audio-source", voice("voice")).await;
    let target = room::offer(&receiving, "monitor", voice("monitor-audio")).await;
    let publisher = source.refresh(options()).await.unwrap();
    let listener = target.refresh(options()).await.unwrap();
    for (connection, peer, id) in [
        (&target, &publisher, "select-catalog-sender"),
        (&source, &listener, "select-monitor-sender"),
    ] {
        let selected = connection
            .subscribe(
                one(StreamSelector::Participant {
                    participant_id: peer.participant_id.clone(),
                    kinds: None,
                }),
                revision(1),
                mutation(id),
            )
            .await
            .unwrap()
            .wait(options())
            .await
            .unwrap();
        assert_eq!(selected.value.stream_revision, revision(2));
    }
    let mut events = host
        .conversation_by_id(source.conversation_id().clone())
        .events(None, options());
    assert!(events.snapshot().await.unwrap().is_some());
    let first = json!({"audio_codecs":[{"name":"pcmu","params":{}}]});
    let before = advertise(&guest, &target, &listener, "sdk-catalog", first.clone()).await;
    let voice = source.stream_by_id("voice".parse().unwrap());
    let monitor = target
        .native_negotiation()
        .unwrap()
        .unwrap()
        .streams
        .into_iter()
        .find(|s| s.medium == Medium::Audio && s.direction == Direction::Sendrecv)
        .unwrap();
    let output = target.stream_by_id(monitor.id);
    let clock = Instant::now();
    let reverse = f.temp.path().join("monitor");
    std::fs::create_dir(&reverse).unwrap();
    let ((), (), withdrawn) = tokio::join!(
        audio_only(voice.clone(), output.clone(), 0, clock, f.temp.path()),
        audio_only(output.clone(), voice.clone(), 0, clock, &reverse),
        advertise(&guest, &target, &listener, "sdk-withdraw", json!({}))
    );
    assert_ne!(before, withdrawn);
    let mut members = BTreeSet::new();
    let mut started = false;
    for _ in 0..8 {
        let event = events.next().await.unwrap().unwrap();
        assert_eq!(&event.conversation_id, source.conversation_id());
        assert_eq!(event.session_id.as_ref(), Some(source.session_id()));
        match serde_json::from_value::<JournalData>(event.data).unwrap() {
            JournalData::SessionParticipantJoined(join) => {
                let expected = if join.via_connection == source.id().as_str() {
                    &publisher
                } else {
                    assert_eq!(join.via_connection, target.id().as_str());
                    &listener
                };
                assert_eq!(join.membership_epoch, expected.membership_epoch);
                assert_eq!(
                    join.participant.participant_id,
                    expected.participant_id.as_str()
                );
                assert!(members.insert(join.via_connection));
            }
            JournalData::SessionStarted(fact) => {
                assert!(!started);
                assert_eq!(fact.participants_present.len(), 2);
                assert_eq!(fact.active_connections.len(), 2);
                started = true;
            }
            _ => continue,
        }
        if started && members.len() == 2 {
            break;
        }
    }
    assert!(started && members.len() == 2);
    assert_eq!(
        advertise(&guest, &target, &listener, "sdk-catalog", first).await,
        before
    );
    assert_eq!(
        advertise(&guest, &target, &listener, "sdk-withdraw", json!({})).await,
        withdrawn
    );
    assert_eq!(
        target
            .native_negotiation()
            .unwrap()
            .unwrap()
            .stream_revision,
        revision(2)
    );
    drain(&output).await;
    drain(&voice).await;
    tokio::join!(
        audio_only(voice.clone(), output.clone(), 100, clock, f.temp.path()),
        audio_only(output, voice, 100, clock, &reverse)
    );
    assert_eq!(sending.refresh(options()).await.unwrap().state, "active");
    events.close().await.unwrap();
    host.close(options()).await.unwrap();
    guest.close(options()).await.unwrap();
    f.server.shutdown().await.unwrap();
}
