//! A new device that starts its media with another offer than the one it
//! allocated with.
use super::*;

fn offer(stream: &str, codec: &str) -> serde_json::Value {
    serde_json::json!({
        "substrate": "quic",
        "capabilities": pcmu_capabilities(),
        "streams_offered": [{
            "id": stream, "kind": "audio", "direction": "sendrecv",
            "codec_preferences": [codec],
        }],
    })
}

/// The new device allocated with one stream and one codec name. A start that
/// names another stream, or the same stream with another codec name, is
/// refused, the same way each time it is said, and uses nothing up: the old
/// device hears the other person without a gap meanwhile, the call's
/// topology does not change, and the start with the offer as allocated still
/// takes the move to its end.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_start_with_another_offer_than_the_allocated_one_is_refused_and_uses_nothing_up() {
    let host = Host::start("EdDSA").await;
    let mut call = establish_call(&host).await;
    let (reader, _) = host.device(&host.owner.identity_id, "replace-reader", &[]);
    let new = device(&host, "replace-new", &["stream.subscribe"]);
    let revision = topology_revision(&reader, &call.cid).await;
    let command = replace_command("changed-start", &call.cid, revision, &new.endpoint);
    let mut controller = Controller::open(&host, REPLACE_OPS).await;
    let mut target = Target::open(&new.config).await;
    controller.http.transition(command.clone()).await.unwrap();
    let prepared = wait_preparing(&mut controller, &command).await;
    target
        .allocate_when_prepared(&mut controller, &command, &prepared)
        .await;

    let record = prepared.record_id.as_ref().unwrap().as_str().to_owned();
    let scope = CommandScope {
        conversation_id: Some(call.cid.clone()),
        session_id: Some(SESSION.into()),
        connection_id: Some(format!("replacement_{record}")),
        operation_id: Some(command.operation_id.clone()),
        expected_revision: Some(0),
    };
    // As allocated: stream "replacement-voice", codec name "g.711-mu".
    for (case, stream, codec) in [
        ("another stream", "another-voice", "g.711-mu"),
        ("another codec name", "replacement-voice", "pcmu"),
    ] {
        // The old device goes on hearing the other person all the while.
        let (refusals, during) = while_talking(&mut call.remote, &mut call.old, async {
            let mut refusals = Vec::new();
            // Said twice, the changed start gets the same answer twice.
            for _ in 0..2 {
                // Sent as the client's start sends it. The client itself
                // keeps one start per move, so the frame is written here.
                let mut changed = offer(stream, codec);
                changed["replacement_preparation"] = serde_json::json!({
                    "profile": "connect-replacement-media-v1",
                    "operation_record_id": record,
                });
                let request = target
                    .client
                    .send_value("connection.offer", changed, scope.clone())
                    .await
                    .unwrap();
                let reply = tokio::time::timeout(
                    Duration::from_secs(5),
                    receive_control(&mut target.client),
                )
                .await
                .unwrap_or_else(|_| panic!("{case}: the changed start got no reply"))
                .unwrap();
                assert_eq!(reply.original()["in_reply_to"], request, "{case}");
                assert_eq!(
                    reply.kind(),
                    "error",
                    "{case}: the changed start was taken: {:?}",
                    reply.original()
                );
                refusals.push(reply.original()["payload"].clone());
            }
            refusals
        })
        .await;
        assert_eq!(refusals[0]["code"], 409, "{case}: {:?}", refusals[0]);
        assert_eq!(
            refusals[0]["reason"], "operation_conflict",
            "{case}: {:?}",
            refusals[0]
        );
        assert_eq!(refusals[0]["code"], refusals[1]["code"], "{case}");
        assert_eq!(refusals[0]["reason"], refusals[1]["reason"], "{case}");
        assert!(during.heard >= 5, "{case}: {}", during.heard);
        assert!(
            during.max_gap <= MAX_PRE_CUT_GAP,
            "{case}: {:?}",
            during.max_gap
        );
        assert_eq!(
            state_of(&controller.status(&command).await.unwrap()),
            "preparing",
            "{case}"
        );
        assert_eq!(
            connection_state(&reader, &call.cid, OLD).await,
            Some(("ready".into(), 1)),
            "{case}"
        );
        assert_eq!(
            topology_revision(&reader, &call.cid).await,
            revision,
            "{case}"
        );
    }

    // Another device of the same person signs with another key. It is
    // refused as another caller, before anyone looks at what it offers.
    let other = device(&host, "replace-other", &["stream.subscribe"]);
    let mut stranger = Target::open(&other.config).await;
    let changed = serde_json::from_value(offer("another-voice", "g.711-mu")).unwrap();
    let (request, _) = stranger
        .client
        .begin_native_replacement_media(&command, &prepared, changed)
        .await
        .unwrap();
    let reply = tokio::time::timeout(
        Duration::from_secs(5),
        receive_control(&mut stranger.client),
    )
    .await
    .expect("the other device's start got no reply")
    .unwrap();
    assert_eq!(reply.original()["in_reply_to"], request);
    assert_eq!(reply.kind(), "error", "{:?}", reply.original());
    assert_eq!(
        reply.original()["payload"]["code"],
        403,
        "{:?}",
        reply.original()
    );
    let _ = stranger.client.shutdown().await;

    let (done, during) = while_talking(&mut call.remote, &mut call.old, async {
        target.begin_media(&command, &prepared).await;
        target.decode_private_audio().await;
        target.confirm_ready().await.unwrap();
        wait_terminal(&mut controller, &command).await
    })
    .await;
    assert_eq!(state_of(&done), "completed", "{done:?}");
    assert!(during.max_gap <= MAX_PRE_CUT_GAP, "{:?}", during.max_gap);
    let mut moved = target.party();
    talking(&mut call.remote, &mut moved, "after the move").await;
    ended(&reader, &call.cid, OLD, true).await;
    let _ = moved.client.shutdown().await;
    let _ = call.old.client.shutdown().await;
    let _ = call.remote.client.shutdown().await;
    host.finish().await;
}
