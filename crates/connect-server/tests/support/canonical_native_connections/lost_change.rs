//! A person signs the answer that lets them see a camera, but the change is
//! lost. The signature alone must not bring them any picture.
use super::*;

/// Ask for the camera and return the new offer that must be answered.
async fn ask(client: &mut CanonicalClient, f: &Fixture, cid: &str, operation: &str) -> Envelope {
    let scope = CommandScope {
        conversation_id: Some(cid.into()),
        session_id: Some("native-session".into()),
        connection_id: Some("lost-target".into()),
        operation_id: Some(operation.into()),
        expected_revision: Some(connection_stream_revision(f, "lost-target")),
    };
    client
        .send_value(
            "stream.subscribe",
            json!({"subscriptions":[{"strm_id":"lost-camera"}]}),
            scope,
        )
        .await
        .unwrap();
    let offer = client.receive_control().await.unwrap();
    assert_eq!(offer.kind(), "connection.offer", "{:?}", offer.original());
    offer
}
fn handle(setup: &Envelope, stream: &str) -> u16 {
    setup.original()["payload"]["substrate_setup"]["streams"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["strm_id"] == stream)
        .unwrap()["stream_local_id"]
        .as_u64()
        .unwrap() as u16
}
/// Read replies until the request itself is answered, and return how the
/// operation ended. Its trailing reply must not reach the next request.
async fn outcome(client: &mut CanonicalClient, operation: &str) -> String {
    tokio::time::timeout(Duration::from_secs(8), async {
        let mut ended = None;
        loop {
            let frame = client.receive_control().await.unwrap();
            let wire = frame.original();
            match frame.kind() {
                "error" => return "failed".into(),
                "operation.updated" if wire["payload"]["operation_id"] == operation => {
                    let state = wire["payload"]["state"].as_str().unwrap();
                    if !matches!(state, "accepted" | "preparing" | "committing") {
                        ended = Some(state.to_owned());
                    }
                }
                "ack" => {
                    if let Some(state) = ended {
                        return state;
                    }
                }
                kind => panic!("unexpected {kind}: {wire:?}"),
            }
        }
    })
    .await
    .expect("the change never ended")
}
async fn role(owner: &mut CanonicalClient, f: &Fixture, cid: &str, participant: &str, role: &str) {
    owner
        .session_command(Request {
            operation_id: format!("lost-{role}"),
            conversation_id: cid.into(),
            session_id: "native-session".into(),
            by_participant: None,
            expected_revision: Some(session_now(f).topology_revision),
            action: Action::Role {
                participant_id: participant.into(),
                role: role.into(),
            },
        })
        .await
        .unwrap();
}

#[tokio::test]
async fn a_signed_answer_to_a_lost_change_brings_no_video() {
    let f = Fixture::with_native_stream_scope("EdDSA", 12).await;
    ready_endpoint(&f).await;
    let config = party_with_capabilities(
        &f,
        &f.peer.identity_id,
        97,
        false,
        vec!["audio".into(), "video".into()],
    );
    let mut target = CanonicalClient::open(f.client.clone()).await.unwrap();
    let mut source = CanonicalClient::open(config.clone()).await.unwrap();
    // The camera's owner changes roles without reading the target's control.
    let mut owner = CanonicalClient::open(f.client.clone()).await.unwrap();
    let media = json!({"audio":["g.711-mu"],"video":["vp8"]});
    let cid = session_with_peer(
        &f,
        &mut target,
        Some(&mut source),
        "native",
        "voice+video",
        media.clone(),
        media,
    )
    .await;
    let voice = |id: &str| json!({"id":id,"kind":"audio","direction":"sendrecv","codec_preferences":["g.711-mu"]});
    let seen = negotiate_av(
        &mut target,
        &cid,
        "lost-target-offer",
        "lost-target",
        json!([voice("lost-monitor")]),
    )
    .await;
    let sent = negotiate_av(
        &mut source,
        &cid,
        "lost-source-offer",
        "lost-source",
        json!([
            voice("lost-voice"),
            {"id":"lost-camera","kind":"video","direction":"sendonly","codec_preferences":["vp8"]}
        ]),
    )
    .await;
    wait_native_operation(&f, &f.client.credential, &cid, "lost-target-offer").await;
    wait_native_operation(&f, &config.credential, &cid, "lost-source-offer").await;
    let publisher = sent.original()["payload"]["by_participant"]
        .as_str()
        .unwrap()
        .to_owned();
    let camera = handle(&sent, "lost-camera");

    let offer = ask(&mut target, &f, &cid, "lost-camera-first").await;
    let lost = handle(&offer, "lost-camera");
    // The source may not publish while the answer is on its way.
    role(&mut owner, &f, &cid, &publisher, "observer").await;
    future::answer(&mut target, &offer, false).await;
    let state = outcome(&mut target, "lost-camera-first").await;
    assert_ne!(state, "completed", "the change should have been lost");
    // From here on only the lost change can keep the picture away.
    role(&mut owner, &f, &cid, &publisher, "speaker").await;
    future::assert_vp8_absent(&source, &mut target, camera, lost).await;

    // The same camera arrives once a change is answered and recorded.
    let offer = ask(&mut target, &f, &cid, "lost-camera-second").await;
    let granted = handle(&offer, "lost-camera");
    future::answer(&mut target, &offer, false).await;
    assert_eq!(
        outcome(&mut target, "lost-camera-second").await,
        "completed"
    );
    assert_vp8_routes_from(&source, &mut target, camera, granted, 200).await;

    assert!(handle(&seen, "lost-monitor") != granted);
    for client in [&owner, &source, &target] {
        client.close();
    }
    f.server.shutdown().await.unwrap();
}
