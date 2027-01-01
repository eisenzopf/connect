//! A device changes the codec of its voice in a running call.
use super::{connection_offer_support::*, running_call::Line, *};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn after_a_change_of_codec() {
    let mut l = Line::new(&["g.711-mu", "g.711-a"]).await;
    establish_call(&mut l.r).await;
    let (guest, cid) = (l.guest.clone(), l.r.cid.clone());
    let change = json!({"action":"codec-renegotiate","streams":["guest-voice"],"codec_preferences":["pcma"]});

    // Its device never said that it has this codec.
    let scope = l.scope("codec-unknown").await;
    let refused =
        l.r.guest
            .request_value("connection.update", change.clone(), scope)
            .await;
    let refused = answer(refused);
    assert!(
        !matches!(&refused, Ok(record) if record["state"] == "completed"),
        "{refused:?}"
    );
    l.watch
        .did(&guest, &cid, "codec-unknown", "connection.update, refused")
        .await;

    let mut both = capabilities();
    let mut pcma = both["audio_codecs"][0].clone();
    pcma["name"] = json!("pcma");
    both["audio_codecs"].as_array_mut().unwrap().push(pcma);
    let scope = l.scope("has-pcma").await;
    let me = l.r.participants[&l.r.guest_config.identity_id].clone();
    let has =
        l.r.guest
            .advertise_native_capabilities(scope, &me, both.clone(), "network-adapt");
    has.await.unwrap();
    l.watch
        .did(&guest, &cid, "has-pcma", "capability.advertise, done")
        .await;

    let scope = l.scope("codec").await;
    let device = &mut l.r.guest;
    let sent = device.send_value("connection.update", change, scope.clone());
    sent.await.unwrap();
    let offer = next_control(device).await;
    assert_eq!(offer.kind(), "connection.offer", "{:?}", offer.original());
    let mut confirmed = callback_answer(&offer);
    confirmed.capabilities = both;
    let sent = device
        .answer_connection_offer(&offer, confirmed, &scope)
        .await;
    sent.unwrap();
    let ended = next_control(device).await;
    let ended = ended.original();
    assert_eq!(ended["payload"]["state"], "completed", "{ended}");
    assert_eq!(next_control(device).await.kind(), "ack");
    l.watch
        .did(&guest, &cid, "codec", "connection.update, done")
        .await;

    // The same for the whole call.
    let revision = l.watch.call_revision(&l.host, &cid, SESSION).await;
    let codecs =
        json!({"kind":"codec-renegotiate","details":{"codec_preferences":["g.711-mu","g.711-a"]}});
    let call = in_call(&cid, SESSION, Some(revision));
    l.watch
        .done(
            &l.host,
            "session.update",
            "codecs-of-the-call",
            call,
            codecs,
        )
        .await;

    // Back again, but the device goes away before it answers.
    let back = json!({"action":"codec-renegotiate","streams":["guest-voice"],"codec_preferences":["pcmu"]});
    let scope = l.scope("codec-back").await;
    let device = &mut l.r.guest;
    let sent = device.send_value("connection.update", back, scope);
    sent.await.unwrap();
    let offer = next_control(device).await;
    assert_eq!(offer.kind(), "connection.offer", "{:?}", offer.original());
    device.close();
    let config = l.r.guest_config.clone();
    wait_connection(&l.r.f, &config, &cid, "guest-conn", "retired").await;
    l.watch
        .did(&guest, &cid, "codec-back", "connection.update, failed")
        .await;
    l.restarts().await;
}
