//! A person who is in a running call adds a medium to it. Nobody's sound
//! changes by that alone, and the new medium needs its own Connections.
use super::*;
use connect_protocol::{
    membership::{MembershipAction, MembershipRequest},
    Outcome,
};
use rvoip_uctp::substrate::{observe_rtp_datagram, pack, MediaDatagram};

fn everything() -> Value {
    json!({"audio":["g.711-mu"],"video":["vp8"],"screen":["vp8"]})
}

/// A person's login without the right to change a call.
fn no_updates() -> Scope {
    let mut scope = guest_scope();
    scope.operations.retain(|o| o != "session.update");
    scope
}

fn change(r: &Room, operation: &str, revision: u64, action: Action) -> Request {
    Request {
        operation_id: operation.into(),
        conversation_id: r.cid.clone(),
        session_id: SESSION.into(),
        by_participant: None,
        expected_revision: Some(revision),
        action,
    }
}

fn add(r: &Room, operation: &str, revision: u64, kind: &str) -> Request {
    let media = vec![kind.into()];
    change(r, operation, revision, Action::Upgrade { media })
}

/// The SDK names every 501 of the server `unsupported-command`, so also its
/// refusal `unsupported-feature`.
fn refused(result: connect_client::Result<Outcome>, code: &str, case: &str) {
    assert!(
        matches!(&result, Err(ClientError::Application(e)) if e.code == code),
        "{case}: {result:?}"
    );
}

async fn call_view(r: &Room) -> Value {
    let mut host = http(&r.f, &r.f.client.credential).await;
    let query = rvoip_uctp::v2::payloads::ConversationGet {
        page: None,
        limit: None,
    };
    let page = host.conversation_snapshot(&r.cid, query).await.unwrap();
    let call = page.items.iter().find(|item| item["kind"] == "session");
    call.unwrap()["data"].clone()
}

/// What everybody can read about the call: its media and its revision.
async fn call_now(r: &Room) -> (Value, u64) {
    let call = call_view(r).await;
    (
        call["media"].clone(),
        call["topology_revision"].as_u64().unwrap(),
    )
}

/// A call runs once everybody who accepted it sends and hears sound.
async fn let_it_run(r: &Room, call: &Call, extras: &[(usize, u16)]) {
    let until = tokio::time::Instant::now() + Duration::from_secs(5);
    let mut sequence = 1;
    while call_view(r).await["state"] != "active" {
        assert!(
            tokio::time::Instant::now() < until,
            "{}",
            call_view(r).await
        );
        let extras = extras.iter().map(|(i, handle)| (&r.extras[*i].0, *handle));
        let both = [(&r.host, call.host_handle), (&r.guest, call.guest_handle)];
        for (client, handle) in both.into_iter().chain(extras) {
            let frame = rtp(handle, sequence);
            client.send_native_media_datagram(&frame).unwrap();
        }
        sequence += 1;
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// One screen stream on a Connection of its own, up to its completion.
async fn offer_screen(
    client: &mut CanonicalClient,
    cid: &str,
    connection: &str,
    stream: &str,
    direction: &str,
) -> u16 {
    let mut can = capabilities();
    can["video_codecs"] = json!([{"name":"vp8","params":{"sample_rate":90000,"channels":0}}]);
    let operation = format!("offer-{connection}");
    let scope = offer_scope(cid, connection, &operation);
    let streams =
        json!([{"id":stream,"kind":"screen","direction":direction,"codec_preferences":["vp8"]}]);
    let offer = json!({"substrate":"quic","capabilities":can,"streams_offered":streams});
    client
        .send_value("connection.offer", offer, scope.clone())
        .await
        .unwrap();
    let answer = next_control(client).await;
    assert_eq!(answer.kind(), "connection.answer", "{answer:?}");
    let callback = next_control(client).await;
    assert_eq!(callback.kind(), "connection.offer", "{callback:?}");
    let mut confirmed = callback_answer(&callback);
    confirmed.capabilities = can;
    client
        .answer_connection_offer(&callback, confirmed, &scope)
        .await
        .unwrap();
    let setup = &answer.original()["payload"]["substrate_setup"]["streams"][0];
    assert_eq!(setup["kind"], "screen");
    setup["stream_local_id"].as_u64().unwrap() as u16
}

/// The guest shares a screen and the host receives its picture.
async fn share_screen(r: &mut Room) {
    const FRAME: &[u8] = include_bytes!("../fixtures/gate6-vp8-black-640x360.vp8");
    let cid = r.cid.clone();
    let source = offer_screen(&mut r.guest, &cid, "guest-screen", "desktop", "sendonly").await;
    offer_screen(&mut r.host, &cid, "host-screen", "monitor", "recvonly").await;
    let done = OperationState::Completed;
    wait_signed_operation(&r.f, &r.guest_config, &cid, "offer-guest-screen", done).await;
    wait_operation(
        &r.f,
        &r.f.client.credential,
        &cid,
        "offer-host-screen",
        done,
    )
    .await;
    let scope = CommandScope {
        expected_revision: Some(1),
        ..offer_scope(&cid, "host-screen", "host-watches")
    };
    let select = json!({"subscriptions":[{"strm_id":"desktop"}]});
    let request = r
        .host
        .send_value("stream.subscribe", select, scope.clone())
        .await
        .unwrap();
    let callback = next_control(&mut r.host).await;
    assert_eq!(callback.kind(), "connection.offer", "{callback:?}");
    let streams = callback.original()["payload"]["substrate_setup"]["streams"].clone();
    let mut streams = streams.as_array().unwrap().iter();
    let handle = streams.find(|s| s["strm_id"] == "desktop").unwrap();
    let handle = handle["stream_local_id"].as_u64().unwrap() as u16;
    let mut confirmed = callback_answer(&callback);
    confirmed.capabilities = json!({"audio_codecs":capabilities()["audio_codecs"],"video_codecs":[{"name":"vp8","params":{"sample_rate":90000,"channels":0}}],"max_streams_per_connection":8,"identity_assurance_offered":"identified"});
    r.host
        .answer_connection_offer(&callback, confirmed, &scope)
        .await
        .unwrap();
    let watching = &r.f.client.credential;
    wait_operation(&r.f, watching, &cid, "host-watches", done).await;

    loop {
        let reply = next_control(&mut r.host).await;
        if reply.kind() == "ack" && reply.original()["in_reply_to"] == request {
            break;
        }
    }

    let guest = &r.guest;
    let sending = async {
        for sequence in 1..30u16 {
            let mut rtp = vec![0x80, 0x80 | 96];
            rtp.extend_from_slice(&sequence.to_be_bytes());
            rtp.extend_from_slice(&(u32::from(sequence) * 9000).to_be_bytes());
            rtp.extend_from_slice(&0x6476_7001u32.to_be_bytes());
            rtp.push(0x10);
            rtp.extend_from_slice(FRAME);
            let packet = pack(&MediaDatagram {
                flags: 0,
                stream_local_id: source,
                seq: u32::from(sequence),
                payload: rtp.into(),
            });
            guest.send_native_media_datagram(&packet).unwrap();
            tokio::time::sleep(Duration::from_millis(40)).await;
        }
    };
    let host = &mut r.host;
    let receiving = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let bytes = host.receive_native_media_datagram().await.unwrap();
            let Ok(packet) = observe_rtp_datagram(&bytes) else {
                continue;
            };
            let raw = packet.rtp.packet().serialize().unwrap();
            if packet.stream_local_id == handle && raw.ends_with(FRAME) {
                return;
            }
        }
    });
    let ((), seen) = tokio::join!(sending, receiving);
    seen.expect("the host sees the shared screen");
}

async fn close(r: Room) {
    drop((r.host, r.guest, r.extras));
    r.f.server.shutdown().await.unwrap();
}

/// The invited person accepted a screen, so they may add one while the call
/// runs. Before that, and for a codec, it stays with who started the call.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_invited_person_adds_a_screen_to_the_running_call_and_shares_it() {
    let extras = vec![guest_scope(), guest_scope(), no_updates()];
    let yes = || Some(everything());
    let sound = Some(json!({"audio":["g.711-mu"],"video":["vp8"]}));
    let answers = vec![yes(), sound, None, yes()];
    let mut r = room_with_answers(
        guest_scope(),
        extras,
        everything(),
        answers,
        &["audio", "screen"],
    )
    .await;
    let before = call_now(&r).await;
    let revision = before.1;
    assert_eq!(before.0, json!(["audio"]));
    let codec = || Action::Renegotiate {
        codec_preferences: vec!["g.711-mu".into()],
    };

    let early = add(&r, "too-early", revision, "screen");
    refused(
        r.guest.session_command(early).await,
        "forbidden",
        "before the call runs",
    );
    let call = establish_call(&mut r).await;
    let mut handles = vec![];
    for index in [0, 2] {
        let (client, config, _) = &mut r.extras[index];
        let names = ["conn", "offer", "voice"].map(|n| format!("extra-{index}-{n}"));
        let [connection, operation, stream] = &names;
        let pending = offer_connection(client, &r.cid, connection, operation, stream).await;
        let done = OperationState::Completed;
        wait_signed_operation(&r.f, config, &r.cid, operation, done).await;
        handles.push((index, pending.handle()));
    }
    for (index, other) in [(0, 2), (2, 0)] {
        let (connection, source) = (
            format!("extra-{index}-conn"),
            format!("extra-{other}-voice"),
        );
        let listens = format!("extra-{index}-hears");
        let client = &mut r.extras[index].0;
        subscribe(client, &r.cid, &connection, &listens, &source).await;
    }
    let early = add(&r, "connected-only", revision, "screen");
    refused(
        r.guest.session_command(early).await,
        "forbidden",
        "before anybody was heard",
    );
    let_it_run(&r, &call, &handles).await;
    for (index, code, case) in [
        (0, "unsupported-command", "a screen they did not accept"),
        (1, "unsupported-command", "an open invitation"),
        (2, "forbidden", "a login without session.update"),
    ] {
        let request = add(&r, &format!("refused-{index}"), revision, "screen");
        let answer = r.extras[index].0.session_command(request).await;
        refused(answer, code, case);
    }
    let mut narrow = guest_scope();
    narrow.recipients = vec![r.f.client.identity_id.clone()];
    let until = chrono::Utc::now().timestamp() + 600;
    let store = &r.f.server.store;
    let narrow = store.issue(&r.guest_config.identity_id, narrow, until);
    let request = add(&r, "narrow", revision, "screen");
    let mut narrow = http(&r.f, &narrow.unwrap().token).await;
    refused(
        narrow.session_command(request).await,
        "forbidden",
        "a login that does not reach everybody",
    );
    let codec_change = change(&r, "codec-by-guest", revision, codec());
    refused(
        r.guest.session_command(codec_change).await,
        "forbidden",
        "the codec",
    );
    assert_eq!(call_now(&r).await, before);

    // The medium alone changes nobody's Connections and nobody's sound.
    let devices = connections(&r.f, &r.f.client.credential, &r.cid).await;
    let request = add(&r, "add-screen", revision, "screen");
    let mut second = CanonicalClient::open(r.guest_config.clone()).await.unwrap();
    let idle = baseline(&r.guest, call.guest_handle, &mut r.host, 1000).await;
    let (added, heard) = with_audio(&r.guest, call.guest_handle, &mut r.host, 3000, async {
        second.session_command(request.clone()).await
    })
    .await;
    let added = added.unwrap();
    assert_continuous("a screen is added", &idle, &heard);
    let Outcome::SessionControl(result) = &added else {
        panic!("{added:?}")
    };
    assert_eq!(result.session.media, ["audio", "screen"]);
    assert_eq!(
        call_now(&r).await,
        (json!(["audio", "screen"]), revision + 1)
    );
    assert_eq!(
        connections(&r.f, &r.f.client.credential, &r.cid).await,
        devices
    );
    let idle = baseline(&r.host, call.host_handle, &mut r.guest, 1000).await;
    assert!(idle.after > 10, "the guest hears the host: {idle:?}");

    share_screen(&mut r).await;
    let heard = baseline(&r.guest, call.guest_handle, &mut r.host, 6000).await;
    assert!(heard.after > 10, "sound beside the screen: {heard:?}");

    // Everybody's device goes away. Until the call ends or somebody is back,
    // nobody adds anything, and the sender still gets the old answer.
    for kind in ["screen", "conn"] {
        for (client, who) in [(&mut r.guest, "guest"), (&mut r.host, "host")] {
            let connection = format!("{who}-{kind}");
            end_connection(client, &r.cid, &connection, &format!("end-{connection}")).await;
        }
    }
    for index in [0, 2] {
        let connection = format!("extra-{index}-conn");
        let client = &mut r.extras[index].0;
        end_connection(client, &r.cid, &connection, &format!("end-{connection}")).await;
    }
    let late = add(&r, "late-by-guest", revision + 1, "video");
    assert!(r.guest.session_command(late).await.is_err());
    let late = add(&r, "late-by-host", revision + 1, "video");
    assert!(r.host.session_command(late).await.is_err());
    assert_eq!(
        call_now(&r).await,
        (json!(["audio", "screen"]), revision + 1)
    );
    assert_eq!(
        r.guest.session_command(request.clone()).await.unwrap(),
        added
    );

    // The saved answer is the sender's own after a restart as well.
    drop((r.host, r.guest, r.extras, second));
    r.f.server.shutdown().await.unwrap();
    let server = RunningCanonicalServer::start(r.f.config.clone())
        .await
        .unwrap();
    let mut config = r.guest_config.clone();
    config.endpoint = server.address;
    let mut guest = CanonicalClient::open(config).await.unwrap();
    assert_eq!(guest.session_command(request).await.unwrap(), added);
    drop(guest);
    server.shutdown().await.unwrap();
}

/// The invitation offered no screen. Nobody adds one to the running call: not
/// the invited person, whatever their own answer named, and not who started
/// the call.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn nobody_adds_a_screen_that_the_invitation_did_not_offer() {
    let offer = json!({"audio":["g.711-mu"],"video":["vp8"]});
    let answers = vec![Some(everything())];
    let media = &["audio", "screen"];
    let mut r = room_with_answers(guest_scope(), vec![], offer, answers, media).await;
    let call = establish_call(&mut r).await;
    let_it_run(&r, &call, &[]).await;
    let before = call_now(&r).await;
    assert_eq!(before.0, json!(["audio"]));
    let request = add(&r, "guest-adds-unoffered", before.1, "screen");
    refused(
        r.guest.session_command(request).await,
        "unsupported-command",
        "a screen that was not offered, by the invited person",
    );
    let request = add(&r, "host-adds-unoffered", before.1, "screen");
    refused(
        r.host.session_command(request).await,
        "unsupported-command",
        "a screen that was not offered, by who started the call",
    );
    assert_eq!(call_now(&r).await, before);
    close(r).await;
}

/// The invitation offered a screen and one invited person's answer named
/// sound and camera only. That person adds no screen. Who started the call
/// adds one for those who accepted it, and the person who did not is refused a
/// Connection for it and is sent no picture.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn who_did_not_accept_a_screen_adds_none_and_is_shown_none() {
    const FRAME: &[u8] = include_bytes!("../fixtures/gate6-vp8-black-640x360.vp8");
    let sound = Some(json!({"audio":["g.711-mu"],"video":["vp8"]}));
    let answers = vec![Some(everything()), sound];
    let (extras, media) = (vec![guest_scope()], &["audio", "screen"]);
    let mut r = room_with_answers(guest_scope(), extras, everything(), answers, media).await;
    let call = establish_call(&mut r).await;
    let cid = r.cid.clone();
    let (client, config, _) = &mut r.extras[0];
    let pending = offer_connection(client, &cid, "other-conn", "other-offer", "other-voice").await;
    let done = OperationState::Completed;
    wait_signed_operation(&r.f, config, &cid, "other-offer", done).await;
    subscribe(client, &cid, "other-conn", "other-hears", "host-voice").await;
    let_it_run(&r, &call, &[(0, pending.handle())]).await;
    let before = call_now(&r).await;
    assert_eq!(before.0, json!(["audio"]));

    let request = add(&r, "by-who-did-not-accept", before.1, "screen");
    refused(
        r.extras[0].0.session_command(request).await,
        "unsupported-command",
        "a screen they did not accept",
    );
    assert_eq!(call_now(&r).await, before);
    let request = add(&r, "by-the-starter", before.1, "screen");
    let added = r.host.session_command(request).await.unwrap();
    let Outcome::SessionControl(added) = added else {
        panic!("{added:?}")
    };
    assert_eq!(added.session.media, ["audio", "screen"]);

    share_screen(&mut r).await;
    let mut can = capabilities();
    can["video_codecs"] = json!([{"name":"vp8","params":{"sample_rate":90000,"channels":0}}]);
    let scope = offer_scope(&cid, "other-screen", "offer-other-screen");
    let streams =
        json!([{"id":"watch","kind":"screen","direction":"recvonly","codec_preferences":["vp8"]}]);
    let offer = json!({"substrate":"quic","capabilities":can,"streams_offered":streams});
    let other = &mut r.extras[0].0;
    other
        .send_value("connection.offer", offer, scope)
        .await
        .unwrap();
    let answer = next_control(other).await;
    assert_eq!(answer.kind(), "error", "{answer:?}");
    assert_eq!(answer.original()["payload"]["code"], 403, "{answer:?}");
    // Nothing of the picture that the host saw reached this person's device.
    let quiet = tokio::time::timeout(Duration::from_millis(500), async {
        loop {
            let bytes = other.receive_native_media_datagram().await.unwrap();
            if let Ok(packet) = observe_rtp_datagram(&bytes) {
                let raw = packet.rtp.packet().serialize().unwrap();
                assert!(!raw.ends_with(FRAME), "a screen picture was sent");
            }
        }
    });
    assert!(quiet.await.is_err());
    close(r).await;
}

/// Who is not in the call any more adds nothing to it, and being back in the
/// conversation does not bring the old acceptance back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn nobody_adds_a_screen_after_leaving_or_being_removed() {
    let yes = || Some(everything());
    let answers = vec![yes(), yes(), yes()];
    let extras = vec![guest_scope(), guest_scope()];
    let mut r = room_with_answers(
        guest_scope(),
        extras,
        everything(),
        answers,
        &["audio", "screen"],
    )
    .await;
    establish_call(&mut r).await;

    let left = r.participants[&r.extras[0].2].clone();
    let leave = Action::Leave {
        participant_id: left,
    };
    let (_, revision) = call_now(&r).await;
    let request = change(&r, "leave", revision, leave);
    r.extras[0].0.session_command(request).await.unwrap();
    let (media, revision) = call_now(&r).await;
    let request = add(&r, "after-leaving", revision, "screen");
    refused(
        r.extras[0].0.session_command(request).await,
        "unsupported-command",
        "after leaving",
    );

    let store = r.f.server.store.clone();
    let until = chrono::Utc::now().timestamp() + 600;
    let admin = store
        .issue(&r.f.client.identity_id, Scope::operator(), until)
        .unwrap()
        .id;
    let person = r.extras[1].2.clone();
    let people = store
        .membership_snapshot(&admin, &r.cid)
        .unwrap()
        .participants;
    let old = people.iter().find(|p| p.identity_id == person).unwrap();
    for (case, step) in [
        (
            "removed",
            MembershipAction::Remove {
                participant_id: old.participant_id.clone(),
                reason: None,
            },
        ),
        (
            "readmitted",
            MembershipAction::Add {
                identity_id: person.clone(),
                kind: old.kind.clone(),
                role: old.role.clone(),
            },
        ),
    ] {
        let request = MembershipRequest {
            operation_id: case.into(),
            conversation_id: r.cid.clone(),
            expected_revision: store.membership_snapshot(&admin, &r.cid).unwrap().revision,
            change: step,
        };
        let service = &r.f.server.service;
        service
            .execute_membership(admin.clone(), request)
            .await
            .unwrap();
        let (_, revision) = call_now(&r).await;
        let request = add(&r, &format!("{case}-adds"), revision, "screen");
        let mut again = http(&r.f, &r.extras[1].1.credential).await;
        let answer = again.session_command(request).await;
        assert!(answer.is_err(), "{case}: {answer:?}");
        assert_eq!(call_now(&r).await.0, media, "{case}");
    }
    close(r).await;
}

/// The second person is still connecting when the call's media or codecs
/// change. Their Connection is completed as it was offered, and both hear
/// each other.
async fn connects_while_the_call_changes(action: Action, media: Value) -> Room {
    let answers = vec![Some(everything())];
    let mut r = room_with_answers(
        guest_scope(),
        vec![],
        everything(),
        answers,
        &["audio", "screen"],
    )
    .await;
    let cid = r.cid.clone();
    let done = OperationState::Completed;
    let host = offer_connection(&mut r.host, &cid, "host-conn", "host-offer", "host-voice").await;
    let own = r.f.client.credential.clone();
    wait_operation(&r.f, &own, &cid, "host-offer", done).await;
    let guest = begin_offer(
        &mut r.guest,
        &cid,
        "guest-conn",
        "guest-offer",
        "guest-voice",
    )
    .await;

    let (_, revision) = call_now(&r).await;
    let request = change(&r, "while-connecting", revision, action);
    r.host.session_command(request).await.unwrap();
    let after = (media, revision + 1);
    assert_eq!(call_now(&r).await, after);

    confirm(&mut r.guest, &guest).await;
    wait_signed_operation(&r.f, &r.guest_config, &cid, "guest-offer", done).await;
    subscribe(&mut r.host, &cid, "host-conn", "host-hears", "guest-voice").await;
    subscribe(
        &mut r.guest,
        &cid,
        "guest-conn",
        "guest-hears",
        "host-voice",
    )
    .await;
    let at_host = baseline(&r.guest, guest.handle(), &mut r.host, 1000).await;
    let at_guest = baseline(&r.host, host.handle(), &mut r.guest, 1000).await;
    assert!(
        at_host.after > 10 && at_guest.after > 10,
        "{at_host:?} {at_guest:?}"
    );
    r
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_screen_added_while_the_second_person_connects_costs_nobody_the_sound() {
    let media = vec!["screen".into()];
    let after = json!(["audio", "screen"]);
    let mut r = connects_while_the_call_changes(Action::Upgrade { media }, after).await;
    share_screen(&mut r).await;
    close(r).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_codec_preferred_while_the_second_person_connects_costs_nobody_the_sound() {
    let codec_preferences = vec!["g.711-mu".into()];
    let action = Action::Renegotiate { codec_preferences };
    let r = connects_while_the_call_changes(action, json!(["audio"])).await;
    close(r).await;
}
