//! One browser connection has one name, one operation at a time and one
//! credential, whichever part of the server owns it.
use super::membership_change::{talk, talk_as, Frames};
use super::*;

/// Both people hear each other now, not only in frames that were waiting.
pub(super) async fn both_hear(hears: &mut [Frames; 2]) {
    for (rx, sign) in hears.iter_mut().zip([-1, 1]) {
        while rx.try_recv().is_ok() {}
        audible(rx, sign).await;
    }
}

/// A second credential for the same device and signing key, for `seconds`.
fn successor(f: &Fixture, config: &CanonicalClientConfig, seconds: i64) -> String {
    successor_who_may(f, config, seconds, &[])
}

/// The same, for these operations too.
pub(super) fn successor_who_may(
    f: &Fixture,
    config: &CanonicalClientConfig,
    seconds: i64,
    operations: &[&str],
) -> String {
    let store = &f.server.store;
    let actor = store.authenticate(&config.credential).unwrap();
    let mut scope = actor.scope.clone();
    scope
        .operations
        .extend(operations.iter().map(|name| (*name).to_owned()));
    let next = store
        .issue(
            &actor.identity_id,
            scope,
            chrono::Utc::now().timestamp() + seconds,
        )
        .unwrap();
    let bound = store
        .resolve_peer_signing_key(
            &actor.credential_id,
            "tnt_default",
            &config.signing_key_id,
            &config.signing_algorithm,
        )
        .unwrap();
    let admin = store.authenticate(&f.admin).unwrap().credential_id;
    let revision = store
        .signing_key_revision_for_test(&admin, &config.signing_key_id)
        .unwrap();
    let command = ProvisioningCommand::SigningKey {
        operation_id: "browser-successor".into(),
        identity_id: actor.identity_id,
        credential_id: next.id.clone(),
        device_id: config.device_id.clone(),
        key_id: config.signing_key_id.clone(),
        algorithm: SigningAlgorithm::EdDSA,
        public_key: URL_SAFE_NO_PAD.encode(bound.public_key),
        not_before: bound.not_before,
        expires_at: bound.expires_at,
        expected_revision: Some(revision),
    };
    store.execute_provisioning(&admin, command).unwrap();
    next.token
}

/// The first person no longer hears or is heard, at most `within` from now.
pub(super) async fn cut_off(hears: &mut [Frames; 2], within: Duration) {
    let [gone, stays] = hears;
    let quiet = Duration::from_millis(300);
    tokio::time::timeout(within, async {
        while let Ok(Some(_)) = tokio::time::timeout(quiet, gone.recv()).await {}
    })
    .await
    .expect("a browser without a credential keeps its connection");
    inaudible(stays).await;
}

async fn refresh(ws: &mut Peer, token: &str) -> Envelope {
    let request = envelope(
        "auth.refresh",
        json!({"method":"bearer","credential":token}),
    );
    let id = ws.send(request, true).await;
    let reply = ws.read().await;
    assert_eq!(reply.original()["in_reply_to"], id);
    reply
}

/// The media side of a browser cannot take a new credential yet. The refusal
/// must leave the call as it was, and the first credential still decides it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_credential_change_leaves_a_browser_call_as_it_was() {
    let mut talk = talk().await;
    let token = successor(&talk.f, &talk.f.client, 600);
    let epochs = |f: &Fixture| {
        BROWSER.map(|id| {
            let held = f.server.store.held_origin_for_test(SESSION, id).unwrap();
            held.credential_epoch()
        })
    };
    assert_eq!(epochs(&talk.f), [0, 0]);
    let reply = refresh(&mut talk.sockets[0], &token).await;
    assert_eq!(reply.kind(), "error", "{:?}", reply.original());
    assert_eq!(reply.original()["payload"]["code"], 403);
    assert_eq!(epochs(&talk.f), [0, 0]);
    both_hear(&mut talk.hears).await;
    let mute = json!({"action":"mute","streams":["rtc-audio-0"]});
    let mute = scoped(
        &talk.cid,
        0,
        "connection.update",
        "mute-after-refusal",
        2,
        mute,
    );
    command(&mut talk.sockets[0], mute).await;
    completed(&talk.f, &talk.f.client, "mute-after-refusal").await;
    // Ending the first credential ends the audio of this person only.
    let admin = talk.f.server.store.authenticate(&talk.f.admin).unwrap();
    let old = talk.f.server.store.authenticate(&talk.f.client.credential);
    let old = old.unwrap().credential_id;
    talk.f.server.store.revoke(&admin, &old).unwrap();
    cut_off(&mut talk.hears, Duration::from_secs(5)).await;
    talk.finish().await;
}

/// A browser that is not in a call renews as any peer does, also while others
/// talk. It then lives by the new credential alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_idle_browser_renews_its_credential_beside_a_call() {
    let mut talk = talk().await;
    let mut idle = Peer::open(&talk.f).await;
    let token = successor(&talk.f, &talk.f.client, 600);
    let reply = refresh(&mut idle, &token).await;
    assert_eq!(reply.kind(), "auth.session", "{:?}", reply.original());
    both_hear(&mut talk.hears).await;
    // The same person's call still depends on the first credential.
    let admin = talk.f.server.store.authenticate(&talk.f.admin).unwrap();
    let old = talk.f.server.store.authenticate(&talk.f.client.credential);
    let old = old.unwrap().credential_id;
    talk.f.server.store.revoke(&admin, &old).unwrap();
    cut_off(&mut talk.hears, Duration::from_secs(5)).await;
    let session = &reply.original()["payload"]["session_token"];
    let id = idle
        .send(
            envelope("auth.keepalive", json!({"session_token":session})),
            true,
        )
        .await;
    let reply = idle.read().await;
    assert_eq!(reply.kind(), "ack", "{:?}", reply.original());
    assert_eq!(reply.original()["in_reply_to"], id);
    idle.socket.close(None).await.unwrap();
    talk.finish().await;
}

/// A call lasts no longer than the credential it was opened with.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_browser_call_ends_for_the_person_whose_credential_expires() {
    const LIFE: i64 = 30;
    let mut opened = std::time::Instant::now();
    let mut talk = talk_as(|f| {
        opened = std::time::Instant::now();
        let mut config = f.client.clone();
        config.credential = successor(f, &f.client, LIFE);
        config
    })
    .await;
    both_hear(&mut talk.hears).await;
    cut_off(&mut talk.hears, Duration::from_secs(LIFE as u64 + 4)).await;
    let lasted = opened.elapsed();
    println!("cut off {lasted:?} after the credential was issued");
    assert!(lasted > Duration::from_secs(LIFE as u64 - 2), "{lasted:?}");
    // The other person's connection is still there and still theirs.
    let held = talk
        .f
        .server
        .store
        .held_origin_for_test(SESSION, BROWSER[1]);
    assert!(held.is_ok());
    talk.finish().await;
}

/// The operation ID belongs to its first intent for good.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_browser_cannot_reuse_an_operation_for_another_intent() {
    let mut talk = talk().await;
    let (f, cid) = (&talk.f, &talk.cid);
    let done = record(f, &f.client, "rtc-listen-0");
    let off = json!({"strm_ids":["rtc-audio-1"]});
    let off = scoped(cid, 0, "stream.unsubscribe", "rtc-listen-0", 2, off);
    let mute = json!({"action":"mute","streams":["rtc-audio-0"]});
    let mute = scoped(cid, 0, "connection.update", "rtc-offer-0", 2, mute);
    let (peer, mut again) = proposal(cid, 0, "sendrecv").await;
    again["connid"] = json!("rtc-other-name");
    let mut answers = vec![];
    for request in [off, mute, again] {
        let id = talk.sockets[0].send(request, true).await;
        let answer = talk.sockets[0].read().await;
        assert_eq!(answer.original()["in_reply_to"], id);
        assert_eq!(answer.kind(), "error", "{:?}", answer.original());
        answers.push(answer.original()["payload"]["code"].clone());
    }
    // These are the caller's own names on its own connection, so each is told
    // that the name is in use. Nothing is changed and nothing else is told.
    assert_eq!(answers, [409, 409, 409]);
    // The other person learns nothing of it: a name that exists is refused
    // to them exactly as one that never did.
    let mut told = vec![];
    for name in ["rtc-listen-0", "rtc-offer-0", "rtc-never-used"] {
        let off = json!({"strm_ids":["rtc-audio-1"]});
        let request = scoped(cid, 0, "stream.unsubscribe", name, 2, off);
        let id = talk.sockets[1].send(request, true).await;
        let answer = talk.sockets[1].read().await;
        assert_eq!(answer.original()["in_reply_to"], id);
        assert_eq!(answer.kind(), "error", "{:?}", answer.original());
        told.push(answer.original()["payload"].clone());
    }
    assert_eq!(told[0]["code"], 403, "{told:?}");
    assert!(told.iter().all(|t| *t == told[0]), "{told:?}");
    peer.close().await.unwrap();
    assert_eq!(record(f, &f.client, "rtc-listen-0"), done);
    both_hear(&mut talk.hears).await;
    talk.finish().await;
}

/// The same name offered at one moment by a browser and by a native app.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_connection_name_offered_twice_at_once_has_one_owner() {
    let f = configured_end_scope("EdDSA", 12, None, true).await;
    let _host = host(&f).await;
    let other = canonical_webtransport_media::other(&f);
    provision_config(&f, &f.client, 0).await;
    native::quic_endpoint(&f, &other);
    let (cid, _, _) = canonical_webtransport_media::accepted(&f, &other).await;
    let mut winners = [0; 2];
    for round in 0..6 {
        // An answered offer that nobody confirms keeps its own socket busy.
        let mut ws = Peer::open(&f).await;
        let mut app = CanonicalClient::open(other.clone()).await.unwrap();
        let name = format!("contested-{round}");
        let (peer, mut value) = proposal(&cid, 0, "sendrecv").await;
        value["connid"] = json!(name);
        value["operation_id"] = json!(format!("contested-browser-{round}"));
        value["payload"]["streams_offered"][0]["id"] = json!(format!("contested-voice-{round}"));
        let scope = CommandScope {
            conversation_id: Some(cid.clone()),
            session_id: Some(SESSION.into()),
            connection_id: Some(name.clone()),
            operation_id: Some(format!("contested-native-{round}")),
            expected_revision: Some(0),
        };
        let offer = json!({"substrate":"quic",
            "capabilities":{"audio_codecs":[{"name":"pcmu","params":{"sample_rate":8000,"channels":1}}],
                "max_streams_per_connection":8,"identity_assurance_offered":"identified"},
            "streams_offered":[{"id":format!("contested-app-voice-{round}"),"kind":"audio",
                "direction":"sendrecv","codec_preferences":["g.711-mu"]}]});
        let (browser, native) = tokio::join!(
            async {
                ws.send(value, true).await;
                let answer = ws.read().await;
                eprintln!(
                    "{round}: browser {:?}",
                    answer.original()["payload"]["reason"]
                );
                answer
            },
            async {
                app.send_value("connection.offer", offer, scope)
                    .await
                    .unwrap();
                native::next(&mut app).await
            }
        );
        eprintln!("{round}: {} {}", browser.kind(), native.kind());
        let kinds = [browser.kind(), native.kind()];
        let won = kinds.map(|kind| kind == "connection.answer");
        assert_eq!(
            won.iter().filter(|won| **won).count(),
            1,
            "{:?} {:?}",
            browser.original(),
            native.original()
        );
        winners[usize::from(won[1])] += 1;
        if won[1] {
            // The offer that follows the answer is not confirmed.
            assert_eq!(native::next(&mut app).await.kind(), "connection.offer");
        } else {
            assert_eq!(native.kind(), "error", "{:?}", native.original());
        }
        peer.close().await.unwrap();
        ws.socket.close(None).await.unwrap();
        app.shutdown().await.unwrap();
    }
    eprintln!("contested names won by the browser and the app: {winners:?}");
    f.server.shutdown().await.unwrap();
}
