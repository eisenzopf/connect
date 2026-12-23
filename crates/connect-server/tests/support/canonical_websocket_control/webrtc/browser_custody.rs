//! One browser connection has one name, one operation at a time and one
//! credential, whichever part of the server owns it.
use super::super::ice;
use super::membership_change::{talk, Frames};
use super::*;

/// Both people hear each other now, not only in frames that were waiting.
async fn both_hear(hears: &mut [Frames; 2]) {
    for (rx, sign) in hears.iter_mut().zip([-1, 1]) {
        while rx.try_recv().is_ok() {}
        audible(rx, sign).await;
    }
}

/// A successor credential for the same device and signing key.
fn successor(f: &Fixture, config: &CanonicalClientConfig, operation: &str) -> (String, String) {
    let store = &f.server.store;
    let actor = store.authenticate(&config.credential).unwrap();
    let next = store
        .issue(
            &actor.identity_id,
            actor.scope.clone(),
            chrono::Utc::now().timestamp() + 600,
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
        operation_id: operation.into(),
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
    (next.id, next.token)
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_browser_changes_its_credential_during_a_call_without_losing_audio() {
    let mut talk = talk().await;
    let (id, token) = successor(&talk.f, &talk.f.client, "browser-successor");
    let old = talk.f.server.store.authenticate(&talk.f.client.credential);
    let old = old.unwrap().credential_id;
    let reply = refresh(&mut talk.sockets[0], &token).await;
    assert_eq!(reply.kind(), "auth.session", "{:?}", reply.original());
    let admin = talk.f.server.store.authenticate(&talk.f.admin).unwrap();
    // The connection now stands on the successor alone.
    talk.f.server.store.revoke(&admin, &old).unwrap();
    both_hear(&mut talk.hears).await;
    let mut config = talk.f.client.clone();
    config.credential = token;
    let mute = json!({"action":"mute","streams":["rtc-audio-0"]});
    let mute = scoped(
        &talk.cid,
        0,
        "connection.update",
        "mute-after-refresh",
        2,
        mute,
    );
    command(&mut talk.sockets[0], mute).await;
    completed(&talk.f, &config, "mute-after-refresh").await;
    // Ending the successor ends the audio of this person only.
    talk.f.server.store.revoke(&admin, &id).unwrap();
    let [gone, stays] = &mut talk.hears;
    let quiet = Duration::from_millis(300);
    tokio::time::timeout(Duration::from_secs(5), async {
        while let Ok(Some(_)) = tokio::time::timeout(quiet, gone.recv()).await {}
    })
    .await
    .expect("a revoked browser keeps its connection");
    inaudible(stays).await;
    talk.finish().await;
}

/// The restart is answered but not yet settled. It holds the connection, so
/// the credential stays as it was and can change once the restart is done.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_browser_cannot_change_its_credential_inside_a_network_restart() {
    let mut talk = talk().await;
    let browser = talk.browsers[0].peer.clone();
    let sdp = browser.restart_ice_and_gather().await.unwrap();
    let request = ice::request(&talk.cid, 2, 0, "restart-then-refresh", &sdp);
    let answer = ice::answer(&mut talk.sockets[0], request).await;
    let (_, token) = successor(&talk.f, &talk.f.client, "browser-successor");
    let busy = refresh(&mut talk.sockets[0], &token).await;
    assert_eq!(busy.kind(), "error", "{:?}", busy.original());
    eprintln!("refresh inside a restart: {:?}", busy.original()["payload"]);
    let row = record(&talk.f, &talk.f.client, "restart-then-refresh");
    assert_eq!(row.state, OperationState::Preparing);
    browser.set_remote_answer(&answer).await.unwrap();
    completed(&talk.f, &talk.f.client, "restart-then-refresh").await;
    both_hear(&mut talk.hears).await;
    let reply = refresh(&mut talk.sockets[0], &token).await;
    assert_eq!(reply.kind(), "auth.session", "{:?}", reply.original());
    both_hear(&mut talk.hears).await;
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
    // A name that belongs to another kind of command is not even readable.
    assert_eq!(answers, [403, 403, 409]);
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
    let mut ws = Peer::open(&f).await;
    let mut app = CanonicalClient::open(other.clone()).await.unwrap();
    let mut winners = [0; 2];
    for round in 0..6 {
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
        while tokio::time::timeout(Duration::from_millis(100), ws.socket.next())
            .await
            .is_ok()
        {}
        peer.close().await.unwrap();
    }
    eprintln!("contested names won by the browser and the app: {winners:?}");
    ws.socket.close(None).await.unwrap();
    app.shutdown().await.unwrap();
    f.server.shutdown().await.unwrap();
}
