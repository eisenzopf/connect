//! What a live conversation subscription is worth after its credential is
//! revoked, and after its member was removed and added again.
use super::*;
use connect_client::{
    application::ApplicationClientConfig, canonical::CanonicalHttpClient, conversations::*,
    membership::MembershipOutcome, MessageDraft,
};

fn live() -> rvoip_uctp::v2::payloads::ConversationSubscribe {
    match payload(
        "conversation.subscribe",
        json!({"live":true,"limit":10,"lease_seconds":30}),
    ) {
        Payload::ConversationSubscribe(v) => v,
        _ => unreachable!(),
    }
}

/// Every frame the server pushed within `wait`, as kind and text. A read that
/// is given up ends the connection, and a dead one shows nothing for ever. So
/// this reads up to the answer to a keepalive sent afterwards.
async fn pushed(subscriber: &mut CanonicalClient, wait: Duration) -> Vec<(String, String)> {
    tokio::time::sleep(wait).await;
    let keepalive = subscriber.keepalive().await.unwrap();
    let mut frames = vec![];
    loop {
        let frame = tokio::time::timeout(Duration::from_secs(5), subscriber.receive())
            .await
            .expect("the keepalive is answered")
            .unwrap();
        if frame.original()["in_reply_to"] == keepalive {
            return frames;
        }
        frames.push((frame.kind().to_owned(), frame.original().to_string()));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_revoked_credential_ends_its_live_subscription_at_once() {
    let f = Fixture::new("EdDSA", 8).await;
    let mut subscriber = CanonicalClient::open(f.client.clone()).await.unwrap();
    let cid = create(&f, &mut subscriber, "revoked-live-room").await;
    let initial = subscriber
        .subscribe_conversation(&cid, live())
        .await
        .unwrap();
    assert_eq!(
        initial.frames.first().unwrap().kind(),
        "conversation.snapshot"
    );
    let admin = f.server.store.authenticate(&f.admin).unwrap();
    let credential = f
        .server
        .store
        .authenticate(&f.client.credential)
        .unwrap()
        .credential_id;
    let started = tokio::time::Instant::now();
    let store = f.server.store.clone();
    tokio::task::spawn_blocking(move || store.revoke(&admin, &credential))
        .await
        .unwrap()
        .unwrap();
    // No idle wait: the subscriber is told within two seconds, by the notice
    // or by the goodbye, and nothing else follows.
    let first = tokio::time::timeout(Duration::from_secs(2), subscriber.receive())
        .await
        .expect("the revoked subscriber was told nothing within two seconds")
        .unwrap();
    assert!(
        matches!(first.kind(), "identity.assurance-changed" | "auth.bye"),
        "{first:?}"
    );
    assert!(started.elapsed() < Duration::from_secs(2));
    // A message sent afterwards never reaches the revoked subscriber.
    let mut writer = CanonicalHttpClient::open(ApplicationClientConfig {
        endpoint: f.server.http_address.unwrap(),
        credential: f.peer.credential.clone(),
        expires_at: chrono::Utc::now() + chrono::Duration::minutes(5),
        timeout_ms: 8000,
    })
    .await
    .unwrap();
    writer
        .send_message(
            "after-revocation-send",
            &cid,
            "after_revocation_message",
            MessageDraft::text_all("sent after the revocation"),
        )
        .await
        .unwrap();
    // Its connection ends, so this reads until there is no more to read.
    let mut rest = vec![];
    let until = tokio::time::Instant::now() + Duration::from_millis(500);
    while let Ok(Ok(frame)) = tokio::time::timeout_at(until, subscriber.receive()).await {
        rest.push((frame.kind().to_owned(), frame.original().to_string()));
    }
    assert!(
        rest.iter()
            .all(|(kind, _)| matches!(kind.as_str(), "identity.assurance-changed" | "auth.bye")),
        "{rest:?}"
    );
    assert!(rest
        .iter()
        .all(|(_, text)| !text.contains("after_revocation_message")));
    assert!(CanonicalClient::open(f.client.clone()).await.is_err());
    f.server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_subscription_from_before_a_removal_delivers_nothing_after_the_person_is_added_again() {
    let f = Fixture::with_membership_scope("EdDSA", 8, true).await;
    // The other person makes the conversation and so manages its members.
    let wide = f
        .server
        .store
        .issue(
            &f.peer.identity_id,
            Scope::collaboration(vec!["*".into()]),
            chrono::Utc::now().timestamp() + 600,
        )
        .unwrap();
    let mut manager = CanonicalHttpClient::open(ApplicationClientConfig {
        endpoint: f.server.http_address.unwrap(),
        credential: wide.token.clone(),
        expires_at: chrono::Utc::now() + chrono::Duration::minutes(5),
        timeout_ms: 8000,
    })
    .await
    .unwrap();
    let mut input = CreateRequest::persistent(vec![f.client.identity_id.clone()]);
    input.tenant_id = Some("tnt_default".into());
    let cid = manager
        .create_conversation("readmitted-live-room", input)
        .await
        .unwrap()
        .id;
    let mut subscriber = CanonicalClient::open(f.client.clone()).await.unwrap();
    let initial = subscriber
        .subscribe_conversation(&cid, live())
        .await
        .unwrap();
    assert_eq!(
        initial.frames.first().unwrap().kind(),
        "conversation.snapshot"
    );
    // The subscription works before the removal.
    manager
        .send_message(
            "before-removal-send",
            &cid,
            "before_removal_message",
            MessageDraft::text_all("sent before the removal"),
        )
        .await
        .unwrap();
    let before = pushed(&mut subscriber, Duration::from_millis(500)).await;
    assert!(
        before
            .iter()
            .any(|(_, text)| text.contains("before_removal_message")),
        "the subscription delivered nothing before the removal: {before:?}"
    );

    let actor = f.server.store.authenticate(&f.client.credential).unwrap();
    let state = f
        .server
        .store
        .membership_snapshot(&actor.credential_id, &cid)
        .unwrap();
    let member = state
        .participants
        .iter()
        .find(|p| p.identity_id == f.client.identity_id)
        .unwrap()
        .participant_id
        .clone();
    let removed = manager
        .participant_change(
            &cid,
            "live-remove",
            Some(state.revision),
            payload(
                "conversation.participant.remove",
                json!({"participant_id":member}),
            ),
        )
        .await
        .unwrap();
    let MembershipOutcome::Participant { revision, .. } = removed else {
        panic!("removal")
    };
    manager
        .participant_change(
            &cid,
            "live-readmit",
            Some(revision),
            payload(
                "conversation.participant.add",
                json!({"identity_id":f.client.identity_id,"kind":"human","role":"participant"}),
            ),
        )
        .await
        .unwrap();
    manager
        .send_message(
            "new-epoch-send",
            &cid,
            "new_epoch_message",
            MessageDraft::text_all("only for the new membership"),
        )
        .await
        .unwrap();
    // The old subscription does not come back to life with the new membership.
    let after = pushed(&mut subscriber, Duration::from_millis(700)).await;
    assert!(
        after
            .iter()
            .all(|(_, text)| !text.contains("new_epoch_message")),
        "the old subscription delivered a message of the new membership: {after:?}"
    );
    // Asked afresh, the person added again reads it.
    let mut fresh = CanonicalClient::open(f.client.clone()).await.unwrap();
    let history = fresh
        .history(&cid, serde_json::from_value(json!({})).unwrap())
        .await
        .unwrap();
    assert!(history
        .messages
        .iter()
        .any(|m| m.body == "only for the new membership"));
    f.server.shutdown().await.unwrap();
}

/// WIRE-065 is reserved for server observations. Even a signed participant
/// with application observation rights cannot opt in via a conversation read
/// or use a provider-shaped envelope as an inbound command.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn signed_conversation_read_cannot_open_or_publish_session_observations() {
    use connect_protocol::session_control::{Action, Request};

    let f = Fixture::with_native_end_scope("EdDSA", 8).await;
    canonical_native_connections::ready_endpoint_with_capabilities(&f, vec!["audio".into()]).await;
    let mut client = CanonicalClient::open(f.client.clone()).await.unwrap();
    let cid = create(&f, &mut client, "observation-room").await;
    let sid = "observation-session";
    let created = client
        .session_command(Request {
            operation_id: "observation-invite".into(),
            conversation_id: cid.clone(),
            session_id: sid.into(),
            by_participant: None,
            expected_revision: None,
            action: Action::Invite {
                participants: vec![],
                medium: "voice".into(),
                intent: "conference".into(),
                capabilities: json!({"audio":["g.711-mu"]}),
            },
        })
        .await
        .unwrap();
    assert!(matches!(created, Outcome::SessionControl(v) if v.session.state == "accepted"));

    // Refuse the extra scope before deciding whether the Session exists.
    for asserted in [sid, "other-session"] {
        for live in [false, true] {
            let id = client
                .send_value(
                    "conversation.subscribe",
                    json!({"live": live}),
                    CommandScope {
                        conversation_id: Some(cid.clone()),
                        session_id: Some(asserted.into()),
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            let refused = reply(&mut client, &id, "error").await;
            assert_eq!(refused.original()["cid"], cid);
            assert_eq!(refused.original()["sid"], asserted);
            assert_eq!(
                refused.original()["payload"],
                json!({"code":400,"category":"validation","reason":"invalid_request"})
            );
        }
    }

    // A signature authenticates the sender, not the asserted provider route.
    let id = client
        .send_value(
            "session.observation",
            json!({
                "kind":"transcript", "participant_id":"claimed-participant",
                "source":"claimed-provider", "correlation_id":"claimed-turn",
                "data":{"text":"never echo this fragment"}
            }),
            CommandScope {
                conversation_id: Some(cid.clone()),
                session_id: Some(sid.into()),
                connection_id: Some("claimed-connection".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let refused = reply(&mut client, &id, "error").await;
    assert_eq!(
        refused.original()["payload"],
        json!({"code":501,"category":"unsupported","reason":"unsupported_feature"})
    );

    // The same peer can still read the finite conversation snapshot.
    let page = client
        .subscribe_conversation(&cid, serde_json::from_value(json!({"live":false})).unwrap())
        .await
        .unwrap();
    page.ack().unwrap();
    assert_eq!(page.frames[0].kind(), "conversation.snapshot");
    for frame in page.frames {
        assert_ne!(frame.kind(), "session.observation");
        assert!(!frame
            .original()
            .to_string()
            .contains("never echo this fragment"));
    }
    client.close();
    f.server.shutdown().await.unwrap();
}

/// Catching up tells every receipt twice, as a hint and as the saved fact, so
/// one answer has room for 63 of them. The 64th comes with the next page: no
/// page boundary drops a cursor or repeats one, signed or over HTTP.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn receipt_pages_keep_every_cursor_across_the_boundary_of_a_batch() {
    const RECEIPTS: usize = 64;
    let f = Fixture::new("EdDSA", 8).await;
    let mut sender = CanonicalClient::open(f.client.clone()).await.unwrap();
    let cid = create(&f, &mut sender, "receipt-pages-room").await;
    let mut http = CanonicalHttpClient::open(ApplicationClientConfig {
        endpoint: f.server.http_address.unwrap(),
        credential: f.client.credential.clone(),
        expires_at: chrono::Utc::now() + chrono::Duration::minutes(5),
        timeout_ms: 8000,
    })
    .await
    .unwrap();
    let store = f.server.store.clone();
    let reader = store.authenticate(&f.peer.credential).unwrap();
    let act = |operation: connect_protocol::Operation| {
        store.execute(&reader.credential_id, &operation).unwrap();
    };
    act(connect_protocol::Operation::ReceiptPreferencesSet {
        request_id: "receipt-pages-opt-in".into(),
        conversation_id: cid.clone(),
        delivery: true,
        read: true,
    });
    let messages = (0..RECEIPTS)
        .map(|n| format!("receipt-pages-{n}"))
        .collect::<Vec<_>>();
    for message in &messages {
        let text = MessageDraft::text_all("one of many");
        http.send_message(&format!("send-{message}"), &cid, message, text)
            .await
            .unwrap();
    }
    let page = |after: Option<&str>| match payload(
        "conversation.subscribe",
        json!({"live":false,"limit":127,"after":after}),
    ) {
        Payload::ConversationSubscribe(v) => v,
        _ => unreachable!(),
    };
    let told = |frames: &[Envelope]| {
        let ack = frames.last().unwrap();
        assert_eq!(ack.kind(), "ack");
        let details = ack.original()["payload"]["details"].clone();
        let cursor = details["cursor"].as_str().unwrap().to_owned();
        (cursor, details["has_more"] == json!(true))
    };
    let first = match payload("conversation.subscribe", json!({"live":false,"limit":127})) {
        Payload::ConversationSubscribe(v) => v,
        _ => unreachable!(),
    };
    let start = sender.subscribe_conversation(&cid, first).await.unwrap();
    let (start, _) = told(&start.frames);
    for message in &messages {
        act(connect_protocol::Operation::MessageReceipt {
            request_id: format!("read-{message}"),
            conversation_id: cid.clone(),
            message_id: message.clone(),
            state: connect_protocol::receipts::ClientReceiptState::Read,
        });
    }
    let mut ways = vec![];
    for way in ["signed", "http"] {
        let mut after = start.clone();
        let (mut events, mut read) = (vec![], vec![]);
        for expected in [RECEIPTS - 1, 1] {
            let answer = match way {
                "signed" => {
                    sender
                        .subscribe_conversation(&cid, page(Some(&after)))
                        .await
                }
                _ => http.subscribe_conversation(&cid, page(Some(&after))).await,
            }
            .unwrap();
            let (cursor, more) = told(&answer.frames);
            assert_eq!(answer.frames.len(), 2 * expected + 1, "{way}");
            for pair in answer.frames[..2 * expected].chunks_exact(2) {
                let [hint, fact] = [&pair[0], &pair[1]].map(|f| f.original());
                assert_eq!(pair[0].kind(), "message.read", "{way}");
                assert_eq!(pair[1].kind(), "conversation.event", "{way}");
                let event = &fact["payload"]["event_id"];
                assert_eq!(&hint["payload"]["evidence"]["event_id"], event, "{way}");
                events.push(event.as_str().unwrap().to_owned());
                read.push(hint["payload"]["msg_id"].as_str().unwrap().to_owned());
            }
            assert_eq!(more, expected != 1, "{way}");
            assert_ne!(cursor, after, "{way}");
            after = cursor;
        }
        // Every message once, in the order in which it was read.
        assert_eq!(read, messages, "{way}");
        assert_eq!(
            events
                .iter()
                .collect::<std::collections::BTreeSet<_>>()
                .len(),
            RECEIPTS,
            "{way}"
        );
        // Nothing is left behind the last cursor.
        let rest = match way {
            "signed" => {
                sender
                    .subscribe_conversation(&cid, page(Some(&after)))
                    .await
            }
            _ => http.subscribe_conversation(&cid, page(Some(&after))).await,
        }
        .unwrap();
        assert_eq!(rest.frames.len(), 1, "{way}: {:?}", rest.frames);
        ways.push(events);
    }
    assert_eq!(ways[0], ways[1]);
    let _ = sender.shutdown().await;
    f.server.shutdown().await.unwrap();
}
