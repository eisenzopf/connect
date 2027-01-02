//! TX-018, TX-020, TX-021 and TX-022: decisions, reads, pages, delivery.
use super::*;
use connect_client::canonical::{CanonicalHttpClient, CommandScope};
use connect_protocol::transitions::ReconcileOutcome;

struct Two {
    f: Fixture,
    host_config: CanonicalClientConfig,
    guest_config: CanonicalClientConfig,
    host: Client,
    guest: Client,
    room: Conversation,
    /// The same Conversation through the guest's own device.
    seen: Conversation,
    to: sdk::ParticipantId,
}
async fn two(index: usize) -> Two {
    let f = Fixture::with_native_end_scope("EdDSA", 16).await;
    let mut configs = Vec::new();
    for (identity, index) in [
        (f.client.identity_id.clone(), index),
        (f.peer.identity_id.clone(), index + 1),
    ] {
        let mut scope = Scope::collaboration(vec!["*".into()]);
        scope
            .operations
            .extend(["operation.cancel".into(), "operation.reconcile".into()]);
        scope.operations.sort();
        scope.operations.dedup();
        configs.push(identities::party_with_scope(
            &f,
            &identity,
            index,
            vec!["audio".into()],
            scope,
        ));
    }
    let guest_config = configs.pop().unwrap();
    let host_config = configs.pop().unwrap();
    let host = connect(&host_config).await;
    let guest = connect(&guest_config).await;
    let room = host
        .create_conversation(
            vec![f.peer.identity_id.parse().unwrap()],
            ConversationPolicy::Persistent,
            mutation("reads"),
        )
        .await
        .unwrap()
        .wait(options())
        .await
        .unwrap()
        .value;
    let to = participant(&room, &f.peer.identity_id).await;
    let seen = guest.conversation_by_id(room.id().clone());
    seen.refresh(options()).await.unwrap();
    Two {
        f,
        host_config,
        guest_config,
        host,
        guest,
        room,
        seen,
        to,
    }
}
async fn say(
    room: &Conversation,
    to: &sdk::ParticipantId,
    name: &str,
) -> sdk::Operation<sdk::MessageAcceptance> {
    room.send(
        name.parse().unwrap(),
        one(to.clone()),
        format!("text of {name}"),
        mutation(&format!("{name}-send")),
    )
    .await
    .unwrap()
}
async fn http(f: &Fixture, credential: &str) -> CanonicalHttpClient {
    CanonicalHttpClient::open(ApplicationClientConfig {
        endpoint: f.server.http_address.unwrap(),
        credential: credential.into(),
        expires_at: chrono::Utc::now() + chrono::Duration::minutes(10),
        timeout_ms: 10_000,
    })
    .await
    .unwrap()
}

/// Status and state are read from memory, signed or over HTTP, and stop with
/// the right to read them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reads_write_nothing_and_stop_with_the_right_to_read() {
    let mut meter = Meter::start().await;
    let t = two(61).await;
    let sent = say(&t.room, &t.to, "status").await;
    let record = sent.wait(options()).await.unwrap().snapshot.record_id;
    say(
        &t.seen,
        &participant(&t.room, &t.f.client.identity_id).await,
        "theirs",
    )
    .await;
    let mut web = http(&t.f, &t.guest_config.credential).await;
    let cid = t.room.id().as_str().to_owned();
    let query = |operation: &str| {
        (
            json!({"operation_id":operation}),
            CommandScope {
                conversation_id: Some(cid.clone()),
                ..Default::default()
            },
        )
    };
    meter.calibrate(&t.f.server.store);
    for time in ["first", "second"] {
        let status = meter
            .step(
                &format!("TX-020/JRN-050 signed status, {time}"),
                &[],
                sent.status(options()),
            )
            .await
            .unwrap();
        assert_eq!(status.record_id, record);
        meter
            .step(
                &format!("TX-020/JRN-050 signed snapshot, {time}"),
                &[],
                t.seen.refresh(options()),
            )
            .await
            .unwrap();
        let (body, scope) = query("theirs-send");
        let batch = meter
            .step(
                &format!("TX-020/JRN-050 HTTP status, {time}"),
                &[],
                web.request_value("operation.get", body, scope),
            )
            .await
            .unwrap();
        batch.ack().unwrap();
    }
    t.host.close(options()).await.unwrap();
    t.guest.close(options()).await.unwrap();
    let f = restart(t.f).await;
    let host = connect(&t.host_config).await;
    let guest = connect(&t.guest_config).await;
    let room = host.conversation_by_id(t.room.id().clone());
    let seen = guest.conversation_by_id(t.room.id().clone());
    let mut web = http(&f, &t.guest_config.credential).await;
    meter
        .step(
            "TX-020/JRN-050 signed snapshot, after a restart",
            &[],
            seen.refresh(options()),
        )
        .await
        .unwrap();
    let (body, scope) = query("theirs-send");
    let batch = meter
        .step(
            "TX-020/JRN-050 HTTP status, after a restart",
            &[],
            web.request_value("operation.get", body, scope),
        )
        .await
        .unwrap();
    batch.ack().unwrap();
    let theirs = say(
        &seen,
        &participant(&room, &f.client.identity_id).await,
        "again",
    )
    .await;
    theirs.wait(options()).await.unwrap();
    let revision = room.refresh(options()).await.unwrap().revision;
    room.participant_by_id(t.to.clone())
        .remove(revision, mutation("reads-removed"))
        .await
        .unwrap()
        .wait(options())
        .await
        .unwrap();
    let denied = meter
        .step(
            "TX-020 signed snapshot after removal",
            &[],
            seen.refresh(options()),
        )
        .await;
    because_told(denied, FORBIDDEN);
    let denied = meter
        .step(
            "TX-020 signed status after removal",
            &[],
            theirs.status(options()),
        )
        .await;
    because_told(denied, FORBIDDEN);
    let (body, scope) = query("theirs-send");
    let denied = meter
        .step(
            "TX-020 HTTP status after removal",
            &[],
            web.request_value("operation.get", body, scope),
        )
        .await;
    because(denied.and_then(|batch| batch.ack().map(drop)), "forbidden");
    f.server.shutdown().await.unwrap();
}

/// A decision is one append beside the original, which keeps its own result.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_decision_is_one_append_and_its_replay_is_none() {
    let mut meter = Meter::start().await;
    let t = two(71).await;
    let sent = say(&t.room, &t.to, "decided").await;
    let before = sent.wait(options()).await.unwrap().snapshot;
    meter.calibrate(&t.f.server.store);
    let cancel = async || {
        sent.cancel(mutation("decide-cancel"))
            .await?
            .wait(options())
            .await
    };
    let first = meter
        .step(
            "TX-018/JRN-045 cancel of a finished operation",
            &[2],
            async { ok(cancel().await) },
        )
        .await;
    eprintln!("decision {:?}", first.value);
    let again = meter
        .step("TX-018 replay of a decision", &[], cancel())
        .await
        .unwrap();
    assert_eq!(again.value.disposition, first.value.disposition);
    // The same name asked by somebody else is not this operation.
    let mut theirs = http(&t.f, &t.guest_config.credential).await;
    let scope = CommandScope {
        conversation_id: Some(t.room.id().as_str().to_owned()),
        operation_id: Some("their-cancel".into()),
        ..Default::default()
    };
    let asked = json!({"operation_id":"decided-send"});
    let denied = meter
        .step(
            "TX-018 refusal of somebody else's cancel",
            &[],
            theirs.request_value("operation.cancel", asked, scope),
        )
        .await;
    because(denied.and_then(|batch| batch.ack().map(drop)), "forbidden");
    drop(theirs);
    let wrong = meter
        .step("TX-018 reconcile with foreign evidence", &[], async {
            sent.reconcile(
                ReconcileOutcome::Completed,
                "evidence-of-nobody".into(),
                mutation("decide-reconcile"),
            )
            .await?
            .wait(options())
            .await
        })
        .await;
    refused(wrong);
    let after = sent.status(options()).await.unwrap();
    assert_eq!(
        (after.state, after.record_id),
        (before.state, before.record_id)
    );
    t.f.server.shutdown().await.unwrap();
}

async fn pages(meter: &mut Meter, room: &Conversation, when: &str) -> Vec<String> {
    let mut names = Vec::new();
    let mut cursor = None;
    loop {
        let page = meter
            .step(
                &format!("TX-021/JRN-051 history page {}, {when}", names.len() + 1),
                &[],
                room.history(
                    MessageHistoryQuery {
                        cursor,
                        limit: Some(1),
                        ..Default::default()
                    },
                    options(),
                ),
            )
            .await
            .unwrap();
        assert!(page.messages.len() <= 1);
        names.extend(
            page.messages
                .iter()
                .map(|m| m.message_id.as_str().to_owned()),
        );
        cursor = page.next_cursor;
        if cursor.is_none() {
            return names;
        }
        assert!(names.len() < 20, "pages without an end");
    }
}

/// Every page comes from memory, one message at a time, in the same order
/// after a restart. A removed member gets no further page.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn history_pages_keep_their_order_and_write_nothing() {
    let mut meter = Meter::start().await;
    let t = two(81).await;
    for name in ["page-a", "page-b", "page-c"] {
        say(&t.room, &t.to, name)
            .await
            .wait(options())
            .await
            .unwrap();
    }
    meter.calibrate(&t.f.server.store);
    let live = pages(&mut meter, &t.seen, "live").await;
    let mut sorted = live.clone();
    sorted.sort();
    assert_eq!(sorted, ["page-a", "page-b", "page-c"]);
    t.host.close(options()).await.unwrap();
    t.guest.close(options()).await.unwrap();
    let f = restart(t.f).await;
    let host = connect(&t.host_config).await;
    let guest = connect(&t.guest_config).await;
    let room = host.conversation_by_id(t.room.id().clone());
    let seen = guest.conversation_by_id(t.room.id().clone());
    assert_eq!(pages(&mut meter, &seen, "after a restart").await, live);
    let first = seen
        .history(
            MessageHistoryQuery {
                limit: Some(1),
                ..Default::default()
            },
            options(),
        )
        .await
        .unwrap();
    let revision = room.refresh(options()).await.unwrap().revision;
    room.participant_by_id(t.to.clone())
        .remove(revision, mutation("pages-removed"))
        .await
        .unwrap()
        .wait(options())
        .await
        .unwrap();
    let denied = meter
        .step(
            "TX-021 next page after removal",
            &[],
            seen.history(
                MessageHistoryQuery {
                    cursor: first.next_cursor,
                    limit: Some(1),
                    ..Default::default()
                },
                options(),
            ),
        )
        .await;
    because_told(denied, FORBIDDEN);
    f.server.shutdown().await.unwrap();
}

async fn until_message(events: &mut sdk::EventStream, name: &str) -> sdk::Cursor {
    tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            let event = events.next().await.unwrap().expect("open subscription");
            if event.data.to_string().contains(name) {
                return event.cursor;
            }
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{name} was not delivered"))
}

/// A quiet subscriber costs nothing. What it missed while away arrives from
/// its last cursor, once, and stops with its membership.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_quiet_subscriber_costs_nothing_and_resumes_from_its_cursor() {
    let mut meter = Meter::start().await;
    let t = two(91).await;
    let mut events = t.seen.events(None, options());
    events.snapshot().await.unwrap().unwrap();
    let mut invitations = t.guest.incoming_invitations(options());
    let waiting = tokio::spawn(async move { invitations.next().await.map(|v| v.is_some()) });
    meter.calibrate(&t.f.server.store);
    meter
        .step(
            "TX-022/JRN-052 two seconds of silence",
            &[],
            tokio::time::sleep(Duration::from_secs(2)),
        )
        .await;
    let cursor = meter
        .step_reading(
            "TX-022/JRN-052+JRN-037 delivery of one message",
            &[2],
            3,
            async {
                say(&t.room, &t.to, "while-listening").await;
                until_message(&mut events, "while-listening").await
            },
        )
        .await;
    events.close().await.unwrap();
    waiting.abort();
    t.guest.close(options()).await.unwrap();
    say(&t.room, &t.to, "while-away").await;

    let guest = connect(&t.guest_config).await;
    let seen = guest.conversation_by_id(t.room.id().clone());
    let mut events = seen.events(Some(cursor), options());
    meter
        .step_reading("TX-022/JRN-052 catch up from a cursor", &[], 4, async {
            let first = tokio::time::timeout(Duration::from_secs(8), events.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            assert!(!first.data.to_string().contains("while-listening"));
            if !first.data.to_string().contains("while-away") {
                until_message(&mut events, "while-away").await;
            }
        })
        .await;
    let revision = t.room.refresh(options()).await.unwrap().revision;
    t.room
        .participant_by_id(t.to.clone())
        .remove(revision, mutation("listener-removed"))
        .await
        .unwrap()
        .wait(options())
        .await
        .unwrap();
    let from = participant(&t.room, &t.f.client.identity_id).await;
    say(&t.room, &from, "after-removal").await;
    let ended = tokio::time::timeout(Duration::from_secs(3), async {
        while let Ok(Some(event)) = events.next().await {
            assert!(!event.data.to_string().contains("after-removal"));
        }
    })
    .await;
    eprintln!(
        "subscription after removal ended by itself: {}",
        ended.is_ok()
    );
    let mut again = seen.events(None, options());
    let denied = meter
        .step(
            "TX-022 refusal of a subscription after removal",
            &[],
            again.snapshot(),
        )
        .await;
    because_told(denied, FORBIDDEN);
    t.f.server.shutdown().await.unwrap();
}
