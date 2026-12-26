//! Actual public ready/loss aggregation; no injected lifecycle or flow rows.
use super::*;
use rvoip_uctp::substrate::{pack_rtp_datagram, RtpDatagram, RtpMediaPayload};
async fn media(client: &mut CanonicalClient, cid: &str, name: &str) -> u16 {
    let answer=negotiate_av(client,cid,&format!("{name}-offer"),name,json!([{"id":format!("{name}-voice"),"kind":"audio","direction":"sendonly","codec_preferences":["g.711-mu"]}])).await;
    answer.original()["payload"]["substrate_setup"]["streams"][0]["stream_local_id"]
        .as_u64()
        .unwrap() as u16
}

// Answering the native callback can precede publication of the offer.
// A sibling on the same physical peer cannot prove this Connection ready.
async fn published_media(
    f: &Fixture,
    config: &CanonicalClientConfig,
    client: &mut CanonicalClient,
    cid: &str,
    name: &str,
) -> u16 {
    let handle = media(client, cid, name).await;
    wait_native_operation(f, &config.credential, cid, &format!("{name}-offer")).await;
    handle
}

#[tokio::test]
async fn production_participant_presence_joins_once_wait_correlates_sibling_offers() {
    use connect_store::{OperationStateChange, StoreChange, StoreChangeSignal};
    use futures_util::FutureExt;

    let (sender, mut wake) = tokio::sync::broadcast::channel(8);
    let signal = NativeOperationSignal {
        conversation: "room".into(),
        operation: "presence-second-offer".into(),
        sender,
    };
    let target = OperationStateChange {
        owner_id: "alice".into(),
        operation_id: signal.operation.clone(),
        record_id: "second".into(),
        state: "completed".into(),
        revision: 3,
        conversation_id: None,
        session_id: None,
        progress: false,
    };
    for sibling in [
        OperationStateChange {
            operation_id: "presence-first-offer".into(),
            ..target.clone()
        },
        OperationStateChange {
            owner_id: "bob".into(),
            record_id: "foreign".into(),
            ..target.clone()
        },
        OperationStateChange {
            conversation_id: Some("another-room".into()),
            ..target.clone()
        },
        OperationStateChange {
            state: "committing".into(),
            ..target.clone()
        },
    ] {
        signal.changed(&StoreChange::Operation(sibling));
    }
    assert!(native_operation_changed(&mut wake, "second")
        .now_or_never()
        .is_none());
    // A completion arriving during the first HTTP read must remain visible.
    signal.changed(&StoreChange::Operation(target.clone()));
    assert!(native_operation_changed(&mut wake, "second")
        .now_or_never()
        .is_some());
    signal.changed(&StoreChange::OperationLost(target));
    assert!(native_operation_changed(&mut wake, "second")
        .now_or_never()
        .is_some());
}

pub(super) async fn flow(client: &CanonicalClient, handle: u16, start: u32) {
    for seq in start..start + 30 {
        client
            .send_native_media_datagram(
                &pack_rtp_datagram(&RtpDatagram {
                    flags: 0,
                    stream_local_id: handle,
                    seq,
                    rtp: RtpMediaPayload {
                        payload: vec![0x80; 160].into(),
                        payload_type: 0,
                        sequence_number: seq as u16,
                        timestamp: seq * 160,
                        ssrc: 0x47360026,
                    },
                })
                .unwrap(),
            )
            .unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}
// Every accepted Participant supplies real readiness before initial activation.
// The independent Device can then end its Connection; logical presence remains.
pub(super) async fn cover_accepted_peer(
    f: &Fixture,
    cid: &str,
    observer: Option<&mut CanonicalClient>,
) -> CanonicalClient {
    let mut scope = Scope::collaboration(vec!["*".into()]);
    scope.operations.extend([
        "stream.subscribe".into(),
        "stream.unsubscribe".into(),
        "connection.end".into(),
    ]);
    let config = party_with_scope(f, &f.peer.identity_id, 237, vec!["audio".into()], scope);
    let mut client = CanonicalClient::open(config.clone()).await.unwrap();
    let handle = published_media(f, &config, &mut client, cid, "accepted-peer-bootstrap").await;
    flow(&client, handle, 1).await;
    if let Some(observer) = observer {
        let joined = peer_event(observer, "session.participant.joined", cid).await;
        assert_eq!(
            joined.original()["payload"]["via_connection"],
            "accepted-peer-bootstrap"
        );
        assert_eq!(
            joined.original()["payload"]["participant"]["identity_id"],
            f.peer.identity_id
        );
    }
    client
}
pub(super) async fn end_coverage(
    client: &mut CanonicalClient,
    cid: &str,
    observer: Option<&mut CanonicalClient>,
) {
    end_native_connection(
        client,
        cid,
        "accepted-peer-bootstrap",
        "accepted-peer-bootstrap-end",
        None,
        "completed",
    )
    .await;
    if let Some(observer) = observer {
        peer_event(observer, "session.participant.left", cid).await;
    }
    client.close();
}
// Operation and device events share the same cursor. Read each remaining
// page exactly once, including any departure after the first page boundary.
async fn catch_up(http: &mut CanonicalHttpClient, cid: &str, mut after: String) -> Vec<Envelope> {
    let mut frames = Vec::new();
    let mut seen = std::collections::HashSet::new();
    loop {
        assert!(seen.insert(after.clone()), "catch-up cursor repeated");
        let page = http
            .subscribe_conversation(
                cid,
                serde_json::from_value(json!({"after":after,"live":false,"limit":8})).unwrap(),
            )
            .await
            .unwrap();
        let details = page.ack().unwrap().details.as_ref().unwrap();
        assert_eq!(details["resync_required"], false);
        let more = details["has_more"].as_bool().unwrap();
        if more {
            after = details["cursor"].as_str().unwrap().to_owned();
        }
        frames.extend(page.frames);
        if !more {
            return frames;
        }
    }
}

async fn peer_event(peer: &mut CanonicalClient, kind: &str, cid: &str) -> Envelope {
    let event = presence(peer).await;
    assert_eq!(event.kind(), kind, "{:?}", event.original());
    assert_eq!(event.original()["cid"], cid);
    assert_eq!(event.original()["sid"], "native-session");
    for absent in ["connid", "operation_id", "in_reply_to"] {
        assert!(event.original().get(absent).is_none());
    }
    event
}
/// The next frame that is not the hint that the Session's vCon is ready.
async fn presence(peer: &mut CanonicalClient) -> Envelope {
    loop {
        let event = peer.receive().await.unwrap();
        if event.kind() != "recording.vcon-ready" {
            return event;
        }
        assert!(super::lifecycle::session_start(&event));
    }
}
async fn quiet(peer: &mut CanonicalClient) {
    let request = peer.keepalive().await.unwrap();
    let ack = presence(peer).await;
    assert_eq!(
        ack.kind(),
        "ack",
        "unexpected duplicate presence event: {:?}",
        ack.original()
    );
    assert_eq!(ack.original()["in_reply_to"], request);
}
/// When each last departure was recorded, and the reconnect deadline that it
/// saved, in milliseconds. The deadline goes only by a later appearance.
fn loss_deadlines(db: &rusqlite::Connection) -> Vec<(i64, i64)> {
    let mut query = db
        .prepare(
            "SELECT occurred_ms,body FROM durable_journal_facts WHERE subject_kind=8 ORDER BY seq",
        )
        .unwrap();
    query
        .query_map([], |row| Ok((row.get(0)?, row.get::<_, Vec<u8>>(1)?)))
        .unwrap()
        .filter_map(|row| {
            let (at, body) = row.unwrap();
            let fact: Value = serde_json::from_slice(&body).unwrap();
            Some((at, fact["loss_deadline_ms"].as_i64()?))
        })
        .collect()
}
/// Every recorded end of a Session, whoever ended it.
async fn recorded_ends(
    f: &Fixture,
    cid: &str,
    after: &str,
) -> Vec<connect_protocol::events::SessionEnded> {
    let mut http = CanonicalHttpClient::open(canonical_http_config(f))
        .await
        .unwrap();
    let journal = catch_up(&mut http, cid, after.into()).await;
    journal
        .iter()
        .filter(|frame| frame.kind() == "conversation.event")
        .filter_map(|frame| {
            let event: connect_protocol::events::JournalEvent =
                serde_json::from_value(frame.original()["payload"]["data"].clone()).unwrap();
            match event.data {
                connect_protocol::events::JournalData::SessionEnded(end) => Some(end),
                _ => None,
            }
        })
        .collect()
}
async fn cursor(client: &mut CanonicalClient, cid: &str) -> String {
    client
        .conversation_snapshot(cid, serde_json::from_value(json!({})).unwrap())
        .await
        .unwrap()
        .cursor
}
async fn ended(f: &Fixture, within: Duration) {
    let until = tokio::time::Instant::now() + within;
    while session_beside(f).await.state != "ended" {
        assert!(
            tokio::time::Instant::now() < until,
            "nobody came back, and the Session never ended"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

// Observe committed lifecycle evidence only. The signed frames below are
// checked separately against the original typed facts, including their epoch.
pub(super) fn observed_lifecycle(
    db: &rusqlite::Connection,
    conversation: &str,
) -> Vec<connect_protocol::events::JournalData> {
    use connect_protocol::events::JournalData::*;
    let mut query = db
        .prepare("SELECT body FROM durable_journal_facts WHERE subject_kind=8 ORDER BY seq")
        .unwrap();
    query
        .query_map([], |row| row.get::<_, Vec<u8>>(0))
        .unwrap()
        .map(|row| {
            let mut fact: Value = serde_json::from_slice(&row.unwrap()).unwrap();
            serde_json::from_value(fact["data"].take()).unwrap()
        })
        .filter(|data| {
            let session = match data {
                SessionStarted(start) => &start.session,
                SessionParticipantJoined(joined) => &joined.session,
                SessionParticipantLeft(left) => &left.session,
                _ => return false,
            };
            session.conversation_id == conversation && session.id == "native-session"
        })
        .collect()
}

#[tokio::test]
async fn production_participant_presence_joins_once_across_connections_and_leaves_only_last_then_rejoins_same_session(
) {
    for algorithm in ["EdDSA", "ES256"] {
        let f = Fixture::with_native_end_scope(algorithm, 12).await;
        ready_endpoint(&f).await;
        let mut source = CanonicalClient::open(f.client.clone()).await.unwrap();
        let cid = session(&f, &mut source).await;
        let config = party_with_scope(
            &f,
            &f.peer.identity_id,
            126,
            vec!["audio".into()],
            Scope::collaboration(vec!["*".into()]),
        );
        let mut peer = CanonicalClient::open(config).await.unwrap();
        let baseline = source
            .conversation_snapshot(&cid, serde_json::from_value(json!({})).unwrap())
            .await
            .unwrap()
            .cursor;
        use connect_protocol::events::JournalData;
        let db = rusqlite::Connection::open_with_flags(
            &f.config.database,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap();
        let appearances = || {
            observed_lifecycle(&db, &cid)
                .into_iter()
                .filter_map(|event| match event {
                    JournalData::SessionParticipantJoined(j)
                        if j.participant.identity_id == f.client.identity_id =>
                    {
                        Some(j)
                    }
                    _ => None,
                })
                .collect::<Vec<_>>()
        };
        let mut coverage = cover_accepted_peer(&f, &cid, Some(&mut peer)).await;
        let first = published_media(&f, &f.client, &mut source, &cid, "presence-first").await;
        quiet(&mut peer).await;
        assert_eq!(appearances().len(), 0);
        flow(&source, first, 1).await;
        // The last ready Participant contributes its join to the start batch.
        // The two signed hints must preserve the original journal order.
        let joined = peer_event(&mut peer, "session.participant.joined", &cid).await;
        let started = peer_event(&mut peer, "session.started", &cid).await;
        end_coverage(&mut coverage, &cid, Some(&mut peer)).await;
        let participant = joined.original()["payload"]["participant"].clone();
        let pid = participant["participant_id"].as_str().unwrap().to_owned();
        assert_eq!(participant["identity_id"], f.client.identity_id);
        assert_eq!(participant["kind"], "human");
        assert!(!participant["display_name"].as_str().unwrap().is_empty());
        assert_eq!(
            joined.original()["payload"]["via_connection"],
            "presence-first"
        );
        let original = appearances().remove(0);
        assert_eq!(original.participant.participant_id, pid);
        assert_eq!(
            original.participant.display_name,
            participant["display_name"]
        );
        assert!(original.membership_epoch > 0);
        assert_eq!(original.session.conversation_id, cid);
        assert_eq!(original.session.id, joined.original()["sid"]);
        assert_eq!(
            chrono::DateTime::parse_from_rfc3339(participant["joined_at"].as_str().unwrap())
                .unwrap()
                .timestamp(),
            original.participant.joined_at
        );
        let second = published_media(&f, &f.client, &mut source, &cid, "presence-second").await;
        assert_ne!(first, second, "live sibling audio handles must be distinct");
        flow(&source, second, 101).await;
        quiet(&mut peer).await;
        assert_eq!(appearances().len(), 1);
        end_native_connection(
            &mut source,
            &cid,
            "presence-first",
            "presence-end-first",
            None,
            "completed",
        )
        .await;
        wait_slots(&f, 1).await;
        quiet(&mut peer).await;
        assert_eq!(appearances().len(), 1);
        end_native_connection(
            &mut source,
            &cid,
            "presence-second",
            "presence-end-second",
            None,
            "completed",
        )
        .await;
        wait_slots(&f, 0).await;
        let left = peer_event(&mut peer, "session.participant.left", &cid).await;
        assert_eq!(left.original()["payload"]["participant_id"], pid);
        assert_eq!(
            left.original()["payload"]["reason"],
            "all-connections-ended"
        );
        let third = published_media(&f, &f.client, &mut source, &cid, "presence-third").await;
        flow(&source, third, 201).await;
        let rejoined = peer_event(&mut peer, "session.participant.joined", &cid).await;
        assert_eq!(
            rejoined.original()["payload"]["participant"]["participant_id"],
            pid
        );
        assert_eq!(
            rejoined.original()["payload"]["via_connection"],
            "presence-third"
        );
        assert_ne!(joined.id(), rejoined.id());
        let leave = Request {
            operation_id: "presence-explicit-leave".into(),
            conversation_id: cid.clone(),
            session_id: "native-session".into(),
            by_participant: None,
            expected_revision: Some(1),
            action: Action::Leave {
                participant_id: pid.clone(),
            },
        };
        let receipt = source.session_command(leave.clone()).await.unwrap();
        let explicit = peer_event(&mut peer, "session.participant.left", &cid).await;
        assert_eq!(explicit.original()["payload"]["reason"], "explicit-leave");
        let observed = observed_lifecycle(&db, &cid);
        assert_eq!(
            observed
                .iter()
                .filter(|data| matches!(data, JournalData::SessionStarted(_)))
                .count(),
            1
        );
        assert!(observed.windows(2).any(|pair| matches!(
            pair,
            [JournalData::SessionParticipantJoined(join), JournalData::SessionStarted(start)]
                if join.fact_id == original.fact_id
                    && start.participants_present.contains(&pid)
                    && start.active_connections.iter().any(|connection|
                        connection.connid == "presence-first" && connection.participant_id == pid)
        )));
        let current = appearances();
        assert_eq!(current.len(), 2);
        assert_eq!(
            serde_json::to_value(&current[0]).unwrap(),
            serde_json::to_value(&original).unwrap()
        );
        assert_ne!(current[1].fact_id, original.fact_id);
        let mut http = CanonicalHttpClient::open(canonical_http_config(&f))
            .await
            .unwrap();
        let catchup = catch_up(&mut http, &cid, baseline).await;
        for frame in &catchup {
            if matches!(
                frame.kind(),
                "session.participant.joined" | "session.participant.left"
            ) {
                assert!(
                    [joined.id(), left.id(), rejoined.id(), explicit.id()]
                        .iter()
                        .all(|id| *id != frame.id()),
                    "each catch-up envelope needs a fresh ID while its fact remains stable"
                );
            }
        }
        assert_eq!(source.session_command(leave).await.unwrap(), receipt);
        quiet(&mut peer).await;
        let kinds = catchup
            .iter()
            .filter(|e| {
                e.original()["payload"]["participant"]["participant_id"] == pid
                    || e.original()["payload"]["participant_id"] == pid
            })
            .filter(|e| {
                matches!(
                    e.kind(),
                    "session.participant.joined" | "session.participant.left"
                )
            })
            .map(|e| e.kind())
            .collect::<Vec<_>>();
        assert_eq!(
            kinds,
            vec![
                "session.participant.joined",
                "session.participant.left",
                "session.participant.joined",
                "session.participant.left"
            ]
        );
        let data = catchup
            .iter()
            .filter(|e| e.kind() == "conversation.event")
            .filter_map(|e| {
                let event: connect_protocol::events::JournalEvent =
                    serde_json::from_value(e.original()["payload"]["data"].clone()).unwrap();
                if match &event.data {
                    connect_protocol::events::JournalData::SessionParticipantJoined(fact) => {
                        fact.participant.participant_id == pid
                    }
                    connect_protocol::events::JournalData::SessionParticipantLeft(fact) => {
                        fact.participant_id == pid
                    }
                    _ => false,
                } {
                    Some(event)
                } else {
                    None
                }
            })
            .collect::<Vec<_>>();
        assert_eq!(data.len(), 4);
        for (n, expected) in [(1, "all-connections-ended"), (3, "explicit-leave")] {
            let JournalData::SessionParticipantLeft(departure) = &data[n].data else {
                panic!("missing departure in resumed journal");
            };
            let JournalData::SessionParticipantJoined(join) = &data[n - 1].data else {
                panic!("missing original appearance");
            };
            assert_eq!(departure.reason, expected);
            assert_eq!(departure.membership_epoch, join.membership_epoch);
            let live = if n == 1 { &left } else { &explicit };
            // The signed envelope receives a fresh ID per delivery. Correlate
            // the public appearance by its scope, ordering, time and cause.
            let original_join = &current[(n - 1) / 2];
            assert_eq!(join.fact_id, original_join.fact_id);
            assert_eq!(join.membership_epoch, original_join.membership_epoch);
            assert_eq!(live.original()["cid"], departure.session.conversation_id);
            assert_eq!(live.original()["sid"], departure.session.id);
            assert_eq!(
                live.original()["payload"]["participant_id"],
                departure.participant_id
            );
            assert_eq!(live.original()["payload"]["reason"], departure.reason);
            assert_eq!(
                chrono::DateTime::parse_from_rfc3339(
                    live.original()["payload"]["left_at"].as_str().unwrap()
                )
                .unwrap()
                .timestamp(),
                departure.left_at
            );
            assert!(observed.iter().any(|fact| matches!(fact, JournalData::SessionParticipantLeft(prior)
                if prior.fact_id == departure.fact_id && prior.membership_epoch == departure.membership_epoch
                && prior.reason == departure.reason && prior.participant_id == pid)));
        }
        if let Some(directory) = std::env::var_os("CONNECT_G6_PARTICIPANT_SAMPLES") {
            let directory = std::path::PathBuf::from(directory);
            std::fs::create_dir_all(&directory).unwrap();
            std::fs::write(directory.join(format!("{algorithm}-participants.json")),serde_json::to_vec_pretty(&json!({"algorithm":algorithm,"started":started.original(),"joined":joined.original(),"left":left.original(),"rejoined":rejoined.original(),"explicit_left":explicit.original(),"journal":data})).unwrap()).unwrap();
        }
        source.close();
        peer.close();
        f.server.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn production_reconnect_grace_preserves_same_session_ignores_silence_and_explicit_end_is_immediate(
) {
    for algorithm in ["EdDSA", "ES256"] {
        let f = Fixture::with_native_end_scope(algorithm, 12)
            .await
            .with_reconnect_grace(2)
            .await;
        ready_endpoint(&f).await;
        let mut source = CanonicalClient::open(f.client.clone()).await.unwrap();
        let cid = session(&f, &mut source).await;
        let mut peer = CanonicalClient::open(party_with_scope(
            &f,
            &f.peer.identity_id,
            126,
            vec!["audio".into()],
            Scope::collaboration(vec!["*".into()]),
        ))
        .await
        .unwrap();
        let baseline = source
            .conversation_snapshot(&cid, serde_json::from_value(json!({})).unwrap())
            .await
            .unwrap()
            .cursor;
        let mut coverage = cover_accepted_peer(&f, &cid, Some(&mut peer)).await;
        let first = media(&mut source, &cid, "grace-first").await;
        flow(&source, first, 1).await;
        peer_event(&mut peer, "session.participant.joined", &cid).await;
        peer_event(&mut peer, "session.started", &cid).await;
        end_coverage(&mut coverage, &cid, Some(&mut peer)).await;
        tokio::time::sleep(Duration::from_millis(2200)).await;
        quiet(&mut peer).await;
        let db = rusqlite::Connection::open(&f.config.database).unwrap();
        assert_eq!(session_now(&f).state, "active");
        assert!(loss_deadlines(&db).is_empty());
        end_native_connection(
            &mut source,
            &cid,
            "grace-first",
            "grace-end-first",
            None,
            "completed",
        )
        .await;
        wait_slots(&f, 0).await;
        peer_event(&mut peer, "session.participant.left", &cid).await;
        let lost = loss_deadlines(&db);
        assert_eq!(lost.len(), 1);
        assert!(lost[0].1 > chrono::Utc::now().timestamp_millis());
        let second = media(&mut source, &cid, "grace-second").await;
        flow(&source, second, 101).await;
        peer_event(&mut peer, "session.participant.joined", &cid).await;
        tokio::time::sleep(Duration::from_millis(2200)).await;
        quiet(&mut peer).await;
        assert!(chrono::Utc::now().timestamp_millis() > lost[0].1);
        assert_eq!(
            session_now(&f).state,
            "active",
            "the first loss outlived the return"
        );
        assert_eq!(loss_deadlines(&db), lost, "silence is not a loss");
        let end = Request {
            operation_id: "grace-explicit-end".into(),
            conversation_id: cid.clone(),
            session_id: "native-session".into(),
            by_participant: None,
            expected_revision: Some(1),
            action: Action::End {
                reason_code: 486,
                reason: "explicit-completion".into(),
            },
        };
        let start = tokio::time::Instant::now();
        let receipt = source.session_command(end.clone()).await.unwrap();
        peer_event(&mut peer, "session.participant.left", &cid).await;
        let ended = peer_event(&mut peer, "session.ended", &cid).await;
        assert!(
            start.elapsed() < Duration::from_secs(2),
            "explicit end must not wait for reconnect grace"
        );
        assert_eq!(ended.original()["payload"]["reason"], "explicit-completion");
        assert_eq!(ended.original()["payload"]["reason_code"], 486);
        let mut facts = recorded_ends(&f, &cid, &baseline).await;
        assert_eq!(facts.len(), 1);
        let fact = facts.pop().unwrap();
        assert_eq!(session_now(&f).state, "ended");
        assert_eq!(
            ended.original()["payload"]["by"],
            json!(fact.by_participant)
        );
        assert_eq!(loss_deadlines(&db), lost, "an explicit end is not a loss");
        assert_eq!(source.session_command(end).await.unwrap(), receipt);
        quiet(&mut peer).await;
        let mut http = CanonicalHttpClient::open(canonical_http_config(&f))
            .await
            .unwrap();
        let catchup = catch_up(&mut http, &cid, baseline).await;
        let typed = catchup
            .iter()
            .filter(|e| e.kind() == "session.ended")
            .collect::<Vec<_>>();
        assert_eq!(typed.len(), 1);
        assert_eq!(typed[0].original()["payload"], ended.original()["payload"]);
        assert_ne!(typed[0].id(), ended.id());
        let journal = catchup
            .iter()
            .filter(|e| e.kind() == "conversation.event")
            .filter_map(|e| {
                let event: connect_protocol::events::JournalEvent =
                    serde_json::from_value(e.original()["payload"]["data"].clone()).unwrap();
                if matches!(
                    event.data,
                    connect_protocol::events::JournalData::SessionEnded(_)
                ) {
                    Some(event)
                } else {
                    None
                }
            })
            .collect::<Vec<_>>();
        assert_eq!(journal.len(), 1);
        assert_eq!(
            journal[0].data,
            connect_protocol::events::JournalData::SessionEnded(fact)
        );
        if let Some(directory) = std::env::var_os("CONNECT_G6_RECONNECT_SAMPLES") {
            let directory = std::path::PathBuf::from(directory);
            std::fs::create_dir_all(&directory).unwrap();
            std::fs::write(directory.join(format!("{algorithm}-session-reconnect.json")),serde_json::to_vec_pretty(&json!({"algorithm":algorithm,"configured_grace_seconds":2,"same_session":"native-session","ended":ended.original(),"journal":journal,"catchup":catchup.iter().map(|e|e.original()).collect::<Vec<_>>()})).unwrap()).unwrap();
        }
        source.close();
        peer.close();
        f.server.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn production_default_thirty_second_loss_grace_ends_once_and_requires_new_invitation() {
    for algorithm in ["EdDSA", "ES256"] {
        let f = Fixture::with_native_end_scope(algorithm, 12).await;
        ready_endpoint(&f).await;
        let mut source = CanonicalClient::open(f.client.clone()).await.unwrap();
        let cid = session(&f, &mut source).await;
        let mut peer = CanonicalClient::open(party_with_scope(
            &f,
            &f.peer.identity_id,
            126,
            vec!["audio".into()],
            Scope::collaboration(vec!["*".into()]),
        ))
        .await
        .unwrap();
        let baseline = cursor(&mut source, &cid).await;
        let mut coverage = cover_accepted_peer(&f, &cid, Some(&mut peer)).await;
        let first = media(&mut source, &cid, "default-grace-first").await;
        flow(&source, first, 1).await;
        peer_event(&mut peer, "session.participant.joined", &cid).await;
        peer_event(&mut peer, "session.started", &cid).await;
        end_coverage(&mut coverage, &cid, Some(&mut peer)).await;
        end_native_connection(
            &mut source,
            &cid,
            "default-grace-first",
            "default-grace-end-first",
            None,
            "completed",
        )
        .await;
        wait_slots(&f, 0).await;
        peer_event(&mut peer, "session.participant.left", &cid).await;
        let db = rusqlite::Connection::open(&f.config.database).unwrap();
        let lost = loss_deadlines(&db);
        assert_eq!(lost.len(), 1);
        let (loss, deadline) = lost[0];
        // The record follows the loss by the time it took to notice and save.
        assert!((29_000..=30_000).contains(&(deadline - loss)), "{lost:?}");
        while deadline - chrono::Utc::now().timestamp_millis() > 500 {
            let remaining = (deadline - chrono::Utc::now().timestamp_millis() - 500).max(0) as u64;
            tokio::time::sleep(Duration::from_millis(remaining.min(5000))).await;
            quiet(&mut peer).await;
            let request = source.keepalive().await.unwrap();
            let ack = source.receive_control().await.unwrap();
            assert_eq!(ack.kind(), "ack");
            assert_eq!(ack.original()["in_reply_to"], request);
        }
        assert_eq!(session_now(&f).state, "active");
        quiet(&mut peer).await;
        ended(&f, Duration::from_secs(5)).await;
        assert!(chrono::Utc::now().timestamp_millis() >= deadline);
        let ended = peer_event(&mut peer, "session.ended", &cid).await;
        assert_eq!(
            ended.original()["payload"]["reason"],
            "reconnect-grace-expired"
        );
        assert_eq!(ended.original()["payload"]["reason_code"], 408);
        assert!(ended.original()["payload"]["by"].is_null());
        let ends = recorded_ends(&f, &cid, &baseline).await;
        assert_eq!(ends.len(), 1);
        assert_eq!(ends[0].reason, "reconnect-grace-expired");
        assert!(ends[0].by_participant.is_none());
        let refused=source.send_value("connection.offer",json!({"substrate":"quic","capabilities":av_capabilities(),"streams_offered":[{"id":"late-audio","kind":"audio","direction":"sendonly","codec_preferences":["g.711-mu"]}]}),CommandScope {conversation_id:Some(cid.clone()),session_id:Some("native-session".into()),connection_id:Some("late-after-grace".into()),operation_id:Some("late-after-grace".into()),expected_revision:Some(0)}).await.unwrap();
        // connect-operations.md: a refusal before admission needs no append.
        // So the offer gets an error, and no operation exists for it.
        let failure = source.receive_control().await.unwrap();
        assert_eq!(failure.original()["in_reply_to"], refused);
        assert_eq!(failure.kind(), "error", "{:?}", failure.original());
        // Nobody is invited any more, so nobody has the right to offer.
        assert_eq!(failure.original()["payload"]["code"], 403);
        assert_eq!(failure.original()["payload"]["category"], "auth");
        let store = f.server.store.clone();
        let key = store
            .authenticate(&f.client.credential)
            .unwrap()
            .credential_id;
        let recorded = tokio::task::spawn_blocking(move || {
            store.execute_operation_action(
                &key,
                connect_protocol::transitions::OperationAction::Get {
                    operation_id: "late-after-grace".into(),
                },
            )
        })
        .await
        .unwrap();
        assert_eq!(recorded.unwrap_err().code, "forbidden");
        // "forbidden" also hides operations of others, so read the journal.
        // It names this conversation, and nowhere the refused offer.
        let db = rusqlite::Connection::open(&f.config.database).unwrap();
        let named = |text: &str| -> i64 {
            db.query_row(
                "SELECT count(*) FROM durable_journal_facts
                 WHERE instr(CAST(body AS TEXT), ?1) > 0",
                [text],
                |row| row.get(0),
            )
            .unwrap()
        };
        assert!(named(&cid) > 0);
        assert_eq!(named("late-after-grace"), 0);
        assert!(
            !source
                .conversation_snapshot(&cid, serde_json::from_value(json!({})).unwrap())
                .await
                .unwrap()
                .items
                .iter()
                .any(|item| item["kind"] == "connection"
                    && item["data"]["connection_id"] == "late-after-grace"),
            "a refused offer left a Connection behind"
        );
        wait_slots(&f, 0).await;
        quiet(&mut peer).await;
        let invited = source
            .session_command(Request {
                operation_id: "fresh-after-grace".into(),
                conversation_id: cid.clone(),
                session_id: "fresh-after-grace".into(),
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
        assert!(
            matches!(invited,Outcome::SessionControl(ref value) if value.session.id=="fresh-after-grace" && value.session.state=="accepted")
        );
        if let Some(directory) = std::env::var_os("CONNECT_G6_RECONNECT_SAMPLES") {
            let directory = std::path::PathBuf::from(directory);
            std::fs::create_dir_all(&directory).unwrap();
            std::fs::write(directory.join(format!("{algorithm}-session-default-grace.json")),serde_json::to_vec_pretty(&json!({"algorithm":algorithm,"lost_at_millis":loss,"deadline_millis":deadline,"ended":ended.original(),"late_offer_refused":true})).unwrap()).unwrap();
        }
        source.close();
        peer.close();
        f.server.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn production_current_native_offer_in_flight_survives_grace_and_reconnects_same_session() {
    for algorithm in ["EdDSA", "ES256"] {
        let f = Fixture::with_native_end_scope(algorithm, 12)
            .await
            .with_reconnect_grace(2)
            .await;
        ready_endpoint(&f).await;
        let mut source = CanonicalClient::open(f.client.clone()).await.unwrap();
        let cid = session(&f, &mut source).await;
        let mut peer = CanonicalClient::open(party_with_scope(
            &f,
            &f.peer.identity_id,
            126,
            vec!["audio".into()],
            Scope::collaboration(vec!["*".into()]),
        ))
        .await
        .unwrap();
        let baseline = cursor(&mut source, &cid).await;
        let mut coverage = cover_accepted_peer(&f, &cid, Some(&mut peer)).await;
        let first = media(&mut source, &cid, "pending-first").await;
        flow(&source, first, 1).await;
        peer_event(&mut peer, "session.participant.joined", &cid).await;
        peer_event(&mut peer, "session.started", &cid).await;
        end_coverage(&mut coverage, &cid, Some(&mut peer)).await;
        end_native_connection(
            &mut source,
            &cid,
            "pending-first",
            "pending-end-first",
            None,
            "completed",
        )
        .await;
        wait_slots(&f, 0).await;
        peer_event(&mut peer, "session.participant.left", &cid).await;
        let scope = CommandScope {
            conversation_id: Some(cid.clone()),
            session_id: Some("native-session".into()),
            connection_id: Some("pending-reconnect".into()),
            operation_id: Some("pending-reconnect".into()),
            expected_revision: Some(0),
        };
        let capabilities = av_capabilities();
        source.send_value("connection.offer",json!({"substrate":"quic","capabilities":capabilities,"streams_offered":[{"id":"pending-voice","kind":"audio","direction":"sendonly","codec_preferences":["g.711-mu"]}]}),scope.clone()).await.unwrap();
        let answer = source.receive_control().await.unwrap();
        assert_eq!(answer.kind(), "connection.answer");
        let callback = source.receive_control().await.unwrap();
        assert_eq!(callback.kind(), "connection.offer");
        tokio::time::sleep(Duration::from_millis(2300)).await;
        let db = rusqlite::Connection::open(&f.config.database).unwrap();
        assert_eq!(session_now(&f).state, "active");
        let lost = loss_deadlines(&db);
        assert_eq!(lost.len(), 1);
        assert!(chrono::Utc::now().timestamp_millis() > lost[0].1);
        let mut http = CanonicalHttpClient::open(canonical_http_config(&f))
            .await
            .unwrap();
        let in_flight = http
            .operation_get(
                "pending-reconnect",
                CommandScope {
                    conversation_id: Some(cid.clone()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(
            in_flight.state,
            rvoip_uctp::v2::payloads::OperationState::Preparing
        );
        quiet(&mut peer).await;
        let handle = answer.original()["payload"]["substrate_setup"]["streams"][0]
            ["stream_local_id"]
            .as_u64()
            .unwrap() as u16;
        let p = &callback.original()["payload"];
        let streams=p["substrate_setup"]["streams"].as_array().unwrap().iter().map(|s|json!({"id":s["strm_id"],"kind":s["kind"],"direction":match s["direction"].as_str().unwrap(){"sendonly"=>"recvonly","recvonly"=>"sendonly",_=>"sendrecv"},"codec":s["codec"]})).collect::<Vec<_>>();
        // Real input can arrive while the original callback is awaiting its
        // answer. The readiness source retries metadata after completion.
        flow(&source, handle, 101).await;
        source.answer_connection_offer(&callback,serde_json::from_value(json!({"by_participant":p["by_participant"],"substrate":"quic","capabilities":capabilities,"streams_answered":streams,"substrate_setup":p["substrate_setup"]})).unwrap(),&scope).await.unwrap();
        flow(&source, handle, 201).await;
        let joined = peer_event(&mut peer, "session.participant.joined", &cid).await;
        assert_eq!(
            joined.original()["payload"]["via_connection"],
            "pending-reconnect"
        );
        // The grace that ran out meanwhile must not end the Session now.
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert_eq!(session_now(&f).state, "active");
        assert_eq!(loss_deadlines(&db), lost);
        assert!(recorded_ends(&f, &cid, &baseline).await.is_empty());
        if let Some(directory) = std::env::var_os("CONNECT_G6_RECONNECT_SAMPLES") {
            let directory = std::path::PathBuf::from(directory);
            std::fs::create_dir_all(&directory).unwrap();
            std::fs::write(directory.join(format!("{algorithm}-session-pending-grace.json")),serde_json::to_vec_pretty(&json!({"algorithm":algorithm,"configured_grace_seconds":2,"delay_millis":2300,"joined":joined.original(),"session_state":"active"})).unwrap()).unwrap();
        }
        source.close();
        peer.close();
        f.server.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn production_confirmed_loss_deadline_survives_owned_listener_restart_and_policy_change() {
    for algorithm in ["EdDSA", "ES256"] {
        let mut f = Fixture::with_native_end_scope(algorithm, 12)
            .await
            .with_reconnect_grace(5)
            .await;
        ready_endpoint(&f).await;
        let mut source = CanonicalClient::open(f.client.clone()).await.unwrap();
        let cid = session(&f, &mut source).await;
        let baseline = source
            .conversation_snapshot(&cid, serde_json::from_value(json!({})).unwrap())
            .await
            .unwrap()
            .cursor;
        let mut coverage = cover_accepted_peer(&f, &cid, None).await;
        let first = media(&mut source, &cid, "restart-grace-first").await;
        flow(&source, first, 1).await;
        let db = rusqlite::Connection::open(&f.config.database).unwrap();
        let until = tokio::time::Instant::now() + Duration::from_secs(3);
        loop {
            let started = observed_lifecycle(&db, &cid).iter().any(|fact| {
                matches!(
                    fact,
                    connect_protocol::events::JournalData::SessionStarted(_)
                )
            });
            if started {
                break;
            }
            assert!(tokio::time::Instant::now() < until);
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        end_coverage(&mut coverage, &cid, None).await;
        end_native_connection(
            &mut source,
            &cid,
            "restart-grace-first",
            "restart-grace-end",
            None,
            "completed",
        )
        .await;
        wait_slots(&f, 0).await;
        let durable = tokio::time::Instant::now() + Duration::from_secs(3);
        let (lost, deadline) = loop {
            if let [only] = loss_deadlines(&db)[..] {
                break only;
            }
            assert!(
                tokio::time::Instant::now() < durable,
                "actual retirement must settle its durable loss metadata"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        };
        // The record follows the loss by the time it took to notice and save.
        assert!((4_000..=5_000).contains(&(deadline - lost)));
        let original_runtime = f.server.store.runtime_epoch().to_owned();
        source.close();
        f.server.shutdown().await.unwrap();
        // A restart after the deadline would prove nothing.
        assert!(chrono::Utc::now().timestamp_millis() < deadline);
        // The new policy may affect future invitations, never renew an
        // existing loss deadline.
        f.config.session_reconnect_grace_seconds = 30;
        f.server = RunningCanonicalServer::start(f.config.clone())
            .await
            .unwrap();
        f.client.endpoint = f.server.address;
        assert_ne!(original_runtime, f.server.store.runtime_epoch());
        assert_eq!(loss_deadlines(&db), [(lost, deadline)]);
        assert_eq!(session_now(&f).state, "active");
        // The server's policy is 30 s by now, so only the old 5 s can end it.
        ended(&f, Duration::from_secs(5)).await;
        assert_eq!(loss_deadlines(&db), [(lost, deadline)]);
        assert!(chrono::Utc::now().timestamp_millis() >= deadline);
        let mut http = CanonicalHttpClient::open(canonical_http_config(&f))
            .await
            .unwrap();
        let catchup = catch_up(&mut http, &cid, baseline).await;
        let journals = catchup
            .iter()
            .filter(|e| e.kind() == "conversation.event")
            .filter_map(|e| {
                let event: connect_protocol::events::JournalEvent =
                    serde_json::from_value(e.original()["payload"]["data"].clone()).unwrap();
                if matches!(
                    event.data,
                    connect_protocol::events::JournalData::SessionEnded(_)
                ) {
                    Some(event)
                } else {
                    None
                }
            })
            .collect::<Vec<_>>();
        assert_eq!(journals.len(), 1);
        let connect_protocol::events::JournalData::SessionEnded(fact) = &journals[0].data else {
            panic!()
        };
        assert_eq!(fact.reason, "reconnect-grace-expired");
        assert_eq!(fact.reason_code, 408);
        assert!(fact.by_participant.is_none());
        if let Some(directory) = std::env::var_os("CONNECT_G6_RECONNECT_SAMPLES") {
            let directory = std::path::PathBuf::from(directory);
            std::fs::create_dir_all(&directory).unwrap();
            std::fs::write(directory.join(format!("{algorithm}-session-restart-grace.json")),serde_json::to_vec_pretty(&json!({"algorithm":algorithm,"lost_at_millis":lost,"deadline_millis":deadline,"frozen_grace_seconds":5,"restart_default_seconds":30,"runtime_changed":true,"journal":journals})).unwrap()).unwrap();
        }
        f.server.shutdown().await.unwrap();
    }
}
