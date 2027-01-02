//! D15: when the last device leaves an active Session it enters a rejoin
//! grace period (orchestration/connect.yaml ORCH-END/grace, resume-grace,
//! grace-expiry, session.end). A rejoin within the window keeps the same
//! Session; without one the Session ends after the window; an explicit end
//! during grace is immediate.
use super::*;

/// Both parties connect real devices, so the Session becomes active.
async fn active_call(f: &Fixture) -> (Call, CanonicalClient, CanonicalClient, String) {
    let token = peer_token(f);
    let call = accepted_call(f, &token).await;
    let mut source = CanonicalClient::open(f.client.clone()).await.unwrap();
    let peer_config = peer_device(f, 1);
    let peer_credential = peer_config.credential.clone();
    let mut peer = CanonicalClient::open(peer_config).await.unwrap();
    connect_device(&mut peer, &call.cid, "peer-1").await;
    connect_device(&mut source, &call.cid, "source-1").await;
    let view = eventually(f, &call.cid, Duration::from_secs(8), |v| {
        v.as_ref().is_some_and(|v| v.state == "active")
    })
    .await;
    assert_eq!(view.map(|v| v.state).as_deref(), Some("active"));
    (call, source, peer, peer_credential)
}

/// The last device of every party leaves.
async fn everyone_leaves(
    f: &Fixture,
    call: &Call,
    source: &mut CanonicalClient,
    peer: &mut CanonicalClient,
    peer_credential: &str,
) {
    disconnect_device(f, peer, peer_credential, &call.cid, "peer-1").await;
    disconnect_device(f, source, &f.client.credential, &call.cid, "source-1").await;
}

/// Wait until the public snapshot shows every device Connection retired.
async fn everyone_away(f: &Fixture, call: &Call, expected: &[&str]) {
    on_publication(
        f,
        Duration::from_secs(1),
        "every device retirement",
        || async {
            let current = connections(f, &call.cid).await;
            current
                .iter()
                .map(|(id, state)| (id.as_str(), state.as_str()))
                .eq(expected.iter().map(|id| (*id, "retired")))
                .then_some(())
        },
    )
    .await;
}

/// The public Session stays active during reconnect grace. Check the
/// manager through mounted command admission, without submitting an End.
/// Inspect the installed media owner's deadline for the same live Session.
async fn reconnecting(f: &Fixture, view: &SessionView) -> bool {
    use connect_store::Reconnect;

    // A missing Session also reports Idle. Require a matching, started
    // owner before accepting either the initial or the resumed Idle.
    let (live, _, started) = tokio::time::timeout(
        Duration::from_secs(8),
        f.server
            .service
            .session_activation_for_test(&view.conversation_id, &view.id, 0),
    )
    .await
    .expect("confirmed Session activation")
    .expect("installed Session");
    assert!(started.is_some());
    assert_eq!(live.id, view.id);
    assert_eq!(live.conversation_id, view.conversation_id);
    assert_eq!(live.topology_revision, view.topology_revision);
    assert_eq!(live.state, "active");
    let store = f.server.store.clone();
    let token = f.client.credential.clone();
    let request = Request {
        operation_id: "presence-inspect-grace".into(),
        conversation_id: view.conversation_id.clone(),
        session_id: view.id.clone(),
        by_participant: None,
        expected_revision: Some(view.topology_revision),
        action: Action::End {
            reason_code: 1000,
            reason: "inspect current grace".into(),
        },
    };
    tokio::task::spawn_blocking(move || {
        let reader = store.authenticate(&token).unwrap().credential_id;
        let grant = store
            .admit_runtime_session(&reader, &request, None)
            .unwrap();
        assert_eq!(grant.owner_identity, grant.actor.identity_id);
        let observation = store.reconnect_observation(&request.session_id).unwrap();
        assert!(grant.current());
        match observation {
            (Reconnect::Idle, None) => false,
            (Reconnect::At { millis, claim }, None) => {
                assert!(!claim);
                assert!(millis > chrono::Utc::now().timestamp_millis());
                true
            }
            other => panic!("unexpected reconnect state for active Session: {other:?}"),
        }
    })
    .await
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_session_reports_grace_while_everyone_is_away() {
    let f = start(30).await;
    let (call, mut source, mut peer, peer_credential) = active_call(&f).await;
    let before = session_view(&f, &call.cid).await.unwrap();
    assert!(!reconnecting(&f, &before).await);
    let cursor = position(&f, &call.cid).await;
    everyone_leaves(&f, &call, &mut source, &mut peer, &peer_credential).await;
    everyone_away(&f, &call, &["peer-1", "source-1"]).await;
    confirmed_flows(&f, &call, &[]).await;
    let away = session_view(&f, &call.cid).await.unwrap();
    assert_eq!(away.state, "active");
    assert_eq!(away.created_at, before.created_at);
    assert!(reconnecting(&f, &away).await, "missing grace deadline");

    connect_device(&mut source, &call.cid, "source-resumed").await;
    confirmed_flows(&f, &call, &["source-resumed"]).await;
    let back = session_view(&f, &call.cid).await.unwrap();
    assert_eq!(back.state, "active");
    assert_eq!(back.created_at, before.created_at);
    assert!(!reconnecting(&f, &back).await, "stale grace deadline");
    assert!(!events(&f, &call.cid, cursor).await.iter().any(|event| {
        matches!(
            event,
            connect_protocol::events::JournalData::SessionEnded(_)
                | connect_protocol::events::JournalData::SessionStarted(_)
        )
    }));
    source.close();
    peer.close();
    f.server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rejoining_within_the_grace_window_keeps_the_same_session() {
    let f = start(2).await;
    let (call, mut source, mut peer, peer_credential) = active_call(&f).await;
    let before = session_view(&f, &call.cid).await.unwrap();
    everyone_leaves(&f, &call, &mut source, &mut peer, &peer_credential).await;
    // The server must have seen every device leave: otherwise "no end" below
    // would prove nothing.
    everyone_away(&f, &call, &["peer-1", "source-1"]).await;
    // The call does not end at once when the last person leaves.
    tokio::time::sleep(Duration::from_millis(500)).await;
    let during = session_view(&f, &call.cid).await.unwrap();
    assert_ne!(
        during.state, "ended",
        "the Session must wait out the grace window"
    );
    // A device rejoins inside the window.
    connect_device(&mut source, &call.cid, "source-2").await;
    assert!(connections(&f, &call.cid)
        .await
        .iter()
        .any(|(id, state)| id == "source-2" && state != "retired"));
    // Past the original deadline the Session is still the same live Session.
    tokio::time::sleep(Duration::from_millis(2500)).await;
    let after = session_view(&f, &call.cid).await.unwrap();
    assert_eq!(after.state, "active");
    assert_eq!(after.id, before.id);
    assert_eq!(after.created_at, before.created_at);
    assert_eq!(after.ended_reason, None);
    // The rejoin must have cleared the first loss completely. Past the original
    // deadline, everyone leaves again and a device comes straight back: it must
    // be admitted under a fresh window, not refused or ended by the stale one.
    disconnect_device(&f, &mut source, &f.client.credential, &call.cid, "source-2").await;
    everyone_away(&f, &call, &["peer-1", "source-1", "source-2"]).await;
    connect_device(&mut peer, &call.cid, "peer-2").await;
    assert!(connections(&f, &call.cid)
        .await
        .iter()
        .any(|(id, state)| id == "peer-2" && state != "retired"));
    let again = session_view(&f, &call.cid).await.unwrap();
    assert_eq!(again.state, "active");
    assert_eq!(again.created_at, before.created_at);
    source.close();
    peer.close();
    f.server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn without_a_rejoin_the_session_ends_after_the_grace_window() {
    let f = start(2).await;
    let (call, mut source, mut peer, peer_credential) = active_call(&f).await;
    disconnect_device(&f, &mut peer, &peer_credential, &call.cid, "peer-1").await;
    // `disconnect_device` waits for the server to notice, and the grace has
    // begun by then. So the clock starts before the last device leaves.
    let leaving = tokio::time::Instant::now();
    disconnect_device(&f, &mut source, &f.client.credential, &call.cid, "source-1").await;
    everyone_away(&f, &call, &["peer-1", "source-1"]).await;
    tokio::time::sleep(Duration::from_millis(1000)).await;
    assert_ne!(
        session_view(&f, &call.cid).await.unwrap().state,
        "ended",
        "the Session ended before its 2 s grace window"
    );
    let view = eventually(&f, &call.cid, Duration::from_secs(8), |v| {
        v.as_ref().is_some_and(|v| v.state == "ended")
    })
    .await
    .unwrap();
    assert_eq!(
        view.state, "ended",
        "the Session must end after the grace window"
    );
    assert!(leaving.elapsed() >= Duration::from_secs(2));
    assert!(view.ended_reason.is_some());
    // Rejoining after expiry needs a new invitation: the old Session stays ended.
    let mut http = http_source(&f).await;
    let mut next = Request {
        operation_id: "presence-after-grace-invite".into(),
        conversation_id: call.cid.clone(),
        session_id: "presence-after-grace".into(),
        by_participant: None,
        expected_revision: None,
        action: Action::Invite {
            participants: vec![call.peer_pid.clone()],
            medium: "voice".into(),
            intent: "conference".into(),
            capabilities: json!({"audio":["g.711-mu"]}),
        },
    };
    next.by_participant = None;
    http.session_command(next).await.unwrap();
    assert_eq!(session_view(&f, &call.cid).await.unwrap().state, "ended");
    source.close();
    peer.close();
    f.server.shutdown().await.unwrap();
}

/// Where a reader of this Conversation's public events stands now.
pub(super) async fn position(f: &Fixture, cid: &str) -> String {
    let mut http = http_source(f).await;
    let query = serde_json::from_value(json!({})).unwrap();
    http.conversation_snapshot(cid, query).await.unwrap().cursor
}

/// How a Session ends when nobody comes back in time.
const NOBODY_CAME_BACK: (u64, &str) = (408, "reconnect-grace-expired");

/// The public events of this Conversation after `cursor`.
pub(super) async fn events(
    f: &Fixture,
    cid: &str,
    mut cursor: String,
) -> Vec<connect_protocol::events::JournalData> {
    let mut found = Vec::new();
    loop {
        let query = serde_json::from_value(json!({"after": cursor, "limit": 50})).unwrap();
        let (store, cid) = (f.server.store.clone(), cid.to_owned());
        let credential = f.client.credential.clone();
        let page = tokio::task::spawn_blocking(move || {
            let reader = store.authenticate(&credential).unwrap().credential_id;
            store.conversation_events(&reader, &cid, query)
        })
        .await
        .unwrap()
        .unwrap();
        assert!(!page.resync_required);
        found.extend(page.events.into_iter().map(|event| event.data));
        if !page.has_more {
            return found;
        }
        cursor = page.cursor;
    }
}

/// Every public end of this Session after `cursor`.
async fn ends(f: &Fixture, cid: &str, cursor: String) -> Vec<(u64, String)> {
    let events = events(f, cid, cursor).await.into_iter();
    events
        .filter_map(|event| match event {
            connect_protocol::events::JournalData::SessionEnded(end) => {
                Some((end.reason_code, end.reason))
            }
            _ => None,
        })
        .collect()
}

/// Whether this participant was announced as joined after `cursor`.
async fn joined(f: &Fixture, cid: &str, cursor: String, who: &str) -> bool {
    events(f, cid, cursor).await.iter().any(|event| {
        matches!(event, connect_protocol::events::JournalData::SessionParticipantJoined(v)
            if v.participant.participant_id == who && v.session.conversation_id == cid
                && v.session.id == SID && v.via_connection == "source-slow")
    })
}

/// Nobody comes back, and the Store refuses to save the end. The Session still
/// ends, once. Somebody who tries to come back after the deadline is refused
/// and sees it end; it never stays open without letting them in.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_save_delays_the_end_after_grace_but_never_loses_it() {
    let f = start(2).await;
    let (call, mut source, mut peer, peer_credential) = active_call(&f).await;
    let faults = f.server.service.switch_faults_for_test().unwrap();
    faults.refuse_own_ends(2);
    let before = position(&f, &call.cid).await;
    everyone_leaves(&f, &call, &mut source, &mut peer, &peer_credential).await;
    everyone_away(&f, &call, &["peer-1", "source-1"]).await;
    // Reconciliation releases its publication guard on refusal too.
    on_publication(&f, Duration::from_secs(6), "first refused End", || {
        std::future::ready((faults.refusals_left() < 2).then_some(()))
    })
    .await;
    let refused = offer_device(&mut source, &call.cid, "source-late").await;
    assert!(refused.is_err(), "a fenced Session took a device");
    let view = eventually(&f, &call.cid, Duration::from_secs(8), |v| {
        v.as_ref().is_some_and(|v| v.state == "ended")
    })
    .await
    .unwrap();
    assert_eq!(view.state, "ended", "the end was lost with its first save");
    assert_eq!(
        view.ended_reason.as_deref(),
        Some("reconnect-grace-expired")
    );
    assert_eq!(faults.refusals_left(), 0);
    assert_eq!(
        ends(&f, &call.cid, before).await,
        [(NOBODY_CAME_BACK.0, NOBODY_CAME_BACK.1.to_owned())]
    );
    source.close();
    peer.close();
    f.server.shutdown().await.unwrap();
}

/// Stopping the media can take longer than anybody planned for. The Session
/// ends when it is done, and another Session does not wait for it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_slow_cleanup_delays_the_end_after_grace_but_never_loses_it() {
    let f = start(1).await;
    let (call, mut source, mut peer, peer_credential) = active_call(&f).await;
    let faults = f.server.service.switch_faults_for_test().unwrap();
    faults.slow_next_cleanup(Duration::from_secs(32));
    let before = position(&f, &call.cid).await;
    everyone_leaves(&f, &call, &mut source, &mut peer, &peer_credential).await;
    everyone_away(&f, &call, &["peer-1", "source-1"]).await;
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_ne!(session_view(&f, &call.cid).await.unwrap().state, "ended");
    let view = eventually(&f, &call.cid, Duration::from_secs(40), |v| {
        v.as_ref().is_some_and(|v| v.state == "ended")
    })
    .await
    .unwrap();
    assert_eq!(view.state, "ended", "the end was lost with a slow cleanup");
    assert_eq!(
        ends(&f, &call.cid, before).await,
        [(NOBODY_CAME_BACK.0, NOBODY_CAME_BACK.1.to_owned())]
    );
    source.close();
    peer.close();
    f.server.shutdown().await.unwrap();
}

/// Somebody comes back just as the time runs out. They get the same call, or
/// the call has clearly ended.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn coming_back_as_the_time_runs_out_gives_the_call_or_a_clear_end() {
    for early in [40, 15, 5, 0] {
        let f = start(1).await;
        let (call, mut source, mut peer, peer_credential) = active_call(&f).await;
        let before = position(&f, &call.cid).await;
        everyone_leaves(&f, &call, &mut source, &mut peer, &peer_credential).await;
        everyone_away(&f, &call, &["peer-1", "source-1"]).await;
        tokio::time::sleep(Duration::from_millis(1000 - early)).await;
        let back = offer_device(&mut source, &call.cid, "source-back").await;
        tokio::time::sleep(Duration::from_millis(2500)).await;
        let view = session_view(&f, &call.cid).await.unwrap();
        let here = connections(&f, &call.cid)
            .await
            .iter()
            .any(|(id, state)| id == "source-back" && state != "retired");
        let ended = ends(&f, &call.cid, before).await;
        println!(
            "{early} ms early: in {}, {}, {ended:?}",
            back.is_ok(),
            view.state
        );
        if view.state == "ended" {
            assert!(!here, "a device stayed in an ended Session");
            assert_eq!(ended, [(NOBODY_CAME_BACK.0, NOBODY_CAME_BACK.1.to_owned())]);
        } else {
            assert!(
                back.is_ok() && here,
                "neither the call nor an end: {view:?}"
            );
            assert!(ended.is_empty());
        }
        source.close();
        peer.close();
        f.server.shutdown().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_explicit_end_during_grace_is_immediate() {
    let f = start(30).await;
    let (call, mut source, mut peer, peer_credential) = active_call(&f).await;
    everyone_leaves(&f, &call, &mut source, &mut peer, &peer_credential).await;
    let mut http = http_source(&f).await;
    let revision = session_view(&f, &call.cid).await.unwrap().topology_revision;
    let started = tokio::time::Instant::now();
    http.session_command(Request {
        operation_id: "presence-grace-end".into(),
        conversation_id: call.cid.clone(),
        session_id: SID.into(),
        by_participant: None,
        expected_revision: Some(revision),
        action: Action::End {
            reason_code: 1000,
            reason: "done during grace".into(),
        },
    })
    .await
    .unwrap();
    let view = eventually(&f, &call.cid, Duration::from_secs(2), |v| {
        v.as_ref().is_some_and(|v| v.state == "ended")
    })
    .await
    .unwrap();
    assert_eq!(view.state, "ended");
    assert!(
        started.elapsed() < Duration::from_secs(3),
        "end must not wait for grace"
    );
    source.close();
    peer.close();
    f.server.shutdown().await.unwrap();
}

/// Somebody comes back in time, and their first audio arrives when the time
/// is over. They are in the same call again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn first_audio_after_the_deadline_resumes_the_call_for_an_offer_made_in_time() {
    let f = start(1).await;
    let (call, mut source, mut peer, peer_credential) = active_call(&f).await;
    let before = position(&f, &call.cid).await;
    everyone_leaves(&f, &call, &mut source, &mut peer, &peer_credential).await;
    everyone_away(&f, &call, &["peer-1", "source-1"]).await;
    let handle = silent_device(&mut source, &call.cid, "source-slow")
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(2500)).await;
    assert_ne!(session_view(&f, &call.cid).await.unwrap().state, "ended");
    assert!(!joined(&f, &call.cid, before.clone(), &call.source_pid).await);
    flow(&source, handle).await;
    on_publication(
        &f,
        Duration::from_secs(5),
        "rejoined participant",
        || async {
            joined(&f, &call.cid, before.clone(), &call.source_pid)
                .await
                .then_some(())
        },
    )
    .await;
    assert!(ends(&f, &call.cid, before).await.is_empty());
    assert_eq!(session_view(&f, &call.cid).await.unwrap().state, "active");
    source.close();
    peer.close();
    f.server.shutdown().await.unwrap();
}

/// The same without any audio. The call ends when that offer does.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_offer_made_in_time_that_stays_silent_does_not_hold_the_call_for_ever() {
    let f = start(1).await;
    let (call, mut source, mut peer, peer_credential) = active_call(&f).await;
    let before = position(&f, &call.cid).await;
    everyone_leaves(&f, &call, &mut source, &mut peer, &peer_credential).await;
    everyone_away(&f, &call, &["peer-1", "source-1"]).await;
    silent_device(&mut source, &call.cid, "source-silent")
        .await
        .unwrap();
    let view = eventually(&f, &call.cid, Duration::from_secs(45), |v| {
        v.as_ref().is_some_and(|v| v.state == "ended")
    })
    .await
    .unwrap();
    assert_eq!(view.state, "ended", "a silent device holds the call open");
    assert_eq!(
        ends(&f, &call.cid, before).await,
        [(NOBODY_CAME_BACK.0, NOBODY_CAME_BACK.1.to_owned())]
    );
    source.close();
    peer.close();
    f.server.shutdown().await.unwrap();
}

/// The time has run out and the media is being ended. A revocation is committed
/// that the call's member list does not know yet. The media does not wait for
/// the list. The end is saved only when the list is right, once, and the
/// revoked person is not among its readers.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_end_beside_a_revocation_ends_the_media_first_and_then_saves() {
    use connect_protocol::provisioning::ProvisioningCommand;
    const HELD: Duration = Duration::from_secs(4);
    let f = start(1).await;
    let (call, mut source, mut peer, peer_credential) = active_call(&f).await;
    let faults = f.server.service.switch_faults_for_test().unwrap();
    faults.slow_next_cleanup(Duration::from_secs(1));
    let before = position(&f, &call.cid).await;
    everyone_leaves(&f, &call, &mut source, &mut peer, &peer_credential).await;
    let end = tokio::time::Instant::now() + Duration::from_secs(8);
    while faults.cleanup_waits() {
        assert!(tokio::time::Instant::now() < end, "the time never ran out");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let (service, cid) = (f.server.service.clone(), call.cid.clone());
    let held = tokio::spawn(async move {
        service
            .hold_session_change_for_test(&cid, HELD)
            .await
            .unwrap();
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    connect_client::application::ApplicationClient::open(http_as(&f, &f.admin))
        .await
        .unwrap()
        .provision(ProvisioningCommand::RevokeIdentity {
            operation_id: "revoke-in-grace".into(),
            identity_id: f.peer.identity_id.clone(),
            expected_revision: 0,
        })
        .await
        .unwrap();
    // The public readers wait for the list as well, so look at the files.
    let saved_ends = || -> i64 {
        let journal = rusqlite::Connection::open(&f.config.database).unwrap();
        let sql = "SELECT count(*) FROM durable_journal_facts
             WHERE subject_kind = 8 AND instr(CAST(body AS TEXT), 'session_ended') > 0";
        journal.query_row(sql, [], |row| row.get(0)).unwrap()
    };
    assert_eq!(saved_ends(), 0);
    // Long enough for the cleanup and for the first try to save the end.
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(!faults.cleanup_runs(), "the media waits for the list");
    assert!(!held.is_finished());
    assert_eq!(saved_ends(), 0);
    held.await.unwrap();
    let view = eventually(&f, &call.cid, Duration::from_secs(40), |v| {
        v.as_ref().is_some_and(|v| v.state == "ended")
    })
    .await
    .unwrap();
    assert_eq!(view.state, "ended");
    assert_eq!(saved_ends(), 1);
    assert_eq!(
        ends(&f, &call.cid, before).await,
        [(NOBODY_CAME_BACK.0, NOBODY_CAME_BACK.1.to_owned())]
    );
    // Who is withdrawn is the actor of the first membership fact after the
    // revocation. No notice about the call may be addressed to them from then on.
    let journal = rusqlite::Connection::open(&f.config.database).unwrap();
    let (withdrawn, person): (i64, i64) = journal
        .query_row(
            "SELECT seq, actor_k FROM durable_journal_facts
             WHERE subject_kind = 7 AND instr(CAST(body AS TEXT), 'base_revision') > 0
               AND seq > (SELECT max(seq) FROM durable_journal_facts
                 WHERE subject_kind = 28 AND instr(CAST(body AS TEXT), 'identity.revoke') > 0)
             ORDER BY seq LIMIT 1",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    let told = |who: &str| -> i64 {
        let sql = format!(
            "SELECT count(*) FROM durable_journal_facts e
             JOIN durable_journal_deliveries d ON d.seq = e.seq
             WHERE e.subject_kind = 8 AND e.seq > {withdrawn} AND d.recipient_k {who} {person}"
        );
        journal.query_row(&sql, [], |row| row.get(0)).unwrap()
    };
    assert_eq!(told("="), 0, "the revoked person is told of the end");
    assert!(told("<>") > 0, "nobody is told of the end");
    source.close();
    peer.close();
    f.server.shutdown().await.unwrap();
}
