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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rejoining_within_the_grace_window_keeps_the_same_session() {
    let f = start(2).await;
    let (call, mut source, mut peer, peer_credential) = active_call(&f).await;
    let before = session_view(&f, &call.cid).await.unwrap();
    everyone_leaves(&f, &call, &mut source, &mut peer, &peer_credential).await;
    // The call does not end at once when the last person leaves.
    tokio::time::sleep(Duration::from_millis(500)).await;
    let during = session_view(&f, &call.cid).await.unwrap();
    assert_ne!(
        during.state, "ended",
        "the Session must wait out the grace window"
    );
    // A device rejoins inside the window.
    connect_device(&mut source, &call.cid, "source-2").await;
    // Past the original deadline the Session is still the same live Session.
    tokio::time::sleep(Duration::from_millis(2500)).await;
    let after = session_view(&f, &call.cid).await.unwrap();
    assert_eq!(after.state, "active");
    assert_eq!(after.id, before.id);
    assert_eq!(after.created_at, before.created_at);
    assert_eq!(after.ended_reason, None);
    source.close();
    peer.close();
    f.server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn without_a_rejoin_the_session_ends_after_the_grace_window() {
    let f = start(2).await;
    let (call, mut source, mut peer, peer_credential) = active_call(&f).await;
    everyone_leaves(&f, &call, &mut source, &mut peer, &peer_credential).await;
    let left_at = tokio::time::Instant::now();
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
    assert!(left_at.elapsed() >= Duration::from_secs(2));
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
