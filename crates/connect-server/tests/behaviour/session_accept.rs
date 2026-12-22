//! Session accept (`session.accept`) behaviour through the public canonical SDK.
//!
//! Covered: success; permission refusal; revocation (credential, and
//! Conversation membership) between invite and accept; lost result plus retry;
//! server restart; and control-plane isolation of an established Session
//! while another Session is accepted. Real decoded media is not exercised here.
#![allow(clippy::unwrap_used)]
use crate::session_fixture::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn accept_joins_the_invited_participant_and_both_parties_see_it() {
    let f = SessionFixture::start().await;
    let (call, accept, outcome) = f.accepted("accept-ok").await;
    let accepted = control(&outcome);
    assert_eq!(accepted.operation_id, accept.operation_id);
    assert_eq!(accepted.session.state, "accepted");
    assert_eq!(accepted.session.topology_revision, 1);
    let mut owner = f.client(&f.owner).await;
    assert_eq!(
        session_view(&mut owner, &call.cid, &call.sid)
            .await
            .as_ref(),
        Some(&accepted.session)
    );
    let mut expected = vec![
        (call.owner_pid.clone(), "present".to_string()),
        (call.peer_pid.clone(), "present".to_string()),
    ];
    expected.sort();
    assert_eq!(
        appearances(&mut owner, &call.cid, &call.sid).await,
        expected
    );
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn accept_is_refused_for_wrong_actor_missing_capability_or_outsider() {
    let f = SessionFixture::start().await;
    let call = f.invited("accept-refused").await;
    let accept = call.accept_request("accept-refused-accept");

    // The initiator cannot accept on the invited Participant's behalf.
    let mut owner = f.client(&f.owner).await;
    assert_eq!(
        code(&owner.session_command(accept.clone()).await.unwrap_err()),
        "forbidden"
    );
    // The invited identity without the named capability.
    let narrow = f.without(&f.peer, "session.accept");
    let mut narrow = f.client(&narrow).await;
    assert_eq!(
        code(&narrow.session_command(accept.clone()).await.unwrap_err()),
        "forbidden"
    );
    // A non-member with ordinary authority.
    let outsider = f.outsider("accept-outsider");
    let mut outsider = f.client(&outsider).await;
    assert_eq!(
        code(&outsider.session_command(accept.clone()).await.unwrap_err()),
        "forbidden"
    );
    assert_eq!(
        session_view(&mut owner, &call.cid, &call.sid)
            .await
            .unwrap()
            .state,
        "invited"
    );
    // Refusals do not consume the logical operation ID.
    let mut peer = f.client(&f.peer).await;
    let accepted = peer.session_command(accept).await.unwrap();
    assert_eq!(control(&accepted).session.state, "accepted");
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn accept_after_credential_revocation_is_refused_until_a_current_credential_retries() {
    let f = SessionFixture::start().await;
    let call = f.invited("accept-revoked").await;
    let accept = call.accept_request("accept-revoked-accept");
    let mut peer = f.client(&f.peer).await;
    // Revoked between the invitation and the answer.
    f.revoke(&f.peer);
    assert_eq!(
        code(&peer.session_command(accept.clone()).await.unwrap_err()),
        "unauthorized"
    );
    let mut owner = f.client(&f.owner).await;
    assert_eq!(
        session_view(&mut owner, &call.cid, &call.sid)
            .await
            .unwrap()
            .state,
        "invited"
    );
    let current = f.issue(&f.peer.identity_id, f.collaboration());
    let mut current = f.client(&current).await;
    let accepted = current.session_command(accept.clone()).await.unwrap();
    assert_eq!(control(&accepted).session.state, "accepted");
    // A completed accept replayed by the revoked credential is still refused.
    assert_eq!(
        code(&peer.session_command(accept).await.unwrap_err()),
        "unauthorized"
    );
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn accept_is_refused_after_the_invitee_is_removed_from_the_conversation() {
    let f = SessionFixture::start().await;
    let call = f.invited("accept-removed").await;
    // Conversation membership is revoked between the invitation and the answer.
    let mut owner = f.client(&f.owner).await;
    remove(
        &f,
        &f.owner,
        &call.cid,
        &call.peer_pid,
        "accept-removed-remove",
    )
    .await
    .unwrap();
    let mut peer = f.client(&f.peer).await;
    let refused = peer
        .session_command(call.accept_request("accept-removed-accept"))
        .await
        .unwrap_err();
    assert_eq!(code(&refused), "forbidden");
    let view = session_view(&mut owner, &call.cid, &call.sid).await;
    assert_ne!(
        view.map(|v| v.state).as_deref(),
        Some("accepted"),
        "a removed member must not establish the Session"
    );
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn accept_lost_result_retry_returns_the_original_outcome_without_a_second_transition() {
    let f = SessionFixture::start().await;
    let (call, accept, outcome) = f.accepted("accept-lost").await;
    // The first result is lost; a new connection retries the same operation.
    let mut retry = f.client(&f.peer).await;
    assert_eq!(
        retry.session_command(accept.clone()).await.unwrap(),
        outcome
    );
    assert_eq!(
        retry.session_command(accept.clone()).await.unwrap(),
        outcome
    );
    let view = session_view(&mut retry, &call.cid, &call.sid)
        .await
        .unwrap();
    assert_eq!(
        view.topology_revision, 1,
        "retries must not transition twice"
    );
    assert_eq!(view, control(&outcome).session);
    // Same operation ID with a different answer is a conflict.
    let mut changed = accept.clone();
    changed.action = Action::Accept {
        capabilities: serde_json::json!({"audio":["opus"]}),
    };
    assert_eq!(
        code(&retry.session_command(changed).await.unwrap_err()),
        "conflict"
    );
    assert_eq!(
        session_view(&mut retry, &call.cid, &call.sid)
            .await
            .unwrap(),
        view
    );
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn accept_receipt_survives_restart() {
    let f = SessionFixture::start().await;
    let (_call, accept, outcome) = f.accepted("accept-restart").await;
    let f = f.restart().await;
    let mut peer = f.client(&f.peer).await;
    assert_eq!(
        peer.session_command(accept).await.unwrap(),
        outcome,
        "the durable accept receipt must replay unchanged after restart"
    );
    f.close().await;
}

/// Design rule: live Session state is in memory only, so a restart ends it
/// and clients rejoin. FINDING at f3caf222: the Session is still `accepted`
/// with both participants `present` after restart (state read from SQL).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "B3 finding: an accepted Session survives restart on the old SQL path; enable after the runtime switch"]
async fn restart_ends_a_live_accepted_session() {
    let f = SessionFixture::start().await;
    let (call, _, _) = f.accepted("accept-restart-live").await;
    let f = f.restart().await;
    let mut owner = f.client(&f.owner).await;
    let view = session_view(&mut owner, &call.cid, &call.sid).await;
    assert!(
        view.as_ref().is_none_or(|v| v.state == "ended"),
        "an established Session is live state and must not outlive the server: {view:?}"
    );
    assert!(appearances(&mut owner, &call.cid, &call.sid)
        .await
        .iter()
        .all(|(_, state)| state != "present"));
    f.close().await;
}

/// Control-plane continuity: accepting a second Session (other room) must not
/// change an established Session. This is not a decoded-media measurement.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn accepting_another_session_leaves_an_established_session_unchanged() {
    let f = SessionFixture::start().await;
    let (first, _, first_outcome) = f.accepted("accept-iso-a").await;
    let mut owner = f.client(&f.owner).await;
    let before = session_view(&mut owner, &first.cid, &first.sid)
        .await
        .unwrap();
    assert_eq!(before, control(&first_outcome).session);
    let before_parties = appearances(&mut owner, &first.cid, &first.sid).await;
    let (second, _, second_outcome) = f.accepted("accept-iso-b").await;
    assert_eq!(control(&second_outcome).session.state, "accepted");
    assert_ne!(second.cid, first.cid);
    assert_eq!(
        session_view(&mut owner, &first.cid, &first.sid)
            .await
            .unwrap(),
        before
    );
    assert_eq!(
        appearances(&mut owner, &first.cid, &first.sid).await,
        before_parties
    );
    f.close().await;
}
