//! Session create (`session.invite`) behaviour through the public canonical SDK.
//!
//! Covered: success; permission refusal; credential revocation between a
//! completed create and its retry; lost result plus retry under the same
//! operation ID; server restart. Media continuity does not apply to create
//! (no media exists yet); see session_accept/session_end for isolation checks.
#![allow(clippy::unwrap_used)]
use crate::session_fixture::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn create_invites_member_and_both_parties_see_the_invited_session() {
    let f = SessionFixture::start().await;
    let call = f.invited("create-ok").await;
    let created = control(&call.invited);
    assert_eq!(created.operation_id, call.invite.operation_id);
    assert_eq!(created.session.id, call.sid);
    assert_eq!(created.session.conversation_id, call.cid);
    assert_eq!(created.session.state, "invited");
    assert_eq!(created.session.media, ["audio"]);
    assert_eq!(created.session.topology_revision, 0);
    assert_eq!(created.session.ended_reason, None);

    let mut owner = f.client(&f.owner).await;
    let mut peer = f.client(&f.peer).await;
    assert_eq!(
        session_view(&mut owner, &call.cid, &call.sid)
            .await
            .as_ref(),
        Some(&created.session)
    );
    assert_eq!(
        session_view(&mut peer, &call.cid, &call.sid).await.as_ref(),
        Some(&created.session)
    );
    let mut expected = vec![
        (call.owner_pid.clone(), "present".to_string()),
        (call.peer_pid.clone(), "invited".to_string()),
    ];
    expected.sort();
    assert_eq!(appearances(&mut peer, &call.cid, &call.sid).await, expected);

    let (state, result) =
        operation_state(&mut owner, &call.cid, &call.sid, &call.invite.operation_id)
            .await
            .unwrap();
    assert_eq!(state, "completed");
    assert_eq!(result, Some(serde_json::to_value(&call.invited).unwrap()));
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn create_is_refused_without_capability_or_membership_and_refusal_keeps_the_id_free() {
    let f = SessionFixture::start().await;
    let (cid, owner_pid, peer_pid) = f.room("create-refused-room").await;
    let sid = "create-refused-session";
    let mut invite = request(
        &cid,
        sid,
        "create-refused-invite",
        None,
        invite_action(vec![peer_pid.clone()]),
    );
    invite.by_participant = Some(owner_pid.clone());

    // The named capability is withheld from an otherwise valid member.
    let narrow = f.without(&f.owner, "session.invite");
    let mut narrow = f.client(&narrow).await;
    let refused = narrow.session_command(invite.clone()).await.unwrap_err();
    assert_eq!(code(&refused), "forbidden");

    // An identity with ordinary authority that is not a Conversation member.
    let outsider = f.outsider("create-outsider");
    let mut outsider = f.client(&outsider).await;
    let mut foreign = invite.clone();
    foreign.by_participant = None;
    let refused = outsider.session_command(foreign).await.unwrap_err();
    assert_eq!(code(&refused), "forbidden");

    // A member cannot act as another member's Participant.
    let mut spoofed = invite.clone();
    spoofed.operation_id = "create-refused-spoofed".into();
    let mut peer = f.client(&f.peer).await;
    let refused = peer.session_command(spoofed).await.unwrap_err();
    assert_eq!(code(&refused), "forbidden");

    // Nothing was created by any refusal.
    let mut owner = f.client(&f.owner).await;
    assert_eq!(session_view(&mut owner, &cid, sid).await, None);

    // Refusals leave the logical operation ID available for the authorized caller.
    let created = owner.session_command(invite.clone()).await.unwrap();
    assert_eq!(control(&created).session.state, "invited");
    assert_eq!(control(&created).operation_id, invite.operation_id);
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn create_retry_after_credential_revocation_is_refused_and_current_authority_replays() {
    let f = SessionFixture::start().await;
    let call = f.invited("create-revoked").await;
    let mut owner = f.client(&f.owner).await;
    // The completed result is lost to the caller, then the credential is revoked
    // before the caller retries.
    f.revoke(&f.owner);
    let refused = owner
        .session_command(call.invite.clone())
        .await
        .unwrap_err();
    assert_eq!(code(&refused), "unauthorized");
    // A revoked credential cannot start anything new either.
    let mut other = call.invite.clone();
    other.operation_id = "create-revoked-new".into();
    other.session_id = "create-revoked-other".into();
    let refused = owner.session_command(other).await.unwrap_err();
    assert_eq!(code(&refused), "unauthorized");

    // The same identity under a current credential receives the original outcome.
    let current = f.issue(&f.owner.identity_id, f.collaboration());
    let mut current = f.client(&current).await;
    assert_eq!(
        current.session_command(call.invite.clone()).await.unwrap(),
        call.invited
    );
    assert_eq!(
        session_view(&mut current, &call.cid, &call.sid)
            .await
            .as_ref(),
        Some(&control(&call.invited).session)
    );
    assert_eq!(
        session_view(&mut current, &call.cid, "create-revoked-other").await,
        None
    );
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn create_lost_result_retry_returns_the_original_outcome_exactly_once() {
    let f = SessionFixture::start().await;
    let call = f.invited("create-lost").await;
    // The first client's result is dropped with the client (lost response).
    // A new connection retries under the same operation ID.
    let mut retry = f.client(&f.owner).await;
    assert_eq!(
        retry.session_command(call.invite.clone()).await.unwrap(),
        call.invited
    );
    assert_eq!(
        retry.session_command(call.invite.clone()).await.unwrap(),
        call.invited
    );
    let view = session_view(&mut retry, &call.cid, &call.sid)
        .await
        .unwrap();
    assert_eq!(view, control(&call.invited).session);
    assert_eq!(appearances(&mut retry, &call.cid, &call.sid).await.len(), 2);

    // The same operation ID with a different intent is a conflict, not a new create.
    let mut changed = call.invite.clone();
    changed.action = Action::Invite {
        participants: vec![call.peer_pid.clone()],
        medium: "voice".into(),
        intent: "different-intent".into(),
        capabilities: serde_json::json!({"audio":[AUDIO]}),
    };
    let conflict = retry.session_command(changed).await.unwrap_err();
    assert_eq!(code(&conflict), "conflict");
    assert_eq!(
        session_view(&mut retry, &call.cid, &call.sid)
            .await
            .unwrap(),
        view
    );
    let (state, _) = operation_state(&mut retry, &call.cid, &call.sid, &call.invite.operation_id)
        .await
        .unwrap();
    assert_eq!(state, "completed");
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn create_receipt_survives_restart_and_clients_can_rejoin_with_a_new_session() {
    let f = SessionFixture::start().await;
    let call = f.invited("create-restart").await;
    let f = f.restart().await;
    // Clients reconnect to the restarted listener.
    let mut owner = f.client(&f.owner).await;
    assert_eq!(
        owner.session_command(call.invite.clone()).await.unwrap(),
        call.invited,
        "the durable create receipt must replay unchanged after restart"
    );
    // A new Session can be created and accepted after restart.
    let mut next = request(
        &call.cid,
        "create-restart-next",
        "create-restart-next-invite",
        None,
        invite_action(vec![call.peer_pid.clone()]),
    );
    next.by_participant = Some(call.owner_pid.clone());
    let created = owner.session_command(next).await.unwrap();
    assert_eq!(control(&created).session.state, "invited");
    let mut accept = request(
        &call.cid,
        "create-restart-next",
        "create-restart-next-accept",
        Some(0),
        accept_action(),
    );
    accept.by_participant = Some(call.peer_pid.clone());
    let mut peer = f.client(&f.peer).await;
    let accepted = peer.session_command(accept).await.unwrap();
    assert_eq!(control(&accepted).session.state, "accepted");
    f.close().await;
}

/// Design rule: live Session state is in memory only, so a restart ends it.
/// FINDING at f3caf222: an invited Session is still `invited` after restart.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "B3 finding: live Session state survives restart on the old SQL path; enable after the runtime switch"]
async fn restart_ends_a_live_invited_session() {
    let f = SessionFixture::start().await;
    let call = f.invited("create-restart-live").await;
    let f = f.restart().await;
    let mut owner = f.client(&f.owner).await;
    let view = session_view(&mut owner, &call.cid, &call.sid).await;
    assert!(
        view.as_ref().is_none_or(|v| v.state == "ended"),
        "a pending invitation is live state and must not outlive the server: {view:?}"
    );
    // The peer cannot accept a Session that no longer exists in the runtime.
    let mut peer = f.client(&f.peer).await;
    assert!(peer
        .session_command(call.accept_request("create-restart-live-accept"))
        .await
        .is_err());
    f.close().await;
}
