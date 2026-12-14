//! Session end (`session.end`) behaviour through the public canonical SDK.
//!
//! Covered: success; permission refusal; revocation (credential, membership)
//! during an established Session; lost result plus retry, including a replayed
//! create that must not resurrect the Session; server restart; and
//! control-plane isolation of another established Session.
#![allow(clippy::unwrap_used)]
use crate::session_fixture::*;

async fn end_once(f: &SessionFixture, call: &Call, id: &str) -> (Request, Outcome) {
    let mut owner = f.client(&f.owner).await;
    let end = call.end_request(id, 1);
    let ended = owner.session_command(end.clone()).await.unwrap();
    (end, ended)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn end_terminates_the_session_for_both_parties_and_keeps_the_conversation() {
    let f = SessionFixture::start().await;
    let (call, _, _) = f.accepted("end-ok").await;
    let (end, outcome) = end_once(&f, &call, "end-ok-end").await;
    let ended = control(&outcome);
    assert_eq!(ended.operation_id, end.operation_id);
    assert_eq!(ended.session.state, "ended");
    assert_eq!(ended.session.ended_reason.as_deref(), Some("behaviour end"));
    let mut peer = f.client(&f.peer).await;
    assert_eq!(
        session_view(&mut peer, &call.cid, &call.sid).await.as_ref(),
        Some(&ended.session)
    );
    // The Conversation outlives its Session: a new Session can start in it.
    let mut owner = f.client(&f.owner).await;
    let mut next = request(
        &call.cid,
        "end-ok-next",
        "end-ok-next-invite",
        None,
        invite_action(vec![call.peer_pid.clone()]),
    );
    next.by_participant = Some(call.owner_pid.clone());
    assert_eq!(
        control(&owner.session_command(next).await.unwrap())
            .session
            .state,
        "invited"
    );
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn end_is_refused_without_capability_or_membership() {
    let f = SessionFixture::start().await;
    let (call, _, accepted) = f.accepted("end-refused").await;
    let end = call.end_request("end-refused-end", 1);
    let narrow = f.without(&f.owner, "session.end");
    let mut narrow = f.client(&narrow).await;
    assert_eq!(
        code(&narrow.session_command(end.clone()).await.unwrap_err()),
        "forbidden"
    );
    let outsider = f.outsider("end-outsider");
    let mut outsider = f.client(&outsider).await;
    assert_eq!(
        code(&outsider.session_command(end.clone()).await.unwrap_err()),
        "forbidden"
    );
    let mut owner = f.client(&f.owner).await;
    assert_eq!(
        session_view(&mut owner, &call.cid, &call.sid)
            .await
            .unwrap(),
        control(&accepted).session,
        "refused ends must leave the established Session untouched"
    );
    let ended = owner.session_command(end).await.unwrap();
    assert_eq!(control(&ended).session.state, "ended");
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn end_with_a_revoked_credential_is_refused_and_leaves_the_session_established() {
    let f = SessionFixture::start().await;
    let (call, _, accepted) = f.accepted("end-revoked").await;
    let mut owner = f.client(&f.owner).await;
    f.revoke(&f.owner);
    let end = call.end_request("end-revoked-end", 1);
    assert_eq!(
        code(&owner.session_command(end.clone()).await.unwrap_err()),
        "unauthorized"
    );
    let mut peer = f.client(&f.peer).await;
    assert_eq!(
        session_view(&mut peer, &call.cid, &call.sid).await.unwrap(),
        control(&accepted).session
    );
    let current = f.issue(&f.owner.identity_id, f.collaboration());
    let mut current = f.client(&current).await;
    let ended = current.session_command(end).await.unwrap();
    assert_eq!(control(&ended).session.state, "ended");
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_member_removed_mid_session_can_no_longer_end_it() {
    let f = SessionFixture::start().await;
    let (call, _, _) = f.accepted("end-removed").await;
    let mut owner = f.client(&f.owner).await;
    remove(
        &f,
        &f.owner,
        &call.cid,
        &call.peer_pid,
        "end-removed-remove",
    )
    .await
    .unwrap();
    let mut peer = f.client(&f.peer).await;
    let current = session_view(&mut owner, &call.cid, &call.sid)
        .await
        .unwrap()
        .topology_revision;
    assert_eq!(
        code(
            &peer
                .session_command(call.end_request("end-removed-end", current))
                .await
                .unwrap_err()
        ),
        "forbidden"
    );
    assert!(
        appearances(&mut owner, &call.cid, &call.sid)
            .await
            .iter()
            .all(|(pid, state)| pid != &call.peer_pid || state != "present"),
        "a removed member must not stay present in the Session"
    );
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn end_lost_result_retry_returns_the_original_and_replayed_create_cannot_resurrect() {
    let f = SessionFixture::start().await;
    let (call, accept, accepted) = f.accepted("end-lost").await;
    let (end, ended) = end_once(&f, &call, "end-lost-end").await;
    let mut retry = f.client(&f.owner).await;
    assert_eq!(retry.session_command(end.clone()).await.unwrap(), ended);
    assert_eq!(retry.session_command(end.clone()).await.unwrap(), ended);
    // Replaying earlier lifecycle operations returns their original receipts
    // and does not bring the Session back.
    assert_eq!(
        retry.session_command(call.invite.clone()).await.unwrap(),
        call.invited
    );
    let mut peer = f.client(&f.peer).await;
    assert_eq!(peer.session_command(accept).await.unwrap(), accepted);
    assert_eq!(
        session_view(&mut retry, &call.cid, &call.sid)
            .await
            .unwrap(),
        control(&ended).session
    );
    let mut changed = end.clone();
    changed.action = Action::End {
        reason_code: 1000,
        reason: "a different reason".into(),
    };
    assert_eq!(
        code(&retry.session_command(changed).await.unwrap_err()),
        "conflict"
    );
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ended_session_and_its_receipt_survive_restart() {
    let f = SessionFixture::start().await;
    let (call, _, _) = f.accepted("end-restart").await;
    let (end, ended) = end_once(&f, &call, "end-restart-end").await;
    let f = f.restart().await;
    let mut owner = f.client(&f.owner).await;
    assert_eq!(owner.session_command(end).await.unwrap(), ended);
    let view = session_view(&mut owner, &call.cid, &call.sid).await;
    assert!(
        view.as_ref().is_none_or(|v| v.state == "ended"),
        "an ended Session must stay ended after restart: {view:?}"
    );
    f.close().await;
}

/// Control-plane continuity: ending one Session must not change another
/// established Session. Not a decoded-media measurement.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ending_one_session_leaves_another_established_session_unchanged() {
    let f = SessionFixture::start().await;
    let (keep, _, kept) = f.accepted("end-iso-keep").await;
    let (gone, _, _) = f.accepted("end-iso-gone").await;
    let mut owner = f.client(&f.owner).await;
    let parties = appearances(&mut owner, &keep.cid, &keep.sid).await;
    end_once(&f, &gone, "end-iso-gone-end").await;
    assert_eq!(
        session_view(&mut owner, &keep.cid, &keep.sid)
            .await
            .unwrap(),
        control(&kept).session
    );
    assert_eq!(appearances(&mut owner, &keep.cid, &keep.sid).await, parties);
    let ended = owner
        .session_command(keep.end_request("end-iso-keep-end", 1))
        .await
        .unwrap();
    assert_eq!(control(&ended).session.state, "ended");
    f.close().await;
}
