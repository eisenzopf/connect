//! Conversation invite behaviour through the public application SDK.
//!
//! Covered: success; permission refusal; credential revocation between a
//! completed invite and its retry; lost result plus retry; server restart.
//! Media continuity: inviting someone into a room with an established Session
//! must leave that Session unchanged (control-plane check only).
#![allow(clippy::unwrap_used)]
use crate::membership_fixture::*;
use crate::session_fixture::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn invite_creates_a_pending_invitation_the_invitee_can_see_but_not_membership() {
    let f = SessionFixture::start().await;
    let cid = empty_room(&f, "invite-ok").await;
    let mut owner = f.app(&f.owner).await;
    let before = snapshot(&mut owner, &cid).await.unwrap();
    let (request, outcome, invitation_id) = invite(&f, &cid, &f.peer, "invite-ok-invite").await;
    assert!(outcome
        .receipt()
        .unwrap()
        .matches(&request.operation_id, &cid));
    let after = snapshot(&mut owner, &cid).await.unwrap();
    assert_eq!(after.revision, before.revision + 1);
    assert!(
        !active(&after, &f.peer.identity_id),
        "an invitation is not membership"
    );
    let mut peer = f.app(&f.peer).await;
    let seen = invitations(&mut peer).await;
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].invitation_id, invitation_id);
    assert_eq!(seen[0].conversation_id, cid);
    assert_eq!(seen[0].state, "pending");
    assert_eq!(snapshot(&mut peer, &cid).await.unwrap_err(), "forbidden");
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn invite_is_refused_without_capability_or_membership_and_keeps_the_id_free() {
    let f = SessionFixture::start().await;
    let cid = empty_room(&f, "invite-refused").await;
    let mut owner = f.app(&f.owner).await;
    let revision = snapshot(&mut owner, &cid).await.unwrap().revision;
    let request = mreq(
        "invite-refused-invite",
        &cid,
        revision,
        invite_change(&f.peer.identity_id),
    );
    let narrow = f.without(&f.owner, "conversation.participant.add");
    let mut narrow = f.app(&narrow).await;
    assert_eq!(
        change(&mut narrow, &request).await.unwrap_err(),
        "forbidden"
    );
    let outsider = f.outsider("invite-outsider");
    let mut outsider_app = f.app(&outsider).await;
    assert_eq!(
        change(&mut outsider_app, &request).await.unwrap_err(),
        "forbidden"
    );
    let mut peer = f.app(&f.peer).await;
    assert!(invitations(&mut peer).await.is_empty());
    assert_eq!(snapshot(&mut owner, &cid).await.unwrap().revision, revision);
    let outcome = change(&mut owner, &request).await.unwrap();
    assert!(outcome
        .receipt()
        .unwrap()
        .matches(&request.operation_id, &cid));
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn invite_retry_after_credential_revocation_is_refused_and_current_authority_replays() {
    let f = SessionFixture::start().await;
    let cid = empty_room(&f, "invite-revoked").await;
    let (request, outcome, _) = invite(&f, &cid, &f.peer, "invite-revoked-invite").await;
    let mut owner = f.app(&f.owner).await;
    f.revoke(&f.owner);
    assert_eq!(
        change(&mut owner, &request).await.unwrap_err(),
        "unauthorized"
    );
    let current = f.issue(&f.owner.identity_id, f.collaboration());
    let mut current = f.app(&current).await;
    assert_eq!(change(&mut current, &request).await.unwrap(), outcome);
    let mut peer = f.app(&f.peer).await;
    assert_eq!(invitations(&mut peer).await.len(), 1);
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn invite_lost_result_retry_returns_the_original_and_creates_one_invitation() {
    let f = SessionFixture::start().await;
    let cid = empty_room(&f, "invite-lost").await;
    let (request, outcome, _) = invite(&f, &cid, &f.peer, "invite-lost-invite").await;
    let mut owner = f.app(&f.owner).await;
    let revision = snapshot(&mut owner, &cid).await.unwrap().revision;
    // Lost response: a new client retries the same logical operation.
    let mut retry = f.app(&f.owner).await;
    assert_eq!(change(&mut retry, &request).await.unwrap(), outcome);
    assert_eq!(change(&mut retry, &request).await.unwrap(), outcome);
    assert_eq!(snapshot(&mut owner, &cid).await.unwrap().revision, revision);
    let mut peer = f.app(&f.peer).await;
    assert_eq!(invitations(&mut peer).await.len(), 1);
    let other = f.outsider("invite-lost-other");
    let changed = mreq(
        &request.operation_id,
        &cid,
        request.expected_revision,
        invite_change(&other.identity_id),
    );
    assert_eq!(change(&mut retry, &changed).await.unwrap_err(), "conflict");
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn invitation_survives_restart_and_the_invitee_can_join_after_rejoining() {
    let f = SessionFixture::start().await;
    let cid = empty_room(&f, "invite-restart").await;
    let (request, outcome, invitation_id) =
        invite(&f, &cid, &f.peer, "invite-restart-invite").await;
    let f = f.restart().await;
    let mut owner = f.app(&f.owner).await;
    assert_eq!(change(&mut owner, &request).await.unwrap(), outcome);
    let mut peer = f.app(&f.peer).await;
    let seen = invitations(&mut peer).await;
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].state, "pending");
    join(&f, &cid, &f.peer, &invitation_id, "invite-restart-join").await;
    assert!(active(
        &snapshot(&mut owner, &cid).await.unwrap(),
        &f.peer.identity_id
    ));
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn inviting_a_third_identity_leaves_an_established_session_unchanged() {
    let f = SessionFixture::start().await;
    let (call, _, accepted) = f.accepted("invite-iso").await;
    let mut owner = f.client(&f.owner).await;
    let parties = appearances(&mut owner, &call.cid, &call.sid).await;
    let third = f.outsider("invite-iso-third");
    invite(&f, &call.cid, &third, "invite-iso-member-invite").await;
    assert_eq!(
        session_view(&mut owner, &call.cid, &call.sid)
            .await
            .unwrap(),
        control(&accepted).session
    );
    assert_eq!(appearances(&mut owner, &call.cid, &call.sid).await, parties);
    f.close().await;
}
