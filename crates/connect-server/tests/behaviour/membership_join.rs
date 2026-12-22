//! Conversation join (through an invitation) behaviour via the application SDK.
//!
//! Covered: success; permission refusal; revocation mid-operation (invitation
//! cancelled before join, credential revoked before join); lost result plus
//! retry; server restart; and a join into a room with an established Session.
#![allow(clippy::unwrap_used)]
use crate::membership_fixture::*;
use crate::session_fixture::*;
use serde_json::json;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn join_makes_the_invitee_an_active_member() {
    let f = SessionFixture::start().await;
    let cid = empty_room(&f, "join-ok").await;
    let (_, _, invitation) = invite(&f, &cid, &f.peer, "join-ok-invite").await;
    let mut owner = f.app(&f.owner).await;
    let before = snapshot(&mut owner, &cid).await.unwrap().revision;
    let (request, outcome) = join(&f, &cid, &f.peer, &invitation, "join-ok-join").await;
    let MembershipOutcome::Participant {
        participant,
        revision,
        receipt,
    } = &outcome
    else {
        panic!("participant outcome expected")
    };
    assert!(participant.active);
    assert_eq!(participant.identity_id, f.peer.identity_id);
    assert_eq!(*revision, before + 1);
    assert!(receipt
        .as_ref()
        .unwrap()
        .matches(&request.operation_id, &cid));
    let mut peer = f.app(&f.peer).await;
    let seen = snapshot(&mut peer, &cid).await.unwrap();
    assert!(active(&seen, &f.peer.identity_id));
    assert!(active(&seen, &f.owner.identity_id));
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn join_is_refused_for_another_identity_or_missing_capability() {
    let f = SessionFixture::start().await;
    let cid = empty_room(&f, "join-refused").await;
    let (_, _, invitation) = invite(&f, &cid, &f.peer, "join-refused-invite").await;
    let mut owner = f.app(&f.owner).await;
    let revision = snapshot(&mut owner, &cid).await.unwrap().revision;
    let request = mreq(
        "join-refused-join",
        &cid,
        revision,
        json!({"action":"join","invitation_id":invitation}),
    );
    // Somebody else's invitation.
    assert_eq!(change(&mut owner, &request).await.unwrap_err(), "forbidden");
    let outsider = f.outsider("join-outsider");
    let mut outsider = f.app(&outsider).await;
    assert_eq!(
        change(&mut outsider, &request).await.unwrap_err(),
        "forbidden"
    );
    // The invitee without the named capability.
    let narrow = f.without(&f.peer, "conversation.participant.add");
    let mut narrow = f.app(&narrow).await;
    assert_eq!(
        change(&mut narrow, &request).await.unwrap_err(),
        "forbidden"
    );
    assert!(!active(
        &snapshot(&mut owner, &cid).await.unwrap(),
        &f.peer.identity_id
    ));
    let mut peer = f.app(&f.peer).await;
    change(&mut peer, &request).await.unwrap();
    assert!(active(
        &snapshot(&mut owner, &cid).await.unwrap(),
        &f.peer.identity_id
    ));
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn join_is_refused_after_the_invitation_is_revoked() {
    let f = SessionFixture::start().await;
    let cid = empty_room(&f, "join-cancelled").await;
    let (_, _, invitation) = invite(&f, &cid, &f.peer, "join-cancelled-invite").await;
    let mut owner = f.app(&f.owner).await;
    let revision = snapshot(&mut owner, &cid).await.unwrap().revision;
    let cancel = mreq(
        "join-cancelled-cancel",
        &cid,
        revision,
        json!({"action":"cancel_invitation","invitation_id":invitation}),
    );
    change(&mut owner, &cancel).await.unwrap();
    let revision = snapshot(&mut owner, &cid).await.unwrap().revision;
    let request = mreq(
        "join-cancelled-join",
        &cid,
        revision,
        json!({"action":"join","invitation_id":invitation}),
    );
    let mut peer = f.app(&f.peer).await;
    assert!(change(&mut peer, &request).await.is_err());
    assert!(!active(
        &snapshot(&mut owner, &cid).await.unwrap(),
        &f.peer.identity_id
    ));
    assert_eq!(snapshot(&mut peer, &cid).await.unwrap_err(), "forbidden");
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn join_with_a_revoked_credential_is_refused_until_a_current_credential_retries() {
    let f = SessionFixture::start().await;
    let cid = empty_room(&f, "join-revoked").await;
    let (_, _, invitation) = invite(&f, &cid, &f.peer, "join-revoked-invite").await;
    let mut owner = f.app(&f.owner).await;
    let revision = snapshot(&mut owner, &cid).await.unwrap().revision;
    let request = mreq(
        "join-revoked-join",
        &cid,
        revision,
        json!({"action":"join","invitation_id":invitation}),
    );
    let mut peer = f.app(&f.peer).await;
    f.revoke(&f.peer);
    assert_eq!(
        change(&mut peer, &request).await.unwrap_err(),
        "unauthorized"
    );
    assert!(!active(
        &snapshot(&mut owner, &cid).await.unwrap(),
        &f.peer.identity_id
    ));
    let current = f.issue(&f.peer.identity_id, f.collaboration());
    let mut current = f.app(&current).await;
    change(&mut current, &request).await.unwrap();
    assert!(active(
        &snapshot(&mut owner, &cid).await.unwrap(),
        &f.peer.identity_id
    ));
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn join_lost_result_retry_returns_the_original_without_a_second_change() {
    let f = SessionFixture::start().await;
    let cid = empty_room(&f, "join-lost").await;
    let (_, _, invitation) = invite(&f, &cid, &f.peer, "join-lost-invite").await;
    let (request, outcome) = join(&f, &cid, &f.peer, &invitation, "join-lost-join").await;
    let mut owner = f.app(&f.owner).await;
    let revision = snapshot(&mut owner, &cid).await.unwrap().revision;
    let mut retry = f.app(&f.peer).await;
    assert_eq!(change(&mut retry, &request).await.unwrap(), outcome);
    assert_eq!(change(&mut retry, &request).await.unwrap(), outcome);
    assert_eq!(snapshot(&mut owner, &cid).await.unwrap().revision, revision);
    let mut changed = request.clone();
    changed.change = MembershipAction::Leave {};
    assert_eq!(change(&mut retry, &changed).await.unwrap_err(), "conflict");
    assert!(active(
        &snapshot(&mut owner, &cid).await.unwrap(),
        &f.peer.identity_id
    ));
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn membership_from_join_survives_restart_and_the_receipt_replays() {
    let f = SessionFixture::start().await;
    let cid = empty_room(&f, "join-restart").await;
    let (_, _, invitation) = invite(&f, &cid, &f.peer, "join-restart-invite").await;
    let (request, outcome) = join(&f, &cid, &f.peer, &invitation, "join-restart-join").await;
    let f = f.restart().await;
    let mut peer = f.app(&f.peer).await;
    assert_eq!(change(&mut peer, &request).await.unwrap(), outcome);
    assert!(active(
        &snapshot(&mut peer, &cid).await.unwrap(),
        &f.peer.identity_id
    ));
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_third_member_joining_leaves_an_established_session_unchanged() {
    let f = SessionFixture::start().await;
    let (call, _, accepted) = f.accepted("join-iso").await;
    let mut owner = f.client(&f.owner).await;
    let parties = appearances(&mut owner, &call.cid, &call.sid).await;
    let third = f.outsider("join-iso-third");
    let (_, _, invitation) = invite(&f, &call.cid, &third, "join-iso-member-invite").await;
    join(&f, &call.cid, &third, &invitation, "join-iso-join").await;
    assert_eq!(
        session_view(&mut owner, &call.cid, &call.sid)
            .await
            .unwrap(),
        control(&accepted).session
    );
    assert_eq!(appearances(&mut owner, &call.cid, &call.sid).await, parties);
    f.close().await;
}

/// Integrator rule: a join that races a revocation of the invitation is
/// refused or revoked, never left in place alongside a completed revocation.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_join_racing_invitation_revocation_never_leaves_both_completed() {
    let f = SessionFixture::start().await;
    for round in 0..4 {
        let cid = empty_room(&f, &format!("join-race-{round}")).await;
        let (_, _, invitation) =
            invite(&f, &cid, &f.peer, &format!("join-race-{round}-invite")).await;
        let mut owner = f.app(&f.owner).await;
        let revision = snapshot(&mut owner, &cid).await.unwrap().revision;
        let joining = mreq(
            &format!("join-race-{round}-join"),
            &cid,
            revision,
            json!({"action":"join","invitation_id":invitation}),
        );
        let cancelling = mreq(
            &format!("join-race-{round}-cancel"),
            &cid,
            revision,
            json!({"action":"cancel_invitation","invitation_id":invitation}),
        );
        let mut peer = f.app(&f.peer).await;
        let (joined, cancelled) =
            tokio::join!(change(&mut peer, &joining), change(&mut owner, &cancelling));
        assert!(
            !(joined.is_ok() && cancelled.is_ok()),
            "round {round}: join and revocation both completed"
        );
        let member = active(
            &snapshot(&mut owner, &cid).await.unwrap(),
            &f.peer.identity_id,
        );
        assert_eq!(
            member,
            joined.is_ok(),
            "round {round}: membership must match the winner"
        );
    }
    f.close().await;
}
