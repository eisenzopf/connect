//! Conversation leave behaviour through the public application SDK.
//!
//! Covered: success; permission refusal; credential revocation before leave;
//! lost result plus retry; server restart; a member leaving an established
//! Session's Conversation, and a third member leaving without disturbing it.
#![allow(clippy::unwrap_used)]
use crate::membership_fixture::*;
use crate::session_fixture::*;
use serde_json::json;

async fn leave_request(f: &SessionFixture, cid: &str, id: &str) -> MembershipRequest {
    let mut owner = f.app(&f.owner).await;
    let revision = snapshot(&mut owner, cid).await.unwrap().revision;
    mreq(id, cid, revision, json!({"action":"leave"}))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn leave_ends_membership_and_access() {
    let f = SessionFixture::start().await;
    let cid = joined_room(&f, "leave-ok").await;
    let request = leave_request(&f, &cid, "leave-ok-leave").await;
    let mut peer = f.app(&f.peer).await;
    let outcome = change(&mut peer, &request).await.unwrap();
    let MembershipOutcome::Participant { participant, .. } = &outcome else {
        panic!("participant outcome expected")
    };
    assert!(!participant.active);
    assert_eq!(snapshot(&mut peer, &cid).await.unwrap_err(), "forbidden");
    let mut owner = f.app(&f.owner).await;
    let seen = snapshot(&mut owner, &cid).await.unwrap();
    assert!(!active(&seen, &f.peer.identity_id));
    assert!(active(&seen, &f.owner.identity_id));
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn leave_is_refused_without_capability_or_membership() {
    let f = SessionFixture::start().await;
    let cid = joined_room(&f, "leave-refused").await;
    let request = leave_request(&f, &cid, "leave-refused-leave").await;
    let narrow = f.without(&f.peer, "conversation.participant.remove");
    let mut narrow = f.app(&narrow).await;
    assert_eq!(
        change(&mut narrow, &request).await.unwrap_err(),
        "forbidden"
    );
    let outsider = f.outsider("leave-outsider");
    let mut outsider = f.app(&outsider).await;
    assert_eq!(
        change(&mut outsider, &request).await.unwrap_err(),
        "forbidden"
    );
    let mut owner = f.app(&f.owner).await;
    assert!(active(
        &snapshot(&mut owner, &cid).await.unwrap(),
        &f.peer.identity_id
    ));
    let mut peer = f.app(&f.peer).await;
    change(&mut peer, &request).await.unwrap();
    assert!(!active(
        &snapshot(&mut owner, &cid).await.unwrap(),
        &f.peer.identity_id
    ));
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn leave_with_a_revoked_credential_is_refused_until_a_current_credential_retries() {
    let f = SessionFixture::start().await;
    let cid = joined_room(&f, "leave-revoked").await;
    let request = leave_request(&f, &cid, "leave-revoked-leave").await;
    let mut peer = f.app(&f.peer).await;
    f.revoke(&f.peer);
    assert_eq!(
        change(&mut peer, &request).await.unwrap_err(),
        "unauthorized"
    );
    let mut owner = f.app(&f.owner).await;
    assert!(active(
        &snapshot(&mut owner, &cid).await.unwrap(),
        &f.peer.identity_id
    ));
    let current = f.issue(&f.peer.identity_id, f.collaboration());
    let mut current = f.app(&current).await;
    change(&mut current, &request).await.unwrap();
    assert!(!active(
        &snapshot(&mut owner, &cid).await.unwrap(),
        &f.peer.identity_id
    ));
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn leave_lost_result_retry_returns_the_original_without_a_second_change() {
    let f = SessionFixture::start().await;
    let cid = joined_room(&f, "leave-lost").await;
    let request = leave_request(&f, &cid, "leave-lost-leave").await;
    let mut peer = f.app(&f.peer).await;
    let outcome = change(&mut peer, &request).await.unwrap();
    let mut owner = f.app(&f.owner).await;
    let revision = snapshot(&mut owner, &cid).await.unwrap().revision;
    // The left member can still learn the result of its own logical leave.
    let mut retry = f.app(&f.peer).await;
    assert_eq!(change(&mut retry, &request).await.unwrap(), outcome);
    assert_eq!(change(&mut retry, &request).await.unwrap(), outcome);
    assert_eq!(snapshot(&mut owner, &cid).await.unwrap().revision, revision);
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn leave_survives_restart_and_the_receipt_replays() {
    let f = SessionFixture::start().await;
    let cid = joined_room(&f, "leave-restart").await;
    let request = leave_request(&f, &cid, "leave-restart-leave").await;
    let mut peer = f.app(&f.peer).await;
    let outcome = change(&mut peer, &request).await.unwrap();
    let f = f.restart().await;
    let mut peer = f.app(&f.peer).await;
    assert_eq!(change(&mut peer, &request).await.unwrap(), outcome);
    let mut owner = f.app(&f.owner).await;
    assert!(!active(
        &snapshot(&mut owner, &cid).await.unwrap(),
        &f.peer.identity_id
    ));
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_member_who_leaves_is_no_longer_present_in_the_session_and_cannot_control_it() {
    let f = SessionFixture::start().await;
    let (call, _, _) = f.accepted("leave-session").await;
    let request = leave_request(&f, &call.cid, "leave-session-leave").await;
    let mut peer_app = f.app(&f.peer).await;
    change(&mut peer_app, &request).await.unwrap();
    let mut owner = f.client(&f.owner).await;
    assert!(appearances(&mut owner, &call.cid, &call.sid)
        .await
        .iter()
        .all(|(pid, state)| pid != &call.peer_pid || state != "present"));
    let revision = session_view(&mut owner, &call.cid, &call.sid)
        .await
        .unwrap()
        .topology_revision;
    let mut peer = f.client(&f.peer).await;
    assert_eq!(
        code(
            &peer
                .session_command(call.end_request("leave-session-end", revision))
                .await
                .unwrap_err()
        ),
        "forbidden"
    );
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_third_member_leaving_leaves_an_established_session_unchanged() {
    let f = SessionFixture::start().await;
    let (call, _, accepted) = f.accepted("leave-iso").await;
    let third = f.outsider("leave-iso-third");
    let (_, _, invitation) = invite(&f, &call.cid, &third, "leave-iso-member-invite").await;
    join(&f, &call.cid, &third, &invitation, "leave-iso-join").await;
    let mut owner = f.client(&f.owner).await;
    let parties = appearances(&mut owner, &call.cid, &call.sid).await;
    let request = leave_request(&f, &call.cid, "leave-iso-leave").await;
    let mut third = f.app(&third).await;
    change(&mut third, &request).await.unwrap();
    assert_eq!(
        session_view(&mut owner, &call.cid, &call.sid)
            .await
            .unwrap(),
        control(&accepted).session
    );
    assert_eq!(appearances(&mut owner, &call.cid, &call.sid).await, parties);
    f.close().await;
}

/// Integrator rule: leaving closes a membership epoch; rejoining opens the next.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rejoining_after_leave_opens_the_next_membership_epoch() {
    let f = SessionFixture::start().await;
    let cid = joined_room(&f, "leave-epoch").await;
    let mut owner = f.app(&f.owner).await;
    let first = snapshot(&mut owner, &cid).await.unwrap();
    let first = first
        .participants
        .iter()
        .find(|p| p.identity_id == f.peer.identity_id)
        .unwrap()
        .clone();
    let request = leave_request(&f, &cid, "leave-epoch-leave").await;
    let mut peer = f.app(&f.peer).await;
    change(&mut peer, &request).await.unwrap();
    let (_, _, invitation) = invite(&f, &cid, &f.peer, "leave-epoch-reinvite").await;
    let (_, outcome) = join(&f, &cid, &f.peer, &invitation, "leave-epoch-rejoin").await;
    let MembershipOutcome::Participant { participant, .. } = outcome else {
        panic!("participant outcome expected")
    };
    assert!(participant.active);
    assert_eq!(participant.participant_id, first.participant_id);
    assert_eq!(participant.membership_epoch, first.membership_epoch + 1);
    f.close().await;
}
