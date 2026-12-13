//! Membership revocation behaviour: removing a participant (canonical SDK)
//! and cancelling a pending invitation (application SDK).
//!
//! Covered: success; permission refusal; credential revocation before the
//! revoke; lost result plus retry; server restart; and removal of one member
//! from a three-party Session without disturbing the two who remain.
#![allow(clippy::unwrap_used)]
use crate::membership_fixture::*;
use crate::session_fixture::*;
use serde_json::json;

async fn peer_pid(f: &SessionFixture, cid: &str) -> String {
    let mut owner = f.app(&f.owner).await;
    participant_id(
        &snapshot(&mut owner, cid).await.unwrap(),
        &f.peer.identity_id,
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn removing_a_member_revokes_membership_and_access() {
    let f = SessionFixture::start().await;
    let cid = joined_room(&f, "revoke-ok").await;
    let pid = peer_pid(&f, &cid).await;
    let outcome = remove(&f, &f.owner, &cid, &pid, "revoke-ok-remove")
        .await
        .unwrap();
    let MembershipOutcome::Participant { participant, .. } = &outcome else {
        panic!("participant outcome expected")
    };
    assert!(!participant.active);
    assert_eq!(participant.participant_id, pid);
    assert_eq!(
        participant.removal_reason.as_deref(),
        Some("behaviour revoke")
    );
    let mut peer = f.app(&f.peer).await;
    assert_eq!(snapshot(&mut peer, &cid).await.unwrap_err(), "forbidden");
    let mut owner = f.app(&f.owner).await;
    assert!(!active(
        &snapshot(&mut owner, &cid).await.unwrap(),
        &f.peer.identity_id
    ));
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancelling_a_pending_invitation_revokes_it() {
    let f = SessionFixture::start().await;
    let cid = empty_room(&f, "revoke-invite").await;
    let (_, _, invitation) = invite(&f, &cid, &f.peer, "revoke-invite-invite").await;
    let mut owner = f.app(&f.owner).await;
    let revision = snapshot(&mut owner, &cid).await.unwrap().revision;
    let cancel = mreq(
        "revoke-invite-cancel",
        &cid,
        revision,
        json!({"action":"cancel_invitation","invitation_id":invitation}),
    );
    let outcome = change(&mut owner, &cancel).await.unwrap();
    assert!(outcome
        .receipt()
        .unwrap()
        .matches(&cancel.operation_id, &cid));
    let mut peer = f.app(&f.peer).await;
    assert!(invitations(&mut peer)
        .await
        .iter()
        .all(|i| i.invitation_id != invitation || i.state != "pending"));
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn revoke_is_refused_without_capability_or_membership() {
    let f = SessionFixture::start().await;
    let cid = joined_room(&f, "revoke-refused").await;
    let pid = peer_pid(&f, &cid).await;
    let mut owner = f.app(&f.owner).await;
    // The manager without the named capability.
    let narrow = f.without(&f.owner, "conversation.participant.remove");
    assert_eq!(
        remove(&f, &narrow, &cid, &pid, "revoke-refused-remove")
            .await
            .unwrap_err(),
        "forbidden"
    );
    // A non-member cannot cancel an invitation.
    let third = f.outsider("revoke-refused-third");
    let (_, _, invitation) = invite(&f, &cid, &third, "revoke-refused-invite").await;
    let revision = snapshot(&mut owner, &cid).await.unwrap().revision;
    let cancel = mreq(
        "revoke-refused-cancel",
        &cid,
        revision,
        json!({"action":"cancel_invitation","invitation_id":invitation}),
    );
    let outsider = f.outsider("revoke-refused-outsider");
    let mut outsider = f.app(&outsider).await;
    assert_eq!(
        change(&mut outsider, &cancel).await.unwrap_err(),
        "forbidden"
    );
    let seen = snapshot(&mut owner, &cid).await.unwrap();
    assert!(active(&seen, &f.peer.identity_id));
    assert!(active(&seen, &f.owner.identity_id));
    // The refused operation ID is still usable by the authorized manager.
    remove(&f, &f.owner, &cid, &pid, "revoke-refused-remove")
        .await
        .unwrap();
    assert!(!active(
        &snapshot(&mut owner, &cid).await.unwrap(),
        &f.peer.identity_id
    ));
    f.close().await;
}

// Removal rule decided by Jonathan (2026-12-13): anyone may leave; removing
// someone else needs the manager role; only an administrator can remove the
// owner (the Conversation creator). "manager" is the role name these tests
// use for that authority; adjust if the switch names it differently.

/// FINDING at f3caf222: a guest who joined by invitation can remove the owner.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "B3 finding: an invited guest can remove the owner; rule says only an administrator may"]
async fn a_guest_cannot_remove_the_owner() {
    let f = SessionFixture::start().await;
    let cid = joined_room(&f, "revoke-manager").await;
    let mut owner = f.app(&f.owner).await;
    let owner_pid = participant_id(
        &snapshot(&mut owner, &cid).await.unwrap(),
        &f.owner.identity_id,
    );
    assert_eq!(
        remove(&f, &f.peer, &cid, &owner_pid, "revoke-manager-peer")
            .await
            .unwrap_err(),
        "forbidden"
    );
    assert!(active(
        &snapshot(&mut owner, &cid).await.unwrap(),
        &f.owner.identity_id
    ));
    f.close().await;
}

/// FINDING at f3caf222: a guest can remove another guest.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "B3 finding: a guest can remove another guest; rule says removing others needs the manager role"]
async fn a_guest_cannot_remove_another_guest() {
    let f = SessionFixture::start().await;
    let cid = joined_room(&f, "revoke-guest").await;
    let third = f.outsider("revoke-guest-third");
    admit_as(&f, &cid, &third, "guest", "revoke-guest-third").await;
    let mut owner = f.app(&f.owner).await;
    let third_pid = participant_id(
        &snapshot(&mut owner, &cid).await.unwrap(),
        &third.identity_id,
    );
    assert_eq!(
        remove(&f, &f.peer, &cid, &third_pid, "revoke-guest-peer")
            .await
            .unwrap_err(),
        "forbidden"
    );
    assert!(active(
        &snapshot(&mut owner, &cid).await.unwrap(),
        &third.identity_id
    ));
    f.close().await;
}

/// FINDING at f3caf222: a manager can remove the owner.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "B3 finding: a manager can remove the owner; rule says only an administrator may"]
async fn a_manager_can_remove_a_guest_but_not_the_owner() {
    let f = SessionFixture::start().await;
    let cid = joined_room(&f, "revoke-mgr").await;
    let manager = f.outsider("revoke-mgr-manager");
    admit_as(&f, &cid, &manager, "manager", "revoke-mgr-manager").await;
    let mut owner = f.app(&f.owner).await;
    let seen = snapshot(&mut owner, &cid).await.unwrap();
    let (owner_pid, peer_pid) = (
        participant_id(&seen, &f.owner.identity_id),
        participant_id(&seen, &f.peer.identity_id),
    );
    assert_eq!(
        remove(&f, &manager, &cid, &owner_pid, "revoke-mgr-owner")
            .await
            .unwrap_err(),
        "forbidden",
        "only an administrator may remove the owner"
    );
    assert!(active(
        &snapshot(&mut owner, &cid).await.unwrap(),
        &f.owner.identity_id
    ));
    remove(&f, &manager, &cid, &peer_pid, "revoke-mgr-guest")
        .await
        .unwrap();
    assert!(!active(
        &snapshot(&mut owner, &cid).await.unwrap(),
        &f.peer.identity_id
    ));
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_administrator_can_remove_the_owner() {
    let f = SessionFixture::start().await;
    let cid = joined_room(&f, "revoke-admin").await;
    let mut peer = f.app(&f.peer).await;
    let owner_pid = participant_id(
        &snapshot(&mut peer, &cid).await.unwrap(),
        &f.owner.identity_id,
    );
    let revision = membership_revision(&f, &f.peer, &cid).await;
    remove_at(
        &f,
        &f.admin,
        &cid,
        &owner_pid,
        "revoke-admin-owner",
        revision,
    )
    .await
    .unwrap();
    assert!(!active(
        &snapshot(&mut peer, &cid).await.unwrap(),
        &f.owner.identity_id
    ));
    f.close().await;
}

/// "Anyone may leave" includes the owner.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_owner_may_leave() {
    let f = SessionFixture::start().await;
    let cid = joined_room(&f, "revoke-owner-leave").await;
    let revision = membership_revision(&f, &f.owner, &cid).await;
    let leave = mreq(
        "revoke-owner-leave-leave",
        &cid,
        revision,
        json!({"action":"leave"}),
    );
    let mut owner = f.app(&f.owner).await;
    change(&mut owner, &leave).await.unwrap();
    let mut peer = f.app(&f.peer).await;
    let seen = snapshot(&mut peer, &cid).await.unwrap();
    assert!(!active(&seen, &f.owner.identity_id));
    assert!(active(&seen, &f.peer.identity_id));
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn revoke_with_a_revoked_credential_is_refused_until_a_current_credential_retries() {
    let f = SessionFixture::start().await;
    let cid = joined_room(&f, "revoke-revoked").await;
    let pid = peer_pid(&f, &cid).await;
    let revision = membership_revision(&f, &f.owner, &cid).await;
    f.revoke(&f.owner);
    assert_eq!(
        remove_at(&f, &f.owner, &cid, &pid, "revoke-revoked-remove", revision)
            .await
            .unwrap_err(),
        "unauthorized"
    );
    let current = f.issue(&f.owner.identity_id, f.collaboration());
    let mut app = f.app(&current).await;
    assert!(active(
        &snapshot(&mut app, &cid).await.unwrap(),
        &f.peer.identity_id
    ));
    remove_at(&f, &current, &cid, &pid, "revoke-revoked-remove", revision)
        .await
        .unwrap();
    assert!(!active(
        &snapshot(&mut app, &cid).await.unwrap(),
        &f.peer.identity_id
    ));
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn revoke_lost_result_retry_returns_the_original_without_a_second_change() {
    let f = SessionFixture::start().await;
    let cid = joined_room(&f, "revoke-lost").await;
    let pid = peer_pid(&f, &cid).await;
    let original = membership_revision(&f, &f.owner, &cid).await;
    let outcome = remove_at(&f, &f.owner, &cid, &pid, "revoke-lost-remove", original)
        .await
        .unwrap();
    let mut owner = f.app(&f.owner).await;
    let revision = snapshot(&mut owner, &cid).await.unwrap().revision;
    // The lost result is retried with the original request on a new connection.
    for _ in 0..2 {
        assert_eq!(
            remove_at(&f, &f.owner, &cid, &pid, "revoke-lost-remove", original)
                .await
                .unwrap(),
            outcome
        );
    }
    assert_eq!(snapshot(&mut owner, &cid).await.unwrap().revision, revision);

    // Cancel-invitation retry as well.
    let third = f.outsider("revoke-lost-third");
    let (_, _, invitation) = invite(&f, &cid, &third, "revoke-lost-invite").await;
    let revision = snapshot(&mut owner, &cid).await.unwrap().revision;
    let cancel = mreq(
        "revoke-lost-cancel",
        &cid,
        revision,
        json!({"action":"cancel_invitation","invitation_id":invitation}),
    );
    let cancelled = change(&mut owner, &cancel).await.unwrap();
    let mut retry = f.app(&f.owner).await;
    assert_eq!(change(&mut retry, &cancel).await.unwrap(), cancelled);
    let mut changed = cancel.clone();
    changed.change = MembershipAction::Leave {};
    assert_eq!(change(&mut retry, &changed).await.unwrap_err(), "conflict");
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn removal_survives_restart_and_the_receipt_replays() {
    let f = SessionFixture::start().await;
    let cid = joined_room(&f, "revoke-restart").await;
    let pid = peer_pid(&f, &cid).await;
    let original = membership_revision(&f, &f.owner, &cid).await;
    let outcome = remove_at(&f, &f.owner, &cid, &pid, "revoke-restart-remove", original)
        .await
        .unwrap();
    let f = f.restart().await;
    assert_eq!(
        remove_at(&f, &f.owner, &cid, &pid, "revoke-restart-remove", original)
            .await
            .unwrap(),
        outcome
    );
    let mut owner = f.app(&f.owner).await;
    assert!(!active(
        &snapshot(&mut owner, &cid).await.unwrap(),
        &f.peer.identity_id
    ));
    let mut peer = f.app(&f.peer).await;
    assert_eq!(snapshot(&mut peer, &cid).await.unwrap_err(), "forbidden");
    f.close().await;
}

/// Control-plane continuity: removing one member of a three-party Session
/// must not disturb the two who remain. Not a decoded-media measurement.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn removing_one_member_leaves_the_remaining_session_established() {
    let f = SessionFixture::start().await;
    let third = f.outsider("revoke-iso-third");
    let (cid, pids) = f.room_of("revoke-iso-room", &[&f.peer, &third]).await;
    let (opid, ppid, tpid) = (
        pids[&f.owner.identity_id].clone(),
        pids[&f.peer.identity_id].clone(),
        pids[&third.identity_id].clone(),
    );
    let sid = "revoke-iso-session";
    let mut invite = request(
        &cid,
        sid,
        "revoke-iso-invite",
        None,
        invite_action(vec![ppid.clone(), tpid.clone()]),
    );
    invite.by_participant = Some(opid.clone());
    let mut owner = f.client(&f.owner).await;
    owner.session_command(invite).await.unwrap();
    for (index, (party, pid)) in [(&f.peer, &ppid), (&third, &tpid)].into_iter().enumerate() {
        let mut accept = request(
            &cid,
            sid,
            &format!("revoke-iso-accept-{index}"),
            Some(index as u64),
            accept_action(),
        );
        accept.by_participant = Some(pid.clone());
        let mut client = f.client(party).await;
        client.session_command(accept).await.unwrap();
    }
    let before = session_view(&mut owner, &cid, sid).await.unwrap();
    assert_eq!(before.state, "accepted");
    remove(&f, &f.owner, &cid, &tpid, "revoke-iso-remove")
        .await
        .unwrap();
    let after = session_view(&mut owner, &cid, sid).await.unwrap();
    assert_eq!(
        after.state, "accepted",
        "the remaining parties' Session must continue"
    );
    let parties = appearances(&mut owner, &cid, sid).await;
    for pid in [&opid, &ppid] {
        assert!(
            parties.iter().any(|(p, s)| p == pid && s == "present"),
            "{pid} must stay present: {parties:?}"
        );
    }
    assert!(parties.iter().all(|(p, s)| p != &tpid || s != "present"));
    f.close().await;
}
