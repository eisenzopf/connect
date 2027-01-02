//! Invitations, joining, leaving and shared history of `sdk::Conversation`
//! against the real server.
use super::*;
use connect_client::sdk::{IdentityKind, InviteMember, MembershipInvitations, ShareHistory};
use connect_protocol::membership::{ContentKind, ContentRef, MembershipOutcome};

fn invitation(outcome: MembershipOutcome) -> connect_protocol::membership::InvitationView {
    match outcome {
        MembershipOutcome::Invitation { invitation, .. } => invitation,
        other => panic!("expected an invitation, got {other:?}"),
    }
}
async fn revision(room: &sdk::Conversation) -> sdk::ConversationRevision {
    room.refresh(wait()).await.unwrap().revision
}
fn asked(who: &sdk::IdentityId, until: i64) -> InviteMember {
    InviteMember {
        identity_id: who.clone(),
        kind: IdentityKind::Human,
        role: "member".into(),
        expires_at: until,
    }
}
fn mine(limit: u32) -> MembershipInvitations {
    MembershipInvitations { after: None, limit }
}

pub async fn run(f: &Fixture) {
    let reviews = f.trusted().await;
    let agent = f.client("agent").await;
    let operator = f.client("operator").await;
    let room = f.room(&reviews, "membership-room").await;
    let shared = agent.conversation_by_id(room.id().clone());
    let theirs = operator.conversation_by_id(room.id().clone());
    let guest = f.identity("operator");
    let until = now() + 600;
    let message = say(&room, "membership-message", "before the guest").await;

    // membership.snapshot
    let members = room.membership_snapshot(wait()).await.unwrap();
    assert_eq!(members.conversation_id, room.id().as_str());
    assert_eq!(members.participants.len(), 2);
    assert_eq!(members.revision, revision(&room).await.get());
    refused(theirs.membership_snapshot(wait()).await, FORBIDDEN_READ);
    refused(
        nowhere(&reviews).membership_snapshot(wait()).await,
        FORBIDDEN_READ,
    );

    // membership.invite
    let at = revision(&room).await;
    let first = invitation(
        room.invite_member(asked(&guest, until), at, change("invite-1"))
            .await
            .unwrap(),
    );
    assert_eq!(
        (
            first.identity_id.as_str(),
            first.state.as_str(),
            first.expires_at
        ),
        (guest.as_str(), "pending", until)
    );
    assert_eq!(first.conversation_id, room.id().as_str());
    assert_eq!(
        invitation(
            room.invite_member(asked(&guest, until), at, change("invite-1"))
                .await
                .unwrap()
        ),
        first
    );
    refused(
        room.invite_member(asked(&guest, until + 1), at, change("invite-1"))
            .await,
        CONFLICT,
    );
    // A plain member may not invite.
    refused(
        shared
            .invite_member(asked(&guest, until), at, change("invite-member"))
            .await,
        FORBIDDEN,
    );
    refused(
        room.invite_member(
            asked(&guest, 0),
            revision(&room).await,
            change("invite-wrong"),
        )
        .await,
        INVALID,
    );

    // membership.invitations: the invited person's own list
    let list = operator
        .membership_invitations(mine(10), wait())
        .await
        .unwrap();
    assert_eq!(list.invitations, vec![first.clone()]);
    assert!(list.next.is_none());
    assert!(agent
        .membership_invitations(mine(10), wait())
        .await
        .unwrap()
        .invitations
        .is_empty());
    refused(
        operator.membership_invitations(mine(0), wait()).await,
        INVALID_READ,
    );
    // The function sets no bound of its own: the server's is 100.
    assert_eq!(
        operator
            .membership_invitations(mine(100), wait())
            .await
            .unwrap()
            .invitations
            .len(),
        1
    );
    refused(
        operator.membership_invitations(mine(101), wait()).await,
        INVALID_READ,
    );

    // membership.decline
    refused(
        shared
            .decline_invitation(
                &first.invitation_id,
                revision(&room).await,
                change("decline-other"),
            )
            .await,
        FORBIDDEN,
    );
    refused(
        theirs
            .decline_invitation(
                "inv_nobody_sent",
                revision(&room).await,
                change("decline-wrong"),
            )
            .await,
        FORBIDDEN,
    );
    let at = revision(&room).await;
    let declined = theirs
        .decline_invitation(&first.invitation_id, at, change("decline"))
        .await
        .unwrap();
    assert_eq!(invitation(declined.clone()).state, "declined");
    assert_eq!(
        theirs
            .decline_invitation(&first.invitation_id, at, change("decline"))
            .await
            .unwrap(),
        declined
    );
    refused(
        theirs
            .decline_invitation(
                &first.invitation_id,
                (at.get() + 1).try_into().unwrap(),
                change("decline"),
            )
            .await,
        CONFLICT,
    );

    // membership.invitation.cancel
    let second = invitation(
        room.invite_member(
            asked(&guest, until),
            revision(&room).await,
            change("invite-2"),
        )
        .await
        .unwrap(),
    );
    refused(
        shared
            .cancel_member_invitation(
                &second.invitation_id,
                revision(&room).await,
                change("cancel-other"),
            )
            .await,
        FORBIDDEN,
    );
    refused(
        room.cancel_member_invitation(
            "inv_nobody_sent",
            revision(&room).await,
            change("cancel-wrong"),
        )
        .await,
        FORBIDDEN,
    );
    let at = revision(&room).await;
    let cancelled = room
        .cancel_member_invitation(&second.invitation_id, at, change("cancel"))
        .await
        .unwrap();
    assert_eq!(invitation(cancelled.clone()).state, "cancelled");
    assert_eq!(
        room.cancel_member_invitation(&second.invitation_id, at, change("cancel"))
            .await
            .unwrap(),
        cancelled
    );
    refused(
        room.cancel_member_invitation(
            &second.invitation_id,
            (at.get() + 1).try_into().unwrap(),
            change("cancel"),
        )
        .await,
        CONFLICT,
    );

    // membership.join
    let third = invitation(
        room.invite_member(
            asked(&guest, until),
            revision(&room).await,
            change("invite-3"),
        )
        .await
        .unwrap(),
    );
    refused(
        shared
            .join(
                &third.invitation_id,
                revision(&room).await,
                change("join-other"),
            )
            .await,
        FORBIDDEN,
    );
    refused(
        theirs
            .join(
                "inv_nobody_sent",
                revision(&room).await,
                change("join-wrong"),
            )
            .await,
        FORBIDDEN,
    );
    let at = revision(&room).await;
    let joined = theirs
        .join(&third.invitation_id, at, change("join"))
        .await
        .unwrap();
    let MembershipOutcome::Participant { participant, .. } = &joined else {
        panic!("expected the new participant, got {joined:?}")
    };
    assert_eq!(participant.identity_id, guest.as_str());
    let guest_participant: sdk::ParticipantId = participant.participant_id.parse().unwrap();
    assert_eq!(
        theirs
            .join(&third.invitation_id, at, change("join"))
            .await
            .unwrap(),
        joined
    );
    refused(
        theirs
            .join(
                &third.invitation_id,
                (at.get() + 1).try_into().unwrap(),
                change("join"),
            )
            .await,
        CONFLICT,
    );
    assert_eq!(
        room.membership_snapshot(wait())
            .await
            .unwrap()
            .participants
            .len(),
        3
    );

    // membership.history.share
    let share = |participants: Vec<sdk::ParticipantId>| ShareHistory {
        resources: vec![ContentRef {
            kind: ContentKind::Message,
            id: message.as_str().into(),
        }],
        participants,
        provenance: "asked in the meeting".into(),
    };
    refused(
        shared
            .share_history(
                share(vec![guest_participant.clone()]),
                revision(&room).await,
                change("share-member"),
            )
            .await,
        FORBIDDEN,
    );
    refused(
        room.share_history(share(vec![]), revision(&room).await, change("share-wrong"))
            .await,
        INVALID,
    );
    let at = revision(&room).await;
    let sharing = room
        .share_history(share(vec![guest_participant.clone()]), at, change("share"))
        .await
        .unwrap();
    let MembershipOutcome::Sharing {
        sharing_id, active, ..
    } = &sharing
    else {
        panic!("expected a sharing, got {sharing:?}")
    };
    assert!(*active);
    assert_eq!(
        room.share_history(share(vec![guest_participant.clone()]), at, change("share"))
            .await
            .unwrap(),
        sharing
    );
    let mut other = share(vec![guest_participant.clone()]);
    other.provenance = "another reason".into();
    refused(
        room.share_history(other, at, change("share")).await,
        CONFLICT,
    );

    // membership.history.revoke
    refused(
        shared
            .revoke_history_share(sharing_id, revision(&room).await, change("unshare-member"))
            .await,
        FORBIDDEN,
    );
    refused(
        room.revoke_history_share(
            "shr_nobody_made",
            revision(&room).await,
            change("unshare-wrong"),
        )
        .await,
        FORBIDDEN,
    );
    let at = revision(&room).await;
    let unshared = room
        .revoke_history_share(sharing_id, at, change("unshare"))
        .await
        .unwrap();
    assert!(
        matches!(&unshared, MembershipOutcome::Sharing { active: false, sharing_id: id, .. } if id == sharing_id)
    );
    assert_eq!(
        room.revoke_history_share(sharing_id, at, change("unshare"))
            .await
            .unwrap(),
        unshared
    );
    refused(
        room.revoke_history_share(
            sharing_id,
            (at.get() + 1).try_into().unwrap(),
            change("unshare"),
        )
        .await,
        CONFLICT,
    );

    // membership.leave
    let at = revision(&room).await;
    refused(
        theirs
            .leave((at.get() + 7).try_into().unwrap(), change("leave-stale"))
            .await,
        CONFLICT,
    );
    let left = theirs.leave(at, change("leave")).await.unwrap();
    assert!(
        matches!(&left, MembershipOutcome::Participant { participant, .. } if participant.participant_id == guest_participant.as_str())
    );
    assert_eq!(theirs.leave(at, change("leave")).await.unwrap(), left);
    refused(
        theirs
            .leave((at.get() + 1).try_into().unwrap(), change("leave"))
            .await,
        CONFLICT,
    );
    // Somebody who is not in the room has nothing to leave.
    refused(
        theirs
            .leave(revision(&room).await, change("leave-again"))
            .await,
        FORBIDDEN,
    );
    assert_eq!(
        room.membership_snapshot(wait())
            .await
            .unwrap()
            .participants
            .len(),
        2
    );

    let bare = f.client_without_application("reviews").await;
    let bare_room = bare.conversation_by_id(room.id().clone());
    unsent(
        bare_room.membership_snapshot(wait()).await,
        ErrorKind::Unsupported,
        false,
    );
    unsent(
        bare.membership_invitations(mine(10), wait()).await,
        ErrorKind::Unsupported,
        false,
    );
    unsent(
        bare_room
            .leave(revision(&room).await, change("bare-leave"))
            .await,
        ErrorKind::Unsupported,
        true,
    );
    for client in [bare, operator, agent, reviews] {
        client.close(wait()).await.unwrap();
    }
}
