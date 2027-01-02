#![allow(clippy::unwrap_used)]
use connect_session_runtime::{
    membership::{
        close::{Action, Child, Observation, Recovery, Scope},
        Conversation, ConversationId, ConversationLimits, IdentityId, Original, Refusal,
        RevocationCause, Role,
    },
    OriginalId, ParticipantId, SessionId, TenantId,
};

fn scope() -> Scope {
    Scope {
        tenant: TenantId::new("tenant").unwrap(),
        conversation: ConversationId::new("conversation").unwrap(),
        conversation_key: 7,
        actor: IdentityId::new("owner").unwrap(),
        epoch: 1,
        original: Original {
            id: OriginalId::new("close").unwrap(),
            digest: "normalized-close".into(),
        },
    }
}

fn owner() -> Conversation {
    Conversation::new(
        scope().conversation,
        scope().actor,
        ParticipantId::new("member").unwrap(),
        Role::manager(),
        ConversationLimits::default(),
    )
}

fn child(id: &str) -> Child {
    Child {
        session: SessionId::new(id).unwrap(),
        generation: if id == "a" { 3 } else { 4 },
        operation: OriginalId::new(format!("end-{id}")).unwrap(),
    }
}

fn joined(id: &str, seq: i64) -> Observation {
    Observation::Joined {
        child: child(id),
        release_sequence: seq,
    }
}

#[test]
fn no_child_shutdown_or_new_grant_before_the_admission_is_resolved() {
    let mut room = owner();
    let pid = ParticipantId::new("member").unwrap();
    let first = child("a");
    room.grant(&first.session, &pid).unwrap();
    for (authorized, expected, set, capacity) in [
        (false, Some(0), vec![first.clone()], 2),
        (true, Some(1), vec![first.clone()], 2),
        (true, None, vec![first.clone()], 1),
        (true, None, vec![], 2),
        (true, None, vec![child("b")], 2),
        (true, None, vec![first.clone(), first.clone()], 3),
    ] {
        assert!(room
            .start_close(scope(), expected, authorized, set, capacity)
            .is_err());
        assert!(!room.is_fenced());
    }
    let Action::Reserve(old) = room
        .start_close(scope(), None, true, vec![first.clone()], 2)
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(old.plan().revision, 0);
    assert!(room.is_fenced());
    assert!(!room.can_unload());
    assert!(room.grant(&child("new").session, &pid).is_err());
    assert!(room.observe_close(&old, joined("a", 1)).is_err());
    assert!(room.observe_close(&old, Observation::Committed(1)).is_err());
    assert!(matches!(
        room.observe_close(&old, Observation::Unresolved),
        Ok(Action::Pending)
    ));
    assert!(matches!(
        room.observe_close(&old, Observation::AdmissionRefused),
        Ok(Action::Refused)
    ));
    assert!(!room.is_fenced());
    let Action::Reserve(current) = room
        .start_close(scope(), None, true, vec![first], 2)
        .unwrap()
    else {
        panic!()
    };
    assert!(room.observe_close(&old, Observation::Admitted(10)).is_err());
    assert!(room
        .observe_close(&current, Observation::Admitted(0))
        .is_err());
    assert!(matches!(
        room.observe_close(&current, Observation::Admitted(10)),
        Ok(Action::EndOwned(_))
    ));
    assert!(matches!(
        room.observe_close(&current, Observation::Admitted(10)),
        Ok(Action::Pending)
    ));
    assert!(room
        .observe_close(&current, Observation::AdmissionRefused)
        .is_err());
    assert!(matches!(
        room.start_close(scope(), None, true, vec![], 0),
        Ok(Action::Pending)
    ));
    assert!(matches!(
        room.start_close(scope(), None, false, vec![], 0),
        Err(Refusal::Forbidden)
    ));
    let mut changed = scope();
    changed.original.digest.push('x');
    assert!(matches!(
        room.start_close(changed, None, true, vec![], 0),
        Err(Refusal::Conflict)
    ));
    assert!(room.joining_child(&current, &child("a")));
    let revoked = Original {
        id: OriginalId::new("revoked").unwrap(),
        digest: "revoked".into(),
    };
    room.revoke_identity(&revoked, &scope().actor, RevocationCause::CredentialRevoked);
    assert!(!room.joining_child(&current, &child("a")));
    assert!(room.is_fenced());
    assert_eq!(room.revision(), 0);
}

#[test]
fn partial_and_stale_releases_cannot_close_or_trigger_a_second_shutdown() {
    let mut room = owner();
    let Action::Reserve(ticket) = room
        .start_close(scope(), None, true, vec![child("a"), child("b")], 3)
        .unwrap()
    else {
        panic!()
    };
    let plan = ticket.plan().clone();
    assert!(matches!(
        room.observe_close(&ticket, Observation::Admitted(10)),
        Ok(Action::EndOwned(_))
    ));
    for invalid in [
        joined("foreign", 11),
        joined("a", 10),
        Observation::Committed(11),
        Observation::Joined {
            child: Child {
                generation: 4,
                ..child("a")
            },
            release_sequence: 11,
        },
    ] {
        assert!(room.observe_close(&ticket, invalid).is_err());
    }
    for event in [joined("a", 11), joined("a", 11), Observation::Unresolved] {
        assert!(matches!(
            room.observe_close(&ticket, event),
            Ok(Action::Pending)
        ));
    }
    assert!(room.observe_close(&ticket, joined("b", 11)).is_err());
    assert!(room
        .observe_close(&ticket, Observation::Committed(12))
        .is_err());
    assert_eq!(room.revision(), 0);
    assert!(!room.joining_child(&ticket, &child("a")));
    assert!(room.joining_child(&ticket, &child("b")));
    let mut cold = owner();
    assert!(cold
        .recover_close(plan.clone(), Some(10), &[(child("a"), 11)], Some(12), 3)
        .is_err());
    assert!(!cold.is_fenced());
    let Recovery::Reconcile(live) = cold
        .recover_close(plan.clone(), Some(10), &[(child("a"), 11)], None, 3)
        .unwrap()
    else {
        panic!()
    };
    assert!(!cold.joining_child(&live, &child("b")));
    assert!(cold.observe_close(&ticket, joined("b", 12)).is_err());
    assert!(matches!(
        cold.observe_close(&live, joined("b", 12)),
        Ok(Action::Append(_))
    ));
    assert!(matches!(
        cold.observe_close(&live, joined("b", 12)),
        Ok(Action::Pending)
    ));
    assert!(cold
        .observe_close(&live, Observation::Committed(12))
        .is_err());
    assert!(matches!(
        cold.observe_close(&live, Observation::Committed(13)),
        Ok(Action::Closed {
            revision: 1,
            sequence: 13
        })
    ));
    assert!(matches!(
        cold.start_close(scope(), None, true, vec![], 0),
        Ok(Action::Closed {
            revision: 1,
            sequence: 13
        })
    ));
    assert!(cold.is_fenced());
    assert!(cold.can_unload());
    let releases = [(child("a"), 11), (child("b"), 12)];
    assert!(matches!(
        owner().recover_close(plan.clone(), Some(10), &releases, None, 3),
        Ok(Recovery::Finalize(_))
    ));
    assert!(matches!(
        owner().recover_close(plan, Some(10), &releases, Some(13), 3),
        Ok(Recovery::Closed {
            revision: 1,
            sequence: 13
        })
    ));
}

#[test]
fn immediate_close_waits_for_commit_and_does_not_block_revocation() {
    let mut room = owner();
    let Action::Append(ticket) = room.start_close(scope(), None, true, vec![], 1).unwrap() else {
        panic!()
    };
    assert!(room
        .observe_close(&ticket, Observation::Admitted(1))
        .is_err());
    assert!(matches!(
        room.observe_close(&ticket, Observation::Unresolved),
        Ok(Action::Pending)
    ));
    let revoked = Original {
        id: OriginalId::new("revocation").unwrap(),
        digest: "revoke".into(),
    };
    room.revoke_identity(&revoked, &scope().actor, RevocationCause::IdentityRevoked);
    assert!(matches!(
        room.observe_close(&ticket, Observation::Committed(2)),
        Ok(Action::Closed {
            revision: 1,
            sequence: 2
        })
    ));
    assert!(matches!(
        room.start_close(scope(), None, true, vec![], 0),
        Err(Refusal::Forbidden)
    ));
    assert!(matches!(
        owner().recover_close(ticket.plan().clone(), None, &[], Some(2), 1),
        Ok(Recovery::Closed {
            revision: 1,
            sequence: 2
        })
    ));
}

/// A saved change of the members brings its revision. What is decided next
/// goes by it, and a close that is on its way keeps the one it was taken at.
#[test]
fn a_change_of_members_moves_the_revision_but_not_a_close_under_way() {
    let mut room = owner();
    let children = || vec![child("a"), child("b")];
    room.members_changed(4);
    assert_eq!(room.revision(), 4);
    let stale = room.start_close(scope(), Some(0), true, children(), 3);
    assert!(matches!(stale, Err(Refusal::StaleRevision)));
    let Ok(Action::Reserve(ticket)) = room.start_close(scope(), Some(4), true, children(), 3)
    else {
        panic!()
    };
    room.members_changed(5);
    assert_eq!((room.revision(), ticket.plan().revision), (4, 4));
    assert!(matches!(
        room.start_close(scope(), Some(4), true, children(), 3),
        Ok(Action::Reserve(_) | Action::Pending)
    ));
    let refused = room.observe_close(&ticket, Observation::AdmissionRefused);
    assert!(matches!(refused, Ok(Action::Refused)));
    room.members_changed(5);
    assert!(room
        .start_close(scope(), Some(5), true, children(), 3)
        .is_ok());
}
