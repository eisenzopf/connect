use super::*;
use crate::membership::tests::{admin, ident};

pub(super) fn cancel<'a>(by: &'a ParticipantId, reason: &'a str) -> CancelInvitation<'a> {
    CancelInvitation {
        by,
        epoch: 1,
        reason_code: 487,
        reason,
        cancelled_at: 1_840_000_000,
    }
}

#[test]
fn cancellation_keeps_the_original_audience_before_all_live_grants_are_released() {
    let (mut m, mut s, _) = opened("alice", &["zoe", "bob", "carol"]);
    applied(m.reject(&mut s, &orig("reject"), &a("bob"), None, "busy"));
    let d = applied(m.cancel(
        &mut s,
        &orig("cancel"),
        &a("alice"),
        Some(1),
        cancel(&p("alice"), "withdrawn"),
    ));
    assert_eq!(m.live_participants(), 0);
    assert_eq!(d.releases.len(), 3);
    let intent = d.intent.unwrap();
    assert_eq!(intent.audience, ["alice", "bob", "carol", "zoe"].map(ident));
    assert_eq!(intent.original, orig("cancel").id);
    assert_eq!((intent.base_revision, intent.revision), (1, 2));
    let Fact::Cancelled {
        ending,
        invitations,
    } = intent.fact
    else {
        panic!("expected cancellation")
    };
    assert_eq!(
        ending,
        Ending {
            kind: EndKind::Cancelled,
            reason: "withdrawn".into()
        }
    );
    assert_eq!(
        invitations.by,
        SessionMember {
            participant: p("alice"),
            identity: ident("alice"),
            epoch: 1
        }
    );
    assert_eq!(
        (invitations.reason_code, invitations.cancelled_at),
        (487, 1_840_000_000)
    );
    assert_eq!(
        invitations
            .pending()
            .map(|(to, _)| to.participant.clone())
            .collect::<Vec<_>>(),
        [p("carol"), p("zoe")]
    );
    assert!(invitations.pending().all(|(to, source)| to.epoch == 1
        && source.issuer == ident("alice")
        && source.original == orig("open").id
        && source.revision == 0));
}

#[test]
fn reinvitation_replaces_only_the_named_slots_even_after_original_replay_eviction() {
    let mut m = SessionMembership::new(
        cid("c1"),
        sid("s1"),
        SessionLimits {
            originals: 1,
            ..SessionLimits::default()
        },
    );
    let mut s = Session::new(8);
    let mut bob = grant("bob", 2);
    bob.identity = ident("device-owner");
    applied(m.open(
        &mut s,
        &orig("first"),
        grant("alice", 1),
        vec![
            bob.clone(),
            grant("zoe", 1),
            grant("carol", 3),
            grant("dave", 4),
            grant("amy", 1),
        ],
    ));
    applied(m.reject(&mut s, &orig("reject"), &a("device-owner"), Some(0), "busy"));
    m.revoke(&mut s, &revocation("carol", 3)).unwrap();
    m.revoke(&mut s, &revocation("dave", 4)).unwrap();
    let manager = Actor {
        manage_sessions: true,
        ..a("zoe")
    };
    // Inviting permits cancellation but has no additional-issue row.
    assert_eq!(
        m.invite(
            &mut s,
            &orig("too-soon"),
            &manager,
            Some(3),
            vec![grant("carol", 4), bob.clone()],
        ),
        Err(Refusal::WrongState)
    );
    assert_eq!(m.revision(), 3);
    applied(m.accept(&mut s, &orig("active"), &a("amy"), Some(3)));
    let answer = applied(m.invite(
        &mut s,
        &orig("second"),
        &manager,
        Some(4),
        vec![grant("carol", 4), bob],
    ));
    assert_eq!(m.replay(&orig("first"), &a("alice")), Ok(None));
    let intent = answer.intent.unwrap();
    assert_eq!(
        intent.audience,
        ["alice", "amy", "carol", "device-owner", "zoe"].map(ident)
    );
    assert_eq!(
        m.cancel(
            &mut s,
            &orig("cancel"),
            &a("alice"),
            Some(5),
            cancel(&p("alice"), "withdrawn"),
        ),
        Err(Refusal::WrongState)
    );
    let mut actual: Vec<_> = m
        .presences()
        .filter_map(|(participant, to)| {
            let source = to.invitation.as_deref()?;
            Some((
                participant.as_str(),
                to.identity.as_str(),
                to.epoch,
                source.original.as_str(),
                source.issuer.as_str(),
                source.revision,
            ))
        })
        .collect();
    actual.sort_unstable();
    assert_eq!(
        actual,
        [
            ("bob", "device-owner", 2, "second", "zoe", 5),
            ("carol", "carol", 4, "second", "zoe", 5),
            ("zoe", "zoe", 1, "first", "alice", 0),
        ]
    );
    let EndDispatch::Join { ticket, .. } = m
        .begin_end(&mut s, &orig("end"), &a("alice"), Some(5), 0, "done")
        .unwrap()
    else {
        panic!("active session must join before release")
    };
    let ended = applied(m.end_joined(&mut s, &ticket, true));
    assert_eq!(ended.releases.len(), 5);
    assert!(m.presences().all(|(_, p)| p.invitation.is_none()));
}

#[test]
fn decision_requires_a_current_actor_fresh_epoch_and_valid_reason_before_any_release() {
    let (mut m, mut s, _) = opened("alice", &["bob", "carol"]);
    let request = orig("cancel");
    let alice = p("alice");
    let manager = admin("bob");
    let bob = p("bob");
    let pending = m.presence(&bob).unwrap().clone();
    for (actor, input, expected) in [
        (
            admin("outsider"),
            cancel(&alice, "busy"),
            Refusal::Forbidden,
        ),
        (manager.clone(), cancel(&alice, "busy"), Refusal::Forbidden),
        (
            manager.clone(),
            CancelInvitation {
                epoch: 2,
                ..cancel(&bob, "busy")
            },
            Refusal::Forbidden,
        ),
        (
            manager.clone(),
            CancelInvitation {
                cancelled_at: 0,
                ..cancel(&bob, "busy")
            },
            Refusal::InvalidRequest,
        ),
        (
            manager.clone(),
            cancel(&bob, "busy\n"),
            Refusal::InvalidRequest,
        ),
    ] {
        assert_eq!(
            m.cancel(&mut s, &request, &actor, Some(0), input),
            Err(expected)
        );
    }
    assert_eq!(
        m.cancel(&mut s, &request, &manager, Some(1), cancel(&bob, "busy")),
        Err(Refusal::StaleRevision)
    );
    assert_eq!(m.phase(), Phase::Invited);
    assert_eq!(m.live_participants(), 3);
    assert_eq!(m.presence(&bob), Some(&pending));
    assert_eq!(m.replay(&request, &manager), Ok(None));
    let result = applied(m.cancel(&mut s, &request, &manager, None, cancel(&bob, "busy")));
    let Fact::Cancelled { invitations, .. } = result.intent.unwrap().fact else {
        panic!("expected cancellation")
    };
    assert_eq!(invitations.by.participant, bob);
    assert_eq!(invitations.by.identity, manager.identity);
    assert_eq!(
        m.cancel(&mut s, &request, &manager, None, cancel(&bob, "busy")),
        Ok(Answer::Replay { revision: 1 })
    );
    let altered = Original {
        digest: "different".into(),
        ..request
    };
    assert_eq!(
        m.cancel(&mut s, &altered, &manager, None, cancel(&bob, "altered")),
        Err(Refusal::Conflict)
    );
    assert_eq!(m.revision(), 1);
}

#[test]
fn withdrawn_or_unbound_originals_cannot_cancel_another_pending_invitation() {
    let (mut m, mut s, _) = opened("alice", &["bob", "carol"]);
    let alice = p("alice");
    let source = m.presence.get_mut(&p("bob")).unwrap().invitation.take();
    assert_eq!(
        m.cancel(
            &mut s,
            &orig("cancel"),
            &a("alice"),
            None,
            cancel(&alice, "withdrawn")
        ),
        Err(Refusal::WrongState)
    );
    assert_eq!(m.live_participants(), 3);
    assert_eq!(m.revision(), 0);
    m.presence.get_mut(&p("bob")).unwrap().invitation = source;
    m.revoke(&mut s, &revocation("bob", 1)).unwrap();
    assert_eq!(
        m.cancel(
            &mut s,
            &orig("cancel"),
            &admin("bob"),
            None,
            cancel(&p("bob"), "withdrawn")
        ),
        Err(Refusal::Forbidden)
    );
    m.revoke(&mut s, &revocation("carol", 1)).unwrap();
    assert_eq!(
        m.cancel(
            &mut s,
            &orig("cancel"),
            &a("alice"),
            None,
            cancel(&alice, "withdrawn")
        ),
        Err(Refusal::WrongState)
    );
    assert_eq!(m.phase(), Phase::Invited);
    assert_eq!(m.live_participants(), 1);
}
