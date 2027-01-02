//! A manager of the Conversation who never had a place in the Session may
//! end it, cancel it and change its codecs. Nobody else outside it may.
use super::*;

/// Dora belongs to the Conversation (epoch 3), not to the Session.
fn dora(manage_sessions: bool) -> Actor {
    Actor {
        manage_sessions,
        place: Some((p("dora"), 3)),
        ..a("dora")
    }
}

fn by(actor: Actor, id: &str, revision: u64, action: MembershipAction) -> MembershipRequest {
    MembershipRequest {
        actor,
        ..command("dora", id, revision, action)
    }
}

fn cancel(who: &str, epoch: u64) -> MembershipAction {
    MembershipAction::Cancel {
        by: p(who),
        epoch,
        reason_code: 487,
        reason: "called off".into(),
        cancelled_at: 123,
    }
}

fn end() -> MembershipAction {
    MembershipAction::End {
        reason_code: 200,
        reason: "closed".into(),
    }
}

/// An invited call, or one that the guest has accepted.
fn call(accepted: bool) -> (Runtime, SlotRef, u64) {
    let (r, slot) = setup();
    commit(&r, slot, open(&["guest"]));
    if accepted {
        let accept = command("guest", "accept", 0, MembershipAction::Accept);
        commit(&r, slot, accept);
    }
    (r, slot, accepted.into())
}

fn refused(r: &Runtime, slot: SlotRef, request: MembershipRequest) -> Option<Refusal> {
    r.stage_membership(slot, 1, request).err()
}

fn three() -> [(bool, MembershipAction); 3] {
    [
        (false, cancel("dora", 3)),
        (true, end()),
        (true, MembershipAction::Parameters { codec: true }),
    ]
}

#[test]
fn a_manager_outside_the_call_is_named_as_the_one_who_decided() {
    let named = SessionMember {
        participant: p("dora"),
        identity: dora(true).identity,
        epoch: 3,
    };
    for (accepted, action) in three() {
        let (r, slot, revision) = call(accepted);
        let fact = commit(&r, slot, by(dora(true), "decide", revision, action))
            .intent
            .unwrap()
            .fact;
        match fact {
            Fact::Cancelled { invitations, .. } => assert_eq!(invitations.by, named),
            Fact::SessionEnded { by, recipients, .. } => {
                assert_eq!(by, Some(named.clone()));
                // Deciding gives no place in the call.
                assert!(recipients.iter().all(|m| m.participant != p("dora")));
            }
            Fact::SessionPolicyChanged { by, codec } => {
                assert_eq!((by, codec), (named.participant.clone(), true));
            }
            other => panic!("unexpected fact {other:?}"),
        }
        assert!(r
            .read_membership(slot, |m| m.presence(&p("dora")).is_none())
            .unwrap());
    }
}

#[test]
fn a_mere_member_a_stranger_and_a_removed_manager_stay_refused() {
    let stranger = Actor {
        place: None,
        ..dora(true)
    };
    // Somebody else's place is not one's own.
    let posing = Actor {
        place: Some((p("guest"), 2)),
        ..dora(true)
    };
    for (accepted, action) in three() {
        for actor in [dora(false), stranger.clone(), posing.clone()] {
            let (r, slot, revision) = call(accepted);
            let action = match (&actor.place, &action) {
                (Some((who, epoch)), MembershipAction::Cancel { .. }) => {
                    cancel(who.as_str(), *epoch)
                }
                _ => action.clone(),
            };
            let request = by(actor, "refused", revision, action);
            assert_eq!(refused(&r, slot, request), Some(Refusal::Forbidden));
        }
        // The Conversation closed this membership before the command came.
        let (r, slot, revision) = call(accepted);
        r.revoke_membership(
            slot,
            1,
            &Revocation {
                original: orig("removed").id,
                conversation: cid("c1"),
                participant: p("dora"),
                epoch: 3,
                sessions: vec![sid("s1")],
            },
        )
        .unwrap();
        let request = by(dora(true), "removed", revision, action);
        assert_eq!(refused(&r, slot, request), Some(Refusal::Forbidden));
    }
}

#[test]
fn a_stated_place_neither_replaces_ones_own_nor_opens_another_command() {
    // The guest was removed from the call; a place beside it changes nothing.
    for (accepted, action) in three() {
        let (r, slot, revision) = call(accepted);
        r.revoke_membership(
            slot,
            1,
            &Revocation {
                original: orig("removed").id,
                conversation: cid("c1"),
                participant: p("guest"),
                epoch: 2,
                sessions: vec![sid("s1")],
            },
        )
        .unwrap();
        let guest = Actor {
            identity: a("guest").identity,
            ..dora(true)
        };
        let now = r.read_membership(slot, |m| m.revision()).unwrap();
        assert!(now > revision);
        assert_eq!(
            refused(&r, slot, by(guest, "back", now, action)),
            Some(Refusal::Forbidden)
        );
    }
    let (r, slot, revision) = call(true);
    for action in [
        MembershipAction::Parameters { codec: false },
        MembershipAction::Accept,
    ] {
        let request = by(dora(true), "other", revision, action);
        assert_eq!(refused(&r, slot, request), Some(Refusal::Forbidden));
    }
}

#[test]
fn an_end_from_outside_resumes_after_a_rollback_and_replays_only_for_a_manager() {
    let (r, slot, revision) = call(true);
    let request = by(dora(true), "end", revision, end());
    let issue = |stamp: &MembershipStamp| {
        r.turn(slot, 4, |s| {
            s.reserve_staged_end(stamp, &dora(false), Some(revision))
                .err()
        })
    };
    let first = write(&r, slot, request.clone());
    assert_eq!(issue(&first), Ok(Some(Refusal::Forbidden)));
    let turn = r
        .turn(slot, 4, |s| {
            s.reserve_staged_end(&first, &dora(true), Some(revision))
        })
        .unwrap()
        .unwrap();
    first.record_end_issue(1, 1, [1; 32]).unwrap();
    r.turn(slot, 5, |s| {
        s.fence_staged_end(&first).unwrap();
        s.confirm_staged_end(&first, &turn, true, true).unwrap();
    })
    .unwrap();
    r.precommit_membership(&first, 6, true).unwrap();
    r.finish_membership(&first, 7, MembershipWrite::RolledBack)
        .unwrap();
    // The same original may save its end again, but not without the right.
    let mut without = request.clone();
    without.actor = dora(false);
    assert_eq!(refused(&r, slot, without.clone()), Some(Refusal::Forbidden));
    let second = write(&r, slot, request.clone());
    r.precommit_membership(&second, 8, true).unwrap();
    let ended = r
        .finish_membership(&second, 9, MembershipWrite::Committed)
        .unwrap()
        .unwrap();
    assert_eq!(ended.revision, revision + 1);
    assert!(matches!(
        r.stage_membership(slot, 10, request).unwrap(),
        MembershipStage::Replay { revision: 2 }
    ));
    assert_eq!(refused(&r, slot, without), Some(Refusal::Forbidden));
}
