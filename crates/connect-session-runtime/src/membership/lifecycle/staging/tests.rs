//! Drive writer acknowledgements directly. No external dependencies.
use super::*;
use crate::membership::tests::{a, cid, grant, orig, p, sid};
use crate::{Runtime, SessionKey, TenantId};

fn setup() -> (Runtime, SlotRef) {
    setup_with(SessionLimits::default())
}

fn setup_with(limits: SessionLimits) -> (Runtime, SlotRef) {
    let runtime = Runtime::new(1, 8);
    let slot = runtime
        .open(SessionKey {
            tenant: TenantId::new("tenant").unwrap(),
            session: sid("s1"),
        })
        .unwrap();
    runtime.reserve_membership(slot, cid("c1"), limits).unwrap();
    (runtime, slot)
}

fn command(who: &str, id: &str, revision: u64, action: MembershipAction) -> MembershipRequest {
    MembershipRequest {
        actor: a(who),
        original: orig(id),
        expected: Some(revision),
        deadline: 100,
        action,
    }
}

fn open(guests: &[&str]) -> MembershipRequest {
    command(
        "host",
        "open",
        0,
        MembershipAction::Open {
            creator: grant("host", 1),
            invited: guests.iter().map(|guest| grant(guest, 2)).collect(),
        },
    )
}

fn write(r: &Runtime, slot: SlotRef, request: MembershipRequest) -> MembershipStamp {
    let MembershipStage::Write { stamp, intent } = r.stage_membership(slot, 1, request).unwrap()
    else {
        panic!("expected a fresh write")
    };
    assert_eq!(stamp.original().id, intent.original);
    assert_eq!(stamp.audience().len(), intent.audience.len());
    for (member, identity) in stamp.audience().iter().zip(intent.audience) {
        assert_eq!(member.identity, identity);
    }
    stamp
}

fn commit(r: &Runtime, slot: SlotRef, request: MembershipRequest) -> Decision {
    let stamp = write(r, slot, request);
    r.precommit_membership(&stamp, 2, true).unwrap();
    r.finish_membership(&stamp, 3, MembershipWrite::Committed)
        .unwrap()
        .unwrap()
}

#[test]
fn an_evicted_reply_requires_its_committed_owner_source_and_current_appearance() {
    let (r, slot) = setup_with(SessionLimits {
        originals: 1,
        ..Default::default()
    });
    commit(&r, slot, open(&["guest", "other"]));
    let pending = |who| {
        r.read_membership(slot, |m| m.pending_invitation(&a(who)))
            .unwrap()
            .unwrap()
    };
    let other = pending("other");
    let accepted = command(
        "guest",
        "accept",
        0,
        MembershipAction::Reply {
            target: pending("guest"),
            reject: None,
        },
    );
    let stamp = write(&r, slot, accepted.clone());
    assert!(stamp.confirmed_original().is_none());
    r.precommit_membership(&stamp, 2, true).unwrap();
    assert!(stamp.confirmed_original().is_none());
    r.finish_membership(&stamp, 3, MembershipWrite::Committed)
        .unwrap();
    let original = stamp.confirmed_original().unwrap();
    let latest = command("other", "later", 1, MembershipAction::Accept);
    commit(&r, slot, latest.clone());
    assert!(matches!(
        r.stage_membership(slot, 4, accepted.clone()),
        Err(Refusal::StaleRevision)
    ));
    let retry = |request| r.stage_membership_with_original(slot, 5, request, Some(&original));
    assert!(matches!(
        retry(accepted.clone()),
        Ok(MembershipStage::Replay { revision: 1 })
    ));
    let mut changed = accepted.clone();
    changed.action = MembershipAction::Reply {
        target: other,
        reject: None,
    };
    assert!(matches!(retry(changed), Err(Refusal::Conflict)));
    assert!(matches!(
        r.stage_membership(slot, 6, latest),
        Ok(MembershipStage::Replay { revision: 2 })
    ));
    let (other, reused) = setup();
    commit(&other, reused, open(&["guest", "other"]));
    commit(
        &other,
        reused,
        command("guest", "accept", 0, MembershipAction::Accept),
    );
    assert!(matches!(
        other.stage_membership_with_original(reused, 6, accepted.clone(), Some(&original)),
        Err(Refusal::WrongScope)
    ));
    r.revoke_membership(
        slot,
        7,
        &Revocation {
            original: orig("removed").id,
            conversation: cid("c1"),
            participant: p("host"),
            epoch: 1,
            sessions: vec![sid("s1")],
        },
    )
    .unwrap();
    assert!(matches!(retry(accepted), Err(Refusal::Forbidden)));
}

#[test]
fn uncertain_cleanup_after_a_denied_check_fences_the_owner() {
    let (r, slot) = setup();
    commit(&r, slot, open(&["guest"]));
    let request = command("guest", "accept", 0, MembershipAction::Accept);
    let stamp = write(&r, slot, request.clone());
    let check = r.reserve_membership_commit(&stamp, 4).unwrap();
    assert_eq!(check(5, false), Err(Refusal::Forbidden));
    assert_eq!(
        r.finish_membership(&stamp, 6, MembershipWrite::Unknown),
        Err(Refusal::Unavailable)
    );
    assert!(matches!(
        r.stage_membership(slot, 7, request),
        Err(Refusal::Unavailable)
    ));
    assert_eq!(
        r.read_membership(slot, |m| m.revision()),
        Err(Refusal::Unavailable)
    );
    assert!(stamp.confirmed_original().is_none());
}

#[test]
fn a_reservation_cannot_publish_without_a_timely_unfenced_group_check() {
    let (r, slot) = setup();
    commit(&r, slot, open(&["guest"]));
    let request = command("guest", "accept", 0, MembershipAction::Accept);
    let skipped = write(&r, slot, request.clone());
    let check = r.reserve_membership_commit(&skipped, 3).unwrap();
    r.finish_membership(&skipped, 3, MembershipWrite::RolledBack)
        .unwrap();
    assert_eq!(check(3, true), Err(Refusal::Forbidden));
    let expired = write(&r, slot, request.clone());
    let check = r.reserve_membership_commit(&expired, 3).unwrap();
    assert_eq!(
        r.finish_membership(&expired, 4, MembershipWrite::Committed),
        Err(Refusal::WrongState)
    );
    assert_eq!(check(expired.deadline(), true), Err(Refusal::Unavailable));
    r.finish_membership(&expired, 5, MembershipWrite::RolledBack)
        .unwrap();
    let stale = write(&r, slot, request);
    let check = r.reserve_membership_commit(&stale, 6).unwrap();
    r.fence_membership(
        slot,
        7,
        &Revocation {
            original: orig("withdraw").id,
            conversation: cid("c1"),
            participant: p("guest"),
            epoch: 2,
            sessions: vec![sid("s1")],
        },
    )
    .unwrap();
    assert_eq!(check(8, true), Err(Refusal::Forbidden));
    assert_eq!(
        r.finish_membership(&stale, 9, MembershipWrite::Committed),
        Err(Refusal::WrongState)
    );
    r.finish_membership(&stale, 10, MembershipWrite::RolledBack)
        .unwrap();
    assert!(r
        .read(slot, |s| s.permit_of(&p("guest")))
        .unwrap()
        .is_none());
}

#[test]
fn opening_waits_for_an_exact_writer_ack_and_never_publishes_twice() {
    let (r, slot) = setup();
    let request = open(&["guest"]);
    let old = write(&r, slot, request.clone());
    assert_eq!(
        r.read_membership(slot, SessionMembership::phase),
        Ok(Phase::Reserved)
    );
    assert_eq!(r.read(slot, |s| s.conversation().is_none()), Ok(true));
    assert_eq!(
        r.finish_membership(&old, 2, MembershipWrite::Committed),
        Err(Refusal::WrongState)
    );
    assert_eq!(
        r.precommit_membership(&old, 2, false),
        Err(Refusal::Forbidden)
    );
    let first = write(&r, slot, request.clone());
    r.precommit_membership(&first, 3, true).unwrap();
    assert!(r
        .finish_membership(&old, 3, MembershipWrite::Committed)
        .is_err());
    assert_eq!(
        r.finish_membership(&first, 3, MembershipWrite::RolledBack),
        Ok(None)
    );
    let stamp = write(&r, slot, request.clone());
    assert!(stamp
        .audience()
        .iter()
        .any(|m| m.participant == p("guest") && m.epoch == 2));
    r.precommit_membership(&stamp, 4, true).unwrap();
    assert_eq!(
        r.precommit_membership(&stamp, 4, true),
        Err(Refusal::Conflict)
    );
    assert_eq!(
        r.finish_membership(&stamp, 4, MembershipWrite::Unknown),
        Ok(None)
    );
    assert!(r.close(slot).is_err());
    let mut retry = request;
    retry.deadline = 200;
    assert!(matches!(
        r.stage_membership(slot, 101, retry.clone()),
        Err(Refusal::Unavailable)
    ));
    assert_eq!(
        r.read_membership(slot, SessionMembership::phase),
        Ok(Phase::Reserved)
    );
    let decision = r
        .finish_membership(&stamp.clone(), 102, MembershipWrite::Committed)
        .unwrap()
        .unwrap();
    assert_eq!(decision.revision, 0);
    assert_eq!(
        r.read_membership(slot, SessionMembership::phase),
        Ok(Phase::Invited)
    );
    assert!(r
        .finish_membership(&stamp, 103, MembershipWrite::Committed)
        .is_err());
    assert!(matches!(
        r.stage_membership(slot, 104, retry),
        Ok(MembershipStage::Replay { revision: 0 })
    ));
}

#[test]
fn equal_public_ids_different_issuers_and_exact_replies_survive_reinvitation() {
    let (r, slot) = setup();
    commit(&r, slot, open(&["guest", "second"]));
    let pending = r
        .read_membership(slot, |m| m.pending_invitation(&a("guest")))
        .unwrap()
        .unwrap();
    let accept = command(
        "guest",
        "open",
        0,
        MembershipAction::Reply {
            target: pending.clone(),
            reject: None,
        },
    );
    let stamp = write(&r, slot, accept.clone());
    assert!(r
        .read(slot, |s| s.permit_of(&p("guest")).is_none())
        .unwrap());
    r.precommit_membership(&stamp, 3, true).unwrap();
    r.finish_membership(&stamp, 4, MembershipWrite::Committed)
        .unwrap()
        .unwrap();
    assert_eq!(
        r.read(slot, |s| s.permit_of(&p("guest")).unwrap().epoch),
        Ok(2)
    );
    assert!(matches!(
        r.stage_membership(slot, 4, accept.clone()),
        Ok(MembershipStage::Replay { revision: 1 })
    ));
    let mut changed = accept.clone();
    changed.original.digest.push('x');
    assert!(matches!(
        r.stage_membership(slot, 4, changed),
        Err(Refusal::Conflict)
    ));
    commit(
        &r,
        slot,
        command(
            "guest",
            "leave",
            1,
            MembershipAction::Leave { target: p("guest") },
        ),
    );
    assert!(r
        .read(slot, |s| s.permit_of(&p("guest")).is_none())
        .unwrap());
    let invite = command(
        "host",
        "next",
        2,
        MembershipAction::Invite {
            invited: vec![grant("guest", 2)],
        },
    );
    assert_eq!(commit(&r, slot, invite.clone()).revision, 3);
    assert!(matches!(
        r.stage_membership(slot, 5, invite),
        Ok(MembershipStage::Replay { revision: 3 })
    ));
    let stale = command(
        "guest",
        "stale",
        3,
        MembershipAction::Reply {
            target: pending,
            reject: None,
        },
    );
    assert!(r.stage_membership(slot, 6, stale).is_err());
    commit(
        &r,
        slot,
        command("guest", "again", 3, MembershipAction::Accept),
    );
    assert_eq!(
        r.read(slot, |s| s.permit_of(&p("guest")).unwrap().epoch),
        Ok(2)
    );
}

#[test]
fn a_disconnected_appearance_can_be_reissued_once_without_stealing_a_reconnect() {
    let (r, slot) = setup_with(SessionLimits {
        participants: 2,
        ..Default::default()
    });
    commit(&r, slot, open(&["guest"]));
    commit(
        &r,
        slot,
        command("guest", "accept", 0, MembershipAction::Accept),
    );
    let issue = |revision| {
        command(
            "host",
            "reinvite",
            revision,
            MembershipAction::Invite {
                invited: vec![grant("guest", 2)],
            },
        )
    };
    let guest = p("guest");
    let device = ConnectionId::new("returned").unwrap();
    let observe = |epoch, change| {
        r.turn(slot, 4, |s| {
            s.confirm_member_appearance(&guest, epoch, change)
        })
        .unwrap()
    };
    // Neither acceptance nor the absence of a device proves a departure.
    assert!(r.stage_membership(slot, 4, issue(1)).is_err());
    assert_eq!(observe(2, AppearanceChange::Left), Err(Refusal::WrongState));
    observe(2, AppearanceChange::Joined).unwrap();
    assert_eq!(observe(1, AppearanceChange::Left), Err(Refusal::StaleEpoch));
    assert!(r.stage_membership(slot, 4, issue(1)).is_err());
    observe(2, AppearanceChange::Left).unwrap();
    let attach = || {
        r.turn(slot, 4, |s| s.attach_member(device.clone(), &guest))
            .unwrap()
    };
    let stage = write(&r, slot, issue(1));
    assert!(attach().is_err());
    r.finish_membership(&stage, 4, MembershipWrite::RolledBack)
        .unwrap();
    attach().unwrap();
    assert!(r.stage_membership(slot, 4, issue(1)).is_err());
    r.turn(slot, 4, |s| s.detach_device(&device)).unwrap();
    let decision = commit(&r, slot, issue(1));
    assert_eq!(decision.releases.len(), 1);
    assert!(attach().is_err());
    commit(
        &r,
        slot,
        command("guest", "accept-again", 2, MembershipAction::Accept),
    );
    assert_eq!(observe(2, AppearanceChange::Left), Err(Refusal::WrongState));
    assert!(r
        .stage_membership(
            slot,
            4,
            command(
                "host",
                "third",
                3,
                MembershipAction::Invite {
                    invited: vec![grant("guest", 2)],
                }
            )
        )
        .is_err());
    // Reacceptance authorizes a new device, never a retired connection ID.
    assert!(attach().is_err());
    r.turn(slot, 4, |s| {
        s.attach_member(ConnectionId::new("new-device").unwrap(), &guest)
    })
    .unwrap()
    .unwrap();
}

/// The server's own fence never waits for the journal. What the journal is
/// writing at that moment still settles, and then the end can be recorded.
#[test]
fn an_interruption_fences_at_once_while_a_write_is_outstanding() {
    use crate::membership::INTERRUPTED;
    for result in [MembershipWrite::Committed, MembershipWrite::RolledBack] {
        let (r, slot) = setup();
        commit(&r, slot, open(&["guest"]));
        commit(
            &r,
            slot,
            command("guest", "accept", 0, MembershipAction::Accept),
        );
        let role = |id| {
            command(
                "host",
                id,
                1,
                MembershipAction::Role {
                    target: p("guest"),
                    role: Role::observer(),
                },
            )
        };
        let stamp = write(&r, slot, role("listen"));
        r.precommit_membership(&stamp, 5, true).unwrap();
        let interrupt = || r.turn(slot, 6, |s| s.interrupt_member_session()).unwrap();
        let (held, _) = interrupt().unwrap();
        assert!(r.read(slot, |s| s.fenced_for_end()).unwrap());
        let id = orig(INTERRUPTED).id;
        let end = |held| {
            r.turn(slot, 7, |s| s.member_interruption_joined(held, &id))
                .unwrap()
        };
        assert_eq!(end(&held).err(), Some(Refusal::Unavailable));
        let decided = r.finish_membership(&stamp, 8, result).unwrap();
        assert_eq!(decided.is_some(), result == MembershipWrite::Committed);
        // It is still the same interruption, and nothing new can begin.
        assert!(interrupt().is_ok());
        assert!(matches!(
            r.stage_membership(slot, 8, role("again")),
            Err(Refusal::Ended | Refusal::StaleRevision)
        ));
        end(&held).unwrap();
        let reason = r
            .read_membership(slot, |m| m.ending().map(|e| e.reason.to_string()))
            .unwrap();
        assert_eq!(reason.as_deref(), Some(INTERRUPTED));
    }
}

/// The same holds when the server ends the Session because it could not give
/// its call back.
#[test]
fn a_failed_session_fences_at_once_while_a_write_is_outstanding() {
    for result in [MembershipWrite::Committed, MembershipWrite::RolledBack] {
        let (r, slot) = setup();
        commit(&r, slot, open(&["guest"]));
        let accept = command("guest", "accept", 0, MembershipAction::Accept);
        let stamp = write(&r, slot, accept);
        r.precommit_membership(&stamp, 5, true).unwrap();
        r.turn(slot, 6, |s| s.fail_member_session())
            .unwrap()
            .unwrap();
        let id = orig("consultation-end-failed").id;
        let end = || {
            r.turn(slot, 7, |s| s.member_failure_joined(&id).map(|_| ()))
                .unwrap()
        };
        assert_eq!(end(), Err(Refusal::Unavailable));
        let decided = r.finish_membership(&stamp, 8, result).unwrap();
        assert_eq!(decided.is_some(), result == MembershipWrite::Committed);
        assert!(r.read(slot, |s| s.member_session_failing()).unwrap());
        end().unwrap();
        let reason = r
            .read_membership(slot, |m| m.ending().map(|e| e.reason.to_string()))
            .unwrap();
        assert_eq!(reason.as_deref(), Some(id.as_str()));
    }
}

/// A command that had not reached the journal is refused by the fence.
#[test]
fn an_interruption_refuses_a_command_that_was_not_yet_written() {
    let (r, slot) = setup();
    commit(&r, slot, open(&["guest"]));
    let accept = command("guest", "accept", 0, MembershipAction::Accept);
    let stamp = write(&r, slot, accept);
    r.turn(slot, 2, |s| s.interrupt_member_session())
        .unwrap()
        .unwrap();
    assert!(r.precommit_membership(&stamp, 3, true).is_err());
}

#[test]
fn authority_loss_is_immediate_while_the_role_write_is_outstanding() {
    let (r, slot) = setup();
    commit(&r, slot, open(&["guest"]));
    let accepted = command("guest", "accept", 0, MembershipAction::Accept);
    commit(&r, slot, accepted.clone());
    let role = command(
        "host",
        "listen",
        1,
        MembershipAction::Role {
            target: p("guest"),
            role: Role::observer(),
        },
    );
    let stamp = write(&r, slot, role);
    let can_send = || {
        r.read(slot, |s| {
            s.permit_of(&p("guest"))
                .is_some_and(|permit| permit.may_send)
        })
        .unwrap()
    };
    assert!(can_send());
    r.precommit_membership(&stamp, 5, true).unwrap();
    assert!(can_send());
    r.finish_membership(&stamp, 5, MembershipWrite::Committed)
        .unwrap()
        .unwrap();
    assert!(!can_send());
    let promote = command(
        "host",
        "speak",
        2,
        MembershipAction::Role {
            target: p("guest"),
            role: Role::participant(),
        },
    );
    let stamp = write(&r, slot, promote);
    r.precommit_membership(&stamp, 6, true).unwrap();
    r.revoke_membership(
        slot,
        7,
        &Revocation {
            original: orig("removed").id,
            conversation: cid("c1"),
            participant: p("guest"),
            epoch: 2,
            sessions: vec![sid("s1")],
        },
    )
    .unwrap();
    assert!(r
        .read(slot, |s| s.permit_of(&p("guest")).is_none())
        .unwrap());
    assert_eq!(
        r.finish_membership(&stamp, 8, MembershipWrite::RolledBack),
        Ok(None)
    );
    assert!(matches!(
        r.stage_membership(slot, 8, accepted),
        Err(Refusal::Forbidden)
    ));
    assert!(!can_send());
}

#[test]
fn cancel_and_reject_do_not_end_the_session_until_the_writer_confirms() {
    for request in [
        command(
            "guest",
            "reject",
            0,
            MembershipAction::Reject {
                reason: "busy".into(),
            },
        ),
        command(
            "host",
            "cancel",
            0,
            MembershipAction::Cancel {
                by: p("host"),
                epoch: 1,
                reason_code: 1000,
                reason: "stop".into(),
                cancelled_at: 123,
            },
        ),
    ] {
        let (r, slot) = setup();
        commit(&r, slot, open(&["guest"]));
        let stamp = write(&r, slot, request.clone());
        r.precommit_membership(&stamp, 4, true).unwrap();
        assert_eq!(r.read(slot, Session::fenced_for_end), Ok(false));
        let decision = r
            .finish_membership(&stamp, 5, MembershipWrite::Committed)
            .unwrap()
            .unwrap();
        assert_eq!(decision.revision, 1);
        assert_eq!(r.read(slot, Session::fenced_for_end), Ok(true));
        assert!(matches!(
            r.stage_membership(slot, 6, request),
            Ok(MembershipStage::Replay { revision: 1 })
        ));
    }
}

#[test]
fn expiration_and_owner_reuse_cannot_redeem_a_stale_proposal() {
    let (r, slot) = setup();
    let stamp = write(&r, slot, open(&[]));
    assert_eq!(
        r.precommit_membership(&stamp, 100, true),
        Err(Refusal::Unavailable)
    );
    assert!(r.stage_membership(slot, 0, open(&[])).is_err());
    r.close(slot).unwrap();
    let other = r
        .open(SessionKey {
            tenant: TenantId::new("tenant").unwrap(),
            session: sid("s1"),
        })
        .unwrap();
    r.reserve_membership(other, cid("c1"), SessionLimits::default())
        .unwrap();
    let fresh = write(&r, other, open(&[]));
    assert!(r.precommit_membership(&stamp, 1, true).is_err());
    r.precommit_membership(&fresh, 2, true).unwrap();
    r.finish_membership(&fresh, 3, MembershipWrite::Committed)
        .unwrap()
        .unwrap();
    assert_eq!(
        r.read_membership(other, SessionMembership::phase),
        Ok(Phase::Accepted)
    );
}

#[test]
fn late_closure_preserves_the_fence_without_quarantining_a_newer_appearance() {
    let (r, slot) = setup();
    commit(&r, slot, open(&["guest"]));
    let request = command("guest", "accept", 0, MembershipAction::Accept);
    let stamp = write(&r, slot, request.clone());
    r.precommit_membership(&stamp, 6, true).unwrap();
    let revoked = r
        .revoke_membership(
            slot,
            7,
            &Revocation {
                original: orig("older").id,
                conversation: cid("c1"),
                participant: p("guest"),
                epoch: 1,
                sessions: vec![sid("s1")],
            },
        )
        .unwrap();
    assert!(revoked.intent.is_none());
    assert!(r
        .finish_membership(&stamp, 8, MembershipWrite::Committed)
        .unwrap()
        .is_some());
    assert_eq!(
        r.read_membership(slot, |m| (m.revision(), m.closed_epoch(&p("guest")))),
        Ok((1, 1))
    );
    assert!(matches!(
        r.stage_membership(slot, 9, request),
        Ok(MembershipStage::Replay { revision: 1 })
    ));
}

#[test]
fn a_closed_opening_grant_cannot_be_published_before_the_roster_exists() {
    let (r, slot) = setup();
    let request = open(&["guest"]);
    let stamp = write(&r, slot, request.clone());
    let revoked = r
        .revoke_membership(
            slot,
            2,
            &Revocation {
                original: orig("removed").id,
                conversation: cid("c1"),
                participant: p("guest"),
                epoch: 2,
                sessions: vec![sid("s1")],
            },
        )
        .unwrap();
    assert!(revoked.intent.is_none());
    assert_eq!(
        r.precommit_membership(&stamp, 3, true),
        Err(Refusal::Forbidden)
    );
    assert!(matches!(
        r.stage_membership(slot, 4, request),
        Err(Refusal::StaleEpoch)
    ));
    assert_eq!(
        r.read_membership(slot, SessionMembership::phase),
        Ok(Phase::Reserved)
    );
}

#[test]
fn recovery_never_installs_a_reservation_or_an_outstanding_proposal() {
    let key = SessionKey {
        tenant: TenantId::new("t").unwrap(),
        session: sid("s1"),
    };
    let runtime = Runtime::new(1, 8);
    for mode in 0..=3 {
        let result = runtime.restore_membership(
            key.clone(),
            |scratch| {
                let slot = scratch.open(key.clone()).unwrap();
                scratch.reserve_membership(slot, cid("c1"), SessionLimits::default())?;
                let authority = std::sync::Arc::new(std::sync::Mutex::new(
                    crate::membership::Conversation::restore(
                        cid("c1"),
                        a("host").identity,
                        0,
                        Default::default(),
                    ),
                ));
                scratch.bind_membership_address(slot, [1, 2, 3], &authority)?;
                if mode > 0 {
                    let stamp = write(scratch, slot, open(&["guest"]));
                    if mode > 1 {
                        scratch.precommit_membership(&stamp, 2, true)?;
                    }
                    if mode > 2 {
                        scratch.finish_membership(&stamp, 3, MembershipWrite::Committed)?;
                    }
                }
                Ok(())
            },
            |publish| publish(),
        );
        if mode < 3 {
            assert_eq!(result, Err(Refusal::Unavailable));
            assert!(runtime.resolve(&key).is_err());
        } else {
            assert_eq!(
                runtime.read_membership(result.unwrap(), SessionMembership::phase),
                Ok(Phase::Invited)
            );
        }
    }
}

#[test]
fn an_unresolved_write_blocks_withdrawal_revision_and_slot_reuse_but_never_the_fence() {
    let (r, slot) = setup();
    commit(&r, slot, open(&["guest"]));
    let stamp = write(
        &r,
        slot,
        command("guest", "accept", 0, MembershipAction::Accept),
    );
    r.precommit_membership(&stamp, 4, true).unwrap();
    r.finish_membership(&stamp, 5, MembershipWrite::Unknown)
        .unwrap();
    let revoked = Revocation {
        original: orig("withdraw").id,
        conversation: cid("c1"),
        participant: p("guest"),
        epoch: 2,
        sessions: vec![sid("s1")],
    };
    r.fence_membership(slot, 6, &revoked).unwrap();
    assert!(r.stage_withdrawal(slot, 7, &revoked).is_err());
    assert!(matches!(
        r.revoke_membership(slot, 7, &revoked),
        Err(Refusal::Unavailable)
    ));
    assert!(r.close(slot).is_err());
    assert!(r.read_membership(slot, SessionMembership::phase).is_err());
    r.finish_membership(&stamp, 8, MembershipWrite::Committed)
        .unwrap();
    assert!(r
        .read(slot, |s| s.permit_of(&revoked.participant))
        .unwrap()
        .is_none());
    let (decision, stamp) = r.stage_withdrawal(slot, 9, &revoked).unwrap();
    assert_eq!(
        r.read_membership(slot, SessionMembership::revision),
        Err(Refusal::Unavailable)
    );
    r.confirm_withdrawal(stamp, 10).unwrap();
    assert_eq!(decision.revision, 2);
    assert_eq!(r.read_membership(slot, SessionMembership::revision), Ok(2));
}

#[test]
fn physical_closure_starts_grace_at_last_flow_loss_even_when_reload_is_required() {
    let (r, slot) = setup();
    commit(&r, slot, open(&[]));
    let host = p("host");
    let connection = crate::ConnectionId::new("host-device").unwrap();
    r.turn(slot, 10, |s| {
        s.attach(connection.clone(), host.clone()).unwrap();
        let generation = s.attachment(&connection).unwrap().generation;
        assert!(s.public_flow(&connection, &host, 1, generation).unwrap());
        s.confirm_member_start("c1", "s1", 0).unwrap();
        s.roster.as_mut().unwrap().reload = true;
    })
    .unwrap();
    let revoked = Revocation {
        original: orig("withdraw").id,
        conversation: cid("c1"),
        participant: host.clone(),
        epoch: 1,
        sessions: vec![sid("s1")],
    };
    r.fence_membership(slot, 20, &revoked).unwrap();
    r.fence_membership(slot, 40, &revoked).unwrap();
    assert!(matches!(
        r.stage_withdrawal(slot, 41, &revoked),
        Err(Refusal::Unavailable)
    ));
    r.read(slot, |s| {
        assert_eq!(s.public_participants(), 0);
        assert!(s.permit_of(&host).is_none());
        let live = &s.roster.as_ref().unwrap().live;
        assert_eq!(live.grace_timer().unwrap().at, 30_020);
    })
    .unwrap();
    assert!(r.read_membership(slot, SessionMembership::phase).is_err());
}

#[test]
fn confirmed_start_survives_preview_and_leave_waits_for_the_exact_writer() {
    let (r, slot) = setup();
    commit(&r, slot, open(&["guest"]));
    commit(
        &r,
        slot,
        command("guest", "accept", 0, MembershipAction::Accept),
    );
    let role = command(
        "host",
        "demote",
        1,
        MembershipAction::Role {
            target: p("guest"),
            role: Role::observer(),
        },
    );
    let stamp = write(&r, slot, role.clone());
    assert!(!r.read_membership(slot, |m| m.started).unwrap());
    r.turn(slot, 1, |s| {
        assert_eq!(
            s.confirm_member_start("c1", "other", 1),
            Err(Refusal::WrongScope)
        );
        assert_eq!(
            s.confirm_member_start("c1", "s1", 0),
            Err(Refusal::StaleRevision)
        );
        s.confirm_member_start("c1", "s1", 1).unwrap();
        assert_eq!(
            s.confirm_member_start("c1", "s1", 1),
            Err(Refusal::WrongState)
        );
        assert!(s.permit_of(&p("guest")).unwrap().may_send);
    })
    .unwrap();
    r.precommit_membership(&stamp, 2, true).unwrap();
    r.finish_membership(&stamp, 3, MembershipWrite::Committed)
        .unwrap()
        .unwrap();
    assert!(r.read_membership(slot, |m| m.started).unwrap());
    assert!(matches!(
        r.stage_membership(slot, 4, role),
        Ok(MembershipStage::Replay { revision: 2 })
    ));
    let leave = command(
        "guest",
        "leave",
        2,
        MembershipAction::Leave { target: p("guest") },
    );
    let first = write(&r, slot, leave.clone());
    r.precommit_membership(&first, 5, true).unwrap();
    r.finish_membership(&first, 6, MembershipWrite::RolledBack)
        .unwrap();
    assert_eq!(first.0.refusal_row.get().copied(), FAILED_UPDATE);
    let second = write(&r, slot, leave.clone());
    assert!(r
        .finish_membership(&first, 7, MembershipWrite::Committed)
        .is_err());
    assert!(!r
        .read(slot, |s| s.permit_of(&p("guest")).unwrap().may_send)
        .unwrap());
    r.precommit_membership(&second, 8, true).unwrap();
    let applied = r
        .finish_membership(&second, 9, MembershipWrite::Committed)
        .unwrap()
        .unwrap();
    assert_eq!(applied.revision, 3);
    assert!(r
        .read(slot, |s| s.permit_of(&p("guest")).is_none())
        .unwrap());
    assert!(matches!(
        r.stage_membership(slot, 10, leave),
        Ok(MembershipStage::Replay { revision: 3 })
    ));
}

#[test]
fn policy_uses_the_actual_engagement_and_rejects_grace_before_reserving_a_write() {
    use connect_orchestration::typed::connection_selection::SessionEngagement;
    for codec in [false, true] {
        let (r, slot) = setup();
        commit(&r, slot, open(&[]));
        let request = |id, rev| command("host", id, rev, MembershipAction::Parameters { codec });
        let engagement = || r.read_membership(slot, |m| m.chart_engagement()).unwrap();
        assert_eq!(engagement(), SessionEngagement::Negotiating);
        commit(&r, slot, request("before-start", 0));
        assert_eq!(engagement(), SessionEngagement::Negotiating);
        let host = p("host");
        let connection = crate::ConnectionId::new("device").unwrap();
        r.turn(slot, 4, |s| {
            s.attach(connection.clone(), host.clone()).unwrap();
            let generation = s.attachment(&connection).unwrap().generation;
            assert!(s.public_flow(&connection, &host, 1, generation).unwrap());
            s.confirm_member_start("c1", "s1", 1).unwrap();
        })
        .unwrap();
        assert_eq!(engagement(), SessionEngagement::Active);
        commit(&r, slot, request("active", 1));
        r.turn(slot, 5, |s| {
            s.detach_device(&connection);
        })
        .unwrap();
        assert_eq!(engagement(), SessionEngagement::Grace);
        assert!(matches!(
            r.stage_membership(slot, 6, request("grace", 2)),
            Err(Refusal::WrongState)
        ));
        assert_eq!(r.read_membership(slot, |m| m.revision()).unwrap(), 2);
        assert!(matches!(
            r.stage_membership(slot, 7, request("active", 1)),
            Ok(MembershipStage::Replay { revision: 2 })
        ));
    }
}

/// Anybody present adds media to a running call. A codec, and everything
/// before media starts or in grace, stays with a manager.
#[test]
fn a_present_member_adds_media_only_while_the_call_runs() {
    let (r, slot) = setup();
    commit(&r, slot, open(&["guest", "pending"]));
    commit(
        &r,
        slot,
        command("guest", "accept", 0, MembershipAction::Accept),
    );
    let adds = |who, id, rev| {
        let action = MembershipAction::Parameters { codec: false };
        command(who, id, rev, action)
    };
    let refused = |request, expected| {
        let answer = r.stage_membership(slot, 6, request);
        assert!(matches!(answer, Err(e) if e == expected));
    };
    refused(adds("guest", "early", 1), Refusal::Forbidden);

    let host = p("host");
    let connection = crate::ConnectionId::new("device").unwrap();
    r.turn(slot, 4, |s| {
        s.attach(connection.clone(), host.clone()).unwrap();
        let generation = s.attachment(&connection).unwrap().generation;
        assert!(s.public_flow(&connection, &host, 1, generation).unwrap());
        s.confirm_member_start("c1", "s1", 1).unwrap();
    })
    .unwrap();
    for who in ["pending", "stranger"] {
        refused(adds(who, "not-present", 1), Refusal::Forbidden);
    }
    let codec = MembershipAction::Parameters { codec: true };
    refused(command("guest", "codec", 1, codec), Refusal::Forbidden);

    let added = commit(&r, slot, adds("guest", "screen", 1));
    assert_eq!(added.revision, 2);
    assert!(added.effects.is_empty() && added.releases.is_empty());
    // Its own sender repeats it without being a manager.
    let replay = || r.stage_membership(slot, 7, adds("guest", "screen", 1));
    assert!(matches!(
        replay(),
        Ok(MembershipStage::Replay { revision: 2 })
    ));

    r.turn(slot, 8, |s| s.detach_device(&connection)).unwrap();
    refused(adds("guest", "grace", 2), Refusal::Forbidden);
    refused(adds("host", "grace", 2), Refusal::WrongState);
    assert!(matches!(
        replay(),
        Ok(MembershipStage::Replay { revision: 2 })
    ));
}

#[test]
fn a_member_who_left_adds_nothing_to_the_running_call() {
    let (r, slot) = setup();
    commit(&r, slot, open(&["guest"]));
    commit(
        &r,
        slot,
        command("guest", "accept", 0, MembershipAction::Accept),
    );
    let host = p("host");
    let connection = crate::ConnectionId::new("device").unwrap();
    r.turn(slot, 4, |s| {
        s.attach(connection.clone(), host.clone()).unwrap();
        let generation = s.attachment(&connection).unwrap().generation;
        assert!(s.public_flow(&connection, &host, 1, generation).unwrap());
        s.confirm_member_start("c1", "s1", 1).unwrap();
    })
    .unwrap();
    let leave = MembershipAction::Leave { target: p("guest") };
    commit(&r, slot, command("guest", "leave", 1, leave));
    let action = MembershipAction::Parameters { codec: false };
    assert!(matches!(
        r.stage_membership(slot, 6, command("guest", "late", 2, action)),
        Err(Refusal::Forbidden)
    ));
}

fn paired(r: &Runtime, slot: SlotRef, guests: &[&str]) -> (MembershipStamp, MembershipStage) {
    let stamp = write(r, slot, open(guests));
    let consent = r
        .stage_consultation_accept(
            &stamp,
            1,
            command("guest", "accept", 0, MembershipAction::Accept),
        )
        .unwrap();
    (stamp, consent)
}

#[test]
fn an_opening_and_its_one_acceptance_publish_from_one_writer_job() {
    let (r, slot) = setup();
    let (stamp, consent) = paired(&r, slot, &["guest"]);
    let MembershipStage::Write {
        stamp: second,
        intent,
    } = consent
    else {
        panic!("expected the acceptance")
    };
    assert_eq!((intent.base_revision, intent.revision), (0, 1));
    assert!(matches!(intent.fact, Fact::InvitationAccepted { .. }));
    // Nothing is visible before the one job is confirmed.
    assert_eq!(
        r.read_membership(slot, |m| m.phase()).unwrap(),
        Phase::Reserved
    );
    r.precommit_membership(&stamp, 2, true).unwrap();
    let opened = r
        .finish_membership(&stamp, 3, MembershipWrite::Committed)
        .unwrap()
        .unwrap();
    assert_eq!(opened.revision, 0);
    assert_eq!(second.confirmed_consultation_accept().unwrap().revision, 1);
    assert_eq!(
        r.read_membership(slot, |m| (m.phase(), m.revision()))
            .unwrap(),
        (Phase::Accepted, 1)
    );
    // The second ticket owns no job of its own.
    assert_eq!(
        r.finish_membership(&second, 4, MembershipWrite::Committed),
        Err(Refusal::Unavailable)
    );
}

#[test]
fn a_rolled_back_opening_takes_its_paired_acceptance_with_it() {
    let (r, slot) = setup();
    let (stamp, _consent) = paired(&r, slot, &["guest"]);
    r.finish_membership(&stamp, 2, MembershipWrite::RolledBack)
        .unwrap();
    assert_eq!(
        r.read_membership(slot, |m| m.phase()).unwrap(),
        Phase::Reserved
    );
    // The same opening can be staged again: nothing of the pair was kept.
    write(&r, slot, open(&["guest"]));
}

#[test]
fn an_opening_pairs_only_with_its_single_invitee() {
    let (r, slot) = setup();
    let stamp = write(&r, slot, open(&["guest", "other"]));
    assert_eq!(
        r.stage_consultation_accept(
            &stamp,
            1,
            command("guest", "accept", 0, MembershipAction::Accept),
        )
        .unwrap_err(),
        Refusal::WrongScope
    );
    r.finish_membership(&stamp, 2, MembershipWrite::RolledBack)
        .unwrap();
    let stamp = write(&r, slot, open(&["guest"]));
    for (who, revision) in [("host", 0), ("stranger", 0), ("guest", 1)] {
        assert!(r
            .stage_consultation_accept(
                &stamp,
                1,
                command(who, "accept", revision, MembershipAction::Accept),
            )
            .is_err());
    }
}

#[test]
fn acceptance_publication_requires_the_original_invite_and_a_matching_commit() {
    let mut live = SessionMembership::new(cid("c1"), sid("s1"), SessionLimits::default());
    let mut routes = Session::new(4);
    live.open(
        &mut routes,
        &orig("open"),
        grant("host", 1),
        vec![grant("guest", 2)],
    )
    .unwrap();
    let (mut staged, mut scratch) = live.preview(&routes).unwrap();
    let Answer::Applied(answer) = staged
        .accept(&mut scratch, &orig("reply"), &a("guest"), Some(0))
        .unwrap()
    else {
        panic!("expected a new acceptance");
    };
    let intent = answer.intent.unwrap();
    assert!(staged.confirm_acceptance(&live, &intent, false).is_err());
    let mut foreign = intent.clone();
    foreign.session = Some(sid("other"));
    assert!(staged.confirm_acceptance(&live, &foreign, true).is_err());
    let mut swapped = intent.clone();
    let Fact::InvitationAccepted { source, .. } = &mut swapped.fact else {
        panic!()
    };
    *source = Arc::new(source.as_ref().clone());
    assert!(staged.confirm_acceptance(&live, &swapped, true).is_err());
    let mut stale = intent.clone();
    let Fact::InvitationAccepted {
        session_accepted, ..
    } = &mut stale.fact
    else {
        panic!()
    };
    *session_accepted = false;
    assert!(staged.confirm_acceptance(&live, &stale, true).is_err());
    assert_eq!(live.phase, Phase::Invited);
    staged.confirm_acceptance(&live, &intent, true).unwrap();
}

#[test]
fn interrupt_after_the_first_acceptance_write_never_reopens_routes() {
    for result in [MembershipWrite::Committed, MembershipWrite::RolledBack] {
        let (r, slot) = setup();
        commit(&r, slot, open(&["guest"]));
        let stamp = write(
            &r,
            slot,
            command("guest", "accept", 0, MembershipAction::Accept),
        );
        r.precommit_membership(&stamp, 5, true).unwrap();
        let (held, _) = r
            .turn(slot, 6, |s| s.interrupt_member_session())
            .unwrap()
            .unwrap();
        let decided = r.finish_membership(&stamp, 7, result).unwrap();
        assert_eq!(decided.is_some(), result == MembershipWrite::Committed);
        assert!(r.read(slot, |s| s.fenced_for_end()).unwrap());
        assert!(!r
            .read_membership(slot, |m| m.permits(&p("guest"), Permission::Send))
            .unwrap());
        r.turn(slot, 8, |s| {
            s.member_interruption_joined(&held, &orig(crate::membership::INTERRUPTED).id)
        })
        .unwrap()
        .unwrap();
    }
}

const FAILED_UPDATE: Option<&str> = Some("ORCH-SESSION-UPDATE/failed");

#[test]
fn rejected_reservation_retires_the_exact_role_preview_before_the_receipt() {
    let (r, slot) = setup();
    commit(&r, slot, open(&["guest"]));
    commit(
        &r,
        slot,
        command("guest", "accept", 0, MembershipAction::Accept),
    );
    let mut request = command(
        "host",
        "demote",
        1,
        MembershipAction::Role {
            target: p("guest"),
            role: Role::observer(),
        },
    );
    request.deadline = 8;
    let refused = write(&r, slot, request);
    assert_eq!(refused.0.refusal_row.get(), None);
    assert!(matches!(
        r.reserve_membership_commit(&refused, 8),
        Err(Refusal::Unavailable)
    ));
    assert_eq!(refused.0.refusal_row.get().copied(), FAILED_UPDATE);
    assert_eq!(
        r.finish_membership(&refused, 9, MembershipWrite::RolledBack),
        Err(Refusal::Unavailable)
    );
    assert_eq!(r.read_membership(slot, |m| m.revision()), Ok(1));
    assert!(r
        .read(slot, |s| s.permit_of(&p("guest")).unwrap().may_send)
        .unwrap());
}

#[test]
fn expiry_and_dropped_queue_retire_only_their_unsubmitted_updates() {
    let (r, slot) = setup();
    commit(&r, slot, open(&[]));
    let mut request = command(
        "host",
        "policy",
        0,
        MembershipAction::Parameters { codec: false },
    );
    request.deadline = 8;
    let old = write(&r, slot, request.clone());
    request.deadline = 100;
    let MembershipStage::Write { stamp: next, .. } = r.stage_membership(slot, 8, request).unwrap()
    else {
        panic!("expected replacement")
    };
    assert_eq!(old.0.refusal_row.get().copied(), FAILED_UPDATE);
    assert_eq!(
        r.finish_membership(&old, 9, MembershipWrite::Unknown),
        Err(Refusal::Unavailable)
    );
    assert_eq!(next.0.refusal_row.get(), None);
    assert!(r
        .finish_membership(&next, 10, MembershipWrite::Unknown)
        .unwrap()
        .is_none());
    assert_eq!(next.0.refusal_row.get().copied(), FAILED_UPDATE);
    assert_eq!(r.read_membership(slot, |m| m.revision()), Ok(0));
}

#[test]
fn only_a_definite_rollback_can_retire_a_submitted_policy_update() {
    let (r, slot) = setup();
    commit(&r, slot, open(&[]));
    let request = command(
        "host",
        "policy",
        0,
        MembershipAction::Parameters { codec: true },
    );
    let first = write(&r, slot, request.clone());
    let (other, other_slot) = setup();
    commit(&other, other_slot, open(&[]));
    let foreign = write(&other, other_slot, request.clone());
    assert_eq!(first.slot(), foreign.slot());
    assert_eq!(first.original(), foreign.original());
    assert_eq!(
        r.finish_membership(&foreign, 2, MembershipWrite::RolledBack),
        Err(Refusal::Unavailable)
    );
    assert_eq!(foreign.0.refusal_row.get(), None);
    assert_eq!(first.0.refusal_row.get(), None);
    r.precommit_membership(&first, 2, true).unwrap();
    assert!(r
        .finish_membership(&first, 3, MembershipWrite::Unknown)
        .unwrap()
        .is_none());
    assert!(r.stage_membership(slot, 4, request.clone()).is_err());
    assert_eq!(first.0.refusal_row.get(), None);
    assert!(r
        .finish_membership(&first, 5, MembershipWrite::RolledBack)
        .unwrap()
        .is_none());
    assert_eq!(first.0.refusal_row.get().copied(), FAILED_UPDATE);
    let next = write(&r, slot, request);
    assert!(r
        .finish_membership(&first, 6, MembershipWrite::RolledBack)
        .is_err());
    assert_eq!(next.0.refusal_row.get(), None);
    r.precommit_membership(&next, 7, true).unwrap();
    assert_eq!(
        r.finish_membership(&next, 8, MembershipWrite::Committed)
            .unwrap()
            .unwrap()
            .revision,
        1
    );
    assert_eq!(next.0.refusal_row.get(), None);
}

#[test]
fn denied_group_check_is_not_a_rollback_witness_for_a_reserved_update() {
    let (r, slot) = setup();
    commit(&r, slot, open(&[]));
    let request = command(
        "host",
        "policy",
        0,
        MembershipAction::Parameters { codec: false },
    );
    let stamp = write(&r, slot, request.clone());
    let check = r.reserve_membership_commit(&stamp, 4).unwrap();
    assert_eq!(check(5, false), Err(Refusal::Forbidden));
    assert_eq!(
        r.finish_membership(&stamp, 6, MembershipWrite::Unknown),
        Err(Refusal::Unavailable)
    );
    assert_eq!(stamp.0.refusal_row.get(), None);
    assert!(matches!(
        r.stage_membership(slot, 7, request),
        Err(Refusal::Unavailable)
    ));
}

/// "host" talks with "guest" and "other"; Core has just made "guest" the one
/// who speaks for the host.
fn switched_call() -> (Runtime, SlotRef, MembershipRequest) {
    let (r, slot) = setup();
    commit(&r, slot, open(&["guest", "other"]));
    for (revision, who) in ["guest", "other"].into_iter().enumerate() {
        let id = format!("accept-{who}");
        let accept = command(who, &id, revision as u64, MembershipAction::Accept);
        commit(&r, slot, accept);
    }
    let handoff = Some((
        p("guest"),
        2,
        Role::new("speaker").unwrap(),
        p("host"),
        1,
        false,
    ));
    let record = MembershipAction::ConfirmTopology {
        handoff,
        reservation: None,
    };
    (r, slot, command("host", "topology_handoff", 2, record))
}

fn permitted(r: &Runtime, slot: SlotRef) -> Vec<String> {
    let mut people: Vec<_> = r
        .read(slot, |s| {
            s.permits().map(|(id, _)| id.as_str().to_owned()).collect()
        })
        .unwrap();
    people.sort();
    people
}

#[test]
fn a_removal_neither_undoes_nor_waits_for_the_record_of_a_finished_handoff() {
    for removed_first in [true, false] {
        let (r, slot, record) = switched_call();
        let revoked = Revocation {
            original: orig("withdraw").id,
            conversation: cid("c1"),
            participant: p("guest"),
            epoch: 2,
            sessions: vec![sid("s1")],
        };
        let fence = || {
            r.fence_membership(slot, 2, &revoked).unwrap();
            assert_eq!(permitted(&r, slot), ["host", "other"]);
        };
        if removed_first {
            fence();
        }
        let stamp = write(&r, slot, record);
        let check = r.reserve_membership_commit(&stamp, 2).unwrap();
        if !removed_first {
            fence();
        }
        check(2, true).unwrap();
        let recorded = r
            .finish_membership(&stamp, 3, MembershipWrite::Committed)
            .unwrap()
            .unwrap();
        assert_eq!(recorded.revision, 3);
        // The record still names the removed person and gives them nothing.
        assert_eq!(permitted(&r, slot), ["host", "other"]);
        let (removal, stamp) = r.stage_withdrawal(slot, 4, &revoked).unwrap();
        r.confirm_withdrawal(stamp, 5).unwrap();
        assert_eq!(removal.revision, 4);
        assert_eq!(permitted(&r, slot), ["host", "other"]);
    }
}

#[test]
fn a_removal_still_stops_every_other_change_of_the_roster() {
    let (r, slot, _) = switched_call();
    r.fence_membership(
        slot,
        2,
        &Revocation {
            original: orig("withdraw").id,
            conversation: cid("c1"),
            participant: p("guest"),
            epoch: 2,
            sessions: vec![sid("s1")],
        },
    )
    .unwrap();
    let plain = MembershipAction::ConfirmTopology {
        handoff: None,
        reservation: None,
    };
    let leave = MembershipAction::Leave { target: p("other") };
    for (id, action) in [("topology_plain", plain), ("leave", leave)] {
        assert!(matches!(
            r.stage_membership(slot, 3, command("other", id, 2, action)),
            Err(Refusal::Unavailable)
        ));
    }
}

#[test]
fn an_end_that_waits_for_a_record_silences_everybody_at_once() {
    let (r, slot, record) = switched_call();
    let device = crate::ConnectionId::new("host-device").unwrap();
    r.turn(slot, 2, |s| s.attach(device, p("host")).unwrap())
        .unwrap();
    let effects = r.hush_membership(slot, 2, &a("guest"), None).unwrap();
    assert!(!effects.is_empty());
    assert!(permitted(&r, slot).is_empty());
    // A second end finds nobody left to silence.
    assert!(r
        .hush_membership(slot, 2, &a("host"), None)
        .unwrap()
        .is_empty());
    commit(&r, slot, record);
    assert!(permitted(&r, slot).is_empty(), "the record gave sound back");
    commit(
        &r,
        slot,
        command(
            "guest",
            "end",
            3,
            MembershipAction::End {
                reason_code: 200,
                reason: "ended".into(),
            },
        ),
    );
    assert!(permitted(&r, slot).is_empty());
}

#[test]
fn a_leave_that_waits_for_a_record_silences_its_person_only() {
    let (r, slot, record) = switched_call();
    let other = p("other");
    let hush = |who: &str, target| r.hush_membership(slot, 2, &a(who), Some(target));
    assert_eq!(hush("guest", &other).err(), Some(Refusal::Forbidden));
    assert_eq!(permitted(&r, slot), ["guest", "host", "other"]);
    hush("other", &other).unwrap();
    assert_eq!(permitted(&r, slot), ["guest", "host"]);
    commit(&r, slot, record);
    assert_eq!(permitted(&r, slot), ["guest", "host"]);
}

/// The record of the leave fails, and other changes go on. The person stays
/// silent until a departure is recorded. Invited again in the same membership
/// epoch, they are heard again.
#[test]
fn a_leave_whose_record_fails_stays_silent_and_a_recorded_one_lets_the_person_return() {
    let (r, slot, record) = switched_call();
    let other = p("other");
    r.hush_membership(slot, 2, &a("other"), Some(&other))
        .unwrap();
    commit(&r, slot, record);
    let leave = |id| {
        command(
            "other",
            id,
            3,
            MembershipAction::Leave { target: p("other") },
        )
    };
    let stage = write(&r, slot, leave("leave"));
    r.finish_membership(&stage, 4, MembershipWrite::RolledBack)
        .unwrap();
    assert_eq!(
        permitted(&r, slot),
        ["guest", "host"],
        "the failure gave sound back"
    );
    let role = MembershipAction::Role {
        target: p("guest"),
        role: Role::observer(),
    };
    commit(&r, slot, command("host", "listen", 3, role));
    assert_eq!(
        permitted(&r, slot),
        ["guest", "host"],
        "another change gave sound back"
    );
    let leave = MembershipAction::Leave { target: p("other") };
    commit(&r, slot, command("other", "leave-again", 4, leave));
    assert_eq!(permitted(&r, slot), ["guest", "host"]);
    let invited = vec![grant("other", 2)];
    commit(
        &r,
        slot,
        command("host", "return", 5, MembershipAction::Invite { invited }),
    );
    assert_eq!(permitted(&r, slot), ["guest", "host"]);
    commit(
        &r,
        slot,
        command("other", "accept-return", 6, MembershipAction::Accept),
    );
    assert_eq!(permitted(&r, slot), ["guest", "host", "other"]);
}

mod fence;
mod outside;
