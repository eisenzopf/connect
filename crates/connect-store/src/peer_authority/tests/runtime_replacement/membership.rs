//! The lookup is made while the foreground writer is occupied and the SQL
//! authorizer is disabled nowhere. Only changes made under real custody count.
use super::*;
use crate::runtime_membership::Generation;

pub(super) fn change(
    f: &Fixture,
    original: &RuntimeReplacement,
    action: impl FnOnce(&rusqlite::Connection),
) {
    let scopes = f
        .store
        .stable_authority(&wait(), || {
            let c = f.store.connection()?;
            crate::authority_admission::conversation_scopes(
                &c,
                &original.conversation,
                AuthorityMode::Write,
            )
        })
        .unwrap();
    let c = f.store.connection_with_authority(&scopes).unwrap();
    action(&c);
}

fn generation(f: &Fixture, original: &RuntimeReplacement) -> Generation {
    let owner = f.store.require_runtime_owner().unwrap();
    let actor = f.store.revalidate(&f.user).unwrap();
    let _held = f.store.connection().unwrap();
    owner
        .memberships
        .permit(&actor, original)
        .unwrap()
        .expect("active, loaded original")
}

fn allowed(f: &Fixture, original: &RuntimeReplacement) -> bool {
    let claim = claim(original, false);
    let mut req = f.request.clone();
    req.command = PeerCommand::Operation(claim.clone());
    let signed = f
        .store
        .admit_runtime_peer(&req, &wait(), original)
        .is_ok_and(|g| g.current());
    let bearer = f
        .store
        .admit_runtime_operation(&f.user, crate::now() + 60, &claim, original, &wait())
        .is_ok_and(|g| g.current());
    assert_eq!(signed, bearer, "the two transports must agree");
    signed
}

#[test]
fn rollback_preserves_but_commit_fences_before_the_writer_returns() {
    let (f, original) = setup();
    let prior = generation(&f, &original);
    let owner = f.store.require_runtime_owner().unwrap();
    let actor = f.store.revalidate(&f.user).unwrap();
    let remove =
        "DELETE FROM resource_audiences WHERE kind='session' AND id=?1 AND participant_id=?2";
    change(&f, &original, |c| {
        let tx = c.unchecked_transaction().unwrap();
        assert_eq!(
            tx.execute(remove, params![original.session, original.participant])
                .unwrap(),
            1
        );
        tx.rollback().unwrap();
        assert!(prior.current());
    });
    assert!(prior.current() && allowed(&f, &original));
    change(&f, &original, |c| {
        assert_eq!(
            c.execute(remove, params![original.session, original.participant])
                .unwrap(),
            1
        );
        assert!(
            !prior.current(),
            "old grant still usable under committed writer"
        );
        let denied = owner.memberships.permit(&actor, &original).err().unwrap();
        assert_eq!(
            denied.code, "authority-busy",
            "no historical fallback under a dirty generation"
        );
    });
    assert!(!allowed(&f, &original));
    change(&f, &original, |c| {
        c.execute("INSERT INTO resource_audiences(kind,id,conversation_id,participant_id,membership_epoch) VALUES('session',?1,?2,?3,?4)",
        params![original.session,original.conversation,original.participant,original.epoch]).unwrap();
    });
    assert!(allowed(&f, &original));
    assert!(generation(&f, &original).current());
    assert!(
        !prior.current(),
        "revocation and regrant never revive held credentials"
    );
}

#[test]
fn first_session_after_startup_is_indexed_and_does_not_evict_an_unrelated_grant() {
    let (f, first) = setup();
    let before = generation(&f, &first);
    let (cid, sid, peer) = super::super::session_decisions::invitation(&f, "another");
    let participant =
        crate::audience::member(&f.store.connection().unwrap(), &f.identity, &cid, true).unwrap();
    let next = RuntimeReplacement {
        conversation: cid,
        session: sid,
        retained_owner: peer,
        participant: participant.participant_id,
        epoch: participant.membership_epoch,
        ..first
    };
    assert!(before.current());
    assert!(generation(&f, &next).current());
    assert!(allowed(&f, &next));
    change(&f, &next, |c| {
        c.execute("UPDATE session_participants SET role='observer' WHERE session_id=?1 AND participant_id=?2",params![next.session,next.participant]).unwrap();
    });
    assert!(before.current(), "only changed graph reloaded");
    assert!(allowed(&f, &next));
    assert_no_legacy(&f);
}

#[test]
fn actor_revocation_and_rejoin_cannot_reuse_the_original_epoch() {
    let (f, original) = setup();
    let generation = generation(&f, &original);
    change(&f, &original, |c| {
        c.execute(
            "UPDATE participants SET active=0 WHERE participant_id=?1",
            [&original.participant],
        )
        .unwrap();
    });
    assert!(!generation.current() && !allowed(&f, &original));
    change(&f, &original, |c| {
        c.execute("UPDATE participants SET active=1,membership_epoch=membership_epoch+1 WHERE participant_id=?1",[&original.participant]).unwrap();
    });
    assert!(
        !allowed(&f, &original),
        "same identity but different membership epoch"
    );
}

#[test]
fn terminal_history_is_authorized_independently_of_current_devices() {
    let (f, original) = setup();
    let prior = generation(&f, &original);
    change(&f, &original, |c| {
        c.execute(
            "UPDATE sessions SET state='ended' WHERE id=?1",
            [&original.session],
        )
        .unwrap();
    });
    assert!(!prior.current());
    assert!(allowed(&f, &original));
    change(&f, &original, |c| {
        c.execute(
            "UPDATE participants SET active=0 WHERE participant_id=?1",
            [&original.participant],
        )
        .unwrap();
    });
    assert!(!allowed(&f, &original));
}

#[test]
fn startup_over_capacity_publishes_nothing_and_a_later_valid_load_recovers() {
    let (mut f, original) = unloaded();
    let _other = super::super::session_decisions::invitation(&f, "other");
    assert!(
        !allowed(&f, &original),
        "unloaded graph must not consult cold history"
    );
    let limits = f.store.limits().clone();
    Arc::get_mut(&mut f.store).unwrap().limits.sessions = 1;
    assert_eq!(
        f.store.load_runtime_memberships().unwrap_err().code,
        "capacity-exceeded"
    );
    assert!(!allowed(&f, &original), "no partially published Session");
    Arc::get_mut(&mut f.store).unwrap().limits = Limits {
        participants: 1,
        ..limits.clone()
    };
    assert_eq!(
        f.store.load_runtime_memberships().unwrap_err().code,
        "capacity-exceeded"
    );
    Arc::get_mut(&mut f.store).unwrap().limits = limits;
    f.store.load_runtime_memberships().unwrap();
    let first = generation(&f, &original);
    f.store.load_runtime_memberships().unwrap();
    assert!(
        first.current() && allowed(&f, &original),
        "idempotent activation"
    );
}

#[test]
fn joined_handle_updates_are_seen_by_the_runtime_without_a_second_installation() {
    let (f, original) = setup();
    let owner = f.store.require_runtime_owner().unwrap();
    let joined =
        Store::open_with_ownership(f.store.path(), f.store.limits().clone(), &owner).unwrap();
    let current = generation(&f, &original);
    let writer = joined
        .stable_authority(&wait(), || {
            let c = joined.connection()?;
            crate::authority_admission::conversation_scopes(
                &c,
                &original.conversation,
                AuthorityMode::Write,
            )
        })
        .unwrap();
    let c = joined.connection_with_authority(&writer).unwrap();
    assert_eq!(
        c.execute(
            "UPDATE participants SET active=0 WHERE participant_id=?1",
            [&original.participant]
        )
        .unwrap(),
        1
    );
    assert!(!current.current());
    drop(c);
    drop(writer);
    assert!(!allowed(&f, &original));
}

#[test]
fn overflow_suppresses_active_duplicates_and_requires_a_positive_terminal_observation() {
    let (f, original) = setup();
    let candidates = || {
        let _held = f.store.connection().unwrap();
        let mut ids = vec!["missing".to_owned(), original.session.clone()];
        f.store.retain_unindexed_sessions(&mut ids).unwrap();
        ids
    };
    assert_eq!(candidates(), ["missing"]);
    change(&f, &original, |c| {
        c.execute(
            "UPDATE sessions SET state='ended' WHERE id=?1",
            [&original.session],
        )
        .unwrap();
    });
    assert_eq!(candidates(), ["missing", &original.session]);
    assert_eq!(
        f.store.reconnect_observation("missing").unwrap(),
        (crate::Reconnect::Idle, None)
    );
    assert_eq!(
        f.store.reconnect_observation(&original.session).unwrap(),
        (crate::Reconnect::Idle, Some(original.conversation))
    );
}

#[test]
fn a_role_change_wakes_only_the_frozen_membership_generation() {
    use std::{
        future::Future,
        pin::pin,
        task::{Context, Waker},
    };
    let (f, original) = setup();
    let before = generation(&f, &original);
    let mut cx = Context::from_waker(Waker::noop());
    let mut waiting = pin!(before.invalidated());
    assert!(waiting.as_mut().poll(&mut cx).is_pending());
    change(&f, &original, |c| {
        assert_eq!(c.execute("UPDATE session_participants SET role='observer' WHERE session_id=?1 AND participant_id=?2",
            params![original.session,original.participant]).unwrap(),1);
        assert!(!before.current());
        assert!(waiting.poll(&mut cx).is_ready());
    });
    let after = generation(&f, &original);
    assert!(after.current() && !before.current());
    assert!(pin!(after.invalidated()).poll(&mut cx).is_pending());
    assert!(pin!(before.invalidated()).poll(&mut cx).is_ready());
}
