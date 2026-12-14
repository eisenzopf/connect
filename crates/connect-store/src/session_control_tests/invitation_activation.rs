use super::*;

const SID: &str = "main-session";

#[test]
fn two_waiters_share_the_owner_and_a_failed_refresh_cannot_activate_either() {
    use crate::media_authorization::established::Key;
    let f = Fixture::new();
    f.apply(0, f.invite());
    f.store.load_runtime_memberships().unwrap();
    let owner = f.store.require_runtime_owner().unwrap();
    let source = invitation_sources(&f, "invite").remove(0);
    let notify_a = Arc::new(Wakes::default());
    let notify_b = Arc::new(Wakes::default());
    let waker_a = Waker::from(notify_a.clone());
    let waker_b = Waker::from(notify_b.clone());
    let mut cx_a = Context::from_waker(&waker_a);
    let mut cx_b = Context::from_waker(&waker_b);
    let mut a = pin!(source.watch(SID).unwrap().invalidated());
    let mut b = pin!(source.watch(SID).unwrap().invalidated());
    let in_flight = source.watch(SID).unwrap();
    assert!(in_flight.current());
    {
        let c = f.store.connection().unwrap();
        assert!(a.as_mut().poll(&mut cx_a).is_pending());
        assert!(b.as_mut().poll(&mut cx_b).is_pending());
        let mut pending = Default::default();
        owner
            .memberships
            .suspend(
                &std::collections::BTreeSet::from([Key::new("session", SID, None)]),
                &mut pending,
            )
            .unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(notify_a.0.load(Ordering::Relaxed), 0);
        assert_eq!(notify_b.0.load(Ordering::Relaxed), 0);
        // Same clean=false path as an unresolved Store writer. Neither
        // waiter may perform a second load beside the installation owner.
        owner.memberships.settle(&c, pending, false);
        assert_eq!(notify_a.0.load(Ordering::Relaxed), 1);
        assert_eq!(notify_b.0.load(Ordering::Relaxed), 1);
        assert!(a.as_mut().poll(&mut cx_a).is_ready());
        assert!(b.as_mut().poll(&mut cx_b).is_ready());
        assert!(source.watch(SID).is_none());
    }
    assert!(f
        .store
        .session_invitation_cancellation_template(&source)
        .unwrap()
        .is_none());
    assert_eq!(
        f.store.session_invitation_resolution(&source).unwrap(),
        None
    );
    // A later successful owner turn may install a new generation.
    assert!(in_flight.committed().is_none());
    f.apply(
        0,
        f.request(
            "role-after-withdrawal",
            Some(0),
            Action::Role {
                participant_id: source.target_participant_id().into(),
                role: "observer".into(),
            },
        ),
    );
    let restored = source.watch(SID).unwrap();
    assert!(restored.current());
    assert!(
        !in_flight.current(),
        "an old physical reply cannot use the new owner"
    );
    owner.retire();
    assert!(!restored.current());
    assert!(source.watch(SID).is_none());
    assert!(f.store.session_invitation_resolution(&source).is_err());
}

fn decline(f: &Fixture, revision: u64) {
    f.apply(
        1,
        f.request(
            &format!("decline-{revision}"),
            Some(revision),
            Action::Reject {
                reason_code: 486,
                reason: "busy".into(),
            },
        ),
    );
}

fn reinvite(f: &Fixture, revision: u64) -> crate::SessionInvitationSource {
    let id = format!("again-{revision}");
    let mut next = f.request(&id, Some(revision), f.invite().action);
    if let Action::Invite { participants, .. } = &mut next.action {
        *participants = vec![f.pids[1].clone()];
    }
    f.apply(0, next);
    invitation_sources(f, &id).remove(0)
}

#[test]
fn only_the_original_target_wakes_and_loss_cannot_follow_a_same_epoch_reinvite() {
    let f = Fixture::new();
    f.store.load_runtime_memberships().unwrap();
    f.apply(0, f.invite());
    let sources = invitation_sources(&f, "invite");
    let first = sources
        .iter()
        .find(|s| s.target_identity_id() == f.ids[1])
        .unwrap();
    let other = sources
        .iter()
        .find(|s| s.target_identity_id() == f.ids[2])
        .unwrap();
    let calls = Arc::new(Wakes::default());
    let waker = Waker::from(calls.clone());
    let mut cx = Context::from_waker(&waker);
    let original = first.watch(SID).unwrap();
    let mut resolved = pin!(original.invalidated());
    let mut unrelated = pin!(other.watch(SID).unwrap().invalidated());
    assert!(resolved.as_mut().poll(&mut cx).is_pending());
    assert!(unrelated.as_mut().poll(&mut cx).is_pending());

    f.apply(
        0,
        f.request(
            "role",
            Some(0),
            Action::Role {
                participant_id: first.target_participant_id().into(),
                role: "observer".into(),
            },
        ),
    );
    assert_eq!(calls.0.load(Ordering::Relaxed), 0);
    let cancel = |rev| {
        f.request(
            "cancel",
            Some(rev),
            Action::Cancel {
                reason_code: 487,
                reason: "stop".into(),
            },
        )
    };
    f.store
        .connection()
        .unwrap()
        .execute_batch(
            "CREATE TRIGGER fail_after_presence AFTER UPDATE OF state ON session_participants
         WHEN OLD.state='invited' AND NEW.state='left'
         BEGIN SELECT RAISE(ABORT,'rollback changed presence'); END",
        )
        .unwrap();
    assert_eq!(
        f.store
            .execute(
                &f.keys[0],
                &Operation::SessionControl { request: cancel(1) }
            )
            .unwrap_err()
            .code,
        "storage-unavailable"
    );
    f.store
        .connection()
        .unwrap()
        .execute_batch("DROP TRIGGER fail_after_presence")
        .unwrap();
    assert!(f
        .store
        .session_invitation_cancellation_template(first)
        .unwrap()
        .is_none());
    assert_eq!(
        calls.0.load(Ordering::Relaxed),
        0,
        "rollback woke a waiting route"
    );
    assert!(resolved.as_mut().poll(&mut cx).is_pending());
    assert!(unrelated.as_mut().poll(&mut cx).is_pending());

    decline(&f, 1);
    assert_eq!(calls.0.load(Ordering::Relaxed), 1);
    assert!(resolved.as_mut().poll(&mut cx).is_ready());
    assert!(unrelated.as_mut().poll(&mut cx).is_pending());
    assert!(first.watch(SID).is_none());
    let newer = reinvite(&f, 2);
    assert_ne!(newer.invitation_id(), first.invitation_id());
    assert_eq!(
        newer.target_membership_epoch(),
        first.target_membership_epoch()
    );
    assert!(first.watch(SID).is_none());
    let held = newer.watch(SID).unwrap();
    let mut replacement = pin!(held.invalidated());
    assert!(replacement.as_mut().poll(&mut cx).is_pending());
    assert_eq!(calls.0.load(Ordering::Relaxed), 1);

    f.apply(0, cancel(3));
    assert_eq!(calls.0.load(Ordering::Relaxed), 3);
    assert!(unrelated.as_mut().poll(&mut cx).is_ready());
    assert!(replacement.as_mut().poll(&mut cx).is_ready());
    assert!(original.committed().is_none());
    assert_eq!(
        held.committed(),
        f.store
            .session_invitation_resolution(&newer)
            .unwrap()
            .as_ref()
    );
    assert!(f
        .store
        .session_invitation_cancellation_template(first)
        .unwrap()
        .is_none());
    assert!(f
        .store
        .session_invitation_cancellation_template(&newer)
        .unwrap()
        .is_some());
}

#[cfg(feature = "test-support")]
#[test]
fn startup_uses_one_indexed_load_even_with_repeated_earlier_invitations() {
    use rusqlite::StatementStatus;
    thread_local! {
        static QUERIES: std::cell::RefCell<Vec<String>> = const {std::cell::RefCell::new(Vec::new())};
    }
    fn trace(sql: &str) {
        if sql.contains("session_invitation_targets") {
            QUERIES.with_borrow_mut(|queries| queries.push(sql.to_owned()));
        }
    }
    let run = |history: u64| {
        let f = Fixture::new();
        f.apply(0, f.invite());
        let original = invitation_sources(&f, "invite")
            .into_iter()
            .find(|s| s.target_identity_id() == f.ids[1])
            .unwrap();
        let mut current = original.clone();
        for n in 0..history {
            decline(&f, n * 2);
            current = reinvite(&f, n * 2 + 1);
        }
        f.store.connection().unwrap().trace(Some(trace));
        f.store.load_runtime_memberships().unwrap();
        let mut c = f.store.connection().unwrap();
        c.trace(None);
        assert!(current.watch(SID).is_some());
        assert_eq!(original.watch(SID).is_some(), history == 0);
        let mut queries = QUERIES.take();
        assert_eq!(queries.len(), 1, "the load issued a statement per target");
        let sql = queries.remove(0);
        let details = c
            .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))
            .unwrap()
            .query_map([], |r| r.get::<_, String>(3))
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        let lookup = details
            .iter()
            .find(|d| d.contains("session_invitation_latest"))
            .unwrap();
        assert!(lookup.contains("SEARCH"), "{lookup}");
        let mut query = c.prepare(&sql).unwrap();
        let rows = query
            .query_map([], |_| Ok(()))
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        assert_eq!(rows.len(), 4);
        let steps = query.get_status(StatementStatus::VmStep);
        eprintln!("earlier invitations={history}, membership load VM={steps}, {lookup}");
        steps
    };
    assert_eq!(run(0), run(256));
}
