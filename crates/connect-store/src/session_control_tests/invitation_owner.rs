//! Count all Store reads, including a CTE and transaction setup, on the
//! same physical connection as the production Session control writer.
use super::*;
use std::sync::Arc;

thread_local! {
    static STATEMENTS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}
fn trace(_: &str) {
    STATEMENTS.set(STATEMENTS.get() + 1);
}
fn measure<T>(store: &Store, work: impl FnOnce() -> T) -> (T, usize) {
    store.connection().unwrap().trace(Some(trace));
    STATEMENTS.set(0);
    let value = work();
    let statements = STATEMENTS.get();
    store.connection().unwrap().trace(None);
    (value, statements)
}

const SID: &str = "main-session";

#[test]
fn only_pending_originals_use_the_live_owner_and_keep_the_same_metadata_and_order() {
    for count in [1, 3] {
        let f = Fixture::new();
        f.store.load_runtime_memberships().unwrap();
        f.store.installation_id().unwrap();
        let mut invite = f.invite();
        let Action::Invite { participants, .. } = &mut invite.action else {
            panic!()
        };
        participants.truncate(count);
        participants.reverse();
        let outcome = f.apply(0, invite.clone());
        let record = original(&f);
        let cold = f.store.session_invitation_batch(&record).unwrap().unwrap();
        let launch = || {
            f.store
                .session_invitation_delivery(SID, &record)
                .unwrap()
                .unwrap()
        };
        let pending = launch();
        let origin = Arc::downgrade(&pending.offer());
        assert_eq!(pending.sources(), cold.sources());
        let a = pending.offer();
        let b = cold.offer();
        assert_eq!(a.session_id, b.session_id);
        assert_eq!(a.conversation_id, b.conversation_id);
        assert_eq!(a.from_participant_id, b.from_participant_id);
        assert_eq!(a.medium, b.medium);
        assert_eq!(a.intent, b.intent);
        assert_eq!(a.capabilities_offer, b.capabilities_offer);
        drop(a);
        let replay = f.apply(0, invite);
        assert_eq!(outcome, replay);
        let (fresh, reads) = measure(&f.store, || {
            let batch = launch();
            assert_eq!(batch.sources(), pending.sources());
            let _installation = f.store.installation_id().unwrap();
            batch.resolve(&f.store).unwrap()
        });
        eprintln!(
            "pending owner issue {count} targets registration + decisions: {reads} SQL statements"
        );
        assert_eq!(reads, 0);
        assert_eq!(fresh, cold.resolve(&f.store).unwrap());
        assert!(f
            .store
            .session_invitation_delivery("foreign-session", &record)
            .is_err());
        assert!(f
            .store
            .session_invitation_delivery(SID, "foreign-record")
            .unwrap()
            .is_none());
        drop(pending);
        assert!(
            origin.upgrade().is_some(),
            "the owner must retain the original during delivery"
        );
        f.apply(
            0,
            f.request(
                "change-role",
                Some(0),
                Action::Role {
                    participant_id: f.pids[1].clone(),
                    role: "observer".into(),
                },
            ),
        );
        assert_eq!(
            measure(&f.store, || launch().resolve(&f.store).unwrap()).1,
            0
        );
        let pending = launch();
        let cancel = f.request(
            "cancel-live",
            Some(1),
            Action::Cancel {
                reason_code: 487,
                reason: "cancelled".into(),
            },
        );
        f.apply(0, cancel);
        let (held, reads) = measure(&f.store, || pending.resolve(&f.store).unwrap());
        assert_eq!(reads, 0);
        assert_eq!(held.len(), count);
        assert!(
            origin.upgrade().is_none(),
            "a withdrawn Session retained its issue"
        );
        for (source, decision) in held {
            assert!(decision.is_none());
            assert!(source.watch(SID).is_none());
            assert_eq!(
                source.committed(),
                f.store
                    .session_invitation_resolution(&source)
                    .unwrap()
                    .as_ref()
            );
            assert!(
                matches!(source.committed(),Some(crate::SessionInvitationResolution::Cancelled(value)) if value.reason_code==487)
            );
            let caller = f
                .ids
                .iter()
                .position(|id| id == source.target_identity_id())
                .unwrap();
            assert!(f
                .store
                .try_session_invitation_read(&source, &f.keys[caller])
                .is_err());
        }
        let (recovered, reads) = measure(&f.store, || launch().resolve(&f.store).unwrap());
        assert_eq!(fresh, recovered);
        assert_eq!(
            reads, 2,
            "terminal replay must read the immutable original and its decisions"
        );
    }
}

#[test]
fn partial_originals_and_recovered_sessions_never_claim_unavailable_decisions() {
    let f = Fixture::new();
    f.store.load_runtime_memberships().unwrap();
    f.apply(0, f.invite());
    let record = original(&f);
    let snapshot = f.dir.path().join("invitation-owner.sqlite3");
    let live = f
        .store
        .session_invitation_delivery(SID, &record)
        .unwrap()
        .unwrap();
    f.store.backup(&snapshot).unwrap();
    let other = Store::open(&snapshot, Limits::default()).unwrap();
    other.load_runtime_memberships().unwrap();
    let (recovered, reads) = measure(&other, || {
        other
            .session_invitation_delivery(SID, &record)
            .unwrap()
            .unwrap()
            .resolve(&other)
            .unwrap()
    });
    assert_eq!(reads, 2);
    assert_eq!(recovered.len(), 3);
    for ((row, _), old) in recovered.iter().zip(live.sources()) {
        assert_ne!(row, old);
        assert_eq!(row.invitation_id(), old.invitation_id());
        assert_eq!(row.target_participant_id(), old.target_participant_id());
        assert_eq!(row.target_membership_epoch(), old.target_membership_epoch());
        assert_eq!(row.target_identity_id(), old.target_identity_id());
    }
    assert!(live.resolve(&other).is_err());

    f.apply(
        1,
        f.request(
            "decline",
            Some(0),
            Action::Reject {
                reason_code: 486,
                reason: "busy".into(),
            },
        ),
    );
    let (partial, reads) = measure(&f.store, || {
        f.store
            .session_invitation_delivery(SID, &record)
            .unwrap()
            .unwrap()
            .resolve(&f.store)
            .unwrap()
    });
    assert_eq!(reads, 2);
    assert_eq!(partial.len(), 3);
    assert!(partial.iter().all(|(_, result)| result.is_none()));
    let mut retry = f.request("reinvite", Some(1), f.invite().action);
    let Action::Invite { participants, .. } = &mut retry.action else {
        panic!()
    };
    *participants = vec![f.pids[1].clone()];
    f.apply(0, retry);
    let record2: String = f
        .store
        .connection()
        .unwrap()
        .query_row(
            "SELECT record_id FROM operations WHERE operation_id='reinvite'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    let (next, reads) = measure(&f.store, || {
        f.store
            .session_invitation_delivery(SID, &record2)
            .unwrap()
            .unwrap()
            .resolve(&f.store)
            .unwrap()
    });
    assert_eq!(reads, 0);
    let old = &partial
        .iter()
        .find(|(s, _)| s.target_identity_id() == f.ids[1])
        .unwrap()
        .0;
    assert_eq!(next.len(), 1);
    assert!(old.watch(SID).is_none());
    assert_eq!(
        next[0].0.target_membership_epoch(),
        old.target_membership_epoch()
    );
    assert_ne!(next[0].0.invitation_id(), old.invitation_id());
    assert!(next[0].0.watch(SID).is_some());
}
