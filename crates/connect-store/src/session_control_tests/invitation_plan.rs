use super::*;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

thread_local! {
    static OPERATION_LOOKUPS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static READS: std::cell::Cell<[usize;4]> = const { std::cell::Cell::new([0;4]) };
}
fn trace(sql: &str) {
    let mut n = READS.get();
    let text = sql.trim_start().to_uppercase();
    if text.starts_with("SELECT ") || text.starts_with("WITH ") {
        n[0] += 1;
        if text.contains("SELECT DISTINCT IDENTITY_ID FROM PARTICIPANTS WHERE CONVERSATION_ID") {
            n[1] += 1;
        }
        if text.contains("O.RECORD_ID FROM OPERATIONS O JOIN OPERATION_CONTROL_RECEIPTS")
            && text.contains("WHERE O.OWNER_ID=")
            && text.contains("AND O.OPERATION_ID=")
        {
            OPERATION_LOOKUPS.set(OPERATION_LOOKUPS.get() + 1);
        }
        if text.contains("WITH INVITE_TARGETS") {
            n[2] += 1;
        }
    }
    if ["UPDATE ", "INSERT ", "DELETE "]
        .iter()
        .any(|v| text.starts_with(v))
    {
        n[3] += 1;
    }
    READS.set(n);
}
fn measure(f: &Fixture, request: Request, tag: &str) -> (Outcome, [usize; 4], usize) {
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    let mut c = f.store.connection().unwrap();
    c.trace(Some(trace));
    c.progress_handler(
        1,
        Some(move || {
            count.fetch_add(1, Ordering::Relaxed);
            false
        }),
    );
    drop(c);
    OPERATION_LOOKUPS.set(0);
    READS.set([0; 4]);
    calls.store(0, Ordering::Relaxed);
    let result = f.apply(0, request);
    let vm = calls.load(Ordering::Relaxed);
    let reads = READS.get();
    let mut c = f.store.connection().unwrap();
    c.trace(None);
    c.progress_handler(0, None::<fn() -> bool>);
    crate::native_handoff_pilot_for_test::watch(&mut c);
    eprintln!("invitation writer {tag} [select/with, individual references, batches, writes]={reads:?} VM={vm}");
    (result, reads, vm)
}

#[test]
fn invitation_writer_resolves_originals_without_resolving_replays() {
    for n in [1, 3] {
        let f = Fixture::new();
        let mut invite = f.invite();
        let Action::Invite { participants, .. } = &mut invite.action else {
            panic!()
        };
        participants.truncate(n);
        participants[0] = f.ids[1].clone();
        let (result, first, vm) = measure(&f, invite.clone(), &format!("count={n}"));
        // Separate discovery from revalidation after the guard is acquired.
        // Before this cut, each target was independently resolved five times.
        assert_eq!(&first[1..3], &[0, 2]);
        assert_eq!(OPERATION_LOOKUPS.get(), 2, "discovery and writer admission");
        assert!(first[0] < 32 + 5 * n && first[3] <= 16);
        assert!(vm < if n == 1 { 7320 } else { 10614 });
        let (replay, reads, _) = measure(&f, invite, &format!("replay={n}"));
        assert_eq!(result, replay);
        assert_eq!(reads[1..], [0, 0, 0]);
        assert_eq!(invitation_sources(&f, "invite").len(), n);
        if n == 3 {
            f.accept(1, 0);
            f.apply(
                1,
                f.request(
                    "leave",
                    Some(1),
                    Action::Leave {
                        participant_id: f.pids[1].clone(),
                    },
                ),
            );
            let mut next = f.request("reinvite", Some(2), f.invite().action);
            if let Action::Invite { participants, .. } = &mut next.action {
                *participants = vec![f.pids[1].clone()];
            }
            let (_, again, vm) = measure(&f, next, "reinvite");
            assert_eq!(&again[1..3], &[0, 2]);
            assert_eq!(OPERATION_LOOKUPS.get(), 2);
            assert!(again[0] < 39 && again[3] <= 12 && vm < 7606);
            let former = invitation_sources(&f, "invite");
            let former = former
                .iter()
                .find(|s| s.target_identity_id() == f.ids[1])
                .unwrap();
            let new = invitation_sources(&f, "reinvite").remove(0);
            assert_eq!(
                new.target_membership_epoch(),
                former.target_membership_epoch()
            );
            assert_ne!(new.invitation_id(), former.invitation_id());
            assert!(f
                .store
                .try_session_invitation_read(former, &f.keys[1])
                .is_err());
            assert!(f
                .store
                .try_session_invitation_read(&new, &f.keys[1])
                .is_ok());
        }
    }
}

#[test]
fn owner_live_invitation_and_three_physical_waiters_share_one_fact() {
    for count in [1, 3] {
        let f = Fixture::new();
        f.store.load_runtime_memberships().unwrap();
        let mut invite = f.invite();
        let Action::Invite { participants, .. } = &mut invite.action else {
            panic!()
        };
        participants.truncate(count);
        let (_, _, _) = measure(&f, invite, &format!("issue-active={count}"));
        let sources = invitation_sources(&f, "invite");
        assert_eq!(sources.len(), count);
        let waits: Vec<_> = sources
            .iter()
            .flat_map(|s| (0..3).map(move |_| (s, s.watch("main-session").unwrap())))
            .collect();
        let cancel = f.request(
            "cancel-active",
            Some(0),
            Action::Cancel {
                reason_code: 487,
                reason: "declined".into(),
            },
        );
        let (outcome, _, _) = measure(&f, cancel.clone(), &format!("cancel-active={count}"));
        let mut c = f.store.connection().unwrap();
        c.trace(Some(trace));
        drop(c);
        READS.set([0; 4]);
        for (_source, watch) in &waits {
            assert!(!watch.current());
            let result = watch
                .committed()
                .expect("successful writer did not release the original receipt");
            assert!(
                matches!(result,crate::SessionInvitationResolution::Cancelled(note) if note.reason=="declined")
            );
        }
        let actual = READS.get();
        {
            let mut c = f.store.connection().unwrap();
            c.trace(None);
            crate::native_handoff_pilot_for_test::watch(&mut c);
        }
        eprintln!("invitation terminal read counts {count} targets x 3 routes = {actual:?}");
        assert_eq!(actual, [0; 4]);
        for (source, watch) in &waits {
            assert_eq!(
                watch.committed(),
                f.store
                    .session_invitation_resolution(source)
                    .unwrap()
                    .as_ref()
            );
        }
        let (replay, replay_reads, _) =
            measure(&f, cancel, &format!("replay-cancel-active={count}"));
        assert_eq!(outcome, replay);
        assert_eq!(replay_reads[3], 0);
    }
}

#[test]
fn invitation_receipt_keeps_exact_issuer_and_only_a_real_session_reference() {
    let f = Fixture::new();
    let mut conflicting = f.invite();
    conflicting.operation_id = "premature-reinvite".into();
    conflicting.expected_revision = Some(0);
    let refused = Operation::SessionControl {
        request: conflicting,
    };
    let receipt = |id: &str| -> (Option<String>, String, u64, String) {
        f.store
            .connection()
            .unwrap()
            .query_row(
                "SELECT o.session_id,x.actor_participant_id,x.actor_membership_epoch,x.actor_authority
                 FROM operations o JOIN operation_control_receipts x ON x.operation_record_id=o.record_id
                 WHERE o.owner_id=?1 AND o.operation_id=?2",
                rusqlite::params![f.ids[0], id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .unwrap()
    };
    let first = f.store.execute(&f.keys[0], &refused).unwrap_err();
    assert_eq!(first.code, "conflict");
    let original = receipt("premature-reinvite");
    assert_eq!(original, (None, f.pids[0].clone(), 1, "member".into()));
    let invite = f.invite();
    f.apply(0, invite.clone());
    assert_eq!(
        receipt(&invite.operation_id),
        (
            Some(invite.session_id),
            f.pids[0].clone(),
            1,
            "member".into()
        )
    );
    assert_eq!(f.store.execute(&f.keys[0], &refused).unwrap_err(), first);
    assert_eq!(receipt("premature-reinvite"), original);
}
