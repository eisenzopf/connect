//! The original request may contain a mix of superseded and still-pending
//! targets. Neither rollback nor a retry can transfer one target to another.
use super::*;
use crate::SessionInvitationSource as Source;

fn target<'a>(f: &Fixture, sources: &'a [Source], index: usize) -> &'a Source {
    let source = sources
        .iter()
        .find(|s| s.target_participant_id() == f.pids[index])
        .unwrap();
    assert_eq!(source.target_identity_id(), f.ids[index]);
    assert_eq!(source.target_membership_epoch(), 1);
    source
}

fn visible(f: &Fixture, sources: &[Source], index: usize, pending: bool) {
    let source = target(f, sources, index);
    let result = f.store.try_session_invitation_read(source, &f.keys[index]);
    if pending {
        let read = result.unwrap();
        assert!(read.current());
        assert_eq!(read.metadata().invitation_id, source.invitation_id());
    } else {
        assert_eq!(result.unwrap_err().code, "forbidden");
    }
}

fn rollback(f: &Fixture, request: &Request, table: &str, predicate: &str) {
    f.store
        .connection()
        .unwrap()
        .execute_batch(&format!(
            "CREATE TRIGGER fail_second_target AFTER INSERT ON {table}
             WHEN (SELECT count(*) FROM {table} WHERE {predicate})=2
             BEGIN SELECT RAISE(ABORT,'second target refused'); END"
        ))
        .unwrap();
    let failure = f.store.execute(
        &f.keys[0],
        &Operation::SessionControl {
            request: request.clone(),
        },
    );
    assert_eq!(failure.unwrap_err().code, "storage-unavailable");
    f.store
        .connection()
        .unwrap()
        .execute_batch("DROP TRIGGER fail_second_target")
        .unwrap();
}

#[test]
fn failed_reinvite_and_cancel_keep_each_original_epoch_and_session_isolated() {
    let f = Fixture::new();
    let first = f.apply(0, f.invite());
    let initial = invitation_sources(&f, "invite");
    assert_eq!(initial.len(), 3);
    for index in [1, 2] {
        f.apply(
            index,
            f.request(
                &format!("decline-{index}"),
                Some(index as u64 - 1),
                Action::Reject {
                    reason_code: 486,
                    reason: "busy".into(),
                },
            ),
        );
    }
    let mut retry = f.request("call-again", Some(2), f.invite().action);
    let Action::Invite { participants, .. } = &mut retry.action else {
        unreachable!()
    };
    *participants = vec![f.pids[2].clone(), f.pids[1].clone()];
    rollback(
        &f,
        &retry,
        "session_invitation_targets",
        "source_id=NEW.source_id",
    );
    for index in 1..=3 {
        visible(&f, &initial, index, index == 3);
    }
    let new = f.apply(0, retry.clone());
    assert_eq!(f.apply(0, retry), new);
    assert_eq!(f.apply(0, f.invite()), first);
    let latest = invitation_sources(&f, "call-again");
    assert_eq!(latest.len(), 2);
    assert_ne!(initial[0].invitation_id(), latest[0].invitation_id());

    // These targets have the same participant IDs and epochs. They must
    // never become the latest targets of the first Session.
    let mut other = f.invite();
    other.operation_id = "other-invitation".into();
    other.session_id = "other-session".into();
    f.apply(0, other);
    let parallel = invitation_sources(&f, "other-invitation");
    // A stale reason must fail the immutable binding trigger even though
    // the same original participant and epoch are currently invited.
    let stale = target(&f, &initial, 1);
    let err = f.store.connection().unwrap().execute(
        "INSERT INTO session_invitation_cancellations(source_id,participant_id,membership_epoch,
         by_participant_id,by_membership_epoch,reason_code,reason,cancelled_at)
         VALUES(?1,?2,1,?3,1,487,'withdraw',?4)",
        rusqlite::params![stale.invitation_id(),f.pids[1],f.pids[0],crate::now()],
    ).unwrap_err();
    assert!(matches!(err, rusqlite::Error::SqliteFailure(code, _)
        if code.extended_code == rusqlite::ffi::SQLITE_CONSTRAINT_TRIGGER));

    let cancel = f.request(
        "cancel-both-originals",
        Some(3),
        Action::Cancel {
            reason_code: 487,
            reason: "withdraw".into(),
        },
    );
    rollback(&f, &cancel, "session_invitation_cancellations", "1");
    let cancelled = |s| f.store.session_invitation_cancellation_template(s).unwrap();
    for old in initial.iter().chain(&latest).chain(&parallel) {
        assert!(cancelled(old).is_none());
    }
    for index in 1..=3 {
        visible(&f, &initial, index, index == 3);
        visible(&f, &parallel, index, true);
        if index != 3 {
            visible(&f, &latest, index, true);
        }
    }
    let original = f.apply(0, cancel.clone());
    assert_eq!(f.apply(0, cancel), original);
    for index in 1..=3 {
        let pending = if index == 3 {
            target(&f, &initial, index)
        } else {
            assert!(cancelled(target(&f, &initial, index)).is_none());
            visible(&f, &latest, index, false);
            target(&f, &latest, index)
        };
        let receipt = cancelled(pending).unwrap();
        assert_eq!(receipt.reason_code, 487);
        assert_eq!(receipt.reason, "withdraw");
        assert_eq!(receipt.session_id, "main-session");
        assert_eq!(receipt.by_participant_id, f.pids[0]);
        assert_eq!(receipt.by_membership_epoch, 1);
        visible(&f, &initial, index, false);
        visible(&f, &parallel, index, true);
        assert!(cancelled(target(&f, &parallel, index)).is_none());
    }
}

#[test]
fn pending_point_and_session_queries_seek_the_latest_target_without_sorting_history() {
    let f = Fixture::new();
    f.apply(0, f.invite());
    let conn = f.store.connection().unwrap();
    for filter in [
        "session_id=?1",
        "session_id=?1 AND participant_id=?2 AND membership_epoch=?3 AND source_id=?4",
    ] {
        let sql = format!(
            "EXPLAIN QUERY PLAN SELECT source_id,participant_id,membership_epoch
             FROM pending_session_invitations WHERE {filter}"
        );
        let mut statement = conn.prepare(&sql).unwrap();
        let args = vec![1; statement.parameter_count()];
        let plan = statement
            .query_map(rusqlite::params_from_iter(args), |r| r.get::<_, String>(3))
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        eprintln!("pending invitations {filter}: {plan:?}");
        assert!(plan
            .iter()
            .any(|step| step.contains("session_invitation_latest")));
        assert!(plan
            .iter()
            .all(|step| !step.starts_with("SCAN ") && !step.contains("TEMP B-TREE")));
    }
}

#[test]
fn reusing_a_presence_clears_only_that_targets_prior_answer_after_commit() {
    let f = Fixture::new();
    f.apply(0, f.invite());
    f.accept(1, 0);
    f.accept(2, 1);
    f.accept(3, 2);
    for index in [1, 2] {
        f.apply(
            index,
            f.request(
                &format!("absent-{index}"),
                Some(2 + index as u64),
                Action::Leave {
                    participant_id: f.pids[index].clone(),
                },
            ),
        );
    }
    let answers = || {
        let conn = f.store.connection().unwrap();
        let mut query = conn
            .prepare(
                "SELECT participant_id,capabilities_json FROM session_presence_capabilities
             WHERE session_id='main-session' AND membership_epoch=1",
            )
            .unwrap();
        query
            .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))
            .unwrap()
            .collect::<rusqlite::Result<std::collections::BTreeMap<_, _>>>()
            .unwrap()
    };
    let mut kept = answers();
    assert_eq!(kept.len(), 4);
    let mut request = f.request("repeat-after-leave", Some(5), f.invite().action);
    let Action::Invite { participants, .. } = &mut request.action else {
        unreachable!()
    };
    *participants = vec![f.pids[1].clone(), f.pids[2].clone()];
    rollback(
        &f,
        &request,
        "session_invitation_targets",
        "source_id=NEW.source_id",
    );
    assert_eq!(answers(), kept);
    let done = f.apply(0, request.clone());
    assert!(kept.remove(&f.pids[1]).is_some());
    assert!(kept.remove(&f.pids[2]).is_some());
    assert_eq!(answers(), kept);
    let repeated = invitation_sources(&f, "repeat-after-leave");
    for index in [1, 2] {
        visible(&f, &repeated, index, true);
    }
    assert_eq!(f.apply(0, request), done);
    assert_eq!(answers(), kept);
}
