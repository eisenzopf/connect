//! Actual Store custody/SQL tests; no Core publication or media-readiness evidence.
use super::*;
use crate::changed_rows::Changed as _;
fn wait() -> crate::AuthorityWait {
    crate::AuthorityWait::new(std::time::Duration::from_millis(100))
}
fn record(m: &Movement) -> String {
    m.f.store
        .connection()
        .unwrap()
        .query_row(
            "SELECT record_id FROM operations WHERE operation_id=?1",
            [&m.command.operation_id],
            |r| r.get(0),
        )
        .unwrap()
}
fn prepare(m: &Movement) -> crate::NativeReplacementCommitPreparation {
    let read =
        m.f.store
            .try_native_replacement_scene_read(&m.origin, &m.sources)
            .unwrap();
    let before = Store::inspect_snapshot(m.f.store.path()).unwrap();
    let p =
        m.f.store
            .prepare_native_replacement_commit(m.origin.clone(), &read)
            .unwrap();
    assert_eq!(Store::inspect_snapshot(m.f.store.path()).unwrap(), before);
    drop(read);
    p
}
fn begin(
    m: &Movement,
    p: &crate::NativeReplacementCommitPreparation,
) -> crate::NativeReplacementCommitAttempt {
    let read =
        m.f.store
            .try_native_replacement_commit_scene_write(&m.origin, &m.sources)
            .unwrap();
    let a =
        m.f.store
            .try_begin_prepared_native_replacement_commit(p, &read)
            .unwrap()
            .unwrap();
    assert!(
        Arc::ptr_eq(a.activation(), p.activation()),
        "same inactive installation metadata, never a second candidate"
    );
    drop(read);
    a
}

#[test]
fn native_commit_same_attempt_readmission_refuses_changed_ledger_identity_currentness_and_foreign_scene(
) {
    for change in [
        "effect-unknown",
        "effect-confirmed",
        "step-observed",
        "attempt",
        "runtime",
        "cancel",
        "expiry",
        "third-revoked",
        "third-generation",
    ] {
        let m = scene();
        let p = prepare(&m);
        let a = begin(&m, &p);
        let record = record(&m);
        {
            let c = m.f.change_fixture();
            match change {
                // The begun commit is held in memory until the switch-over:
                // its lost outcome, confirmation and attempt change there.
                "effect-unknown" => {
                    m.f.store
                        .replacement_setup
                        .change_commit_for_test(&record, None, None, true);
                }
                "effect-confirmed" | "step-observed" => {
                    m.f.store.replacement_setup.change_commit_for_test(
                        &record,
                        None,
                        Some("{}"),
                        false,
                    );
                }
                "attempt" => {
                    m.f.store.replacement_setup.change_commit_for_test(
                        &record,
                        Some("foreign-attempt"),
                        None,
                        false,
                    );
                }
                "runtime" => {
                    let sql="UPDATE native_replacements SET runtime_epoch='foreign-runtime' WHERE operation_record_id=?1";
                    assert!(
                        c.execute(sql, [&record]).is_err(),
                        "actual immutable ledger guard"
                    );
                    c.execute_batch("DROP TRIGGER native_replacement_immutable")
                        .unwrap();
                    c.execute(sql, [&record]).unwrap();
                }
                "cancel" => {
                    c.execute(
                        "UPDATE operations SET cancel_requested=1 WHERE record_id=?1",
                        [&record],
                    )
                    .changed();
                }
                "expiry" => {
                    let sql = "UPDATE operations SET expires_at=?2 WHERE record_id=?1";
                    let expired = crate::now() - 1;
                    assert!(
                        c.execute(sql, params![&record, expired]).is_err(),
                        "actual immutable deadline guard"
                    );
                    c.execute_batch("DROP TRIGGER operation_deadline_immutable")
                        .unwrap();
                    c.execute(sql, params![&record, expired]).unwrap();
                }
                "third-revoked" => {
                    c.execute(
                        "UPDATE credentials SET revoked=1 WHERE id=?1",
                        [&m.f.keys[2]],
                    )
                    .changed();
                }
                "third-generation" => {
                    c.execute(
                        "UPDATE connections SET generation=generation+1 WHERE id=?1",
                        [m.sources[2].connection_id()],
                    )
                    .changed();
                }
                _ => unreachable!(),
            }
        }
        let before = Store::inspect_snapshot(m.f.store.path()).unwrap();
        assert!(
            m.f.store
                .try_native_replacement_commit_attempt_scene_write(
                    &a.admission(),
                    &m.sources,
                    &wait()
                )
                .is_err(),
            "{change}"
        );
        assert_eq!(
            Store::inspect_snapshot(m.f.store.path()).unwrap(),
            before,
            "{change}"
        );
    }
    let m = scene();
    let other = scene();
    let p = prepare(&m);
    let a = begin(&m, &p);
    let before = Store::inspect_snapshot(m.f.store.path()).unwrap();
    assert!(m
        .f
        .store
        .try_native_replacement_commit_attempt_scene_write(&a.admission(), &other.sources, &wait())
        .is_err());
    let other_preparation = prepare(&other);
    let other_attempt = begin(&other, &other_preparation);
    assert_ne!(a.attempt_binding().1, other_attempt.attempt_binding().1);
    assert!(
        m.f.store
            .try_native_replacement_commit_attempt_scene_write(
                &other_attempt.admission(),
                &m.sources,
                &wait()
            )
            .is_err(),
        "foreign owned handle cannot borrow this Store/scene"
    );
    assert_eq!(Store::inspect_snapshot(m.f.store.path()).unwrap(), before);
}
#[test]
fn native_commit_prepared_facts_do_not_survive_actual_permission_withdrawal_or_scene_change() {
    for change in ["cancel", "third-generation", "third-revoked"] {
        let m = scene();
        let p = prepare(&m);
        // change_fixture owns the SAME connection mutex used by record().
        let record = record(&m);
        {
            let c = m.f.change_fixture();
            match change {
                "cancel" => {
                    c.execute(
                        "UPDATE operations SET cancel_requested=1 WHERE record_id=?1",
                        [&record],
                    )
                    .changed();
                }
                "third-generation" => {
                    c.execute(
                        "UPDATE connections SET generation=generation+1 WHERE id=?1",
                        [m.sources[2].connection_id()],
                    )
                    .changed();
                }
                "third-revoked" => {
                    c.execute(
                        "UPDATE credentials SET revoked=1 WHERE id=?1",
                        [&m.f.keys[2]],
                    )
                    .changed();
                }
                _ => unreachable!(),
            }
        }
        let before = Store::inspect_snapshot(m.f.store.path()).unwrap();
        let result =
            m.f.store
                .try_native_replacement_commit_scene_write(&m.origin, &m.sources)
                .and_then(|r| {
                    m.f.store
                        .try_begin_prepared_native_replacement_commit(&p, &r)
                });
        assert!(result.is_err(), "{change}");
        assert_eq!(Store::inspect_snapshot(m.f.store.path()).unwrap(), before);
    }
}
