//! Actual all-flow controlled captured Ready; no decoder or physical Core call.
use super::*;
use crate::authority_writer_boundary::phase_ledger::scoped::{self, Plan, Table, Transition};
use rusqlite::{types::Value, Connection};

/// The index of a held setup row the real plan inserts. Panics if there is
/// none, so a setup fault can never pass against a plan without setup rows.
fn setup_row(plan: &Plan<'_>, table: Table) -> usize {
    plan.transitions
        .iter()
        .position(|t| {
            let (kind, old, _) = t.rows_for_test();
            kind == table && old.is_none()
        })
        .expect("real production plan inserts held setup rows")
}

fn replace_row(
    c: &Connection,
    plan: &mut Plan<'_>,
    table: Table,
    column: &str,
    value: Value,
    predicate: impl Fn(&scoped::Row) -> bool,
) {
    let index = plan
        .transitions
        .iter()
        .position(|t| {
            let (kind, _, new) = t.rows_for_test();
            kind == table && predicate(&new)
        })
        .expect("real production plan contains the exact tested future row");
    let (_, old, mut new) = plan.transitions[index].rows_for_test();
    assert_ne!(
        new.get(column).unwrap(),
        &value,
        "forged row did not change tested field"
    );
    new.set(column, value).unwrap();
    plan.transitions[index] = Transition::new(c, old.as_ref(), Some(&new)).unwrap();
}

#[test]
fn scoped_final_ready_constructor_rejects_forged_future_rows_under_actual_current_witness() {
    let setup = setup(true);
    let m = &setup.movement;
    let captured = activation_barrier::captured(m);
    let target = captured.activation().target();
    // Fresh real Reads plus only the exact affected Connection/record Writes.
    // The source1/receiver2 publication remains genuinely admitted throughout.
    let mut required = {
        let c = m.f.store.connection().unwrap();
        captured
            .commit_ledger_authority_decision(&m.f.store, &c, None)
            .unwrap()
            .0
    };
    required.extend([
        crate::AuthorityScope::connection(
            m.sources[0].connection_id(),
            crate::AuthorityMode::Write,
        )
        .unwrap(),
        crate::AuthorityScope::connection(
            &target.connection.connection_id,
            crate::AuthorityMode::Write,
        )
        .unwrap(),
        crate::AuthorityScope::record(
            &captured.commit_ledger_key().record,
            crate::AuthorityMode::Write,
        )
        .unwrap(),
    ]);
    let healthy =
        m.f.store
            .try_native_media_read(&setup.healthy_target, Some(&setup.healthy_source))
            .unwrap();
    assert!(healthy.current() && healthy.permits_subscriptions());
    let proof = m.f.store.try_acquire_authority(&required).unwrap();
    let before = Store::inspect_snapshot(m.f.store.path()).unwrap();
    let mut c = m.f.store.connection().unwrap();
    c.bind_available_mutation_authority(&m.f.store, &proof)
        .unwrap();
    let tx = c
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .unwrap();
    let boundary = &m.f.store.authority_writer_boundary;
    let original = captured
        .scoped_ready_plan_for_test(&m.f.store, &tx, &proof)
        .unwrap();
    assert!(original.transitions.iter().any(|t| {
        let (kind, old, new) = t.rows_for_test();
        kind == Table::Connections
            && old.is_none()
            && new.get("id").unwrap() == &Value::Text(target.connection.connection_id.clone())
    }));
    // Positive actual constructor FIRST. Negative cases cannot qualify through
    // an unusable fixture, wrong purpose, missing witness, or absent authority.
    let permit = boundary
        .native_scoped_mutation_ledger(&m.f.store, &tx, &proof, original)
        .unwrap();
    drop(permit);
    let foreign = scoped::row_snapshot(
        &tx,
        Table::Connections,
        &[Value::Text(setup.healthy_source.connection_id().into())],
    )
    .unwrap()
    .unwrap();
    for fault in [
        "identity",
        "endpoint",
        "readiness",
        "lifetime-key",
        "lifetime-expiry",
        "result",
        "extra-scope",
        "foreign-row",
        // The setup steps held in memory are written here, at the switch-over,
        // so this permit carries the counterexamples of the removed CommitBegin
        // and positive-capture permits: a held row that differs from memory,
        // belongs to another operation, is duplicated, missing, or replaces an
        // existing row is refused.
        "setup-effect-state",
        "setup-effect-observation",
        "setup-effect-foreign-operation",
        "setup-step-attempt",
        "setup-step-unstarted",
        "setup-step-duplicate",
        "setup-effect-missing",
        "setup-step-replaces-row",
    ] {
        let mut p = captured
            .scoped_ready_plan_for_test(&m.f.store, &tx, &proof)
            .unwrap();
        match fault {
            "identity" => replace_row(
                &tx,
                &mut p,
                Table::Connections,
                "identity_id",
                foreign.get("identity_id").unwrap().clone(),
                |row| {
                    row.get("id").ok()
                        == Some(&Value::Text(target.connection.connection_id.clone()))
                },
            ),
            "endpoint" => replace_row(
                &tx,
                &mut p,
                Table::Connections,
                "endpoint_id",
                foreign.get("endpoint_id").unwrap().clone(),
                |row| {
                    row.get("id").ok()
                        == Some(&Value::Text(target.connection.connection_id.clone()))
                },
            ),
            "readiness" => {
                let raw = p
                    .transitions
                    .iter()
                    .find_map(|t| {
                        let (table, old, new) = t.rows_for_test();
                        (table == Table::Connections && old.is_none())
                            .then(|| new.get("readiness_json").unwrap().clone())
                    })
                    .unwrap();
                let Value::Text(raw) = raw else {
                    panic!("actual Ready JSON is TEXT")
                };
                let mut body: serde_json::Value = serde_json::from_str(&raw).unwrap();
                body["stream_revision"] = json!(999);
                replace_row(
                    &tx,
                    &mut p,
                    Table::Connections,
                    "readiness_json",
                    Value::Text(body.to_string()),
                    |row| {
                        row.get("id").ok()
                            == Some(&Value::Text(target.connection.connection_id.clone()))
                    },
                );
            }
            "lifetime-key" => replace_row(
                &tx,
                &mut p,
                Table::NativeReplacementLifetimes,
                "key_id",
                Value::Text("native-key-1".into()),
                |_| true,
            ),
            "lifetime-expiry" => {
                let old = p
                    .transitions
                    .iter()
                    .find_map(|t| {
                        let (table, _, new) = t.rows_for_test();
                        (table == Table::NativeReplacementLifetimes)
                            .then(|| new.get("source_expires_at").unwrap().clone())
                    })
                    .unwrap();
                let Value::Integer(value) = old else {
                    panic!("actual expiry is INTEGER")
                };
                replace_row(
                    &tx,
                    &mut p,
                    Table::NativeReplacementLifetimes,
                    "source_expires_at",
                    Value::Integer(value.checked_add(1).unwrap()),
                    |_| true,
                );
            }
            "result" => {
                let raw = p
                    .transitions
                    .iter()
                    .find_map(|t| {
                        let (table, _, new) = t.rows_for_test();
                        if table == Table::Operations {
                            if let Value::Text(text) = new.get("result_json").unwrap() {
                                return Some(text.clone());
                            }
                        }
                        None
                    })
                    .unwrap();
                let mut body: serde_json::Value = serde_json::from_str(&raw).unwrap();
                body.as_object_mut()
                    .unwrap()
                    .insert("forged_extra_result".into(), json!(true));
                let changed = Value::Text(body.to_string());
                let original = Value::Text(raw);
                let mut count = 0;
                for transition in &mut p.transitions {
                    let (table, mut old, mut new) = transition.rows_for_test();
                    if table != Table::Operations {
                        continue;
                    }
                    if let Some(before) = &mut old {
                        if before.get("result_json").unwrap() == &original {
                            before.set("result_json", changed.clone()).unwrap();
                            count += 1;
                        }
                    }
                    if new.get("result_json").unwrap() == &original {
                        new.set("result_json", changed.clone()).unwrap();
                        count += 1;
                    }
                    *transition = Transition::new(&tx, old.as_ref(), Some(&new)).unwrap();
                }
                // One operations update completes, invalidates and touches.
                assert_eq!(count, 1, "forged result must remain coherent through the single completing operations row");
            }
            "extra-scope" => p.required.push(
                crate::AuthorityScope::connection(
                    setup.healthy_source.connection_id(),
                    crate::AuthorityMode::Write,
                )
                .unwrap(),
            ),
            "foreign-row" => {
                let mut new = foreign.clone();
                new.set("revision", Value::Integer(999)).unwrap();
                p.transitions
                    .push(Transition::new(&tx, Some(&foreign), Some(&new)).unwrap());
            }
            "setup-effect-state" => replace_row(
                &tx,
                &mut p,
                Table::Effects,
                "state",
                Value::Text("unknown".into()),
                |_| true,
            ),
            "setup-effect-observation" => replace_row(
                &tx,
                &mut p,
                Table::Effects,
                "observation_json",
                Value::Text("{\"forged\":true}".into()),
                |_| true,
            ),
            "setup-effect-foreign-operation" => replace_row(
                &tx,
                &mut p,
                Table::Effects,
                "operation_record_id",
                Value::Text("foreign-operation-record".into()),
                |_| true,
            ),
            "setup-step-attempt" => replace_row(
                &tx,
                &mut p,
                Table::ReplacementSteps,
                "attempt_id",
                Value::Text("foreign-attempt".into()),
                |_| true,
            ),
            "setup-step-unstarted" => replace_row(
                &tx,
                &mut p,
                Table::ReplacementSteps,
                "started",
                Value::Integer(0),
                |_| true,
            ),
            "setup-step-duplicate" => {
                let step = setup_row(&p, Table::ReplacementSteps);
                let (_, _, new) = p.transitions[step].rows_for_test();
                p.transitions
                    .push(Transition::new(&tx, None, Some(&new)).unwrap());
            }
            "setup-effect-missing" => {
                let effect = setup_row(&p, Table::Effects);
                p.transitions.remove(effect);
            }
            "setup-step-replaces-row" => {
                let step = setup_row(&p, Table::ReplacementSteps);
                let (_, _, new) = p.transitions[step].rows_for_test();
                p.transitions[step] = Transition::new(&tx, Some(&new), Some(&new)).unwrap();
            }
            _ => unreachable!(),
        }
        assert!(
            boundary
                .native_scoped_mutation_ledger(&m.f.store, &tx, &proof, p)
                .is_err(),
            "actual Ready witness accepted forged {fault}"
        );
    }
    // Recheck usable real provenance after ALL failed constructors; nothing
    // invalidates or consumes the original capture or healthy live grant.
    let good = captured
        .scoped_ready_plan_for_test(&m.f.store, &tx, &proof)
        .unwrap();
    let permit = boundary
        .native_scoped_mutation_ledger(&m.f.store, &tx, &proof, good)
        .unwrap();
    assert!(healthy.current());
    drop(permit);
    tx.rollback().unwrap();
    drop(c);
    drop(proof);
    drop(healthy);
    assert_eq!(Store::inspect_snapshot(m.f.store.path()).unwrap(), before);
    // Actual production publication still succeeds with the SAME capture after
    // test-only rollback; there is no second Prepare/Start/physical Commit.
    let published =
        m.f.store
            .project_native_replacement_committed(&captured, &MetadataOnlyInstalled)
            .unwrap();
    assert_eq!(published.connection_id(), target.connection.connection_id);
}

#[test]
fn actual_ready_publisher_cannot_commit_after_original_short_operator_expiry() {
    struct Publication {
        actual_until: i64,
        hint_until: i64,
        calls: AtomicUsize,
        holds: AtomicUsize,
        entered_before: std::sync::atomic::AtomicBool,
        expired_inside: std::sync::atomic::AtomicBool,
        hint_still_future: std::sync::atomic::AtomicBool,
        invoked: std::sync::atomic::AtomicBool,
        commit_accepted: std::sync::atomic::AtomicBool,
    }
    struct Guard<'a>(&'a Publication);
    impl crate::NativeReplacementInstallationGuard for Guard<'_> {
        fn publish(
            &self,
            commit: Box<dyn FnOnce() -> crate::Result<()> + '_>,
        ) -> crate::Result<()> {
            self.0.calls.fetch_add(1, Ordering::SeqCst);
            self.0
                .entered_before
                .store(crate::now() < self.0.actual_until, Ordering::SeqCst);
            let watchdog = Instant::now() + Duration::from_secs(6);
            while crate::now() < self.0.actual_until && Instant::now() < watchdog {
                std::thread::sleep(Duration::from_millis(5));
            }
            self.0
                .expired_inside
                .store(crate::now() >= self.0.actual_until, Ordering::SeqCst);
            self.0
                .hint_still_future
                .store(crate::now() < self.0.hint_until, Ordering::SeqCst);
            self.0.invoked.store(true, Ordering::SeqCst);
            // Invoke the ACTUAL supplied synchronous commit after the same
            // original credential expired; never return an invented refusal.
            let result = commit();
            self.0
                .commit_accepted
                .store(result.is_ok(), Ordering::SeqCst);
            result
        }
    }
    impl crate::NativeReplacementInstallationObservation for Publication {
        fn hold_installed(
            &self,
            _: &crate::NativeReplacementActivation,
        ) -> crate::Result<Option<Box<dyn crate::NativeReplacementInstallationGuard + '_>>>
        {
            self.holds.fetch_add(1, Ordering::SeqCst);
            Ok(Some(Box::new(Guard(self))))
        }
    }
    // This real independent operator grant was shortened BEFORE command,
    // Prepare/Allocate/Start and historical capture; no expiry row is edited.
    let setup = setup_options(true, Some(4), false);
    let m = &setup.movement;
    let captured = activation_barrier::captured(m);
    let target = captured.activation().target();
    let (operator_until, hint_until, mut required) = {
        let c = m.f.store.connection().unwrap();
        let operator_until: i64 = c
            .query_row(
                "SELECT expires_at FROM credentials WHERE id=?1",
                [&m.key],
                |r| r.get(0),
            )
            .unwrap();
        let (scopes, hint_until, _) = captured
            .commit_ledger_authority_decision(&m.f.store, &c, None)
            .unwrap();
        (operator_until, hint_until, scopes)
    };
    assert!(
        crate::now() < operator_until,
        "short original grant expired before actual publication setup"
    );
    assert!(
        operator_until < hint_until,
        "old preview hint must not already expose this independent operator cutoff"
    );
    required.extend([
        crate::AuthorityScope::connection(
            m.sources[0].connection_id(),
            crate::AuthorityMode::Write,
        )
        .unwrap(),
        crate::AuthorityScope::connection(
            &target.connection.connection_id,
            crate::AuthorityMode::Write,
        )
        .unwrap(),
        crate::AuthorityScope::record(
            &captured.commit_ledger_key().record,
            crate::AuthorityMode::Write,
        )
        .unwrap(),
    ]);
    let actual_until = {
        let proof = m.f.store.try_acquire_authority(&required).unwrap();
        let c = m.f.store.connection().unwrap();
        let p = captured
            .scoped_ready_plan_for_test(&m.f.store, &c, &proof)
            .unwrap();
        p.until.unwrap()
    };
    assert_eq!(
        actual_until, operator_until,
        "actual fresh scoped policy must retain the original independent operator bound"
    );
    let before = Store::inspect_snapshot(m.f.store.path()).unwrap();
    let observation = Publication {
        actual_until,
        hint_until,
        calls: AtomicUsize::new(0),
        holds: AtomicUsize::new(0),
        entered_before: false.into(),
        expired_inside: false.into(),
        hint_still_future: false.into(),
        invoked: false.into(),
        commit_accepted: false.into(),
    };
    let remaining_millis =
        (operator_until.saturating_mul(1000) - chrono::Utc::now().timestamp_millis()).max(0) as u64;
    let original_until = Instant::now() + Duration::from_millis(remaining_millis);
    let mut metadata_attempts = 0;
    let result = loop {
        metadata_attempts += 1;
        let result =
            m.f.store
                .project_native_replacement_committed(&captured, &observation);
        if observation.calls.load(Ordering::SeqCst) == 0
            && result
                .as_ref()
                .err()
                .is_some_and(|e| e.code == "authority-busy")
            && Instant::now() < original_until
            && crate::now() < operator_until
        {
            // Definite metadata refusal: no publisher callback and no durable
            // Ready/root/effect/other change. SAME historical capture only.
            assert_eq!(
                Store::inspect_snapshot(m.f.store.path()).unwrap(),
                before,
                "prepublisher Busy changed durable phase facts"
            );
            std::thread::sleep(
                Duration::from_millis(5)
                    .min(original_until.saturating_duration_since(Instant::now())),
            );
            continue;
        }
        break result;
    };
    eprintln!("ready-publisher-expiry metadata_attempts={} holds={} publisher_calls={} actual_expired={} old_hint_still_future={}",metadata_attempts,observation.holds.load(Ordering::SeqCst),observation.calls.load(Ordering::SeqCst),observation.expired_inside.load(Ordering::SeqCst),observation.hint_still_future.load(Ordering::SeqCst));
    assert_eq!(
        observation.calls.load(Ordering::SeqCst),
        1,
        "must reach actual final publication once"
    );
    assert!(
        observation.entered_before.load(Ordering::SeqCst)
            && observation.expired_inside.load(Ordering::SeqCst)
            && observation.hint_still_future.load(Ordering::SeqCst)
            && observation.invoked.load(Ordering::SeqCst),
        "actual publisher/cutoff/old-hint discriminator prerequisites failed"
    );
    assert!(
        !observation.commit_accepted.load(Ordering::SeqCst),
        "real commit accepted after original actual policy cutoff"
    );
    assert_eq!(
        result
            .err()
            .expect("original expired operator must refuse final commit")
            .code,
        "forbidden"
    );
    assert_eq!(
        Store::inspect_snapshot(m.f.store.path()).unwrap(),
        before,
        "late publication failed to roll back all tentative metadata"
    );
    let c = m.f.store.connection().unwrap();
    assert_eq!(
        c.query_row(
            "SELECT count(*) FROM connections WHERE id=?1",
            [&target.connection.connection_id],
            |r| r.get::<_, u64>(0)
        )
        .unwrap(),
        0
    );
    assert_eq!(
        c.query_row(
            "SELECT count(*) FROM journal WHERE kind='connection_ready' AND operation_record_id=?1",
            [&captured.commit_ledger_key().record],
            |r| r.get::<_, u64>(0)
        )
        .unwrap(),
        0
    );
    // The refused switch-over rolled back: the confirmed commit stays held
    // in memory, with no commit effect row.
    assert_eq!(c.query_row("SELECT count(*) FROM operation_effects WHERE operation_record_id=?1 AND provider='native-replacement-commit'",[&captured.commit_ledger_key().record],|r|r.get::<_,u64>(0)).unwrap(),0);
    assert_eq!(m.f.store.replacement_setup.held_for_test("commit").len(), 1);
}

#[test]
fn scoped_final_ready_closed_inputs_preserve_unit_expiry_and_exact_capture_validation() {
    let setup = setup(true);
    let m = &setup.movement;
    assert_fixture_scene_write_recovers_actual_read_deferral(m);
    let captured = activation_barrier::captured(m);
    let target = captured.activation().target();
    let mut required = {
        let c = m.f.store.connection().unwrap();
        captured
            .commit_ledger_authority_decision(&m.f.store, &c, None)
            .unwrap()
            .0
    };
    required.extend([
        crate::AuthorityScope::connection(
            m.sources[0].connection_id(),
            crate::AuthorityMode::Write,
        )
        .unwrap(),
        crate::AuthorityScope::connection(
            &target.connection.connection_id,
            crate::AuthorityMode::Write,
        )
        .unwrap(),
        crate::AuthorityScope::record(
            &captured.commit_ledger_key().record,
            crate::AuthorityMode::Write,
        )
        .unwrap(),
    ]);
    let healthy =
        m.f.store
            .try_native_media_read(&setup.healthy_target, Some(&setup.healthy_source))
            .unwrap();
    let proof = m.f.store.try_acquire_authority(&required).unwrap();
    let before = Store::inspect_snapshot(m.f.store.path()).unwrap();
    let boundary = &m.f.store.authority_writer_boundary;
    // A real SQLite Write transaction is insufficient without the registered
    // primary Unit. Closed inputs cannot establish that custody.
    let foreign = Connection::open(m.f.store.path()).unwrap();
    foreign.execute_batch("BEGIN IMMEDIATE").unwrap();
    let inputs = captured
        .scoped_ready_inputs_for_test(&foreign, i64::MAX)
        .unwrap();
    assert!(boundary
        .native_final_ready_mutation_ledger(&m.f.store, &foreign, &proof, &captured, inputs)
        .is_err());
    foreign.execute_batch("ROLLBACK").unwrap();
    drop(foreign);
    let mut c = m.f.store.connection().unwrap();
    c.bind_available_mutation_authority(&m.f.store, &proof)
        .unwrap();
    let tx = c
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .unwrap();
    let mut inputs = captured
        .scoped_ready_inputs_for_test(&tx, i64::MAX)
        .unwrap();
    let (permit, until) = boundary
        .native_final_ready_mutation_ledger(&m.f.store, &tx, &proof, &captured, inputs.clone())
        .unwrap()
        .expect("genuine closed inputs must construct a usable permit FIRST");
    assert!(until < i64::MAX && until > crate::now());
    drop(permit);
    // The production caller carries its original planning cutoff into every
    // fresh derivation. MAX above proves that current facts impose their cap;
    // subsequent calls must preserve that first cap across a clock rollover.
    inputs.hint_until = until;
    let first_second = crate::now();
    std::thread::sleep(std::time::Duration::from_millis(1100));
    assert!(crate::now() > first_second && until > crate::now());
    let changes = tx.total_changes();
    for fault in [
        "expired",
        "credential",
        "operation",
        "readiness",
        "result",
        "topology",
    ] {
        let mut forged = inputs.clone();
        match fault {
            "expired" => forged.hint_until = crate::now() - 1,
            "credential" => forged.descriptor["credential_id"] = json!("foreign-credential"),
            "operation" => forged.intent.operation_id = "foreign-operation".into(),
            "readiness" => forged.readiness = json!({"stream_revision": 999}).to_string(),
            "result" => forged.result["forged_extra_result"] = json!(true),
            "topology" => forged.topology += 1,
            _ => unreachable!(),
        }
        assert!(
            boundary
                .native_final_ready_mutation_ledger(&m.f.store, &tx, &proof, &captured, forged)
                .is_err(),
            "closed input forgery accepted: {fault}"
        );
        assert_eq!(
            tx.total_changes(),
            changes,
            "fixed planning path must execute no DML"
        );
        assert!(!tx.is_autocommit() && healthy.current());
    }
    let (permit, again) = boundary
        .native_final_ready_mutation_ledger(&m.f.store, &tx, &proof, &captured, inputs)
        .unwrap()
        .unwrap();
    assert_eq!(again, until);
    drop(permit);
    // General callers still exercise the independent witness derivation.
    let plan = captured
        .scoped_ready_plan_for_test(&m.f.store, &tx, &proof)
        .unwrap();
    let permit = boundary
        .native_scoped_mutation_ledger(&m.f.store, &tx, &proof, plan)
        .unwrap();
    drop(permit);
    tx.rollback().unwrap();
    drop(c);
    drop(proof);
    assert!(healthy.current());
    drop(healthy);
    assert_eq!(Store::inspect_snapshot(m.f.store.path()).unwrap(), before);
    let published =
        m.f.store
            .project_native_replacement_committed(&captured, &MetadataOnlyInstalled)
            .unwrap();
    assert_eq!(published.connection_id(), target.connection.connection_id);
}

fn scoped_row_active(c: &Connection) -> i64 {
    c.query_row(
        &format!(
            "SELECT {}('scoped-row-active','operation_effects','insert','scoped-handoff',NULL,NULL,NULL)",
            crate::authority_writer_boundary::phase_ledger::FUNCTION
        ),
        [],
        |r| r.get(0),
    )
    .unwrap()
}

/// Ported from the removed CommitBegin test
/// `scoped_rollback_and_expiry_cannot_revive_rows_or_clear_a_new_nonce`:
/// the switch-over's scoped row program ends at a SQLite rollback, a stale
/// permit's Drop cannot clear a newer one, COMMIT refuses while a program is
/// still live, and the program ends at its own cutoff.
#[test]
fn scoped_ready_row_program_ends_at_rollback_commit_refusal_and_its_cutoff() {
    let setup = setup(true);
    let m = &setup.movement;
    let captured = activation_barrier::captured(m);
    let target = captured.activation().target();
    let mut required = {
        let c = m.f.store.connection().unwrap();
        captured
            .commit_ledger_authority_decision(&m.f.store, &c, None)
            .unwrap()
            .0
    };
    required.extend([
        crate::AuthorityScope::connection(
            m.sources[0].connection_id(),
            crate::AuthorityMode::Write,
        )
        .unwrap(),
        crate::AuthorityScope::connection(
            &target.connection.connection_id,
            crate::AuthorityMode::Write,
        )
        .unwrap(),
        crate::AuthorityScope::record(
            &captured.commit_ledger_key().record,
            crate::AuthorityMode::Write,
        )
        .unwrap(),
    ]);
    let proof = m.f.store.try_acquire_authority(&required).unwrap();
    let before = Store::inspect_snapshot(m.f.store.path()).unwrap();
    let boundary = &m.f.store.authority_writer_boundary;
    let mut c = m.f.store.connection().unwrap();
    c.bind_available_mutation_authority(&m.f.store, &proof)
        .unwrap();
    let tx = c
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .unwrap();
    let plan = |tx: &Connection| {
        captured
            .scoped_ready_plan_for_test(&m.f.store, tx, &proof)
            .unwrap()
    };
    assert_eq!(scoped_row_active(&tx), 0);
    let old = boundary
        .native_scoped_mutation_ledger(&m.f.store, &tx, &proof, plan(&tx))
        .unwrap();
    assert_eq!(scoped_row_active(&tx), 1);
    // A legal rollback/new transaction while the old Rust permit lives on:
    // the rollback hook must end the old row program.
    tx.execute_batch("ROLLBACK; BEGIN IMMEDIATE").unwrap();
    assert_eq!(scoped_row_active(&tx), 0, "rollback kept the old row program");
    let fresh = boundary
        .native_scoped_mutation_ledger(&m.f.store, &tx, &proof, plan(&tx))
        .unwrap();
    assert_eq!(scoped_row_active(&tx), 1);
    drop(old);
    assert_eq!(scoped_row_active(&tx), 1, "stale permit Drop cleared a newer nonce");
    // COMMIT with an unfinished row program must refuse and roll back,
    // never publish part of the switch-over.
    assert!(tx.execute_batch("COMMIT").is_err());
    assert_eq!(scoped_row_active(&tx), 0);
    drop(fresh);
    tx.execute_batch("BEGIN IMMEDIATE").unwrap();
    let mut expiring = plan(&tx);
    let expires = crate::now() + 1;
    assert!(expiring.until.is_some_and(|limit| expires < limit));
    expiring.until = Some(expires);
    let permit = boundary
        .native_scoped_mutation_ledger(&m.f.store, &tx, &proof, expiring)
        .unwrap();
    assert_eq!(scoped_row_active(&tx), 1);
    let watchdog = std::time::Instant::now() + std::time::Duration::from_secs(3);
    while crate::now() < expires && std::time::Instant::now() < watchdog {
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    assert!(crate::now() >= expires, "clock did not cross the cutoff");
    assert_eq!(scoped_row_active(&tx), 0, "row program outlived its cutoff");
    drop(permit);
    tx.rollback().unwrap();
    drop(c);
    drop(proof);
    assert_eq!(Store::inspect_snapshot(m.f.store.path()).unwrap(), before);
}
