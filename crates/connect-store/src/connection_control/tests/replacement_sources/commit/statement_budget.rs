//! What one device replacement costs the Store, from its first allocation to
//! its published commit. The number only goes down.
use super::*;
use crate::native_handoff_pilot_for_test::{exclusive_unit_test, thread_snapshot, PilotRun};

const BUDGET: u64 = 320;

#[test]
fn a_replacement_stays_within_its_statement_budget() {
    let _exclusive = exclusive_unit_test();
    // Another test that writes without an owner makes every Store here forget
    // its facts. Count a replacement that no such write fell into.
    for _ in 0..8 {
        if let Some(statements) = statements_of_one_replacement() {
            println!("total {statements}");
            assert!(statements <= BUDGET, "{statements} statements");
            return;
        }
    }
    panic!("not counted: other tests kept writing; run this test alone");
}

fn statements_of_one_replacement() -> Option<u64> {
    let scene = prepared_target_scene_scoped(&[]);
    let pilot = PilotRun::start();
    scene
        .0
        .store
        .check_native_handoff_pilot_sql_tracing_for_test()
        .unwrap();
    pilot.reset_after_calibration();
    // On this thread only: other tests run beside this one.
    let unowned = crate::authority_facts::unowned_writes();
    let before = thread_snapshot();
    let m = fixture_prepared(true, scene);
    let read = fixture_scene_write_until(
        &m.f.store,
        &m.origin,
        &m.sources,
        &crate::AuthorityWait::new(std::time::Duration::from_secs(1)),
        None,
    )
    .unwrap();
    let attempt =
        m.f.store
            .begin_native_replacement_commit(m.origin.clone(), &read)
            .unwrap();
    let expected = attempt.expected().unwrap();
    let observed = ready(&read, &expected);
    let capture = attempt.committed(expected, &observed).unwrap();
    drop(read);
    m.f.store
        .record_native_replacement_committed(&capture)
        .unwrap();
    let statements = thread_snapshot().since(before).statements;
    let undisturbed = crate::authority_facts::unowned_writes() == unowned;
    let report = pilot.report();
    let mut step = "";
    for (name, shape, count) in &report.step_shapes {
        if name != step {
            let total: u64 = report
                .step_shapes
                .iter()
                .filter(|entry| entry.0 == *name)
                .map(|entry| entry.2)
                .sum();
            println!("== {total} {name}");
            step = name;
        }
        println!("{count:5} {shape}");
    }
    undisturbed.then_some(statements)
}

/// Queries that use only completed replacements stay remembered while one
/// runs, and no longer than that.
#[test]
fn a_running_replacement_drops_only_what_its_own_rows_can_change() {
    let m = fixture(true);
    let store = &m.f.store;
    let record: String = store
        .connection()
        .unwrap()
        .query_row(
            "SELECT operation_record_id FROM native_replacements",
            [],
            |row| row.get(0),
        )
        .unwrap();
    // Everything, so that any row may change here.
    let scopes = {
        use crate::{AuthorityMode, AuthorityScope};
        type Scope = fn(&str, AuthorityMode) -> Result<AuthorityScope>;
        let all: [(&str, Scope); 4] = [
            ("SELECT record_id FROM operations", AuthorityScope::record),
            ("SELECT id FROM conversations", AuthorityScope::conversation),
            ("SELECT id FROM connections", AuthorityScope::connection),
            ("SELECT id FROM identities", AuthorityScope::identity),
        ];
        let c = store.connection().unwrap();
        let mut scopes = Vec::new();
        for (sql, scope) in all {
            let mut ids = c.prepare(sql).unwrap();
            let ids = ids.query_map([], |row| row.get::<_, String>(0)).unwrap();
            scopes.extend(ids.map(|id| scope(&id.unwrap(), AuthorityMode::Write).unwrap()));
        }
        AuthorityScope::merged(&scopes).unwrap()
    };
    let loads = std::cell::Cell::new(0);
    let read = |sql: &str| {
        loads.set(0);
        let c = store.connection().unwrap();
        crate::authority_facts::one(&c, sql, params![], |row| {
            loads.set(loads.get() + 1);
            row.get::<_, i64>(0)
        })
        .unwrap();
        loads.get()
    };
    let marked = "SELECT /*completed replacements only*/ sum(updated_at) FROM operations";
    let plain = "SELECT sum(updated_at) FROM operations";
    let effects = "SELECT /*completed replacements only*/ count(state) FROM operation_effects";
    // What each of the three reads again after that change.
    let after = |sql: &str| {
        for query in [marked, plain, effects] {
            read(query);
            assert_eq!(read(query), 0, "{query}");
        }
        let hold = store.try_acquire_authority(&scopes).unwrap();
        let c = store.connection_with_authority(&hold).unwrap();
        let changed = c.execute(sql, params![record]);
        assert!(matches!(changed, Ok(1..)), "{sql}: {changed:?}");
        drop(c);
        drop(hold);
        [marked, plain, effects].map(read)
    };
    let own = "UPDATE operations SET updated_at=updated_at+1 WHERE record_id=?1";
    let other = "UPDATE operations SET updated_at=updated_at+1 WHERE record_id!=?1 AND command_type='connection.offer'";
    let both = "UPDATE operations SET updated_at=updated_at+1 WHERE record_id=?1 OR command_type='connection.offer'";
    assert_eq!(after(own), [0, 1, 0]);
    assert_eq!(after(other), [1, 1, 0]);
    assert_eq!(after(both), [1, 1, 0]);
    let own = "UPDATE operation_effects SET state=state WHERE operation_record_id=?1";
    let other = "UPDATE operation_effects SET state=state WHERE operation_record_id!=?1";
    assert_eq!(after(own), [0, 0, 0]);
    assert_eq!(after(other), [0, 0, 1]);
    // No query here reads the state itself.
    let committing = "UPDATE operations SET state='committing' WHERE record_id=?1";
    assert_eq!(after(committing), [0, 0, 0]);
    let done = "UPDATE operations SET state='completed' WHERE record_id=?1";
    assert_eq!(after(done), [0, 0, 0]);
    // Its rows now count as those of any other operation.
    let own = "UPDATE operation_effects SET state=state WHERE operation_record_id=?1";
    assert_eq!(after(own), [0, 0, 1]);
}
