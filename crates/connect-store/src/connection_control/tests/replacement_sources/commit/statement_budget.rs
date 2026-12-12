//! What one device replacement costs the Store, from its first allocation to
//! its projected switch-over. The number only goes down. Admission and
//! capture write nothing; the switch-over writes the setup once.
use super::*;
use crate::native_handoff_pilot_for_test::{exclusive_unit_test, thread_snapshot, PilotRun};

const BUDGET: u64 = 320;
/// Admission reads its fresh facts and holds the commit in memory.
const ADMISSION: u64 = 8;
/// Capture confirms the held commit in memory: no statement at all.
const CAPTURE: u64 = 0;
/// The switch-over: below the 92 it took when admission and capture wrote.
const PROJECTION: u64 = 91;

#[test]
fn a_replacement_stays_within_its_statement_budget() {
    let _exclusive = exclusive_unit_test();
    // Another test that writes without an owner makes every Store here forget
    // its facts. Count a replacement that no such write fell into.
    for _ in 0..8 {
        if let Some(counted) = statements_of_one_replacement() {
            println!(
                "admission {} capture {} projection {} total {}",
                counted.admission, counted.capture, counted.projection, counted.total
            );
            assert!(counted.total <= BUDGET, "{} statements", counted.total);
            assert!(counted.admission <= ADMISSION, "{counted:?}");
            assert!(counted.capture <= CAPTURE, "{counted:?}");
            assert!(counted.projection <= PROJECTION, "{counted:?}");
            return;
        }
    }
    panic!("not counted: other tests kept writing; run this test alone");
}

#[derive(Debug)]
struct Counted {
    admission: u64,
    capture: u64,
    projection: u64,
    total: u64,
}

fn statements_of_one_replacement() -> Option<Counted> {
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
    let admitted = thread_snapshot();
    let attempt =
        m.f.store
            .begin_native_replacement_commit(m.origin.clone(), &read)
            .unwrap();
    let admission = thread_snapshot().since(admitted).statements;
    let expected = attempt.expected().unwrap();
    let observed = ready(&read, &expected);
    let capture = attempt.committed(expected, &observed).unwrap();
    drop(read);
    let captured = thread_snapshot();
    m.f.store
        .record_native_replacement_committed(&capture)
        .unwrap();
    let capture_statements = thread_snapshot().since(captured).statements;
    let projected = thread_snapshot();
    m.f.store
        .project_native_replacement_committed(&capture, &MetadataOnlyInstalled)
        .unwrap();
    let projection = thread_snapshot().since(projected).statements;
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
    undisturbed.then_some(Counted {
        admission,
        capture: capture_statements,
        projection,
        total: statements,
    })
}

/// So that a test may change any row.
fn every_row(store: &crate::Store) -> Vec<crate::AuthorityScope> {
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
    let scopes = every_row(store);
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

/// What is known about one operation holds while only others change.
#[test]
fn a_change_to_one_operation_keeps_what_is_known_of_the_others() {
    let m = fixture(true);
    let store = &m.f.store;
    let ids = |sql: &str| {
        let c = store.connection().unwrap();
        c.query_row(sql, [], |row| {
            Ok([row.get::<_, String>(0)?, row.get::<_, String>(1)?])
        })
        .unwrap()
    };
    let a = ids("SELECT record_id,operation_id FROM operations o JOIN native_replacements n ON n.operation_record_id=o.record_id");
    let b = ids("SELECT record_id,operation_id FROM operations WHERE command_type='connection.offer' ORDER BY record_id LIMIT 1");
    let scopes = every_row(store);
    let loads = std::cell::Cell::new(0);
    let read = |sql: &str, [record, operation]: &[String; 2]| {
        loads.set(0);
        let c = store.connection().unwrap();
        crate::authority_facts::one(&c, sql, params![record, operation], |row| {
            loads.set(loads.get() + 1);
            row.get::<_, i64>(0)
        })
        .unwrap();
        loads.get()
    };
    // Whether A and then B is read again after that change.
    let after = |query: &str, sql: &str| {
        for one in [&a, &b] {
            read(query, one);
            assert_eq!(read(query, one), 0, "{query}");
        }
        let hold = store.try_acquire_authority(&scopes).unwrap();
        let c = store.connection_with_authority(&hold).unwrap();
        // A journal row here stands in for one append writes and reports.
        let params = params![a[0], a[1], b[0], b[1]];
        let changed = if sql.starts_with("INSERT INTO journal") {
            crate::journal_append::insert_as_append(&c, sql, params)
        } else {
            c.execute(sql, params)
        };
        assert!(matches!(changed, Ok(1..)), "{sql}: {changed:?}");
        drop(c);
        drop(hold);
        [read(query, &a), read(query, &b)]
    };

    let effects = "SELECT /*rows of operation ?1*/ count(state)+length(?2)*0 FROM operation_effects WHERE operation_record_id=?1";
    let touch = "UPDATE operation_effects SET state=state WHERE ?2||?4!='' AND operation_record_id";
    assert_eq!(after(effects, &format!("{touch}=?1 AND ?3!=''")), [1, 0]);
    assert_eq!(after(effects, &format!("{touch}=?3 AND ?1!=''")), [0, 1]);
    assert_eq!(after(effects, &format!("{touch} IN (?1,?3)")), [1, 1]);
    // A query that does not say whose rows it uses depends on all of them.
    let unmarked = effects.replace("/*rows of operation ?1*/ ", "");
    assert_eq!(after(&unmarked, &format!("{touch}=?1 AND ?3!=''")), [1, 1]);
    // No trigger reports a row that a conflict replaces.
    let replace = touch.replace("UPDATE", "UPDATE OR REPLACE");
    assert_eq!(after(effects, &format!("{replace}=?1 AND ?3!=''")), [1, 1]);
    // What else the query reads still counts for everyone.
    let joined = "SELECT /*rows of operation ?1*/ count(state)+(SELECT max(revision) FROM connections)+length(?2)*0 FROM operation_effects WHERE operation_record_id=?1";
    let routes = "UPDATE connections SET revision=revision+1 WHERE ?1||?2||?3||?4!=''";
    assert_eq!(after(joined, routes), [1, 1]);

    // An event can name its operation in three ways.
    let events = "SELECT /*rows of operation ?1 ?2*/ count(*) FROM journal WHERE operation_record_id=?1 OR json_extract(data_json,'$.decision_record_id')=?1 OR json_extract(data_json,'$.operation_id')=?2";
    let mut next = 0;
    let mut event = |record: &str, data: &str| {
        next += 1;
        // The row carries what an append derives: the operation an owner's
        // event names is added to its body.
        let owned = format!(
            "(SELECT operation_id FROM operations WHERE record_id={record} AND owner_id=recipient)"
        );
        format!("INSERT INTO journal(id,recipient,conversation_id,kind,operation_record_id,data_json,recipient_participant_id,recipient_epoch,resource_revision,source_json,observed_at) SELECT 'named-{next}',recipient,conversation_id,kind,{record},CASE WHEN json_extract({data},'$.operation_id') IS NULL AND {owned} IS NOT NULL THEN json_set({data},'$.operation_id',{owned}) ELSE {data} END,recipient_participant_id,recipient_epoch,resource_revision,source_json,observed_at FROM journal WHERE operation_record_id=?1 AND ?2||?3||?4!='' LIMIT 1")
    };
    assert_eq!(after(events, &event("?1", "'{}'")), [1, 0]);
    assert_eq!(after(events, &event("?3", "'{}'")), [0, 1]);
    let decision = "json_object('decision_record_id',?1)";
    assert_eq!(after(events, &event("?3", decision)), [1, 1]);
    assert_eq!(after(events, &event("NULL", decision)), [1, 0]);
    let operation = "json_object('operation_id',?4)";
    assert_eq!(after(events, &event("NULL", operation)), [0, 1]);
    assert_eq!(after(events, &event("NULL", "'{}'")), [0, 0]);

    // The same operation, found by its operation ID.
    // This operation is no control mutation, which only that trigger minds.
    let hold = store.try_acquire_authority(&scopes).unwrap();
    let c = store.connection_with_authority(&hold).unwrap();
    c.execute_batch("DROP TRIGGER control_receipt_binding")
        .unwrap();
    drop(c);
    drop(hold);
    let found = "SELECT /*rows of operation ?2*/ count(*)+length(?1)*0 FROM operations o JOIN operation_control_receipts x ON x.operation_record_id=o.record_id WHERE o.operation_id=?2";
    let receipt = "INSERT INTO operation_control_receipts(operation_record_id,resources_json,actor_authority) SELECT ?3,'[]','unbound' WHERE ?1||?2||?4!=''";
    assert_eq!(after(found, receipt), [0, 1]);
}
