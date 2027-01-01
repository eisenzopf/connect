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

/// The same replacement plus every statement its triggers ran. Base 8a8c6c3
/// is recorded in phase2-progress.txt; the number only goes down.
#[test]
fn a_replacement_with_its_trigger_bodies_stays_within_budget() {
    let _exclusive = exclusive_unit_test();
    let scene = prepared_target_scene_scoped(&[]);
    use crate::connection_control::tests::native_wire::offer_statements as counter;
    let bodies = counter::start_trigger_trace(&scene.0.store);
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
    m.f.store
        .project_native_replacement_committed(&capture, &MetadataOnlyInstalled)
        .unwrap();
    let (triggers, by_trigger) = counter::finish_trigger_trace(&m.f.store, bodies);
    let (ran, ran_by) = counter::executed_bodies();
    // Trace and profile share one hook: count the top level in its own run.
    let top = (0..8)
        .find_map(|_| statements_of_one_replacement().map(|c| c.total))
        .expect("not counted: other tests kept writing; run this test alone");
    for (name, (fired, body)) in &by_trigger {
        let executed = ran_by.get(name).copied().unwrap_or(0);
        println!("trigger {fired:4} fired {body:5} statements {executed:5} executed {name}");
    }
    println!(
        "connection.replace top-level {top} trigger bodies {triggers} total {}",
        top + triggers
    );
    println!(
        "connection.replace top-level {top} executed trigger body statements {ran} total {}",
        top + ran
    );
    assert!(triggers > 0 && ran > 0, "missing Store trigger trace");
    assert!(
        top + triggers <= REPLACE_WITH_TRIGGERS,
        "traced {}",
        top + triggers
    );
    assert!(top + ran <= REPLACE_EXECUTED, "executed {}", top + ran);
}
// Mac Store fixture at 4eea34a0. Count both the conservative estimate
// (all bodies of fired triggers) and statements that actually executed.
// The signed, end-to-end replacement has its own acceptance budget.
const REPLACE_WITH_TRIGGERS: u64 = 479;
const REPLACE_EXECUTED: u64 = 326;

/// One replacement, from its prepared scene to the projected commit;
/// `before` runs on the scene's Store first.
fn one_replacement_after(before: &dyn Fn(&crate::Store), after: &dyn Fn(&crate::Store)) {
    let scene = prepared_target_scene_scoped(&[]);
    before(&scene.0.store);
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
    m.f.store
        .project_native_replacement_committed(&capture, &MetadataOnlyInstalled)
        .unwrap();
    after(&m.f.store);
}

/// What each writer program's footprint checks cost one replacement, as for
/// the offer (`offer_guard_check_costs`). Run alone with `--ignored`.
#[test]
#[ignore = "measurement"]
fn replace_guard_check_costs() {
    let _exclusive = exclusive_unit_test();
    use crate::connection_control::tests::native_wire::offer_statements as counter;
    let bodies = std::cell::RefCell::new(None);
    let fired = std::cell::RefCell::new(Vec::new());
    one_replacement_after(
        &|store| *bodies.borrow_mut() = Some(counter::start_trigger_trace(store)),
        &|store| {
            let (_, by) = counter::finish_trigger_trace(store, bodies.borrow_mut().take().unwrap());
            *fired.borrow_mut() = counter::fired_writer_programs(&by);
        },
    );
    let steps = |name: &str, footprint: bool| {
        let total = std::cell::Cell::new(0);
        one_replacement_after(
            &|store| {
                counter::swap_program(store, name, footprint);
                counter::start_vm_steps(store);
            },
            &|store| total.set(counter::finish_vm_steps(store)),
        );
        total.get()
    };
    for (name, count) in fired.take() {
        let with = steps(&name, true);
        let without = steps(&name, false);
        println!(
            "guard replace {name} fired {count} with {with} without {without} cost {}",
            with as i64 - without as i64
        );
    }
}

/// Wall time of 50 replacements (median of three runs), each on its own
/// prepared scene; only the span `replace_vm_steps` counts is timed.
/// Run alone with `--ignored`.
#[test]
#[ignore = "measurement"]
fn replace_wall_time() {
    let _exclusive = exclusive_unit_test();
    let mut runs = Vec::new();
    for _ in 0..3 {
        let total = std::cell::Cell::new(std::time::Duration::ZERO);
        let began = std::cell::Cell::new(None);
        for _ in 0..50 {
            one_replacement_after(&|_| began.set(Some(std::time::Instant::now())), &|_| {
                total.set(total.get() + began.take().unwrap().elapsed())
            });
        }
        runs.push(total.get());
    }
    runs.sort();
    println!("50 connection.replace wall {runs:?} median {:?}", runs[1]);
    // Blocking waits (sleeps, timed waits) on this thread, by call site, over
    // all three runs including scene preparation.
    for ((file, line), (count, total)) in crate::native_handoff_pilot_for_test::waits() {
        println!("   wait {file}:{line}: {count} waits, {total:?}");
    }
}

/// SQLite VM instructions on the primary connection for the same span as the
/// trigger-body count above. Includes trigger predicates hidden from traces.
#[test]
fn replace_vm_steps() {
    let _exclusive = exclusive_unit_test();
    use crate::connection_control::tests::native_wire::offer_statements as counter;
    let mut steps = Vec::new();
    for _ in 0..3 {
        let scene = prepared_target_scene_scoped(&[]);
        counter::start_vm_steps(&scene.0.store);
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
        m.f.store
            .project_native_replacement_committed(&capture, &MetadataOnlyInstalled)
            .unwrap();
        steps.push(counter::finish_vm_steps(&m.f.store));
    }
    println!("connection.replace vm steps {steps:?}");
    // The three isolated baseline trials took 30,840–30,845 steps.
    for observed in steps {
        assert!((1..=31_000).contains(&observed), "VM steps: {observed}");
    }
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
    let f = Fixture::new();
    let store = &f.store;
    let owner = store.revalidate(&f.keys[0]).unwrap().identity_id;
    for operation in ["operation-a", "operation-b"] {
        let c = f.controlled_conversation_writer(0);
        let c = store.connection_with_authority(&c).unwrap();
        c.execute("INSERT INTO operations(record_id,tenant_id,owner_id,operation_id,digest,command_type,state,intent_json,created_at,updated_at) VALUES('record-of-'||?1,'tnt_default',?2,?1,'d','session.handoff','accepted','{}',?3,?3)",params![operation, owner, crate::now()]).unwrap();
        c.execute("INSERT INTO operation_effects(id,operation_record_id,provider,correlation_key,idempotency_mode,state) VALUES('effect-of-'||?1,'record-of-'||?1,'fixture',?1,'none','prepared')",[operation]).unwrap();
    }
    let ids = |sql: &str| {
        let c = store.connection().unwrap();
        c.query_row(sql, [], |row| {
            Ok([row.get::<_, String>(0)?, row.get::<_, String>(1)?])
        })
        .unwrap()
    };
    let a = ids("SELECT record_id,operation_id FROM operations WHERE operation_id='operation-a'");
    let b = ids("SELECT record_id,operation_id FROM operations WHERE operation_id='operation-b'");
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
    let joined = "SELECT /*rows of operation ?1*/ count(state)+(SELECT max(revision) FROM conversations)+length(?2)*0 FROM operation_effects WHERE operation_record_id=?1";
    let routes = "UPDATE conversations SET revision=revision+1 WHERE ?1||?2||?3||?4!=''";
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
