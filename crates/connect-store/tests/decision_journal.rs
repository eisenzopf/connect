//! A decision must be discoverable from its original append, even on replay.
#[path = "common/decision_journal.rs"]
mod verification;
use connect_protocol::{
    conversations::CreateRequest,
    transitions::{OperationAction, OperationRecord, OperationState},
    Limits, Operation, Outcome,
};
use connect_store::{
    native_handoff_pilot_for_test::{snapshot, PilotRun},
    Scope, Store,
};
use rusqlite::Connection;
use serde_json::json;
use std::{sync::Mutex, time::Instant};
use verification::{counts, one_append, verify_link};

// The Store progress hook includes every pooled connection in this process.
// Hold the lock through Store teardown so another case cannot enter its trace.
static TRACE: Mutex<()> = Mutex::new(());

fn calibrate(store: &Store, pilot: &PilotRun) {
    store
        .check_native_handoff_pilot_sql_tracing_for_test()
        .unwrap();
    let calibration = pilot.report();
    assert!(
        calibration.calibrated && calibration.traced_writers > 0 && calibration.traced_readers > 0
    );
    assert_eq!(
        calibration.connection_read_canaries,
        calibration.traced_readers + calibration.traced_writers
    );
    assert_eq!(calibration.calibration_writer_sql.nested, 2);
    let (ticks, triggers) = pilot.vm_progress_and_triggers();
    assert!(ticks > 0 && triggers > 0);
    pilot.reset_after_calibration();
}

// Meter the complete public decision including authority acquisition. Exclude
// setup, direct invariant checks and the caller's separate GET requests.
// Progress includes trigger instructions and may include preparation work.
fn measured(
    pilot: &PilotRun,
    store: &Store,
    key: &str,
    action: &OperationAction,
    phase: &str,
) -> OperationRecord {
    let request = action.clone();
    let before = snapshot();
    let (base, markers) = pilot.vm_progress_and_triggers();
    let start = Instant::now();
    let decision = store.execute_operation_action(key, request).unwrap();
    let elapsed_us = start.elapsed().as_micros();
    let (ticks, triggers) = pilot.vm_progress_and_triggers();
    let sql = snapshot().since(before);
    let triggers = triggers - markers;
    let nested = sql
        .nested
        .checked_sub(triggers)
        .expect("trigger accounting");
    let executed = sql.top_level() + nested;
    eprintln!(
        "decision={} phase={phase} Store={sql:?} trigger_markers={triggers} nested_traces={nested} executed={executed} vm_progress={} elapsed_us={elapsed_us}",
        decision.operation_id, ticks - base,
    );
    assert_eq!(executed, sql.statements - triggers);
    assert_eq!(sql.select, 0);
    assert_eq!(sql.nested, 0);
    assert_eq!(sql.with_cte, 0);
    assert_eq!(triggers, 0);
    if phase == "new" {
        assert_eq!(sql.dml, 2);
        assert!(ticks > base);
    }
    assert_eq!(sql.other, 0);
    if phase != "new" {
        assert_eq!(sql.dml, 0, "an observed decision must be read only");
        assert_eq!(sql.with_cte, 0, "unclassified replay CTE");
        assert_eq!(sql.nested, 0, "unexpected nested replay SQL");
        assert_eq!(sql.pragma, 0, "unexpected replay PRAGMA");
        assert_eq!(triggers, 0, "replay must never fire a write trigger");
    }
    decision
}

fn verify_replay(
    pilot: &PilotRun,
    reopened: &Store,
    sql: &Connection,
    key: &str,
    action: &OperationAction,
    decision: &OperationRecord,
    target: &OperationRecord,
) {
    let count = counts(sql);
    assert_eq!(measured(pilot, reopened, key, action, "restart"), *decision);
    assert_eq!(get(reopened, key, &decision.operation_id), *decision);
    assert_eq!(get(reopened, key, &target.operation_id), *target);
    assert_eq!(counts(sql), count);
}

fn get(store: &Store, key: &str, id: &str) -> OperationRecord {
    store
        .execute_operation_action(
            key,
            OperationAction::Get {
                operation_id: id.into(),
            },
        )
        .unwrap()
}

fn create(path: &std::path::Path) -> (Store, String, String) {
    let store = Store::initialize_owned_for_test(path, Limits::default()).unwrap();
    let owner = store.create_identity("owner").unwrap().id;
    let members = vec![store.create_identity("peer").unwrap().id];
    let key = store
        .issue(
            &owner,
            Scope::operator(),
            chrono::Utc::now().timestamp() + 3600,
        )
        .unwrap()
        .id;
    let Outcome::Conversation(room) = store
        .execute(
            &key,
            &Operation::Create {
                request_id: "create".into(),
                request: CreateRequest::persistent(members),
            },
        )
        .unwrap()
    else {
        panic!("expected conversation")
    };
    store.load_runtime_memberships().unwrap();
    (store, key, room.id)
}

#[test]
fn causal_page_is_a_top_level_read_on_the_real_operation_get() {
    let _exclusive = TRACE.lock().unwrap_or_else(|e| e.into_inner());
    let pilot = PilotRun::start_with_progress();
    let dir = tempfile::tempdir().unwrap();
    let (store, key, room) = create(&dir.path().join("state.sqlite3"));
    let opening = get(&store, &key, "create");
    let saved = store
        .execute_operation_action(
            &key,
            OperationAction::Cancel {
                operation_id: "late-cancel".into(),
                target_operation_id: "create".into(),
                reason: None,
            },
        )
        .unwrap();
    assert_eq!(saved.causal_event_ids.len(), 1);
    calibrate(&store, &pilot);
    let (before, markers) = pilot.vm_progress_and_triggers();
    let original = get(&store, &key, "late-cancel");
    assert_eq!(original, saved);
    assert_eq!(original.state, OperationState::Completed);
    assert_eq!(get(&store, &key, "late-cancel"), original);
    assert_eq!(get(&store, &key, "create"), opening);
    // A mounted receipt is immutable. An unrelated caller holding a read
    // grant on this same room must not exclude either kind of status lookup.
    let reader = store
        .read_authority(
            &key,
            Some(&room),
            &connect_store::AuthorityWait::new(std::time::Duration::from_secs(1)),
        )
        .unwrap();
    for record in [&opening, &original] {
        let claim = connect_store::PeerOperationClaim {
            action: OperationAction::Get {
                operation_id: record.operation_id.clone(),
            },
            conversation_id: record.conversation_id.clone(),
            session_id: None,
            connection_id: None,
        };
        assert_eq!(
            &store
                .execute_operation_action_with_authority(&key, claim.action.clone(), &reader)
                .unwrap(),
            record
        );
        let (view, recovered) = store
            .observe_operation_get_with_recovery(&key, &claim, None)
            .unwrap();
        assert!(!recovered);
        assert_eq!(&view.operation, record);
        assert!(view.intent.is_none() && view.bridge.is_none() && view.phase.is_none());
    }
    let (after, triggers) = pilot.vm_progress_and_triggers();
    let report = pilot.report();
    let pages: u64 = report
        .all_shapes
        .iter()
        .filter(|(sql, _)| sql.starts_with("-- Deduplicate journal rows"))
        .map(|(_, count)| *count)
        .sum();
    // Both planning and the GET must use the signed original's event.
    assert_eq!(pages, 0, "mounted GET read the legacy causal journal");
    assert_eq!((report.sql.statements, after - before), (0, 0));
    assert_eq!(report.sql.select, 0, "mounted GET queried SQLite");
    eprintln!(
        "mounted GET {:?} vm_progress={}",
        report.sql,
        after - before
    );
    assert_eq!(markers, triggers);
    assert_eq!(report.sql.nested, 0);
    assert_eq!(report.sql.with_cte, 0);
    assert_eq!(report.sql.other, 0);
    assert_eq!(report.sql.dml, 0);
    assert_eq!(
        report.sql.statements,
        report.sql.select + report.sql.transaction
    );
}

#[test]
fn terminal_cancel_appends_one_immutable_decision_and_replays_it() {
    let _exclusive = TRACE.lock().unwrap_or_else(|e| e.into_inner());
    let pilot = PilotRun::start_with_progress();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state.sqlite3");
    let (store, key, _) = create(&path);
    let sql = Connection::open(&path).unwrap();
    let original = get(&store, &key, "create");
    assert_eq!(original.state, OperationState::Completed);
    let before = counts(&sql);
    let cancel = OperationAction::Cancel {
        operation_id: "cancel-create".into(),
        target_operation_id: "create".into(),
        reason: None,
    };
    calibrate(&store, &pilot);
    let decision = measured(&pilot, &store, &key, &cancel, "new");
    assert_eq!(decision.state, OperationState::Completed);
    assert_eq!(
        decision.result,
        Some(
            json!({"target_operation_id":"create", "state_at_decision":"completed",
                    "disposition":"already_terminal", "evidence_id":null})
        )
    );
    assert_eq!(decision.causal_event_ids.len(), 1);
    verify_link(&store, &sql, &decision, &original, false);
    assert_eq!(
        measured(&pilot, &store, &key, &cancel, "live replay"),
        decision
    );
    assert_eq!(get(&store, &key, "create"), original);
    one_append(&sql, before);
    drop(store);
    let reopened = Store::open_owned_for_test(&path, Limits::default()).unwrap();
    reopened.load_runtime_memberships().unwrap();
    verify_replay(&pilot, &reopened, &sql, &key, &cancel, &decision, &original);
    one_append(&sql, before);
}
