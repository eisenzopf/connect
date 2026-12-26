use super::*;
use crate::{Limits, Store};

/// A disposable store file whose external-effect rows are written directly.
/// The per-row writer guards need a live Store unit, so this fixture removes
/// only those guards; the table's own immutability trigger stays installed.
fn fixture() -> (tempfile::TempDir, std::path::PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state.sqlite3");
    drop(Store::initialize_owned_for_test(&path, Limits::default()).unwrap());
    let c = Connection::open(&path).unwrap();
    let guards: Vec<String> = c
        .prepare("SELECT name FROM sqlite_schema WHERE type='trigger' AND tbl_name='external_effects' AND name LIKE 'connect_writer_%'")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    assert_eq!(guards.len(), 3);
    for name in guards {
        c.execute_batch(&format!("DROP TRIGGER \"{name}\""))
            .unwrap();
    }
    (dir, path)
}
fn open(path: &std::path::Path) -> Connection {
    let c = Connection::open(path).unwrap();
    // The operation row is not part of this fixture.
    c.execute_batch("PRAGMA foreign_keys=OFF").unwrap();
    c
}
fn effect<'a>(id: &'a str, key: &'a str) -> Effect<'a> {
    Effect {
        id,
        operation_record_id: "opr_fixture",
        provider: "vapi-telephone",
        idempotency_key: key,
        provider_ref: None,
    }
}
fn state(c: &Connection, id: &str) -> String {
    c.query_row(
        "SELECT state FROM external_effects WHERE id=?1",
        [id],
        |r| r.get(0),
    )
    .unwrap()
}
fn count(c: &Connection) -> u64 {
    c.query_row("SELECT count(*) FROM external_effects", [], |r| r.get(0))
        .unwrap()
}

#[test]
fn external_effect_crash_between_begin_and_settle_reconciles_to_unknown_without_resubmission() {
    let (_dir, path) = fixture();
    {
        let c = open(&path);
        begin(&c, &effect("create", "call-1")).unwrap();
        assert_eq!(state(&c, "create"), "submitting");
        // The process stops here: the provider request may or may not have left.
    }
    let c = open(&path);
    let mut asked = Vec::new();
    let reconciled = reconcile_at_start(&c, None, |pending| {
        asked.push(pending.idempotency_key.clone());
        Ok(None)
    })
    .unwrap();
    assert_eq!((reconciled, asked), (1, vec!["call-1".to_owned()]));
    assert_eq!(state(&c, "create"), "unknown");
    // Restart never submits again: the same provider key is refused and a
    // second reconciliation finds nothing left to reconcile.
    let again = begin(&c, &effect("create-retry", "call-1")).unwrap_err();
    assert_eq!(again.code, "conflict");
    assert_eq!(reconcile_at_start(&c, None, |_| unreachable!()).unwrap(), 0);
    assert_eq!(count(&c), 1);
    // A later authenticated status answer may still settle the unknown row.
    settle(&c, "create", Outcome::Confirmed, Some("provider-1"), None).unwrap();
    assert_eq!(state(&c, "create"), "confirmed");
    // The writer, not a trigger, keeps terminal evidence final.
    assert_eq!(
        settle(&c, "create", Outcome::Unknown, None, None)
            .unwrap_err()
            .code,
        "conflict"
    );
    assert_eq!(state(&c, "create"), "confirmed");
}

/// Counter-tests for the rules `settle` enforces now that no trigger does:
/// each forbidden change is refused and writes nothing.
#[test]
fn external_effect_writer_refuses_forbidden_changes() {
    let (_dir, path) = fixture();
    let c = open(&path);
    let row = |id: &str| -> (String, String, String, String, Option<String>, i64) {
        c.query_row(
            "SELECT operation_record_id,provider,idempotency_key,state,provider_ref,created_at FROM external_effects WHERE id=?1",
            [id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?, r.get(5)?)),
        )
        .unwrap()
    };
    begin(&c, &effect("final", "final-key")).unwrap();
    settle(&c, "final", Outcome::Confirmed, Some("ref-1"), None).unwrap();
    let confirmed = row("final");
    // Confirmed evidence cannot become failed or unknown.
    for outcome in [Outcome::Failed, Outcome::Unknown] {
        assert_eq!(
            settle(&c, "final", outcome, None, None).unwrap_err().code,
            "conflict"
        );
    }
    // A known provider reference is never replaced, even by a same-state repeat.
    settle(&c, "final", Outcome::Confirmed, Some("ref-2"), None).unwrap();
    // Identity columns are never written by any path.
    assert_eq!(row("final"), confirmed);
    // Failed evidence is final as well.
    begin(&c, &effect("lost", "lost-key")).unwrap();
    settle(&c, "lost", Outcome::Failed, None, None).unwrap();
    assert!(settle(&c, "lost", Outcome::Confirmed, Some("late"), None).is_err());
    assert_eq!(state(&c, "lost"), "failed");
    // Settled or unknown rows never return to submitting: mark_unknown and
    // settle_pending leave terminal rows alone, and no path writes submitting.
    assert_eq!(mark_unknown(&c, "final").unwrap(), 0);
    assert_eq!(
        settle_pending(&c, "lost", Outcome::Confirmed, None, None).unwrap(),
        0
    );
    begin(&c, &effect("uncertain", "uncertain-key")).unwrap();
    mark_unknown(&c, "uncertain").unwrap();
    assert_eq!(mark_unknown(&c, "uncertain").unwrap(), 0);
    assert_eq!(reconcile_at_start(&c, None, |_| unreachable!()).unwrap(), 0);
    assert_eq!(state(&c, "uncertain"), "unknown");
    // An unknown id is refused rather than silently ignored.
    assert!(settle(&c, "missing", Outcome::Confirmed, None, None).is_err());
}

#[test]
fn external_effect_restart_uses_a_status_answer_where_the_provider_has_one() {
    let (_dir, path) = fixture();
    {
        let c = open(&path);
        begin(&c, &effect("answered", "call-a")).unwrap();
        begin(&c, &effect("silent", "call-b")).unwrap();
    }
    let c = open(&path);
    let reconciled = reconcile_at_start(&c, Some("opr_fixture"), |pending| {
        Ok((pending.idempotency_key == "call-a").then(|| Answer {
            outcome: Outcome::Confirmed,
            provider_ref: Some("provider-a".into()),
            observation: Some(OBSERVED.into()),
        }))
    })
    .unwrap();
    assert_eq!(reconciled, 2);
    assert_eq!(state(&c, "answered"), "confirmed");
    assert_eq!(state(&c, "silent"), "unknown");
    let reference: String = c
        .query_row(
            "SELECT provider_ref FROM external_effects WHERE id='answered'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(reference, "provider-a");
    // Another operation's pending row is not touched by a scoped pass.
    begin(
        &c,
        &Effect {
            operation_record_id: "opr_other",
            ..effect("other", "call-c")
        },
    )
    .unwrap();
    assert_eq!(
        reconcile_at_start(&c, Some("opr_fixture"), |_| Ok(None)).unwrap(),
        0
    );
    assert_eq!(state(&c, "other"), "submitting");
}

#[test]
fn external_effect_duplicate_idempotency_keys_are_refused() {
    let (_dir, path) = fixture();
    let c = open(&path);
    begin(&c, &effect("first", "same-key")).unwrap();
    // Same provider and key under another id: refused, before any send.
    assert_eq!(
        begin(&c, &effect("second", "same-key")).unwrap_err().code,
        "conflict"
    );
    // Same id again: refused as well.
    assert_eq!(
        begin(&c, &effect("first", "other-key")).unwrap_err().code,
        "conflict"
    );
    // A recorded observation with another id but the same key is refused.
    assert!(record(&c, &effect("third", "same-key"), Outcome::Confirmed, None).is_err());
    // The same key under another provider is a different submission.
    begin(
        &c,
        &Effect {
            provider: "sip-initial",
            ..effect("sip", "same-key")
        },
    )
    .unwrap();
    // Recording the same id twice is idempotent and reports the replay.
    assert!(record(
        &c,
        &effect("cleanup", "cleanup-key"),
        Outcome::Confirmed,
        None
    )
    .unwrap());
    assert!(!record(
        &c,
        &effect("cleanup", "cleanup-key"),
        Outcome::Confirmed,
        None
    )
    .unwrap());
    assert_eq!(count(&c), 3);
    // Unknown states and invalid observations are refused by the schema.
    assert!(c
        .execute(
            "UPDATE external_effects SET state='prepared' WHERE id='first'",
            []
        )
        .is_err());
    assert!(c
        .execute(
            "UPDATE external_effects SET observation_json='{' WHERE id='first'",
            []
        )
        .is_err());
}

thread_local! {
    static TRACED: std::cell::RefCell<Vec<String>> = const { std::cell::RefCell::new(Vec::new()) };
}
fn traced(sql: &str) {
    TRACED.with(|t| t.borrow_mut().push(sql.to_owned()));
}
/// Statements SQLite runs for one call: each top-level statement plus every
/// statement in the body of each trigger it fires (legacy trace reports a
/// fired trigger as `-- name`).
fn statements(c: &mut Connection, run: impl FnOnce(&Connection)) -> (usize, Vec<String>) {
    TRACED.with(|t| t.borrow_mut().clear());
    c.trace(Some(traced));
    run(c);
    c.trace(None);
    let events = TRACED.with(|t| t.borrow().clone());
    let mut total = 0;
    let mut fired = Vec::new();
    for event in events {
        if let Some(name) = event.strip_prefix("-- TRIGGER ") {
            let body: String = c
                .query_row(
                    "SELECT sql FROM sqlite_schema WHERE type='trigger' AND name=?1",
                    [name.trim()],
                    |r| r.get(0),
                )
                .unwrap();
            let after = body.split_once("BEGIN").map(|v| v.1).unwrap_or("");
            total += after.matches(';').count().max(1);
            fired.push(name.trim().to_owned());
        } else if !event.starts_with("--") {
            total += 1;
        }
    }
    (total, fired)
}

/// The owner's rule: no unnecessary write; trigger bodies count. External
/// effect integrity is enforced by the single writer, so begin and settle
/// each run exactly one statement and fire no migration trigger.
#[test]
fn external_effect_begin_and_settle_run_one_statement_each() {
    let (_dir, path) = fixture();
    let mut c = open(&path);
    let (begin_count, begin_fired) = statements(&mut c, |c| {
        begin(c, &effect("measured", "measured-key")).unwrap()
    });
    let (settle_count, settle_fired) = statements(&mut c, |c| {
        settle(c, "measured", Outcome::Confirmed, Some("ref"), None).unwrap();
    });
    println!("begin {begin_count} {begin_fired:?}; settle {settle_count} {settle_fired:?}");
    // The per-row writer guards every table carries are generated in Rust and
    // removed by this fixture; report the statements each adds per fire.
    let dir = tempfile::tempdir().unwrap();
    let fresh = dir.path().join("state.sqlite3");
    drop(Store::initialize_owned_for_test(&fresh, Limits::default()).unwrap());
    let raw = Connection::open(&fresh).unwrap();
    for action in ["insert", "update"] {
        let body: String = raw
            .query_row(
                "SELECT sql FROM sqlite_schema WHERE name=?1",
                [format!("connect_writer_external_effects_{action}")],
                |r| r.get(0),
            )
            .unwrap();
        let after = body.split_once("BEGIN").map(|v| v.1).unwrap_or("");
        println!(
            "writer guard {action}: {} statements",
            after.matches(';').count()
        );
    }
    assert_eq!((begin_count, settle_count), (1, 1));
}
