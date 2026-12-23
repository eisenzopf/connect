#![allow(clippy::unwrap_used)]
use super::*;
use crate::{AuthorityMode, AuthorityScope, Scope, Store};
use connect_protocol::{Limits, Operation, Outcome};
mod lifecycle;
mod runtime;

struct Fixture {
    _dir: tempfile::TempDir,
    store: Store,
    /// alice, bob, carol are members; dave is not.
    ids: Vec<String>,
    cid: String,
}

impl Fixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let store =
            Store::initialize_owned_for_test(&dir.path().join("state.sqlite3"), Limits::default())
                .unwrap();
        let mut ids = vec![];
        let mut keys = vec![];
        for alias in ["alice", "bob", "carol", "dave"] {
            let id = store.create_identity(alias).unwrap().id;
            keys.push(
                store
                    .issue(&id, Scope::operator(), crate::now() + 3600)
                    .unwrap()
                    .id,
            );
            ids.push(id);
        }
        let Outcome::Conversation(conversation) = store
            .execute(
                &keys[0],
                &Operation::Create {
                    request_id: "create".into(),
                    request: connect_protocol::conversations::CreateRequest::persistent(
                        ids[1..3].to_vec(),
                    ),
                },
            )
            .unwrap()
        else {
            panic!()
        };
        Self {
            _dir: dir,
            store,
            ids,
            cid: conversation.id,
        }
    }
}

/// The writer's values only, as the former writers inserted them.
const RAW_SQL: &str = "INSERT INTO journal(id,recipient,conversation_id,kind,message_id,session_json,artifact_json,call_json,data_json,source_json,operation_record_id,resource_revision,recipient_participant_id,recipient_epoch,observed_at)
 SELECT value->>'id',value->>'recipient',value->>'conversation_id',value->>'kind',value->>'message_id',value->>'session_json',value->>'artifact_json',value->>'call_json',
 value->>'data_json',value->>'source_json',value->>'operation_record_id',value->>'resource_revision',value->>'recipient_participant_id',value->>'recipient_epoch',COALESCE(value->>'observed_at',0)
 FROM json_each(?1) ORDER BY key";

/// The exact text of a trigger in its historical migration.
fn historical_trigger(migration: &str, name: &str) -> String {
    let start = migration.find(&format!("CREATE TRIGGER {name} ")).unwrap();
    let terminator = if name == "journal_fact_immutable" {
        " END;"
    } else {
        "\nEND;"
    };
    let end = start + migration[start..].find(terminator).unwrap() + terminator.len();
    migration[start..end].to_owned()
}

fn former_triggers() -> String {
    [
        historical_trigger(
            include_str!("../../migrations/021_membership_audiences.sql"),
            "freeze_journal_epoch",
        ),
        historical_trigger(
            include_str!("../../migrations/026_event_recovery.sql"),
            "journal_observed_time",
        ),
        historical_trigger(
            include_str!("../../migrations/027_event_provenance.sql"),
            "journal_fact_metadata",
        ),
        // Migration 156 forbids all post-insert changes. Restore the original
        // guard as well as its derivation trigger for this historical comparison.
        historical_trigger(
            include_str!("../../migrations/027_event_provenance.sql"),
            "journal_fact_immutable",
        ),
    ]
    .map(|sql| {
        // The former bodies read rooms and members from their tables. The
        // installed owner holds both now; keep every derivation as it was.
        let room = "(SELECT revision FROM conversations WHERE id=NEW.conversation_id)";
        // The Session table is retired: no Session row exists to read.
        let session = |id: &str| format!("(SELECT state_revision FROM sessions WHERE id={id})");
        crate::membership::journal::parent_schema::bind_reads(
            &sql.replace(room, "connect_room_column_v1(NEW.conversation_id,9)")
                .replace(&session("json_extract(NEW.session_json,'$.id')"), "NULL")
                .replace(
                    &session("json_extract(NEW.data_json,'$.source_id')"),
                    "NULL",
                ),
        )
    })
    .join("\n")
}

type Derived = (
    Option<String>,
    Option<u64>,
    Option<u64>,
    Option<String>,
    Option<String>,
    bool,
);

fn derived(c: &Connection, id: &str) -> Derived {
    c.query_row(
        "SELECT recipient_participant_id,recipient_epoch,resource_revision,source_json,data_json,observed_at>0 FROM journal WHERE id=?1",
        [id],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?, r.get(5)?)),
    )
    .unwrap()
}

/// Each row through the append, then the same writer values through a raw
/// INSERT under the former triggers; every change is rolled back.
fn compare(f: &Fixture, setup: &str, row: JournalRow<'_>) -> (Option<Derived>, Option<Derived>) {
    let proof = f
        .store
        .try_acquire_authority(&[
            AuthorityScope::conversation(&f.cid, AuthorityMode::Write).unwrap()
        ])
        .unwrap();
    let c = f.store.connection_with_authority(&proof).unwrap();
    let envelope = serde_json::to_string(std::slice::from_ref(&row)).unwrap();
    c.execute_batch(&format!("SAVEPOINT sp_now; {setup}"))
        .unwrap();
    let now = append(&c, clone(&row)).ok().map(|()| derived(&c, &row.id));
    c.execute_batch("ROLLBACK TO sp_now; RELEASE sp_now")
        .unwrap();
    c.execute_batch(&format!(
        "SAVEPOINT sp_before; DROP TRIGGER journal_append_derived; DROP TRIGGER journal_fact_immutable; {}\n{setup}",
        former_triggers()
    ))
    .unwrap();
    let before = c
        .execute(RAW_SQL, [&envelope])
        .map_err(|error| eprintln!("former triggers refused: {error}"))
        .ok()
        .map(|_| derived(&c, &row.id));
    c.execute_batch("ROLLBACK TO sp_before; RELEASE sp_before")
        .unwrap();
    (now, before)
}

fn clone<'a>(row: &JournalRow<'a>) -> JournalRow<'a> {
    JournalRow {
        id: row.id.clone(),
        session_json: row.session_json.clone(),
        artifact_json: row.artifact_json.clone(),
        call_json: row.call_json.clone(),
        data_json: row.data_json.clone(),
        source_json: row.source_json.clone(),
        ..*row
    }
}

#[test]
fn an_append_derives_what_the_former_triggers_derived() {
    let f = Fixture::new();
    let [alice, bob, carol, dave] =
        [&f.ids[0], &f.ids[1], &f.ids[2], &f.ids[3]].map(|s| s.as_str());
    let cid = f.cid.as_str();
    let carol_participant: String = f
        .store
        .connection()
        .unwrap()
        .query_row(
            "SELECT participant_id FROM participants WHERE conversation_id=?1 AND identity_id=?2",
            [cid, carol],
            |r| r.get(0),
        )
        .unwrap();
    let row = |n: usize, recipient, kind| {
        JournalRow::new(format!("evt_compare_{n}"), recipient, cid, kind)
    };
    let bob_context = format!("INSERT INTO journal_context VALUES(1,'{bob}','op-context');");
    let alice_context = format!("INSERT INTO journal_context VALUES(1,'{alice}','op-context');");
    let receipt = r#"{"source_kind":"message","source_id":"m","receipt":{"message_id":"m","participant_id":"p","membership_epoch":1,"channel":"native","delivery_id":"delivery","provenance":"client_reported"}}"#;
    let cases: Vec<(&str, &str, JournalRow<'_>)> = vec![
        ("conversation fact", "", row(0, bob, "conversation_changed")),
        (
            "operation ledger",
            "",
            JournalRow {
                data_json: Some(r#"{"operation_id":"op-1","state":"accepted"}"#.into()),
                resource_revision: Some(4),
                ..row(1, alice, "operation_updated")
            },
        ),
        (
            "provider observation",
            "",
            row(2, carol, "voice_transcript_x"),
        ),
        (
            "history share without its Session",
            "",
            JournalRow {
                data_json: Some(r#"{"source_kind":"session","source_id":"missing"}"#.into()),
                ..row(3, bob, "session_history_shared")
            },
        ),
        (
            "receipt",
            "",
            JournalRow {
                data_json: Some(receipt.into()),
                ..row(4, bob, "message_receipt")
            },
        ),
        (
            "operation from the mutation context",
            bob_context.as_str(),
            JournalRow {
                data_json: Some(r#"{"source_kind":"conversation"}"#.into()),
                ..row(5, bob, "conversation_changed")
            },
        ),
        (
            "writer-supplied membership, time, revision and provenance",
            "",
            JournalRow {
                data_json: Some(r#"{"state":"x"}"#.into()),
                resource_revision: Some(7),
                source_json: Some(r#"{"kind":"connect-test","correlation_id":"c"}"#.into()),
                recipient_participant_id: Some(&carol_participant),
                // Its current epoch: one it never held, which the former
                // triggers kept, is now refused (see the raw insert test).
                recipient_epoch: Some(1),
                observed_at: Some(1234),
                ..row(6, carol, "connection_ready")
            },
        ),
        (
            "supplied provenance with a revision the fact would change",
            "",
            JournalRow {
                data_json: Some(receipt.into()),
                resource_revision: Some(5),
                source_json: Some(r#"{"kind":"connect-test","correlation_id":"c"}"#.into()),
                ..row(7, bob, "message_receipt")
            },
        ),
        (
            "supplied provenance whose body would gain an operation",
            alice_context.as_str(),
            JournalRow {
                data_json: Some(r#"{"state":"x"}"#.into()),
                resource_revision: Some(1),
                source_json: Some(r#"{"kind":"connect-test","correlation_id":"c"}"#.into()),
                ..row(8, alice, "conversation_changed")
            },
        ),
        (
            "a recipient who is not a member",
            "",
            row(9, dave, "conversation_changed"),
        ),
    ];
    let mut accepted = 0;
    for (name, setup, case) in cases {
        let (now, before) = compare(&f, setup, case);
        assert_eq!(now, before, "{name}");
        if let Some(now) = &now {
            accepted += 1;
            assert!(now.5, "{name}: observed time");
        }
        println!("{name}: {now:?}");
    }
    // Refusals are compared too; most cases must be accepted to mean anything.
    assert_eq!(accepted, 7);
    // The membership of a member is frozen; a non-member keeps none.
    let (now, _) = compare(&f, "", row(10, bob, "conversation_changed"));
    let now = now.unwrap();
    assert!(now.0.is_some() && now.1 == Some(1));
}

#[test]
fn a_raw_insert_without_the_derived_values_is_refused() {
    let f = Fixture::new();
    let bob = f.ids[1].as_str();
    let proof = f
        .store
        .try_acquire_authority(&[
            AuthorityScope::conversation(&f.cid, AuthorityMode::Write).unwrap()
        ])
        .unwrap();
    let c = f.store.connection_with_authority(&proof).unwrap();
    let (participant, epoch): (String, u64) = c
        .query_row(
            "SELECT participant_id,membership_epoch FROM participants WHERE conversation_id=?1 AND identity_id=?2",
            [&f.cid, bob],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    let source = r#"{"kind":"connect-journal","correlation_id":"c"}"#;
    let insert = |id: &str,
                  revision: Option<u64>,
                  source: Option<&str>,
                  observed: i64,
                  member: Option<(&str, u64)>| {
        c.execute(
            "INSERT INTO journal(id,recipient,conversation_id,kind,resource_revision,source_json,observed_at,recipient_participant_id,recipient_epoch)
             VALUES(?1,?2,?3,'conversation_changed',?4,?5,?6,?7,?8)",
            rusqlite::params![id, bob, f.cid, revision, source, observed, member.map(|m| m.0), member.map(|m| m.1)],
        )
    };
    let member = Some((participant.as_str(), epoch));
    let refused = |result: rusqlite::Result<usize>| {
        let error = result.unwrap_err().to_string();
        // Either insert check may run first; both refuse a wrong binding.
        assert!(
            error.contains("journal append requires")
                || error.contains("participant parent mismatch"),
            "{error}"
        );
    };
    as_append(|| {
        refused(c.execute(
            "INSERT INTO journal(id,recipient,conversation_id,kind) VALUES('raw-bare',?1,?2,'conversation_changed')",
            [bob, &f.cid],
        ));
        refused(insert("raw-no-time", Some(1), Some(source), 0, member));
        refused(insert("raw-no-revision", None, Some(source), 1, member));
        refused(insert("raw-no-provenance", Some(1), None, 1, member));
        refused(insert(
            "raw-bad-provenance",
            Some(1),
            Some(r#"{"kind":1,"correlation_id":"c"}"#),
            1,
            member,
        ));
        refused(insert("raw-no-epoch", Some(1), Some(source), 1, None));
        // Who may read a row is decided by its binding: an epoch the recipient
        // never held or another member's participant is refused, as is a binding
        // for a non-member. (An earlier epoch is the historical-fact case.)
        refused(insert(
            "raw-future-epoch",
            Some(1),
            Some(source),
            1,
            Some((&participant, epoch + 1)),
        ));
        let carol: String = c
            .query_row(
                "SELECT participant_id FROM participants WHERE conversation_id=?1 AND identity_id=?2",
                [&f.cid, &f.ids[2]],
                |r| r.get(0),
            )
            .unwrap();
        refused(insert(
            "raw-other-participant",
            Some(1),
            Some(source),
            1,
            Some((&carol, epoch)),
        ));
        refused(c.execute(
            "INSERT INTO journal(id,recipient,conversation_id,kind,resource_revision,source_json,observed_at,recipient_participant_id,recipient_epoch)
             VALUES('raw-non-member',?1,?2,'conversation_changed',1,?3,1,?4,1)",
            rusqlite::params![f.ids[3], f.cid, source, participant],
        ));
        // A revision the old trigger read from a row must be that row's.
        let receipt = r#"{"receipt":{"message_id":"m","participant_id":"p","membership_epoch":1,"channel":"native","delivery_id":"d","provenance":"client_reported"}}"#;
        let with_revision = |id: &str, revision: u64| {
            c.execute(
                "INSERT INTO journal(id,recipient,conversation_id,kind,resource_revision,source_json,observed_at,recipient_participant_id,recipient_epoch,data_json)
                 VALUES(?1,?2,?3,'message_receipt',?4,?5,1,?6,?7,?8)",
                rusqlite::params![id, bob, f.cid, revision, source, participant, epoch, receipt],
            )
        };
        refused(with_revision("raw-wrong-revision", 5));
        assert_eq!(with_revision("raw-receipt-revision", 0).unwrap(), 1);
        // The mutation context names an operation the body does not carry.
        c.execute_batch(&format!(
            "SAVEPOINT ctx; INSERT INTO journal_context VALUES(1,'{bob}','op');"
        ))
        .unwrap();
        let result = c.execute(
            "INSERT INTO journal(id,recipient,conversation_id,kind,resource_revision,source_json,observed_at,recipient_participant_id,recipient_epoch,data_json)
             VALUES('raw-no-operation',?1,?2,'conversation_changed',1,?3,1,?4,?5,'{}')",
            rusqlite::params![bob, f.cid, source, participant, epoch],
        );
        c.execute_batch("ROLLBACK TO ctx; RELEASE ctx").unwrap();
        refused(result);
    });
    // Each refusal above is the check's own: inside the append marker a
    // complete row is accepted, and the same row outside it is refused.
    as_append(|| {
        assert_eq!(
            insert("raw-complete", Some(1), Some(source), 1, member).unwrap(),
            1
        )
    });
    refused(insert(
        "raw-outside-append",
        Some(1),
        Some(source),
        1,
        member,
    ));
    // So no INSERT outside the append can name its own sequence.
    refused(c.execute(
        "INSERT INTO journal(sequence,id,recipient,conversation_id,kind,resource_revision,source_json,observed_at,recipient_participant_id,recipient_epoch)
         VALUES(1,'raw-sequence',?1,?2,'conversation_changed',1,?3,1,?4,?5)",
        rusqlite::params![bob, f.cid, source, participant, epoch],
    ));
}

thread_local! {
    static TRACED: std::cell::RefCell<Vec<String>> = const { std::cell::RefCell::new(Vec::new()) };
}
fn traced(sql: &str) {
    TRACED.with(|t| t.borrow_mut().push(sql.chars().take(100).collect()));
}

/// The former AFTER INSERT derivations ran three UPDATE journal statements,
/// each re-running every journal UPDATE trigger: 39 traced entries, of which
/// 21 statements, for one append (measured on b8b3cd4). Now the INSERT alone:
/// the remaining trigger entries are WHEN clauses that run no statement.
#[test]
fn one_append_runs_one_statement() {
    let f = Fixture::new();
    let proof = f
        .store
        .try_acquire_authority(&[
            AuthorityScope::conversation(&f.cid, AuthorityMode::Write).unwrap()
        ])
        .unwrap();
    for kind in ["conversation_changed", "operation_updated", "voice_x"] {
        // One command, one Store unit: the unit's release publishes its
        // journal order, so the next append reads no table to recover it.
        let mut c = f.store.connection_with_authority(&proof).unwrap();
        TRACED.with(|t| t.borrow_mut().clear());
        // Every command appends inside its own transaction. Open it here so
        // the trace holds the append alone, not the fallback transaction.
        c.execute_batch("BEGIN IMMEDIATE").unwrap();
        // SQLite has one trace observer: the Store's profile hook is replaced
        // for this one statement and installed again after it.
        c.trace(Some(traced));
        let result = crate::conversations::insert_event(&c, &f.ids[1], &f.cid, kind, None);
        c.trace(None);
        #[cfg(feature = "test-support")]
        crate::native_handoff_pilot_for_test::watch(&mut c);
        result.unwrap();
        c.execute_batch("COMMIT").unwrap();
        let lines = TRACED.with(|t| t.borrow().clone());
        let statements = lines
            .iter()
            // The resident budget's own callback reads no table.
            .filter(|l| {
                !l.starts_with("-- TRIGGER") && !l.starts_with("-- SELECT connect_occupancy_v1(")
            })
            .count();
        println!(
            "{kind}: {statements} statements, {} traced entries",
            lines.len()
        );
        for line in &lines {
            println!("   {line}");
        }
        assert_eq!(statements, 1, "{kind}: {statements} statements");
        assert!(
            !lines.iter().any(|l| l.contains("UPDATE journal")),
            "{kind}: an append updates its own row"
        );
    }
}

/// AUTOINCREMENT orders appends: each row, in a batch too, takes a sequence
/// above every earlier one, including rows since removed; nothing else can
/// insert (see the raw insert test), so no sequence is ever named.
#[test]
fn appends_take_sequences_above_every_earlier_one() {
    let f = Fixture::new();
    let proof = f
        .store
        .try_acquire_authority(&[
            AuthorityScope::conversation(&f.cid, AuthorityMode::Write).unwrap()
        ])
        .unwrap();
    let c = f.store.connection_with_authority(&proof).unwrap();
    let table: String = c
        .query_row(
            "SELECT sql FROM sqlite_schema WHERE name='journal'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert!(table.contains("AUTOINCREMENT"), "{table}");
    let last = |c: &Connection| -> i64 {
        c.query_row("SELECT COALESCE(MAX(sequence),0) FROM journal", [], |r| {
            r.get(0)
        })
        .unwrap()
    };
    let before = last(&c);
    let rows: Vec<_> = (0..300)
        .map(|n| {
            JournalRow::new(
                format!("evt_order_{n}"),
                &f.ids[1],
                &f.cid,
                "conversation_changed",
            )
        })
        .collect();
    append_all(&c, &rows).unwrap();
    let sequences: Vec<i64> = c
        .prepare("SELECT sequence FROM journal WHERE id LIKE 'evt_order_%' ORDER BY CAST(substr(id,11) AS INTEGER)")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    assert_eq!(sequences.len(), 300);
    assert!(sequences[0] > before);
    assert!(
        sequences.windows(2).all(|w| w[1] > w[0]),
        "append order kept"
    );
    // A removed tail is never reused: AUTOINCREMENT keeps its high-water mark.
    let high = last(&c);
    c.execute_batch(
        "SAVEPOINT tail; DROP TRIGGER connect_writer_journal_delete; DROP TRIGGER journal_retention_gap;",
    )
    .unwrap();
    c.execute("DELETE FROM journal WHERE sequence=?1", [high])
        .unwrap();
    append(
        &c,
        JournalRow::new("evt_order_after", &f.ids[1], &f.cid, "conversation_changed"),
    )
    .unwrap();
    assert!(last(&c) > high);
    c.execute_batch("ROLLBACK TO tail; RELEASE tail").unwrap();
}
