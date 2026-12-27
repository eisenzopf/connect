//! The append checks each row in the statement that inserts it. Every clause
//! here has a row that only it refuses: with that one clause taken out, the
//! same statement accepts the same row.
use super::*;

const CHECKED: &str = checked_rows!();
const COLUMNS: &str = row_columns!();

/// A complete row, as both append paths hand it to the checks.
#[derive(Clone, Default)]
struct Row {
    recipient: String,
    room: String,
    kind: &'static str,
    message: Option<&'static str>,
    session: Option<&'static str>,
    artifact: Option<&'static str>,
    call: Option<&'static str>,
    operation: Option<&'static str>,
    participant: Option<String>,
    epoch: Option<u64>,
    observed: i64,
    revision: Option<u64>,
    source: Option<&'static str>,
    data: Option<&'static str>,
}

fn insert(c: &Connection, checks: &str, row: &Row) -> rusqlite::Result<usize> {
    let (destination, _) = APPEND_SQL.split_once('\n').unwrap();
    let sql = format!(
        "{destination} WITH {COLUMNS} AS MATERIALIZED (VALUES(0,'checked',?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14)){checks}"
    );
    c.execute_batch("SAVEPOINT checked").unwrap();
    let result = insert_as_append(
        c,
        &sql,
        rusqlite::params![
            row.recipient,
            row.room,
            row.kind,
            row.message,
            row.session,
            row.artifact,
            row.call,
            row.operation,
            row.participant,
            row.epoch,
            row.observed,
            row.revision,
            row.source,
            row.data
        ],
    );
    c.execute_batch("ROLLBACK TO checked; RELEASE checked")
        .unwrap();
    result
}

/// The text from `start` to the end of `end`, which each occur in order.
fn clause(start: &str, end: &str) -> String {
    let at = CHECKED.find(start).unwrap_or_else(|| panic!("{start}"));
    let length = CHECKED[at..].find(end).unwrap_or_else(|| panic!("{end}")) + end.len();
    CHECKED[at..at + length].to_owned()
}

#[test]
fn each_clause_alone_refuses_a_row_that_the_others_accept() {
    let f = Fixture::new();
    let proof = f
        .store
        .try_acquire_authority(&[
            AuthorityScope::conversation(&f.cid, AuthorityMode::Write).unwrap()
        ])
        .unwrap();
    let c = f.store.connection_with_authority(&proof).unwrap();
    // The parents of these rows are named, not stored.
    c.execute_batch("PRAGMA foreign_keys=OFF").unwrap();
    let member = |id: &str| crate::audience::member(&c, id, &f.cid, true).unwrap();
    let (bob, carol) = (member(&f.ids[1]), member(&f.ids[2]));
    let good = Row {
        recipient: f.ids[1].clone(),
        room: f.cid.clone(),
        kind: "conversation_changed",
        participant: Some(bob.participant_id.clone()),
        epoch: Some(bob.membership_epoch),
        observed: 1,
        revision: Some(1),
        source: Some(r#"{"kind":"connect-journal","correlation_id":"c"}"#),
        ..Row::default()
    };
    assert_eq!(insert(&c, CHECKED, &good).unwrap(), 1);

    let refuse = |name: &str, removed: &str, column: &str, change: &dyn Fn(&mut Row)| {
        let mut row = good.clone();
        change(&mut row);
        let refused = insert(&c, CHECKED, &row).expect_err(name).to_string();
        assert_eq!(
            refused,
            format!("NOT NULL constraint failed: journal.{column}"),
            "{name}"
        );
        assert_eq!(CHECKED.matches(removed).count(), 1, "{name}: {removed}");
        let without = CHECKED.replacen(removed, "1", 1);
        assert_eq!(insert(&c, &without, &row).unwrap(), 1, "{name}: not alone");
    };

    // Parents: the identity, the room, and the exact participant and epoch.
    let identity = clause("COALESCE(connect_journal_identity_v1", "recipient))");
    refuse("no such identity", &identity, "recipient", &|r| {
        r.recipient = "idn_missing".into();
        (r.participant, r.epoch) = (None, None);
    });
    let room = clause("COALESCE(connect_room_column_v1", "IS NOT NULL");
    refuse("no such room", &room, "conversation_id", &|r| {
        r.room = "cnv_missing".into();
        (r.participant, r.epoch) = (None, None);
    });
    let binding = clause(
        "COALESCE(connect_participant_binding_v161",
        "membership_epoch))",
    );
    refuse("future epoch", &binding, "recipient", &|r| {
        r.epoch = Some(bob.membership_epoch + 1);
    });
    // The column's own CHECK would refuse epoch zero as well.
    let mut zero = good.clone();
    zero.epoch = Some(0);
    let refused = insert(&c, CHECKED, &zero).unwrap_err().to_string();
    assert_eq!(refused, "NOT NULL constraint failed: journal.recipient");
    refuse("another member", &binding, "recipient", &|r| {
        r.participant = Some(carol.participant_id.clone());
    });
    refuse("a non-member", &binding, "recipient", &|r| {
        r.recipient = f.ids[3].clone();
    });
    refuse(
        "no epoch",
        "recipient_epoch IS NOT NULL",
        "recipient",
        &|r| {
            r.epoch = None;
        },
    );
    refuse(
        "an epoch without its participant",
        "(recipient_epoch IS NULL OR recipient_participant_id IS NOT NULL)",
        "recipient",
        // Dave has no appearance, so no other clause applies.
        &|r| {
            r.recipient = f.ids[3].clone();
            r.participant = None;
        },
    );

    // The recorded facts of the row.
    refuse("no time", "observed_at<>0", "kind", &|r| r.observed = 0);
    refuse(
        "no source kind",
        "json_type(source_json,'$.kind') IS 'text'",
        "kind",
        &|r| {
            r.source = Some(r#"{"kind":1,"correlation_id":"c"}"#);
        },
    );
    refuse(
        "no correlation",
        "json_type(source_json,'$.correlation_id') IS 'text'",
        "kind",
        &|r| r.source = Some(r#"{"kind":"connect-journal"}"#),
    );
    let member = clause("(recipient_participant_id IS NOT NULL\n", "p.active=1))");
    refuse("a member left unaddressed", &member, "kind", &|r| {
        (r.participant, r.epoch) = (None, None);
    });
    // A resource without a revision of its own keeps what the writer states,
    // so only the first clause can miss it.
    refuse(
        "no revision",
        "resource_revision IS NOT NULL",
        "kind",
        &|r| {
            r.revision = None;
        },
    );
    let revision = clause("resource_revision IS CASE", "ELSE resource_revision END");
    let receipt = r#"{"receipt":{"message_id":"m","participant_id":"p","membership_epoch":1,"channel":"native","delivery_id":"d"}}"#;
    refuse("receipt revision", &revision, "kind", &|r| {
        r.data = Some(receipt)
    });
    refuse("Session revision", &revision, "kind", &|r| {
        r.session = Some(r#"{"id":"s","revision":2}"#);
    });
    refuse("artifact revision", &revision, "kind", &|r| {
        r.artifact = Some(r#"{"id":"a"}"#)
    });
    refuse("call revision", &revision, "kind", &|r| {
        r.call = Some(r#"{"id":"v"}"#)
    });
    refuse("message revision", &revision, "kind", &|r| {
        (r.message, r.revision) = (Some("m"), Some(2));
    });
    refuse("connection revision", &revision, "kind", &|r| {
        r.kind = "connection_ready";
        r.source = Some(r#"{"kind":"connect-native-runtime","correlation_id":"c"}"#);
        r.data = Some(r#"{"source_kind":"session","connection":{"revision":2}}"#);
    });
    refuse("Session fact revision", &revision, "kind", &|r| {
        r.data = Some(r#"{"source_kind":"session","session":{"revision":2}}"#);
    });
    for data in [
        r#"{"source_kind":"sip_leg","source_id":"l"}"#,
        r#"{"source_kind":"context_delivery","source_id":"d"}"#,
    ] {
        refuse(data, &revision, "kind", &|r| r.data = Some(data));
    }
    let cause = clause(
        "(json_extract(data_json,'$.operation_id') IS NOT NULL",
        "actor=r.recipient)))",
    );
    c.execute_batch(&format!(
        "SAVEPOINT cause; INSERT INTO journal_context VALUES(1,'{}','op');",
        f.ids[1]
    ))
    .unwrap();
    refuse("omits the acting operation", &cause, "kind", &|_| {});
    let mut named = good.clone();
    named.data = Some(r#"{"operation_id":"op"}"#);
    assert_eq!(insert(&c, CHECKED, &named).unwrap(), 1);
    c.execute_batch("ROLLBACK TO cause; RELEASE cause").unwrap();
    c.execute_batch("SAVEPOINT cause").unwrap();
    // The operations table has its own rules, which this row does not test.
    let rules: Vec<String> = c
        .prepare("SELECT name FROM sqlite_schema WHERE type='trigger' AND tbl_name='operations'")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    for rule in rules {
        c.execute_batch(&format!("DROP TRIGGER {rule}")).unwrap();
    }
    c.execute(
        "INSERT INTO operations(record_id,tenant_id,owner_id,operation_id,digest,command_type,conversation_id,state,created_at,updated_at)
         VALUES('own','tnt_default',?1,'own',?3,'conversation.update',?2,'accepted',1,1)",
        rusqlite::params![f.ids[1], f.cid, "0".repeat(64)],
    )
    .unwrap();
    refuse("omits its own operation", &cause, "kind", &|r| {
        r.operation = Some("own")
    });
    c.execute_batch("ROLLBACK TO cause; RELEASE cause").unwrap();

    // What each revision rule accepts: the resource's own revision.
    let mut own = good.clone();
    (own.data, own.revision) = (Some(receipt), Some(0));
    assert_eq!(insert(&c, CHECKED, &own).unwrap(), 1);
    (own.data, own.revision) = (None, Some(2));
    own.session = Some(r#"{"id":"s","revision":2}"#);
    assert_eq!(insert(&c, CHECKED, &own).unwrap(), 1);
}

/// Neither path keeps the good rows of a batch with one bad row.
#[test]
fn one_bad_row_refuses_the_whole_audience_on_every_path() {
    let f = Fixture::new();
    let proof = f
        .store
        .try_acquire_authority(&[
            AuthorityScope::conversation(&f.cid, AuthorityMode::Write).unwrap()
        ])
        .unwrap();
    let c = f.store.connection_with_authority(&proof).unwrap();
    let bob = crate::audience::member(&c, &f.ids[1], &f.cid, true).unwrap();
    let row = |id: String, epoch: u64, complete: bool| {
        let mut row = JournalRow::new(id, &f.ids[1], &f.cid, "conversation_changed");
        row.recipient_participant_id = Some(&bob.participant_id);
        row.recipient_epoch = Some(epoch);
        if complete {
            row.resource_revision = Some(1);
            row.source_json = Some(r#"{"kind":"probe","correlation_id":"probe"}"#.into());
            row.data_json = Some("{}".into());
        }
        assert_eq!(bound::complete(&row), complete);
        row
    };
    let count = || -> u64 {
        c.query_row("SELECT COUNT(*) FROM journal", [], |r| r.get(0))
            .unwrap()
    };
    let before = count();
    // The last size takes the single-parameter form of the direct path.
    for (complete, rows) in [(false, 3), (true, 3), (true, 2100)] {
        for bad in [0, rows - 1] {
            let batch: Vec<_> = (0..rows)
                .map(|i| {
                    let ahead = u64::from(i == bad);
                    row(
                        format!("{complete}-{rows}-{i}"),
                        bob.membership_epoch + ahead,
                        complete,
                    )
                })
                .collect();
            assert!(append_new(&c, &batch).is_err(), "{complete} {rows} {bad}");
            assert_eq!(count(), before, "{complete} {rows} {bad}");
        }
        c.execute_batch("SAVEPOINT good").unwrap();
        let batch: Vec<_> = (0..rows)
            .map(|i| {
                row(
                    format!("{complete}-{rows}-{i}"),
                    bob.membership_epoch,
                    complete,
                )
            })
            .collect();
        assert_eq!(append_new(&c, &batch).unwrap(), rows);
        let order: Vec<String> = c
            .prepare("SELECT id FROM journal ORDER BY sequence DESC LIMIT ?1")
            .unwrap()
            .query_map([rows], |r| r.get(0))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        assert!(
            order.iter().rev().eq(batch.iter().map(|r| &r.id)),
            "batch order"
        );
        c.execute_batch("ROLLBACK TO good; RELEASE good").unwrap();
    }
}

/// Only this module may write the ordinary journal. The trigger refuses any
/// other statement when it runs; this refuses it before it is merged.
#[test]
fn no_other_source_inserts_into_the_journal() {
    let crates = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("..");
    let mut found = Vec::new();
    for (path, source) in crate::source_scan::production(&crates) {
        let words: Vec<&str> = source.split_whitespace().collect();
        for pair in words.windows(2) {
            let table = pair[1].trim_start_matches("main.");
            let table = table
                .split(|ch: char| !ch.is_ascii_alphanumeric() && ch != '_')
                .next();
            if pair[0].eq_ignore_ascii_case("into") && table == Some("journal") {
                found.push(path.clone());
            }
        }
    }
    let own = |path: &std::path::PathBuf| path.ends_with("connect-store/src/journal_append.rs");
    assert_eq!(found.iter().filter(|p| own(p)).count(), 1, "{found:?}");
    found.retain(|path| !own(path));
    assert!(found.is_empty(), "{found:?}");
}
