//! Observe installed operations with the original actor. Independent checks
//! of durable evidence read the journal by issued mutation and record IDs.
use super::*;
use std::collections::BTreeSet;

fn journal(f: &Fixture) -> rusqlite::Connection {
    rusqlite::Connection::open_with_flags(
        &f.config.database,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap()
}

pub(super) fn reservations(f: &Fixture, operation: &str) -> i64 {
    journal(f)
        .query_row(
            "SELECT count(*) FROM durable_journal_facts WHERE mutation_id=?1",
            [operation],
            |r| r.get(0),
        )
        .unwrap()
}

pub(super) fn no_private_offer(f: &Fixture) {
    assert_eq!(reservations(f, "private-consultant-offer"), 0);
    // SUBJECT_NATIVE_COMMAND admits the physical connection separately
    // from registration of the trusted invitation.
    let count: i64 = journal(f).query_row(
        "SELECT count(*) FROM durable_journal_facts WHERE subject_kind=41
         AND json_extract(CAST(body AS TEXT),'$.data.change.admit.admission.connection')='private-consultant'",
        [],
        |r| r.get(0),
    ).unwrap();
    assert_eq!(count, 0);
}

// SUBJECT_PRIVATE_CONSULTATION stores the original attempt and its progress.
// Link registration, provider control and a subsequent return must never
// count as the consultation's own audience switch.
pub(super) enum Observation {
    Started,
    /// The switch, and no first sound. The server may have ended it since.
    Unheard,
    Decoded,
}

pub(super) fn attempt(f: &Fixture, record: &str, expected: Observation) {
    let db = journal(f);
    let mut statement = db
        .prepare(
            "SELECT body FROM durable_journal_facts
         WHERE subject_kind=39 AND json_extract(CAST(body AS TEXT),'$.data.origin.id')=?1
         AND json_type(CAST(body AS TEXT),'$.data.change') IS NOT NULL ORDER BY seq",
        )
        .unwrap();
    let changes: Vec<Value> = statement
        .query_map([record], |r| r.get::<_, Vec<u8>>(0))
        .unwrap()
        .enumerate()
        .map(|(i, row)| {
            let mut envelope: Value = serde_json::from_slice(&row.unwrap()).unwrap();
            let data = &mut envelope["data"];
            assert_eq!(data["version"], i + 1);
            assert_eq!(data["origin"]["restore"], false);
            let progress = data["progress"].take();
            let change = data["change"].take();
            if change == "decoded" || change["ended"].is_object() {
                // Neither changes the operation's own answer.
                assert!(progress.is_null());
            } else {
                assert_eq!(progress["record"], record);
                assert_eq!(progress["command"], "session.consult");
                assert_eq!(progress["operation"], "prepare-private-native");
            }
            change
        })
        .collect();
    assert!(changes[0]["prepare"]["plan"]["attempt"].is_string());
    assert_eq!(changes[1], "begin");
    match expected {
        Observation::Started => assert_eq!(changes.len(), 2, "application was not withheld"),
        Observation::Unheard | Observation::Decoded => {
            assert!(changes[2]["applied"].is_string());
            let mut later = &changes[3..];
            if matches!(expected, Observation::Decoded) {
                assert_eq!(later[0], "decoded");
                later = &later[1..];
            }
            assert!(
                later.len() <= 1 && later.iter().all(|end| end["ended"].is_object()),
                "unexpected private evidence {later:?}"
            );
        }
    }
}

/// A Session's connection offer lists no effects in its status. The journal
/// holds the same proof: one accepted offer, issued to the device exactly
/// once, and one outcome, which succeeded.
pub(super) fn offered_once(f: &Fixture, operation: &str) {
    let db = journal(f);
    let mut statement = db
        .prepare(
            "SELECT f.body FROM durable_journal_facts f
             JOIN durable_journal_facts o ON o.seq=f.original_seq
             WHERE f.subject_kind=13 AND o.mutation_id=?1 ORDER BY f.seq",
        )
        .unwrap();
    let changes: Vec<Value> = statement
        .query_map([operation], |row| row.get::<_, Vec<u8>>(0))
        .unwrap()
        .map(|body| serde_json::from_slice::<Value>(&body.unwrap()).unwrap()["change"].take())
        .collect();
    let count = |path: &str| changes.iter().filter(|c| c.pointer(path).is_some()).count();
    assert_eq!(count("/Device/Accept/seed/connection"), 1);
    assert_eq!(count("/Issue/effect"), 1, "{operation} was attempted again");
    let outcomes: Vec<&Value> = changes
        .iter()
        .filter_map(|change| change.pointer("/Device/Result/state"))
        .collect();
    assert_eq!(outcomes, ["Succeeded"]);
}

/// No handoff of any name was ever recorded, in the journal or before it.
pub(super) fn no_handoff(f: &Fixture) {
    let recorded: i64 = journal(f)
        .query_row(
            "SELECT (SELECT count(*) FROM native_handoffs)
              + (SELECT count(*) FROM durable_journal_facts WHERE subject_kind=17
                 AND json_extract(CAST(body AS TEXT),'$.command')='session.handoff')",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(recorded, 0);
}

/// Everyone to whom the journal addressed an event about this connection.
pub(super) fn connection_recipients(f: &Fixture, connection: &str) -> BTreeSet<String> {
    let db = journal(f);
    let mut statement = db
        .prepare(
            "SELECT f.body FROM durable_journal_facts f
             JOIN durable_journal_facts o ON o.seq=f.original_seq
             WHERE f.subject_kind=13 AND
               json_extract(CAST(o.body AS TEXT),'$.change.Device.Accept.seed.connection')=?1",
        )
        .unwrap();
    let bodies = statement
        .query_map([connection], |row| row.get::<_, Vec<u8>>(0))
        .unwrap();
    let mut recipients = BTreeSet::new();
    for body in bodies {
        let fact: Value = serde_json::from_slice(&body.unwrap()).unwrap();
        let mut pending = vec![&fact];
        while let Some(value) = pending.pop() {
            match value {
                Value::Object(fields) => {
                    if fields.contains_key("event_id") {
                        recipients.insert(fields["recipient"].as_str().unwrap().to_owned());
                    }
                    pending.extend(fields.values());
                }
                Value::Array(values) => pending.extend(values),
                _ => {}
            }
        }
    }
    recipients
}

// SUBJECT_TOPOLOGY_PROGRESS records the original issuer's cancellation
// under the exact return record, even though the first credential is gone.
pub(super) fn cancelled(f: &Fixture, parent: &str, returned: &str) {
    let count: i64 = journal(f)
        .query_row(
            "SELECT count(*) FROM durable_journal_facts WHERE subject_kind=17
         AND json_extract(CAST(body AS TEXT),'$.record')=?1
         AND json_extract(CAST(body AS TEXT),'$.command')='session.consult'
         AND json_extract(CAST(body AS TEXT),'$.state')='cancelled'
         AND json_extract(CAST(body AS TEXT),'$.cancelled_by[0]')=?2",
            [parent, returned],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(count, 1);
}
