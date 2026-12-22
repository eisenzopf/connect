//! Observe installed operations with the original actor. Independent checks
//! of durable evidence read the journal by issued mutation and record IDs.
use super::*;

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
    RemoteEnded,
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
            assert_eq!(data["progress"]["record"], record);
            assert_eq!(data["progress"]["command"], "session.consult");
            assert_eq!(data["progress"]["operation"], "prepare-private-native");
            data["change"].take()
        })
        .collect();
    assert!(changes[0]["prepare"]["plan"]["attempt"].is_string());
    assert_eq!(changes[1], "begin");
    match expected {
        Observation::Started => assert_eq!(changes.len(), 2, "application was not withheld"),
        Observation::RemoteEnded | Observation::Decoded => {
            assert_eq!(
                changes.len(),
                4,
                "expected one original preparation, submission, application and outcome"
            );
            assert!(changes[2]["applied"].is_string());
            if matches!(expected, Observation::RemoteEnded) {
                assert_eq!(changes[3], json!({"failure":"remote-ended"}));
            } else {
                assert_eq!(changes[3], "decoded");
            }
        }
    }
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
