//! What one caller-named command left in the durable journal: the accepted
//! command, each effect issued for it and each result saved for it.
use rusqlite::Connection;

const ACCEPTED: i64 = 2;
const ISSUED: i64 = 4;
const RESULT: i64 = 5;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Attempt {
    pub(super) operation: String,
    pub(super) command: String,
    pub(super) accepted: i64,
    pub(super) issued: Vec<i64>,
    /// (seq, the issue it answers, saved state).
    pub(super) results: Vec<(i64, Option<i64>, String)>,
}

impl Attempt {
    /// Accepted and issued once, with nothing saved for it yet.
    pub(super) fn is_pending_once(&self) -> bool {
        self.issued.len() == 1 && self.results.is_empty()
    }
    /// Accepted once, issued once and answered once by that issue's success.
    pub(super) fn succeeded_once(&self) -> bool {
        self.issued.len() == 1
            && self.results.len() == 1
            && self.results[0].1 == Some(self.issued[0])
            && self.results[0].2 == "Succeeded"
    }
}

/// Every accepted command whose caller-given name matches, in name order.
/// A name accepted twice gives two entries.
pub(super) fn attempts(sql: &Connection, like: &str) -> rusqlite::Result<Vec<Attempt>> {
    let mut roots = sql.prepare(
        "SELECT mutation_id,seq,CAST(body AS TEXT) FROM durable_journal_facts
         WHERE mutation_id LIKE ?1 AND kind=?2 AND seq=original_seq ORDER BY mutation_id,seq",
    )?;
    let mut later = sql.prepare(
        "SELECT seq,kind,attempt_seq,CAST(body AS TEXT) FROM durable_journal_facts
         WHERE original_seq=?1 AND seq<>?1 AND kind IN (?2,?3) ORDER BY seq",
    )?;
    let found = roots
        .query_map(rusqlite::params![like, ACCEPTED], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?, r.get::<_, String>(2)?))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut all = Vec::new();
    for (operation, accepted, body) in found {
        let body: serde_json::Value = serde_json::from_str(&body).expect("accepted fact is JSON");
        let command = body
            .pointer("/change/Device/Accept/seed/command")
            .and_then(|v| v.as_str())
            .expect("accepted fact names its command")
            .to_owned();
        let mut issued = Vec::new();
        let mut results = Vec::new();
        let rows = later
            .query_map(rusqlite::params![accepted, ISSUED, RESULT], |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, i64>(1)?,
                    r.get::<_, Option<i64>>(2)?,
                    r.get::<_, String>(3)?,
                ))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        for (seq, kind, attempt, body) in rows {
            if kind == ISSUED {
                assert_eq!(attempt, Some(seq), "an issue is its own attempt");
                issued.push(seq);
            } else {
                let body: serde_json::Value =
                    serde_json::from_str(&body).expect("result fact is JSON");
                let state = body
                    .pointer("/change/Device/Result/state")
                    .and_then(|v| v.as_str())
                    .expect("result fact names its state")
                    .to_owned();
                results.push((seq, attempt, state));
            }
        }
        all.push(Attempt { operation, command, accepted, issued, results });
    }
    Ok(all)
}

/// How many commands of one kind the journal ever accepted.
pub(super) fn accepted_commands(sql: &Connection, command: &str) -> rusqlite::Result<usize> {
    Ok(attempts(sql, "%")?.iter().filter(|a| a.command == command).count())
}
