//! Work discovery for the server's durable record worker. The signal and
//! the deadline are hints. Only the pending record authorizes processing.
use super::*;

const NEXT: &str = "SELECT
    EXISTS(SELECT 1 FROM session_record_intents WHERE state='pending'),
    EXISTS(SELECT 1 FROM record_retention_jobs INDEXED BY one_pending_record_retention WHERE state='pending'),
    (SELECT retention_due FROM session_records
     WHERE deleted=0 AND retention_due IS NOT NULL
     ORDER BY retention_due,uuid LIMIT 1)";

fn next(c: &Connection, now: i64) -> Result<Option<i64>> {
    c.query_row(NEXT, [], |row| {
        if row.get::<_, bool>(0)? || row.get::<_, bool>(1)? {
            Ok(Some(now))
        } else {
            row.get(2)
        }
    })
    .map_err(|_| Error::storage())
}

const LATER: &str = "SELECT retention_due FROM session_records
     WHERE deleted=0 AND retention_due>?1
     ORDER BY retention_due,uuid LIMIT 1";

fn later(c: &Connection, after: i64) -> Result<Option<i64>> {
    c.query_row(LATER, [after], |row| row.get(0))
        .optional()
        .map_err(|_| Error::storage())
}

impl Store {
    /// The first retention deadline after this second. Unfinished work makes
    /// `next_record_work` answer now, which would hide this deadline.
    pub fn next_record_deadline(&self, after: i64) -> Result<Option<i64>> {
        let c = self.connection()?;
        if objects::installed(&c).is_some() {
            return objects::later(&c, after);
        }
        later(&c, after)
    }

    /// First due Unix second, including unfinished work after reopening.
    /// One indexed lookup outside the Session and media threads.
    pub fn next_record_work(&self) -> Result<Option<i64>> {
        if self.has_terminal_records()? {
            return Ok(Some(crate::now()));
        }
        let c = self.connection()?;
        let at = crate::now();
        if objects::installed(&c).is_some() {
            return objects::next(&c, at);
        }
        next(&c, at)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn production_work_discovery_uses_all_three_partial_indexes() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.sqlite3");
        drop(Store::initialize_owned_for_test(&path, crate::Limits::default()).unwrap());
        let db = Connection::open(path).unwrap();
        let mut plan = db.prepare(&format!("EXPLAIN QUERY PLAN {NEXT}")).unwrap();
        let plan = plan
            .query_map([], |r| r.get::<_, String>(3))
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap()
            .join("\n");
        for name in [
            "pending_record_finalization",
            "one_pending_record_retention",
            "record_retention_due",
        ] {
            assert!(plan.contains(name), "{plan}");
        }
        assert!(!plan.contains("TEMP B-TREE"), "{plan}");
    }

    #[test]
    fn pending_work_survives_reopen_and_precedes_future_deadlines() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("record-work.db");
        let db = Connection::open(&path).unwrap();
        db.execute_batch("
            CREATE TABLE session_record_intents(state,session_id,uuid);
            CREATE TABLE record_retention_jobs(state,uuid);
            CREATE TABLE session_records(deleted,retention_due,uuid);
            CREATE INDEX pending_record_finalization ON session_record_intents(session_id,uuid) WHERE state='pending';
            CREATE UNIQUE INDEX one_pending_record_retention ON record_retention_jobs(uuid) WHERE state='pending';
            CREATE INDEX record_retention_due ON session_records(retention_due,uuid) WHERE deleted=0 AND retention_due IS NOT NULL;
            INSERT INTO session_records VALUES(1,5,'gone'), (0,NULL,'forever');").unwrap();
        assert_eq!(next(&db, 10).unwrap(), None);
        db.execute_batch("INSERT INTO session_records VALUES(0,70,'later'),(0,40,'next');")
            .unwrap();
        assert_eq!(next(&db, 10).unwrap(), Some(40));
        db.execute_batch("INSERT INTO session_record_intents VALUES('pending','s','r');")
            .unwrap();
        drop(db);
        let db = Connection::open(path).unwrap();
        assert_eq!(next(&db, 11).unwrap(), Some(11));
        assert_eq!(later(&db, 11).unwrap(), Some(40));
        assert_eq!(later(&db, 40).unwrap(), Some(70));
        assert_eq!(later(&db, 70).unwrap(), None);
        db.execute_batch(
            "UPDATE session_record_intents SET state='ready';
            INSERT INTO record_retention_jobs VALUES('pending','r');",
        )
        .unwrap();
        assert_eq!(next(&db, 12).unwrap(), Some(12));
        db.execute_batch("UPDATE record_retention_jobs SET state='applied';")
            .unwrap();
        assert_eq!(next(&db, 41).unwrap(), Some(40));
    }
}
