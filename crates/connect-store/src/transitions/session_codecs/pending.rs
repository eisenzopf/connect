//! Recovery check for the remaining native command tables. Neither a
//! hint nor an empty read can authorize a media action.
use super::*;

// Use the existing open-attempt and target-state indexes. No join over
// historical operations is needed while the server is idle.
const PENDING: &str = "SELECT
    EXISTS(SELECT 1 FROM native_stream_operations WHERE closed=0)
    OR EXISTS(SELECT 1 FROM session_codec_targets WHERE state IN ('queued','preparing','unknown'))";

// At startup even a batch whose last target settled may still need its
// original operation observed. Any prior batch justifies one full pass.
const STARTUP: &str = "SELECT
    EXISTS(SELECT 1 FROM native_stream_operations WHERE closed=0)
    OR EXISTS(SELECT 1 FROM session_codec_batches)";

// Only open attempts and queued targets have a clock. Unknown waits
// for evidence, and a started attempt may lose its lease before expiry.
// Use the two partial/state indexes even with a long completed history.
const DEADLINE: &str = "SELECT min(deadline) FROM (
    SELECT min(CASE
        WHEN n.effect_started=0 THEN o.expires_at
        WHEN n.attempt_runtime IS NOT ?1 OR o.lease_expires_at IS NULL THEN 0
        ELSE min(o.lease_expires_at,coalesce(o.expires_at,o.lease_expires_at))
    END) AS deadline
    FROM native_stream_operations n CROSS JOIN operations o ON o.record_id=n.operation_record_id
    WHERE n.closed=0 AND o.state NOT IN ('completed','cancelled','failed','unknown')
    UNION ALL
    SELECT min(b.expires_at)
    FROM session_codec_targets t
    CROSS JOIN session_codec_batches b ON b.operation_record_id=t.batch_record_id
    CROSS JOIN operations o ON o.record_id=b.operation_record_id
    WHERE t.state='queued' AND o.state IN ('accepted','preparing')
)";

impl Store {
    /// Absolute UTC second of the earliest outstanding native recovery.
    /// None means a commit or an owned job must make progress first.
    pub fn next_native_recovery_deadline(&self) -> Result<Option<i64>> {
        let owner = self.require_runtime_owner()?;
        let deadline = self
            .connection()?
            .query_row(DEADLINE, [self.runtime_epoch()], |row| row.get(0))
            .map_err(|_| Error::storage())?;
        if !owner.current() {
            return Err(Error::forbidden());
        }
        Ok(deadline)
    }

    pub(crate) fn initial_native_media_work(&self) -> Result<bool> {
        self.try_connection()?
            .query_row(STARTUP, [], |row| row.get(0))
            .map_err(|_| Error::storage())
    }

    /// Confirm whether a scan must keep the recovery clock running.
    /// An open but uncertain original may still require another pass.
    pub fn native_media_work_pending(&self) -> Result<bool> {
        let owner = self.require_runtime_owner()?;
        let connection = self.try_connection()?;
        let waiting = connection
            .query_row(PENDING, [], |row| row.get(0))
            .map_err(|_| Error::storage())?;
        if !owner.current() {
            return Err(Error::forbidden());
        }
        Ok(waiting)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rusqlite::StatementStatus;

    #[test]
    fn no_work_uses_both_existing_indexes_and_no_history_steps() {
        let c = Connection::open_in_memory().unwrap();
        c.execute_batch("CREATE TABLE native_stream_operations(parent_record_id,closed);
            CREATE UNIQUE INDEX native_stream_single_open ON native_stream_operations(parent_record_id) WHERE closed=0;
            CREATE TABLE session_codec_batches(id);
            CREATE TABLE session_codec_targets(state,batch_record_id);
            CREATE INDEX session_codec_pending ON session_codec_targets(state,batch_record_id);
            WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<10000)
            INSERT INTO native_stream_operations SELECT i,1 FROM n;
            INSERT INTO session_codec_targets SELECT 'updated',parent_record_id FROM native_stream_operations;").unwrap();
        let bounded = |sql| {
            let mut q = c.prepare(sql).unwrap();
            let found: bool = q.query_row([], |row| row.get(0)).unwrap();
            assert_eq!(q.get_status(StatementStatus::FullscanStep), 0);
            let steps = q.get_status(StatementStatus::VmStep);
            assert!(steps < 100, "{steps} steps");
            found
        };
        let read = || bounded(PENDING);
        assert!(!bounded(STARTUP));
        assert!(!read());
        c.execute("INSERT INTO native_stream_operations VALUES(10001,0)", [])
            .unwrap();
        assert!(read());
        assert!(bounded(STARTUP));
        c.execute(
            "UPDATE native_stream_operations SET closed=1 WHERE closed=0",
            [],
        )
        .unwrap();
        for state in ["queued", "preparing", "unknown"] {
            c.execute(
                "INSERT INTO session_codec_targets VALUES(?1,10001)",
                [state],
            )
            .unwrap();
            assert!(read());
            c.execute("DELETE FROM session_codec_targets WHERE state=?1", [state])
                .unwrap();
        }
        assert!(!read());
        assert!(!bounded(STARTUP));
        c.execute("INSERT INTO session_codec_batches SELECT parent_record_id FROM native_stream_operations", []).unwrap();
        assert!(bounded(STARTUP));
        assert!(!read());
    }
}

#[cfg(test)]
mod deadlines;
