//! An open native stream attempt may expire or lose its lease before
//! expiry. Unknown outcomes wait for evidence, with no retry clock.
use crate::Store;
use connect_protocol::{Error, Result};
#[cfg(test)]
use rusqlite::Connection;

const PENDING: &str = "SELECT EXISTS(SELECT 1 FROM native_stream_operations WHERE closed=0)";
const DEADLINE: &str = "SELECT min(CASE
        WHEN n.effect_started=0 THEN o.expires_at
        WHEN n.attempt_runtime IS NOT ?1 OR o.lease_expires_at IS NULL THEN 0
        ELSE min(o.lease_expires_at,coalesce(o.expires_at,o.lease_expires_at))
    END) AS deadline
    FROM native_stream_operations n CROSS JOIN operations o ON o.record_id=n.operation_record_id
    WHERE n.closed=0 AND o.state NOT IN ('completed','cancelled','failed','unknown')";

impl Store {
    /// Absolute UTC second of the earliest outstanding native recovery.
    /// None means a commit or an owned job must make progress first.
    pub fn next_native_recovery_deadline(&self) -> Result<Option<i64>> {
        let owner = self.require_runtime_owner()?;
        let c = self.connection()?;
        let resident =
            crate::transitions::native_command::stream_deadline(&c, self.runtime_epoch())?;
        let deadline: Option<i64> = c
            .query_row(DEADLINE, [self.runtime_epoch()], |row| row.get(0))
            .map_err(|_| Error::storage())?;
        if !owner.current() {
            return Err(Error::forbidden());
        }
        Ok(deadline.into_iter().chain(resident).min())
    }

    pub(crate) fn initial_native_media_work(&self) -> Result<bool> {
        let c = self.try_connection()?;
        if crate::transitions::native_command::stream_deadline(&c, self.runtime_epoch())?.is_some()
        {
            return Ok(true);
        }
        c.query_row(PENDING, [], |row| row.get(0))
            .map_err(|_| Error::storage())
    }

    /// Confirm whether a scan must keep the recovery clock running.
    /// An open but uncertain original may still require another pass.
    pub fn native_media_work_pending(&self) -> Result<bool> {
        let owner = self.require_runtime_owner()?;
        let connection = self.try_connection()?;
        let waiting: bool = connection
            .query_row(PENDING, [], |row| row.get(0))
            .map_err(|_| Error::storage())?;
        if !owner.current() {
            return Err(Error::forbidden());
        }
        Ok(waiting
            || crate::transitions::native_command::stream_deadline(
                &connection,
                self.runtime_epoch(),
            )?
            .is_some())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    const STARTUP: &str = PENDING;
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
