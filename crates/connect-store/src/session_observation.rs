//! Committed record notices are consumed after a Store commit signal.
//! Session lifecycle and grace handling use the resident owner directly.
use crate::*;
use std::sync::MutexGuard;

pub(crate) struct Readers {
    lifecycle: Mutex<Connection>,
}
impl Readers {
    pub(crate) fn open(database: &Database) -> Result<Self> {
        let timeout = Duration::from_millis(50);
        Ok(Self {
            lifecycle: Mutex::new(database.reader(timeout)?),
        })
    }
    pub(crate) fn lifecycle(&self) -> Result<MutexGuard<'_, Connection>> {
        Self::take(&self.lifecycle)
    }
    fn take(connection: &Mutex<Connection>) -> Result<MutexGuard<'_, Connection>> {
        connection.try_lock().map_err(|_| {
            Error::new(
                "authority-busy",
                "Session metadata reader is already in use",
            )
        })
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    #[test]
    fn session_readers_are_read_only_independent_and_refresh_committed_snapshots() {
        let private = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../.local/gate-6/session-metadata-reader-tests");
        std::fs::create_dir_all(&private).unwrap();
        let directory = tempfile::tempdir_in(private).unwrap();
        let store = Store::initialize_owned_for_test(
            &directory.path().join("state.sqlite3"),
            Limits::default(),
        )
        .unwrap();
        let writer = store.connection().unwrap();
        writer.execute_batch("CREATE TABLE fixture_revision(value INTEGER); INSERT INTO fixture_revision VALUES(1)").unwrap();
        let mut lifecycle = store.session_readers.lifecycle().unwrap();
        assert_eq!(
            store.session_readers.lifecycle().unwrap_err().code,
            "authority-busy"
        );
        assert!(lifecycle
            .execute("UPDATE fixture_revision SET value=100", [])
            .is_err());
        let transaction = lifecycle.transaction().unwrap();
        let value = |c: &Connection| {
            c.query_row("SELECT value FROM fixture_revision", [], |r| {
                r.get::<_, i64>(0)
            })
            .unwrap()
        };
        assert_eq!(value(&transaction), 1);
        writer
            .execute("UPDATE fixture_revision SET value=2", [])
            .unwrap();
        assert_eq!(
            value(&transaction),
            1,
            "one page keeps its committed snapshot"
        );
        assert_eq!(
            value(&store.snapshot_reader.take(None).unwrap()),
            2,
            "the control reader owns an independent fresh snapshot"
        );
        drop(transaction);
        assert_eq!(
            value(&lifecycle),
            2,
            "later pages cannot reuse the old snapshot"
        );
        writer.execute_batch("CREATE TABLE fixture_new_schema(value INTEGER); INSERT INTO fixture_new_schema VALUES(3)").unwrap();
        assert_eq!(
            lifecycle
                .query_row("SELECT value FROM fixture_new_schema", [], |r| r
                    .get::<_, i64>(0))
                .unwrap(),
            3
        );
    }
}
