//! Read-only assertions on an isolated test installation or its backup. Use
//! the same decoder and installation witness as startup. Never adopt the copy.
use super::*;
use rusqlite::{Connection, OpenFlags};
use std::path::Path;

impl Store {
    pub fn signal_progress_for_test(&self) -> Arc<connect_durable::worker::WriteProgress> {
        witness::writer(self).unwrap().write_progress()
    }

    fn inspect_signal_for_test<T>(
        &self,
        path: &Path,
        operation: &str,
        inspect: impl FnOnce(&Connection, &Receipt) -> T,
    ) -> T {
        let writer = witness::writer(self).unwrap();
        let mut connection = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)
            .expect("open signal snapshot read-only");
        let tx = connection.transaction().unwrap();
        let recovered = Index::recover(&tx, writer.ids(), u64::MAX).expect("valid signal journal");
        let entries = recovered.entries.lock().unwrap();
        let mut matching = entries.iter().filter(|((_, op), _)| op == operation);
        let (_, receipt) = matching.next().expect("expected signal admission");
        assert!(matching.next().is_none(), "ambiguous test operation");
        inspect(&tx, receipt)
    }

    /// The original correlated changes, in order. Index::recover verified the
    /// tags and phase links in this same read transaction before exposing JSON.
    pub fn signal_facts_for_test(&self, path: &Path, operation: &str) -> Vec<Value> {
        self.inspect_signal_for_test(path, operation, |tx, receipt| {
            let mut query = tx
                .prepare(
                    "SELECT body FROM durable_journal_facts
                     WHERE subject_kind=?1 AND original_seq=?2 ORDER BY seq",
                )
                .unwrap();
            let mut rows = query.query((SUBJECT_SIGNAL, receipt.original)).unwrap();
            let mut facts = Vec::new();
            while let Some(row) = rows.next().unwrap() {
                let body: Vec<u8> = row.get(0).unwrap();
                facts.push(serde_json::from_slice(&body[..body.len() - 32]).unwrap());
            }
            facts
        })
    }

    /// What a fresh startup would report, independent of the live owner.
    pub fn replay_signal_for_test(&self, path: &Path, operation: &str) -> OperationRecord {
        self.inspect_signal_for_test(path, operation, |_, receipt| receipt.record().unwrap())
    }
}

impl SignalReservation {
    pub fn deadline_for_test(&self) -> Instant {
        self.deadline
    }
}
