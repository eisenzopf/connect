use super::*;
use std::collections::HashMap;
use std::sync::Mutex;

/// Counted writes, for statement and work budgets in tests.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Writes {
    pub(crate) accepts: u64,
    pub(crate) externals: u64,
    pub(crate) finishes: u64,
    pub(crate) journal_entries: u64,
}

/// In-memory sink for tests. Behaves like the durable store: replays, one
/// finish, Committing before an attempt, and an optional injected failure.
#[derive(Default)]
pub(crate) struct MemorySink {
    inner: Mutex<MemoryInner>,
}

#[derive(Default)]
struct MemoryInner {
    records: HashMap<OperationKey, DurableRecord>,
    journal: Vec<(String, JournalNote)>,
    writes: Writes,
    next: u64,
    fail_next: Option<DurableError>,
}

impl MemorySink {
    /// Unfinished records (tests).
    pub(crate) fn unfinished(&self) -> Result<Vec<DurableRecord>, DurableError> {
        Ok(self
            .lock()
            .records
            .values()
            .filter(|r| !r.state.is_final())
            .cloned()
            .collect())
    }

    pub(crate) fn writes(&self) -> Writes {
        self.lock().writes
    }

    pub(crate) fn record(&self, key: &OperationKey) -> Option<DurableRecord> {
        self.lock().records.get(key).cloned()
    }

    pub(crate) fn journal(&self) -> Vec<(String, JournalNote)> {
        self.lock().journal.clone()
    }

    /// The next write fails with `error` and records nothing.
    pub(crate) fn fail_next(&self, error: DurableError) {
        self.lock().fail_next = Some(error);
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, MemoryInner> {
        self.inner.lock().unwrap_or_else(|p| p.into_inner())
    }
}

impl MemoryInner {
    fn injected(&mut self) -> Result<(), DurableError> {
        match self.fail_next.take() {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    fn open(&mut self, accepted: &AcceptedRef) -> Result<&mut DurableRecord, DurableError> {
        match self.records.get_mut(&accepted.key) {
            Some(record) if record.accepted == *accepted => Ok(record),
            _ => Err(DurableError::NotOpen),
        }
    }
}

impl DurableSink for MemorySink {
    fn stored(&self, key: &OperationKey) -> Result<Option<DurableRecord>, DurableError> {
        Ok(self.record(key))
    }

    fn reserve(&self, record: &AcceptRecord, _: &Reservation) -> Result<Accept, DurableError> {
        let mut inner = self.lock();
        inner.injected()?;
        if let Some(existing) = inner.records.get(&record.key) {
            return Ok(
                if existing.digest == record.digest && existing.authority == record.authority {
                    Accept::Replay(existing.clone())
                } else {
                    Accept::Conflict
                },
            );
        }
        inner.next += 1;
        let accepted = AcceptedRef {
            key: record.key.clone(),
            record_id: format!("mem-{}", inner.next),
            created_at: chrono::Utc::now().timestamp(),
            accepted_revision: 1,
        };
        inner.records.insert(
            record.key.clone(),
            DurableRecord {
                accepted: accepted.clone(),
                conversation_id: Some(record.conversation.clone()),
                session_id: Some(record.session.clone()),
                connection_id: record.connection.clone(),
                expected_revision: record.expected_revision,
                authority: record.authority.clone(),
                created_at: accepted.created_at,
                updated_at: accepted.created_at,
                expires_at: record.expires_at.map(|ms| ms / 1000),
                digest: record.digest.clone(),
                state: DurableState::Accepted,
                outcome: None,
                attempts: Vec::new(),
                effects: Vec::new(),
            },
        );
        inner.writes.accepts += 1;
        Ok(Accept::New(accepted))
    }

    fn begin_external(
        &self,
        accepted: &AcceptedRef,
        attempt: &ExternalAttempt,
    ) -> Result<(), DurableError> {
        let mut inner = self.lock();
        inner.injected()?;
        let record = inner.open(accepted)?;
        if record.state.is_final() {
            return Err(DurableError::NotOpen);
        }
        if let Some(old) = record.attempts.iter().find(|a| a.id == attempt.id) {
            return if old == attempt {
                Ok(())
            } else {
                Err(DurableError::Refused)
            };
        }
        record.state = DurableState::Committing;
        record.attempts.push(attempt.clone());
        inner.writes.externals += 1;
        Ok(())
    }

    fn finish(
        &self,
        accepted: &AcceptedRef,
        outcome: &Finish,
        journal: &[JournalNote],
    ) -> Result<DurableRecord, DurableError> {
        let mut inner = self.lock();
        inner.injected()?;
        let record = inner.open(accepted)?;
        let resolved = outcome.resolved_cancel(!record.attempts.is_empty());
        let outcome = resolved.as_ref().unwrap_or(outcome);
        if record.state.is_final() {
            return if record.outcome.as_ref() == Some(outcome) {
                Ok(record.clone())
            } else {
                Err(DurableError::NotOpen)
            };
        }
        record.state = outcome.state();
        record.outcome = Some(outcome.clone());
        let done = record.clone();
        let id = accepted.record_id.clone();
        inner
            .journal
            .extend(journal.iter().map(|note| (id.clone(), note.clone())));
        inner.writes.finishes += 1;
        inner.writes.journal_entries += journal.len() as u64;
        Ok(done)
    }
}
