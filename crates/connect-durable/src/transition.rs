//! Temporary boundary 6. The service registers the existing Store journal
//! once when opening this file. Jobs can append typed events and look up
//! the recovery address, but they never receive a SQL connection.
use crate::{Error, Result, Tx};
use rusqlite::Connection;
use std::{any::Any, sync::Arc};

struct Appender<Entry> {
    write: fn(&Connection, &[Entry]) -> Result<usize>,
    bytes: fn(&Entry) -> usize,
}

/// The journal's concrete entry type belongs to its existing writer. The
/// durable crate need not depend on that writer or copy its entry format.
#[derive(Clone)]
pub struct TransitionJournal {
    pub(crate) register: fn(&Connection) -> bool,
    conversation: fn(&Connection, i64) -> Result<Option<String>>,
    append: Arc<dyn Any + Send + Sync>,
    pub(crate) capacity: Option<Arc<dyn crate::TransitionCapacity>>,
    pub(crate) ending: Option<Arc<dyn Any + Send + Sync>>,
}

impl std::fmt::Debug for TransitionJournal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("TransitionJournal")
    }
}

impl TransitionJournal {
    pub fn new<Entry: 'static>(
        register: fn(&Connection) -> bool,
        conversation: fn(&Connection, i64) -> Result<Option<String>>,
        write: fn(&Connection, &[Entry]) -> Result<usize>,
        bytes: fn(&Entry) -> usize,
    ) -> Self {
        Self {
            register,
            conversation,
            append: Arc::new(Appender { write, bytes }),
            capacity: None,
            ending: None,
        }
    }
}

impl Tx<'_> {
    /// Append in this job's savepoint. A repeated ID here signals another
    /// entry already owns this identity. Replay must return the committed
    /// operation instead of issuing a second finish.
    pub fn append_transition_journal<Entry: 'static>(&mut self, entries: &[Entry]) -> Result<()> {
        if entries.is_empty() {
            return Ok(());
        }
        let Some(append) = self
            .transition
            .and_then(|journal| journal.append.downcast_ref::<Appender<Entry>>())
        else {
            return self.poison(Error::Invalid(
                "journal writer not registered for this entry",
            ));
        };
        if let Some(budget) = self.transition.and_then(|journal| journal.capacity.as_ref()) {
            if let Err(error) = budget.append(self.sql, entries.len(), &self.finished) {
                return self.poison(error);
            }
        }
        match (append.write)(self.sql, entries) {
            Ok(count) if count == entries.len() => {
                // Count variable bodies too. A single large outcome can spend
                // the group budget even when there is only one journal row.
                self.bytes = entries
                    .iter()
                    .map(append.bytes)
                    .fold(self.bytes, usize::saturating_add);
                Ok(())
            }
            Ok(_) => self.poison(Error::Conflict("journal ID already in use")),
            Err(err) => self.poison(err),
        }
    }

    /// Resolve a recovery address inside the same transaction as its close.
    pub fn transition_conversation(&self, key: i64) -> Result<Option<String>> {
        let journal = self
            .transition
            .ok_or(Error::Invalid("missing journal writer"))?;
        (journal.conversation)(self.sql, key)
    }
}
