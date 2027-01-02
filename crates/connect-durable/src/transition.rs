//! Temporary boundary 6. The service registers the existing Store journal
//! once when opening this file. Jobs can append typed events and look up
//! the recovery address, but they never receive a SQL connection.
use crate::{Error, Result, Tx};
use rusqlite::Connection;
use std::{any::Any, sync::Arc};

type Project<Entry> = fn(&Entry) -> Result<Option<crate::movement_ledger::Projection>>;
type DeviceProject<Entry> = fn(&Entry) -> Result<Option<crate::device_ledger::Projection>>;
struct Appender<Entry> {
    device: Option<DeviceProject<Entry>>,
    project: Option<Project<Entry>>,
    write: fn(&Connection, &[Entry]) -> Result<usize>,
    bytes: fn(&Entry) -> usize,
}

/// The journal's concrete entry type belongs to its existing writer. The
/// durable crate need not depend on that writer or copy its entry format.
#[derive(Clone)]
pub struct TransitionJournal {
    pub(crate) register: Arc<dyn Fn(&Connection) -> bool + Send + Sync>,
    conversation: fn(&Connection, i64) -> Result<Option<String>>,
    append: Arc<dyn Any + Send + Sync>,
    pub(crate) movement: bool,
    pub(crate) device: bool,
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
            register: Arc::new(register),
            conversation,
            append: Arc::new(Appender {
                write,
                bytes,
                project: None,
                device: None,
            }),
            movement: false,
            device: false,
            capacity: None,
            ending: None,
        }
    }

    /// Install the host's connection-local bindings after the journal guard.
    /// Runs once when the ordered writer opens, before any jobs can append.
    pub fn with_writer_setup(
        mut self,
        setup: impl Fn(&Connection) -> bool + Send + Sync + 'static,
    ) -> Self {
        let register = self.register;
        self.register = Arc::new(move |c| register(c) && setup(c));
        self
    }

    /// Register the installed Store's sealed owner projection. A native
    /// replacement then uses only the ordered Session fact writer.
    pub fn with_movement<Entry: 'static>(mut self, project: Project<Entry>) -> Self {
        let previous = self
            .append
            .downcast_ref::<Appender<Entry>>()
            .expect("registered journal type");
        self.append = Arc::new(Appender {
            write: previous.write,
            bytes: previous.bytes,
            project: Some(project),
            device: previous.device,
        });
        self.movement = true;
        self
    }

    pub fn with_device<Entry: 'static>(mut self, project: DeviceProject<Entry>) -> Self {
        let previous = self
            .append
            .downcast_ref::<Appender<Entry>>()
            .expect("registered journal type");
        self.append = Arc::new(Appender {
            write: previous.write,
            bytes: previous.bytes,
            project: previous.project,
            device: Some(project),
        });
        self.device = true;
        self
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
        if let Some(op) = self.charges.ending_connection.take() {
            // No ordinary admission permit is spent on this single owner
            // row. The device fold charges it with every other delivery.
            let result = match (entries, append.device) {
                ([entry], Some(project)) => project(entry)
                    .and_then(|event| event.ok_or(Error::Invalid("missing end acceptance")))
                    .and_then(|event| self.project_end_acceptance(op, event)),
                _ => Err(Error::Invalid("expected one end acceptance")),
            };
            return match result {
                Ok(()) => Ok(()),
                Err(error) => self.poison(error),
            };
        }
        self.charge_append(entries.len())?;
        let mut first = 0;
        if self.movement.finishing() {
            for (i, entry) in entries.iter().enumerate() {
                let mut consume = || -> Result<bool> {
                    if let Some(p) = append
                        .device
                        .map(|project| project(entry))
                        .transpose()?
                        .flatten()
                    {
                        if self.project_device(p)? {
                            return Ok(true);
                        }
                    }
                    if let Some(p) = append
                        .project
                        .map(|project| project(entry))
                        .transpose()?
                        .flatten()
                    {
                        return self.project_move(p);
                    }
                    Ok(false)
                };
                match consume() {
                    Err(e) => return self.poison(e),
                    Ok(false) => continue,
                    Ok(true) => {}
                }
                if first < i {
                    self.append_ordinary(append, &entries[first..i])?;
                }
                first = i + 1;
            }
        }
        if first == entries.len() {
            return Ok(());
        }
        self.append_ordinary(append, &entries[first..])
    }

    fn append_ordinary<Entry>(
        &mut self,
        append: &Appender<Entry>,
        entries: &[Entry],
    ) -> Result<()> {
        #[cfg(feature = "test-support")]
        let _journal_scope = crate::statement_probe::JournalScope::on(self.sql);
        match (append.write)(self.sql, entries) {
            Ok(count) if count == entries.len() => {
                if let Some(high) = self.keys.ordinary_high {
                    let Some(next) = high.checked_add(count as i64) else {
                        return self.poison(Error::Storage);
                    };
                    self.keys.ordinary_high = Some(next);
                }
                // Count variable bodies too. A single large outcome can spend
                // the group budget even when there is only one journal row.
                self.bytes = entries
                    .iter()
                    .map(append.bytes)
                    .fold(self.bytes, usize::saturating_add);
                match self.record_ordinary(count as u64) {
                    Ok(()) => Ok(()),
                    Err(error) => self.poison(error),
                }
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
