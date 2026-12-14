//! One transition journal writer may join the current private SQLite
//! memory database. Only the generated name crosses the crate boundary.
//! The marker path is never a database, journal, or installation key file.
use crate::{database::Database, Store};
use connect_protocol::{Error, Result};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};

/// The handoff point is sampled before any Session worker is admitted.
/// A prior installation can have history but cannot retain physical custody.
pub(crate) struct SessionWriter {
    pub(crate) durable: std::sync::Weak<connect_durable::Durable>,
    pub(crate) previous: i64,
}

pub(crate) struct Claim {
    uri: Arc<str>,
    active: Arc<AtomicBool>,
}

impl Claim {
    pub(crate) fn new(database: &Database) -> Option<Self> {
        let Database::Memory(uri) = database else {
            return None;
        };
        Some(Self {
            uri: Arc::from(uri.as_str()),
            active: Default::default(),
        })
    }
}

/// Kept by the worker until every transaction has settled and its
/// connection has closed. It cannot be cloned.
pub struct EphemeralJournal {
    uri: Arc<str>,
    active: Arc<AtomicBool>,
}

impl EphemeralJournal {
    pub fn uri(&self) -> &str {
        &self.uri
    }
}

impl Drop for EphemeralJournal {
    fn drop(&mut self) {
        self.active.store(false, Ordering::Release);
    }
}

impl Store {
    pub fn claim_ephemeral_journal(&self) -> Result<EphemeralJournal> {
        let _owner = self.require_runtime_owner()?;
        let claim = self
            .ephemeral_writer
            .as_ref()
            .ok_or_else(Error::forbidden)?;
        if claim
            .active
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return Err(Error::new(
                "installation-busy",
                "Ephemeral journal already has a writer",
            ));
        }
        Ok(EphemeralJournal {
            uri: claim.uri.clone(),
            active: claim.active.clone(),
        })
    }
}

impl Store {
    /// Install the same transition writer that performed startup recovery.
    /// A worker from a different file or an older memory installation must
    /// never supply even a numerically identical dispatch receipt.
    pub fn bind_session_writer(&self, writer: &Arc<connect_durable::Durable>) -> Result<()> {
        let owner = self.require_runtime_owner()?;
        let database = self.ephemeral_writer.as_ref().map_or(self.path(), |claim| {
            std::path::Path::new(claim.uri.as_ref())
        });
        if !writer.journals_to(database) {
            return Err(Error::forbidden());
        }
        let bound = match owner.session_writer.get() {
            Some(bound) => bound,
            None => {
                let previous = crate::events::high_watermark(&*self.connection()?)?;
                owner.session_writer.get_or_init(|| SessionWriter {
                    durable: Arc::downgrade(writer),
                    previous,
                })
            }
        };
        if !bound.durable.ptr_eq(&Arc::downgrade(writer)) {
            return Err(Error::forbidden());
        }
        Ok(())
    }
}
