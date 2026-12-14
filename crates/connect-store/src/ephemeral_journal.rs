//! One transition journal writer may join the current private SQLite
//! memory database. Only the generated name crosses the crate boundary.
//! The marker path is never a database, journal, or installation key file.
use crate::{database::Database, Store};
use connect_protocol::{Error, Result};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};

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
