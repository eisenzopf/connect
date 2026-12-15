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
    pub(crate) sdp: Arc<crate::protected_sdp::Vault>,
    pub(crate) durable: std::sync::Weak<connect_durable::Durable>,
    pub(crate) previous: i64,
    pub(crate) signals: Arc<crate::session_signal::Index>,
    admission: std::sync::OnceLock<Box<SessionAdmission>>,
}

type SessionAdmission = dyn Fn(&str) -> Result<()> + Send + Sync;

pub(crate) struct Claim {
    uri: Arc<str>,
    active: Arc<AtomicBool>,
}

impl Claim {
    pub(crate) fn new(database: &Database) -> Option<Self> {
        let Database::Memory(uri, _) = database else {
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
    pub(crate) fn transition_database(&self) -> &std::path::Path {
        self.ephemeral_writer.as_ref().map_or(self.path(), |claim| {
            std::path::Path::new(claim.uri.as_ref())
        })
    }

    /// Install the same transition writer that performed startup recovery.
    /// A worker from a different file or an older memory installation must
    /// never supply even a numerically identical dispatch receipt.
    pub fn bind_session_writer(&self, writer: &Arc<connect_durable::Durable>) -> Result<()> {
        let owner = self.require_runtime_owner()?;
        if !writer.journals_to(self.transition_database()) {
            return Err(Error::forbidden());
        }
        // Initial inventory can remove authenticated objects abandoned by
        // the prior runtime. Serialize that work, not just publication of
        // the OnceLock, and recheck the binding after acquiring this lock.
        let _activation = owner
            .session_activation
            .lock()
            .map_err(|_| Error::storage())?;
        if !owner.current() {
            return Err(Error::forbidden());
        }
        let bound = match owner.session_writer.get() {
            Some(bound) => bound,
            None => {
                let c = self.connection()?;
                // Device observations are ordered on the Session journal.
                // Only a prior incarnation's ready fact proves lost custody.
                let previous = c
                    .query_row(
                        "SELECT coalesce(max(seq),0) FROM durable_journal_facts",
                        [],
                        |r| r.get(0),
                    )
                    .map_err(|_| Error::storage())?;
                let sdp = crate::protected_sdp::Vault::activate(self, writer.ids(), &c)?;
                let signals = crate::session_signal::Index::recover(
                    &c,
                    writer.ids(),
                    self.limits().operation_receipts,
                )?;
                owner.session_writer.get_or_init(|| SessionWriter {
                    signals,
                    sdp,
                    durable: Arc::downgrade(writer),
                    previous,
                    admission: Default::default(),
                })
            }
        };
        if !owner.current() || !bound.durable.ptr_eq(&Arc::downgrade(writer)) {
            return Err(Error::forbidden());
        }
        Ok(())
    }

    /// Bind the original runtime's read-only admission check before serving.
    /// Only the installed transition writer may register it, exactly once.
    pub fn bind_session_admission(
        &self,
        writer: &Arc<connect_durable::Durable>,
        check: impl Fn(&str) -> Result<()> + Send + Sync + 'static,
    ) -> Result<()> {
        let owner = self.require_runtime_owner()?;
        let bound = owner
            .session_writer
            .get()
            .filter(|b| b.durable.ptr_eq(&Arc::downgrade(writer)))
            .ok_or_else(Error::forbidden)?;
        bound
            .admission
            .set(Box::new(check))
            .map_err(|_| Error::forbidden())
    }

    /// Called under the original conversation authority after receipt
    /// resolution. End publishes its fence before releasing that authority.
    pub(crate) fn require_open_session_turn(&self, sid: &str) -> Result<()> {
        let owner = self.runtime_ownership.permit(&self.path)?;
        if let Some(check) = owner
            .as_ref()
            .and_then(|o| o.session_writer.get()?.admission.get())
        {
            check(sid)?;
        }
        Ok(())
    }

    /// Standalone transition fixtures have no physical owner. A running
    /// installation must use its Session dispatcher for a new terminal
    /// command. The ordinary engine resolves retained receipts first.
    pub(crate) fn require_standalone_end(&self) -> Result<()> {
        if self
            .runtime_ownership
            .permit(&self.path)?
            .as_ref()
            .and_then(|owner| owner.session_writer.get()?.admission.get())
            .is_some()
        {
            return Err(Error::new(
                "unsupported-command",
                "Use the Session runtime to end a Session",
            ));
        }
        Ok(())
    }
}
