//! One transition journal writer may join the current private SQLite
//! memory database. Only the generated name crosses the crate boundary.
//! The marker path is never a database, journal, or installation key file.
use crate::{database::Database, Store};
use connect_protocol::{Error, Result};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc, RwLock,
};

/// The handoff point is sampled before any Session worker is admitted.
/// A prior installation can have history but cannot retain physical custody.
pub(crate) struct SessionWriter {
    pub(crate) journal_order: Arc<connect_durable::JournalOrder>,
    pub(crate) snapshot_history: crate::events::History,
    pub(crate) movement_fences: crate::transitions::handoff_control::InitialFences,
    pub(crate) private_executions: Arc<crate::transitions::private_execution::Index>,
    pub(crate) direct: crate::identity::direct::Directory,
    pub(crate) end_receipts: Arc<crate::runtime_journal::ends::Receipts>,
    pub(crate) recall: crate::tasks::recall::Positions,
    pub(crate) task_grants: Arc<crate::tasks::grants::journal::Index>,
    pub(crate) effects: Arc<crate::tasks::EffectIndex>,
    pub(crate) records: Arc<crate::records::mutations::journal::Records>,
    pub(crate) originals: Arc<crate::operations::application::Originals>,
    pub(crate) prior_operations: Arc<crate::operations::application::history::Names>,
    pub(crate) messages: Arc<crate::messages::journal::Index>,
    pub(crate) grants: Arc<crate::membership::journal::Index>,
    pub(crate) work: Arc<crate::tasks::journal::Work>,
    pub(crate) sdp: Arc<crate::protected_sdp::Vault>,
    pub(crate) voice: Arc<crate::transitions::provider_sessions::journal::Index>,
    pub(crate) telephone: Arc<crate::voice::journal::Index>,
    pub(crate) assistants: Arc<crate::assistant_lifecycle::Index>,
    pub(crate) releases: crate::runtime_membership::releases::Index,
    pub(crate) artifacts: Arc<crate::artifacts::Registry>,
    pub(crate) durable: std::sync::Weak<connect_durable::Durable>,
    pub(crate) previous: i64,
    pub(crate) signals: Arc<crate::session_signal::Index>,
    admission: std::sync::OnceLock<Box<SessionAdmission>>,
    ready: AtomicBool,
    recovering: RwLock<Option<std::thread::ThreadId>>,
}

// Recovery appends through the installed writer. While that work is pending
// only this synchronous bind may use it, even across joined Store handles.
struct Recovery<'a>(&'a SessionWriter);

impl Drop for Recovery<'_> {
    fn drop(&mut self) {
        *self.0.recovering.write().unwrap_or_else(|e| e.into_inner()) = None;
    }
}

/// Bind a sealed payload to the same installation and writer that own
/// this transaction. Only the eventual group commit consumes the position.
pub(crate) fn application_address(c: &rusqlite::Connection) -> Result<(String, i64)> {
    let owner = crate::authority_facts::active_owner(c).ok_or_else(Error::forbidden)?;
    crate::authority_facts::used_process_state();
    let writer = owner.session_writer.get().ok_or_else(Error::storage)?;
    if !owner.current() || !writer.available() {
        return Err(Error::forbidden());
    }
    let durable = writer.durable.upgrade().ok_or_else(Error::storage)?;
    let installation = writer.originals.identities.installation()?;
    let seq = durable
        .next_application_sequence(c)
        .map_err(|_| Error::storage())?;
    Ok((installation, seq))
}

impl SessionWriter {
    pub(crate) fn available(&self) -> bool {
        self.ready.load(Ordering::Acquire)
            || self
                .recovering
                .try_read()
                .is_ok_and(|thread| *thread == Some(std::thread::current().id()))
    }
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

/// Name the recovery check that refused startup. The check name and error
/// code are fixed labels: no ID, credential, payload or SQL detail is logged.
pub(crate) fn recovering<T>(check: &'static str, result: Result<T>) -> Result<T> {
    result.inspect_err(|error| {
        tracing::error!(check, code = %error.code, "Startup recovery check refused");
        #[cfg(test)]
        eprintln!("startup recovery refused at {check}: {}", error.code);
    })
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
        let owner = self.runtime_ownership.activation_owner(&self.path)?;
        if !writer.journals_to(self.transition_database()) {
            return Err(Error::forbidden());
        }
        recovering("identities", self.prepare_runtime_identities(writer))?;
        // Initial inventory can remove authenticated objects abandoned by
        // the prior runtime. Serialize that work, not just publication of
        // the OnceLock, and recheck the binding after acquiring this lock.
        let _activation = owner
            .session_activation
            .lock()
            .map_err(|_| Error::storage())?;
        owner.check_physical(&self.path)?;
        let bound = match owner.session_writer.get() {
            Some(bound) => bound,
            None => {
                let mut c = recovering("writer", self.connection())?;
                // Device observations are ordered on the Session journal.
                // Only a prior incarnation's ready fact proves lost custody.
                let previous = recovering(
                    "journal-position",
                    c.query_row(
                        "SELECT coalesce(max(seq),0) FROM durable_journal_facts",
                        [],
                        |r| r.get(0),
                    )
                    .map_err(|_| Error::storage()),
                )?;
                let movement_fences = recovering(
                    "movement-fences",
                    crate::transitions::handoff_control::InitialFences::load(
                        &c,
                        self.limits().operation_receipts,
                    ),
                )?;
                let end_receipts = recovering(
                    "end-receipts",
                    crate::runtime_journal::ends::Receipts::restore(
                        &c,
                        self.limits().operation_receipts,
                    ),
                )?;
                let custody = recovering(
                    "protected-media",
                    crate::protected_sdp::Vault::begin_activation(self, writer.ids(), &c),
                )?;
                let sdp = &custody.vault;
                let originals =
                    Arc::new(crate::operations::application::Originals::with_identities(
                        owner.identities.get().cloned().ok_or_else(Error::storage)?,
                    ));
                recovering("roles", originals.bootstrap_roles(&c))?;
                recovering("resources", originals.resources.bootstrap(&c))?;
                recovering("routing", originals.routing.bootstrap(&c, sdp, &originals))?;
                recovering(
                    "enrollment",
                    crate::enrollment::journal::bootstrap(&c, &originals),
                )?;
                recovering(
                    "preparations",
                    sdp.preparations.restore_originals(sdp, &originals),
                )?;
                let telephone = recovering(
                    "telephone",
                    crate::voice::journal::recover(
                        &c,
                        sdp,
                        &originals,
                        self.authority.state_identity(),
                        self.authority.provider_account_since(),
                    ),
                )?;
                let assistants =
                    recovering("assistants", crate::assistant_lifecycle::recover(&c, sdp))?;
                let voice = recovering(
                    "provider-voice",
                    crate::transitions::provider_sessions::journal::recover(&c, sdp),
                )?;
                voice.search_from(self.authority.provider_account_since().unwrap_or(0))?;
                let releases = recovering(
                    "membership-releases",
                    crate::runtime_membership::releases::Index::recover(&c, sdp),
                )?;
                let artifacts = recovering(
                    "artifacts",
                    crate::artifacts::Registry::activate(self, writer.ids(), &c, &originals),
                )?;
                let signals = recovering(
                    "signals",
                    crate::session_signal::Index::recover(
                        &c,
                        writer.ids(),
                        self.limits().operation_receipts,
                    ),
                )?;
                let work = Arc::new(recovering(
                    "tasks",
                    crate::tasks::journal::Work::activate(&c),
                )?);
                let task_grants = Arc::new(recovering(
                    "task-grants",
                    crate::tasks::grants::journal::Index::activate(&c),
                )?);
                let recall =
                    recovering("task-recall", crate::tasks::recall::Positions::activate(&c))?;
                let effects = Arc::new(crate::tasks::EffectIndex::default());
                let records = Arc::new(crate::records::mutations::journal::Records::new(self));
                recovering("record-prefix", records.bootstrap(&c))?;
                let private_executions = recovering(
                    "private-executions",
                    crate::transitions::private_execution::Index::restore(&c, &owner),
                )?;
                recovering(
                    "private-execution-owners",
                    voice.require_disjoint(&private_executions),
                )?;
                let messages = recovering(
                    "messages",
                    crate::messages::journal::Index::recover(
                        &c,
                        writer,
                        &work,
                        &originals,
                        &records,
                        &effects,
                        &task_grants,
                        &voice,
                    ),
                )?;
                recovering("task-effects", effects.bootstrap_events(&c))?;
                recovering("record-files", records.vault.check_files(self))?;
                recovering(
                    "signing-keys",
                    originals
                        .signing
                        .validate_with(&c, Some(&originals.credentials)),
                )?;
                owner
                    .facts()
                    .session_budget()
                    .restore_message_bytes(recovering("message-bytes", messages.body_bytes())?);
                recovering(
                    "credential-bindings",
                    crate::peer_credentials::bindings::register(
                        &c,
                        &Arc::downgrade(&owner),
                        Some(Arc::downgrade(&originals)),
                    ),
                )?;
                let _ = self.authority_projection.set(());
                let direct = recovering(
                    "direct-conversations",
                    crate::enrollment::journal::during_recovery(&mut c, &originals, |c| {
                        crate::identity::direct::Directory::activate(c, &owner, &originals)
                    }),
                )?;
                let grants = recovering(
                    "membership-grants",
                    crate::membership::journal::Index::recover(&c, writer, &originals),
                )?;
                recovering(
                    "membership-register",
                    crate::membership::journal::register(&c, &Arc::downgrade(&owner)),
                )?;
                owner.check(&self.path)?;
                let snapshot_history =
                    recovering("event-history", crate::events::History::load(&c))?;
                let sdp = recovering("protected-media-custody", custody.finish())?;
                // Imports are complete. Release the Store connection before
                // the ordered writer seals the legacy operation namespace.
                drop(c);
                recovering(
                    "operation-originals",
                    writer
                        .mount_store_originals(self.limits().operation_receipts)
                        .map_err(|_| Error::storage()),
                )?;
                // Import immutable logical names after the seal, never from a
                // snapshot that could miss the final pre-mount operation.
                let prior_operations = Arc::new(recovering(
                    "prior-operations",
                    crate::operations::application::history::Names::mount(
                        &mut *self.connection()?,
                        self.limits().operation_receipts,
                    ),
                )?);
                // The last recovery cut is taken with both allocator owners
                // excluded. No cursor can observe only half the interleaving.
                let mut c = self.connection()?;
                let tx = c
                    .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
                    .map_err(|_| Error::storage())?;
                let journal_order = recovering(
                    "journal-order",
                    writer
                        .mount_journal_order(&tx)
                        .map_err(|_| Error::storage()),
                )?;
                tx.commit().map_err(|_| Error::storage())?;
                owner.session_writer.get_or_init(|| SessionWriter {
                    journal_order,
                    prior_operations,
                    snapshot_history,
                    movement_fences,
                    assistants,
                    telephone,
                    private_executions,
                    end_receipts,
                    grants,
                    direct,
                    originals,
                    messages,
                    work,
                    records,
                    effects,
                    task_grants,
                    recall,
                    signals,
                    sdp,
                    voice,
                    releases,
                    artifacts,
                    durable: Arc::downgrade(writer),
                    previous,
                    admission: Default::default(),
                    ready: AtomicBool::new(false),
                    recovering: RwLock::new(None),
                })
            }
        };
        if !bound.durable.ptr_eq(&Arc::downgrade(writer)) {
            return Err(Error::forbidden());
        }
        // A failed bind retains its restored indexes and original writer.
        // Retry the idempotent tail, including any outstanding handoffs.
        if !bound.ready.load(Ordering::Acquire) {
            self.media_authorization_registry().owner_changed();
            *bound.recovering.write().map_err(|_| Error::storage())? =
                Some(std::thread::current().id());
            let _recovery = Recovery(bound);
            recovering("voice-releases", self.restore_voice_releases(&bound.voice))?;
            owner.check(&self.path)?;
            recovering(
                "record-retention",
                self.apply_startup_record_retention(&owner),
            )?;
            // Complete the capacity fold before admitting any requests, even
            // when no Session capacity was supplied before writer startup.
            // Earlier counts predate the restored task and membership owners.
            {
                let book = owner.facts().session_budget();
                let mut c = recovering("capacity-writer", self.connection())?;
                let tx = c
                    .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
                    .map_err(|_| Error::storage())?;
                if book.activated() {
                    book.invalidate_occupancy();
                }
                recovering("capacity", book.activate(&tx))?;
                tx.commit().map_err(|_| Error::storage())?;
            }
            // The open-time fence stops at the first connection whose
            // appearance exists only in the journal. Drain that remainder
            // under the restored grant owner before resuming any handoff.
            if owner.deferred_connection_fence.load(Ordering::Acquire) {
                while recovering("connection-fence", self.fence_unobserved_connections(1000))? > 0 {
                }
                owner
                    .deferred_connection_fence
                    .store(false, Ordering::Release);
            }
            // A deferred fence can advance a connection generation and
            // discard its readiness. Adopt the physical parents only after
            // all such withdrawals have committed.
            recovering(
                "physical",
                self.connection().and_then(|c| {
                    let physical = &bound.originals.routing.physical;
                    physical.bootstrap(&c)?;
                    if bound.prior_operations.has_prior_connections() {
                        physical.import_slots(&owner)?;
                        crate::authority_writer_boundary::occupancy::observe_imported(&c)?;
                    }
                    Ok(())
                }),
            )?;
            while recovering(
                "assistant-reconcile",
                crate::assistant_lifecycle::reconcile(self, 1000, true),
            )? == 1000
            {}
            recovering(
                "handoffs",
                crate::transitions::handoff_control::recover_batch(self, u32::MAX),
            )?;
            recovering("unanswered-calls", self.free_unanswered_calls(None))?;
            recovering(
                "artifact-cleanup",
                self.purge_orphan_artifact_blobs(crate::STARTUP_BLOB_CLEANUP_LIMIT),
            )?;
            owner.check(&self.path)?;
            bound.ready.store(true, Ordering::Release);
            self.media_authorization_registry().owner_changed();
        }
        Ok(())
    }

    pub fn has_session_journal(&self) -> bool {
        self.require_runtime_owner().is_ok_and(|owner| {
            owner
                .session_writer
                .get()
                .is_some_and(|b| b.available() && b.durable.upgrade().is_some())
        })
    }
    pub fn own_connector_journal(&self, writer: Arc<connect_durable::Durable>) -> Result<()> {
        self.prepare_runtime_identities(&writer)?;
        self.load_runtime_memberships()?;
        self.bind_session_writer(&writer)?;
        self.connector_journal
            .set(writer)
            .map_err(|_| Error::storage())
    }

    /// The one writer this installation already has. A second cannot open.
    #[cfg(test)]
    pub(crate) fn test_writer(&self) -> Option<Arc<connect_durable::Durable>> {
        self.connector_journal.get().cloned()
    }

    /// The bound writer keeps the limits it opened with. Open again after a
    /// fixture changes them, as an operator restarts with a new setting.
    #[cfg(test)]
    pub(crate) fn reopened_for_test(self) -> Self {
        let (path, limits) = (self.path().to_owned(), self.limits().clone());
        drop(self);
        Self::open_owned_for_test(&path, limits).unwrap()
    }

    /// Open an installation as every serving or operator process does: with
    /// its own Session writer bound. A fixture without one can only read.
    #[cfg(any(test, feature = "test-support"))]
    pub fn owned_for_test(self) -> Result<Self> {
        if self.has_session_journal() {
            return Ok(self);
        }
        crate::identity::test_installation(self.path());
        let writer = connect_durable::Durable::open(
            self.transition_database(),
            connect_durable::Config {
                // Unit fixtures share this writer, including the signed-offer
                // SQL budget checks. A second metered writer cannot join it.
                meter: cfg!(test),
                installation_id: [4; 16],
                id_secret: [3; 32],
                transition_journal: Some(
                    self.session_capacity(crate::runtime_transition_journal())?,
                ),
                ..Default::default()
            },
        )
        .map_err(|_| Error::storage())?;
        self.own_connector_journal(Arc::new(writer))?;
        Ok(self)
    }
    #[cfg(any(test, feature = "test-support"))]
    pub fn initialize_owned_for_test(
        path: &std::path::Path,
        limits: connect_protocol::Limits,
    ) -> Result<Self> {
        Self::initialize(path, limits)?.owned_for_test()
    }
    #[cfg(any(test, feature = "test-support"))]
    pub fn open_owned_for_test(
        path: &std::path::Path,
        limits: connect_protocol::Limits,
    ) -> Result<Self> {
        Self::open(path, limits)?.owned_for_test()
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn failed_writer_activation_blocks_traffic_and_retries_cleanup() {
        let temp = tempfile::tempdir().unwrap();
        let store = Store::initialize(
            &temp.path().join("state.sqlite3"),
            connect_protocol::Limits::default(),
        )
        .unwrap();
        let owner = store.require_runtime_owner().unwrap();
        let writer = Arc::new(
            connect_durable::Durable::open(
                store.path(),
                connect_durable::Config {
                    installation_id: [1; 16],
                    id_secret: [2; 32],
                    transition_journal: Some(
                        store
                            .session_capacity(crate::runtime_transition_journal())
                            .unwrap(),
                    ),
                    ..Default::default()
                },
            )
            .unwrap(),
        );

        // The empty inventory restores successfully. The missing directory
        // fails the cleanup that runs after the writer is installed.
        let offline = temp.path().join("offline-blobs");
        std::fs::rename(store.blob_directory(), &offline).unwrap();
        assert!(store.bind_session_writer(&writer).is_err());
        let installed = owner.session_writer.get().unwrap();
        assert!(!owner.current());
        assert!(store.connection().is_err());
        assert!(store.bind_session_admission(&writer, |_| Ok(())).is_err());
        assert!(store.bind_session_writer(&writer).is_err());

        std::fs::rename(&offline, store.blob_directory()).unwrap();
        let orphan = store
            .blob_directory()
            .join(format!("{}.blob", uuid::Uuid::new_v4()));
        std::fs::write(&orphan, b"abandoned").unwrap();
        std::thread::scope(|scope| {
            scope
                .spawn(|| store.bind_session_writer(&writer))
                .join()
                .unwrap()
                .unwrap();
        });
        assert!(!orphan.exists());
        assert!(owner.current());
        assert!(std::ptr::eq(installed, owner.session_writer.get().unwrap()));
        store.bind_session_admission(&writer, |_| Ok(())).unwrap();

        // A successful bind is idempotent. A later bind must leave a new
        // uncommitted object alone.
        std::fs::write(&orphan, b"new stage").unwrap();
        store.bind_session_writer(&writer).unwrap();
        assert!(orphan.exists());
    }
}
