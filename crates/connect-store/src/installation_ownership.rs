//! Exclusive installation ownership, shared only by handles of one local runtime.
//! Kernel file ownership, never a persisted epoch or a stale lockfile, is proof.
use crate::{authority_fences, Store, StoreChange, StoreChangeSignal};
use connect_protocol::{Error, Result};
use fs2::FileExt;
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    fs::{self, File, OpenOptions},
    ops::{Deref, DerefMut},
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex, MutexGuard, OnceLock, Weak,
    },
};

mod native_work;
pub(crate) use native_work::{
    changed as native_work_changed, expired as native_work_expired,
    membership as native_work_membership, recheck as native_work_recheck,
    recheck_lock as native_work_recheck_lock,
};
pub use native_work::{NativeRecoveryWait, NativeWorkCursor};

type Fingerprint = (u64, u64, u32);
/// Negative lifetime hint only. Implementations must not block or reenter Store.
pub trait RuntimeRetirementSignal: Send + Sync {
    fn retire(&self);
}
fn fingerprint(path: &Path) -> Result<Fingerprint> {
    let meta = fs::symlink_metadata(path).map_err(|_| Error::storage())?;
    shape(&meta, None)?;
    metadata_identity(&meta)
}
fn metadata_identity(meta: &fs::Metadata) -> Result<Fingerprint> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        Ok((meta.dev(), meta.ino(), meta.uid()))
    }
    #[cfg(not(unix))]
    {
        let _ = meta;
        Err(Error::new(
            "unsupported-platform",
            "Runtime ownership requires the qualified Unix profile",
        ))
    }
}
fn shape(meta: &fs::Metadata, owner: Option<u32>) -> Result<()> {
    if !meta.is_file() || meta.file_type().is_symlink() {
        return Err(unavailable());
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        if meta.nlink() != 1
            || owner.is_some_and(|uid| meta.uid() != uid || meta.permissions().mode() & 0o077 != 0)
        {
            return Err(unavailable());
        }
    }
    Ok(())
}
fn unavailable() -> Error {
    Error::new(
        "authority-unavailable",
        "Installation ownership is unavailable or its files changed",
    )
}
fn busy() -> Error {
    Error::new(
        "installation-busy",
        "This installation is already in use; stop its runtime before this operation",
    )
}

pub struct InstallationOwnership {
    database: PathBuf,
    identity: Fingerprint,
    lock_path: PathBuf,
    lock_identity: Fingerprint,
    _file: File,
    /// A server or repair owns this installation exclusively. Joined Store
    /// handles cannot use it to authorize an offline writer.
    exclusive: bool,
    retired: Arc<AtomicBool>,
    /// Cancelled by `retire`, for transports parked on this owner's custody.
    ended: tokio_util::sync::CancellationToken,
    ephemeral_database_claimed: AtomicBool,
    offline_writer_claimed: AtomicBool,
    epoch: String,
    provider_worker: Mutex<Option<Weak<ProviderWorkerOwnership>>>,
    retirement_signals: Mutex<Vec<Weak<dyn RuntimeRetirementSignal>>>,
    change_signals: Mutex<Vec<Weak<dyn StoreChangeSignal>>>,
    native_work: Arc<native_work::Source>,
    movement_work: Arc<native_work::Source>,
    facts: crate::authority_facts::Facts,
    pub(crate) session_directories: crate::session_admission::Directories,
    pub(crate) credential_generations: crate::peer_authority::credential_witness::Index,
    pub(crate) memberships: crate::runtime_membership::Index,
    pub(crate) private_executions: OnceLock<Arc<crate::transitions::private_execution::Index>>,
    pub(crate) session_grace_seconds: std::sync::atomic::AtomicU32,
    pub(crate) replacement_admission: OnceLock<Arc<dyn crate::RuntimeReplacementAdmission>>,
    pub(crate) consultation_owner: OnceLock<Arc<dyn crate::ConsultationOwner>>,
    pub(crate) session_media: OnceLock<Weak<dyn crate::RuntimeSessionMedia>>,
    pub(crate) session_offers: crate::peer_authority::SessionOffers,
    // Shared by joined Store handles. Replacement ownership starts a fresh
    // epoch and must re-establish custody before creating a source.
    pub(crate) observation_contracts: crate::events::observations::Contracts,
    pub(crate) session_activation: Mutex<()>,
    pub(crate) identities: OnceLock<Arc<crate::identity::directory::Directory>>,
    pub(crate) startup_record_policy: Mutex<Option<connect_protocol::record_retention::Policy>>,
    /// Open saw a physical connection before its signed appearance was restored.
    pub(crate) deferred_connection_fence: AtomicBool,
    pub(crate) session_writer: OnceLock<crate::ephemeral_journal::SessionWriter>,
    #[cfg(test)]
    physical_checks: std::sync::atomic::AtomicU64,
}
impl std::fmt::Debug for InstallationOwnership {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("InstallationOwnership(redacted)")
    }
}
fn owners() -> &'static Mutex<BTreeMap<Fingerprint, Weak<InstallationOwnership>>> {
    static OWNERS: OnceLock<Mutex<BTreeMap<Fingerprint, Weak<InstallationOwnership>>>> =
        OnceLock::new();
    OWNERS.get_or_init(Default::default)
}
impl InstallationOwnership {
    pub(crate) fn runtime_epoch(&self) -> &str {
        &self.epoch
    }

    /// Acquire a new exclusive runtime/maintenance owner. A second server cannot
    /// join an existing owner, even in the same process. Failure never adopts it.
    pub fn acquire(database: &Path) -> Result<Arc<Self>> {
        Self::open(database, false)
    }
    pub(crate) fn for_store(database: &Path) -> Result<Arc<Self>> {
        Self::open(database, true)
    }
    fn open(database: &Path, join: bool) -> Result<Arc<Self>> {
        let database = authority_fences::validate_path(database)?;
        let identity = fingerprint(&database)?;
        let mut owners = owners().lock().map_err(|_| Error::storage())?;
        owners.retain(|_, owner| owner.strong_count() > 0);
        if let Some(owner) = owners.get(&identity).and_then(Weak::upgrade) {
            if !join || owner.retired.load(Ordering::Acquire) {
                return Err(busy());
            }
            owner.check(&database)?;
            return Ok(owner);
        }
        if owners.len() >= 1024 {
            return Err(Error::new(
                "capacity-exceeded",
                "Active installation owner capacity exceeded",
            ));
        }
        // File identity unifies path/case aliases without exposing application IDs
        // or making different database extensions collide in one basename lock.
        let mut hash = Sha256::new();
        hash.update(b"connect-runtime-owner-1");
        hash.update(identity.0.to_be_bytes());
        hash.update(identity.1.to_be_bytes());
        hash.update(identity.2.to_be_bytes());
        let lock_path = database.parent().ok_or_else(unavailable)?.join(format!(
            ".connect-runtime-{}.lock",
            hex::encode(hash.finalize())
        ));
        match fs::symlink_metadata(&lock_path) {
            Ok(meta) => shape(&meta, Some(identity.2))?,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => (),
            Err(_) => return Err(unavailable()),
        }
        let mut options = OpenOptions::new();
        options.read(true).write(true).create(true).truncate(false);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let file = options.open(&lock_path).map_err(|_| unavailable())?;
        let meta = file.metadata().map_err(|_| unavailable())?;
        shape(&meta, Some(identity.2))?;
        let lock_identity = metadata_identity(&meta)?;
        if fingerprint(&lock_path)? != lock_identity {
            return Err(unavailable());
        }
        FileExt::try_lock_exclusive(&file).map_err(|error| {
            if error.kind() == std::io::ErrorKind::WouldBlock {
                busy()
            } else {
                unavailable()
            }
        })?;
        let owner = Arc::new(Self {
            database,
            identity,
            lock_path,
            lock_identity,
            _file: file,
            exclusive: !join,
            retired: Arc::new(AtomicBool::new(false)),
            ended: Default::default(),
            ephemeral_database_claimed: AtomicBool::new(false),
            offline_writer_claimed: AtomicBool::new(false),
            epoch: format!("runtime_{}", uuid::Uuid::new_v4().simple()),
            provider_worker: Mutex::new(None),
            retirement_signals: Mutex::new(vec![]),
            change_signals: Mutex::new(vec![]),
            native_work: Default::default(),
            movement_work: Default::default(),
            facts: Default::default(),
            memberships: Default::default(),
            private_executions: OnceLock::new(),
            session_grace_seconds: std::sync::atomic::AtomicU32::new(30),
            replacement_admission: Default::default(),
            consultation_owner: Default::default(),
            session_media: Default::default(),
            session_offers: Default::default(),
            observation_contracts: Default::default(),
            session_activation: Default::default(),
            identities: Default::default(),
            startup_record_policy: Default::default(),
            deferred_connection_fence: AtomicBool::new(false),
            session_writer: Default::default(),
            session_directories: Default::default(),
            credential_generations: Default::default(),
            #[cfg(test)]
            physical_checks: std::sync::atomic::AtomicU64::new(0),
        });
        owner.check(&owner.database)?;
        owners.insert(identity, Arc::downgrade(&owner));
        Ok(owner)
    }
    pub(crate) fn check(&self, database: &Path) -> Result<()> {
        self.check_physical(database)?;
        if !self.current() {
            return Err(Error::new(
                "installation-busy",
                "Session writer recovery has not finished",
            ));
        }
        Ok(())
    }
    pub(super) fn check_physical(&self, database: &Path) -> Result<()> {
        #[cfg(test)]
        self.physical_checks.fetch_add(1, Ordering::Relaxed);
        if self.retired.load(Ordering::Acquire) {
            return Err(Error::forbidden());
        }
        if fingerprint(database)? != self.identity
            || fingerprint(&self.database)? != self.identity
            || fingerprint(&self.lock_path)? != self.lock_identity
        {
            return Err(unavailable());
        }
        shape(
            &fs::symlink_metadata(&self.lock_path).map_err(|_| unavailable())?,
            Some(self.identity.2),
        )
    }
    pub(crate) fn claim_ephemeral_database(&self) -> Result<()> {
        if self.ephemeral_database_claimed.swap(true, Ordering::AcqRel) {
            return Err(busy());
        }
        Ok(())
    }
    #[cfg(test)]
    pub(crate) fn physical_check_count_for_test(&self) -> u64 {
        self.physical_checks.load(Ordering::Relaxed)
    }
    /// Stop new admissions. Existing owned SQL permits keep the kernel lock until
    /// their work settles; retaining an old Store Arc does not revive this owner.
    pub fn retire(&self) {
        if self.retired.swap(true, Ordering::AcqRel) {
            return;
        }
        self.ended.cancel();
        if let Some(writer) = self.session_writer.get() {
            writer.telephone.retired.cancel();
        }
        if let Ok(signals) = self.retirement_signals.lock() {
            let live: Vec<_> = signals.iter().filter_map(Weak::upgrade).collect();
            drop(signals);
            for signal in live {
                signal.retire();
            }
        }
    }
    /// Cancelled when this owner retires.
    pub(crate) fn ended(&self) -> tokio_util::sync::CancellationToken {
        self.ended.clone()
    }
    /// A Rust Session publication can remove an idle blocker without a
    /// Store transaction. Notify only subscribers tracking this Conversation.
    pub(crate) fn session_idle_changed(&self, cid: &str) {
        let signals: Vec<_> = self
            .change_signals
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .filter_map(Weak::upgrade)
            .collect();
        for signal in signals {
            if signal.wants_conversation_changes() {
                signal.conversation_changed(cid);
            }
        }
    }
    /// Every writable handle of this runtime shares this owner, so a change
    /// committed through any of them reaches every registered component.
    pub(crate) fn store_changed(
        &self,
        changes: &[StoreChange],
        committed: bool,
        proofs: &[Arc<crate::AuthorityGuardSet>],
    ) {
        if changes.is_empty() && !committed {
            return;
        }
        // Pending::native_streams is one sticky bit, independent of all
        // bounded lists. Advance after SQL settlement and before best-effort
        // delivery to weak subscribers, including when their pool is full.
        if changes.iter().any(|c| {
            matches!(
                c,
                StoreChange::SessionInput(_)
                    | StoreChange::RecoverSessions
                    | StoreChange::Operation(_)
                    | StoreChange::SessionLifecycle
                    | StoreChange::PeerAuthority
                    | StoreChange::SessionAuthority
                    | StoreChange::NativeStreamWork
            )
        }) {
            self.movement_work.committed();
        }
        if changes.contains(&StoreChange::NativeStreamWork) {
            self.native_work.committed();
        }
        let live: Vec<_> = match self.change_signals.lock() {
            Ok(signals) => signals.iter().filter_map(Weak::upgrade).collect(),
            Err(poisoned) => poisoned
                .into_inner()
                .iter()
                .filter_map(Weak::upgrade)
                .collect(),
        };
        for signal in live {
            for change in changes {
                signal.changed(change);
            }
            if committed {
                signal.committed();
                if signal.wants_conversation_changes() {
                    for id in proofs.iter().flat_map(|proof| proof.conversation_ids()) {
                        signal.conversation_changed(id);
                    }
                }
            }
        }
    }
    /// Where the journal stands, for [`Self::announce_journal`].
    pub(crate) fn journal_growth(&self) -> Option<u64> {
        Some(self.session_writer.get()?.journal_order.growth())
    }
    /// Tell the waiting readers when the journal grew since `before`. Call it
    /// after the writer released what a read needs.
    pub(crate) fn announce_journal(&self, before: Option<u64>) {
        if self.journal_growth() == before {
            return;
        }
        let signals: Vec<_> = self
            .change_signals
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .filter_map(Weak::upgrade)
            .collect();
        for signal in signals {
            signal.journal_grew();
        }
    }
    pub(crate) fn facts(&self) -> &crate::authority_facts::Facts {
        &self.facts
    }
    /// Nonblocking predicate for already admitted transport custody.
    pub(crate) fn current(&self) -> bool {
        !self.retired.load(Ordering::Acquire)
            && self
                .session_writer
                .get()
                .is_none_or(|writer| writer.available())
    }
    pub(crate) fn media_retirement_flag(&self) -> Arc<AtomicBool> {
        self.retired.clone()
    }
}

impl Drop for InstallationOwnership {
    fn drop(&mut self) {
        // Publish loss before the kernel lock descriptor is dropped. An old
        // media epoch may outlive both this owner and the borrowed Store.
        self.retire();
    }
}

/// One invocation's physically checked runtime owner, never an authority grant.
/// This borrows the exact Store and cannot be retained in packet metadata.
pub(crate) struct CheckedRuntimeOwner<'a> {
    store: &'a Store,
    owner: Arc<InstallationOwnership>,
}
impl CheckedRuntimeOwner<'_> {
    pub(crate) fn owner(&self, store: &Store) -> Result<&Arc<InstallationOwnership>> {
        if !std::ptr::eq(self.store, store) || !self.owner.current() {
            return Err(Error::forbidden());
        }
        Ok(&self.owner)
    }
    /// Full physical validation after construction, before a read can escape.
    pub(crate) fn revalidate(&self) -> Result<()> {
        self.owner(self.store)?.check(&self.store.path)
    }
}

pub(crate) enum Opening<'a> {
    Runtime,
    Repair,
    Administration,
    Borrowed(&'a Arc<InstallationOwnership>),
}
pub(crate) enum Binding {
    Administration,
    Owned(Arc<InstallationOwnership>),
    Runtime(Weak<InstallationOwnership>),
}
impl Binding {
    // Rebinding must be possible when recovery itself failed. Only the
    // original writer may resume, under session_activation and the file lock.
    pub(super) fn activation_owner(&self, path: &Path) -> Result<Arc<InstallationOwnership>> {
        let owner = match self {
            Self::Administration => return Err(Error::forbidden()),
            Self::Owned(owner) => owner.clone(),
            Self::Runtime(owner) => owner.upgrade().ok_or_else(Error::forbidden)?,
        };
        owner.check_physical(path)?;
        Ok(owner)
    }

    pub(crate) fn epoch(&self, path: &Path) -> Result<String> {
        if let Some(owner) = self.permit(path)? {
            return Ok(owner.epoch.clone());
        }
        // An administrative handle may recognize its local runtime observations,
        // but copying this label grants no ownership or startup permission.
        let owners = owners().lock().map_err(|_| Error::storage())?;
        if let Some(owner) = owners.get(&fingerprint(path)?).and_then(Weak::upgrade) {
            if owner.check(path).is_ok() {
                return Ok(owner.epoch.clone());
            }
        }
        Ok(crate::runtime_epoch::unowned_process_epoch().to_owned())
    }
    pub(crate) fn permit(&self, path: &Path) -> Result<Option<Arc<InstallationOwnership>>> {
        let owner = match self {
            Self::Administration => return Ok(None),
            Self::Owned(owner) => owner.clone(),
            Self::Runtime(owner) => owner.upgrade().ok_or_else(Error::forbidden)?,
        };
        owner.check(path)?;
        Ok(Some(owner))
    }
}
/// Retain the actual runtime owner through an already admitted SQL unit, including
/// uncancellable blocking work. Unlock SQLite before releasing installation proof.
pub(crate) struct ConnectionGuard<'a> {
    store: &'a Store,
    connection: MutexGuard<'a, rusqlite::Connection>,
    // Wakes in-process waiters for this connection once it is unlocked.
    _released: crate::wake::Released,
    _facts: Option<crate::authority_facts::Interval>,
    _owner: Option<Arc<InstallationOwnership>>,
    immediate: bool,
    writer: crate::authority_writer_boundary::Unit,
    // Declared last: tracing happens after SQLite and installation proof drop.
    _timing: Option<SqlCustodyTiming>,
}
pub(crate) struct PacketConnectionGuard<'a> {
    connection: crate::packet_observation::Guard<'a>,
    _facts: Option<crate::authority_facts::Interval>,
    _owner: Option<Arc<InstallationOwnership>>,
    _timing: Option<SqlCustodyTiming>,
}
impl PacketConnectionGuard<'_> {
    pub(crate) fn id(&self) -> crate::packet_observation::ObserverId {
        self.connection.id()
    }
}
impl Deref for PacketConnectionGuard<'_> {
    type Target = rusqlite::Connection;
    fn deref(&self) -> &Self::Target {
        &self.connection
    }
}
impl DerefMut for PacketConnectionGuard<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.connection
    }
}
struct SqlCustodyTiming {
    started: std::time::Instant,
    caller: &'static std::panic::Location<'static>,
}
impl SqlCustodyTiming {
    #[track_caller]
    fn capture() -> Option<Self> {
        if tracing::enabled!(target: "connect_store::sql_custody", tracing::Level::TRACE) {
            Some(Self {
                started: std::time::Instant::now(),
                caller: std::panic::Location::caller(),
            })
        } else {
            None
        }
    }
}
impl Drop for SqlCustodyTiming {
    fn drop(&mut self) {
        let elapsed_us = self.started.elapsed().as_micros() as u64;
        if elapsed_us >= 500 {
            tracing::trace!(target: "connect_store::sql_custody", elapsed_us, file=self.caller.file(), line=self.caller.line(), "Slow SQL custody unit");
        }
    }
}
impl Drop for ConnectionGuard<'_> {
    fn drop(&mut self) {
        self.writer.finish(self.store, &self.connection);
        if self.immediate {
            // The mutex is still owned. No other Store caller can observe this
            // temporary packet-path setting or restore it during our query.
            let _ = self
                .connection
                .busy_timeout(std::time::Duration::from_secs(2));
        }
    }
}
impl ConnectionGuard<'_> {
    /// Pin only actual Writes from an existing proof. A Read stays a Read;
    /// authority-bearing DML still refuses at its exact row trigger.
    pub(crate) fn bind_available_mutation_authority(
        &self,
        store: &Store,
        proof: &Arc<crate::AuthorityGuardSet>,
    ) -> Result<()> {
        if !store.authority_covers(proof, &[]) {
            return Err(Error::forbidden());
        }
        let writes = proof.held_write_scopes();
        if writes.is_empty() {
            return Ok(());
        }
        self.bind_mutation_authority(store, proof, &writes)
    }
    /// Bind the exact already-acquired Store writer to this SQL unit. Schema
    /// triggers still check every changed row's actual authority footprint.
    pub(crate) fn bind_mutation_authority(
        &self,
        store: &Store,
        proof: &Arc<crate::AuthorityGuardSet>,
        required: &[crate::AuthorityScope],
    ) -> Result<()> {
        self.writer.bind(store, proof, required)
    }
}
impl Deref for ConnectionGuard<'_> {
    type Target = rusqlite::Connection;
    fn deref(&self) -> &Self::Target {
        &self.connection
    }
}
impl DerefMut for ConnectionGuard<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.connection
    }
}
impl Store {
    /// Isolated contention fixture. No SQL handle, credentials or authority
    /// leave this callback; production builds do not expose this seam.
    #[cfg(feature = "test-support")]
    pub fn with_primary_sql_held_for_test<T>(&self, held: impl FnOnce() -> T) -> Result<T> {
        let _connection = self.connection()?;
        Ok(held())
    }

    /// Hold the real SQLite writer transaction in a contention fixture.
    /// Publication remains separate and no SQL handle leaves the callback.
    #[cfg(feature = "test-support")]
    pub fn with_exclusive_sql_held_for_test<T>(&self, held: impl FnOnce() -> T) -> Result<T> {
        let mut connection = self.connection()?;
        let tx = connection
            .transaction_with_behavior(rusqlite::TransactionBehavior::Exclusive)
            .map_err(|_| Error::storage())?;
        let result = held();
        tx.rollback().map_err(|_| Error::storage())?;
        Ok(result)
    }

    /// Test-only committed reader for assertions across both storage modes.
    #[cfg(feature = "test-support")]
    pub fn with_committed_sql_reader_for_test<T>(
        &self,
        read: impl FnOnce(&rusqlite::Connection) -> T,
    ) -> Result<T> {
        let reader = self.snapshot_reader.take(None)?;
        Ok(read(&reader))
    }

    /// Isolated immediate SQL-read fixture paired with the real mutex holder.
    /// It neither returns a connection/authority guard nor mutates any rows.
    #[cfg(feature = "test-support")]
    pub fn try_primary_sql_read_for_test(&self) -> Result<()> {
        self.try_connection()?
            .query_row("SELECT 1", [], |row| row.get::<_, i64>(0))
            .map(|_| ())
            .map_err(|_| Error::storage())
    }

    /// Isolated live-subscription fixture: withdraw only Video from the exact
    /// current participant acceptance. Endpoint capabilities remain immutable;
    /// Audio and the original physical connection are unchanged.
    #[cfg(feature = "test-support")]
    pub fn withdraw_native_session_video_for_test(
        &self,
        held: &Arc<crate::AuthorityGuardSet>,
        session_id: &str,
        connection_id: &str,
    ) -> Result<()> {
        let owner = self.require_runtime_owner()?;
        let origin = owner
            .session_offers
            .for_video_withdrawal(session_id, connection_id)?;
        let (sid, pid, epoch, identity, cid): (String, String, u64, String, String) = if let Some(
            origin,
        ) = origin
        {
            origin.require_runtime(self)?;
            let c = self.try_connection()?;
            let member = crate::runtime_membership::adapters::require(
                &c,
                session_id,
                origin.participant_id(),
                origin.membership_epoch(),
            )?;
            (
                session_id.into(),
                member.participant,
                member.epoch,
                member.identity,
                origin.conversation_id().into(),
            )
        } else {
            self.try_connection()?.query_row(
                "SELECT n.session_id,n.participant_id,n.membership_epoch,n.identity_id,p.conversation_id
                 FROM current_native_connections n JOIN connect_current_participants_v161 p
                   ON p.participant_id=n.participant_id AND p.membership_epoch=n.membership_epoch AND p.identity_id=n.identity_id
                 WHERE n.id=?1 AND n.session_id=?2 AND n.state IN ('ready','active')",
                [connection_id,session_id], |r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?)),
            ).map_err(|_|Error::forbidden())?
        };
        if !self.authority_covers(
            held,
            &[
                crate::AuthorityScope::identity(&identity, crate::AuthorityMode::Write)?,
                crate::AuthorityScope::conversation(&cid, crate::AuthorityMode::Write)?,
            ],
        ) {
            return Err(Error::forbidden());
        }
        self.require_runtime_owner()?
            .memberships
            .withdraw_test_video(&sid, &pid, epoch)
    }

    /// Original physical resource custody, never a permission. Invoke from
    /// trusted adapter composition outside all SQL/authority/registry guards.
    pub fn retain_packet_observers(&self) -> Result<crate::PacketObserverScope> {
        let owner = self.runtime_ownership.permit(&self.path)?;
        if let Some(owner) = &owner {
            owner.check(&self.path)?;
        }
        let scope = self.packet_connections.scope()?;
        if let Some(owner) = &owner {
            owner.check(&self.path)?;
        }
        Ok(scope)
    }
    /// Effect-free physical admission, bounded by its original transport or
    /// operation cutoff. Never call under SQL, file-authority or registry guards.
    /// All current observer operations and opens/closes are synchronous: this
    /// coordination cannot depend on an async custodian polling this executor.
    pub fn retain_packet_observers_until(
        &self,
        deadline: std::time::Instant,
        cancelled: impl std::future::Future<Output = ()>,
    ) -> Result<crate::PacketObserverScope> {
        use std::{
            future::Future,
            pin::pin,
            task::{Context, Waker},
        };
        // The caller's transport/operation lifetime and the observer release
        // listener wake only this admission. Neither requires a timer task.
        let wake = crate::wake::Signal::new();
        let waker = Waker::from(wake.clone());
        let mut cancelled = pin!(cancelled);
        let mut check = || {
            if std::time::Instant::now() >= deadline
                || cancelled
                    .as_mut()
                    .poll(&mut Context::from_waker(&waker))
                    .is_ready()
            {
                Err(Error::new(
                    "cancelled",
                    "Original physical observer admission ended",
                ))
            } else {
                Ok(())
            }
        };
        loop {
            check()?;
            let (changed, seen) = self.packet_connections.changed();
            // A refusal can also come from the short ownership lock, held for
            // a moment by a reader that changes nothing and so never advances
            // `changed`. The attempt records that exact unlock.
            let (attempt, mut unlock) = Self::contended_attempt(|| self.retain_packet_observers());
            match attempt {
                Ok(scope) => {
                    // A cancelled/late opener drops only its resource lease;
                    // another live owner keeps its original shared generation.
                    if let Err(error) = check() {
                        drop(scope);
                        let _ = self.reap_idle_packet_observers();
                        return Err(error);
                    }
                    return Ok(scope);
                }
                Err(error) if error.code == "authority-busy" => {
                    // A release between the attempt and listener registration
                    // is covered by the generation check. A cancellation or
                    // release during either readiness check advances wake.
                    let mut released = pin!(changed.listen());
                    let mut unlocked = pin!(unlock.released());
                    let parked = wake.seen();
                    check()?;
                    if changed.seen() != seen
                        || released
                            .as_mut()
                            .poll(&mut Context::from_waker(&waker))
                            .is_ready()
                        || unlocked
                            .as_mut()
                            .poll(&mut Context::from_waker(&waker))
                            .is_ready()
                    {
                        continue;
                    }
                    #[cfg(feature = "test-support")]
                    let began = std::time::Instant::now();
                    wake.wait_past(parked, deadline, || false);
                    #[cfg(feature = "test-support")]
                    crate::native_handoff_pilot_for_test::observe_wait(
                        std::panic::Location::caller(),
                        began.elapsed(),
                    );
                }
                Err(error) => return Err(error),
            }
        }
    }
    /// Fixed resource-free counters only. Called by the existing process debug
    /// observer outside SQL/authority custody, never a health acceptance rule.
    pub fn packet_observer_claim_diagnostics(&self) -> serde_json::Value {
        let value = self.packet_connections.claim_diagnostics();
        #[cfg(feature = "memory-diagnostics")]
        {
            let mut value = value;
            if tracing::Span::current().metadata().is_some_and(|m| {
                matches!(
                    m.name(),
                    "connect-memory-baseline" | "connect-memory-idle-final"
                )
            }) {
                value["memory_footprint"] = serde_json::json!({"events":self.events.memory_counts(),
                    "observer_connections":self.packet_connections.memory_counts()});
            }
            return value;
        }
        #[cfg(not(feature = "memory-diagnostics"))]
        value
    }
    /// Wait for the last scope and observation to leave an original batch.
    /// Call finish_retiring_packet_observers on a blocking worker after this hint.
    pub async fn packet_observers_retiring(&self) {
        self.packet_connections.retiring().await
    }
    /// Wait for actual slot release only from the background custodian.
    pub fn finish_retiring_packet_observers(&self) -> Result<()> {
        self.packet_connections.finish_retiring()
    }
    /// Drive the exact queued idle batch from an existing owned blocking
    /// custodian, with no caller SQL/file-authority/registry guard retained.
    pub fn reap_idle_packet_observers(&self) -> Result<bool> {
        self.packet_connections.reap()
    }
    #[track_caller]
    pub(crate) fn try_packet_connection<'a>(
        &'a self,
        observation: &'a crate::packet_observation::Observation,
    ) -> Result<PacketConnectionGuard<'a>> {
        self.packet_connection(observation, None)
    }
    #[track_caller]
    pub(crate) fn try_packet_connection_reserved<'a>(
        &'a self,
        observation: &'a crate::packet_observation::Observation,
        reservation: &'a crate::packet_observation::Reservation<'a>,
    ) -> Result<PacketConnectionGuard<'a>> {
        #[cfg(feature = "test-support")]
        crate::packet_policy_probe::note_sql();
        #[cfg(feature = "test-support")]
        crate::native_handoff_pilot_for_test::taken_by(std::panic::Location::caller());
        // Reservation itself owns no installation permit or SQL. Reacquisition
        // still checks the original runtime owner on every actual SQL interval.
        let owner = self.runtime_ownership.permit(&self.path)?;
        let connection = self
            .packet_connections
            .connection_reserved(observation, reservation)?;
        if let Some(owner) = &owner {
            owner.check(&self.path)?;
        }
        let facts = crate::authority_facts::Interval::begin(&connection, owner.as_ref());
        Ok(PacketConnectionGuard {
            _facts: facts,
            connection,
            _owner: owner,
            _timing: SqlCustodyTiming::capture(),
        })
    }
    #[track_caller]
    pub(crate) fn try_packet_connection_for<'a>(
        &'a self,
        observation: &'a crate::packet_observation::Observation,
        original: crate::packet_observation::ObserverId,
    ) -> Result<PacketConnectionGuard<'a>> {
        self.packet_connection(observation, Some(original))
    }
    #[track_caller]
    fn packet_connection<'a>(
        &'a self,
        observation: &'a crate::packet_observation::Observation,
        original: Option<crate::packet_observation::ObserverId>,
    ) -> Result<PacketConnectionGuard<'a>> {
        #[cfg(feature = "test-support")]
        crate::packet_policy_probe::note_sql();
        #[cfg(feature = "test-support")]
        crate::native_handoff_pilot_for_test::taken_by(std::panic::Location::caller());
        let owner = self.runtime_ownership.permit(&self.path)?;
        let connect = || self.packet_connections.connection(observation, original);
        // A recording attempt keeps the release of these exact observer slots.
        let connection = native_work::recheck(
            connect(),
            self.packet_connections.claim_released(),
            &connect,
        )?;
        if let Some(owner) = &owner {
            owner.check(&self.path)?;
        }
        let facts = crate::authority_facts::Interval::begin(&connection, owner.as_ref());
        Ok(PacketConnectionGuard {
            _facts: facts,
            connection,
            _owner: owner,
            _timing: SqlCustodyTiming::capture(),
        })
    }
    /// Register one bounded component hint, never an authorization grant.
    pub fn register_runtime_retirement(
        &self,
        signal: &Arc<dyn RuntimeRetirementSignal>,
    ) -> Result<()> {
        let owner = self.require_runtime_owner()?;
        let mut signals = owner
            .retirement_signals
            .lock()
            .map_err(|_| Error::storage())?;
        signals.retain(|s| s.strong_count() > 0);
        if !owner.current() {
            signal.retire();
            return Err(Error::forbidden());
        }
        if signals.len() >= 64 {
            return Err(Error::new(
                "capacity-exceeded",
                "Runtime lifetime component capacity exceeded",
            ));
        }
        signals.push(Arc::downgrade(signal));
        drop(signals);
        if !owner.current() {
            signal.retire();
            return Err(Error::forbidden());
        }
        Ok(())
    }
    /// Register one bounded wake hint, never an authorization grant.
    pub fn register_store_changes(&self, signal: &Arc<dyn StoreChangeSignal>) -> Result<()> {
        let owner = self.require_runtime_owner()?;
        let mut signals = owner.change_signals.lock().map_err(|_| Error::storage())?;
        signals.retain(|s| s.strong_count() > 0);
        if signals.len() >= 64 {
            return Err(Error::new(
                "capacity-exceeded",
                "Store change component capacity exceeded",
            ));
        }
        signals.push(Arc::downgrade(signal));
        Ok(())
    }
    /// A command already owns its exact file proof. Pin its actual exclusive
    /// scopes to this SQL unit; row triggers reject any uncovered mutation.
    pub(crate) fn connection_with_authority(
        &self,
        proof: &Arc<crate::AuthorityGuardSet>,
    ) -> Result<ConnectionGuard<'_>> {
        if !self.authority_covers(proof, &[]) {
            return Err(Error::forbidden());
        }
        let connection = self.connection()?;
        let writes = proof.held_write_scopes();
        if !writes.is_empty() {
            connection.bind_mutation_authority(self, proof, &writes)?;
        }
        Ok(connection)
    }
    #[track_caller]
    pub(crate) fn connection(&self) -> Result<ConnectionGuard<'_>> {
        self.connection_with_owner(self.runtime_ownership.permit(&self.path)?)
    }
    /// Local bookkeeping still needs the actual installation lease, even where
    /// the schema does not require a writer for an existing authority subject.
    #[track_caller]
    pub(crate) fn connection_for_local_mutation(&self) -> Result<ConnectionGuard<'_>> {
        let owner = match self.runtime_ownership.permit(&self.path)? {
            Some(owner) => owner,
            None => InstallationOwnership::for_store(&self.path)?,
        };
        self.connection_with_owner(Some(owner))
    }
    #[track_caller]
    fn connection_with_owner(
        &self,
        owner: Option<Arc<InstallationOwnership>>,
    ) -> Result<ConnectionGuard<'_>> {
        #[cfg(feature = "test-support")]
        crate::packet_policy_probe::note_sql();
        #[cfg(feature = "test-support")]
        crate::native_handoff_pilot_for_test::taken_by(std::panic::Location::caller());
        let connection = self.connection.lock().map_err(|_| Error::storage())?;
        let timing = SqlCustodyTiming::capture();
        // Retirement can happen while this caller is waiting for SQLite.
        if let Some(owner) = &owner {
            owner.check(&self.path)?;
        }
        let writer = self
            .authority_writer_boundary
            .enter(&connection, owner.as_ref())?;
        if let Some(owner) = &owner {
            self.ensure_authority_projection(&connection, owner)?;
        }
        let facts = crate::authority_facts::Interval::writer(
            &connection,
            owner.as_ref(),
            &self.authority_writer_boundary,
        );
        Ok(ConnectionGuard {
            _facts: facts,
            writer,
            store: self,
            connection,
            _released: crate::wake::Released(self.sql_released.clone()),
            _owner: owner,
            immediate: false,
            _timing: timing,
        })
    }
    /// Packet policy cannot queue on either this process's SQL mutex or another
    /// process's SQLite transaction. Keep the temporary zero busy timeout inside
    /// the same owned mutex and restore the ordinary timeout on every exit.
    #[track_caller]
    pub(crate) fn try_connection(&self) -> Result<ConnectionGuard<'_>> {
        #[cfg(feature = "test-support")]
        crate::packet_policy_probe::note_sql();
        #[cfg(feature = "test-support")]
        crate::native_handoff_pilot_for_test::taken_by(std::panic::Location::caller());
        let owner = self.runtime_ownership.permit(&self.path)?;
        let lock = || {
            self.connection.try_lock().map_err(|error| match error {
                std::sync::TryLockError::WouldBlock => {
                    Error::new("authority-busy", "Current state is busy")
                }
                std::sync::TryLockError::Poisoned(_) => Error::storage(),
            })
        };
        // A recording attempt keeps the release of exactly this mutex.
        let connection = native_work::recheck(lock(), &self.sql_released, &lock)?;
        let timing = SqlCustodyTiming::capture();
        if let Some(owner) = &owner {
            owner.check(&self.path)?;
        }
        connection
            .busy_timeout(std::time::Duration::ZERO)
            .map_err(|_| Error::storage())?;
        let writer = self
            .authority_writer_boundary
            .enter(&connection, owner.as_ref())?;
        if let Some(owner) = &owner {
            self.ensure_authority_projection(&connection, owner)?;
        }
        let facts = crate::authority_facts::Interval::writer(
            &connection,
            owner.as_ref(),
            &self.authority_writer_boundary,
        );
        Ok(ConnectionGuard {
            _facts: facts,
            writer,
            store: self,
            connection,
            _released: crate::wake::Released(self.sql_released.clone()),
            _owner: owner,
            immediate: true,
            _timing: timing,
        })
    }
    /// Owned metadata work may wait briefly for the in-process SQL reader,
    /// without inheriting SQLite's ordinary busy timeout or renewing custody.
    pub(crate) fn try_connection_with_wait(
        &self,
        wait: &crate::AuthorityWait,
    ) -> Result<ConnectionGuard<'_>> {
        #[cfg(feature = "test-support")]
        crate::packet_policy_probe::note_sql();
        #[cfg(feature = "test-support")]
        crate::native_handoff_pilot_for_test::taken_by(std::panic::Location::caller());
        let mut turn = crate::wake::Turn::new(&self.sql_released);
        loop {
            wait.check()?;
            let seen = self.sql_released.seen();
            match self.try_connection() {
                Ok(connection) => {
                    turn.taken();
                    wait.check()?;
                    return Ok(connection);
                }
                Err(error) if error.code == "authority-busy" => {
                    #[cfg(test)]
                    crate::authority_admission::observe_primary_sql_wait();
                    // Only this process locks this connection; its guard
                    // notifies on release.
                    wait.block_turn(&self.sql_released, seen, &mut turn)?;
                }
                Err(error) => return Err(error),
            }
        }
    }
    /// A local administrative Get may observe an already mounted
    /// installation through a query-only connection. Do not attach that
    /// owner to the administrative command handle or initiate recovery.
    pub(crate) fn inspect_installed_operation<T>(
        &self,
        read: impl FnOnce(&rusqlite::Connection) -> Result<T>,
    ) -> Result<Option<T>> {
        if !matches!(self.runtime_ownership, Binding::Administration) {
            return Ok(None);
        }
        let owner = owners()
            .lock()
            .map_err(|_| Error::storage())?
            .get(&fingerprint(&self.path)?)
            .and_then(Weak::upgrade);
        let Some(owner) = owner.filter(|o| o.session_writer.get().is_some()) else {
            return Ok(None);
        };
        if owner.epoch != self.runtime_epoch {
            return Err(Error::forbidden());
        }
        owner.check(&self.path)?;
        let c = crate::database::Database::file(&self.path)
            .bind_session_owner(Some(&owner))
            .reader(authority_fences::DEFAULT_WAIT)?;
        let _facts =
            crate::authority_facts::Interval::begin(&c, Some(&owner)).ok_or_else(Error::storage)?;
        let value = read(&c)?;
        owner.check(&self.path)?;
        Ok(Some(value))
    }

    pub(crate) fn checked_runtime_owner(&self) -> Result<CheckedRuntimeOwner<'_>> {
        Ok(CheckedRuntimeOwner {
            store: self,
            owner: self.require_runtime_owner()?,
        })
    }
    /// The installation ownership this Store opened itself (initialize or
    /// open with no running server), for a writer that runs beside this
    /// Store with no server, such as offline connect-durable provisioning.
    /// Holding the returned value keeps the installation's lock. Refused with
    /// `installation-busy` when a server holds the installation: this
    /// Store borrows a server's ownership, or joined one in this process, or
    /// (another process) could not have opened at all.
    pub fn hold_installation_offline(&self) -> Result<OfflineInstallation> {
        match &self.runtime_ownership {
            Binding::Owned(owner) if !owner.exclusive => {
                owner.check(&self.path)?;
                if owner.offline_writer_claimed.swap(true, Ordering::AcqRel) {
                    return Err(busy());
                }
                Ok(OfflineInstallation(owner.clone()))
            }
            _ => Err(busy()),
        }
    }
    /// Notify the existing installation after the owner published the confirmed
    /// revision. This path cannot acquire authority, reopen a file or read SQL.
    pub fn announce_runtime_operation(
        &self,
        owner_id: &str,
        operation_id: &str,
        record_id: &str,
        state: &str,
        revision: u64,
        progress: bool,
    ) {
        if !(matches!(
            state,
            "ready" | "committing" | "completed" | "failed" | "cancelled" | "unknown"
        ) || (state == "preparing" && progress))
        {
            return;
        }
        let owner = match &self.runtime_ownership {
            Binding::Administration => return,
            Binding::Owned(owner) => owner.clone(),
            Binding::Runtime(owner) => {
                let Some(owner) = owner.upgrade() else { return };
                owner
            }
        };
        if owner.retired.load(Ordering::Acquire) {
            return;
        }
        let change = StoreChange::Operation(crate::OperationStateChange {
            owner_id: owner_id.to_owned(),
            operation_id: operation_id.to_owned(),
            record_id: record_id.to_owned(),
            state: state.to_owned(),
            revision,
            conversation_id: None,
            session_id: None,
            progress,
        });
        owner.store_changed(&[change], false, &[]);
    }

    pub(crate) fn require_runtime_owner(&self) -> Result<Arc<InstallationOwnership>> {
        self.runtime_ownership
            .permit(&self.path)?
            .ok_or_else(Error::forbidden)
    }
}

/// A single offline writer across all handles that joined the same
/// installation. The kernel lock remains held until its worker closes.
pub struct OfflineInstallation(Arc<InstallationOwnership>);

impl Drop for OfflineInstallation {
    fn drop(&mut self) {
        self.0
            .offline_writer_claimed
            .store(false, Ordering::Release);
    }
}

#[cfg(test)]
mod tests;

/// One provider message worker owns recovery and dispatch for this runtime.
/// In-flight transports retain this role after a cancelled worker is retired.
pub struct ProviderWorkerOwnership {
    owner: Arc<InstallationOwnership>,
    retired: AtomicBool,
    ended: tokio_util::sync::CancellationToken,
}
impl ProviderWorkerOwnership {
    pub fn retire(&self) {
        self.retired.store(true, Ordering::Release);
        self.ended.cancel();
    }
    /// Cancelled when this role or its installation owner retires.
    pub(crate) fn ended(&self) -> tokio_util::sync::CancellationToken {
        self.ended.clone()
    }
    pub(crate) fn current(&self) -> bool {
        !self.retired.load(Ordering::Acquire) && !self.owner.retired.load(Ordering::Acquire)
    }
}
impl std::fmt::Debug for ProviderWorkerOwnership {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ProviderWorkerOwnership(redacted)")
    }
}
impl Store {
    pub fn acquire_provider_worker(&self) -> Result<Arc<ProviderWorkerOwnership>> {
        let owner = self.require_runtime_owner()?;
        let mut slot = owner.provider_worker.lock().map_err(|_| Error::storage())?;
        if slot.as_ref().and_then(Weak::upgrade).is_some() {
            return Err(Error::new(
                "runtime-role-busy",
                "Provider message worker still owns pending work",
            ));
        }
        let role = Arc::new(ProviderWorkerOwnership {
            owner: owner.clone(),
            retired: AtomicBool::new(false),
            ended: owner.ended.child_token(),
        });
        *slot = Some(Arc::downgrade(&role));
        Ok(role)
    }
    pub(crate) fn require_provider_worker(&self, role: &ProviderWorkerOwnership) -> Result<()> {
        let owner = self.require_runtime_owner()?;
        if !Arc::ptr_eq(&owner, &role.owner) || !role.current() {
            return Err(Error::forbidden());
        }
        Ok(())
    }
}
