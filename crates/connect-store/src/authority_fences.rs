//! Cooperative, owned cross-process authority fences. No SQLite mutex is held
//! while waiting or across a handler/network await. Locks are advisory: every
//! supported Store authority writer must participate in this protocol.
mod bounded_unlock;
mod diagnostics;
#[cfg(any(target_os = "macos", target_os = "linux"))]
pub(crate) mod media_unlock;
#[cfg(any(target_os = "macos", target_os = "linux"))]
pub(crate) mod media_wake;
#[cfg(any(test, feature = "test-support"))]
mod raw_probe;
use arc_swap::ArcSwap;
use connect_protocol::{Error, Result};
use diagnostics::{Admission, ImmediateBusy};
use fs2::FileExt;
use hmac::{Hmac, Mac};
use sha2::Sha256;
use std::{
    collections::BTreeMap,
    fs::{self, File, OpenOptions},
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc, Mutex, OnceLock, RwLock, Weak,
    },
    time::{Duration, Instant},
};

const MAX_SCOPES: usize = 1024;
const MAX_FILE_IDENTITIES: usize = 128;
const READER_SHARDS: usize = 16;
const IMMEDIATE_READER_PUBLICATION_ATTEMPTS: usize = 8;
const MAX_WAIT: Duration = Duration::from_secs(30);
pub(crate) const DEFAULT_WAIT: Duration = Duration::from_secs(2);
pub(crate) fn validate_path(path: &Path) -> Result<PathBuf> {
    let canonical = fs::canonicalize(path).map_err(|_| Error::storage())?;
    fingerprint(&canonical)?;
    Ok(canonical)
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Kind {
    Identity,
    Conversation,
    Record,
    Connection,
}
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum AuthorityMode {
    Read,
    Write,
}
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct AuthorityScope {
    kind: Kind,
    id: String,
    mode: AuthorityMode,
}
impl AuthorityScope {
    /// Pure projections retain the same source identity without claiming the
    /// metadata write footprint used by operation recovery/mutation.
    pub(crate) fn read_scope(&self) -> Self {
        Self {
            kind: self.kind,
            id: self.id.clone(),
            mode: AuthorityMode::Read,
        }
    }
    pub(crate) fn diagnostic_class(&self) -> &'static str {
        match self.kind {
            Kind::Identity => "identity",
            Kind::Conversation => "conversation",
            Kind::Record => "record",
            Kind::Connection => "connection",
        }
    }
    pub(crate) fn write_scope(&self) -> Self {
        Self {
            kind: self.kind,
            id: self.id.clone(),
            mode: AuthorityMode::Write,
        }
    }
    pub(crate) fn merged(scopes: &[Self]) -> Result<Vec<Self>> {
        let mut ordered = BTreeMap::new();
        for scope in scopes {
            ordered
                .entry((scope.kind, scope.id.clone()))
                .and_modify(|mode| *mode = std::cmp::max(*mode, scope.mode))
                .or_insert(scope.mode);
            if ordered.len() > MAX_SCOPES {
                return Err(Error::new(
                    "capacity-exceeded",
                    "Authority scope capacity exceeded",
                ));
            }
        }
        Ok(ordered
            .into_iter()
            .map(|((kind, id), mode)| Self { kind, id, mode })
            .collect())
    }
    pub fn identity(id: &str, mode: AuthorityMode) -> Result<Self> {
        Self::new(Kind::Identity, id, mode)
    }
    pub fn conversation(id: &str, mode: AuthorityMode) -> Result<Self> {
        Self::new(Kind::Conversation, id, mode)
    }
    pub(crate) fn record(id: &str, mode: AuthorityMode) -> Result<Self> {
        Self::new(Kind::Record, id, mode)
    }
    /// Logical Connection dependency, distinct from runtime and Record identities.
    pub(crate) fn connection(id: &str, mode: AuthorityMode) -> Result<Self> {
        Self::new(Kind::Connection, id, mode)
    }
    fn new(kind: Kind, id: &str, mode: AuthorityMode) -> Result<Self> {
        if id.is_empty()
            || id.len() > 128
            || !id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"._~-".contains(&b))
        {
            return Err(Error::new("invalid-request", "Invalid authority scope"));
        }
        Ok(Self {
            kind,
            id: id.into(),
            mode,
        })
    }
}
impl std::fmt::Debug for AuthorityScope {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("AuthorityScope(redacted)")
    }
}

#[derive(Clone)]
pub struct AuthorityWait {
    deadline: Instant,
    cancelled: Arc<AtomicBool>,
    /// Signals this wait is blocked on, so `cancel` can wake it.
    parked: Arc<std::sync::Mutex<Vec<Arc<crate::wake::Signal>>>>,
    kernel_release: bool,
    projection_diagnostic: bool,
    #[cfg(feature = "test-support")]
    read_wait_signal: Option<Arc<ReadWaitSignal>>,
}
#[cfg(feature = "test-support")]
pub(crate) struct ReadWaitSignal(std::sync::Mutex<Option<std::sync::mpsc::Sender<()>>>);
#[cfg(feature = "test-support")]
impl ReadWaitSignal {
    pub(crate) fn new(signal: std::sync::mpsc::Sender<()>) -> Self {
        Self(std::sync::Mutex::new(Some(signal)))
    }
    fn notify(&self) {
        if let Ok(mut signal) = self.0.lock() {
            if let Some(signal) = signal.take() {
                let _ = signal.send(());
            }
        }
    }
}
impl AuthorityWait {
    pub fn new(timeout: Duration) -> Self {
        Self {
            deadline: Instant::now() + timeout.min(MAX_WAIT),
            cancelled: Arc::new(AtomicBool::new(false)),
            parked: Arc::default(),
            kernel_release: false,
            projection_diagnostic: false,
            #[cfg(feature = "test-support")]
            read_wait_signal: None,
        }
    }
    #[cfg(feature = "test-support")]
    pub(crate) fn with_read_wait_signal(&self, signal: Arc<ReadWaitSignal>) -> Self {
        let mut wait = self.clone();
        wait.read_wait_signal = Some(signal);
        wait
    }
    /// Narrow the same wait/cancellation owner; never renew its deadline.
    pub(crate) fn bounded(&self, timeout: Duration) -> Self {
        Self {
            deadline: self
                .deadline
                .min(Instant::now().checked_add(timeout).unwrap_or(self.deadline)),
            cancelled: self.cancelled.clone(),
            parked: self.parked.clone(),
            kernel_release: self.kernel_release,
            projection_diagnostic: self.projection_diagnostic,
            #[cfg(feature = "test-support")]
            read_wait_signal: self.read_wait_signal.clone(),
        }
    }
    /// Contended movement admissions wait for the actual kernel lock or the
    /// caller's original cancellation/deadline, including across processes.
    pub(crate) fn on_unlock(mut self) -> Self {
        self.kernel_release = false;
        self
    }
    pub(crate) fn observe_projection(mut self) -> Self {
        self.projection_diagnostic = true;
        self
    }
    /// Test helper for controlled contention at the original deadline.
    #[cfg(test)]
    pub(crate) fn pause(&self) -> Result<()> {
        self.check()?;
        std::thread::sleep(
            Duration::from_millis(2).min(self.deadline.saturating_duration_since(Instant::now())),
        );
        self.check()
    }
    /// After a busy nonblocking attempt: block until `signal` reports a
    /// release after `seen`, this wait is cancelled, or its deadline passes
    /// and the call becomes busy. Kernel waiters report their own release.
    #[track_caller]
    pub(crate) fn block(&self, signal: &Arc<crate::wake::Signal>, seen: u64) -> Result<()> {
        self.block_with(signal, seen, |until, stop| {
            signal.wait_past(seen, until, stop)
        })
    }
    /// The same in line for the exclusive guard that `signal` reports.
    #[track_caller]
    pub(crate) fn block_turn(
        &self,
        signal: &Arc<crate::wake::Signal>,
        seen: u64,
        turn: &mut crate::wake::Turn<'_>,
    ) -> Result<()> {
        self.block_with(signal, seen, |until, stop| {
            turn.wait_past(seen, until, stop)
        })
    }
    #[track_caller]
    fn block_with(
        &self,
        signal: &Arc<crate::wake::Signal>,
        seen: u64,
        park: impl FnOnce(Instant, &dyn Fn() -> bool),
    ) -> Result<()> {
        self.check()?;
        #[cfg(feature = "test-support")]
        let began = Instant::now();
        if let Ok(mut parked) = self.parked.lock() {
            parked.push(signal.clone());
        }
        park(self.deadline, &|| self.cancelled.load(Ordering::Acquire));
        if let Ok(mut parked) = self.parked.lock() {
            if let Some(index) = parked.iter().position(|one| Arc::ptr_eq(one, signal)) {
                parked.swap_remove(index);
            }
        }
        #[cfg(feature = "test-support")]
        crate::native_handoff_pilot_for_test::observe_wait(
            std::panic::Location::caller(),
            began.elapsed(),
        );
        let result = self.check();
        if result
            .as_ref()
            .is_err_and(|error| error.code == "authority-busy")
        {
            // A recording attempt keeps this exact release past the deadline.
            crate::installation_ownership::native_work_expired(signal, seen);
        }
        result
    }
    pub fn cancel(&self) {
        self.cancelled.store(true, Ordering::Release);
        let parked = self.parked.lock().map(|parked| parked.clone());
        for signal in parked.into_iter().flatten() {
            signal.notify();
        }
    }
    pub fn cancel_on_drop(&self) -> CancelAuthorityWait {
        CancelAuthorityWait(self.clone())
    }
    pub(crate) fn check(&self) -> Result<()> {
        if self.cancelled.load(Ordering::Acquire) {
            return Err(Error::new("cancelled", "Authority admission cancelled"));
        }
        if Instant::now() >= self.deadline {
            return Err(Error::new(
                "authority-busy",
                "Current authority is busy; retry the same logical operation",
            ));
        }
        Ok(())
    }
}
pub struct CancelAuthorityWait(AuthorityWait);
impl Drop for CancelAuthorityWait {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

enum Held {
    Read {
        _resource: Arc<LockFile>,
    },
    // Release resource before admission, so a new reader cannot pass a writer
    // whose exclusive resource lock has not yet been released.
    Write {
        _resource: LockFile,
        _admission: LockFile,
    },
}
#[derive(Clone, Copy, PartialEq, Eq)]
struct LockFileIdentity {
    device: u64,
    inode: u64,
}
#[cfg(test)]
type FileIdentityProbe = Arc<dyn Fn(&str, u8) + Send + Sync>;

struct RememberedLockFile {
    identity: LockFileIdentity,
    // Eviction order only. This is neither a descriptor nor an authority grant.
    last_opened: AtomicU64,
}
// One owned open description. The final owner unlocks and closes it immediately;
// only live readers may share it through the weak reader registry.
struct LockFile {
    file: File,
    name: String,
    waits: Arc<LockWaits>,
    /// Set once the lock is held. A refused description releases nothing.
    held: std::sync::atomic::AtomicBool,
}
impl LockFile {
    fn acquired(&self) {
        self.held.store(true, Ordering::Release);
    }
    fn file(&self) -> &File {
        &self.file
    }
    /// A bounded wait on this description was given up while its helper may
    /// still obtain the lock. Whoever closes the lock last reports it.
    fn abandoned(&self) -> (Arc<LockWaits>, String) {
        self.acquired();
        (self.waits.clone(), self.name.clone())
    }
}
impl Drop for LockFile {
    fn drop(&mut self) {
        // The File field closes even if explicit unlock fails. No idle owner,
        // background task or later request is needed to release this descriptor.
        let _ = FileExt::unlock(&self.file);
        if self.held.load(Ordering::Acquire) {
            self.waits.released(&self.name);
        }
    }
}

/// Attempts refused by one exact lock file wait for that file's release. A
/// refused attempt also takes and drops other locks; those must not wake an
/// attempt that a different holder keeps out.
#[derive(Default)]
struct LockWaits {
    live: std::sync::atomic::AtomicUsize,
    signals: Mutex<BTreeMap<String, Weak<crate::wake::Signal>>>,
}
impl LockWaits {
    fn signals(&self) -> std::sync::MutexGuard<'_, BTreeMap<String, Weak<crate::wake::Signal>>> {
        self.signals
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
    /// The caller tries the lock again after this. A holder that unlocks
    /// after that try sees the count and notifies.
    fn signal(&self, name: &str) -> Arc<crate::wake::Signal> {
        let mut signals = self.signals();
        signals.retain(|_, signal| signal.strong_count() > 0);
        let signal = signals
            .get(name)
            .and_then(Weak::upgrade)
            .unwrap_or_else(crate::wake::Signal::new);
        signals.insert(name.into(), Arc::downgrade(&signal));
        self.live.store(signals.len(), Ordering::SeqCst);
        signal
    }
    /// The signal of `name` if somebody keeps it.
    fn waited(&self, name: &str) -> Option<Arc<crate::wake::Signal>> {
        self.signals().get(name).and_then(Weak::upgrade)
    }
    /// Whether some lock's waiters keep this signal.
    fn names(&self, signal: &Arc<crate::wake::Signal>) -> bool {
        self.signals()
            .values()
            .any(|one| std::ptr::eq(one.as_ptr(), Arc::as_ptr(signal)))
    }
    fn released(&self, name: &str) {
        if self.live.load(Ordering::SeqCst) == 0 {
            return;
        }
        let signal = {
            let mut signals = self.signals();
            signals.retain(|_, signal| signal.strong_count() > 0);
            self.live.store(signals.len(), Ordering::SeqCst);
            signals.get(name).and_then(Weak::upgrade)
        };
        if let Some(signal) = signal {
            signal.notify();
        }
    }
}

/// What kept an immediate admission out.
pub(crate) enum Refused {
    Lock(String),
    /// The in-process file identity map.
    Identities,
    /// Other readers published first. Nothing is held.
    Publication,
}
impl Refused {
    fn by(diagnostic: &mut Admission) -> Option<Self> {
        diagnostic.immediate_cause().and_then(|cause| match cause {
            ImmediateBusy::KernelAdmission | ImmediateBusy::KernelResource => {
                diagnostic.refused_lock.take().map(Self::Lock)
            }
            ImmediateBusy::IdentityLookup | ImmediateBusy::IdentityPublication => {
                Some(Self::Identities)
            }
            ImmediateBusy::ReaderRegistry => Some(Self::Publication),
        })
    }
}
pub struct AuthorityGuardSet {
    scopes: BTreeMap<(Kind, String), AuthorityMode>,
    _held: Vec<Held>,
    // Wakes this process's waiters once the file guards above are released.
    _released: crate::wake::Released,
    // Report only after the original file guards have been released. Disabled
    // in normal operation; this owns no resource, permission or extra reader.
    _timing: Option<AuthorityTiming>,
    // Ends notification only after original resource guards have released.
    _media_writers: Vec<crate::media_authorization::WriterNotice>,
    #[cfg(any(target_os = "macos", target_os = "linux"))]
    _external_writer: Option<media_wake::Intent>,
    // Drop the last Manager after all of this guard's file owners.
    manager: Arc<Manager>,
}
struct AuthorityTiming {
    started: Instant,
    caller: &'static std::panic::Location<'static>,
    admission: Option<std::backtrace::Backtrace>,
}
impl AuthorityTiming {
    #[track_caller]
    fn capture(waited: bool) -> Option<Self> {
        let stacks =
            tracing::enabled!(target: "connect_store::authority_lifetime", tracing::Level::DEBUG);
        let holds =
            tracing::enabled!(target: "connect_store::authority_hold", tracing::Level::DEBUG);
        if stacks || holds || diagnostics::enabled_hold() {
            Some(Self {
                started: Instant::now(),
                caller: std::panic::Location::caller(),
                // Packet admission must not unwind a stack on every frame.
                admission: (waited && stacks).then(std::backtrace::Backtrace::force_capture),
            })
        } else {
            None
        }
    }
}
impl Drop for AuthorityTiming {
    fn drop(&mut self) {
        diagnostics::released(self.started, self.caller);
        let elapsed_us = self.started.elapsed().as_micros() as u64;
        if elapsed_us >= 1_000 {
            tracing::debug!(target: "connect_store::authority_hold", elapsed_us,
                file=self.caller.file(), line=self.caller.line(), "Authority interval released");
        }
        let elapsed_ms = elapsed_us / 1_000;
        if elapsed_ms >= 100 {
            tracing::debug!(target: "connect_store::authority_lifetime", elapsed_ms,
                file=self.caller.file(), line=self.caller.line(),
                admission=?self.admission, "Long authority interval released");
        }
    }
}
impl AuthorityGuardSet {
    pub(crate) fn identity_ids(&self) -> impl Iterator<Item = &str> {
        self.scopes
            .keys()
            .filter_map(|(kind, id)| (*kind == Kind::Identity).then_some(id.as_str()))
    }

    pub(crate) fn conversation_ids(&self) -> impl Iterator<Item = &str> {
        self.scopes
            .keys()
            .filter_map(|(kind, id)| (*kind == Kind::Conversation).then_some(id.as_str()))
    }

    /// Metadata for a fresh admission, never a conversion of this proof.
    /// The caller must acquire the entire returned footprint independently.
    pub(crate) fn read_scopes(&self) -> Vec<AuthorityScope> {
        self.scopes
            .keys()
            .map(|(kind, id)| AuthorityScope {
                kind: *kind,
                id: id.clone(),
                mode: AuthorityMode::Read,
            })
            .collect()
    }
    pub(crate) fn snapshot_read_scopes(&self) -> Result<Vec<AuthorityScope>> {
        if self
            .scopes
            .values()
            .any(|mode| *mode != AuthorityMode::Read)
        {
            return Err(Error::forbidden());
        }
        Ok(self
            .scopes
            .iter()
            .map(|((kind, id), mode)| AuthorityScope {
                kind: *kind,
                id: id.clone(),
                mode: *mode,
            })
            .collect())
    }
    pub(crate) fn covers_original_interval(&self, original: &Self) -> bool {
        Arc::ptr_eq(&self.manager, &original.manager)
            && original.scopes.iter().all(|(key, mode)| {
                self.scopes
                    .get(key)
                    .is_some_and(|current| *current >= *mode)
            })
    }
    /// Actual exclusive scopes already held by this proof, never an upgrade.
    pub(crate) fn held_write_scopes(&self) -> Vec<AuthorityScope> {
        self.scopes
            .iter()
            .filter_map(|((kind, id), mode)| {
                (*mode == AuthorityMode::Write).then(|| AuthorityScope {
                    kind: *kind,
                    id: id.clone(),
                    mode: AuthorityMode::Write,
                })
            })
            .collect()
    }
    /// Complete original footprint converted for a fresh mutation admission.
    /// This returns scopes only; it neither upgrades nor retains this reader.
    pub(crate) fn mutation_scopes(&self) -> Vec<AuthorityScope> {
        self.scopes
            .keys()
            .map(|(kind, id)| AuthorityScope {
                kind: *kind,
                id: id.clone(),
                mode: AuthorityMode::Write,
            })
            .collect()
    }
    /// Validate reuse without reacquiring a fair reader behind a queued writer.
    pub fn covers(&self, scopes: &[AuthorityScope]) -> bool {
        scopes.iter().all(|scope| {
            self.scopes
                .get(&(scope.kind, scope.id.clone()))
                .is_some_and(|mode| *mode >= scope.mode)
        })
    }
}
impl std::fmt::Debug for AuthorityGuardSet {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AuthorityGuardSet")
            .field("scopes", &self.scopes.len())
            .finish_non_exhaustive()
    }
}

type Readers = ArcSwap<BTreeMap<String, Weak<LockFile>>>;

pub(crate) struct Manager {
    /// Notified after any guard set of this process released its files.
    released: Arc<crate::wake::Signal>,
    lock_waits: Arc<LockWaits>,
    database: PathBuf,
    directory: PathBuf,
    _ephemeral_directory: Option<tempfile::TempDir>,
    secret: Vec<u8>,
    fingerprint: (u64, u64, u32),
    copy: String,
    state_identity: String,
    /// Since when this copy takes the incoming calls of the provider account.
    /// None in a copy that no operator told to take over.
    provider_account_since: Option<i64>,
    media_snapshots: Mutex<Weak<crate::media_authorization::Registry>>,
    // One bounded set of unlock observers survives registry handover.
    #[cfg(any(target_os = "macos", target_os = "linux"))]
    pub(crate) media_unlocks: Arc<media_unlock::Unlocks>,
    // Bounded namespace metadata only: never a file, lock, reader or grant.
    names: Mutex<BTreeMap<(Kind, String), String>>,
    // Warm admission loads only its own weak metadata snapshot. Cold readers
    // publish a new shard without excluding any existing reader or writer.
    readers: [Readers; READER_SHARDS],
    // Bounded inode knowledge preserves path-replacement refusal without FDs.
    file_identities: crate::wake::NotifyingRwLock<BTreeMap<String, RememberedLockFile>>,
    file_identity_epoch: Instant,
    #[cfg(test)]
    file_identity_probe: Mutex<Option<FileIdentityProbe>>,
    #[cfg(test)]
    admission_attempts: std::sync::atomic::AtomicU64,
}
/// Who keeps the requests to media readers when an immediate admission of a
/// writer is refused. Without one they end with the attempt.
enum Requests<'a> {
    /// Only the request for the refused Conversation.
    Assistant(&'a mut Option<crate::media_authorization::WriterNotice>),
    /// Every request up to and including the refused scope.
    Waiting(&'a mut Vec<crate::media_authorization::WriterNotice>),
}
impl Manager {
    pub(crate) fn native_recovery_release(&self) -> event_listener::EventListener {
        self.released.listen()
    }
    /// Notified after any guard set of this process released its files.
    pub(crate) fn release_signal(&self) -> &Arc<crate::wake::Signal> {
        &self.released
    }

    pub(crate) fn media_snapshot_registry(
        self: &Arc<Self>,
    ) -> Result<Arc<crate::media_authorization::Registry>> {
        let mut saved = self.media_snapshots.lock().map_err(|_| Error::storage())?;
        if let Some(registry) = saved.upgrade().filter(|registry| !registry.stopped()) {
            return Ok(registry);
        }
        // The manager never strongly owns the registry. Its probe holds only
        // a weak manager, avoiding a manager/worker/snapshot ownership cycle.
        let manager = Arc::downgrade(self);
        let registry = crate::media_authorization::Registry::new_with_probe(
            Some(manager.clone()),
            self.file_identities.poisoned.clone(),
            move |scopes| {
                let manager = manager.upgrade().ok_or_else(Error::forbidden)?;
                manager.observe_external_scope_probe(scopes)
            },
        );
        *saved = Arc::downgrade(&registry);
        Ok(registry)
    }
    pub(crate) fn open(
        path: &Path,
        secret: &str,
        copy: &str,
        (account, since): (&str, i64),
        ephemeral: bool,
    ) -> Result<Arc<Self>> {
        if copy.is_empty() {
            return Err(Error::storage());
        }
        static MANAGERS: OnceLock<Mutex<BTreeMap<String, Weak<Manager>>>> = OnceLock::new();
        let database = fs::canonicalize(path).map_err(|_| Error::storage())?;
        let fingerprint = fingerprint(&database)?;
        // File identity also unifies spelling/case aliases on case-insensitive
        // volumes. Hard links are refused, so matching identities cannot choose
        // different physical parent directories for their lock namespace.
        let mut identity = Vec::with_capacity(20);
        identity.extend_from_slice(&fingerprint.0.to_be_bytes());
        identity.extend_from_slice(&fingerprint.1.to_be_bytes());
        identity.extend_from_slice(&fingerprint.2.to_be_bytes());
        let name = opaque(secret.as_bytes(), b"namespace", &identity)?;
        let state_identity = effect_identity(secret, fingerprint, copy)?;
        let provider_account_since = (account == state_identity).then_some(since);
        let mut managers = MANAGERS
            .get_or_init(Default::default)
            .lock()
            .map_err(|_| Error::storage())?;
        managers.retain(|_, manager| manager.strong_count() > 0);
        if let Some(manager) = managers.get(&name).and_then(Weak::upgrade) {
            if manager.fingerprint != fingerprint
                || manager.copy != copy
                || manager.provider_account_since != provider_account_since
                || self::fingerprint(&manager.database)? != fingerprint
            {
                return Err(Error::new(
                    "authority-unavailable",
                    "State file changed while an authority owner is active",
                ));
            }
            return Ok(manager);
        }
        if managers.len() >= 1024 {
            return Err(Error::new(
                "capacity-exceeded",
                "Active authority namespace capacity exceeded",
            ));
        }
        let parent = database.parent().ok_or_else(Error::storage)?;
        // Persistent Stores share the stable file namespace across processes.
        // Ephemeral Stores own a private directory for the Manager lifetime,
        // including any guards that legitimately outlive runtime retirement.
        let ephemeral_directory = if ephemeral {
            let mut builder = tempfile::Builder::new();
            builder.prefix(".connect-ephemeral-authority-");
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                builder.permissions(fs::Permissions::from_mode(0o700));
            }
            Some(builder.tempdir_in(parent).map_err(|_| Error::storage())?)
        } else {
            None
        };
        let directory = ephemeral_directory.as_ref().map_or_else(
            || parent.join(format!(".connect-authority-{name}")),
            |directory| directory.path().to_path_buf(),
        );
        create_directory(&directory, fingerprint.2)?;
        let manager = Arc::new(Self {
            released: crate::wake::Signal::new(),
            lock_waits: Arc::default(),
            database,
            copy: copy.into(),
            state_identity,
            provider_account_since,
            media_snapshots: Mutex::new(Weak::new()),
            #[cfg(any(target_os = "macos", target_os = "linux"))]
            media_unlocks: Arc::default(),
            directory,
            _ephemeral_directory: ephemeral_directory,
            secret: secret.as_bytes().to_vec(),
            fingerprint,
            names: Mutex::new(BTreeMap::new()),
            readers: std::array::from_fn(|_| ArcSwap::from_pointee(BTreeMap::new())),
            file_identities: crate::wake::NotifyingRwLock::new(BTreeMap::new()),
            file_identity_epoch: Instant::now(),
            #[cfg(test)]
            file_identity_probe: Mutex::new(None),
            #[cfg(test)]
            admission_attempts: std::sync::atomic::AtomicU64::new(0),
        });
        managers.insert(name, Arc::downgrade(&manager));
        Ok(manager)
    }
    /// Deterministic real metadata exclusion. No kernel Writer or state DML is
    /// fabricated; the watcher runs its actual normal probe while this is held.
    #[cfg(test)]
    pub(crate) fn with_probe_metadata_exclusion_for_test<T>(
        &self,
        scope: &AuthorityScope,
        kind: u8,
        observe: impl FnOnce() -> T,
    ) -> T {
        match kind {
            0 => {
                let _held = self.file_identities.write().unwrap();
                observe()
            }
            1 => {
                // Model an ordinarily evicted metadata entry, retaining all
                // original file descriptions and pathname identity unchanged.
                let name = format!(
                    "{}.admission",
                    self.name(&(scope.kind, scope.id.clone())).unwrap()
                );
                self.file_identities.write().unwrap().remove(&name);
                let _held = self.file_identities.read().unwrap();
                observe()
            }
            _ => panic!("unknown test metadata exclusion"),
        }
    }
    #[cfg(test)]
    pub(crate) fn with_external_probe_writer_for_test<T>(
        &self,
        scope: &AuthorityScope,
        observe: impl FnOnce() -> T,
    ) -> T {
        let name = self.name(&(scope.kind, scope.id.clone())).unwrap();
        let file = self.file(&format!("{name}.admission")).unwrap();
        lock_admission(
            &file,
            AuthorityMode::Write,
            Some((&AuthorityWait::new(Duration::from_secs(1)), None)),
        )
        .unwrap();
        // Same cross-process transport as an administration-only Manager.
        // It identifies no scope and never calls any local WriterNotice.
        #[cfg(any(target_os = "macos", target_os = "linux"))]
        let mut remote = None;
        #[cfg(any(target_os = "macos", target_os = "linux"))]
        media_wake::Intent::reserve(&mut remote, self).unwrap();
        // A distinct actual kernel description, with no local WriterNotice.
        // The resource still has original real Readers, so no DML can follow.
        let result = observe();
        FileExt::unlock(&file).unwrap();
        result
    }
    #[cfg(test)]
    pub(crate) fn replace_probe_namespace_for_test(&self, scope: &AuthorityScope) {
        let name = self.name(&(scope.kind, scope.id.clone())).unwrap();
        let path = self.directory.join(format!("{name}.admission"));
        fs::rename(
            &path,
            self.directory.join(format!("{name}.replaced-for-test")),
        )
        .unwrap();
        let mut options = OpenOptions::new();
        options.read(true).write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        drop(options.open(path).unwrap());
    }
    #[cfg(test)]
    pub(crate) fn poison_probe_metadata_for_test(&self) -> bool {
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _held = self.file_identities.write().unwrap();
            panic!("controlled file-identity metadata poison");
        }))
        .is_err()
    }
    #[cfg(test)]
    pub(crate) fn test_admission_attempts(&self) -> u64 {
        self.admission_attempts.load(Ordering::Relaxed)
    }
    /// The installation that queues or sends an effect: this file and this copy
    /// of its contents. A restart keeps it, a backup or restore does not.
    pub(crate) fn state_identity(&self) -> &str {
        &self.state_identity
    }
    pub(crate) fn provider_account_since(&self) -> Option<i64> {
        self.provider_account_since
    }
    pub(crate) fn owns(&self, guards: &AuthorityGuardSet) -> bool {
        std::ptr::eq(self, Arc::as_ptr(&guards.manager))
    }
    #[track_caller]
    pub(crate) fn acquire(
        self: &Arc<Self>,
        scopes: &[AuthorityScope],
        wait: &AuthorityWait,
    ) -> Result<Arc<AuthorityGuardSet>> {
        self.acquire_with(scopes, Some(wait))
    }
    #[track_caller]
    pub(crate) fn try_acquire(
        self: &Arc<Self>,
        scopes: &[AuthorityScope],
    ) -> Result<Arc<AuthorityGuardSet>> {
        self.acquire_with(scopes, None)
    }
    /// The same immediate admission, with what refused it.
    #[track_caller]
    pub(crate) fn try_acquire_refused(
        self: &Arc<Self>,
        scopes: &[AuthorityScope],
    ) -> (Result<Arc<AuthorityGuardSet>>, Option<Refused>) {
        self.try_acquire_with_notice(scopes, None)
    }

    /// Only a recording retry can retain the existing publication exclusion
    /// when the exact Conversation resource is still in use. No file, admission
    /// lock, authority or SQL handle is transferred to a waiter.
    #[track_caller]
    pub(crate) fn try_acquire_with_notice(
        self: &Arc<Self>,
        scopes: &[AuthorityScope],
        notice: Option<&mut Option<crate::media_authorization::WriterNotice>>,
    ) -> (Result<Arc<AuthorityGuardSet>>, Option<Refused>) {
        let mut diagnostic = Admission::new(None);
        let requests = notice.map(Requests::Assistant);
        let result = self.acquire_with_diagnostic(scopes, None, &mut diagnostic, requests);
        (result, Refused::by(&mut diagnostic))
    }
    /// An immediate admission that stays asked for. Each scope admits a
    /// writer only after media readers let go of it. A refused try would drop
    /// its requests, and a reader that starts just then keeps the scope until
    /// its own renewal. Here the caller keeps the requests of a refused try,
    /// and nothing else: no file, lock, authority or SQL handle.
    #[track_caller]
    pub(crate) fn try_acquire_asking(
        self: &Arc<Self>,
        scopes: &[AuthorityScope],
        requests: &mut Vec<crate::media_authorization::WriterNotice>,
    ) -> (Result<Arc<AuthorityGuardSet>>, Option<Refused>) {
        let mut diagnostic = Admission::new(None);
        let result = self.acquire_with_diagnostic(
            scopes,
            None,
            &mut diagnostic,
            Some(Requests::Waiting(requests)),
        );
        match &result {
            // An assistant reader that comes now waits for this writer once.
            Err(error) if error.code == "authority-busy" => {
                for request in std::mem::take(requests) {
                    requests.push(request.defer_for_retry());
                }
            }
            _ => requests.clear(),
        }
        (result, Refused::by(&mut diagnostic))
    }
    /// The release signal of the entry lock of `scope`, if an attempt waits
    /// for it now.
    pub(crate) fn entry_signal(&self, scope: &AuthorityScope) -> Option<Arc<crate::wake::Signal>> {
        let name = self.name(&(scope.kind, scope.id.clone())).ok()?;
        self.lock_waits.waited(&format!("{name}.admission"))
    }
    /// Whether this is the release signal of one of the locks kept here.
    pub(crate) fn lock_signal(&self, signal: &Arc<crate::wake::Signal>) -> bool {
        Arc::ptr_eq(signal, &self.file_identities.released) || self.lock_waits.names(signal)
    }
    /// The release to wait for. `None` means that nothing is held.
    pub(crate) fn refused_signal(&self, refused: &Refused) -> Option<Arc<crate::wake::Signal>> {
        match refused {
            Refused::Lock(name) => Some(self.lock_waits.signal(name)),
            Refused::Identities => Some(self.file_identities.released.clone()),
            Refused::Publication => None,
        }
    }
    /// An overdue idle policy only requests writes. On contention, keep the
    /// exact failed name. A process-wide release event cannot see metadata
    /// contention, an abandoned partial set or another process unlocking.
    pub(crate) fn try_idle_writer(
        self: &Arc<Self>,
        scopes: &[AuthorityScope],
        pending: &mut Option<AuthorityScope>,
    ) -> Result<Arc<AuthorityGuardSet>> {
        *pending = None;
        let mut diagnostic = Admission::new(None);
        let result = self.acquire_with_diagnostic(scopes, None, &mut diagnostic, None);
        if result.as_ref().is_err_and(|e| e.code == "authority-busy") {
            let selected = AuthorityScope::merged(scopes)?
                .into_iter()
                .nth(diagnostic.completed)
                .filter(|s| s.mode == AuthorityMode::Write)
                .ok_or_else(Error::forbidden)?;
            *pending = Some(selected);
        }
        result
    }

    /// Only the bounded background idle queue may park on a kernel lock.
    /// Take this single name in normal admission/resource order, using the
    /// metadata lock's own release signal and the kernel's real unlock wake.
    /// Never retain a grant across the async handoff or use it to close.
    pub(crate) fn wait_idle_writer(self: &Arc<Self>, scope: AuthorityScope) -> Result<()> {
        if scope.mode != AuthorityMode::Write {
            return Err(Error::forbidden());
        }
        let mut wait = AuthorityWait::new(MAX_WAIT);
        wait.kernel_release = true;
        match self.acquire(&[scope], &wait) {
            // A long-lived holder may release after the admission deadline.
            // The scheduler must still retry under fresh current authority.
            Err(e) if e.code == "authority-busy" => Ok(()),
            other => other.map(drop),
        }
    }

    #[track_caller]
    fn acquire_with(
        self: &Arc<Self>,
        scopes: &[AuthorityScope],
        wait: Option<&AuthorityWait>,
    ) -> Result<Arc<AuthorityGuardSet>> {
        let mut diagnostic = Admission::new(wait);
        self.acquire_with_diagnostic(scopes, wait, &mut diagnostic, None)
    }
    // Observation only: a successful read is dropped before returning. An
    // unavailable metadata map does not prove a kernel Writer is pending.
    fn observe_external_scope_probe(
        self: &Arc<Self>,
        scopes: &[AuthorityScope],
    ) -> Result<crate::media_authorization::ProbeObservation> {
        use crate::media_authorization::ProbeObservation;
        let mut diagnostic = Admission::new(None);
        match self.acquire_with_diagnostic(scopes, None, &mut diagnostic, None) {
            Ok(held) => {
                drop(held);
                Ok(ProbeObservation::Clear)
            }
            Err(error) if error.code == "authority-busy" => match diagnostic.immediate_cause() {
                Some(ImmediateBusy::KernelAdmission | ImmediateBusy::KernelResource) => {
                    Ok(ProbeObservation::Blocked)
                }
                Some(
                    ImmediateBusy::IdentityLookup
                    | ImmediateBusy::IdentityPublication
                    | ImmediateBusy::ReaderRegistry,
                ) => Ok(ProbeObservation::Deferred),
                None => Err(error),
            },
            Err(error) => Err(error),
        }
    }
    #[track_caller]
    fn acquire_with_diagnostic(
        self: &Arc<Self>,
        scopes: &[AuthorityScope],
        wait: Option<&AuthorityWait>,
        diagnostic: &mut Admission,
        requests: Option<Requests<'_>>,
    ) -> Result<Arc<AuthorityGuardSet>> {
        #[cfg(test)]
        self.admission_attempts.fetch_add(1, Ordering::Relaxed);
        if let Some(wait) = wait {
            wait.check()?;
        }
        if scopes.len() > MAX_SCOPES {
            return Err(Error::new(
                "capacity-exceeded",
                "Authority scope capacity exceeded",
            ));
        }
        if fingerprint(&self.database)? != self.fingerprint {
            return Err(Error::new(
                "authority-unavailable",
                "State file changed during authority admission",
            ));
        }
        create_directory(&self.directory, self.fingerprint.2)?;
        let mut ordered = BTreeMap::new();
        for scope in scopes {
            ordered
                .entry((scope.kind, scope.id.clone()))
                .and_modify(|mode| *mode = std::cmp::max(*mode, scope.mode))
                .or_insert(scope.mode);
        }
        diagnostic.total = ordered.len();
        let registry = if ordered.values().any(|mode| *mode == AuthorityMode::Write) {
            self.media_snapshots
                .lock()
                .map_err(|_| Error::storage())?
                .upgrade()
        } else {
            None
        };
        // Drop acquired file guards before their publication exclusions, also
        // when a later scope fails to acquire.
        let mut own = Vec::new();
        let (media_writers, mut assistant) = match requests {
            Some(Requests::Waiting(kept)) => {
                kept.clear();
                (kept, None)
            }
            Some(Requests::Assistant(slot)) => (&mut own, Some(slot)),
            None => (&mut own, None),
        };
        #[cfg(any(target_os = "macos", target_os = "linux"))]
        let mut external_writer = None;
        let mut held = Vec::with_capacity(ordered.len());
        for (key, mode) in &ordered {
            let scope_started = Instant::now();
            diagnostic.scope(key.0, *mode);
            if let Some(wait) = wait {
                wait.check()?;
            }
            diagnostic.stage = "scope-name";
            let name = self.name(key)?;
            diagnostic.stage = "open-admission";
            let admission =
                self.lock_file_with_wait(&format!("{name}.admission"), wait, diagnostic)?;
            diagnostic.stage = "lock-admission";
            lock_admission(
                admission.file(),
                *mode,
                wait.map(|wait| (wait, Some(&admission))),
            )
            .inspect_err(|error| {
                #[cfg(any(target_os = "macos", target_os = "linux"))]
                if wait.is_none() && *mode == AuthorityMode::Read && error.code == "authority-busy"
                {
                    media_unlock::admission(
                        || AuthorityScope {
                            kind: key.0,
                            id: key.1.clone(),
                            mode: *mode,
                        },
                        admission.file(),
                    );
                }
                diagnostic.busy(ImmediateBusy::KernelAdmission, error);
                diagnostic.refused_lock = Some(format!("{name}.admission"));
            })?;
            admission.acquired();
            if *mode == AuthorityMode::Write {
                // Only withdraw this scope after the writer has reserved its
                // admission. A writer parked at an earlier signaling scope
                // must leave subsequent media publications usable.
                if let Some(registry) = &registry {
                    media_writers.push(registry.before_write(&[AuthorityScope {
                        kind: key.0,
                        id: key.1.clone(),
                        mode: AuthorityMode::Write,
                    }])?);
                }
                #[cfg(any(target_os = "macos", target_os = "linux"))]
                if !registry.as_ref().is_some_and(|owner| owner.watching()) {
                    media_wake::Intent::reserve(&mut external_writer, self)?;
                }
                diagnostic.stage = "open-resource";
                // The metadata LRU may have evicted this name while its
                // original shared description is still live. Bind this open
                // to that exact descriptor's identity; release the temporary
                // alias before any pathname IO or exclusive resource wait.
                let live_reader_identity = self
                    .live_reader_identity(&name, wait)
                    .inspect_err(|error| diagnostic.busy(ImmediateBusy::ReaderRegistry, error))?;
                let resource_name = format!("{name}.resource");
                let resource = self.file_with_wait_expected(
                    &resource_name,
                    wait,
                    diagnostic,
                    live_reader_identity,
                )?;
                let resource = self.own_lock_file(resource, &resource_name);
                diagnostic.stage = "lock-resource";
                lock_with(resource.file(), wait.map(|wait| (wait, Some(&resource)))).inspect_err(
                    |error| {
                        diagnostic.busy(ImmediateBusy::KernelResource, error);
                        diagnostic.refused_lock = Some(resource_name.clone());
                        if wait.is_none()
                            && error.code == "authority-busy"
                            && ordered.len() == 1
                            && key.0 == Kind::Conversation
                        {
                            if let Some(slot) = assistant.take() {
                                *slot = media_writers.pop().map(|notice| notice.defer_for_retry());
                            }
                        }
                    },
                )?;
                resource.acquired();
                held.push(Held::Write {
                    _resource: resource,
                    _admission: admission,
                });
            } else {
                #[cfg(test)]
                self.observe_file_identity(&name, reader_probe::Phase::Admission as u8);
                diagnostic.stage = "read-resource";
                let mut in_use = None;
                let resource = self
                    .read_resource(&name, wait, &mut in_use, || {
                        self.lock_file_with_wait(&format!("{name}.resource"), wait, diagnostic)
                    })
                    .inspect_err(|error| {
                        let Some(resource) = in_use.take() else {
                            return diagnostic.busy(ImmediateBusy::ReaderRegistry, error);
                        };
                        // Another description holds this resource for a
                        // moment, such as a bounded writer wait that was
                        // given up. Name its release like a writer's.
                        #[cfg(any(target_os = "macos", target_os = "linux"))]
                        if wait.is_none() {
                            media_unlock::admission(
                                || AuthorityScope {
                                    kind: key.0,
                                    id: key.1.clone(),
                                    mode: *mode,
                                },
                                resource.file(),
                            );
                        }
                        drop(resource);
                        diagnostic.busy(ImmediateBusy::KernelResource, error);
                        diagnostic.refused_lock = Some(format!("{name}.resource"));
                    })?;
                drop(admission);
                #[cfg(test)]
                self.observe_file_identity(&name, reader_probe::Phase::Resource as u8);
                held.push(Held::Read {
                    _resource: resource,
                });
            }
            let scope_us = scope_started.elapsed().as_micros() as u64;
            if scope_us >= 1_000 {
                tracing::debug!(target: "connect_store::authority_hold", scope_us,
                    kind = kind_label(key.0), write = *mode == AuthorityMode::Write,
                    caller = %std::panic::Location::caller(), "Authority scope waited");
            }
            diagnostic.completed += 1;
        }
        diagnostic.stage = "final-deadline";
        if let Some(wait) = wait {
            wait.check()?;
        }
        diagnostic.passed = true;
        Ok(Arc::new(AuthorityGuardSet {
            manager: self.clone(),
            scopes: ordered,
            _held: held,
            _released: crate::wake::Released(self.released.clone()),
            _timing: AuthorityTiming::capture(wait.is_some()),
            _media_writers: std::mem::take(media_writers),
            #[cfg(any(target_os = "macos", target_os = "linux"))]
            _external_writer: external_writer,
        }))
    }
    // The caller owns this scope's shared admission description. A writer
    // cannot reserve admission while any reader prepares its resource. The
    // factory only prepares its resource file; it cannot create an IO grant.
    fn read_resource(
        self: &Arc<Self>,
        name: &str,
        wait: Option<&AuthorityWait>,
        in_use: &mut Option<LockFile>,
        prepare: impl FnOnce() -> Result<LockFile>,
    ) -> Result<Arc<LockFile>> {
        if let Some(wait) = wait {
            wait.check()?;
        }
        let shard = self.readers_for(name);
        if let Some(resource) = shard.load().get(name).and_then(Weak::upgrade) {
            return Ok(resource);
        }
        // This scope's admission remains reserved while file/ACL validation
        // and resource locking run. No shard is locked during filesystem IO.
        let file = prepare()?;
        match FileExt::try_lock_shared(file.file()) {
            Ok(()) => {}
            // The shared admission keeps writers that hold their admission
            // out, but a writer whose bounded wait ran out has let go of its
            // admission while its helper may still take this lock for a
            // moment. That is contention, with a release, not a fault.
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                *in_use = Some(file);
                return Err(Error::new(
                    "authority-busy",
                    "Current authority resource is in use",
                ));
            }
            Err(_) => {
                return Err(Error::new(
                    "authority-unavailable",
                    "Authority resource ownership is inconsistent",
                ))
            }
        }
        file.acquired();
        let resource = Arc::new(file);
        // Another reader can prepare the same name under shared admission.
        // Prefer its still-active resource if it published first; release our
        // redundant shared file. Only this shard is copied and expired
        // weak entries are removed as part of cold publication.
        let mut collisions = 0;
        loop {
            if let Some(wait) = wait {
                wait.check()?;
            }
            let previous = shard.load();
            if let Some(existing) = previous.get(name).and_then(Weak::upgrade) {
                return Ok(existing);
            }
            let mut readers = (**previous).clone();
            readers.retain(|_, file| file.strong_count() > 0);
            readers.insert(name.into(), Arc::downgrade(&resource));
            let actual = shard.compare_and_swap(&previous, Arc::new(readers));
            if Arc::ptr_eq(&previous, &actual) {
                return Ok(resource);
            }
            if wait.is_some() {
                // Another reader published this shard first: retry at once
                // (lock-free; its deadline is checked at the loop head).
                std::hint::spin_loop();
            } else {
                collisions += 1;
                if collisions == IMMEDIATE_READER_PUBLICATION_ATTEMPTS {
                    return Err(Error::new(
                        "authority-busy",
                        "Current authority reader registry is busy",
                    ));
                }
            }
        }
    }
    fn readers_for(&self, name: &str) -> &Readers {
        let shard = (name.as_bytes()[0] as char)
            .to_digit(16)
            .expect("authority scope names are hexadecimal") as usize;
        &self.readers[shard]
    }

    fn live_reader_identity(
        &self,
        name: &str,
        wait: Option<&AuthorityWait>,
    ) -> Result<Option<LockFileIdentity>> {
        if let Some(wait) = wait {
            wait.check()?;
        }
        let resource = self
            .readers_for(name)
            .load()
            .get(name)
            .and_then(Weak::upgrade);
        let identity = resource
            .as_ref()
            .map(|resource| {
                let metadata = resource.file().metadata().map_err(|_| Error::storage())?;
                self.lock_file_identity(&metadata)
            })
            .transpose();
        drop(resource);
        identity
    }
    fn name(&self, key: &(Kind, String)) -> Result<String> {
        if let Ok(names) = self.names.try_lock() {
            if let Some(name) = names.get(key) {
                return Ok(name.clone());
            }
        }
        let domain = match key.0 {
            Kind::Identity => b"identity".as_slice(),
            Kind::Conversation => b"conversation".as_slice(),
            Kind::Record => b"record".as_slice(),
            Kind::Connection => b"connection".as_slice(),
        };
        let name = opaque(&self.secret, domain, key.1.as_bytes())?;
        // A busy/full metadata map falls back to deriving the same name. It
        // cannot delay immediate admission or change any fresh file checks.
        if let Ok(mut names) = self.names.try_lock() {
            if names.len() < MAX_SCOPES {
                names.insert(key.clone(), name.clone());
            }
        }
        Ok(name)
    }
    #[cfg(test)]
    fn observe_file_identity(&self, name: &str, stage: u8) {
        let probe = self.file_identity_probe.lock().unwrap().clone();
        if let Some(probe) = probe {
            // 0/1 mark lookup/publication before taking the map guard; 2/3
            // mark their contention. 4 pauses a confirmed warm reader under
            // its shared guard so a second real file open can overlap.
            probe(name, stage);
        }
    }
    fn identity_registry<T>(
        &self,
        wait: Option<&AuthorityWait>,
        _name: &str,
        _stage: u8,
        try_access: impl Fn() -> std::sync::TryLockResult<T>,
    ) -> Result<T> {
        #[cfg(test)]
        self.observe_file_identity(_name, _stage);
        loop {
            if let Some(wait) = wait {
                wait.check()?;
            }
            let seen = self.file_identities.released.seen();
            match try_access() {
                Ok(identities) => {
                    if let Some(wait) = wait {
                        wait.check()?;
                    }
                    return Ok(identities);
                }
                Err(std::sync::TryLockError::WouldBlock) => {
                    #[cfg(test)]
                    self.observe_file_identity(_name, _stage + 2);
                    // Every guard of this map notifies when released.
                    match wait {
                        Some(wait) => wait.block(&self.file_identities.released, seen)?,
                        None => {
                            #[cfg(any(target_os = "macos", target_os = "linux"))]
                            media_unlock::metadata(&self.file_identities.released, seen);
                            return Err(authority_busy());
                        }
                    }
                }
                Err(std::sync::TryLockError::Poisoned(_)) => return Err(Error::storage()),
            }
        }
    }
    #[cfg(test)]
    fn file(&self, name: &str) -> Result<File> {
        self.file_with_wait(name, None, &mut Admission::new(None))
    }
    fn file_with_wait(
        &self,
        name: &str,
        wait: Option<&AuthorityWait>,
        diagnostic: &mut Admission,
    ) -> Result<File> {
        self.file_with_wait_expected(name, wait, diagnostic, None)
    }
    fn file_with_wait_expected(
        &self,
        name: &str,
        wait: Option<&AuthorityWait>,
        diagnostic: &mut Admission,
        live_reader_identity: Option<LockFileIdentity>,
    ) -> Result<File> {
        // Retain only immutable inode metadata across opens. Never keep a
        // map guard across filesystem IO, kernel admission or another scope.
        let remembered = self
            .identity_registry(wait, name, 0, || self.file_identities.try_read())
            .inspect_err(|error| diagnostic.busy(ImmediateBusy::IdentityLookup, error))?
            .get(name)
            .map(|entry| entry.identity);
        if live_reader_identity
            .is_some_and(|identity| remembered.is_some_and(|remembered| remembered != identity))
        {
            return Err(Error::new(
                "authority-unavailable",
                "Authority file changed",
            ));
        }
        let remembered = live_reader_identity.or(remembered);
        let path = self.directory.join(name);
        let before = match fs::symlink_metadata(&path) {
            Ok(meta) => Some(self.lock_file_identity(&meta)?),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound && remembered.is_none() => {
                None
            }
            Err(_) => {
                return Err(Error::new(
                    "authority-unavailable",
                    "Authority file changed",
                ));
            }
        };
        if remembered.is_some_and(|identity| Some(identity) != before) {
            return Err(Error::new(
                "authority-unavailable",
                "Authority file changed",
            ));
        }
        let expected = remembered.or(before);
        let mut options = OpenOptions::new();
        options
            .read(true)
            .write(true)
            .create(expected.is_none())
            .truncate(false);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options
                .mode(0o600)
                .custom_flags(rustix::fs::OFlags::NOFOLLOW.bits() as i32);
        }
        let file = options.open(&path).map_err(|error| match error.kind() {
            std::io::ErrorKind::PermissionDenied | std::io::ErrorKind::NotFound => {
                Error::new("authority-unavailable", "Authority file unavailable")
            }
            _ => Error::storage(),
        })?;
        let identity = self.validate_lock_file(name, &file, expected)?;
        {
            let identities = self
                .identity_registry(wait, name, 1, || self.file_identities.try_read())
                .inspect_err(|error| diagnostic.busy(ImmediateBusy::IdentityPublication, error))?;
            if let Some(entry) = identities.get(name) {
                self.confirm_file_identity(entry, identity)?;
                #[cfg(test)]
                self.observe_file_identity(name, 4);
                return Ok(file);
            }
        }
        // A concurrent open may have published after the shared check.
        // Compare rather than overwrite its observed namespace identity.
        let mut identities = self
            .identity_registry(wait, name, 1, || self.file_identities.try_write())
            .inspect_err(|error| diagnostic.busy(ImmediateBusy::IdentityPublication, error))?;
        if let Some(entry) = identities.get(name) {
            self.confirm_file_identity(entry, identity)?;
            return Ok(file);
        }
        if identities.len() >= MAX_FILE_IDENTITIES {
            if let Some(oldest) = identities
                .iter()
                .min_by_key(|(_, entry)| entry.last_opened.load(Ordering::Relaxed))
                .map(|(name, _)| name.clone())
            {
                identities.remove(&oldest);
            }
        }
        identities.insert(
            name.into(),
            RememberedLockFile {
                identity,
                last_opened: AtomicU64::new(self.file_identity_recency()),
            },
        );
        drop(identities);
        Ok(file)
    }
    fn confirm_file_identity(
        &self,
        entry: &RememberedLockFile,
        identity: LockFileIdentity,
    ) -> Result<()> {
        if entry.identity != identity {
            return Err(Error::new(
                "authority-unavailable",
                "Authority file changed",
            ));
        }
        // An earlier reader may be delayed before updating the eviction stamp.
        entry
            .last_opened
            .fetch_max(self.file_identity_recency(), Ordering::Relaxed);
        Ok(())
    }
    fn file_identity_recency(&self) -> u64 {
        u64::try_from(self.file_identity_epoch.elapsed().as_nanos()).unwrap_or(u64::MAX)
    }
    #[cfg(test)]
    fn lock_file(self: &Arc<Self>, name: &str) -> Result<LockFile> {
        Ok(self.own_lock_file(self.file(name)?, name))
    }
    fn lock_file_with_wait(
        self: &Arc<Self>,
        name: &str,
        wait: Option<&AuthorityWait>,
        diagnostic: &mut Admission,
    ) -> Result<LockFile> {
        let file = self.file_with_wait(name, wait, diagnostic)?;
        Ok(self.own_lock_file(file, name))
    }
    fn own_lock_file(&self, file: File, name: &str) -> LockFile {
        LockFile {
            file,
            name: name.into(),
            waits: self.lock_waits.clone(),
            held: Default::default(),
        }
    }
    fn lock_file_identity(&self, meta: &fs::Metadata) -> Result<LockFileIdentity> {
        if meta.file_type().is_symlink() || !meta.is_file() {
            return Err(Error::new("authority-unavailable", "Unsafe authority file"));
        }
        private(meta, self.fingerprint.2)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            if meta.mode() & 0o600 != 0o600 {
                return Err(Error::new(
                    "authority-unavailable",
                    "Authority access changed",
                ));
            }
            Ok(LockFileIdentity {
                device: meta.dev(),
                inode: meta.ino(),
            })
        }
        #[cfg(not(unix))]
        {
            Err(Error::new(
                "unsupported-platform",
                "Authority fences require the qualified Unix profile",
            ))
        }
    }
    fn validate_lock_file(
        &self,
        name: &str,
        file: &File,
        expected: Option<LockFileIdentity>,
    ) -> Result<LockFileIdentity> {
        let location = self.directory.join(name);
        let path = fs::symlink_metadata(&location)
            .map_err(|_| Error::new("authority-unavailable", "Authority file changed"))?;
        let descriptor = file.metadata().map_err(|_| Error::storage())?;
        let identity = self.lock_file_identity(&descriptor)?;
        if self.lock_file_identity(&path)? != identity
            || expected.is_some_and(|previous| previous != identity)
        {
            return Err(Error::new(
                "authority-unavailable",
                "Authority file changed",
            ));
        }
        #[cfg(unix)]
        {
            // Preserve current effective access, including ACL changes which
            // private owner/mode checks alone cannot detect.
            use rustix::fs::{accessat, Access, AtFlags, CWD};
            accessat(
                CWD,
                &location,
                Access::READ_OK | Access::WRITE_OK,
                AtFlags::EACCESS,
            )
            .map_err(|_| Error::new("authority-unavailable", "Authority access changed"))?;
        }
        Ok(identity)
    }
}
fn kind_label(kind: Kind) -> &'static str {
    match kind {
        Kind::Identity => "identity",
        Kind::Conversation => "conversation",
        Kind::Record => "record",
        Kind::Connection => "connection",
    }
}
fn authority_busy() -> Error {
    Error::new("authority-busy", "Current authority is busy")
}
// Readers only exclude a reserved writer during this short admission phase.
// Writers still reserve the gate exclusively before waiting on the resource;
// once reserved, they exclude every subsequent reader, including readers sharing a live resource.
fn lock_admission(
    file: &File,
    mode: AuthorityMode,
    wait: Option<(&AuthorityWait, Option<&LockFile>)>,
) -> Result<()> {
    if mode == AuthorityMode::Write {
        return lock_with(file, wait);
    }
    if let Some((wait, _)) = wait {
        wait.check()?;
    }
    match FileExt::try_lock_shared(file) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
            let Some((wait, owner)) = wait else {
                return Err(authority_busy());
            };
            #[cfg(test)]
            observe_waited_lock();
            #[cfg(feature = "test-support")]
            if let Some(signal) = &wait.read_wait_signal {
                signal.notify();
            }
            bounded_unlock::acquire(file, AuthorityMode::Read, wait, owner)
        }
        Err(_) => Err(Error::new("authority-unavailable", "Authority lock failed")),
    }
}
fn lock_with(file: &File, wait: Option<(&AuthorityWait, Option<&LockFile>)>) -> Result<()> {
    if let Some((wait, owner)) = wait {
        if wait.kernel_release {
            wait.check()?;
            return FileExt::lock_exclusive(file)
                .map_err(|_| Error::new("authority-unavailable", "Authority lock failed"));
        }
        return lock(file, wait, owner);
    }
    FileExt::try_lock_exclusive(file).map_err(|error| {
        if error.kind() == std::io::ErrorKind::WouldBlock {
            authority_busy()
        } else {
            Error::new("authority-unavailable", "Authority lock failed")
        }
    })
}
fn lock(file: &File, wait: &AuthorityWait, owner: Option<&LockFile>) -> Result<()> {
    wait.check()?;
    match FileExt::try_lock_exclusive(file) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
            #[cfg(test)]
            observe_waited_lock();
            bounded_unlock::acquire(file, AuthorityMode::Write, wait, owner)
        }
        Err(_) => Err(Error::new("authority-unavailable", "Authority lock failed")),
    }
}
fn opaque(secret: &[u8], domain: &[u8], id: &[u8]) -> Result<String> {
    let mut mac = Hmac::<Sha256>::new_from_slice(secret).map_err(|_| Error::storage())?;
    mac.update(&(domain.len() as u64).to_be_bytes());
    mac.update(domain);
    mac.update(id);
    Ok(hex::encode(mac.finalize().into_bytes()))
}
/// Who accepted an effect: the file and this copy of its contents. A backup put
/// over the original has the same file number, so the copy is needed. A plain
/// copy has the same copy name, so the file number is needed. The device number
/// can change with a reboot or a remount, so only the lock names use it.
pub(crate) fn effect_identity(
    secret: &str,
    (_device, file, owner): (u64, u64, u32),
    copy: &str,
) -> Result<String> {
    opaque(
        secret.as_bytes(),
        b"installation-copy",
        format!("{file}:{owner}:{copy}").as_bytes(),
    )
}
/// Files that report another device number, as after a reboot or a remount.
#[cfg(test)]
pub(crate) static MOVED_DEVICES: std::sync::Mutex<Vec<PathBuf>> = std::sync::Mutex::new(Vec::new());
pub(crate) fn fingerprint(path: &Path) -> Result<(u64, u64, u32)> {
    let meta = fs::symlink_metadata(path).map_err(|_| Error::storage())?;
    if !meta.is_file() {
        return Err(Error::storage());
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if meta.nlink() != 1 {
            return Err(Error::new(
                "authority-unavailable",
                "Hard-linked state files are not supported",
            ));
        }
        #[cfg(test)]
        if MOVED_DEVICES
            .lock()
            .is_ok_and(|m| m.iter().any(|p| p == path))
        {
            return Ok((meta.dev().wrapping_add(1), meta.ino(), meta.uid()));
        }
        Ok((meta.dev(), meta.ino(), meta.uid()))
    }
    #[cfg(not(unix))]
    {
        let _ = meta;
        Err(Error::new(
            "unsupported-platform",
            "Authority fences require the qualified Unix profile",
        ))
    }
}
fn create_directory(path: &Path, owner: u32) -> Result<()> {
    let mut builder = fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    match builder.create(path) {
        Ok(()) => (),
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => (),
        Err(_) => return Err(Error::storage()),
    }
    let meta = fs::symlink_metadata(path).map_err(|_| Error::storage())?;
    if !meta.is_dir() || meta.file_type().is_symlink() {
        return Err(Error::new(
            "authority-unavailable",
            "Unsafe authority directory",
        ));
    }
    private(&meta, owner)
}
fn private(meta: &fs::Metadata, owner: u32) -> Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        if meta.uid() != owner
            || meta.permissions().mode() & 0o077 != 0
            || (meta.is_file() && meta.nlink() != 1)
        {
            return Err(Error::new(
                "authority-unavailable",
                "Authority files must remain private to the state owner",
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
pub(crate) mod reader_probe;
#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests;

#[cfg(test)]
pub(crate) fn test_wait_for_writer(store: &crate::Store, scope: &AuthorityScope) {
    tests::waiting(store, scope);
}

// Observe only a real WouldBlock in the waited file-lock path. This test-only
// notification grants no authority and does not run for immediate try-locks.
#[cfg(test)]
thread_local! {
    static WAITED_LOCK_PROBE: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        std::cell::RefCell::new(None);
}
#[cfg(test)]
fn observe_waited_lock() {
    let probe = WAITED_LOCK_PROBE.with(|slot| slot.borrow_mut().take());
    if let Some(probe) = probe {
        probe();
    }
}
#[cfg(test)]
pub(crate) fn with_waited_lock_probe<T>(
    probe: impl FnOnce() + 'static,
    call: impl FnOnce() -> T,
) -> T {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            WAITED_LOCK_PROBE.with(|slot| slot.borrow_mut().take());
        }
    }
    WAITED_LOCK_PROBE.with(|slot| {
        assert!(slot.borrow().is_none(), "nested waited-lock probe");
        *slot.borrow_mut() = Some(Box::new(probe));
    });
    let _reset = Reset;
    call()
}
