//! The service's one `Durable::open` (boundary entry 8 and the client-reads
//! ruling): every switched command family takes the handle opened here, so a
//! process has exactly one ordered durable writer. Start-up recovery is the
//! caller's next step (`replace_recovery::recover_unfinished`), before any
//! admission.
//!
//! The installation file (installation ID and ID secret) has exactly one
//! implementation, private to this module and reached only through [`open`]
//! (integrator ruling 3). FOR INTEGRATION: the assistant (`durable_open.rs`
//! in the C1 copy) and SIP (`provision_id_secret` in the p3 copy) open paths
//! merge into this function; their secret files go.
use connect_durable as durable;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};

/// Bytes of the installation file: the 16-byte installation ID (prefix of
/// provider idempotency keys) and the 32-byte ID secret.
const INSTALLATION_BYTES: usize = 48;

fn installation_file(state: &Path) -> PathBuf {
    let mut name = state.as_os_str().to_owned();
    name.push(".durable-installation");
    PathBuf::from(name)
}

/// Write a new installation file atomically: the bytes come from the OS
/// RNG, go to a private temp file that is synced, then are linked into
/// place (no clobber: a file another opener created first wins and is
/// read), and the directory is synced so the name survives a crash.
fn create_installation(path: &Path) -> std::io::Result<Vec<u8>> {
    use ring::rand::SecureRandom;
    let mut bytes = vec![0u8; INSTALLATION_BYTES];
    ring::rand::SystemRandom::new()
        .fill(&mut bytes)
        .map_err(|_| std::io::Error::other("OS random source unavailable"))?;
    let mut temp = path.as_os_str().to_owned();
    temp.push(format!(".tmp-{}", std::process::id()));
    let temp = PathBuf::from(temp);
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    {
        let mut file = options.open(&temp)?;
        file.write_all(&bytes)?;
        file.sync_all()?;
    }
    let linked = std::fs::hard_link(&temp, path);
    let _ = std::fs::remove_file(&temp);
    match linked {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
            return read_private_installation(path);
        }
        Err(error) => return Err(error),
    }
    if let Some(directory) = path.parent().filter(|d| !d.as_os_str().is_empty()) {
        std::fs::File::open(directory)?.sync_all()?;
    }
    Ok(bytes)
}

fn read_private_installation(path: &Path) -> std::io::Result<Vec<u8>> {
    let info = std::fs::symlink_metadata(path)?;
    if !info.is_file() || info.len() != INSTALLATION_BYTES as u64 {
        return Err(std::io::Error::other("invalid installation file"));
    }
    let file = std::fs::File::open(path)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let opened = file.metadata()?;
        if opened.mode() & 0o077 != 0 || (opened.dev(), opened.ino()) != (info.dev(), info.ino()) {
            return Err(std::io::Error::other("installation file is not private"));
        }
    }
    let mut bytes = Vec::with_capacity(INSTALLATION_BYTES);
    file.take((INSTALLATION_BYTES + 1) as u64)
        .read_to_end(&mut bytes)?;
    Ok(bytes)
}

/// Verify a stopped installation or its backup without opening an owner
/// or generating new key material. The caller copies this private file
/// along with the verified database. No secret bytes enter the manifest.
pub fn durable_installation_for_backup(state: &Path) -> connect_protocol::Result<Option<PathBuf>> {
    Ok(verified_installation(state)?.map(|(path, _)| path))
}

fn verified_installation(state: &Path) -> connect_protocol::Result<Option<(PathBuf, Vec<u8>)>> {
    use connect_protocol::Error;
    use sha2::{Digest, Sha256};
    let path = installation_file(state);
    let expected = durable::installation_fingerprint(state).map_err(|_| Error::storage())?;
    let Some(expected) = expected else {
        return Ok(None);
    };
    let bytes = read_private_installation(&path).map_err(|_| Error::storage())?;
    let actual: [u8; 32] = Sha256::digest(&bytes).into();
    if actual != expected {
        return Err(Error::storage());
    }
    Ok(Some((path, bytes)))
}

/// Authenticate the protected descriptions in a captured installation.
/// The optional destination must already contain its SQLite snapshot.
pub fn protected_sdp_for_backup(
    state: &Path,
    destination: Option<&Path>,
) -> connect_protocol::Result<()> {
    use connect_protocol::Error;
    let codec = verified_installation(state)?
        .map(|(_, bytes)| {
            let secret: &[u8; 32] = bytes
                .get(16..)
                .and_then(|s| s.try_into().ok())
                .ok_or_else(Error::storage)?;
            durable::IdCodec::new(secret).map_err(|_| Error::storage())
        })
        .transpose()?;
    connect_store::Store::protected_sdp_snapshot(state, codec.as_ref(), destination)
}

/// The installation ID and ID secret, created once beside the state file
/// (mode 0600, never in the database, never logged).
fn installation(state: &Path) -> std::io::Result<([u8; 16], [u8; 32])> {
    let path = installation_file(state);
    let bytes = match read_private_installation(&path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            if state.try_exists()?
                && durable::installation_fingerprint(state)
                    .map_err(|_| std::io::Error::other("cannot verify durable state"))?
                    .is_some()
            {
                return Err(std::io::Error::other("missing durable installation file"));
            }
            create_installation(&path)?
        }
        Err(error) => return Err(error),
    };
    if bytes.len() != INSTALLATION_BYTES {
        return Err(std::io::Error::other("durable installation file"));
    }
    let mut id = [0u8; 16];
    let mut secret = [0u8; 32];
    id.copy_from_slice(&bytes[..16]);
    secret.copy_from_slice(&bytes[16..]);
    if id == [0; 16] || secret == [0; 32] {
        return Err(std::io::Error::other("durable ID secret is all zero"));
    }
    Ok((id, secret))
}

/// Use the same worker and atomic journal for an ephemeral installation,
/// but join the Store's private memory VFS. Bootstrap and the runtime
/// acquire the exclusive lease in turn. The on-disk marker is never opened.
pub(crate) fn open_for_store(
    store: &connect_store::Store,
    meter: bool,
) -> durable::Result<durable::Durable> {
    let journal = store
        .session_capacity(connect_store::runtime_transition_journal())
        .map_err(|_| durable::Error::Storage)?;
    if !store.is_ephemeral() {
        return open_with_journal(store.path(), meter, journal);
    }
    let lease = store.claim_ephemeral_journal().map_err(|e| {
        if e.code == "installation-busy" {
            durable::Error::Busy
        } else {
            durable::Error::Storage
        }
    })?;
    let uri = lease.uri().to_owned();
    // Independent domains for the installation prefix and ID permutation.
    // The per-process root never leaves memory. Each activation has a new
    // VFS name, even if its configured marker is reused in this process.
    use ring::hmac;
    static ROOT: std::sync::OnceLock<hmac::Key> = std::sync::OnceLock::new();
    if ROOT.get().is_none() {
        let key = hmac::Key::generate(hmac::HMAC_SHA256, &ring::rand::SystemRandom::new())
            .map_err(|_| durable::Error::Storage)?;
        let _ = ROOT.set(key);
    }
    let root = ROOT.get().ok_or(durable::Error::Storage)?;
    let mut installation_id = [0u8; 16];
    let mut id_secret = [0u8; 32];
    installation_id.copy_from_slice(
        &hmac::sign(root, format!("installation:{uri}").as_bytes()).as_ref()[..16],
    );
    id_secret.copy_from_slice(hmac::sign(root, format!("record-ids:{uri}").as_bytes()).as_ref());
    durable::Durable::open_ephemeral(
        &uri,
        durable::Config {
            meter,
            installation_id,
            id_secret,
            transition_journal: Some(journal),
            ..Default::default()
        },
        lease,
    )
}

/// Unbound fixture for installation file recovery.
#[cfg(test)]
pub(crate) fn open(state: &Path, meter: bool) -> durable::Result<durable::Durable> {
    open_with_journal(state, meter, connect_store::runtime_transition_journal())
}

fn open_with_journal(
    state: &Path,
    meter: bool,
    journal: durable::TransitionJournal,
) -> durable::Result<durable::Durable> {
    let (installation_id, id_secret) = installation(state).map_err(|_| durable::Error::Storage)?;
    durable::Durable::open(
        state,
        durable::Config {
            meter,
            installation_id,
            id_secret,
            transition_journal: Some(journal),
            ..durable::Config::default()
        },
    )
}

/// A test configuration: fixed installation, the given owner epoch, metered.
#[cfg(test)]
pub(crate) fn test_config(owner_epoch: u64) -> durable::Config {
    durable::Config {
        meter: true,
        owner_epoch,
        installation_id: [7; 16],
        id_secret: [9; 32],
        busy_timeout: std::time::Duration::from_millis(50),
        transition_journal: Some(connect_store::runtime_transition_journal()),
        ..durable::Config::default()
    }
}

/// Provision the test tenant `tnt` and owner `idn` once (what credential
/// provisioning does) and return their keys: `{1, 1}` on a fresh database,
/// the keys test operation records carry.
#[cfg(test)]
pub(crate) fn test_provision(
    durable: &durable::Durable,
    runtime: &tokio::runtime::Runtime,
) -> super::durable_sink::DurableKeys {
    let owner = runtime
        .block_on(durable.write(|tx| {
            let tenant = tx.provision_tenant("tnt")?;
            tx.provision_principal(tenant, "idn")
        }))
        .unwrap()
        .value;
    let keys = super::durable_sink::DurableKeys {
        tenant: owner.tenant().get(),
        principal: owner.get(),
    };
    assert_eq!(keys, TEST_KEYS);
    keys
}

/// Start the installation's Session host for a Store test fixture. Session
/// commands run in the Rust runtime; Store routes them to the adapter that
/// membership recovery installs. Bind the durable keys of every existing
/// identity first. Requires a multi-thread runtime for synchronous commands.
#[cfg(test)]
pub(crate) async fn test_session_host(
    store: std::sync::Arc<connect_store::Store>,
) -> std::sync::Arc<crate::Service> {
    let service = crate::Service::new(store.clone());
    service.install_canonical_runtime().unwrap();
    let runtime = service.canonical_runtime.get().unwrap();
    runtime.ensure_session_owner();
    store.prepare_runtime_identities(&runtime.durable).unwrap();
    runtime.activate_memberships().await.unwrap();
    service
}

/// The keys [`test_provision`] assigns on a fresh database.
#[cfg(test)]
pub(crate) const TEST_KEYS: super::durable_sink::DurableKeys = super::durable_sink::DurableKeys {
    tenant: 1,
    principal: 1,
};

/// The stored record of `operation` under the test tenant `tnt` and owner
/// `idn` (tests).
#[cfg(test)]
pub(crate) fn test_stored(
    durable: &durable::Durable,
    runtime: &tokio::runtime::Runtime,
    operation: &str,
) -> durable::OperationRecord {
    let operation = operation.to_owned();
    runtime
        .block_on(durable.read(move |r| {
            let owner = durable::PrincipalKey::new(
                durable::TenantKey::new(TEST_KEYS.tenant),
                TEST_KEYS.principal,
            );
            r.operation(owner, operation.as_bytes())
        }))
        .unwrap()
        .value
        .unwrap()
}

/// A Store on the durable file with one conversation, its owner identity
/// and an operator key (tests of the journal written inside durable jobs).
/// Create it before opening connect-durable on the same path.
#[cfg(test)]
pub(crate) struct TestStore {
    // Component tests keep the confirmed Session view alive over event
    // reads, then release it explicitly before joining the metered writer.
    pub(crate) session_view:
        std::sync::Mutex<Option<std::sync::Arc<dyn connect_store::RuntimeSessionMedia>>>,
    pub(crate) offer_directory: std::sync::Mutex<Option<connect_store::RuntimeSessionDirectory>>,
    pub(crate) store: std::sync::Arc<connect_store::Store>,
    pub(crate) owner: String,
    pub(crate) key: String,
    pub(crate) conversation: String,
    pub(crate) conversation_k: i64,
}

#[cfg(test)]
impl TestStore {
    pub(crate) fn release_view(&self) {
        self.session_view.lock().unwrap().take();
    }

    /// Use the credential's actual tenant and persist its principal keys on
    /// both sides of the Store/Durable boundary before issuing a movement.
    pub(crate) fn provision_owner(&self, db: &durable::Durable, runtime: &tokio::runtime::Runtime) {
        let keys = runtime
            .block_on(super::durable_keys::provision(&self.store, db, &self.owner))
            .unwrap();
        assert_eq!(keys, TEST_KEYS);
    }

    /// Movement component fixtures have no Session invitations or live media.
    /// Install the real reader over an empty roster. Store resolves every
    /// addressed movement through the recorded principal and current grants.
    /// The operation ledger itself is rebuilt by Durable::open.
    pub(crate) fn install_history(
        &self,
        db: &std::sync::Arc<durable::Durable>,
        runtime: &tokio::runtime::Runtime,
    ) {
        use super::replace_wiring;
        self.store.prepare_runtime_identities(db).unwrap();
        self.store.load_runtime_memberships().unwrap();
        self.store.bind_session_writer(db).unwrap();
        let observer: std::sync::Arc<dyn connect_store::RuntimeSessionMedia> =
            runtime.block_on(async {
                let (owner, _replacer) = replace_wiring::start_owner(
                    crate::RuntimeModel::compiled(),
                    self.store.clone(),
                    db.clone(),
                    replace_wiring::recovered_capacity(Vec::new()).unwrap(),
                    Default::default(),
                    Default::default(),
                    Default::default(),
                    Default::default(),
                );
                assert!(
                    owner
                        .shutdown_until(
                            tokio::time::Instant::now() + std::time::Duration::from_secs(3)
                        )
                        .await
                );
                owner
            });
        self.store
            .install_runtime_media(std::sync::Arc::downgrade(&observer))
            .unwrap();
        *self.session_view.lock().unwrap() = Some(observer);
    }

    pub(crate) fn create(path: &Path) -> Self {
        Self::from_store(
            connect_store::Store::initialize(path, connect_protocol::Limits::default()).unwrap(),
        )
    }

    /// An old offer may retain a Store after the server that issued it stops.
    /// Borrow the installation as a server does so this cannot retain the lock.
    pub(crate) fn create_for_restart(
        path: &Path,
    ) -> (Self, std::sync::Arc<connect_store::InstallationOwnership>) {
        use connect_protocol::Limits;
        use connect_store::{InstallationOwnership, Store};
        drop(Store::initialize(path, Limits::default()).unwrap());
        let installation = InstallationOwnership::acquire(path).unwrap();
        let store = Store::open_with_ownership(path, Limits::default(), &installation).unwrap();
        (Self::from_store(store), installation)
    }

    fn from_store(store: connect_store::Store) -> Self {
        let store = std::sync::Arc::new(store);
        store.load_runtime_memberships().unwrap();
        // Activation binds existing identities in (tenant, identity) order.
        // Select the first one as owner so TEST_KEYS always names the issuer.
        let mut identities = [
            store.create_identity("first").unwrap().id,
            store.create_identity("second").unwrap().id,
        ];
        identities.sort();
        let [owner, peer] = identities;
        let expiry = chrono::Utc::now().timestamp() + 3600;
        let key = store
            .issue(&owner, connect_store::Scope::operator(), expiry)
            .unwrap()
            .id;
        // This fixture starts before the journal is claimed. Its only bootstrap
        // facts must be the two identity assignments verified by after_assignments.
        let conversation = format!("conv_{}", uuid::Uuid::new_v4());
        store.import_prior_room_for_test(&conversation, &owner, &peer);
        let conversation_k = store.conversation_key(&conversation).unwrap().unwrap();
        Self {
            session_view: Default::default(),
            offer_directory: Default::default(),
            store,
            owner,
            key,
            conversation,
            conversation_k,
        }
    }

    /// Keep only public fixture IDs and keys across the simulated restart.
    pub(crate) fn reopen(self) -> Self {
        let path = self.store.path().to_owned();
        self.release_view();
        self.offer_directory.lock().unwrap().take();
        drop(self.store);
        let store = connect_store::Store::open(&path, connect_protocol::Limits::default()).unwrap();
        Self {
            store: std::sync::Arc::new(store),
            ..self
        }
    }

    /// Actual participants for this test conversation, including the
    /// actor's original epoch. No manufactured reader grant.
    pub(crate) fn replacement_authority(&self, source: &str) -> durable::ReplacementAuthority {
        // This can run after the principal assignments, before a Session
        // reader is installed. Only the authorized memberships are needed.
        let members = self
            .store
            .membership_snapshot(&self.key, &self.conversation)
            .unwrap()
            .participants;
        let actor = members
            .iter()
            .find(|p| p.identity_id == self.owner)
            .unwrap();
        let retained = members
            .iter()
            .find(|p| p.identity_id != self.owner)
            .unwrap();
        durable::ReplacementAuthority {
            private_consultation: None,
            transport: Some(connect_durable::ReplacementTransport::Native),
            actor_participant_id: actor.participant_id.clone(),
            actor_epoch: actor.membership_epoch,
            initiator_identity: self.owner.clone(),
            retained_identity: retained.identity_id.clone(),
            source_connection_id: source.to_owned(),
            retained_connection_id: "conn-retained".to_owned(),
            candidate_connection_id: Some("conn-target".to_owned()),
            video: None,
        }
    }

    /// Verify both private bootstrap decisions before examining the exact
    /// command suffix. Do not filter away later provisioning or grant writes.
    pub(crate) fn after_assignments(
        facts: &[durable::session_journal::Entry],
    ) -> &[durable::session_journal::Entry] {
        use durable::session_journal::{Phase, SUBJECT_PROVISIONING};
        assert!(facts.len() >= 2);
        for (row, key) in facts[..2].iter().zip([1_i64, 2]) {
            let f = &row.fact;
            assert_eq!(
                (row.seq, f.tenant_k, f.actor_k, f.subject_k),
                (key, TEST_KEYS.tenant, key, key)
            );
            assert_eq!(
                (f.subject_kind, f.revision),
                (SUBJECT_PROVISIONING, Some(3))
            );
            assert!(f.conversation_k.is_none() && f.session_k.is_none() && f.deliveries.is_empty());
            assert!(matches!(&f.phase, Phase::Immediate { mutation_id, .. }
                if mutation_id == &format!("identity_binding_{key}")));
        }
        &facts[2..]
    }

    /// A position before anything appended next.
    pub(crate) fn cursor(&self) -> String {
        self.store
            .conversation_snapshot(
                &self.key,
                &self.conversation,
                connect_protocol::events::SnapshotQuery {
                    page: None,
                    limit: Some(100),
                },
            )
            .unwrap()
            .cursor
    }

    /// The owner's operation entries after `cursor`, as a client reads them.
    pub(crate) fn operation_events(&self, cursor: &str) -> Vec<serde_json::Value> {
        let page = self
            .store
            .conversation_events(
                &self.key,
                &self.conversation,
                connect_protocol::events::EventQuery {
                    after: Some(cursor.to_owned()),
                    limit: Some(100),
                    ..Default::default()
                },
            )
            .unwrap();
        // A rejected cursor cannot establish absence of a delivery.
        assert!(!page.resync_required, "operation history requires resync");
        assert!(
            !page.has_more,
            "fixture must inspect the complete event window"
        );
        page.events
            .iter()
            .filter(|e| e.kind.starts_with("operation_"))
            .map(|e| serde_json::to_value(e).unwrap())
            .collect()
    }
}

/// Provision the test tenant and `principal` (a Store identity, so a
/// close-out's recipient can read its entry): the keys are [`TEST_KEYS`].
#[cfg(test)]
pub(crate) fn test_provision_as(
    durable: &durable::Durable,
    runtime: &tokio::runtime::Runtime,
    principal: &str,
) {
    let principal = principal.to_owned();
    let owner = runtime
        .block_on(durable.write(move |tx| {
            let tenant = tx.provision_tenant("tnt")?;
            tx.provision_principal(tenant, &principal)
        }))
        .unwrap()
        .value;
    assert_eq!(
        (owner.tenant().get(), owner.get()),
        (TEST_KEYS.tenant, TEST_KEYS.principal)
    );
}

#[cfg(test)]
mod tests {
    #[test]
    fn restoring_state_without_its_matching_installation_never_mints_new_ids() {
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path().join("state.sqlite3");
        let world = super::TestStore::create(&state);
        assert!(super::durable_installation_for_backup(&state)
            .unwrap()
            .is_none());
        super::open(&state, false).unwrap().close();
        let file = super::durable_installation_for_backup(&state)
            .unwrap()
            .unwrap();
        let saved = dir.path().join("saved");
        std::fs::rename(&file, &saved).unwrap();
        assert!(super::open(&state, false).is_err());
        assert!(super::durable_installation_for_backup(&state).is_err());
        assert!(!file.exists());
        super::create_installation(&file).unwrap();
        assert!(super::open(&state, false).is_err());
        assert!(super::durable_installation_for_backup(&state).is_err());
        std::fs::remove_file(&file).unwrap();
        std::fs::rename(&saved, &file).unwrap();
        super::open(&state, false).unwrap().close();
        drop(world);
    }
    #[test]
    fn the_installation_is_created_once_and_kept() {
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path().join("state.sqlite3");
        let first = super::installation(&state).unwrap();
        assert_eq!(super::installation(&state).unwrap(), first);
        assert_ne!(first.0, [0; 16]);
        // Written atomically: no temp file is left beside it, and the file
        // is private.
        let leftovers = std::fs::read_dir(dir.path())
            .unwrap()
            .filter_map(Result::ok)
            .filter(|e| e.file_name().to_string_lossy().contains(".tmp-"))
            .count();
        assert_eq!(leftovers, 0);
        // A file another opener created first wins: create_installation
        // returns the existing bytes rather than clobbering them.
        let path = super::installation_file(&state);
        let existing = std::fs::read(&path).unwrap();
        assert_eq!(super::create_installation(&path).unwrap(), existing);
        // Two fresh installations draw different secrets (OS RNG).
        let other = dir.path().join("other.sqlite3");
        assert_ne!(super::installation(&other).unwrap().1, first.1);
        // Counter: a truncated file is refused, never padded.
        let file = super::installation_file(&state);
        std::fs::write(&file, [1u8; 10]).unwrap();
        assert!(super::installation(&state).is_err());
        // Counter: an all-zero secret is refused.
        let mut zero = vec![1u8; 16];
        zero.extend_from_slice(&[0u8; 32]);
        std::fs::write(&file, &zero).unwrap();
        assert!(super::installation(&state).is_err());
        // Counter: a file others can read is refused.
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::write(&file, [1u8; 48]).unwrap();
            assert!(super::installation(&state).is_ok());
            std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o644)).unwrap();
            assert!(super::installation(&state).is_err());
        }
    }
}

#[cfg(test)]
#[path = "ephemeral_journal_tests.rs"]
mod ephemeral;
