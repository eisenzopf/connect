//! Open the command writer and bounded control readers on the same database.
use connect_protocol::{Error, Result};
use rusqlite::{Connection, OpenFlags};
use std::{
    path::{Path, PathBuf},
    time::Duration,
};

#[derive(Clone)]
pub(crate) enum Database {
    File(PathBuf, std::sync::Weak<crate::InstallationOwnership>),
    Memory(String, std::sync::Weak<crate::InstallationOwnership>),
}

impl Database {
    pub(crate) fn file(path: &Path) -> Self {
        Self::File(path.into(), Default::default())
    }

    pub(crate) fn memory() -> Self {
        // The leading slash lets independent handles share this one VFS
        // database. A new runtime always gets a new, process-local name.
        Self::Memory(
            format!("file:/connect-{}?vfs=memdb", uuid::Uuid::new_v4().simple()),
            Default::default(),
        )
    }

    pub(crate) fn bind_session_owner(
        mut self,
        owner: Option<&std::sync::Arc<crate::InstallationOwnership>>,
    ) -> Self {
        let (Self::File(_, binding) | Self::Memory(_, binding)) = &mut self;
        *binding = owner.map(std::sync::Arc::downgrade).unwrap_or_default();
        self
    }

    pub(crate) fn is_memory(&self) -> bool {
        matches!(self, Self::Memory(..))
    }

    fn open(&self, read_only: bool) -> Result<Connection> {
        let connection = match self {
            Self::File(path, _) => Connection::open_with_flags(
                path,
                if read_only {
                    OpenFlags::SQLITE_OPEN_READ_ONLY
                } else {
                    OpenFlags::SQLITE_OPEN_READ_WRITE
                },
            ),
            Self::Memory(uri, _) => Connection::open_with_flags(
                uri,
                OpenFlags::SQLITE_OPEN_READ_WRITE
                    | OpenFlags::SQLITE_OPEN_CREATE
                    | OpenFlags::SQLITE_OPEN_URI
                    | OpenFlags::SQLITE_OPEN_PRIVATE_CACHE,
            ),
        }
        .map_err(|_| Error::storage())?;
        #[cfg(feature = "test-support")]
        let connection = crate::native_handoff_pilot_for_test::attach(connection, read_only)?;
        if self.is_memory() {
            connection
                .execute_batch("PRAGMA temp_store=MEMORY")
                .map_err(|_| Error::storage())?;
        }
        let (Self::File(_, owner) | Self::Memory(_, owner)) = self;
        crate::runtime_membership::journal_audience::register(&connection, owner)?;
        crate::tasks::effect_journal::register(&connection, owner)?;
        crate::peer_credentials::bindings::register(&connection, owner, None)?;
        if owner
            .upgrade()
            .is_some_and(|o| read_only || o.session_writer.get().is_some())
        {
            crate::membership::journal::register(&connection, owner)?;
        } else {
            crate::membership::journal::register_bindings(&connection, owner)?;
        }
        crate::runtime_membership::topology::register(&connection, owner)?;
        if read_only {
            // Snapshot and packet readers may open before activation. Resolve
            // the live directory in the callback after the owner is bound.
            crate::provisioning::resources::install_authority(&connection)?;
            crate::runtime_membership::topology::install(&connection)?;
        }
        Ok(connection)
    }

    pub(crate) fn writer(&self) -> Result<Connection> {
        self.open(false)
    }

    pub(crate) fn reader(&self, timeout: Duration) -> Result<Connection> {
        let connection = self.open(true)?;
        connection
            .busy_timeout(timeout)
            .map_err(|_| Error::storage())?;
        connection
            .execute_batch("PRAGMA query_only=ON")
            .map_err(|_| Error::storage())?;
        Ok(connection)
    }
}

const EPHEMERAL_MARKER: &[u8] = b"CONNECT EPHEMERAL OWNER\n";

#[cfg(unix)]
pub(crate) fn publish_ephemeral_marker(path: &Path) -> Result<()> {
    use rustix::fs::{renameat_with, RenameFlags, CWD};
    use std::{fs::OpenOptions, io::Write, os::unix::fs::OpenOptionsExt};
    let temporary = path.with_file_name(format!(
        ".connect-ephemeral-{}.owner",
        uuid::Uuid::new_v4().simple()
    ));
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&temporary)
        .map_err(|_| Error::storage())?;
    let result = (|| -> Result<()> {
        file.write_all(EPHEMERAL_MARKER)
            .map_err(|_| Error::storage())?;
        file.sync_all().map_err(|_| Error::storage())?;
        match renameat_with(CWD, &temporary, CWD, path, RenameFlags::NOREPLACE) {
            Ok(()) | Err(rustix::io::Errno::EXIST) => Ok(()),
            Err(_) => Err(Error::storage()),
        }
    })();
    let _ = std::fs::remove_file(&temporary);
    result
}

#[cfg(not(unix))]
pub(crate) fn publish_ephemeral_marker(_: &Path) -> Result<()> {
    Err(Error::new(
        "unsupported-platform",
        "Ephemeral ownership requires the qualified Unix profile",
    ))
}

pub(crate) fn validate_ephemeral_marker(path: &Path) -> Result<()> {
    let conflict = || {
        Error::new(
            "conflict",
            "Ephemeral startup requires an unused state pathname or its own marker",
        )
    };
    let metadata = std::fs::symlink_metadata(path).map_err(|_| Error::storage())?;
    if !metadata.file_type().is_file() || metadata.len() != EPHEMERAL_MARKER.len() as u64 {
        return Err(conflict());
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        if metadata.uid() != rustix::process::geteuid().as_raw()
            || metadata.permissions().mode() & 0o077 != 0
            || metadata.nlink() != 1
        {
            return Err(conflict());
        }
    }
    if std::fs::read(path).map_err(|_| Error::storage())? != EPHEMERAL_MARKER {
        return Err(conflict());
    }
    Ok(())
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use crate::{
        media_authorization::{Prepared, SnapshotFacts},
        AuthorityMode, AuthorityScope, Store,
    };
    use std::{
        sync::{
            atomic::{AtomicUsize, Ordering},
            Arc,
        },
        time::Instant,
    };

    #[test]
    fn ephemeral_runtime_state_restarts_fresh_and_does_not_create_database_files() {
        let dir = tempfile::tempdir().unwrap();
        let database = dir.path().join("memory.sqlite3");
        let owner = Store::acquire_ephemeral_ownership(&database).unwrap();
        let store = Store::initialize_ephemeral(&database, Default::default(), &owner).unwrap();
        let original = store.installation_id().unwrap();
        let identity = store.create_identity("original").unwrap();
        assert!(store.is_ephemeral());
        assert!(Store::acquire_ephemeral_ownership(&database).is_err());
        assert!(Store::initialize_ephemeral(&database, Default::default(), &owner).is_err());
        assert!(Store::open_administration(&database, Default::default()).is_err());
        assert!(store.backup(&dir.path().join("forbidden.sqlite3")).is_err());
        assert_eq!(std::fs::read(&database).unwrap(), EPHEMERAL_MARKER);
        assert!(Store::initialize(&database, Default::default()).is_err());
        assert!(!database.with_extension("sqlite3-wal").exists());
        assert!(!store.blob_directory().exists());
        let session = store.session_readers.lifecycle().unwrap();
        let snapshot = store.snapshot_reader.take(None).unwrap();
        let native = store.native_data_reader.take(None).unwrap();
        for reader in [&*session, &*snapshot, &*native] {
            let id: String = reader
                .query_row(
                    "SELECT id FROM identities WHERE id=?1",
                    [&identity.id],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(id, identity.id);
            assert!(reader.execute("DELETE FROM identities", []).is_err());
        }
        owner.retire();
        drop(owner);
        assert!(store.create_identity("stale").is_err());
        let next_owner = Store::acquire_ephemeral_ownership(&database).unwrap();
        let next = Store::initialize_ephemeral(&database, Default::default(), &next_owner).unwrap();
        assert_ne!(next.installation_id().unwrap(), original);
        let count: usize = next
            .connection()
            .unwrap()
            .query_row(
                "SELECT count(*) FROM identities WHERE id=?1",
                [&identity.id],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(count, 0);
    }

    #[test]
    fn handoff_cut_control_snapshot_does_not_wait_on_exclusive_ephemeral_sql() {
        let database = Database::memory();
        let writer = database.writer().unwrap();
        writer
            .execute_batch("CREATE TABLE locations(id INTEGER)")
            .unwrap();
        let readers = crate::events::SnapshotReader::open(&database).unwrap();
        let reader = readers.take_for_handoff_cut(None).unwrap();
        writer.execute_batch("BEGIN EXCLUSIVE").unwrap();
        let started = std::time::Instant::now();
        let err = reader
            .query_row("SELECT count(*) FROM locations", [], |r| r.get::<_, u64>(0))
            .unwrap_err();
        let elapsed = started.elapsed();
        writer.execute_batch("ROLLBACK").unwrap();
        eprintln!("held exclusive ephemeral writer, snapshot busy latency={elapsed:?} error={err}");
        assert_eq!(
            err.sqlite_error_code(),
            Some(rusqlite::ErrorCode::DatabaseBusy)
        );
        assert!(
            elapsed < Duration::from_millis(250),
            "a cut writer must release on SQL contention"
        );
        drop(reader);
        let next = readers.take(None).unwrap();
        let busy_ms: u64 = next
            .query_row("PRAGMA busy_timeout", [], |r| r.get(0))
            .unwrap();
        assert_eq!(
            busy_ms,
            crate::authority_fences::DEFAULT_WAIT.as_millis() as u64
        );
    }

    #[test]
    fn ephemeral_authority_directory_retires_after_the_last_guard() {
        let root = tempfile::tempdir().unwrap();
        let database = root.path().join("memory.sqlite3");
        let namespaces = || {
            std::fs::read_dir(root.path())
                .unwrap()
                .map(|entry| entry.unwrap().path())
                .filter(|p| {
                    p.file_name()
                        .unwrap()
                        .to_string_lossy()
                        .starts_with(".connect-ephemeral-authority-")
                })
                .collect::<std::collections::BTreeSet<_>>()
        };
        let owner = Store::acquire_ephemeral_ownership(&database).unwrap();
        let store = Store::initialize_ephemeral(&database, Default::default(), &owner).unwrap();
        let guard = store
            .try_acquire_authority(&[
                AuthorityScope::identity("fixture", AuthorityMode::Read).unwrap()
            ])
            .unwrap();
        let old = namespaces();
        assert_eq!(old.len(), 1);
        owner.retire();
        drop(owner);
        drop(store);
        assert_eq!(namespaces(), old);
        let next_owner = Store::acquire_ephemeral_ownership(&database).unwrap();
        let next = Store::initialize_ephemeral(&database, Default::default(), &next_owner).unwrap();
        let both = namespaces();
        assert_eq!(both.len(), 2);
        assert!(old.is_subset(&both));
        drop(guard);
        assert_eq!(namespaces().len(), 1);
        assert!(old.is_disjoint(&namespaces()));
        drop(next);
        drop(next_owner);
        assert!(namespaces().is_empty());
    }

    #[test]
    fn ephemeral_and_durable_installation_cannot_both_reserve_one_path() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("shared.sqlite3");
        let barrier = std::sync::Barrier::new(2);
        let (memory, durable) = std::thread::scope(|scope| {
            let memory = scope.spawn(|| {
                barrier.wait();
                Store::acquire_ephemeral_ownership(&path)
            });
            let durable = scope.spawn(|| {
                barrier.wait();
                Store::initialize(&path, Default::default())
            });
            (memory.join().unwrap(), durable.join().unwrap())
        });
        assert_ne!(
            memory.is_ok(),
            durable.is_ok(),
            "only one destination claimant may succeed"
        );
        if let Ok(owner) = memory {
            let store = Store::initialize_ephemeral(&path, Default::default(), &owner).unwrap();
            assert_eq!(std::fs::read(path).unwrap(), EPHEMERAL_MARKER);
            assert!(store.is_ephemeral());
        } else {
            assert!(!durable
                .unwrap_or_else(|error| panic!("{error:?}"))
                .is_ephemeral());
        }
    }

    #[test]
    fn ephemeral_artifact_payload_survives_finalize_and_stays_in_memory() {
        use base64::{engine::general_purpose::STANDARD, Engine as _};
        use connect_protocol::{
            conversations::CreateRequest, messages::MessageAudience, Operation, Outcome,
        };
        use sha2::{Digest, Sha256};

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("memory.sqlite3");
        let owner = Store::acquire_ephemeral_ownership(&path).unwrap();
        let store = Store::initialize_ephemeral(&path, Default::default(), &owner).unwrap();
        let identity = store.create_identity("artifact-owner").unwrap();
        let recipient = store.create_identity("artifact-recipient").unwrap();
        let _writer = crate::artifacts::bind_test_writer(&store, &[&identity.id, &recipient.id]);
        let credential = store
            .issue(
                &identity.id,
                crate::Scope::collaboration(vec!["*".into()]),
                crate::now() + 3600,
            )
            .unwrap();
        let Outcome::Conversation(room) = store
            .execute(
                &credential.id,
                &Operation::Create {
                    request_id: "artifact-room".into(),
                    request: CreateRequest::persistent(vec![recipient.id.clone()]),
                },
            )
            .unwrap()
        else {
            panic!("expected conversation")
        };
        let recipients = store.membership_snapshot(&credential.id, &room.id).unwrap();
        let participant = recipients
            .participants
            .into_iter()
            .find(|member| member.identity_id == recipient.id)
            .unwrap()
            .participant_id;
        let bytes = [0, 3, 17, 255, 0, 2];
        let Outcome::Artifact(artifact) = store
            .execute(
                &credential.id,
                &Operation::ArtifactBegin {
                    request_id: "memory-artifact".into(),
                    conversation_id: room.id.clone(),
                    name: "fixture.bin".into(),
                    media_type: "application/octet-stream".into(),
                    size: bytes.len() as u64,
                    sha256: hex::encode(Sha256::digest(bytes)),
                    to: MessageAudience::Participants(vec![participant]),
                    expires_at: None,
                },
            )
            .unwrap()
        else {
            panic!("expected artifact")
        };
        assert_eq!(
            store
                .artifact_registry()
                .unwrap()
                .metadata(&room.id, &artifact.id)
                .unwrap()
                .0
                .owner_id,
            identity.id
        );
        store
            .execute(
                &credential.id,
                &Operation::ArtifactAppend {
                    request_id: "memory-append".into(),
                    conversation_id: room.id.clone(),
                    artifact_id: artifact.id.clone(),
                    offset: 0,
                    data: STANDARD.encode(bytes),
                },
            )
            .unwrap();
        store
            .execute(
                &credential.id,
                &Operation::ArtifactFinish {
                    request_id: "memory-finish".into(),
                    conversation_id: room.id.clone(),
                    artifact_id: artifact.id.clone(),
                },
            )
            .unwrap();
        let Outcome::ArtifactChunk(chunk) = store
            .execute(
                &credential.id,
                &Operation::ArtifactGet {
                    conversation_id: room.id.clone(),
                    artifact_id: artifact.id.clone(),
                    offset: 2,
                    limit: 3,
                },
            )
            .unwrap()
        else {
            panic!("expected artifact chunk")
        };
        assert_eq!(STANDARD.decode(chunk.data).unwrap(), bytes[2..5]);
        assert!(!chunk.eof);
        assert!(!store.blob_directory().exists());
        store
            .execute(
                &credential.id,
                &Operation::ArtifactDelete {
                    request_id: "memory-delete".into(),
                    conversation_id: room.id,
                    artifact_id: artifact.id.clone(),
                },
            )
            .unwrap();
        assert!(!store
            .artifact_registry()
            .unwrap()
            .available(&artifact.id)
            .unwrap());
        let remaining: u64 = store
            .connection()
            .unwrap()
            .query_row(
                "SELECT count(*) FROM artifacts WHERE id=?1",
                [&artifact.id],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(remaining, 0);
    }

    struct RouteRevision(u64);
    impl SnapshotFacts for RouteRevision {
        fn current(&self) -> bool {
            true
        }
    }

    #[test]
    fn ephemeral_writer_contention_does_not_block_an_admitted_media_snapshot() {
        let dir = tempfile::tempdir().unwrap();
        let database = dir.path().join("memory.sqlite3");
        let owner = Store::acquire_ephemeral_ownership(&database).unwrap();
        let store =
            Arc::new(Store::initialize_ephemeral(&database, Default::default(), &owner).unwrap());
        let _observer_scope = store.packet_connections.scope().unwrap();
        let watcher = store.start_media_authorization_watcher().unwrap();
        let scope =
            AuthorityScope::identity("ephemeral-metadata-test", AuthorityMode::Read).unwrap();
        let refreshes = Arc::new(AtomicUsize::new(0));
        let handle = store
            .media_authorization_registry()
            .register_with_hints(std::slice::from_ref(&scope), {
                let scope = scope.clone();
                let store = Arc::downgrade(&store);
                let refreshes = refreshes.clone();
                move || {
                    let store = store.upgrade().ok_or_else(Error::forbidden)?;
                    let custody = store.try_acquire_authority(std::slice::from_ref(&scope))?;
                    let observation = store.packet_connections.observe()?;
                    let reader = store.packet_connections.connection(&observation, None)?;
                    let revision = reader
                        .query_row("SELECT COUNT(*) FROM installation", [], |r| r.get(0))
                        .map_err(|_| Error::storage())?;
                    refreshes.fetch_add(1, Ordering::Relaxed);
                    Prepared::new(
                        Arc::new(RouteRevision(revision)),
                        custody,
                        Instant::now() + Duration::from_secs(10),
                    )
                }
            })
            .unwrap();
        let cutoff = Instant::now() + Duration::from_secs(1);
        let original = loop {
            if let Ok(lease) = handle.admit() {
                break lease;
            }
            assert!(
                Instant::now() < cutoff,
                "ephemeral route snapshot was never published"
            );
            std::thread::sleep(Duration::from_millis(1));
        };
        let mut writer = store.connection().unwrap();
        let tx = writer
            .transaction_with_behavior(rusqlite::TransactionBehavior::Exclusive)
            .unwrap();
        {
            let observation = store.packet_connections.observe().unwrap();
            let reader = store
                .packet_connections
                .connection(&observation, None)
                .unwrap();
            let refusal = reader
                .query_row("SELECT COUNT(*) FROM installation", [], |r| {
                    r.get::<_, u64>(0)
                })
                .unwrap_err();
            assert_eq!(
                refusal.sqlite_error_code(),
                Some(rusqlite::ErrorCode::DatabaseBusy)
            );
        }
        for _ in 0..128 {
            let packet = handle.admit_original(original.stamp()).unwrap();
            assert_eq!(packet.facts().0, 1);
            assert!(packet.current());
        }
        assert_eq!(refreshes.load(Ordering::Relaxed), 1);
        tx.rollback().unwrap();
        drop(writer);
        let observation = store.packet_connections.observe().unwrap();
        let reader = store
            .packet_connections
            .connection(&observation, None)
            .unwrap();
        let recovered: u64 = reader
            .query_row("SELECT COUNT(*) FROM installation", [], |r| r.get(0))
            .unwrap();
        assert_eq!(recovered, 1);
        drop(reader);
        drop(original);
        drop(handle);
        drop(watcher);
    }
}
