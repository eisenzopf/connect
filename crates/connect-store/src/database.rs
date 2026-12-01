//! Open the command writer and bounded control readers on the same database.
use connect_protocol::{Error, Result};
use rusqlite::{Connection, OpenFlags};
use std::{
    path::{Path, PathBuf},
    time::Duration,
};

#[derive(Clone)]
pub(crate) enum Database {
    File(PathBuf),
    Memory(String),
}

impl Database {
    pub(crate) fn file(path: &Path) -> Self {
        Self::File(path.into())
    }

    pub(crate) fn memory() -> Self {
        // The leading slash lets independent handles share this one VFS
        // database. A new runtime always gets a new, process-local name.
        Self::Memory(format!(
            "file:/connect-{}?vfs=memdb",
            uuid::Uuid::new_v4().simple()
        ))
    }

    pub(crate) fn is_memory(&self) -> bool {
        matches!(self, Self::Memory(_))
    }

    fn open(&self, read_only: bool) -> Result<Connection> {
        let connection = match self {
            Self::File(path) => Connection::open_with_flags(
                path,
                if read_only {
                    OpenFlags::SQLITE_OPEN_READ_ONLY
                } else {
                    OpenFlags::SQLITE_OPEN_READ_WRITE
                },
            ),
            Self::Memory(uri) => Connection::open_with_flags(
                uri,
                OpenFlags::SQLITE_OPEN_READ_WRITE
                    | OpenFlags::SQLITE_OPEN_CREATE
                    | OpenFlags::SQLITE_OPEN_URI
                    | OpenFlags::SQLITE_OPEN_PRIVATE_CACHE,
            ),
        }
        .map_err(|_| Error::storage())?;
        if self.is_memory() {
            connection
                .execute_batch("PRAGMA temp_store=MEMORY")
                .map_err(|_| Error::storage())?;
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
        assert!(!database.exists());
        assert!(!database.with_extension("sqlite3-wal").exists());
        assert!(!store.blob_directory().exists());
        assert_eq!(store.path().metadata().unwrap().len(), 0);
        for reader in [
            store.session_readers.lifecycle().unwrap(),
            store.snapshot_reader.take(None).unwrap(),
            store.native_data_reader.take(None).unwrap(),
        ] {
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
                    request: CreateRequest::persistent(vec![]),
                },
            )
            .unwrap()
        else {
            panic!("expected conversation")
        };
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
                    to: MessageAudience::all(),
                    expires_at: None,
                },
            )
            .unwrap()
        else {
            panic!("expected artifact")
        };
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
        let remaining: u64 = store
            .connection()
            .unwrap()
            .query_row(
                "SELECT length(content) FROM artifacts WHERE id=?1",
                [artifact.id],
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
        store
            .connection()
            .unwrap()
            .execute_batch(
                "CREATE TABLE fixture_route(revision INTEGER);
             INSERT INTO fixture_route VALUES(1);",
            )
            .unwrap();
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
                        .query_row("SELECT revision FROM fixture_route", [], |r| r.get(0))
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
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .unwrap();
        tx.execute("UPDATE fixture_route SET revision=2", [])
            .unwrap();
        {
            let observation = store.packet_connections.observe().unwrap();
            let reader = store
                .packet_connections
                .connection(&observation, None)
                .unwrap();
            let refusal = reader
                .query_row("SELECT revision FROM fixture_route", [], |r| {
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
            .query_row("SELECT revision FROM fixture_route", [], |r| r.get(0))
            .unwrap();
        assert_eq!(recovered, 1);
        drop(reader);
        drop(original);
        drop(handle);
        drop(watcher);
    }
}
