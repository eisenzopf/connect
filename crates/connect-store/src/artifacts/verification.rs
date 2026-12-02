//! Verify one immutable upload outside the control writer. Every 32 KiB
//! SQLite read checks the original revision and closes before hashing or I/O.
use super::{expired, final_blob_name, metadata};
use crate::{database::Database, Actor, Store};
use connect_protocol::{Artifact, Error, Operation, Result};
use rusqlite::{Connection, DatabaseName};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{File, OpenOptions},
    io::{Read, Write},
    path::{Path, PathBuf},
    sync::{Condvar, LazyLock, Mutex},
    time::{Duration, Instant},
};

pub(super) const CHUNK_BYTES: usize = 32_768;
const PROCESS_WORKERS: usize = 2;
const PROCESS_QUEUE: usize = 8;
type UploadKey = (PathBuf, String);
struct Capacity {
    // Installation qualifies filenames; authenticated tenant IDs span workers.
    active: BTreeMap<UploadKey, String>,
    cleaning: BTreeSet<UploadKey>,
    waiting: usize,
}
static POOL: LazyLock<(Mutex<Capacity>, Condvar)> = LazyLock::new(|| {
    (
        Mutex::new(Capacity {
            active: BTreeMap::new(),
            cleaning: BTreeSet::new(),
            waiting: 0,
        }),
        Condvar::new(),
    )
});
struct Verified {
    worker: std::thread::ThreadId,
    owner: String,
    conversation: String,
    digest: String,
    size: u64,
    revision: u64,
    blob: Result<String>,
}
pub(crate) struct Uploads {
    pub(super) database: Database,
    proofs: Mutex<BTreeMap<String, Verified>>,
    pub(super) windows: Mutex<BTreeMap<String, super::read::Window>>,
    #[cfg(test)]
    pub(in crate::artifacts) hold: Mutex<Option<std::sync::Arc<dyn Fn(&str) + Send + Sync>>>,
}
pub(crate) struct Reservation<'a> {
    uploads: &'a Uploads,
    key: UploadKey,
}
impl Drop for Reservation<'_> {
    fn drop(&mut self) {
        self.uploads
            .proofs
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(&self.key.1);
        self.uploads
            .windows
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(&self.key.1);
        POOL.0
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .active
            .remove(&self.key);
        POOL.1.notify_all();
    }
}

pub(crate) struct Cleanup(UploadKey);
impl Drop for Cleanup {
    fn drop(&mut self) {
        POOL.0
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .cleaning
            .remove(&self.0);
        POOL.1.notify_all();
    }
}
pub(crate) fn pin_cleanup(path: &Path, id: &str) -> Result<Option<Cleanup>> {
    let key = (path.to_owned(), id.to_owned());
    let mut pool = POOL.0.lock().map_err(|_| Error::storage())?;
    if !pool.cleaning.is_empty() || pool.active.contains_key(&key) {
        return Ok(None);
    }
    pool.cleaning.insert(key.clone());
    Ok(Some(Cleanup(key)))
}
fn capacity() -> Error {
    Error::new(
        "capacity-exceeded",
        "Artifact verification capacity is occupied; retry the original request",
    )
}
impl Uploads {
    pub(crate) fn new(database: Database) -> Self {
        Self {
            database,
            proofs: Mutex::new(BTreeMap::new()),
            windows: Mutex::new(BTreeMap::new()),
            #[cfg(test)]
            hold: Mutex::new(None),
        }
    }
    pub(super) fn reserve(&self, key: UploadKey, tenant: String) -> Result<Reservation<'_>> {
        let mut pool = POOL.0.lock().map_err(|_| Error::storage())?;
        let until = Instant::now() + Duration::from_secs(10);
        loop {
            if pool
                .active
                .iter()
                .any(|((path, _), owner)| path == &key.0 && owner == &tenant)
                || pool.active.contains_key(&key)
            {
                return Err(capacity());
            }
            if !pool.cleaning.contains(&key)
                && pool.active.len() < PROCESS_WORKERS
                && !pool.active.values().any(|current| current == &tenant)
            {
                pool.active.insert(key.clone(), tenant);
                return Ok(Reservation { uploads: self, key });
            }
            let remaining = until.saturating_duration_since(Instant::now());
            if pool.waiting >= PROCESS_QUEUE || remaining.is_zero() {
                return Err(capacity());
            }
            pool.waiting += 1;
            let (next, _) = POOL
                .1
                .wait_timeout(pool, remaining)
                .map_err(|_| Error::storage())?;
            pool = next;
            pool.waiting -= 1;
        }
    }
    pub(super) fn verified_blob(
        &self,
        artifact: &Artifact,
        current_revision: u64,
    ) -> Result<(String, u64)> {
        let proofs = self.proofs.lock().map_err(|_| Error::storage())?;
        let proof = proofs
            .get(&artifact.id)
            .filter(|p| {
                p.worker == std::thread::current().id()
                    && p.conversation == artifact.conversation_id
                    && p.owner == artifact.owner_id
                    && p.size == artifact.size
                    && p.digest == artifact.sha256
                    && p.revision == current_revision
            })
            .ok_or_else(Error::storage)?;
        Ok((proof.blob.clone()?, proof.revision))
    }
}

impl Store {
    /// All task/grant/command policies and the business receipt are checked
    /// again by the original transaction while this reservation remains live.
    pub(crate) fn prepare_artifact_io<'a>(
        &'a self,
        operation: &Operation,
        context: Option<&crate::artifact_links::TaskLinkContext>,
        authorize: impl FnOnce(&Connection) -> Result<Option<Actor>>,
    ) -> Result<Option<Reservation<'a>>> {
        if matches!(
            operation,
            Operation::ArtifactGet { .. } | Operation::ArtifactLinkGet { .. }
        ) {
            return self.prepare_artifact_window(operation, context, authorize);
        }
        let Operation::ArtifactFinish {
            conversation_id,
            artifact_id,
            ..
        } = operation
        else {
            return Ok(None);
        };
        let snapshot = (|| {
            // Metadata only. Use the existing bounded control handle; no file
            // bytes or file handles exist here and no worker waits for a slot.
            let mut connection = self.connection()?;
            let c = connection.transaction().map_err(|_| Error::storage())?;
            let Some(actor) = authorize(&c)? else {
                return Ok(None);
            };
            actor.require(operation.required_scope())?;
            let audience = crate::operations::resources::authorize(&c, &actor, operation, self)?;
            if audience.iter().any(|id| !actor.permits_recipient(id)) {
                return Err(Error::forbidden());
            }
            let artifact = metadata(&c, conversation_id, artifact_id)?;
            if expired(&artifact)
                || artifact.owner_id != actor.identity_id
                || artifact.state != "uploading"
                || artifact.received != artifact.size
            {
                return Ok(None);
            }
            let (revision,tenant):(u64,String)=c.query_row(
                "SELECT a.state_revision,c.tenant_id FROM artifacts a JOIN conversations c ON a.conversation_id=c.id WHERE a.id=?1",
                [artifact_id], |r|Ok((r.get(0)?,r.get(1)?))).map_err(|_|Error::storage())?;
            Ok(Some((artifact, revision, tenant)))
        })();
        let (artifact, revision, tenant) = match snapshot {
            Ok(Some(snapshot)) => snapshot,
            Ok(None) => return Ok(None),
            Err(e) if e.code != "storage-unavailable" => return Ok(None),
            Err(e) => return Err(e),
        };
        let key = (self.path.clone(), artifact.id.clone());
        let reservation = self.uploads.reserve(key, tenant)?;
        let blob = verify_chunks(self, &artifact, revision);
        #[cfg(test)]
        {
            let hook = self
                .uploads
                .hold
                .lock()
                .map_err(|_| Error::storage())?
                .clone();
            if let Some(hook) = hook {
                hook(&artifact.id);
            }
        }
        self.uploads
            .proofs
            .lock()
            .map_err(|_| Error::storage())?
            .insert(
                artifact.id,
                Verified {
                    worker: std::thread::current().id(),
                    owner: artifact.owner_id,
                    conversation: artifact.conversation_id,
                    digest: artifact.sha256,
                    size: artifact.size,
                    revision,
                    blob,
                },
            );
        Ok(Some(reservation))
    }
}

struct Temporary {
    path: PathBuf,
    file: File,
}
impl Drop for Temporary {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}
fn temporary(directory: &Path, id: &str) -> Result<Temporary> {
    let path = directory.join(format!(".{id}.{}.tmp", uuid::Uuid::new_v4()));
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let file = options.open(&path).map_err(|_| Error::storage())?;
    // Cleanup on another process may discover our unique name between create
    // and flock. It can only win before any file bytes have been written.
    fs2::FileExt::try_lock_exclusive(&file).map_err(|_| Error::storage())?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if file.metadata().map_err(|_| Error::storage())?.nlink() != 1 {
            return Err(Error::storage());
        }
    }
    Ok(Temporary { path, file })
}
/// The random temporary name is single-use, so a process crash makes an
/// unlocked partial immediately collectible even if the upload never expires.
pub(crate) fn reclaim_temporary(entry: &std::fs::DirEntry) -> Result<bool> {
    let mut options = OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        let flags = rustix::fs::OFlags::NOFOLLOW | rustix::fs::OFlags::NONBLOCK;
        options.custom_flags(flags.bits() as i32);
    }
    match entry.file_type() {
        Ok(kind) if !kind.is_file() => return Ok(false),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(_) => return Err(Error::storage()),
        _ => (),
    }
    let file = match options.open(entry.path()) {
        Ok(file) => file,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(_) => return Err(Error::storage()),
    };
    match fs2::FileExt::try_lock_exclusive(&file) {
        Ok(()) => (),
        Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => return Ok(false),
        Err(_) => return Err(Error::storage()),
    }
    if !file.metadata().map_err(|_| Error::storage())?.is_file() {
        return Ok(false);
    }
    match std::fs::remove_file(entry.path()) {
        Ok(()) => Ok(true),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(_) => Err(Error::storage()),
    }
}

#[cfg(test)]
pub(in crate::artifacts) fn crash_fixture_temp(directory: &Path, id: &str, marker: &Path) -> ! {
    use std::io::Read;
    let mut staged = temporary(directory, id).expect("create owned crash-fixture temp");
    staged
        .file
        .write_all(b"partial")
        .expect("write crash-fixture temp");
    std::fs::write(marker, staged.path.as_os_str().as_encoded_bytes()).expect("notify parent");
    let mut released = [0];
    let _ = std::io::stdin().read(&mut released);
    std::process::exit(0); // Intentionally skip Temporary::drop, as on a crash.
}

fn verify_chunks(store: &Store, artifact: &Artifact, revision: u64) -> Result<String> {
    let name = final_blob_name(&artifact.id)?;
    let destination = store.blob_directory.join(&name);
    let mut private = if store.is_ephemeral() {
        None
    } else {
        Some(temporary(&store.blob_directory, &artifact.id)?)
    };
    let mut reader = store.uploads.database.reader(Duration::from_secs(2))?;
    let mut bytes = vec![0u8; CHUNK_BYTES];
    let mut hash = Sha256::new();
    let mut offset = 0u64;
    while offset < artifact.size {
        let amount = (artifact.size - offset).min(CHUNK_BYTES as u64) as usize;
        read_sql_chunk(
            &mut reader,
            artifact,
            revision,
            offset,
            &mut bytes[..amount],
        )?;
        hash.update(&bytes[..amount]);
        if let Some(private) = &mut private {
            private
                .file
                .write_all(&bytes[..amount])
                .map_err(|_| Error::storage())?;
        }
        offset += amount as u64;
    }
    if hex::encode(hash.finalize()) != artifact.sha256 {
        return Err(Error::new(
            "digest-mismatch",
            "Artifact SHA-256 does not match",
        ));
    }
    if let Some(private) = private {
        if destination.exists() {
            let metadata = std::fs::symlink_metadata(&destination).map_err(|_| Error::storage())?;
            if !metadata.file_type().is_file() || metadata.len() != artifact.size {
                return Err(Error::storage());
            }
            let mut file = File::open(&destination).map_err(|_| Error::storage())?;
            let mut digest = Sha256::new();
            loop {
                let n = file.read(&mut bytes).map_err(|_| Error::storage())?;
                if n == 0 {
                    break;
                }
                digest.update(&bytes[..n]);
            }
            if hex::encode(digest.finalize()) != artifact.sha256 {
                return Err(Error::storage());
            }
        } else {
            private.file.sync_all().map_err(|_| Error::storage())?;
            std::fs::rename(&private.path, &destination).map_err(|_| Error::storage())?;
        }
        File::open(&store.blob_directory)
            .and_then(|dir| dir.sync_all())
            .map_err(|_| Error::storage())?;
    }
    Ok(name)
}

pub(super) fn read_sql_chunk(
    reader: &mut Connection,
    artifact: &Artifact,
    revision: u64,
    offset: u64,
    bytes: &mut [u8],
) -> Result<()> {
    let tx = reader.transaction().map_err(|_| Error::storage())?;
    let row_id:i64=tx.query_row("SELECT rowid FROM artifacts WHERE id=?1 AND state_revision=?2 AND state=?3 AND (expires_at IS NULL OR expires_at>strftime('%s','now'))",
        rusqlite::params![artifact.id,revision,artifact.state], |row|row.get(0)).map_err(|_|Error::storage())?;
    let blob = tx
        .blob_open(DatabaseName::Main, "artifacts", "content", row_id, true)
        .map_err(|_| Error::storage())?;
    if blob.len() as u64 != artifact.size {
        return Err(Error::storage());
    }
    blob.read_at_exact(
        bytes,
        usize::try_from(offset).map_err(|_| Error::storage())?,
    )
    .map_err(|_| Error::storage())?;
    Ok(())
}
