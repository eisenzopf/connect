//! Verify one immutable upload outside the control writer. Every 32 KiB
//! segment is read from immutable staging after releasing the SQL handle.
use super::{expired, final_blob_name, io, journal::Piece};
use crate::{database::Database, Actor, Store};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use connect_protocol::{Artifact, Error, Operation, Result};
use rusqlite::Connection;
use sha2::{Digest, Sha256};
use std::sync::Arc;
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
    snapshots: BTreeSet<PathBuf>,
    waiting: usize,
}
static POOL: LazyLock<(Mutex<Capacity>, Condvar)> = LazyLock::new(|| {
    (
        Mutex::new(Capacity {
            active: BTreeMap::new(),
            cleaning: BTreeSet::new(),
            snapshots: BTreeSet::new(),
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
struct Staged {
    worker: std::thread::ThreadId,
    revision: u64,
    at: u64,
    encoded: [u8; 32],
    result: Result<(Piece, Option<Arc<[u8]>>)>,
}
pub(crate) struct Uploads {
    pub(super) pending: Mutex<Option<super::command::Pending>>,
    pub(crate) effect: Mutex<Option<crate::tasks::PendingEffect>>,
    staged: Mutex<BTreeMap<String, Staged>>,
    proofs: Mutex<BTreeMap<String, Verified>>,
    pub(super) windows: Mutex<BTreeMap<String, super::read::Window>>,
    #[cfg(feature = "test-support")]
    progress: Mutex<Option<std::sync::Arc<dyn Fn(&str) + Send + Sync>>>,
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
            .staged
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(&self.key.1);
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
    if pool.snapshots.contains(path)
        || pool.cleaning.iter().any(|(p, _)| p == path)
        || pool.active.keys().any(|(p, _)| p == path)
    {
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
    pub(crate) fn new(_database: Database) -> Self {
        Self {
            pending: Mutex::new(None),
            effect: Mutex::new(None),
            staged: Mutex::new(BTreeMap::new()),
            proofs: Mutex::new(BTreeMap::new()),
            windows: Mutex::new(BTreeMap::new()),
            #[cfg(feature = "test-support")]
            progress: Mutex::new(None),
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
            if !pool.cleaning.iter().any(|(p, _)| p == &key.0)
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
    pub(super) fn range(
        &self,
        artifact: &Artifact,
        revision: u64,
        encoded: &str,
    ) -> Result<(Piece, Option<Arc<[u8]>>)> {
        let map = self.staged.lock().map_err(io)?;
        let expected: [u8; 32] = Sha256::digest(encoded.as_bytes()).into();
        let range = map
            .get(&artifact.id)
            .filter(|r| {
                r.worker == std::thread::current().id()
                    && r.revision == revision
                    && r.at == artifact.received
                    && r.encoded == expected
            })
            .ok_or_else(Error::storage)?;
        range.result.clone()
    }
    pub(super) fn verified_blob(
        &self,
        artifact: &Artifact,
        current_revision: u64,
        now: i64,
        current: bool,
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
        super::rules::verification(
            artifact,
            current_revision,
            now,
            current,
            proof.revision,
            &proof.blob,
        )?;
        Ok((proof.blob.clone()?, proof.revision))
    }
}

impl Store {
    /// Pause a multi-piece upload after the first piece has been hashed and
    /// copied, while the verifier still has unread pieces. No registry lock is held.
    #[cfg(feature = "test-support")]
    pub fn set_artifact_verification_hook_for_test(
        &self,
        hook: Option<std::sync::Arc<dyn Fn(&str) + Send + Sync>>,
    ) -> Result<()> {
        *self.uploads.progress.lock().map_err(|_| Error::storage())? = hook;
        Ok(())
    }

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
        let (conversation_id, artifact_id, range) = match operation {
            Operation::ArtifactFinish {
                conversation_id,
                artifact_id,
                ..
            } => (conversation_id, artifact_id, None),
            Operation::ArtifactAppend {
                conversation_id,
                artifact_id,
                offset,
                data,
                ..
            }
            | Operation::ArtifactLinkAppend {
                conversation_id,
                artifact_id,
                offset,
                data,
                ..
            } => (conversation_id, artifact_id, Some((*offset, data))),
            _ => return Ok(None),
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
            crate::artifact_links::check_operation(&c, &actor, operation, context, self)?;
            let registry = super::registry(&c)?;
            if context.is_none()
                && registry
                    .answer(
                        &actor.identity_id,
                        operation.request_id().ok_or_else(Error::forbidden)?,
                    )?
                    .is_some()
            {
                return Ok(None);
            }
            let audience = crate::operations::resources::authorize(&c, &actor, operation, self)?;
            if audience.iter().any(|id| !actor.permits_recipient(id)) {
                return Err(Error::forbidden());
            }
            let (artifact, revision) = registry.metadata(conversation_id, artifact_id)?;
            if expired(&artifact)
                || artifact.owner_id != actor.identity_id
                || artifact.state != "uploading"
                || range.map_or(artifact.received != artifact.size, |(offset, _)| {
                    offset != artifact.received
                })
            {
                return Ok(None);
            }
            let tenant = crate::transitions::authority::tenant(&c, &actor)?;
            Ok(Some((artifact, revision, tenant, actor.expires_at)))
        })();
        let (artifact, revision, tenant, actor_until) = match snapshot {
            Ok(Some(snapshot)) => snapshot,
            Ok(None) => return Ok(None),
            Err(e) if e.code != "storage-unavailable" => return Ok(None),
            Err(e) => return Err(e),
        };
        let key = (self.path.clone(), artifact.id.clone());
        let reservation = self.uploads.reserve(key, tenant)?;
        // This permit owns the bounded IO slot. No worker may hash or
        // stage bytes before the generated transition accepts its offset.
        let at = crate::now();
        super::rules::request(
            operation,
            &artifact,
            revision,
            at,
            at < actor_until,
            reservation.key.1 == artifact.id,
        )?;
        if let Some((at, data)) = range {
            let result = stage(self, &artifact, at, data);
            self.uploads.staged.lock().map_err(io)?.insert(
                artifact.id.clone(),
                Staged {
                    worker: std::thread::current().id(),
                    revision,
                    at,
                    encoded: Sha256::digest(data.as_bytes()).into(),
                    result,
                },
            );
            return Ok(Some(reservation));
        }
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

fn install(temp: &Temporary, path: &Path) -> Result<()> {
    #[cfg(unix)]
    rustix::fs::renameat_with(
        rustix::fs::CWD,
        &temp.path,
        rustix::fs::CWD,
        path,
        rustix::fs::RenameFlags::NOREPLACE,
    )
    .map_err(io)?;
    #[cfg(not(unix))]
    {
        std::fs::hard_link(&temp.path, path).map_err(io)?;
        std::fs::remove_file(&temp.path).map_err(io)?;
    }
    Ok(())
}
fn publish(store: &Store, temp: &Temporary, name: &str) -> Result<()> {
    let path = store.blob_directory.join(name);
    temp.file.sync_all().map_err(io)?;
    // Install without replacing an existing generation. A crash after
    // installation cannot authorize a read until the receipt commits.
    install(temp, &path)?;
    File::open(&store.blob_directory)
        .and_then(|dir| dir.sync_all())
        .map_err(io)
}
fn stage(
    store: &Store,
    artifact: &Artifact,
    offset: u64,
    data: &str,
) -> Result<(Piece, Option<Arc<[u8]>>)> {
    if data.len()
        > base64::encoded_len(store.limits.artifact_chunk_bytes as usize, true)
            .ok_or_else(Error::storage)?
    {
        return Err(super::invalid("Artifact chunk exceeds configured bounds"));
    }
    let bytes = STANDARD
        .decode(data)
        .map_err(|_| super::invalid("Artifact chunk requires padded base64"))?;
    if bytes.is_empty()
        || bytes.len() > store.limits.artifact_chunk_bytes as usize
        || offset
            .checked_add(bytes.len() as u64)
            .is_none_or(|end| end > artifact.size)
    {
        return Err(super::invalid(
            "Artifact chunk exceeds declared size or bounds",
        ));
    }
    let name = format!("{}.blob", uuid::Uuid::new_v4());
    let p = Piece {
        name,
        offset,
        size: bytes.len() as u64,
        sha256: hex::encode(Sha256::digest(&bytes)),
    };
    if store.is_ephemeral() {
        return Ok((p, Some(bytes.into())));
    }
    let mut temp = temporary(&store.blob_directory, &artifact.id)?;
    temp.file.write_all(&bytes).map_err(io)?;
    publish(store, &temp, &p.name)?;
    Ok((p, None))
}
pub(crate) fn stage_record(
    store: &Store,
    name: &str,
    body: &[u8],
    manifest: &[u8],
) -> Result<Cleanup> {
    if !super::valid_blob_name(name) {
        return Err(Error::storage());
    }
    let id = name.strip_suffix(".blob").ok_or_else(Error::storage)?;
    let pin = pin_cleanup(&store.path, id)?.ok_or_else(capacity)?;
    let mut file = temporary(&store.blob_directory, id)?;
    file.file
        .write_all(body)
        .and_then(|_| file.file.write_all(manifest))
        .map_err(io)?;
    publish(store, &file, name)?;
    Ok(pin)
}
pub(super) fn open_blob(store: &Store, name: &str, size: u64) -> Result<File> {
    open_private_blob(&store.blob_directory, name, size)
}
pub(crate) fn open_private_blob(directory: &Path, name: &str, size: u64) -> Result<File> {
    if !super::valid_blob_name(name) {
        return Err(Error::storage());
    }
    let mut options = OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(
            (rustix::fs::OFlags::NOFOLLOW | rustix::fs::OFlags::NONBLOCK).bits() as i32,
        );
    }
    let file = options.open(directory.join(name)).map_err(io)?;
    let meta = file.metadata().map_err(io)?;
    if !meta.file_type().is_file() || meta.len() != size {
        return Err(Error::storage());
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if meta.nlink() != 1 || meta.mode() & 0o077 != 0 {
            return Err(Error::storage());
        }
    }
    Ok(file)
}
pub(crate) fn verify_blob(store: &Store, blob: &crate::SnapshotBlob) -> Result<()> {
    let mut reader = open_blob(store, &blob.name, blob.size)?;
    let mut hash = Sha256::new();
    let mut buffer = vec![0u8; CHUNK_BYTES];
    loop {
        let count = reader.read(&mut buffer).map_err(io)?;
        if count == 0 {
            break;
        }
        hash.update(&buffer[..count]);
    }
    if hex::encode(hash.finalize()) != blob.sha256 {
        return Err(Error::storage());
    }
    Ok(())
}
fn verify_chunks(store: &Store, artifact: &Artifact, revision: u64) -> Result<String> {
    let registry = store.artifact_registry()?;
    let pieces = {
        let state = registry.state.lock().map_err(io)?;
        let u = state
            .uploads
            .get(&artifact.id)
            .filter(|u| u.metadata == *artifact && u.revision == revision)
            .ok_or_else(Error::storage)?;
        u.pieces.clone()
    };
    let name = final_blob_name(&artifact.id)?;
    let mut candidate = if store.is_ephemeral() {
        None
    } else {
        Some(temporary(&store.blob_directory, &artifact.id)?)
    };
    let mut hash = Sha256::new();
    let mut offset = 0;
    for piece in pieces {
        if piece.offset != offset
            || piece.size == 0
            || piece.size > store.limits.artifact_chunk_bytes as u64
        {
            return Err(Error::storage());
        }
        let bytes: Arc<[u8]> = if store.is_ephemeral() {
            registry
                .state
                .lock()
                .map_err(io)?
                .memory
                .get(&piece.name)
                .cloned()
                .ok_or_else(Error::storage)?
        } else {
            let mut data = vec![0; piece.size as usize];
            open_blob(store, &piece.name, piece.size)?
                .read_exact(&mut data)
                .map_err(io)?;
            data.into()
        };
        if bytes.len() as u64 != piece.size || hex::encode(Sha256::digest(&bytes)) != piece.sha256 {
            return Err(Error::storage());
        }
        hash.update(&bytes);
        if let Some(temp) = candidate.as_mut() {
            temp.file.write_all(&bytes).map_err(io)?;
        }
        #[cfg(feature = "test-support")]
        if offset == 0 && piece.size < artifact.size {
            let hook = store.uploads.progress.lock().map_err(io)?.clone();
            if let Some(hook) = hook {
                hook(&artifact.id);
            }
        }
        offset += piece.size;
    }
    if offset != artifact.size || hex::encode(hash.finalize()) != artifact.sha256 {
        return Err(Error::new(
            "digest-mismatch",
            "Artifact SHA-256 does not match",
        ));
    }
    if let Some(temp) = candidate {
        if store.blob_directory.join(&name).try_exists().map_err(io)? {
            verify_blob(
                store,
                &crate::SnapshotBlob {
                    name: name.clone(),
                    size: artifact.size,
                    sha256: artifact.sha256.clone(),
                },
            )?;
        } else {
            publish(store, &temp, &name)?;
        }
    }
    Ok(name)
}

pub(crate) struct SnapshotPin(PathBuf);
impl Drop for SnapshotPin {
    fn drop(&mut self) {
        POOL.0
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .snapshots
            .remove(&self.0);
    }
}
pub(crate) fn pin_snapshot(path: &Path) -> Result<SnapshotPin> {
    let mut pool = POOL.0.lock().map_err(io)?;
    if pool.cleaning.iter().any(|(p, _)| p == path) || !pool.snapshots.insert(path.to_owned()) {
        return Err(capacity());
    }
    Ok(SnapshotPin(path.to_owned()))
}
/// Copy only the ranges and published files named by the captured facts.
/// A partial file cannot replace a previously sealed blob.
pub(crate) fn copy_snapshot(store: &Store, destination: &Path) -> Result<()> {
    let blobs = Store::snapshot_blobs(destination, crate::now())?;
    if blobs.is_empty() {
        return Ok(());
    }
    let root = Store::create_blob_directory(destination)?;
    for blob in blobs {
        let mut reader = open_blob(store, &blob.name, blob.size)?;
        let id = blob.name.strip_suffix(".blob").ok_or_else(Error::storage)?;
        let mut temp = temporary(&root, id)?;
        let mut hash = Sha256::new();
        let mut buf = vec![0u8; CHUNK_BYTES];
        let mut copied = 0u64;
        loop {
            let n = reader.read(&mut buf).map_err(io)?;
            if n == 0 {
                break;
            }
            copied += n as u64;
            if copied > blob.size {
                return Err(Error::storage());
            }
            temp.file.write_all(&buf[..n]).map_err(io)?;
            hash.update(&buf[..n]);
        }
        if copied != blob.size || hex::encode(hash.finalize()) != blob.sha256 {
            return Err(Error::storage());
        }
        temp.file.sync_all().map_err(io)?;
        install(&temp, &root.join(&blob.name))?;
    }
    File::open(root).and_then(|dir| dir.sync_all()).map_err(io)
}
