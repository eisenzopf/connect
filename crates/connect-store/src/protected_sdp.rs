//! Immutable private descriptions. Legacy parent fields are commitments.
//! Their private journal proofs bind each one to an exact scoped object.
use crate::Store;
use connect_durable::IdCodec;
use connect_protocol::{
    connection_control::OfferIntent, webrtc_ice_restart::MAX_SDP_BYTES, Error, Result,
};
use ring::{
    aead, hmac,
    rand::{SecureRandom, SystemRandom},
};
use rusqlite::Connection;
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    fs,
    io::{Read, Write},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};

pub(crate) mod capture;
pub(crate) mod ice;
mod inventory;
pub(crate) mod journal;
pub(crate) mod parent;
pub(crate) mod policy;
pub(crate) mod replacement;
#[cfg(test)]
mod tests;

const PREFIX: &str = "sdp1_";
const NONCE: usize = 12;
const TAG: usize = 16;
type Objects = BTreeMap<String, Vec<u8>>;

enum Storage {
    Memory(Mutex<Objects>),
    Disk(PathBuf),
}

pub(crate) struct Vault {
    pub(crate) ice: journal::Index,
    pub(crate) preparations: crate::connection_control::preparation::Index,
    parents: parent::Index,
    storage: Storage,
    refs: hmac::Key,
    cipher: aead::LessSafeKey,
}

fn io<T>(_: T) -> Error {
    Error::storage()
}

fn identifier(reference: &str) -> Result<()> {
    let suffix = reference.strip_prefix(PREFIX).ok_or_else(Error::storage)?;
    if suffix.len() != 64
        || !suffix
            .bytes()
            .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
    {
        return Err(Error::storage());
    }
    Ok(())
}

fn private(meta: &fs::Metadata, directory: bool) -> Result<()> {
    if (directory && !meta.is_dir()) || (!directory && !meta.is_file()) {
        return Err(Error::storage());
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if meta.mode() & 0o077 != 0 || (!directory && meta.nlink() != 1) {
            return Err(Error::storage());
        }
    }
    Ok(())
}

fn directory(root: &Path, create: bool) -> Result<()> {
    if create {
        let mut builder = fs::DirBuilder::new();
        #[cfg(unix)]
        std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
        match builder.create(root) {
            Ok(()) => {
                let parent = root
                    .parent()
                    .filter(|p| !p.as_os_str().is_empty())
                    .unwrap_or(Path::new("."));
                fs::File::open(parent)
                    .and_then(|f| f.sync_all())
                    .map_err(io)?;
            }
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => (),
            Err(e) => return Err(io(e)),
        }
    }
    private(&fs::symlink_metadata(root).map_err(io)?, true)
}

impl Storage {
    fn read(&self, reference: &str) -> Result<Vec<u8>> {
        identifier(reference)?;
        let bytes = match self {
            Self::Memory(objects) => objects
                .lock()
                .map_err(io)?
                .get(reference)
                .cloned()
                .ok_or_else(Error::storage)?,
            Self::Disk(root) => {
                directory(root, false)?;
                let path = root.join(reference);
                let meta = fs::symlink_metadata(&path).map_err(io)?;
                private(&meta, false)?;
                let file = fs::File::open(path).map_err(io)?;
                let actual = file.metadata().map_err(io)?;
                private(&actual, false)?;
                #[cfg(unix)]
                {
                    use std::os::unix::fs::MetadataExt;
                    if actual.dev() != meta.dev() || actual.ino() != meta.ino() {
                        return Err(Error::storage());
                    }
                }
                let mut data = Vec::new();
                file.take((MAX_SDP_BYTES + NONCE + TAG + 1) as u64)
                    .read_to_end(&mut data)
                    .map_err(io)?;
                data
            }
        };
        if !(NONCE + TAG + 1..=MAX_SDP_BYTES + NONCE + TAG).contains(&bytes.len()) {
            return Err(Error::storage());
        }
        Ok(bytes)
    }

    // Fsync both the payload and its final directory entry before the
    // enclosing admission can retain the reference. Never replace originals.
    fn publish(&self, reference: &str, bytes: Vec<u8>) -> Result<()> {
        identifier(reference)?;
        match self {
            Self::Memory(objects) => {
                objects
                    .lock()
                    .map_err(io)?
                    .entry(reference.to_owned())
                    .or_insert(bytes);
            }
            Self::Disk(root) => {
                directory(root, true)?;
                let path = root.join(reference);
                if !path.try_exists().map_err(io)? {
                    let mut file = tempfile::Builder::new()
                        .prefix(".stage-")
                        .tempfile_in(root)
                        .map_err(io)?;
                    file.write_all(&bytes).map_err(io)?;
                    file.as_file().sync_all().map_err(io)?;
                    match file.persist_noclobber(path) {
                        Ok(_) => (),
                        Err(e) if e.error.kind() == std::io::ErrorKind::AlreadyExists => (),
                        Err(e) => return Err(io(e)),
                    }
                }
                fs::File::open(root)
                    .and_then(|f| f.sync_all())
                    .map_err(io)?;
            }
        }
        Ok(())
    }
}

impl Vault {
    fn new(ids: &IdCodec, storage: Storage) -> Result<Self> {
        let refs = hmac::Key::new(hmac::HMAC_SHA256, &ids.sdp_material(b"reference"));
        let key = aead::UnboundKey::new(&aead::CHACHA20_POLY1305, &ids.sdp_material(b"cipher"))
            .map_err(io)?;
        Ok(Self {
            ice: journal::Index::default(),
            preparations: Default::default(),
            parents: parent::Index::default(),
            storage,
            refs,
            cipher: aead::LessSafeKey::new(key),
        })
    }

    pub(crate) fn custody_tag(&self, bytes: &[u8]) -> Result<[u8; 32]> {
        hmac::sign(&self.refs, bytes)
            .as_ref()
            .try_into()
            .map_err(io)
    }
    pub(crate) fn parents(&self) -> &parent::Index {
        &self.parents
    }
    /// Provider control references are private even when the authenticated
    /// journal decision also carries addressed public projections.
    pub(crate) fn seal_provider(&self, mut body: Vec<u8>) -> Result<Vec<u8>> {
        let mut nonce = [0; NONCE];
        SystemRandom::new().fill(&mut nonce).map_err(io)?;
        self.cipher
            .seal_in_place_append_tag(
                aead::Nonce::assume_unique_for_key(nonce),
                aead::Aad::from(b"provider-effect/v1"),
                &mut body,
            )
            .map_err(io)?;
        body.extend_from_slice(&nonce);
        Ok(body)
    }
    pub(crate) fn open_provider<'a>(&self, bytes: &'a mut [u8]) -> Result<&'a [u8]> {
        if bytes.len() <= NONCE + TAG {
            return Err(Error::storage());
        }
        let (body, nonce) = bytes.split_at_mut(bytes.len() - NONCE);
        self.cipher
            .open_in_place(
                aead::Nonce::try_assume_unique_for_key(nonce).map_err(io)?,
                aead::Aad::from(b"provider-effect/v1"),
                body,
            )
            .map(|plain| &*plain)
            .map_err(io)
    }
    fn reference(&self, scope: &Value, bytes: &[u8]) -> Result<String> {
        let mut mac = hmac::Context::with_key(&self.refs);
        mac.update(&serde_jcs::to_vec(scope).map_err(io)?);
        mac.update(&[0]);
        mac.update(bytes);
        Ok(format!("{PREFIX}{}", hex::encode(mac.sign().as_ref())))
    }

    pub(crate) fn stage(&self, scope: &Value, text: &str) -> Result<String> {
        if text.is_empty() || text.len() > MAX_SDP_BYTES {
            return Err(Error::storage());
        }
        let reference = self.reference(scope, text.as_bytes())?;
        let mut nonce = [0; NONCE];
        SystemRandom::new().fill(&mut nonce).map_err(io)?;
        let mut body = text.as_bytes().to_vec();
        self.cipher
            .seal_in_place_append_tag(
                aead::Nonce::assume_unique_for_key(nonce),
                aead::Aad::from(reference.as_bytes()),
                &mut body,
            )
            .map_err(io)?;
        let mut bytes = Vec::with_capacity(NONCE + body.len());
        bytes.extend_from_slice(&nonce);
        bytes.extend_from_slice(&body);
        self.storage.publish(&reference, bytes)?;
        if self.read(scope, &reference)? != text {
            return Err(Error::storage());
        }
        Ok(reference)
    }

    fn decrypt<'a>(&self, reference: &str, bytes: &'a mut [u8]) -> Result<&'a mut [u8]> {
        // Storage::read has already checked the nonce, tag and body bounds.
        let (nonce, body) = bytes.split_at_mut(NONCE);
        let nonce = aead::Nonce::try_assume_unique_for_key(nonce).map_err(io)?;
        self.cipher
            .open_in_place(nonce, aead::Aad::from(reference.as_bytes()), body)
            .map_err(io)
    }

    pub(crate) fn read(&self, scope: &Value, reference: &str) -> Result<String> {
        let mut bytes = self.storage.read(reference)?;
        let plain = self.decrypt(reference, &mut bytes)?;
        if self.reference(scope, plain)? != reference {
            return Err(Error::storage());
        }
        String::from_utf8(plain.to_vec()).map_err(io)
    }
}

pub(crate) fn vault(c: &Connection) -> Result<Arc<Vault>> {
    let owner = crate::authority_facts::active_owner(c).ok_or_else(Error::storage)?;
    Ok(owner
        .session_writer
        .get()
        .ok_or_else(Error::storage)?
        .sdp
        .clone())
}

pub(crate) fn offer_scope(
    owner: &str,
    operation: &str,
    cid: &str,
    sid: &str,
    connection: &str,
) -> Value {
    json!(["initial-offer", owner, operation, cid, sid, connection])
}

pub(crate) fn stored_offer(c: &Connection, owner: &str, offer: &OfferIntent) -> Result<Value> {
    let mut payload = offer.offer.clone();
    if let Some(slot) = payload.pointer_mut("/substrate_setup/sdp") {
        let scope = offer_scope(
            owner,
            &offer.operation_id,
            &offer.conversation_id,
            &offer.session_id,
            &offer.connection_id,
        );
        let objects = vault(c)?;
        *slot = Value::String(
            parent::Object::stage(&objects, &scope, slot.as_str().ok_or_else(Error::storage)?)?
                .commitment,
        );
    }
    Ok(payload)
}

pub(crate) fn restore_offer(c: &Connection, owner: &str, offer: &mut OfferIntent) -> Result<()> {
    if let Some(slot) = offer.offer.pointer_mut("/substrate_setup/sdp") {
        let scope = offer_scope(
            owner,
            &offer.operation_id,
            &offer.conversation_id,
            &offer.session_id,
            &offer.connection_id,
        );
        let objects = vault(c)?;
        *slot = Value::String(
            objects
                .parents
                .read(&objects, &scope, slot.as_str().ok_or_else(Error::storage)?)?
                .0,
        );
    }
    Ok(())
}
