//! Authenticated cursors bind installation, identity, resource and sequence.
use connect_protocol::{Error, Result};
use hmac::{Hmac, Mac};
use serde::{Deserialize, Serialize};
use sha2::Sha256;

/// A position in one list. `list` is a digest of the installation, the reader
/// and the resource. The resource names the kind of list and, where the list
/// belongs to one, its Conversation, message or task.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Cursor {
    list: String,
    sequence: i64,
}
impl Cursor {
    fn new(
        connection: &rusqlite::Connection,
        identity: &str,
        resource: &str,
        sequence: i64,
    ) -> Result<Self> {
        use base64::Engine;
        use sha2::Digest;
        let (installation, _) = crate::authority_facts::installation(connection)?;
        let list = serde_json::to_vec(&("connect-cursor/2", installation, identity, resource))
            .map_err(|_| Error::storage())?;
        Ok(Self {
            list: base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(Sha256::digest(list)),
            sequence,
        })
    }
}
/// The position can count the whole installation, private work included, so
/// the token is sealed: its reader must not learn how much others do.
pub(crate) fn encode(
    connection: &rusqlite::Connection,
    identity: &str,
    resource: &str,
    sequence: i64,
) -> Result<String> {
    let cursor = Cursor::new(connection, identity, resource, sequence)?;
    // One reader gets the same token for the same position, also after a
    // restart: a repeated read is an equal page, and a client can notice a
    // cursor that does not move. A nonce made from the content allows that. It
    // repeats only with the content.
    let (_, secret) = crate::authority_facts::installation(connection)?;
    let mut mac =
        Hmac::<Sha256>::new_from_slice(secret.as_bytes()).map_err(|_| Error::storage())?;
    mac.update(b"connect-cursor/nonce/1");
    mac.update(&serde_json::to_vec(&cursor).map_err(|_| Error::storage())?);
    let mut nonce = [0u8; 12];
    nonce.copy_from_slice(&mac.finalize().into_bytes()[..12]);
    EventKey::new(connection).seal_in(&cursor, LIST_BYTES, nonce)
}
pub(crate) fn decode(
    connection: &rusqlite::Connection,
    identity: &str,
    resource: &str,
    cursor: Option<&str>,
) -> Result<i64> {
    let Some(value) = cursor else { return Ok(0) };
    let invalid = || {
        Error::new(
            "invalid-request",
            "Cursor is invalid for this inbox or history",
        )
    };
    let decoded: Cursor = EventKey::new(connection)
        .open_in(value, LIST_BYTES)
        .map_err(|error| {
            if error.code == "invalid-request" {
                invalid()
            } else {
                error
            }
        })?;
    if decoded.sequence < 0 || decoded.list != Cursor::new(connection, identity, resource, 0)?.list
    {
        return Err(invalid());
    };
    Ok(decoded.sequence)
}

/// Fixed plaintext sizes hide positions, index digit lengths and scope size.
/// An event cursor carries its scope; a list cursor only a digest of it.
const EVENT_BYTES: usize = 1024;
const LIST_BYTES: usize = 128;

/// Cursors use AEAD so positions and filtered gaps are opaque even to a client
/// that inspects its token. The key comes from the installation secret, so a
/// token outlives a restart. Each kind has its own fields, and no kind opens as
/// another.
pub(crate) fn seal<T: Serialize>(c: &rusqlite::Connection, value: &T) -> Result<String> {
    EventKey::new(c).seal(value)
}
pub(crate) fn open<T: serde::de::DeserializeOwned>(
    c: &rusqlite::Connection,
    value: &str,
) -> Result<T> {
    EventKey::new(c).open(value)
}

/// A single bounded read derives its event key once. The borrowed
/// connection pins the read interval. Each seal still has its own nonce.
/// No credential, installation row or projected page is retained here.
pub(crate) struct EventKey<'c> {
    connection: &'c rusqlite::Connection,
    derived: std::cell::OnceCell<ring::aead::LessSafeKey>,
}

impl<'c> EventKey<'c> {
    pub(crate) fn new(connection: &'c rusqlite::Connection) -> Self {
        Self {
            connection,
            derived: std::cell::OnceCell::new(),
        }
    }

    fn key(&self) -> Result<&ring::aead::LessSafeKey> {
        if let Some(key) = self.derived.get() {
            return Ok(key);
        }
        let key = event_key(self.connection)?;
        Ok(self.derived.get_or_init(|| key))
    }

    pub(crate) fn seal<T: Serialize>(&self, value: &T) -> Result<String> {
        use rand::RngCore;
        let mut nonce = [0u8; 12];
        rand::thread_rng().fill_bytes(&mut nonce);
        self.seal_in(value, EVENT_BYTES, nonce)
    }
    fn seal_in<T: Serialize>(&self, value: &T, size: usize, nonce: [u8; 12]) -> Result<String> {
        use base64::Engine;
        let key = self.key()?;
        let json = serde_json::to_vec(value).map_err(|_| Error::storage())?;
        if json.len() > size - 4 {
            return Err(Error::storage());
        }
        let mut data = (json.len() as u32).to_be_bytes().to_vec();
        data.extend(json);
        data.resize(size, 0);
        key.seal_in_place_append_tag(
            ring::aead::Nonce::assume_unique_for_key(nonce),
            ring::aead::Aad::from(b"connect-events/1"),
            &mut data,
        )
        .map_err(|_| Error::storage())?;
        let mut bytes = nonce.to_vec();
        bytes.extend(data);
        Ok(format!(
            "ev1_{}",
            base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes)
        ))
    }
    pub(crate) fn open<T: serde::de::DeserializeOwned>(&self, value: &str) -> Result<T> {
        self.open_in(value, EVENT_BYTES)
    }
    fn open_in<T: serde::de::DeserializeOwned>(&self, value: &str, size: usize) -> Result<T> {
        use base64::Engine;
        let invalid = || Error::new("invalid-request", "Invalid event or snapshot cursor");
        if value.len() > 2048 {
            return Err(invalid());
        }
        let mut bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .decode(value.strip_prefix("ev1_").ok_or_else(invalid)?)
            .map_err(|_| invalid())?;
        if bytes.len() < 28 {
            return Err(invalid());
        }
        let nonce: [u8; 12] = bytes[..12].try_into().map_err(|_| invalid())?;
        let data = self
            .key()?
            .open_in_place(
                ring::aead::Nonce::assume_unique_for_key(nonce),
                ring::aead::Aad::from(b"connect-events/1"),
                &mut bytes[12..],
            )
            .map_err(|_| invalid())?;
        if data.len() != size {
            return Err(invalid());
        }
        let length = u32::from_be_bytes(data[..4].try_into().map_err(|_| invalid())?) as usize;
        if length > size - 4 || data[4 + length..].iter().any(|byte| *byte != 0) {
            return Err(invalid());
        }
        serde_json::from_slice(&data[4..4 + length]).map_err(|_| invalid())
    }
}
#[cfg(test)]
thread_local! {
    pub(crate) static EVENT_KEYS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}
fn event_key(c: &rusqlite::Connection) -> Result<ring::aead::LessSafeKey> {
    #[cfg(test)]
    EVENT_KEYS.set(EVENT_KEYS.get() + 1);
    let (_, secret) = crate::authority_facts::installation(c)?;
    let mut mac =
        Hmac::<Sha256>::new_from_slice(secret.as_bytes()).map_err(|_| Error::storage())?;
    mac.update(b"connect-events/aead-key/1");
    let key =
        ring::aead::UnboundKey::new(&ring::aead::CHACHA20_POLY1305, &mac.finalize().into_bytes())
            .map_err(|_| Error::storage())?;
    Ok(ring::aead::LessSafeKey::new(key))
}
