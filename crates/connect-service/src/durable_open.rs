//! The service's one [`Durable`]: opened once, beside the Store, on the same
//! SQLite file (connect-durable's `durable_*` tables). Every switched command
//! family (telephone, replace, assistant) takes it from here, so there is
//! exactly one ordered durable writer per process.
use crate::Service;
use connect_durable::{Config, Durable};
use connect_protocol::{Error, Result};
use std::sync::{Arc, Mutex};

#[derive(Default)]
pub(crate) struct DurableSlot(Mutex<Option<Arc<Durable>>>);

impl Service {
    /// The one durable writer, opened on first use. A failed open is not
    /// remembered: the next switched command tries again.
    pub(crate) fn durable(&self) -> Result<Arc<Durable>> {
        let mut slot = self.durable.0.lock().map_err(|_| Error::storage())?;
        if let Some(durable) = slot.as_ref() {
            return Ok(durable.clone());
        }
        let durable = Arc::new(
            Durable::open(self.store.path(), config(&self.store.installation_id()?))
                .map_err(|_| Error::storage())?,
        );
        *slot = Some(durable.clone());
        Ok(durable)
    }
}

/// The writer's configuration. The installation ID is the Store's (hashed to
/// 16 bytes, stable across restarts).
///
/// Transition (boundary entry 10): the external-ID secret is not provisioned
/// yet, so it is random per process. No external ID from this writer is
/// exposed while switched commands record results only; the secret must come
/// from installation provisioning before any such ID is.
pub(crate) fn config(installation: &str) -> Config {
    use sha2::{Digest, Sha256};
    let mut installation_id = [0u8; 16];
    installation_id.copy_from_slice(&Sha256::digest(installation.as_bytes())[..16]);
    let mut id_secret = [0u8; 32];
    id_secret[..16].copy_from_slice(uuid::Uuid::new_v4().as_bytes());
    id_secret[16..].copy_from_slice(uuid::Uuid::new_v4().as_bytes());
    Config {
        installation_id,
        id_secret,
        ..Config::default()
    }
}
