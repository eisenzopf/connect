//! The service's one [`Durable`]: opened once, beside the Store, on the same
//! SQLite file (connect-durable's `durable_*` tables). Every switched command
//! family (telephone, replace, assistant) takes it from here, so there is
//! exactly one ordered durable writer per process.
//!
//! The external-ID secret is installation key material: generated once when
//! the installation is created ([`provision_id_secret`]), kept in a mode-0600
//! file beside the installation's private keys (never in the database, never
//! logged), and loaded at open. IDs issued before a restart decode after it.
//! A missing, short or all-zero secret refuses the open.
use crate::Service;
use connect_durable::{Config, Durable};
use connect_protocol::{Error, Result};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

/// File name of the external-ID secret in the installation's state directory
/// (the directory holding the database and the private keys).
pub const ID_SECRET_FILE: &str = "durable-id.secret";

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
        let durable = Arc::new(open(self.store.path(), &self.store.installation_id()?)?);
        *slot = Some(durable.clone());
        Ok(durable)
    }
}

/// Opens the durable writer on `database` with the installation's stored
/// ID secret (from the database's directory).
pub(crate) fn open(database: &Path, installation: &str) -> Result<Durable> {
    let secret = load_id_secret(&state_directory(database))?;
    Durable::open(database, config(installation, secret)).map_err(|_| Error::storage())
}

fn state_directory(database: &Path) -> PathBuf {
    database
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."))
        .to_path_buf()
}

/// Generates the installation's external-ID secret once. An existing secret
/// is kept unchanged (it names every ID already issued). The file is created
/// with mode 0600 and synced; the value is never returned or printed.
pub fn provision_id_secret(state_directory: &Path) -> Result<()> {
    let path = state_directory.join(ID_SECRET_FILE);
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = match options.open(&path) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
            return load_id_secret(state_directory).map(|_| ());
        }
        Err(_) => return Err(Error::storage()),
    };
    let mut secret = [0u8; 32];
    while secret.iter().all(|b| *b == 0) {
        rand::RngCore::fill_bytes(&mut rand::rngs::OsRng, &mut secret);
    }
    let written = file.write_all(&secret).and_then(|()| file.sync_all());
    secret.fill(0);
    if written.is_err() {
        let _ = std::fs::remove_file(&path);
        return Err(Error::storage());
    }
    if let Ok(directory) = std::fs::File::open(state_directory) {
        let _ = directory.sync_all();
    }
    Ok(())
}

/// Loads the stored secret. Refuses a missing file, a file that is not
/// exactly 32 bytes, an all-zero secret, or (unix) a file readable by group
/// or others.
fn load_id_secret(state_directory: &Path) -> Result<[u8; 32]> {
    let path = state_directory.join(ID_SECRET_FILE);
    let meta = std::fs::symlink_metadata(&path).map_err(|_| Error::storage())?;
    if !meta.file_type().is_file() || meta.len() != 32 {
        return Err(Error::storage());
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if meta.permissions().mode() & 0o077 != 0 {
            return Err(Error::storage());
        }
    }
    let mut secret = [0u8; 32];
    std::fs::File::open(&path)
        .and_then(|mut file| file.read_exact(&mut secret))
        .map_err(|_| Error::storage())?;
    if secret.iter().all(|b| *b == 0) {
        return Err(Error::storage());
    }
    Ok(secret)
}

/// The writer's configuration. The installation ID is the Store's (hashed to
/// 16 bytes, stable across restarts); the ID secret is the stored one.
pub(crate) fn config(installation: &str, id_secret: [u8; 32]) -> Config {
    use sha2::{Digest, Sha256};
    let mut installation_id = [0u8; 16];
    installation_id.copy_from_slice(&Sha256::digest(installation.as_bytes())[..16]);
    Config {
        installation_id,
        id_secret,
        // Per-call cost measurements (test builds, opt-in): statement and
        // VM-step counters on the durable writer.
        #[cfg(feature = "test-support")]
        meter: std::env::var_os("CONNECT_DURABLE_METER").is_some(),
        ..Config::default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use connect_durable::{CallKey, ServerKey};

    #[test]
    fn an_id_issued_before_reopen_decodes_after_reopen() {
        let dir = tempfile::tempdir().unwrap();
        provision_id_secret(dir.path()).unwrap();
        let database = dir.path().join("state.sqlite3");
        let key = CallKey::from_raw(1_234_567);
        let issued = {
            let durable = open(&database, "ins_test").unwrap();
            durable.ids().encode(key)
        };
        // Provisioning again keeps the installation's secret.
        provision_id_secret(dir.path()).unwrap();
        let durable = open(&database, "ins_test").unwrap();
        assert_eq!(durable.ids().decode::<CallKey>(&issued).unwrap(), key);
        assert_eq!(durable.ids().encode(key), issued);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(dir.path().join(ID_SECRET_FILE))
                .unwrap()
                .permissions()
                .mode();
            assert_eq!(mode & 0o777, 0o600);
        }
    }

    #[test]
    fn a_missing_or_zero_secret_refuses_open() {
        let dir = tempfile::tempdir().unwrap();
        let database = dir.path().join("state.sqlite3");
        assert!(open(&database, "ins_test").is_err(), "missing secret");
        let path = dir.path().join(ID_SECRET_FILE);
        let mut options = std::fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        options.open(&path).unwrap().write_all(&[0u8; 32]).unwrap();
        assert!(open(&database, "ins_test").is_err(), "zero secret");
        assert!(provision_id_secret(dir.path()).is_err(), "zero is not kept");
        std::fs::remove_file(&path).unwrap();
        options.open(&path).unwrap().write_all(&[7u8; 16]).unwrap();
        assert!(open(&database, "ins_test").is_err(), "short secret");
    }
}
