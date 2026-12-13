//! The service's one `Durable::open` (boundary entry 8 and the client-reads
//! ruling): every switched command family takes the handle opened here, so a
//! process has exactly one ordered durable writer. Start-up recovery is the
//! caller's next step (`replace_recovery::recover_unfinished`), before any
//! admission.
//!
//! FOR INTEGRATION: the assistant (`durable_open.rs` in the C1 copy) and SIP
//! (`Service::durable` in the SIP copy) open paths merge into this function.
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

/// The installation ID and ID secret, created once beside the state file
/// (mode 0600, never in the database, never logged).
fn installation(state: &Path) -> std::io::Result<([u8; 16], [u8; 32])> {
    let path = installation_file(state);
    let mut bytes = Vec::with_capacity(INSTALLATION_BYTES);
    match std::fs::File::open(&path) {
        Ok(mut file) => {
            file.read_to_end(&mut bytes)?;
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            for _ in 0..3 {
                bytes.extend_from_slice(uuid::Uuid::new_v4().as_bytes());
            }
            let mut options = std::fs::OpenOptions::new();
            options.write(true).create_new(true);
            #[cfg(unix)]
            std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
            let mut file = options.open(&path)?;
            file.write_all(&bytes)?;
            file.sync_all()?;
        }
        Err(error) => return Err(error),
    }
    if bytes.len() != INSTALLATION_BYTES {
        return Err(std::io::Error::other("durable installation file"));
    }
    let mut id = [0u8; 16];
    let mut secret = [0u8; 32];
    id.copy_from_slice(&bytes[..16]);
    secret.copy_from_slice(&bytes[16..]);
    Ok((id, secret))
}

/// Open connect-durable on the Store's file with this process's owner epoch.
pub(crate) fn open(state: &Path, meter: bool) -> durable::Result<durable::Durable> {
    let (installation_id, id_secret) = installation(state).map_err(|_| durable::Error::Storage)?;
    durable::Durable::open(
        state,
        durable::Config {
            meter,
            installation_id,
            id_secret,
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

#[cfg(test)]
mod tests {
    #[test]
    fn the_installation_is_created_once_and_kept() {
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path().join("state.sqlite3");
        let first = super::installation(&state).unwrap();
        assert_eq!(super::installation(&state).unwrap(), first);
        assert_ne!(first.0, [0; 16]);
        // Counter: a truncated file is refused, never padded.
        std::fs::write(super::installation_file(&state), [1u8; 10]).unwrap();
        assert!(super::installation(&state).is_err());
    }
}
