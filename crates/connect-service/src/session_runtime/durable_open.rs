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
            let mut existing = Vec::with_capacity(INSTALLATION_BYTES);
            std::fs::File::open(path)?.read_to_end(&mut existing)?;
            return Ok(existing);
        }
        Err(error) => return Err(error),
    }
    if let Some(directory) = path.parent().filter(|d| !d.as_os_str().is_empty()) {
        std::fs::File::open(directory)?.sync_all()?;
    }
    Ok(bytes)
}

/// The installation ID and ID secret, created once beside the state file
/// (mode 0600, never in the database, never logged).
fn installation(state: &Path) -> std::io::Result<([u8; 16], [u8; 32])> {
    let path = installation_file(state);
    let mut bytes = Vec::with_capacity(INSTALLATION_BYTES);
    match std::fs::File::open(&path) {
        Ok(mut file) => {
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                if file.metadata()?.permissions().mode() & 0o077 != 0 {
                    return Err(std::io::Error::other(
                        "durable installation file is readable by others",
                    ));
                }
            }
            file.read_to_end(&mut bytes)?;
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            bytes = create_installation(&path)?;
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
    if secret == [0; 32] {
        return Err(std::io::Error::other("durable ID secret is all zero"));
    }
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
