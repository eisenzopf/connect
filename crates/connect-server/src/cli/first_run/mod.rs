//! Provider-free versioned local setup. Publishing the directory is the last step.
mod arguments;
mod demo;
mod people;
use super::{canonical_init, init};
use crate::canonical::CanonicalServerConfig;
use anyhow::{Context, Result};
pub use arguments::Command;
use connect_client::{application::ApplicationClientConfig, canonical::CanonicalClientConfig};
use connect_protocol::provisioning::SigningAlgorithm;
use connect_store::Store;
pub use demo::verify;
pub(super) use people::verify as verify_people;
use serde::{Deserialize, Serialize};
use std::{
    fs,
    net::{SocketAddr, TcpListener, UdpSocket},
    path::Path,
};

/// Installations of an earlier profile are preserved and refused.
pub(super) const PROFILE: &str = "connect-first-run/2";
pub(super) const METADATA: &str = "setup.json";
pub(super) const SECRET_REFERENCES: &str = "secret-references.toml";
pub(super) const PEOPLE: [&str; 2] = ["human", "agent"];
/// The setup's own files. A backup carries them beside the server's.
pub(super) const FILES: [&str; 7] = [
    METADATA,
    SECRET_REFERENCES,
    "human.toml",
    "agent.toml",
    APPLICATION_CLIENTS[0],
    APPLICATION_CLIENTS[1],
    APPLICATION_CLIENTS[2],
];
const APPLICATION_CLIENTS: [&str; 3] = [
    "operator.application.toml",
    "human.application.toml",
    "agent.application.toml",
];

/// Durable paths and concrete ports. No bearer secrets or provider credentials.
#[derive(Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct SetupState {
    pub profile: String,
    pub schema: u32,
    pub bind: SocketAddr,
    pub http_bind: SocketAddr,
    pub server_config: String,
    pub human_config: String,
    pub agent_config: String,
    pub application_configs: [String; 3],
    pub secret_references: String,
    pub provider_mode: String,
    pub tasks_required: bool,
}
impl SetupState {
    /// The only profile this program knows names exactly the setup's own files.
    pub(super) fn parse(raw: &[u8]) -> Result<Self> {
        let state: Self = serde_json::from_slice(raw).context(
            "Incomplete or unsupported setup.json; preserve it and select a new directory",
        )?;
        anyhow::ensure!(
            state.profile == PROFILE
                && state.schema == connect_store::SCHEMA_VERSION
                && state.server_config == "server.toml"
                && state.human_config == "human.toml"
                && state.agent_config == "agent.toml"
                && state.application_configs == APPLICATION_CLIENTS
                && state.secret_references == SECRET_REFERENCES
                && state.provider_mode == "none"
                && !state.tasks_required,
            "Unsupported setup profile in setup.json; preserve state and select a new directory"
        );
        Ok(state)
    }
}
fn require_private(path: &Path, directory: bool) -> Result<()> {
    let meta = fs::symlink_metadata(path).context("Read protected setup path")?;
    anyhow::ensure!(
        !meta.file_type().is_symlink()
            && if directory {
                meta.is_dir()
            } else {
                meta.is_file()
            },
        "Setup requires regular files and a private directory"
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        anyhow::ensure!(
            meta.permissions().mode() & 0o077 == 0,
            "Setup paths are accessible to other users; restore private permissions explicitly"
        );
    }
    Ok(())
}
/// Validate a complete existing installation without silently adopting other state.
pub fn inspect(directory: &Path) -> Result<SetupState> {
    require_private(directory, true)?;
    for name in FILES
        .into_iter()
        .chain(["server.toml", "operator.toml", "state.sqlite3"])
    {
        require_private(&directory.join(name), false)?;
    }
    let state = SetupState::parse(&fs::read(directory.join(METADATA))?)?;
    let server = CanonicalServerConfig::load(&directory.join(&state.server_config))?;
    server.require_durable_database()?;
    anyhow::ensure!(
        server.bind == state.bind
            && server.http_bind == Some(state.http_bind)
            && server.database == directory.join("state.sqlite3"),
        "Setup configuration no longer matches its local paths/ports"
    );
    for key in [
        &server.certificate,
        &server.private_key,
        &server.signing_private_key,
    ] {
        anyhow::ensure!(
            key.parent() == Some(directory),
            "Setup key material is outside its installation"
        );
        require_private(key, false)?;
    }
    let store = Store::open_administration(&server.database, server.limits)?;
    init::verify_existing(&store, &server.database)?;
    for name in PEOPLE {
        let client = CanonicalClientConfig::load(&directory.join(format!("{name}.toml")))?;
        let application =
            ApplicationClientConfig::load(&directory.join(format!("{name}.application.toml")))?;
        let admission = Store::inspect_file_credential(&server.database, &client.credential)?;
        anyhow::ensure!(
            admission.actor.identity_id == client.identity_id
                && application.credential == client.credential
                && application.endpoint == state.http_bind
                && client.endpoint == state.bind
                && admission.durable_keys.is_some()
                && !admission.actor.permits("admin"),
            "Local communication credential no longer matches setup"
        );
    }
    Ok(state)
}
/// One initializer for each setup path. Dropping the file alone is not enough: a
/// child process started meanwhile keeps the lock until it runs its program.
struct SetupLock(fs::File);
impl SetupLock {
    fn acquire(path: &Path) -> Result<Self> {
        let mut options = fs::OpenOptions::new();
        options.read(true).write(true).create(true).truncate(false);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let file = options.open(path)?;
        fs2::FileExt::try_lock_exclusive(&file)
            .context("Another initializer owns this setup path; state is preserved")?;
        Ok(Self(file))
    }
}
impl Drop for SetupLock {
    fn drop(&mut self) {
        let _ = fs2::FileExt::unlock(&self.0);
    }
}
/// Create an installation at an explicit new path. Repeat calls validate/preserve
/// complete state; partial state and listener conflicts require explicit action.
pub fn initialize(directory: &Path, bind: SocketAddr, http_bind: SocketAddr) -> Result<SetupState> {
    let directory = if directory.is_absolute() {
        directory.to_path_buf()
    } else {
        std::env::current_dir()?.join(directory)
    };
    let parent = directory
        .parent()
        .context("Setup requires a parent directory")?;
    fs::create_dir_all(parent)?;
    let name = directory
        .file_name()
        .and_then(|s| s.to_str())
        .context("Invalid setup directory name")?;
    let _lock = SetupLock::acquire(&parent.join(format!(".{name}.connect-init.lock")))?;
    if directory.exists() {
        let state = inspect(&directory)?;
        anyhow::ensure!(
            (bind.port() == 0 || state.bind == bind)
                && (http_bind.port() == 0 || state.http_bind == http_bind),
            "Existing setup uses another port; preserved without edits"
        );
        return Ok(state);
    }
    anyhow::ensure!(
        bind.ip().is_loopback() && http_bind.ip().is_loopback(),
        "First run requires loopback listeners"
    );
    let staging = parent.join(format!(".{name}.connect-initializing"));
    anyhow::ensure!(
        !staging.exists(),
        "Interrupted initialization is preserved at {}; inspect it before selecting a new path",
        staging.display()
    );
    // Hold the selected ports through setup; port zero selects a concrete ephemeral port.
    let reservation = UdpSocket::bind(bind)
        .context("Native port is occupied; choose --bind with another loopback port")?;
    let bind = reservation.local_addr()?;
    let http_reservation = TcpListener::bind(http_bind)
        .context("HTTP port is occupied; choose --http-bind with another loopback port")?;
    let http_bind = http_reservation.local_addr()?;
    init::private_directory(&staging)?;
    canonical_init::populate(
        &staging,
        Some(PEOPLE),
        bind,
        Some(http_bind),
        SigningAlgorithm::EdDSA,
    )?;
    let refs = crate::secrets::SecretReferences {
        version: 1,
        references: Default::default(),
    };
    init::private_write(
        &staging.join(SECRET_REFERENCES),
        toml::to_string_pretty(&refs)?.as_bytes(),
    )?;
    let state = SetupState {
        profile: PROFILE.into(),
        schema: connect_store::SCHEMA_VERSION,
        bind,
        http_bind,
        server_config: "server.toml".into(),
        human_config: "human.toml".into(),
        agent_config: "agent.toml".into(),
        application_configs: APPLICATION_CLIENTS.map(Into::into),
        secret_references: SECRET_REFERENCES.into(),
        provider_mode: "none".into(),
        tasks_required: false,
    };
    init::private_write(&staging.join(METADATA), &serde_json::to_vec_pretty(&state)?)?;
    canonical_init::protect(&staging)?;
    inspect(&staging)?;
    // rename is same-filesystem; an existing target is never intentionally replaced.
    anyhow::ensure!(
        !directory.exists(),
        "Setup destination appeared during initialization; staged state preserved"
    );
    fs::rename(&staging, &directory)?;
    fs::File::open(parent)?.sync_all()?;
    drop((reservation, http_reservation));
    inspect(&directory)
}

#[cfg(test)]
mod tests {
    use super::SetupLock;

    #[test]
    fn a_finished_initializer_frees_its_path_while_a_child_still_holds_the_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("lock");
        let lock = SetupLock::acquire(&path).unwrap();
        assert!(SetupLock::acquire(&path).is_err());
        // What a child process holds between its start and its program.
        let child = lock.0.try_clone().unwrap();
        drop(lock);
        SetupLock::acquire(&path).unwrap();
        drop(child);
    }
}
