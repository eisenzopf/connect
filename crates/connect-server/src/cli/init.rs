use crate::config::ServerConfig;
use anyhow::{bail, Context, Result};
use connect_client::ClientConfig;
use connect_protocol::Limits;
use connect_store::{Scope, Store};
use std::{
    fs,
    path::{Path, PathBuf},
};

/// Create an identity with its connect-durable keys, assigned at creation.
pub(crate) fn identity(store: &Store, alias: &str) -> Result<connect_protocol::Identity> {
    let identity = store.create_identity(alias)?;
    connect_service::provision_identity_durable_keys_offline(store, &identity.id)?;
    Ok(identity)
}

pub fn private_directory(path: &Path) -> Result<()> {
    fs::create_dir(path).context("Create new private state directory")?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(0o700))?;
    }
    Ok(())
}
pub fn private_write(path: &Path, bytes: &[u8]) -> Result<()> {
    use std::io::Write;
    let mut options = fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options
        .open(path)
        .context("Create protected file without overwriting existing data")?;
    file.write_all(bytes)?;
    file.sync_all()?;
    Ok(())
}
pub fn initialize(directory: &Path, example: bool, bind: std::net::SocketAddr) -> Result<()> {
    initialize_profile(directory, example, false, bind, true)
}
/// Initialize for a caller that emits its own structured result on standard output.
pub fn initialize_quiet(directory: &Path, example: bool, bind: std::net::SocketAddr) -> Result<()> {
    initialize_profile(directory, example, false, bind, false)
}
/// Fresh developer-owned connected-app preset; existing installations are preserved.
pub fn initialize_connected_app(directory: &Path, bind: std::net::SocketAddr) -> Result<()> {
    initialize_profile(directory, false, true, bind, true)
}
fn initialize_profile(
    directory: &Path,
    example: bool,
    connected_app: bool,
    bind: std::net::SocketAddr,
    print_status: bool,
) -> Result<()> {
    if directory.exists() {
        let config = ServerConfig::load(&directory.join("server.toml"))
            .context("Existing directory is not a complete installation; select a new directory")?;
        let store = Store::open_administration(&config.database, config.limits)?;
        verify_existing(&store, &config.database)?;
        if print_status {
            println!("Existing installation preserved: {}", directory.display());
        }
        return Ok(());
    }
    initialize_fresh(directory, example, connected_app, bind, print_status)?;
    Ok(())
}

/// Validate existing state without provisioning a missing key or principal.
pub(super) fn verify_existing(store: &Store, database: &Path) -> Result<()> {
    store.integrity_check()?;
    store.verify_durable_bindings()?;
    anyhow::ensure!(
        connect_service::durable_installation_for_backup(database)?.is_some(),
        "Missing durable installation binding"
    );
    Ok(())
}

/// Keep the new installation's one writer until the profile has provisioned
/// every identity. Reopening for administration cannot authorize that writer.
pub(super) fn initialize_fresh(
    directory: &Path,
    example: bool,
    connected_app: bool,
    bind: std::net::SocketAddr,
    print_status: bool,
) -> Result<Store> {
    if !bind.ip().is_loopback() {
        bail!("Initialization requires a loopback address")
    }
    if let Some(parent) = directory.parent().filter(|p| !p.as_os_str().is_empty()) {
        fs::create_dir_all(parent)?;
    }
    private_directory(directory)?;
    let store = Store::initialize(&directory.join("state.sqlite3"), Limits::default())?;
    let generated = crate::tls::generate_local_certificate()?;
    private_write(
        &directory.join("certificate.der"),
        generated.cert.der().as_ref(),
    )?;
    private_write(
        &directory.join("private-key.der"),
        &generated.signing_key.serialize_der(),
    )?;
    let operator = identity(&store, "operator")?;
    let expiry = chrono::Utc::now().timestamp() + 30 * 24 * 60 * 60;
    let key = store.issue(&operator.id, Scope::operator(), expiry)?;
    let config = |key: connect_store::IssuedCredential, identity_id: String| ClientConfig {
        endpoint: bind,
        server_name: "localhost".into(),
        trust_certificate: PathBuf::from("certificate.der"),
        credential: key.token,
        identity_id,
        credential_id: key.id,
        timeout_ms: 10_000,
    };
    private_write(
        &directory.join("operator.toml"),
        toml::to_string_pretty(&config(key, operator.id))?.as_bytes(),
    )?;
    if example {
        let app = identity(&store, "reviews")?;
        let agent = identity(&store, "agent")?;
        let app_key = store.issue(&app.id, Scope::messaging(vec![agent.id.clone()]), expiry)?;
        let agent_key = store.issue(&agent.id, Scope::messaging(vec![app.id.clone()]), expiry)?;
        private_write(
            &directory.join("reviews.toml"),
            toml::to_string_pretty(&config(app_key, app.id))?.as_bytes(),
        )?;
        private_write(
            &directory.join("agent.toml"),
            toml::to_string_pretty(&config(agent_key, agent.id))?.as_bytes(),
        )?;
    }
    if connected_app {
        super::connected_app_init::write(&store, directory, expiry, bind)?;
    }
    let config = ServerConfig {
        mcp: None,
        bind,
        websocket_bind: None,
        database: "state.sqlite3".into(),
        certificate: "certificate.der".into(),
        private_key: "private-key.der".into(),
        sip: None,
        webrtc: None,
        limits: Limits::default(),
    };
    private_write(
        &directory.join("server.toml"),
        toml::to_string_pretty(&config)?.as_bytes(),
    )?;
    if print_status {
        println!("Initialized local installation: {}", directory.display());
    }
    Ok(store)
}

/// Explicit maintenance writes preserve file protection and replace one config
/// atomically. Fresh initialization continues to use exclusive private_write.
pub fn private_replace(path: &Path, bytes: &[u8]) -> Result<()> {
    let temporary = path.with_extension(format!("{}.tmp", uuid::Uuid::new_v4()));
    private_write(&temporary, bytes)?;
    fs::rename(&temporary, path)?;
    if let Some(parent) = path.parent() {
        fs::File::open(parent)?.sync_all()?;
    }
    Ok(())
}
