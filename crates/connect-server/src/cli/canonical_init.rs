//! Fresh signed canonical installation. Trusted offline enrollment precedes use.
use super::init::private_write;
use crate::canonical::CanonicalServerConfig;
use anyhow::{Context, Result};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use connect_client::canonical::CanonicalClientConfig;
use connect_protocol::{provisioning::*, Limits};
use connect_store::{IssuedCredential, Scope, Store};
use std::{net::SocketAddr, path::Path};

/// Publish only a complete new installation. Never convert an existing directory
/// or infer a server signing pin from an unauthenticated connection.
pub fn initialize(directory: &Path, example: bool, bind: SocketAddr) -> Result<()> {
    initialize_with_http(directory, example, bind, None)
}
pub fn initialize_with_http(
    directory: &Path,
    example: bool,
    bind: SocketAddr,
    http_bind: Option<SocketAddr>,
) -> Result<()> {
    initialize_signed(directory, example, bind, http_bind, SigningAlgorithm::EdDSA)
}
/// Generate independent server and client keys for the selected signed cohort.
pub fn initialize_signed(
    directory: &Path,
    example: bool,
    bind: SocketAddr,
    http_bind: Option<SocketAddr>,
    algorithm: SigningAlgorithm,
) -> Result<()> {
    #[cfg(not(unix))]
    anyhow::bail!("Canonical initialization requires the qualified Unix filesystem profile");
    anyhow::ensure!(bind.ip().is_loopback(), "Initialization requires loopback");
    anyhow::ensure!(
        http_bind.is_none_or(|a| a.ip().is_loopback() && a.port() != 0),
        "Saved application configuration requires a concrete loopback HTTP port"
    );
    anyhow::ensure!(
        std::fs::symlink_metadata(directory)
            .is_err_and(|e| e.kind() == std::io::ErrorKind::NotFound),
        "Initialization requires a new destination directory"
    );
    let parent = directory
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    std::fs::create_dir_all(parent)?;
    let stage = parent.join(format!(".connect-init-{}", uuid::Uuid::new_v4().simple()));
    std::fs::create_dir(&stage)?;
    struct Staging(Option<std::path::PathBuf>);
    impl Drop for Staging {
        fn drop(&mut self) {
            if let Some(path) = self.0.take() {
                let _ = std::fs::remove_dir_all(path);
            }
        }
    }
    let mut staging = Staging(Some(stage.clone()));
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&stage, std::fs::Permissions::from_mode(0o700))?;
    }
    let people = example.then_some(["reviews", "agent"]);
    populate(&stage, people, bind, http_bind, algorithm)?;
    protect(&stage)?;
    std::fs::File::open(&stage)?.sync_all()?;
    // Unlike ordinary rename, this cannot replace a destination created after
    // preflight. A failure leaves every pre-existing file/directory untouched.
    #[cfg(unix)]
    publish(&stage, directory)?;
    staging.0.take();
    std::fs::File::open(parent)?
        .sync_all()
        .context("Canonical installation published; parent directory sync failed")?;
    drop(staging);
    println!(
        "Initialized signed canonical installation: {}",
        directory.display()
    );
    Ok(())
}
/// Restrict every generated file to its owner before the directory is published.
pub(super) fn protect(stage: &Path) -> Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mut directories = vec![stage.to_path_buf()];
        while let Some(path) = directories.pop() {
            for entry in std::fs::read_dir(path)? {
                let entry = entry?;
                let kind = entry.file_type()?;
                anyhow::ensure!(
                    kind.is_file() || kind.is_dir(),
                    "Unexpected bootstrap file type"
                );
                let mode = if kind.is_dir() { 0o700 } else { 0o600 };
                std::fs::set_permissions(entry.path(), std::fs::Permissions::from_mode(mode))?;
                if kind.is_dir() {
                    directories.push(entry.path());
                }
            }
        }
    }
    Ok(())
}
#[cfg(unix)]
fn publish(stage: &Path, directory: &Path) -> Result<()> {
    rustix::fs::renameat_with(
        rustix::fs::CWD,
        stage,
        rustix::fs::CWD,
        directory,
        rustix::fs::RenameFlags::NOREPLACE,
    )
    .context("Publish new canonical installation without replacement")?;
    Ok(())
}
/// Fill an empty private directory with a signed installation, its operator and,
/// if named, two ordinary people who may communicate with each other.
pub(super) fn populate(
    directory: &Path,
    people: Option<[&str; 2]>,
    bind: SocketAddr,
    http_bind: Option<SocketAddr>,
    algorithm: SigningAlgorithm,
) -> Result<()> {
    let store = Store::initialize(&directory.join("state.sqlite3"), Limits::default())?;
    connect_service::Service::mount_connector_store(&store)?;
    let tls = crate::tls::generate_local_certificate()?;
    private_write(&directory.join("certificate.der"), tls.cert.der().as_ref())?;
    private_write(
        &directory.join("private-key.der"),
        &tls.signing_key.serialize_der(),
    )?;
    let signing = signing_key(algorithm)?;
    private_write(
        &directory.join("server-signing.der"),
        &signing.serialize_der(),
    )?;
    private_write(
        &directory.join("server-signing.pub"),
        signing.public_key_raw(),
    )?;
    let now = chrono::Utc::now();
    let expires = chrono::DateTime::from_timestamp(now.timestamp() + 30 * 86400, 0)
        .context("Canonical bootstrap expiry")?;
    private_write(&directory.join("connect.yaml"), connect_service::MODEL_YAML)?;
    let server = CanonicalServerConfig {
        orchestration_model: Some("connect.yaml".into()),
        native_session_observe_owner: false,
        ephemeral_bootstrap_directory: None,
        https: Vec::new(),
        webrtc: None,
        network_profile: Default::default(),
        webtransport: None,
        websocket: None,
        session_reconnect_grace_seconds: 30,
        bind,
        database: "state.sqlite3".into(),
        certificate: "certificate.der".into(),
        private_key: "private-key.der".into(),
        signing_key_id: "connect-server".into(),
        signing_algorithm: algorithm.as_str().into(),
        signing_private_key: "server-signing.der".into(),
        signing_key_not_before: now - chrono::Duration::seconds(1),
        signing_key_expires_at: expires,
        http_bind,
        mcp: None,
        record_https: None,
        record_retention: Default::default(),
        user_assurance: Vec::new(),
        telephone: None,
        public_vapi: None,
        provider_voice: None,
        provider_messages: None,
        limits: Limits::default(),
    };
    server.validate()?;
    let operator = crate::cli::init::identity(&store, "operator")?;
    let admin = store.issue(&operator.id, Scope::operator(), expires.timestamp())?;
    let administrator = admin.id.clone();
    write_client(
        &store,
        directory,
        "operator",
        admin,
        &administrator,
        &server,
        algorithm,
    )?;
    if let Some(names) = people {
        let [first, second] = names.map(|name| crate::cli::init::identity(&store, name));
        let (first, second) = (first?, second?);
        for (name, person, peer) in [(names[0], &first, &second), (names[1], &second, &first)] {
            let key = store.issue(
                &person.id,
                Scope::collaboration(vec![peer.id.clone()]),
                expires.timestamp(),
            )?;
            write_client(
                &store,
                directory,
                name,
                key,
                &administrator,
                &server,
                algorithm,
            )?;
        }
    }
    private_write(
        &directory.join("server.toml"),
        toml::to_string_pretty(&server)?.as_bytes(),
    )?;
    store.integrity_check()?;
    Ok(())
}
/// Provision the first operator for a new, already-owned ephemeral database.
pub(crate) fn prepare_ephemeral_operator(
    store: &Store,
    server: &CanonicalServerConfig,
    signing_secret: &[u8],
    certificate: &[u8],
) -> Result<tempfile::TempDir> {
    let parent = server
        .ephemeral_bootstrap_directory
        .as_ref()
        .context("Missing ephemeral bootstrap directory")?;
    let metadata = std::fs::symlink_metadata(parent)?;
    anyhow::ensure!(
        metadata.is_dir(),
        "Ephemeral bootstrap requires a real directory"
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        anyhow::ensure!(
            metadata.uid() == rustix::process::geteuid().as_raw()
                && metadata.permissions().mode() & 0o077 == 0,
            "Ephemeral bootstrap directory must be private to the current user"
        );
    }
    let mut builder = tempfile::Builder::new();
    builder.prefix("connect-ephemeral-");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        builder.permissions(std::fs::Permissions::from_mode(0o700));
    }
    let root = builder.tempdir_in(parent)?;
    let directory = root.path();
    private_write(&directory.join("certificate.der"), certificate)?;
    let signing = rcgen::KeyPair::try_from(signing_secret)?;
    private_write(
        &directory.join("server-signing.pub"),
        signing.public_key_raw(),
    )?;
    let algorithm = if server.signing_algorithm == "ES256" {
        SigningAlgorithm::ES256
    } else {
        SigningAlgorithm::EdDSA
    };
    let operator = crate::cli::init::identity(&store, "operator")?;
    let admin = store.issue(
        &operator.id,
        Scope::operator(),
        server.signing_key_expires_at.timestamp(),
    )?;
    let administrator = admin.id.clone();
    write_client(
        store,
        directory,
        "operator",
        admin,
        &administrator,
        server,
        algorithm,
    )?;
    Ok(root)
}
fn signing_key(algorithm: SigningAlgorithm) -> Result<rcgen::KeyPair> {
    Ok(rcgen::KeyPair::generate_for(match algorithm {
        SigningAlgorithm::EdDSA => &rcgen::PKCS_ED25519,
        SigningAlgorithm::ES256 => &rcgen::PKCS_ECDSA_P256_SHA256,
    })?)
}
fn write_client(
    store: &Store,
    directory: &Path,
    name: &str,
    credential: IssuedCredential,
    administrator: &str,
    server: &CanonicalServerConfig,
    algorithm: SigningAlgorithm,
) -> Result<()> {
    let actor = store.revalidate(&credential.id)?;
    if let Some(endpoint) = server.http_bind {
        let application = connect_client::application::ApplicationClientConfig {
            endpoint,
            credential: credential.token.clone(),
            expires_at: chrono::DateTime::from_timestamp(actor.expires_at, 0)
                .context("Application credential expiry")?,
            timeout_ms: 10_000,
        };
        application.validate()?;
        private_write(
            &directory.join(format!("{name}.application.toml")),
            toml::to_string_pretty(&application)?.as_bytes(),
        )?;
    }
    let pair = signing_key(algorithm)?;
    let private = format!("{name}-signing.der");
    private_write(&directory.join(&private), &pair.serialize_der())?;
    let device_id = format!("device_{}", uuid::Uuid::new_v4().simple());
    let key_id = format!("key_{}", uuid::Uuid::new_v4().simple());
    let platform = std::env::consts::OS;
    store.execute_provisioning(
        administrator,
        ProvisioningCommand::Endpoint {
            operation_id: format!("bootstrap-device-{name}"),
            identity_id: actor.identity_id.clone(),
            device: DeviceSpec {
                id: device_id.clone(),
                kind: "desktop".into(),
                platform: platform.into(),
            },
            transport: EndpointTransport::Quic,
            address: format!("quic://localhost:{}/{device_id}", server.bind.port()),
            capabilities: vec!["data".into()],
            secret_ref: None,
        },
    )?;
    store.execute_provisioning(
        administrator,
        ProvisioningCommand::SigningKey {
            operation_id: format!("bootstrap-key-{name}"),
            identity_id: actor.identity_id.clone(),
            credential_id: credential.id,
            device_id: device_id.clone(),
            key_id: key_id.clone(),
            algorithm,
            public_key: URL_SAFE_NO_PAD.encode(pair.public_key_raw()),
            not_before: server.signing_key_not_before.timestamp(),
            expires_at: actor.expires_at,
            expected_revision: None,
        },
    )?;
    let client = CanonicalClientConfig {
        network_profile: Default::default(),
        endpoint: server.bind,
        server_name: "localhost".into(),
        trust_certificate: "certificate.der".into(),
        credential: credential.token,
        identity_id: actor.identity_id,
        device_id,
        device_kind: "desktop".into(),
        device_platform: platform.into(),
        signing_key_id: key_id,
        signing_algorithm: algorithm.as_str().into(),
        signing_private_key: private.into(),
        server_key_id: server.signing_key_id.clone(),
        server_algorithm: server.signing_algorithm.clone(),
        server_public_key: "server-signing.pub".into(),
        server_key_not_before: server.signing_key_not_before,
        server_key_expires_at: server.signing_key_expires_at,
        timeout_ms: 10_000,
    };
    client.validate()?;
    private_write(
        &directory.join(format!("{name}.toml")),
        toml::to_string_pretty(&client)?.as_bytes(),
    )?;
    Ok(())
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    #[test]
    fn destination_created_after_preflight_is_preserved_even_when_empty() {
        use std::os::unix::fs::MetadataExt;
        let temp = tempfile::tempdir().unwrap();
        let stage = temp.path().join("stage");
        let target = temp.path().join("destination");
        std::fs::create_dir(&stage).unwrap();
        std::fs::write(stage.join("ready"), b"new state").unwrap();
        assert!(!target.exists());
        std::fs::create_dir(&target).unwrap();
        let original = std::fs::metadata(&target).unwrap().ino();
        assert!(publish(&stage, &target).is_err());
        assert_eq!(std::fs::metadata(&target).unwrap().ino(), original);
        assert_eq!(std::fs::read_dir(&target).unwrap().count(), 0);
        assert_eq!(std::fs::read(stage.join("ready")).unwrap(), b"new state");
    }
}
