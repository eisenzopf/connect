//! The normal canonical runtime bootstraps and retires ephemeral state locally.
#![recursion_limit = "256"]
#![allow(clippy::unwrap_used)]
#![cfg(unix)]

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use connect_client::{
    application::{ApplicationClient, ApplicationClientConfig},
    canonical::{CanonicalClient, CanonicalClientConfig},
};
use connect_protocol::{credential_issuance::CredentialIssueRequest, provisioning::*};
use connect_server::{
    canonical::{CanonicalServerConfig, RunningCanonicalServer},
    cli::canonical_init,
};
use connect_store::Store;
use std::{
    net::{TcpListener, UdpSocket},
    path::Path,
    process::Stdio,
    time::Duration,
};
use tokio::io::{AsyncBufReadExt, BufReader};

fn private_runtime_dir() -> tempfile::TempDir {
    use std::os::unix::fs::PermissionsExt;
    tempfile::Builder::new()
        .permissions(std::fs::Permissions::from_mode(0o700))
        .tempdir()
        .unwrap()
}

fn connect_cli() -> tokio::process::Command {
    // Local Gate 6 rehearsals can stage the same built executable on fast
    // fixture storage so cold I/O does not consume the ownership deadline.
    let executable = std::env::var_os("CONNECT_G6_EPHEMERAL_TEST_CONNECT")
        .unwrap_or_else(|| env!("CARGO_BIN_EXE_connect").into());
    tokio::process::Command::new(executable)
}

async fn enroll_signed_peer(operator: &Path, key_root: &Path) -> CanonicalClientConfig {
    let mut peer = CanonicalClientConfig::load(operator).unwrap();
    let application =
        ApplicationClientConfig::load(&operator.with_file_name("operator.application.toml"))
            .unwrap();
    let mut admin = ApplicationClient::open(application).await.unwrap();
    let create = ProvisioningCommand::Identity {
        operation_id: "ephemeral-public-provision".into(),
        alias: "ephemeral-peer".into(),
        kind: IdentityKind::Human,
        display_name: None,
    };
    let first = admin.provision(create.clone()).await.unwrap();
    assert_eq!(admin.provision(create).await.unwrap(), first);
    let ProvisioningOutcome::Identity { identity_id, .. } = first else {
        panic!("expected provisioned identity");
    };
    let expires_at = chrono::Utc::now().timestamp() + 600;
    let request = CredentialIssueRequest {
        operation_id: "ephemeral-public-credential".into(),
        identity_id: identity_id.clone(),
        operations: vec!["conversation.list".into()],
        recipients: Vec::new(),
        expires_at,
    };
    let credential = admin
        .issue_scoped_credential(request.clone())
        .await
        .unwrap();
    assert_eq!(
        admin.issue_scoped_credential(request).await.unwrap(),
        credential
    );
    let device = DeviceSpec {
        id: "ephemeral-peer-device".into(),
        kind: "desktop".into(),
        platform: std::env::consts::OS.into(),
    };
    admin
        .provision(ProvisioningCommand::Endpoint {
            operation_id: "ephemeral-public-device".into(),
            identity_id: identity_id.clone(),
            device: device.clone(),
            transport: EndpointTransport::Quic,
            address: format!("quic://localhost:{}/{}", peer.endpoint.port(), device.id),
            capabilities: vec!["data".into()],
            secret_ref: None,
        })
        .await
        .unwrap();
    let signer = rcgen::KeyPair::generate_for(&rcgen::PKCS_ED25519).unwrap();
    let key_id = "ephemeral-peer-key";
    admin
        .provision(ProvisioningCommand::SigningKey {
            operation_id: "ephemeral-public-key".into(),
            identity_id: identity_id.clone(),
            credential_id: credential.credential_id,
            device_id: device.id.clone(),
            key_id: key_id.into(),
            algorithm: SigningAlgorithm::EdDSA,
            public_key: URL_SAFE_NO_PAD.encode(signer.public_key_raw()),
            not_before: chrono::Utc::now().timestamp() - 1,
            expires_at,
            expected_revision: None,
        })
        .await
        .unwrap();
    let key_path = key_root.join("ephemeral-peer.der");
    connect_server::cli::init::private_write(&key_path, &signer.serialize_der()).unwrap();
    peer.identity_id = identity_id;
    peer.credential = credential.credential;
    peer.device_id = device.id;
    peer.device_kind = device.kind;
    peer.device_platform = device.platform;
    peer.signing_key_id = key_id.into();
    peer.signing_private_key = key_path;
    peer
}

#[tokio::test]
async fn canonical_ephemeral_bootstrap_uses_fresh_authority_on_restart() {
    let root = private_runtime_dir();
    let config_directory = root.path().join("config");
    let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
    let address = socket.local_addr().unwrap();
    drop(socket);
    canonical_init::initialize(&config_directory, false, address).unwrap();
    let mut config = CanonicalServerConfig::load(&config_directory.join("server.toml")).unwrap();
    let original_disk = config.database.clone();
    config.database = config_directory.join("memory.sqlite3");
    config.ephemeral_bootstrap_directory = Some(root.path().into());
    config.http_bind = Some(
        TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap(),
    );
    let mut mistaken = config.clone();
    mistaken.database = original_disk.clone();
    let mistaken_path = config_directory.join("mistaken-memory.toml");
    std::fs::write(&mistaken_path, toml::to_string(&mistaken).unwrap()).unwrap();
    let operator_path = config_directory.join("operator.toml");
    let backup = root.path().join("forbidden-backup");
    for error in [
        connect_server::cli::canonical_recovery::backup(&mistaken_path, &operator_path, &backup)
            .unwrap_err(),
        connect_server::cli::agent_access::create(
            &operator_path,
            &mistaken_path,
            "forbidden",
            None,
        )
        .unwrap_err(),
    ] {
        assert!(error
            .to_string()
            .contains("Offline administration requires a durable server configuration"));
    }
    assert!(!backup.exists());
    assert!(RunningCanonicalServer::start(mistaken).await.is_err());
    let first = RunningCanonicalServer::start(config.clone()).await.unwrap();
    let first_path = first.ephemeral_operator_config().unwrap();
    let first_config = CanonicalClientConfig::load(&first_path).unwrap();
    let first_store = first.store.clone();
    let first_installation = first_store.installation_id().unwrap();
    let first_identity = first_config.identity_id.clone();
    let mut admin = CanonicalClient::open(first_config.clone()).await.unwrap();
    admin.list_conversations(Default::default()).await.unwrap();
    admin.close();
    let mut enrolled = enroll_signed_peer(&first_path, root.path()).await;
    let mut peer = CanonicalClient::open(enrolled.clone()).await.unwrap();
    peer.list_conversations(Default::default()).await.unwrap();
    peer.close();
    let config_path = config_directory.join("ephemeral.toml");
    std::fs::write(&config_path, toml::to_string(&config).unwrap()).unwrap();
    let mut duplicate = connect_cli();
    duplicate
        .args(["serve", "--config"])
        .arg(&config_path)
        .kill_on_drop(true);
    let refused = tokio::time::timeout(Duration::from_secs(8), duplicate.output())
        .await
        .unwrap()
        .unwrap();
    assert!(!refused.status.success());
    assert!(String::from_utf8_lossy(&refused.stderr).contains("installation is already in use"));
    assert!(RunningCanonicalServer::start(config.clone()).await.is_err());
    assert!(Store::open_administration(&config.database, Default::default()).is_err());
    first.shutdown().await.unwrap();
    assert!(!first_path.exists());
    assert!(first_store.create_identity("retired").is_err());

    let next = RunningCanonicalServer::start(config.clone()).await.unwrap();
    let next_path = next.ephemeral_operator_config().unwrap();
    let next_config = CanonicalClientConfig::load(&next_path).unwrap();
    assert_ne!(next_config.identity_id, first_identity);
    assert_ne!(next.store.installation_id().unwrap(), first_installation);
    assert!(next.store.authenticate(&first_config.credential).is_err());
    enrolled.trust_certificate = next_config.trust_certificate.clone();
    enrolled.server_public_key = next_config.server_public_key.clone();
    if let Ok(mut stale) = CanonicalClient::open(enrolled).await {
        assert!(stale.list_conversations(Default::default()).await.is_err());
        stale.close();
    }
    let mut admin = CanonicalClient::open(next_config).await.unwrap();
    admin.list_conversations(Default::default()).await.unwrap();
    admin.close();
    next.shutdown().await.unwrap();
    assert!(!next_path.exists());
    assert!(Store::open_administration(&config.database, Default::default()).is_err());
    assert!(!config.database.with_extension("sqlite3-wal").exists());
    assert!(original_disk.exists());
}

#[tokio::test]
async fn canonical_ephemeral_state_is_lost_after_abrupt_process_exit() {
    let root = private_runtime_dir();
    let config_directory = root.path().join("config");
    let address = UdpSocket::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap();
    canonical_init::initialize_signed(
        &config_directory,
        false,
        address,
        None,
        SigningAlgorithm::ES256,
    )
    .unwrap();
    let config_path = config_directory.join("server.toml");
    let mut config = CanonicalServerConfig::load(&config_path).unwrap();
    config.database = config_directory.join("memory.sqlite3");
    config.ephemeral_bootstrap_directory = Some(root.path().into());
    std::fs::write(&config_path, toml::to_string(&config).unwrap()).unwrap();

    let mut child = connect_cli()
        .args(["serve", "--config"])
        .arg(&config_path)
        .kill_on_drop(true)
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let first_path = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let line = lines
                .next_line()
                .await
                .unwrap()
                .expect("ephemeral startup outcome");
            if let Some(path) = line.strip_prefix("ephemeral_operator_config=") {
                break std::path::PathBuf::from(path);
            }
        }
    })
    .await
    .unwrap();
    let first = CanonicalClientConfig::load(&first_path).unwrap();
    let mut operator = CanonicalClient::open(first.clone()).await.unwrap();
    let mut request = connect_protocol::conversations::CreateRequest::persistent(vec![]);
    request.tenant_id = Some("tnt_default".into());
    let room = operator
        .create_conversation("before-process-death", request)
        .await
        .unwrap();
    operator.close();
    child.kill().await.unwrap();
    assert!(!child.wait().await.unwrap().success());

    let next = RunningCanonicalServer::start(config.clone()).await.unwrap();
    assert!(next.store.authenticate(&first.credential).is_err());
    let next_config =
        CanonicalClientConfig::load(&next.ephemeral_operator_config().unwrap()).unwrap();
    let mut new_operator = CanonicalClient::open(next_config).await.unwrap();
    let listed = new_operator
        .list_conversations(Default::default())
        .await
        .unwrap();
    assert!(!listed
        .conversations
        .iter()
        .any(|conversation| conversation.id == room.id));
    new_operator.close();
    next.shutdown().await.unwrap();
    assert!(!config.database.with_extension("sqlite3-wal").exists());
}
