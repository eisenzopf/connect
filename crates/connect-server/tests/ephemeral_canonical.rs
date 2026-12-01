//! The normal canonical runtime bootstraps and retires ephemeral state locally.
#![allow(clippy::unwrap_used)]
#![cfg(unix)]

use connect_client::canonical::{CanonicalClient, CanonicalClientConfig};
use connect_server::{
    canonical::{CanonicalServerConfig, RunningCanonicalServer},
    cli::canonical_init,
};
use connect_store::Store;
use std::{net::UdpSocket, process::Stdio, time::Duration};
use tokio::io::{AsyncBufReadExt, BufReader};

#[tokio::test]
async fn canonical_ephemeral_bootstrap_uses_fresh_authority_on_restart() {
    let root = tempfile::tempdir().unwrap();
    let config_directory = root.path().join("config");
    let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
    let address = socket.local_addr().unwrap();
    drop(socket);
    canonical_init::initialize(&config_directory, false, address).unwrap();
    let mut config = CanonicalServerConfig::load(&config_directory.join("server.toml")).unwrap();
    let original_disk = config.database.clone();
    config.database = config_directory.join("memory.sqlite3");
    config.ephemeral_bootstrap_directory = Some(root.path().into());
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
    let config_path = config_directory.join("ephemeral.toml");
    std::fs::write(&config_path, toml::to_string(&config).unwrap()).unwrap();
    let mut duplicate = tokio::process::Command::new(env!("CARGO_BIN_EXE_connect"));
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
    let root = tempfile::tempdir().unwrap();
    let config_directory = root.path().join("config");
    let address = UdpSocket::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap();
    canonical_init::initialize(&config_directory, false, address).unwrap();
    let config_path = config_directory.join("server.toml");
    let mut config = CanonicalServerConfig::load(&config_path).unwrap();
    config.database = config_directory.join("memory.sqlite3");
    config.ephemeral_bootstrap_directory = Some(root.path().into());
    std::fs::write(&config_path, toml::to_string(&config).unwrap()).unwrap();

    let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_connect"))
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
