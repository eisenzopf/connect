//! The normal canonical runtime bootstraps and retires ephemeral state locally.
#![allow(clippy::unwrap_used)]
#![cfg(unix)]

use connect_client::canonical::{CanonicalClient, CanonicalClientConfig};
use connect_server::{
    canonical::{CanonicalServerConfig, RunningCanonicalServer},
    cli::canonical_init,
};
use connect_store::Store;
use std::net::UdpSocket;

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
