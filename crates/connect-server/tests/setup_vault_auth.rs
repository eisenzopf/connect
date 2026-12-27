//! Authority checks run without reading or mutating any native Keychain.
#![allow(clippy::unwrap_used)]
use connect_client::canonical::CanonicalClientConfig;
use connect_connectors::setup::SetupSecretStore;
use connect_server::{
    cli::{
        first_run,
        init::{private_replace, private_write},
    },
    setup_vault::CheckpointVault,
};
use connect_store::{Scope, Store};
use std::path::Path;

/// `connect_durable` subject kind of an issued credential.
const CREDENTIAL_GRANT: i64 = 43;
/// The stopped installation's Store, with the journal that owns its credentials.
fn mounted(directory: &Path) -> Store {
    let store = Store::open(&directory.join("state.sqlite3"), Default::default()).unwrap();
    connect_service::Service::mount_connector_store(&store).unwrap();
    store
}

#[test]
fn current_operator_metadata_installation_and_expiry_guard_vault_access() {
    let tmp = tempfile::tempdir().unwrap();
    let state = tmp.path().join("state");
    let local = "127.0.0.1:0".parse().unwrap();
    first_run::initialize(&state, local, local).unwrap();
    let operator_path = state.join("operator.toml");
    let server_path = state.join("server.toml");
    assert!(CheckpointVault::open(&state.join("agent.toml"), &server_path, None).is_err());
    let vault = CheckpointVault::open(&operator_path, &server_path, None).unwrap();
    let operation = "0123456789abcdef0123456789abcdef";
    let reference = vault.reference(operation).unwrap();
    assert!(vault.reference("malformed").is_err());
    let other = tmp.path().join("other");
    first_run::initialize(&other, local, local).unwrap();
    let foreign = CheckpointVault::open(
        &other.join("operator.toml"),
        &other.join("server.toml"),
        None,
    )
    .unwrap();
    assert!(foreign
        .read(&reference)
        .unwrap_err()
        .to_string()
        .contains("another installation"));
    // Let one admitted vault's key run out while the original stays valid.
    let other_store = mounted(&other);
    let mut second = CanonicalClientConfig::load(&other.join("operator.toml")).unwrap();
    let until = chrono::Utc::now().timestamp() + 5;
    let short = other_store
        .issue(&second.identity_id, Scope::operator(), until)
        .unwrap();
    second.credential = short.token;
    let short_path = other.join("short.toml");
    private_write(
        &short_path,
        toml::to_string_pretty(&second).unwrap().as_bytes(),
    )
    .unwrap();
    let expiring = CheckpointVault::open(&short_path, &other.join("server.toml"), None).unwrap();
    expiring.authorize().unwrap();
    let left = until + 1 - chrono::Utc::now().timestamp();
    std::thread::sleep(std::time::Duration::from_secs(left.max(0) as u64));
    assert!(expiring.authorize().is_err());
    assert!(expiring.reference(operation).is_err());
    foreign.authorize().unwrap();
    vault.authorize().unwrap();
    let original = CanonicalClientConfig::load(&operator_path).unwrap();
    let mut wrong = original.clone();
    wrong.identity_id = "different-identity".into();
    private_replace(
        &operator_path,
        toml::to_string_pretty(&wrong).unwrap().as_bytes(),
    )
    .unwrap();
    assert!(CheckpointVault::open(&operator_path, &server_path, None).is_err());
    private_replace(
        &operator_path,
        toml::to_string_pretty(&original).unwrap().as_bytes(),
    )
    .unwrap();
    let store = mounted(&state);
    let actor = store.authenticate(&original.credential).unwrap();
    store.revoke(&actor, &actor.credential_id).unwrap();
    assert!(vault.reference(operation).is_err());
    assert!(vault.read(&reference).is_err());
    assert!(CheckpointVault::open(&operator_path, &server_path, None).is_err());
    assert!(vault.authorize().is_err());
    // Another program cannot set a revocation back.
    let raw =
        |directory: &Path| rusqlite::Connection::open(directory.join("state.sqlite3")).unwrap();
    let refused = raw(&state)
        .execute("UPDATE credentials SET revoked=0", [])
        .unwrap_err();
    assert!(
        refused
            .to_string()
            .contains("connect_store_writer_guard_v1"),
        "{refused}"
    );
    assert!(vault.authorize().is_err());
    // Nor does a grant that it changed in the journal give any authority.
    foreign.authorize().unwrap();
    let changed = raw(&other)
        .execute(
            "UPDATE durable_journal_facts SET body=x'00' WHERE subject_kind=?1",
            [CREDENTIAL_GRANT],
        )
        .unwrap();
    assert!(changed > 0);
    assert!(foreign.authorize().is_err());
}
