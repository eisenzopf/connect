#![recursion_limit = "256"]
//! A normal CLI installation, including the private material needed to
//! interpret its existing operation and provider IDs after recovery.
#![allow(clippy::unwrap_used)]
#![cfg(unix)]
use connect_client::canonical::CanonicalClientConfig;
use connect_server::cli::{canonical_init, canonical_recovery, init, recovery};
use connect_store::Store;
use std::{fs, os::unix::fs::PermissionsExt, path::Path};

const KEY: &str = "state.sqlite3.durable-installation";

/// The keys that a stopped installation gives this credential's identity. The
/// same read as `connect first-run` uses on existing state.
fn durable_keys(directory: &Path, identity_id: &str, credential: &str) -> (i64, i64) {
    let database = directory.join("state.sqlite3");
    let store = Store::open_administration(&database, Default::default()).unwrap();
    store.verify_durable_bindings().unwrap();
    let admission = Store::inspect_file_credential(&database, credential).unwrap();
    assert_eq!(admission.actor.identity_id, identity_id);
    admission.durable_keys.unwrap()
}
fn same_private_file(source: &Path, other: &Path) {
    let original = fs::read(source.join(KEY)).unwrap();
    assert_eq!(original.len(), 48);
    assert!(original == fs::read(other.join(KEY)).unwrap());
    assert_eq!(
        fs::metadata(other.join(KEY)).unwrap().permissions().mode() & 0o077,
        0
    );
    let path = other.join("state.sqlite3");
    assert_eq!(
        connect_service::durable_installation_for_backup(&path).unwrap(),
        Some(other.join(KEY))
    );
}

#[test]
fn canonical_backup_restores_the_principal_and_refuses_an_unbound_or_missing_secret() {
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("source");
    let backup = dir.path().join("backup");
    let restored = dir.path().join("restored");
    canonical_init::initialize(&source, false, "127.0.0.1:4744".parse().unwrap()).unwrap();
    let operator = CanonicalClientConfig::load(&source.join("operator.toml")).unwrap();
    let mapping = |base: &Path| durable_keys(base, &operator.identity_id, &operator.credential);
    let before = mapping(&source);
    canonical_recovery::backup(
        &source.join("server.toml"),
        &source.join("operator.toml"),
        &backup,
    )
    .unwrap();
    assert!(canonical_recovery::verified_manifest(&backup)
        .unwrap()
        .files
        .contains_key(KEY));
    same_private_file(&source, &backup);
    canonical_recovery::restore(&backup, &restored).unwrap();
    same_private_file(&source, &restored);
    assert_eq!(mapping(&restored), before);
    assert_eq!(
        Store::inspect_snapshot(&source.join("state.sqlite3")).unwrap(),
        Store::inspect_snapshot(&restored.join("state.sqlite3")).unwrap()
    );

    // A file and its checksum can both be replaced. Verification still
    // checks the fingerprint inside the captured durable database.
    let target = dir.path().join("must-not-exist");
    let mut manifest = canonical_recovery::verified_manifest(&backup).unwrap();
    let wrong = [7u8; 48];
    fs::write(backup.join(KEY), wrong).unwrap();
    use sha2::Digest;
    manifest
        .files
        .insert(KEY.into(), hex::encode(sha2::Sha256::digest(wrong)));
    fs::write(
        backup.join("manifest.json"),
        serde_json::to_vec(&manifest).unwrap(),
    )
    .unwrap();
    assert!(canonical_recovery::restore(&backup, &target).is_err());
    assert!(!target.exists());
    fs::remove_file(backup.join(KEY)).unwrap();
    manifest.files.remove(KEY);
    fs::write(
        backup.join("manifest.json"),
        serde_json::to_vec(&manifest).unwrap(),
    )
    .unwrap();
    assert!(canonical_recovery::restore(&backup, &target).is_err());
    assert!(!target.exists());
    fs::remove_file(source.join(KEY)).unwrap();
    assert!(canonical_recovery::backup(
        &source.join("server.toml"),
        &source.join("operator.toml"),
        &target
    )
    .is_err());
    assert!(!target.exists());
    assert!(!source.join(KEY).exists());
}

#[test]
fn local_recovery_also_preserves_the_installation_binding() {
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("local");
    let backup = dir.path().join("backup");
    let restored = dir.path().join("restored");
    let bind = "127.0.0.1:4744".parse().unwrap();
    init::initialize(&source, false, bind).unwrap();
    recovery::backup(
        &source.join("server.toml"),
        &source.join("operator.toml"),
        &backup,
    )
    .unwrap();
    same_private_file(&source, &backup);
    recovery::restore(&backup, &restored, bind, None).unwrap();
    same_private_file(&source, &restored);
}

#[test]
fn first_run_preserves_all_three_mappings_and_refuses_missing_installation_material() {
    use connect_server::cli::first_run;
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("first-run");
    let bind = "127.0.0.1:0".parse().unwrap();
    let first = first_run::initialize(&source, bind).unwrap();
    let mappings = || {
        ["operator", "human", "agent"].map(|name| {
            let config =
                connect_client::ClientConfig::load(&source.join(format!("{name}.toml"))).unwrap();
            durable_keys(&source, &config.identity_id, &config.credential)
        })
    };
    let before = mappings();
    assert!(before.iter().all(|pair| pair.0 == before[0].0));
    let principals = before
        .map(|pair| pair.1)
        .into_iter()
        .collect::<std::collections::BTreeSet<_>>();
    assert_eq!(principals.len(), 3);
    assert_eq!(first_run::initialize(&source, bind).unwrap(), first);
    assert_eq!(mappings(), before);
    let key = dir.path().join("moved-key");
    fs::rename(source.join(KEY), &key).unwrap();
    assert!(first_run::inspect(&source).is_err());
    assert!(first_run::initialize(&source, bind).is_err());
    assert!(init::initialize_quiet(&source, false, bind).is_err());
    assert!(!source.join(KEY).exists());
    // The journal cannot be read without its key. With the key back, the
    // refused attempts have changed nothing.
    fs::rename(&key, source.join(KEY)).unwrap();
    assert_eq!(mappings(), before);
}

#[test]
fn presence_assigns_distinct_local_identities_during_initialization() {
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("presence");
    connect_server::cli::presence::initialize(
        &source,
        "127.0.0.1:4744".parse().unwrap(),
        "00000000-0000-4000-8000-000000000001",
        None,
        None,
    )
    .unwrap();
    let keys = ["human", "assistant"].map(|name| {
        let config =
            connect_client::ClientConfig::load(&source.join(format!("{name}.toml"))).unwrap();
        durable_keys(&source, &config.identity_id, &config.credential)
    });
    assert_eq!(keys[0].0, keys[1].0);
    assert_ne!(keys[0].1, keys[1].1);
}

#[tokio::test]
async fn a_restored_backup_starts_after_the_original_directory_is_gone() {
    use connect_server::canonical::{CanonicalServerConfig, RunningCanonicalServer};
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("source");
    let backup = dir.path().join("backup");
    let restored = dir.path().join("restored");
    canonical_init::initialize(&source, false, "127.0.0.1:0".parse().unwrap()).unwrap();
    canonical_recovery::backup(
        &source.join("server.toml"),
        &source.join("operator.toml"),
        &backup,
    )
    .unwrap();
    fs::remove_dir_all(&source).unwrap();
    canonical_recovery::restore(&backup, &restored).unwrap();
    fs::remove_dir_all(&backup).unwrap();
    let config = CanonicalServerConfig::load(&restored.join("server.toml")).unwrap();
    assert_eq!(config.orchestration_model, None);
    let server = Box::pin(RunningCanonicalServer::start(config))
        .await
        .unwrap();
    server.shutdown().await.unwrap();
}
