//! A normal CLI installation, including the private material needed to
//! interpret its existing operation and provider IDs after recovery.
#![allow(clippy::unwrap_used)]
#![cfg(unix)]
use connect_client::canonical::CanonicalClientConfig;
use connect_server::cli::{canonical_init, canonical_recovery, init, recovery};
use connect_store::Store;
use std::{fs, os::unix::fs::PermissionsExt, path::Path};

const KEY: &str = "state.sqlite3.durable-installation";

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
    let mapping = |base: &Path| {
        let store =
            Store::open_administration(&base.join("state.sqlite3"), Default::default()).unwrap();
        store.verify_durable_bindings().unwrap();
        store.identity_durable_keys(&operator.identity_id).unwrap()
    };
    let before = mapping(&source);
    assert!(before.keys.is_some());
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
