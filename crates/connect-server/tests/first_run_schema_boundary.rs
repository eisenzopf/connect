//! Public CLI verifies the current backup and explicit incompatible-state boundary.
#![allow(clippy::unwrap_used)]
use connect_server::cli::{canonical_recovery, first_run};
use connect_store::Store;
use std::{
    path::Path,
    process::{Command, Output},
};

fn cli(arguments: &[&std::ffi::OsStr]) -> Output {
    let binary = std::env::var_os("CONNECT_TEST_BINARY")
        .unwrap_or_else(|| env!("CARGO_BIN_EXE_connect").into());
    let mut command = Command::new(binary);
    command.env_clear();
    for name in ["PATH", "HOME", "TMPDIR", "LANG"] {
        if let Some(value) = std::env::var_os(name) {
            command.env(name, value);
        }
    }
    command.args(arguments).output().unwrap()
}

fn setup(path: &Path) {
    let result = cli(&[
        "setup".as_ref(),
        "init".as_ref(),
        "--directory".as_ref(),
        path.as_os_str(),
        "--bind".as_ref(),
        "127.0.0.1:0".as_ref(),
    ]);
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
}

#[test]
fn current_backup_restores_and_incompatible_state_requires_a_fresh_installation() {
    let directory = tempfile::tempdir().unwrap();
    let state = directory.path().join("current");
    setup(&state);
    let initialized = first_run::inspect(&state).unwrap();
    assert_eq!(initialized.schema, connect_store::SCHEMA_VERSION);
    let original_installation = Store::inspect_snapshot(&state.join("state.sqlite3"))
        .unwrap()
        .installation_id;
    let backup = directory.path().join("backup");
    let capture = |output: &Path| {
        cli(&[
            "backup".as_ref(),
            "--server-config".as_ref(),
            state.join("server.toml").as_os_str(),
            "--config".as_ref(),
            state.join("operator.toml").as_os_str(),
            "--output".as_ref(),
            output.as_os_str(),
        ])
    };
    let captured = capture(&backup);
    assert!(
        captured.status.success(),
        "{}",
        String::from_utf8_lossy(&captured.stderr)
    );
    let manifest = canonical_recovery::verified_manifest(&backup).unwrap();
    let restored = directory.path().join("restored");
    let result = cli(&[
        "restore".as_ref(),
        "--backup".as_ref(),
        backup.as_os_str(),
        "--directory".as_ref(),
        restored.as_os_str(),
    ]);
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    assert_eq!(
        Store::inspect_snapshot(&restored.join("state.sqlite3")).unwrap(),
        manifest.snapshot
    );
    assert_eq!(first_run::inspect(&restored).unwrap(), initialized);

    // This tests refusal by declared schema, not historical binary compatibility.
    let c = rusqlite::Connection::open(state.join("state.sqlite3")).unwrap();
    // A synthetic older-version header needs its historical receipt-table shape
    // for backup inspection. The current runtime still refuses that state.
    c.execute_batch("CREATE TABLE requests(actor TEXT,id TEXT,digest TEXT,operation TEXT,resources TEXT,result TEXT,PRIMARY KEY(actor,id))").unwrap();
    c.execute_batch(
        "PRAGMA wal_checkpoint(TRUNCATE); PRAGMA journal_mode=DELETE; PRAGMA user_version=18;",
    )
    .unwrap();
    drop(c);
    let mut metadata: first_run::SetupState =
        serde_json::from_slice(&std::fs::read(state.join("setup.json")).unwrap()).unwrap();
    metadata.schema = 18;
    connect_server::cli::init::private_replace(
        &state.join("setup.json"),
        &serde_json::to_vec_pretty(&metadata).unwrap(),
    )
    .unwrap();
    let files = [
        "state.sqlite3",
        "state.sqlite3.durable-installation",
        "setup.json",
        "operator.toml",
        "human.toml",
        "agent.toml",
    ]
    .map(|name| (name, std::fs::read(state.join(name)).unwrap()));
    // No command converts older state, and each one says so without changing it.
    let refused = |output: Output, reason: &str| {
        let error = String::from_utf8_lossy(&output.stderr).into_owned();
        assert!(!output.status.success());
        assert!(error.contains(reason), "{error}");
        assert!(files
            .iter()
            .all(|(name, bytes)| std::fs::read(state.join(name)).unwrap() == *bytes));
    };
    let directory_option = ["--directory".as_ref(), state.as_os_str()];
    let on_state = |command: [&'static str; 2]| {
        cli(&[&command.map(std::ffi::OsStr::new)[..], &directory_option].concat())
    };
    refused(on_state(["setup", "inspect"]), "Unsupported setup profile");
    refused(on_state(["setup", "init"]), "Unsupported setup profile");
    let config = state.join("server.toml");
    refused(
        cli(&["serve".as_ref(), "--config".as_ref(), config.as_os_str()]),
        "explicitly initialize a new Gate 6 state path",
    );
    let previous = directory.path().join("previous-backup");
    refused(capture(&previous), "schema");
    assert!(!previous.exists());
    let fresh = directory.path().join("fresh-gate6");
    setup(&fresh);
    assert_ne!(
        Store::inspect_snapshot(&fresh.join("state.sqlite3"))
            .unwrap()
            .installation_id,
        original_installation
    );
    assert!(files
        .iter()
        .all(|(name, bytes)| std::fs::read(state.join(name)).unwrap() == *bytes));
}

#[test]
fn signed_cli_preserves_the_installation_and_rejects_a_verified_older_schema() {
    use sha2::{Digest, Sha256};
    let directory = tempfile::tempdir().unwrap();
    let state = directory.path().join("canonical");
    let backup = directory.path().join("canonical-backup");
    let restored = directory.path().join("canonical-restored");
    let bind = std::net::UdpSocket::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .to_string();
    let init = cli(&[
        "init".as_ref(),
        "--directory".as_ref(),
        state.as_os_str(),
        "--bind".as_ref(),
        bind.as_ref(),
    ]);
    assert!(
        init.status.success(),
        "{}",
        String::from_utf8_lossy(&init.stderr)
    );
    let captured = cli(&[
        "backup".as_ref(),
        "--server-config".as_ref(),
        state.join("server.toml").as_os_str(),
        "--config".as_ref(),
        state.join("operator.toml").as_os_str(),
        "--output".as_ref(),
        backup.as_os_str(),
    ]);
    assert!(
        captured.status.success(),
        "{}",
        String::from_utf8_lossy(&captured.stderr)
    );
    let mut manifest = canonical_recovery::verified_manifest(&backup).unwrap();
    let restore = |destination: &Path| {
        cli(&[
            "restore".as_ref(),
            "--backup".as_ref(),
            backup.as_os_str(),
            "--directory".as_ref(),
            destination.as_os_str(),
        ])
    };
    let result = restore(&restored);
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let database = "state.sqlite3";
    let material = "state.sqlite3.durable-installation";
    let original = Store::inspect_snapshot(&state.join(database)).unwrap();
    assert_eq!(original, manifest.snapshot);
    assert_eq!(
        Store::inspect_snapshot(&restored.join(database)).unwrap(),
        original
    );
    assert!(
        std::fs::read(state.join(material)).unwrap()
            == std::fs::read(restored.join(material)).unwrap()
    );
    let config =
        connect_server::canonical::CanonicalServerConfig::load(&restored.join("server.toml"))
            .unwrap();
    assert_eq!(config.bind.to_string(), bind);
    assert_eq!(config.database, restored.join(database));

    // The refused fixture has a matching checksum and a real older header,
    // so refusal must identify the schema rather than a checksum mismatch.
    let old = backup.join(database);
    let connection = rusqlite::Connection::open(&old).unwrap();
    connection.execute_batch(
        "CREATE TABLE requests(actor TEXT,id TEXT,digest TEXT,operation TEXT,resources TEXT,result TEXT,PRIMARY KEY(actor,id));
         PRAGMA wal_checkpoint(TRUNCATE); PRAGMA journal_mode=DELETE; PRAGMA user_version=18;",
    ).unwrap();
    drop(connection);
    manifest.snapshot = Store::inspect_snapshot(&old).unwrap();
    assert_eq!(manifest.snapshot.schema, 18);
    let saved = std::fs::read(&old).unwrap();
    manifest
        .files
        .insert(database.to_owned(), hex::encode(Sha256::digest(&saved)));
    connect_server::cli::init::private_replace(
        &backup.join("manifest.json"),
        &serde_json::to_vec_pretty(&manifest).unwrap(),
    )
    .unwrap();
    let refused = directory.path().join("old-restore");
    let result = restore(&refused);
    assert!(!result.status.success());
    assert!(
        String::from_utf8_lossy(&result.stderr).contains("Unsupported backup schema"),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    assert!(!refused.exists());
    assert_eq!(std::fs::read(&old).unwrap(), saved);
    assert_eq!(
        Store::inspect_snapshot(&state.join(database)).unwrap(),
        original
    );
}
