//! Isolated provider-free setup acceptance; no owner paths or model account.
#![allow(clippy::unwrap_used)]
#![recursion_limit = "256"]
use connect_client::{
    application::{ApplicationClient, ApplicationClientConfig},
    canonical::{CanonicalClient, CanonicalClientConfig},
};
use connect_protocol::{Operation, Outcome};
use connect_server::{
    canonical::{CanonicalServerConfig, RunningCanonicalServer},
    cli::{canonical_recovery, first_run},
};
use std::{net::SocketAddr, path::Path};

#[path = "support/program.rs"]
mod program;
use program::connect;

/// Port zero: setup selects a free port.
fn local() -> SocketAddr {
    "127.0.0.1:0".parse().unwrap()
}
fn text(path: &Path) -> &str {
    path.to_str().unwrap()
}

#[tokio::test]
async fn public_setup_commands_emit_one_json_document_and_init_keeps_its_status() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../.local/gate5-first-run-cli");
    std::fs::create_dir_all(&root).unwrap();
    let directory = tempfile::tempdir_in(root).unwrap();
    let run = |command: &[&str], state: &Path| {
        let options = ["--directory", text(state), "--bind", "127.0.0.1:0"];
        connect(&[command, &options].concat())
    };
    let state = directory.path().join("fresh");
    let first: first_run::SetupState =
        serde_json::from_slice(&run(&["setup", "init"], &state)).unwrap();
    let repeated: first_run::SetupState =
        serde_json::from_slice(&run(&["setup", "init"], &state)).unwrap();
    assert_eq!(first, repeated);
    // The next command in the setup guide.
    program::starts(&state.join("server.toml"), directory.path()).await;
    let demo: serde_json::Value = serde_json::from_slice(&run(
        &["setup", "demo"],
        &directory.path().join("fresh-demo"),
    ))
    .unwrap();
    assert_eq!(demo["profile"], "connect-first-run-proof/1");
    assert_eq!(demo["restart_history"], true);
    assert_eq!(demo["provider_requests"], 0);
    let plain = run(&["init"], &directory.path().join("plain"));
    assert!(
        String::from_utf8_lossy(&plain).starts_with("Initialized signed canonical installation:")
    );
}
#[tokio::test]
async fn provider_free_native_demo_repeats_and_preserves_restart_history() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fresh");
    let state = first_run::initialize(&path, local(), local()).unwrap();
    assert_ne!(state.bind.port(), 0);
    assert_ne!(state.http_bind.port(), 0);
    assert!(!state.tasks_required);
    let old = std::fs::read(path.join("agent.toml")).unwrap();
    assert_eq!(
        state,
        first_run::initialize(&path, local(), local()).unwrap()
    );
    assert_eq!(old, std::fs::read(path.join("agent.toml")).unwrap());
    first_run::verify(&path).await.unwrap();
    first_run::verify(&path).await.unwrap();
}
#[test]
fn conflicts_partial_state_and_permissions_are_actionable_and_preserved() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("occupied");
    let port = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    assert!(
        first_run::initialize(&path, port.local_addr().unwrap(), local())
            .unwrap_err()
            .to_string()
            .contains("occupied")
    );
    assert!(!path.exists());
    let http = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    assert!(
        first_run::initialize(&path, local(), http.local_addr().unwrap())
            .unwrap_err()
            .to_string()
            .contains("occupied")
    );
    assert!(!path.exists());
    let partial = dir.path().join("partial");
    std::fs::create_dir(&partial).unwrap();
    std::fs::write(partial.join("state.sqlite3"), b"preserved").unwrap();
    assert!(first_run::initialize(&partial, local(), local()).is_err());
    assert_eq!(
        std::fs::read(partial.join("state.sqlite3")).unwrap(),
        b"preserved"
    );
    let interrupted = dir.path().join("interrupted");
    std::fs::create_dir(dir.path().join(".interrupted.connect-initializing")).unwrap();
    assert!(first_run::initialize(&interrupted, local(), local())
        .unwrap_err()
        .to_string()
        .contains("Interrupted"));
    let fresh = dir.path().join("fresh");
    first_run::initialize(&fresh, local(), local()).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(
            fresh.join("agent.toml"),
            std::fs::Permissions::from_mode(0o644),
        )
        .unwrap();
        assert!(first_run::inspect(&fresh).is_err());
    }
}

#[tokio::test]
async fn selected_agent_export_keeps_normal_key_and_preserves_existing_host_config() {
    let temp = tempfile::tempdir().unwrap();
    let directory = temp.path().join("setup");
    first_run::initialize(&directory, local(), local()).unwrap();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let mcp_bind = listener.local_addr().unwrap();
    drop(listener);
    let output = temp.path().join("codex");
    let install = || first_run::Command::AgentInstall {
        directory: directory.clone(),
        mcp_bind,
        output: output.clone(),
    };
    let old = std::fs::read(directory.join("agent.toml")).unwrap();
    install().execute().await.unwrap();
    let host = output.join("unrelated.toml");
    std::fs::write(&host, b"preserve-host-config").unwrap();
    assert!(install().execute().await.is_err());
    assert_eq!(old, std::fs::read(directory.join("agent.toml")).unwrap());
    assert_eq!(std::fs::read(host).unwrap(), b"preserve-host-config");

    let agent = CanonicalClientConfig::load(&directory.join("agent.toml")).unwrap();
    let exported: toml::Table =
        toml::from_str(&std::fs::read_to_string(output.join("agent.toml")).unwrap()).unwrap();
    assert_eq!(exported["credential"].as_str(), Some(&*agent.credential));
    let current = connect_store::Store::inspect_file_credential(
        &directory.join("state.sqlite3"),
        &agent.credential,
    )
    .unwrap()
    .actor;
    assert_eq!(
        exported["credential_id"].as_str(),
        Some(&*current.credential_id)
    );
    assert!(current.permits("send"));
    assert!(!current.permits("admin"));
    assert!(!current.permits("task_create"));

    // The setup stays complete, portable and able to start with the new listener.
    first_run::inspect(&directory).unwrap();
    let saved: CanonicalServerConfig =
        toml::from_str(&std::fs::read_to_string(directory.join("server.toml")).unwrap()).unwrap();
    assert!(saved.database.is_relative() && saved.certificate.is_relative());
    let server = start(&directory).await;
    tokio::net::TcpStream::connect(mcp_bind).await.unwrap();
    server.shutdown().await.unwrap();
}

async fn start(directory: &Path) -> RunningCanonicalServer {
    let config = CanonicalServerConfig::load(&directory.join("server.toml")).unwrap();
    Box::pin(RunningCanonicalServer::start(config))
        .await
        .unwrap()
}

#[cfg(unix)]
fn assert_owner_only(path: &Path) {
    use std::os::unix::fs::PermissionsExt;
    let metadata = std::fs::symlink_metadata(path).unwrap();
    assert_eq!(metadata.permissions().mode() & 0o077, 0, "{path:?}");
    if metadata.is_dir() {
        for entry in std::fs::read_dir(path).unwrap() {
            assert_owner_only(&entry.unwrap().path());
        }
    }
}

#[tokio::test]
async fn first_run_backup_restores_people_and_metadata_only_secret_references() {
    let tmp = tempfile::tempdir().unwrap();
    let source = tmp.path().join("source");
    let state = first_run::initialize(&source, local(), local()).unwrap();
    // The backup holds keys, so it never goes into a directory that exists,
    // which other users may be able to read.
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let shared = tmp.path().join("shared");
        std::fs::create_dir(&shared).unwrap();
        std::fs::set_permissions(&shared, std::fs::Permissions::from_mode(0o755)).unwrap();
        assert!(backup(&source, &shared).is_err());
        assert_eq!(std::fs::read_dir(&shared).unwrap().count(), 0);
    }
    let output = tmp.path().join("backup");
    backup(&source, &output).unwrap();
    let references = std::fs::read(source.join("secret-references.toml")).unwrap();
    std::fs::remove_dir_all(&source).unwrap();
    let restored = tmp.path().join("restored");
    canonical_recovery::restore(&output, &restored).unwrap();
    assert_eq!(first_run::inspect(&restored).unwrap(), state);
    assert_eq!(
        references,
        std::fs::read(restored.join("secret-references.toml")).unwrap()
    );
    #[cfg(unix)]
    for directory in [&output, &restored] {
        assert_owner_only(directory);
    }
    let server = start(&restored).await;
    for name in ["human", "agent"] {
        let config = CanonicalClientConfig::load(&restored.join(format!("{name}.toml"))).unwrap();
        assert_eq!(config.endpoint, state.bind);
        let client = CanonicalClient::open(config).await.unwrap();
        client.shutdown().await.unwrap();
        let path = restored.join(format!("{name}.application.toml"));
        let config = ApplicationClientConfig::load(&path).unwrap();
        let mut client = ApplicationClient::open(config).await.unwrap();
        let health = Operation::Health {}.try_into().unwrap();
        assert!(matches!(
            client.execute(health).await.unwrap(),
            Outcome::Health { .. }
        ));
    }
    server.shutdown().await.unwrap();

    // A backup that lost one of the setup's files is refused before it restores.
    let mut manifest = canonical_recovery::verified_manifest(&output).unwrap();
    manifest.files.remove("human.toml").unwrap();
    std::fs::write(
        output.join("manifest.json"),
        serde_json::to_vec(&manifest).unwrap(),
    )
    .unwrap();
    let refused = tmp.path().join("refused");
    assert!(canonical_recovery::restore(&output, &refused).is_err());
    assert!(!refused.exists());
}

fn backup(source: &Path, output: &Path) -> anyhow::Result<()> {
    canonical_recovery::backup(
        &source.join("server.toml"),
        &source.join("operator.toml"),
        output,
    )
}
fn revoke(directory: &Path, name: &str) {
    let store =
        connect_store::Store::open(&directory.join("state.sqlite3"), Default::default()).unwrap();
    connect_service::Service::mount_connector_store(&store).unwrap();
    let credential = |name: &str| {
        let path = directory.join(format!("{name}.toml"));
        CanonicalClientConfig::load(&path).unwrap().credential
    };
    let operator = store.authenticate(&credential("operator")).unwrap();
    let person = store.authenticate(&credential(name)).unwrap();
    store.revoke(&operator, &person.credential_id).unwrap();
}
async fn signs_in(directory: &Path, name: &str) -> bool {
    let config = CanonicalClientConfig::load(&directory.join(format!("{name}.toml"))).unwrap();
    match CanonicalClient::open(config).await {
        Ok(client) => {
            client.shutdown().await.unwrap();
            true
        }
        Err(_) => false,
    }
}
#[tokio::test]
async fn a_backup_revives_nobody_whose_credential_was_revoked() {
    let tmp = tempfile::tempdir().unwrap();
    let source = tmp.path().join("source");
    first_run::initialize(&source, local(), local()).unwrap();
    revoke(&source, "agent");
    let output = tmp.path().join("backup");
    let said = connect(&[
        "backup",
        "--server-config",
        text(&source.join("server.toml")),
        "--config",
        text(&source.join("operator.toml")),
        "--output",
        text(&output),
    ]);
    let said = String::from_utf8(said).unwrap();
    assert!(said.contains("agent.application.toml: this credential is revoked"));
    assert!(!said.contains("human"), "{said}");
    let restored = tmp.path().join("restored");
    canonical_recovery::restore(&output, &restored).unwrap();
    let server = start(&restored).await;
    assert!(!signs_in(&restored, "agent").await);
    assert!(signs_in(&restored, "human").await);
    server.shutdown().await.unwrap();
    // The copy starts as a copy: it does not take the original's calls.
    let store =
        connect_store::Store::open(&restored.join("state.sqlite3"), Default::default()).unwrap();
    assert!(!store.takes_incoming_calls());
    drop(store);
    revoke(&restored, "human");
    let server = start(&restored).await;
    assert!(!signs_in(&restored, "human").await);
    server.shutdown().await.unwrap();
}
#[test]
fn a_backup_stops_at_a_setup_file_that_is_missing_or_not_its_own() {
    let tmp = tempfile::tempdir().unwrap();
    let source = tmp.path().join("source");
    first_run::initialize(&source, local(), local()).unwrap();
    let output = tmp.path().join("backup");
    let refused = |reason: &str| {
        let error = format!("{:#}", backup(&source, &output).unwrap_err());
        assert!(error.contains(reason), "{error}");
        assert!(!output.exists());
    };
    let metadata = std::fs::read_to_string(source.join("setup.json")).unwrap();
    for other in [
        "../operator.toml",
        "/etc/passwd",
        "operator.toml",
        "human.toml",
    ] {
        std::fs::write(
            source.join("setup.json"),
            metadata.replace("\"agent.toml\"", &format!("\"{other}\"")),
        )
        .unwrap();
        refused("setup.json");
    }
    std::fs::write(source.join("setup.json"), "{").unwrap();
    refused("setup.json");
    std::fs::write(source.join("setup.json"), &metadata).unwrap();

    for name in [
        "agent.toml",
        "human.application.toml",
        "secret-references.toml",
        "setup.json",
    ] {
        let (path, aside) = (source.join(name), tmp.path().join("aside"));
        std::fs::rename(&path, &aside).unwrap();
        if name != "setup.json" {
            refused(name);
        }
        #[cfg(unix)]
        {
            std::os::unix::fs::symlink(&aside, &path).unwrap();
            refused(name);
            std::fs::remove_file(&path).unwrap();
        }
        std::fs::rename(&aside, &path).unwrap();
    }
    // A complete set of files, but one of them is another person's.
    for name in ["agent.application.toml", "operator.application.toml"] {
        let path = source.join(name);
        let own = std::fs::read(&path).unwrap();
        std::fs::copy(source.join("human.application.toml"), &path).unwrap();
        refused(name);
        std::fs::write(&path, own).unwrap();
    }
    backup(&source, &output).unwrap();
}
