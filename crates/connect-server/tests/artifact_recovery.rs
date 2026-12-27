#![allow(clippy::unwrap_used)] // Integration assertions deliberately panic.
#![recursion_limit = "256"]

use base64::{engine::general_purpose::STANDARD, Engine as _};
use connect_client::{
    application::{ApplicationClient, ApplicationClientConfig},
    canonical::{CanonicalClient, CanonicalClientConfig},
    conversations::CreateRequest,
};
use connect_protocol::{messages::MessageAudience, Operation, Outcome};
use connect_server::{
    canonical::{CanonicalServerConfig, RunningCanonicalServer},
    cli::{canonical_init, canonical_recovery},
};
use connect_store::Store;
use sha2::{Digest, Sha256};
use std::path::Path;

fn config(directory: &Path) -> CanonicalServerConfig {
    CanonicalServerConfig::load(&directory.join("server.toml")).unwrap()
}
async fn start(directory: &Path) -> RunningCanonicalServer {
    Box::pin(RunningCanonicalServer::start(config(directory)))
        .await
        .unwrap()
}
/// The stopped installation's Store, with the journal that owns its credentials.
fn stopped_store(directory: &Path) -> Store {
    let server = config(directory);
    let store = Store::open(&server.database, server.limits).unwrap();
    connect_service::Service::mount_connector_store(&store).unwrap();
    store
}
async fn execute(client: &mut ApplicationClient, operation: Operation) -> Outcome {
    client.execute(operation.try_into().unwrap()).await.unwrap()
}

#[tokio::test]
async fn finalized_artifact_blob_is_private_verified_and_restored_with_database() {
    let temporary = tempfile::tempdir().unwrap();
    let installation = temporary.path().join("installation");
    let native = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    let http = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addresses = (native.local_addr().unwrap(), http.local_addr().unwrap());
    canonical_init::initialize_with_http(&installation, false, addresses.0, Some(addresses.1))
        .unwrap();
    drop((native, http));
    // The restored copy keeps the addresses, credentials and signing keys.
    let application =
        ApplicationClientConfig::load(&installation.join("operator.application.toml")).unwrap();

    let server = start(&installation).await;
    let operator = CanonicalClientConfig::load(&installation.join("operator.toml")).unwrap();
    let mut signed = CanonicalClient::open(operator).await.unwrap();
    let mut request = CreateRequest::persistent(vec![]);
    request.tenant_id = Some("tnt_default".into());
    let conversation = signed
        .create_conversation("blob-create", request)
        .await
        .unwrap()
        .id;
    signed.shutdown().await.unwrap();
    let mut files = ApplicationClient::open(application.clone()).await.unwrap();
    let bytes = b"artifact bytes live outside SQLite after finalization";
    let begin = Operation::ArtifactBegin {
        to: MessageAudience::all(),
        request_id: "blob-begin".into(),
        conversation_id: conversation.clone(),
        name: "proof.txt".into(),
        media_type: "text/plain".into(),
        size: bytes.len() as u64,
        sha256: hex::encode(Sha256::digest(bytes)),
        expires_at: None,
    };
    let Outcome::Artifact(artifact) = execute(&mut files, begin).await else {
        panic!("expected artifact");
    };
    let append = Operation::ArtifactAppend {
        request_id: "blob-append".into(),
        conversation_id: conversation.clone(),
        artifact_id: artifact.id.clone(),
        offset: 0,
        data: STANDARD.encode(bytes),
    };
    execute(&mut files, append).await;
    let finish = Operation::ArtifactFinish {
        request_id: "blob-finish".into(),
        conversation_id: conversation.clone(),
        artifact_id: artifact.id.clone(),
    };
    execute(&mut files, finish).await;
    server.shutdown().await.unwrap();

    let blob_name = format!("{}.blob", artifact.id);
    let database = installation.join("state.sqlite3");
    assert_eq!(
        std::fs::read(Store::blob_directory_for(&database).join(&blob_name)).unwrap(),
        bytes
    );
    // The journal keeps the file's metadata. No database file has its bytes.
    for entry in std::fs::read_dir(&installation).unwrap() {
        let path = entry.unwrap().path();
        let name = path.file_name().unwrap().to_string_lossy().into_owned();
        if path.is_file() && name.starts_with("state.sqlite3") {
            let saved = std::fs::read(&path).unwrap();
            for form in [bytes.to_vec(), STANDARD.encode(bytes).into_bytes()] {
                assert!(!saved.windows(form.len()).any(|w| w == form), "{name}");
            }
        }
    }

    let backup = temporary.path().join("backup");
    canonical_recovery::backup(
        &installation.join("server.toml"),
        &installation.join("operator.toml"),
        &backup,
    )
    .unwrap();
    let manifest = canonical_recovery::verified_manifest(&backup).unwrap();
    assert_eq!(manifest.format, "connect/canonical-backup/1");
    assert_eq!(manifest.blobs.len(), 1);

    let restored = temporary.path().join("restored");
    canonical_recovery::restore(&backup, &restored).unwrap();
    std::fs::remove_dir_all(&installation).unwrap();
    let server = start(&restored).await;
    let mut files = ApplicationClient::open(application.clone()).await.unwrap();
    let get = Operation::ArtifactGet {
        conversation_id: conversation.clone(),
        artifact_id: artifact.id.clone(),
        offset: 0,
        limit: 1024,
    };
    let chunk = execute(&mut files, get).await;
    assert!(
        matches!(chunk, Outcome::ArtifactChunk(value) if STANDARD.decode(&value.data).unwrap() == bytes)
    );
    server.shutdown().await.unwrap();

    let store = stopped_store(&restored);
    let blobs = store.blob_directory().to_path_buf();
    let orphan_id = uuid::Uuid::new_v4();
    let temporary_id = uuid::Uuid::new_v4();
    std::fs::write(blobs.join(format!("{orphan_id}.blob")), b"orphan").unwrap();
    std::fs::write(
        blobs.join(format!(".{orphan_id}.{temporary_id}.tmp")),
        b"partial",
    )
    .unwrap();
    assert_eq!(store.purge_orphan_artifact_blobs(1).unwrap(), 1);
    assert_eq!(store.purge_orphan_artifact_blobs(10).unwrap(), 1);
    assert!(blobs.join(&blob_name).is_file());
    // The same command that the application API runs, without a server whose
    // own cleanup could remove the file first.
    let operator = store.authenticate(&application.credential).unwrap();
    let delete = Operation::ArtifactDelete {
        request_id: "blob-delete".into(),
        conversation_id: conversation,
        artifact_id: artifact.id,
    };
    store.execute(&operator.credential_id, &delete).unwrap();
    assert_eq!(store.purge_orphan_artifact_blobs(10).unwrap(), 1);
    assert!(!blobs.join(&blob_name).exists());

    std::fs::write(backup.join("blobs").join(blob_name), b"tampered").unwrap();
    assert!(canonical_recovery::verified_manifest(&backup).is_err());
    let refused = temporary.path().join("refused");
    assert!(canonical_recovery::restore(&backup, &refused).is_err());
    assert!(!refused.exists());
}
