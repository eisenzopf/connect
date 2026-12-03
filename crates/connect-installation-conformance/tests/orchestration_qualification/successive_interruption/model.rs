//! The writer and recovery reader use independently compiled model registries.
//! Environment selects the test executable and expected outcome, never the server's policy.
use super::*;
use connect_orchestration::compiler::{
    supports_native_handoff_recovery, MODEL_HASH, MODEL_VERSION,
};
use rusqlite::{Connection, OpenFlags};
use sha2::{Digest, Sha256};

const WRITER: &str = "CONNECT_COS05_WRITER_EXECUTABLE";
const EXPECTATION: &str = "CONNECT_COS05_MODEL_RECOVERY";
pub(super) const UNSUPPORTED: &str = "unsupported-orchestration-model";

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Recovery {
    SameBuild,
    Supported,
    Unsupported,
}

impl Recovery {
    pub(super) fn configure(point: &str) -> (Self, PathBuf) {
        match (std::env::var_os(WRITER), std::env::var_os(EXPECTATION)) {
            (None, None) => (Self::SameBuild, std::env::current_exe().unwrap()),
            (Some(path), Some(expectation)) => {
                assert_eq!(point, RECORDED, "select the recorded-switch case exactly");
                let path = PathBuf::from(path);
                assert!(
                    path.is_absolute() && path.is_file(),
                    "missing qualification writer"
                );
                let expectation = match expectation.to_str() {
                    Some("supported") => Self::Supported,
                    Some("unsupported") => Self::Unsupported,
                    _ => panic!("expected supported or unsupported model recovery"),
                };
                (expectation, path)
            }
            _ => panic!(
                "cross-version qualification needs both a writer executable and expected outcome"
            ),
        }
    }

    pub(super) fn verify_reader(self, writer: &Value) -> Value {
        let version = u32::try_from(writer["version"].as_u64().unwrap()).unwrap();
        let digest = writer["sha256"].as_str().unwrap();
        if self == Self::SameBuild {
            assert_eq!(writer, &compiled());
        } else {
            assert_ne!(
                version, MODEL_VERSION,
                "writer and reader have the same model version"
            );
            assert_ne!(
                digest, MODEL_HASH,
                "writer and reader have the same model digest"
            );
        }
        assert_eq!(
            supports_native_handoff_recovery(version, digest),
            self != Self::Unsupported,
            "reader's compiled compatibility manifest disagrees with test direction"
        );
        json!({"writer":writer,"reader":compiled(),"expected":match self {Self::SameBuild=>"same-build",Self::Supported=>"supported",Self::Unsupported=>"unsupported"}})
    }

    pub(super) fn verify_snapshot(self, point: &str, snapshot: &sdk::OperationSnapshot) {
        if point == RECORDED {
            let reason = snapshot.problem.as_ref().and_then(|p| p["code"].as_str());
            assert_eq!(
                reason == Some(UNSUPPORTED),
                self == Self::Unsupported,
                "only an unsupported original should report the model recovery refusal: {reason:?}"
            );
        }
    }
}

pub(super) fn compiled() -> Value {
    json!({"version":MODEL_VERSION,"sha256":MODEL_HASH})
}

pub(super) fn original_pin(db: &Path, original: &str, incarnation: &str, model: &Value) -> Value {
    let reader = Connection::open_with_flags(db, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    let (id, data, digest): (String, String, String) = reader
        .query_row(
            "SELECT id,data_json,digest FROM operation_observations WHERE operation_record_id=?1
         AND source='native-session-owner-admission' AND source_event_id=?1",
            [original],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .expect("the original must have a durable Session-owner admission binding");
    assert_eq!(hex::encode(Sha256::digest(data.as_bytes())), digest);
    let fact: Value = serde_json::from_str(&data).unwrap();
    assert_eq!(fact["incarnation"], incarnation);
    assert_eq!(fact["model_version"], model["version"]);
    assert_eq!(fact["model_sha256"], model["sha256"]);
    assert_eq!(fact["store_schema_version"], connect_store::SCHEMA_VERSION);
    json!({"record_id":original,"admission_observation_id":id,"admission_digest":digest,"fact":fact})
}

/// A different signed command on the same recovered listener must still execute.
pub(super) async fn independent_signed_operation(
    first: &CanonicalClientConfig,
    other: &CanonicalClientConfig,
    original_room: &str,
) -> Value {
    assert_ne!(first.identity_id, other.identity_id);
    let client = Client::connect(first.clone(), "tnt_default".parse().unwrap())
        .await
        .unwrap();
    let op = client
        .create_conversation(
            vec![other.identity_id.parse().unwrap()],
            sdk::ConversationPolicy::Persistent,
            MutationOptions {
                operation_id: "independent-recovery-room".parse().unwrap(),
                request: options(),
                extensions: None,
            },
        )
        .await
        .unwrap();
    let completed = op.wait(options()).await.unwrap();
    assert_eq!(completed.snapshot.state, sdk::OperationState::Completed);
    assert_ne!(completed.value.id().as_str(), original_room);
    let result = json!({"command":"conversation.create","original":completed.snapshot.record_id.unwrap().as_str(),
        "room":completed.value.id().as_str(),"state":"completed"});
    client.close(options()).await.unwrap();
    result
}

pub(super) fn assert_no_second_switch(data: &Value) -> u64 {
    let counts = planner::observe().counts(data["second_original"].as_str().unwrap());
    assert_eq!(
        counts.physical_publications, 0,
        "recovery published a second switch"
    );
    assert_eq!(
        (counts.rust_scenes, counts.sqlite_scenes),
        (0, 0),
        "recovery replanned the original"
    );
    counts.physical_publications
}

pub(super) const REOPEN: &str = "compatible-reopen";
/// Reopen the same journal with the writer's model after the unsupported process exits.
pub(super) async fn reopen(
    writer: &Path,
    root: &Path,
    sender: &ExternalPeer,
    receiver: &ExternalPeer,
) -> Value {
    use std::process::Stdio;
    let mut cmd = tokio::process::Command::new(writer);
    cmd.args(["--exact", RECORDED_CASE, "--test-threads=1", "--nocapture"])
        .env(WORKER_POINT, REOPEN)
        .env(WORKER_DIR, root)
        .env("TMPDIR", root)
        .env_remove(WRITER)
        .env_remove(EXPECTATION)
        .kill_on_drop(true)
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit());
    let process = cmd.spawn().unwrap().wait_with_output();
    tokio::pin!(process);
    let started = tokio::select! {
        out=&mut process=>panic!("compatible reader exited before serving: {:?}",out.unwrap().status),
        seen=read_when_ready(root,"compatible-reader-started")=>seen,
    };
    let probes = sender.probe(receiver, 3, false).await;
    write_ready(root, "compatible-probe-complete", &probes);
    let output = tokio::time::timeout(Duration::from_secs(20), process)
        .await
        .expect("compatible reader did not exit")
        .unwrap();
    assert!(
        output.status.success(),
        "compatible reader exited {:?}: {}",
        output.status,
        String::from_utf8_lossy(&output.stdout)
    );
    let proof = read_when_ready(root, "compatible-recovered-original").await;
    assert_eq!(proof["second_original"], started["original"]);
    assert_eq!(proof["old_connection_probes"], probes);
    proof
}

pub(super) async fn reopen_worker(root: &Path) {
    planner::observe();
    let data = read_when_ready(root, "checkpoint").await;
    let ready = read_when_ready(root, "kill-now").await;
    assert_eq!(compiled(), data["writer_model"]);
    let config: CanonicalServerConfig = serde_json::from_value(data["server"].clone()).unwrap();
    recovery::check_unfinished(RECORDED, &config.database, &data, &ready);
    let (server, mut receipt) =
        recovery::open(RECORDED, Recovery::SameBuild, &config, &data, &ready).await;
    write_ready(
        root,
        "compatible-reader-started",
        &json!({"original":data["second_original"]}),
    );
    let probes = read_when_ready(root, "compatible-probe-complete").await;
    assert_eq!(probes["fresh_markers_decoded"], 0);
    receipt["model"] = compiled();
    receipt["physical_publications"] = json!(assert_no_second_switch(&data));
    receipt["old_connection_probes"] = probes;
    assert_eq!(receipt["second_original"], data["second_original"]);
    server.shutdown().await.unwrap();
    write_ready(root, "compatible-recovered-original", &receipt);
}
