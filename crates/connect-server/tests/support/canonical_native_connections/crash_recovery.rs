//! Real non-unwinding child death; retained rows cannot resurrect native media.
use super::*;
use serde::{Deserialize, Serialize};
use std::{fs::File, os::unix::process::ExitStatusExt, process::Stdio};

const CHILD: &str = "canonical_native_connections::crash_recovery::native_ready_child";
const ROOT_ENV: &str = "CONNECT_G6_CRASH_ROOT";
const ALGORITHM_ENV: &str = "CONNECT_G6_CRASH_ALGORITHM";
const PHASE_ENV: &str = "CONNECT_G6_CRASH_PHASE";
#[path = "crash_recovery/answered.rs"]
mod answered;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Phase {
    Ready,
    Answered,
    Retiring,
}
impl Phase {
    fn name(self) -> &'static str {
        match self {
            Self::Ready => "ready",
            Self::Answered => "answered",
            Self::Retiring => "retiring",
        }
    }
}

#[derive(Serialize, Deserialize)]
struct Ready {
    config: CanonicalServerConfig,
    client: CanonicalClientConfig,
    conversation: String,
    epoch: String,
    installation: String,
    phase: Phase,
    connections: Vec<String>,
    offer: Option<Value>,
}

// This is a subprocess entry point, never a skipped qualification case. Parent
// cases explicitly invoke it with --ignored and require a ready marker +SIGKILL.
#[ignore = "subprocess entry point; invoked by the crash recovery parent tests"]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn native_ready_child() {
    let root = std::path::PathBuf::from(std::env::var_os(ROOT_ENV).unwrap());
    let algorithm = std::env::var(ALGORITHM_ENV).unwrap();
    let phase = std::env::var(PHASE_ENV).unwrap();
    if phase == "answered" {
        answered::child(&root, &algorithm).await;
        return;
    }
    let phase = match phase.as_str() {
        "ready" => Phase::Ready,
        "retiring" => Phase::Retiring,
        _ => panic!("unknown native crash phase"),
    };
    // The Session owner keeps the grace its server started with, and writes
    // it into the call that the next server recovers.
    let f = Fixture::with_native_dtmf_scope(&algorithm, 12)
        .await
        .with_reconnect_grace(1)
        .await;
    assert!(f.config.database.starts_with(&root));
    let mut scene = codecs::setup_started_dtmf(f, true).await;
    {
        let (source, target) = scene.clients.split_at_mut(1);
        codecs::decoded_audio(&source[0], &mut target[0], scene.sh, 0, scene.th, 0, 100).await;
        codecs::decoded_audio(&target[0], &mut source[0], scene.th, 0, scene.sh, 0, 200).await;
    }
    let runtime = scene.f.server.service.canonical_runtime_snapshot().unwrap();
    assert_eq!(
        (
            runtime.connections,
            runtime.media_readers,
            runtime.live_sessions
        ),
        (2, 2, 1),
        "{runtime:?}"
    );
    told_running(&scene.f, &scene.cid).await;
    let retirement = if phase == Phase::Retiring {
        // Another writer holds the database, so the retirement of the two
        // closed connections cannot be saved before the process dies.
        let hold = cleanup::HeldDatabase::hold(scene.f.config.database.clone()).await;
        for client in &mut scene.clients {
            client.close();
        }
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            let runtime = scene.f.server.service.canonical_runtime_snapshot().unwrap();
            if runtime.connections == 0 && runtime.physical_peers == 0 {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "actual closed native transports did not retire: {runtime:?}"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        for connection in ["codec-source", "codec-target"] {
            assert_eq!(
                cleanup::saved_retirements(&scene.f.config.database, connection),
                0,
                "blocked metadata retirement falsely claimed settlement"
            );
        }
        Some(hold)
    } else {
        None
    };
    checkpoint(
        &scene.f,
        &root,
        &scene.cid,
        phase,
        vec!["codec-source".into(), "codec-target".into()],
        None,
    );
    // Keep the actual peers, installation lock and native engine alive. The
    // parent must kill this process; no destructor/shutdown can qualify death.
    std::future::pending::<()>().await;
    drop(retirement);
    drop(scene);
}

/// The conversation's own answer lists the running call: an active Session
/// and both connections in use.
async fn told_running(f: &Fixture, cid: &str) {
    let mut http = CanonicalHttpClient::open(canonical_http_config(f))
        .await
        .unwrap();
    let page = http
        .conversation_snapshot(cid, serde_json::from_value(json!({})).unwrap())
        .await
        .unwrap();
    assert!(!page.has_more);
    let state = |kind: &str, key: &str, id: &str| {
        page.items
            .iter()
            .find(|item| item["kind"] == kind && item["data"][key] == id)
            .unwrap_or_else(|| panic!("{kind} {id} is not listed: {:?}", page.items))["data"]
            ["state"]
            .clone()
    };
    assert_eq!(state("session", "id", "native-session"), "active");
    for connection in ["codec-source", "codec-target"] {
        assert_eq!(state("connection", "connection_id", connection), "ready");
    }
}

fn checkpoint(
    f: &Fixture,
    root: &Path,
    cid: &str,
    phase: Phase,
    connections: Vec<String>,
    offer: Option<Value>,
) {
    let mut config = f.config.clone();
    config.bind = f.server.address;
    let ready = Ready {
        config,
        client: f.client.clone(),
        conversation: cid.into(),
        phase,
        connections,
        offer,
        epoch: f.server.store.runtime_epoch().into(),
        installation: f.server.store.installation_id().unwrap(),
    };
    let pending = root.join("ready.pending");
    std::fs::write(&pending, serde_json::to_vec(&ready).unwrap()).unwrap();
    std::fs::rename(pending, root.join("ready.json")).unwrap();
}

pub(super) struct Child(pub(super) std::process::Child);
impl Drop for Child {
    fn drop(&mut self) {
        if self.0.try_wait().ok().flatten().is_none() {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
}
pub(super) struct Scratch(pub(super) Option<tempfile::TempDir>);
impl Scratch {
    pub(super) fn path(&self) -> &Path {
        self.0.as_ref().unwrap().path()
    }
}
impl Drop for Scratch {
    fn drop(&mut self) {
        if std::thread::panicking() {
            let path = self.0.take().unwrap().keep();
            eprintln!("Retained failed crash fixture: {}", path.display());
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_sigkill_native_ready_bridge_recovers_without_resurrection_eddsa() {
    native_crash("EdDSA", Phase::Ready).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_sigkill_native_ready_bridge_recovers_without_resurrection_es256() {
    native_crash("ES256", Phase::Ready).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_sigkill_native_answer_before_confirmation_never_becomes_ready_eddsa() {
    native_crash("EdDSA", Phase::Answered).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_sigkill_native_answer_before_confirmation_never_becomes_ready_es256() {
    native_crash("ES256", Phase::Answered).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_sigkill_native_during_metadata_retirement_cannot_resurrect_bridge_eddsa() {
    native_crash("EdDSA", Phase::Retiring).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_sigkill_native_during_metadata_retirement_cannot_resurrect_bridge_es256() {
    native_crash("ES256", Phase::Retiring).await;
}

async fn native_crash(algorithm: &str, phase: Phase) {
    let workspace = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap();
    let scratch = workspace.join(".local/gate-6/recovery-process");
    std::fs::create_dir_all(&scratch).unwrap();
    let temp = Scratch(Some(tempfile::tempdir_in(scratch).unwrap()));
    let log_path = temp.path().join("child.log");
    let output = File::create(&log_path).unwrap();
    let mut child = Child(
        std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                CHILD,
                "--exact",
                "--ignored",
                "--nocapture",
                "--test-threads=1",
            ])
            .env(ROOT_ENV, temp.path())
            .env(ALGORITHM_ENV, algorithm)
            .env(PHASE_ENV, phase.name())
            .env("TMPDIR", temp.path())
            .stdout(Stdio::from(output.try_clone().unwrap()))
            .stderr(Stdio::from(output))
            .spawn()
            .unwrap(),
    );
    let until = tokio::time::Instant::now() + Duration::from_secs(20);
    let ready = temp.path().join("ready.json");
    while !ready.exists() {
        assert!(
            child.0.try_wait().unwrap().is_none(),
            "crash child exited before ready; log: {}",
            log_path.display()
        );
        assert!(
            tokio::time::Instant::now() < until,
            "crash child did not attest decoded readiness; log: {}",
            log_path.display()
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let ready: Ready = serde_json::from_slice(&std::fs::read(ready).unwrap()).unwrap();
    assert_eq!(ready.phase, phase);
    child.0.kill().unwrap();
    let death = child.0.wait().unwrap();
    assert_eq!(death.signal(), Some(9), "test requires actual SIGKILL");
    let server = RunningCanonicalServer::start(ready.config.clone())
        .await
        .unwrap();
    assert_ne!(server.store.runtime_epoch(), ready.epoch);
    assert_eq!(server.store.installation_id().unwrap(), ready.installation);
    // A live connection is held by the Session owner, which died with the
    // child. The new server may not have brought any of it back.
    let runtime = server.service.canonical_runtime_snapshot().unwrap();
    assert_eq!(
        (runtime.connections, runtime.media_readers),
        (0, 0),
        "successor resurrected old physical readiness: {runtime:?}"
    );
    let mut client_config = ready.client.clone();
    client_config.endpoint = server.address;
    let mut client = CanonicalClient::open(client_config).await.unwrap();
    let until = tokio::time::Instant::now() + Duration::from_secs(5);
    let snapshot = loop {
        let snapshot = client
            .conversation_snapshot(
                &ready.conversation,
                serde_json::from_value(json!({})).unwrap(),
            )
            .await
            .unwrap();
        assert!(!snapshot.has_more);
        // A call whose bridge died ends when the reconnect grace is over.
        if phase == Phase::Answered
            || snapshot.items.iter().any(|item| {
                item["kind"] == "session"
                    && item["data"]["id"] == "native-session"
                    && item["data"]["state"] == "ended"
            })
        {
            break snapshot;
        }
        assert!(
            tokio::time::Instant::now() < until,
            "dead bridge remained active beyond configured reconnect grace"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    let usable: Vec<_> = snapshot
        .items
        .iter()
        .filter(|item| {
            item["kind"] == "connection"
                && matches!(
                    item["data"]["state"].as_str(),
                    Some("preparing" | "ready" | "active")
                )
        })
        .collect();
    assert!(
        usable.is_empty(),
        "successor lists an old connection as usable: {usable:?}"
    );
    let ended = snapshot
        .items
        .iter()
        .find(|item| item["kind"] == "session" && item["data"]["id"] == "native-session")
        .unwrap();
    let answer_recovery = if phase != Phase::Answered {
        assert_eq!(ended["data"]["state"], "ended");
        assert_eq!(ended["data"]["ended_reason"], "reconnect-grace-expired");
        Value::Null
    } else {
        assert_eq!(ended["data"]["state"], "accepted");
        assert!(ended["data"]["ended_reason"].is_null());
        answered::verify(&server, &mut client, &ready).await
    };
    let stale = client
        .send_native_dtmf(
            CommandScope {
                conversation_id: Some(ready.conversation.clone()),
                session_id: Some("native-session".into()),
                connection_id: Some(ready.connections.last().unwrap().clone()),
                operation_id: Some("after-crash-stale-native-signal".into()),
                ..Default::default()
            },
            "5",
            100,
            "info",
        )
        .await;
    assert!(
        matches!(stale, Err(ClientError::Application(_))),
        "a fresh control peer must not execute an old media Connection"
    );
    let mut input = connect_client::conversations::CreateRequest::persistent(vec![]);
    input.tenant_id = Some("tnt_default".into());
    let fresh = client
        .create_conversation("after-native-crash-room", input)
        .await
        .unwrap();
    assert_ne!(fresh.id, ready.conversation);
    let runtime = server.service.canonical_runtime_snapshot().unwrap();
    assert_eq!(
        runtime.connections, 0,
        "metadata recovery created a new physical peer: {runtime:?}"
    );
    if let Some(path) = std::env::var_os("CONNECT_G6_CRASH_CAPTURE") {
        let path = std::path::PathBuf::from(path);
        assert!(path.is_absolute() && path.starts_with(workspace.join(".local/gate-6")));
        std::fs::write(path.with_extension(format!("{algorithm}.json")),serde_json::to_vec_pretty(&json!({"algorithm":algorithm,"phase":phase,"killed_signal":death.signal(),"decoded_duplex_before_kill":phase!=Phase::Answered,"retirement_pending_at_kill":phase==Phase::Retiring,"native_transports_closed_before_kill":phase==Phase::Retiring,"new_runtime_epoch":true,"installation_preserved":true,"connections_after_restart":runtime.connections,"session_ended_after_grace":phase!=Phase::Answered,"public_session_after_crash":ended,"answer_recovery":answer_recovery,"stale_native_signal_refused_without_source_or_io":true,"fresh_conversation_without_physical_resurrection":true})).unwrap()).unwrap();
    }
    client.close();
    server.shutdown().await.unwrap();
}
