//! Real SIGKILL after durable capture, before any public replacement activation.
use super::*;
use crate::canonical_native_connections::crash_recovery::{Child, Scratch};
use serde::{Deserialize, Serialize};
use std::{fs::File, os::unix::process::ExitStatusExt, process::Stdio};

const ROOT: &str = "CONNECT_G6_REPLACEMENT_CAPTURE_CRASH_ROOT";
const CHILD: &str = "canonical_native_connections::consultation::groups::replacement::activation::crash::captured_replacement_child";

#[derive(Serialize, Deserialize)]
struct Captured {
    config: CanonicalServerConfig,
    controller: connect_client::application::ApplicationClientConfig,
    command: TransitionCommand,
    candidate: String,
    record: String,
    effects: Value,
    epoch: String,
    installation: String,
}

#[ignore = "subprocess entry point; parent requires captured movement and SIGKILL"]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn captured_replacement_child() {
    assert!(std::env::var_os(ROOT).is_some());
    super::exercise().await;
    panic!("captured child must be killed before final activation");
}

/// The attempts connect-durable began, by provider and owner epoch (their
/// settlement may move after capture; their number and identity may not).
fn begun(effects: &[connect_service::ReplaceDurableEffect]) -> Value {
    serde_json::to_value(
        effects
            .iter()
            .map(|e| (e.provider.clone(), e.owner_epoch))
            .collect::<Vec<_>>(),
    )
    .unwrap()
}

pub(crate) async fn pause_after_capture(
    f: &Fixture,
    candidate: &str,
    command: &TransitionCommand,
    credential: &str,
) {
    let Some(root) = std::env::var_os(ROOT) else {
        return;
    };
    let root = std::path::PathBuf::from(root);
    assert!(f.config.database.starts_with(&root));
    let mut controller = canonical_http_config(f);
    controller.credential = credential.into();
    let actor = f.server.store.authenticate(credential).unwrap();
    let record = status(f, &actor.credential_id, &command.operation_id).await;
    assert_eq!(record.state, OperationState::Preparing);
    assert!(record.result.is_none());
    // E-e: was 7 confirmed Store effects at attempt 1. Each owner phase
    // through the commit was taken once, none uncertain, and
    // connect-durable holds exactly the one cut begin (finish not written).
    let view = inspect(f, &actor.credential_id, &command.operation_id).await;
    for phase in native_phases(false, "Committed") {
        assert_eq!(phase_count(&view, phase), 1, "{phase}: {view:?}");
    }
    assert!(!view
        .owner
        .as_ref()
        .unwrap()
        .phases
        .iter()
        .any(|p| phase_name(p).contains("Uncertain")));
    assert_eq!(
        view.durable_state.as_deref(),
        Some("committing"),
        "{view:?}"
    );
    assert_eq!(view.durable_effects.len(), 1, "{view:?}");
    super::unpublished(f, candidate, &record.record_id);
    let mut config = f.config.clone();
    config.bind = f.server.address;
    let marker = Captured {
        config,
        controller,
        command: command.clone(),
        candidate: candidate.into(),
        record: record.record_id,
        effects: begun(&view.durable_effects),
        epoch: f.server.store.runtime_epoch().into(),
        installation: f.server.store.installation_id().unwrap(),
    };
    let pending = root.join("captured.pending");
    std::fs::write(&pending, serde_json::to_vec(&marker).unwrap()).unwrap();
    std::fs::rename(pending, root.join("captured.json")).unwrap();
    // Retain the real runtime and peers. Only the parent kills this process;
    // destructors and graceful shutdown cannot satisfy this crash case.
    std::future::pending::<()>().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_sigkill_captured_replacement_recovers_stopped_without_ready_or_replay() {
    let workspace = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap();
    let scratch = workspace.join(".local/gate-6/recovery-process");
    std::fs::create_dir_all(&scratch).unwrap();
    let temp = Scratch(Some(tempfile::tempdir_in(scratch).unwrap()));
    let log = temp.path().join("child.log");
    let output = File::create(&log).unwrap();
    let mut child = Child(
        std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                CHILD,
                "--exact",
                "--ignored",
                "--nocapture",
                "--test-threads=1",
            ])
            .env(ROOT, temp.path())
            .env("TMPDIR", temp.path())
            .env("CONNECT_GATE6_KEEP_LISTENER_STATE", "1")
            .stdout(Stdio::from(output.try_clone().unwrap()))
            .stderr(Stdio::from(output))
            .spawn()
            .unwrap(),
    );
    let until = tokio::time::Instant::now() + Duration::from_secs(30);
    let marker = temp.path().join("captured.json");
    while !marker.exists() {
        assert!(
            child.0.try_wait().unwrap().is_none(),
            "child failed: {}",
            log.display()
        );
        assert!(
            tokio::time::Instant::now() < until,
            "capture timed out: {}",
            log.display()
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let captured: Captured = serde_json::from_slice(&std::fs::read(marker).unwrap()).unwrap();
    child.0.kill().unwrap();
    assert_eq!(child.0.wait().unwrap().signal(), Some(9));
    let db = rusqlite::Connection::open(&captured.config.database).unwrap();
    let before: (String, Option<String>, u64) = db.query_row(
        "SELECT o.state,o.result_json,(SELECT count(*) FROM native_replacement_lifetimes WHERE operation_record_id=o.record_id) FROM operations o WHERE o.record_id=?1",
        [&captured.record], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?)),
    ).unwrap();
    assert_eq!(before, ("preparing".into(), None, 0));
    // Remove only the isolated fixture fault after actual process death. No
    // production operation, capture, lifetime or authority row is edited.
    db.execute_batch("DROP TRIGGER fixture_projection_block")
        .unwrap();
    drop(db);
    let server = RunningCanonicalServer::start(captured.config.clone())
        .await
        .unwrap();
    assert_ne!(server.store.runtime_epoch(), captured.epoch);
    assert_eq!(
        server.store.installation_id().unwrap(),
        captured.installation
    );
    let mut config = captured.controller;
    config.endpoint = server.http_address.unwrap();
    let actor = server.store.authenticate(&config.credential).unwrap();
    let mut client = CanonicalHttpClient::open(config).await.unwrap();
    // Ruling B: the recovered replace is read through the one operation
    // dispatch (connect-durable), not from the Store.
    let read = || async {
        server
            .service
            .replace_operation_for_test(
                &actor.credential_id,
                OperationAction::Get {
                    operation_id: captured.command.operation_id.clone(),
                },
            )
            .await
            .unwrap()
            .expect("the replace is a runtime operation")
    };
    let record = read().await;
    assert_eq!(record.state, OperationState::Completed);
    // E-e: was "the recovered Store effects equal the captured ones": the
    // restart began no attempt beyond the captured cut (connect-durable).
    let recovered = server
        .service
        .replace_inspection_for_test(&actor.credential_id, &captured.command.operation_id)
        .await
        .unwrap()
        .expect("the replace has a durable record");
    assert_eq!(begun(&recovered.durable_effects), captured.effects);
    let result = record.result.as_ref().unwrap();
    assert_eq!(result["activation_state"], "stopped");
    assert!(result["readiness"].is_null());
    assert!(result["physical_readiness"].is_object());
    let db = rusqlite::Connection::open(&captured.config.database).unwrap();
    let retired: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM connections c JOIN native_connection_lifetimes l ON l.connection_id=c.id WHERE c.id=?1 AND l.operation_record_id=?2 AND l.generation=2 AND l.retired=1 AND c.generation>2 AND c.state='retired' AND c.observed_runtime_id IS NULL AND c.readiness_json IS NULL)",
        rusqlite::params![captured.candidate,captured.record], |r| r.get(0),
    ).unwrap();
    assert!(retired);
    for sql in [
        "SELECT count(*) FROM journal WHERE operation_record_id=?1 AND kind='connection_ready'",
        "SELECT count(*) FROM native_connection_lifetimes WHERE retired=0 AND ?1 IS NOT NULL",
    ] {
        assert_eq!(
            db.query_row(sql, [&captured.record], |r| r.get::<_, u64>(0))
                .unwrap(),
            0
        );
    }
    // Public recovery/replay must return the original result and cannot allocate
    // another physical peer or repeat any once-only replacement effect.
    let replay = client.transition(captured.command.clone()).await.unwrap();
    assert_eq!(serde_json::to_value(replay).unwrap()["result"], *result);
    assert_eq!(read().await, record);
    // E-e: the record no longer carries effects; the replay began none.
    let replayed = server
        .service
        .replace_inspection_for_test(&actor.credential_id, &captured.command.operation_id)
        .await
        .unwrap()
        .expect("the replace has a durable record");
    assert_eq!(begun(&replayed.durable_effects), captured.effects);
    let runtime = server.service.canonical_runtime_snapshot().unwrap();
    assert_eq!(runtime.physical_peers, 0);
    assert_eq!(runtime.connections, 0);
    assert_eq!(runtime.replacement_preparations, 0);
    drop(db);
    drop(client);
    server.shutdown().await.unwrap();
}
