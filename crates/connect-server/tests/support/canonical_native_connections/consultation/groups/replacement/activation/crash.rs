//! Real SIGKILL after the switch and before its result is saved. The next
//! server cannot know the outcome, so it says so and moves nothing again.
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
    // The switch was issued, is heard, and its result cannot be saved.
    assert_eq!(record.state, OperationState::Committing);
    assert!(record.result.is_none());
    let steps = movement_steps(f, &command.operation_id);
    assert_eq!(steps.len(), 8);
    confirmed_setup(&steps[..7], 3);
    assert!(steps[7].change["Issue"].is_object(), "{:?}", steps[7].change);
    assert!(!steps[7].terminal);
    super::unpublished(f, candidate, &record.record_id);
    let mut config = f.config.clone();
    config.bind = f.server.address;
    let marker = Captured {
        config,
        controller,
        command: command.clone(),
        candidate: candidate.into(),
        record: record.record_id,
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
    // Remove only the isolated fixture fault after actual process death. No
    // production operation, capture, lifetime or authority row is edited.
    db.execute_batch("DROP TRIGGER fixture_projection_block")
        .unwrap();
    drop(db);
    let steps = || {
        let db = rusqlite::Connection::open(&captured.config.database).unwrap();
        saved_steps(&db, &captured.command.operation_id)
    };
    let before = steps();
    assert_eq!(before.len(), 8, "{before:?}");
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
    // Submission was possible and no result was saved: `unknown`, neither
    // completed nor failed (connect.yaml, ORCH-OPERATION/restart-unknown).
    assert_eq!(record.record_id, captured.record);
    assert_eq!(record.state, OperationState::Unknown, "{record:?}");
    assert!(record.result.is_none(), "{record:?}");
    let page = client
        .conversation_snapshot(
            &captured.command.conversation_id,
            serde_json::from_value(json!({})).unwrap(),
        )
        .await
        .unwrap();
    assert!(!page.has_more);
    // The two connections of the running call are over, and the prepared
    // device never became one of its connections.
    let mut listed: Vec<_> = page
        .items
        .iter()
        .filter(|item| item["kind"] == "connection")
        .map(|item| {
            let field = |name: &str| item["data"][name].as_str().unwrap().to_owned();
            (field("connection_id"), field("state"))
        })
        .collect();
    listed.sort();
    assert_eq!(
        listed,
        ["codec-source", "codec-target"].map(|id| (id.to_owned(), "retired".to_owned()))
    );
    let after = steps();
    assert_eq!(after[..8], before, "the restart changed a saved step");
    let ready_facts = || {
        let db = rusqlite::Connection::open_with_flags(
            &captured.config.database,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap();
        super::publications(&db, &captured.candidate, &captured.record)
    };
    assert!(ready_facts().is_empty(), "{:?}", ready_facts());
    // Public recovery/replay must return the original result and cannot allocate
    // another physical peer or repeat any once-only replacement effect.
    let replay = client.transition(captured.command.clone()).await.unwrap();
    let replay = serde_json::to_value(replay).unwrap();
    assert_eq!(replay["state"], "unknown", "{replay}");
    assert_eq!(replay["record_id"], record.record_id);
    assert_eq!(read().await, record);
    let runtime = server.service.canonical_runtime_snapshot().unwrap();
    assert_eq!(runtime.physical_peers, 0);
    assert_eq!(runtime.connections, 0);
    assert_eq!(runtime.replacement_preparations, 0);
    assert!(ready_facts().is_empty(), "{:?}", ready_facts());
    assert_eq!(steps(), after, "the repeated command saved a step");
    let issued = |step: &&(u64, Value)| step.1["change"]["Issue"].is_object();
    assert_eq!(after.iter().filter(issued).count(), 1, "{after:?}");
    drop(client);
    server.shutdown().await.unwrap();
}

/// Every saved step of one operation, in order.
fn saved_steps(db: &rusqlite::Connection, operation: &str) -> Vec<(u64, Value)> {
    db.prepare(
        "SELECT fact.seq,CAST(fact.body AS TEXT) FROM durable_journal_facts AS fact
         JOIN durable_journal_facts AS original ON original.seq=fact.original_seq
         WHERE original.mutation_id=?1 ORDER BY fact.seq",
    )
    .unwrap()
    .query_map([operation], |r| Ok((r.get(0)?, r.get::<_, String>(1)?)))
    .unwrap()
    .map(|row| {
        let (seq, body) = row.unwrap();
        (seq, serde_json::from_str(&body).unwrap())
    })
    .collect()
}
