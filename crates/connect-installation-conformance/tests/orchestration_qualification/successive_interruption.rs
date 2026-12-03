//! Kill the actual listener before the second switch, after the physical cut,
//! or after its durable applied observation and before role projection.
use super::*;
use connect_protocol::transitions::EffectState;
use std::{path::PathBuf, sync::OnceLock};

#[path = "successive_interruption/applied.rs"]
mod applied;
#[path = "successive_interruption/external_audio.rs"]
mod external_audio;
pub(super) use external_audio::ExternalAudio;
use external_audio::ExternalPeer;

const WORKER_DIR: &str = "CONNECT_COS05_CRASH_WORKER_DIRECTORY";
const WORKER_POINT: &str = "CONNECT_COS05_CRASH_POINT";
const BEFORE_CASE: &str =
    "successive_interruption::co_r025_server_death_before_second_handoff_effect";
const AFTER_CASE: &str =
    "successive_interruption::co_r025_server_death_after_second_handoff_cut_before_settlement";
const RECORDED_CASE: &str =
    "successive_interruption::co_r025_server_death_after_recorded_second_switch_before_completion";
const RECORDED: &str = "applied-recorded-pending-completion";
const PENDING: &str = "before-effect";
const PUBLISHED: &str = "physical-cut-before-ledger";

pub(super) fn child_directory() -> Option<PathBuf> {
    std::env::var_os(WORKER_DIR).map(PathBuf::from)
}

fn write_ready(dir: &Path, name: &str, data: &Value) {
    let mut temp = tempfile::NamedTempFile::new_in(dir).unwrap();
    serde_json::to_writer(temp.as_file_mut(), data).unwrap();
    temp.persist_noclobber(dir.join(name)).unwrap();
}

async fn read_when_ready(dir: &Path, name: &str) -> Value {
    let path = dir.join(name);
    tokio::time::timeout(Duration::from_secs(55), async {
        loop {
            match std::fs::read(&path) {
                Ok(bytes) => return serde_json::from_slice(&bytes).unwrap(),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    tokio::time::sleep(Duration::from_millis(8)).await;
                }
                Err(e) => panic!("read {name}: {e}"),
            }
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for child checkpoint {name}"))
}

static CUT: OnceLock<(String, &'static str, PathBuf)> = OnceLock::new();

/// A synchronous test subscriber pauses only the settlement task, outside the
/// physical turn, its control writer and role scope. Other workers still run.
pub(super) fn publication_observed(original: &str, observed_phase: &str) {
    let Some((target, phase, dir)) = CUT.get() else {
        return;
    };
    if target == original && *phase == observed_phase {
        static ENTERED: OnceLock<()> = OnceLock::new();
        ENTERED
            .get_or_init(|| write_ready(dir, "cut", &json!({"original":original,"phase":phase})));
        tokio::task::block_in_place(|| std::thread::sleep(Duration::from_secs(35)));
        panic!("supervisor did not interrupt the server at the published cut");
    }
}

async fn run_worker(dir: PathBuf, point: &str) {
    let f = Fixture::with_native_handoff_profile(true).await;
    let mut h = successive::prepare(&f).await;
    // Persist only in the supervisor's private temporary directory. The
    // supervisor must reopen the very same tenant, original and enrolled keys.
    let mut config = f.config.clone();
    assert!(config.ephemeral_bootstrap_directory.is_none());
    config.bind = f.server.address;
    let checkpoint = json!({
        "server":config,"first_client":h.first.config,"second_client":h.next.config,
        "first_reference":h.first_ref,"second_reference":h.second_ref,
        "first_original":h.first_original,"second_original":h.second_original,
        "prior_runtime":f.server.store.runtime_epoch(),"room":h.next.room,
        "from":h.next.from,"to":h.next.to,"consult":h.next.consult_record,"offer":h.next.offer,
        "input_revision":h.input.expected_topology_revision.get(),
        "runtime_connections":h.successor.runtime_connection_ids(),
        "precut_projection":(point == RECORDED).then(|| applied::projection(&config.database,&h.next.from,&h.next.to)),
    });
    write_ready(&dir, "checkpoint", &checkpoint);
    let audio = &mut h.fixture.programme;
    let routes = if point == PUBLISHED || point == RECORDED {
        let phase = if point == RECORDED {
            RECORDED
        } else {
            "physical-published-pending-ledger"
        };
        CUT.set((h.second_original.clone(), phase, dir.clone()))
            .unwrap();
        audio.set_outgoing_silent(false);
        let once = audio.during(read_when_ready(&dir, "cut")).await;
        assert_eq!(once, json!({"original":h.second_original,"phase":phase}));
        assert!(h.successor.published());
        &[(0, 1), (0, 2), (2, 0), (2, 1)][..]
    } else {
        assert_eq!(point, PENDING);
        assert!(!h.successor.published());
        &[(2, 1)][..]
    };
    let window = audio.range(Duration::from_millis(450)).await;
    let media = audio.receipt("immediately_before_server_death", &window);
    println!("interruption-before-kill {point} {media}");
    audio.require_routes("immediately before abrupt death", &window, routes);
    let record = handoff::original(&f, &h.credential, setup::SUCCESSOR.handoff);
    assert_eq!(record.record_id, h.second_original);
    let mut captured = None;
    if point == PUBLISHED || point == RECORDED {
        assert_eq!(record.effects.len(), 1);
        let effect = &record.effects[0];
        assert_eq!(effect.attempt, 1);
        assert_eq!(effect.submission_generation, 1);
        if point == RECORDED {
            assert_eq!(record.state, OperationState::Preparing);
            assert!(record.result.is_none());
            assert_eq!(effect.state, EffectState::Confirmed);
            let evidence = applied::custody(&config.database, &checkpoint, &effect.id);
            assert!(
                record
                    .causal_event_ids
                    .iter()
                    .any(|id| id == evidence["observation_id"].as_str().unwrap())
            );
            assert_eq!(
                applied::projection(&config.database, &h.next.from, &h.next.to),
                checkpoint["precut_projection"]
            );
            captured = Some(evidence);
        } else {
            assert_eq!(effect.state, EffectState::Submitting);
        }
    } else {
        assert_eq!(record.state, OperationState::Accepted);
        assert!(record.effects.is_empty());
    }
    let publications = planner::observe()
        .counts(&h.second_original)
        .physical_publications;
    assert_eq!(publications, u64::from(point != PENDING));
    write_ready(
        &dir,
        "kill-now",
        &json!({"original":record.record_id,"state":record.state,"revision":record.revision,"media":media,"effects":record.effects,"recorded_observation":captured,"physical_publications":publications}),
    );
    // Keep every local peer and the listener alive. The supervisor now drives
    // D and samples B on a disjoint sequence, independent of this fixture.
    std::future::pending::<()>().await;
}

async fn signed_snapshot(
    config: &CanonicalClientConfig,
    reference: Value,
) -> sdk::OperationSnapshot {
    let client = Client::connect(config.clone(), "tnt_default".parse().unwrap())
        .await
        .unwrap();
    let original = client
        .restore(reference, client.operation_kinds().session_handoff)
        .unwrap();
    let snapshot = original.status(options()).await.unwrap();
    client.close(options()).await.unwrap();
    snapshot
}

async fn supervise(point: &str) {
    let counts = planner::observe();
    let mut builder = tempfile::Builder::new();
    builder.prefix("cos05-crash-");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        builder.permissions(std::fs::Permissions::from_mode(0o700));
    }
    let dir = builder.tempdir().unwrap();
    let root = dir.path();
    let mut child = tokio::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            match point {
                PENDING => BEFORE_CASE,
                PUBLISHED => AFTER_CASE,
                RECORDED => RECORDED_CASE,
                _ => panic!("unknown interruption phase {point}"),
            },
            "--test-threads=1",
            "--nocapture",
        ])
        .env(WORKER_DIR, root)
        .env(WORKER_POINT, point)
        .env("TMPDIR", root)
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let setup = async {
        let (b, d) = tokio::join!(
            ExternalPeer::connect(root, "candidate"),
            ExternalPeer::connect(root, "successor")
        );
        let metadata = read_when_ready(root, "checkpoint").await;
        let ready = read_when_ready(root, "kill-now").await;
        (b, d, metadata, ready)
    };
    let (b, d, data, ready) = tokio::select! {
        done=child.wait()=>panic!("server fixture exited before {point}: {done:?}"),
        prepared=setup=>prepared,
    };
    assert_eq!(ready["original"], data["second_original"]);
    let live_decodes = b.before();
    assert!(
        live_decodes >= 10,
        "surviving B must independently decode D before the crash"
    );
    let live = d.probe(&b, 0, true).await;
    let config: CanonicalServerConfig = serde_json::from_value(data["server"].clone()).unwrap();
    let check_captured = || {
        if point == RECORDED {
            let receipt = applied::custody(
                &config.database,
                &data,
                ready["effects"][0]["id"].as_str().unwrap(),
            );
            assert_eq!(receipt, ready["recorded_observation"]);
            assert_eq!(
                applied::projection(
                    &config.database,
                    data["from"].as_str().unwrap(),
                    data["to"].as_str().unwrap()
                ),
                data["precut_projection"]
            );
        }
    };
    let check_unfinished = || {
        check_captured();
        if point == RECORDED {
            applied::assert_pending(
                &config.database,
                data["second_original"].as_str().unwrap(),
                ready["revision"].as_u64().unwrap(),
            );
        }
    };
    check_unfinished();
    child.start_kill().unwrap();
    let exited = child.wait().await.unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt;
        assert_eq!(exited.signal(), Some(9), "the listener must die by SIGKILL");
    }
    assert!(!exited.success());
    let down = d.probe(&b, 1, false).await;
    // A fresh reader also sees the committed pre-projection record after SIGKILL.
    check_unfinished();
    let restarted = RunningCanonicalServer::start(config.clone()).await.unwrap();
    assert_eq!(restarted.address, config.bind);
    assert_ne!(
        restarted.store.runtime_epoch(),
        data["prior_runtime"].as_str().unwrap()
    );
    assert!(
        restarted.store.native_session_owner(SID).is_err(),
        "a dead physical owner was reinstalled"
    );
    let first_client: CanonicalClientConfig =
        serde_json::from_value(data["first_client"].clone()).unwrap();
    let second_client: CanonicalClientConfig =
        serde_json::from_value(data["second_client"].clone()).unwrap();
    let first = signed_snapshot(&first_client, data["first_reference"].clone()).await;
    assert_eq!(first.state, sdk::OperationState::Completed);
    assert_eq!(
        first.record_id.unwrap().as_str(),
        data["first_original"].as_str().unwrap()
    );
    let expected = if point != PENDING {
        sdk::OperationState::Unknown
    } else {
        sdk::OperationState::Failed
    };
    let initial = signed_snapshot(&second_client, data["second_reference"].clone()).await;
    assert_eq!(
        initial.record_id.as_ref().unwrap().as_str(),
        data["second_original"].as_str().unwrap()
    );
    println!("interruption-first-recovery {point} {:?}", initial.state);
    assert_eq!(
        initial.state, expected,
        "the fresh listener must already have decided the old original"
    );
    if point == PENDING {
        assert_eq!(
            initial.problem.as_ref().and_then(|p| p["code"].as_str()),
            Some("runtime-interrupted")
        );
    }
    let text = |key: &str| data[key].as_str().unwrap().to_owned();
    let next = handoff::Handoff {
        scene: setup::SUCCESSOR,
        room: text("room"),
        config: second_client.clone(),
        from: text("from"),
        to: text("to"),
        consult_record: text("consult"),
        offer: text("offer"),
    };
    check_captured();
    let input = next.input().await;
    assert_eq!(
        input.expected_topology_revision.get(),
        data["input_revision"].as_u64().unwrap()
    );
    let replay = next.submit(input).await;
    assert_eq!(replay, data["second_reference"]);
    let mut revisions = Vec::new();
    for _ in 0..2 {
        let second = signed_snapshot(&second_client, data["second_reference"].clone()).await;
        assert_eq!(
            second.record_id.unwrap().as_str(),
            data["second_original"].as_str().unwrap()
        );
        assert_eq!(second.state, expected);
        revisions.push(second.revision);
    }
    assert_eq!(
        revisions,
        [initial.revision, initial.revision],
        "replay modified a settled original"
    );
    let read = |client: &CanonicalClientConfig, key: &str| {
        let actor = restarted.store.authenticate(&client.credential).unwrap();
        restarted
            .store
            .execute_operation_action(
                &actor.credential_id,
                OperationAction::Get {
                    operation_id: key.into(),
                },
            )
            .unwrap()
    };
    let prior = read(&first_client, setup::FIRST.handoff);
    assert_eq!(prior.effects.len(), 1);
    assert_eq!(prior.effects[0].state, EffectState::Confirmed);
    assert_eq!(prior.effects[0].attempt, 1);
    let second = read(&second_client, setup::SUCCESSOR.handoff);
    if point != PENDING {
        assert_eq!(second.effects.len(), 1);
        assert_eq!(
            second.effects[0].id,
            ready["effects"][0]["id"].as_str().unwrap()
        );
        assert_eq!(
            second.effects[0].state,
            if point == RECORDED {
                EffectState::Confirmed
            } else {
                EffectState::Unknown
            }
        );
        assert_eq!(second.effects[0].attempt, 1);
        assert_eq!(second.effects[0].submission_generation, 1);
        if point == RECORDED {
            assert!(second.result.is_none());
            assert!(second.causal_event_ids.iter().any(|id| {
                id == ready["recorded_observation"]["observation_id"]
                    .as_str()
                    .unwrap()
            }));
            check_captured();
        }
    } else {
        assert!(second.effects.is_empty());
    }
    let after = d.probe(&b, 2, false).await;
    let publications = counts.counts(&second.record_id).physical_publications;
    assert_eq!(
        publications, 0,
        "recovery or exact signed replay published a second switch"
    );
    println!(
        "successive-interruption-receipt {}",
        json!({
            "prekill_original_state":ready["state"],"prekill_revision":ready["revision"],"recorded_observation":ready["recorded_observation"],
            "precut_projection":data["precut_projection"],"prekill_publications":ready["physical_publications"],"postrestart_publications":publications,
            "interruption":point,"exit_signal":9,"same_listener_address":true,"fresh_runtime":true,
            "first_original":data["first_original"],"first_effect_attempt":prior.effects[0].attempt,
            "second_original":second.record_id,"recovered_state":second.state,"second_effects":second.effects,
            "initial_post_restart_state":initial.state,"same_id_resubmission_returned_original":true,"signed_status_revisions":revisions,"prekill_routes":ready["media"],
            "external_receiver_distinct_precrash_candidate_markers":live_decodes,
            "live_listener":live,"dead_listener":down,"restarted_listener_old_media":after,"prior_owner_reinstalled":false,
        })
    );
    restarted.shutdown().await.unwrap();
}

async fn run(point: &str) {
    if let Some(dir) = child_directory() {
        assert_eq!(std::env::var(WORKER_POINT).unwrap(), point);
        run_worker(dir, point).await;
    } else {
        supervise(point).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn co_r025_server_death_before_second_handoff_effect() {
    run(PENDING).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn co_r025_server_death_after_second_handoff_cut_before_settlement() {
    run(PUBLISHED).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn co_r025_server_death_after_recorded_second_switch_before_completion() {
    run(RECORDED).await;
}
