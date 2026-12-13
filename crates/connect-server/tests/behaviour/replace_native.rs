//! `connection.replace` of a native PCMU device, observed only through the
//! public client and server interfaces.
use super::replace_support::*;
use super::*;
use connect_client::canonical::CanonicalClient;
use tokio::time::Instant;

fn shared_runtime_snapshot(f: &Fixture) -> connect_service::CanonicalRuntimeSnapshot {
    f.server.service.canonical_runtime_snapshot().unwrap()
}

async fn finish(call: Call, extra: Vec<CanonicalClient>) {
    for client in extra {
        let _ = client.shutdown().await;
    }
    let _ = call.old.shutdown().await;
    let _ = call.retained.shutdown().await;
    call.f.server.shutdown().await.unwrap();
}

/// Old device and retained device speak while `work` runs.
async fn while_speaking<T>(call: &Call, work: impl std::future::Future<Output = T>) -> T {
    speak(
        &[
            (&call.old, call.old_handle, OLD_SSRC),
            (&call.retained, call.retained_handle, RETAINED_SSRC),
        ],
        work,
    )
    .await
}

/// Assert that the retained listener kept hearing the old device.
fn old_kept_playing(heard: &Heard, since: Instant) {
    let after: Vec<_> = heard
        .of(OLD_SSRC)
        .into_iter()
        .filter(|t| *t >= since)
        .collect();
    assert!(
        after.len() >= 20,
        "old device went quiet: {} packets",
        after.len()
    );
    let gap = after
        .windows(2)
        .map(|w| w[1] - w[0])
        .max()
        .unwrap_or_default();
    assert!(gap <= CLEAN_GAP, "old device gap {gap:?}");
    assert!(
        heard.of(NEW_SSRC).is_empty(),
        "unswitched candidate was heard"
    );
}

/// The common successful replace. Returns the completed record.
async fn replace_to_completion(
    call: &Call,
    operation: &str,
    device_index: usize,
) -> (
    Value,
    Prepared,
    connect_client::canonical::CanonicalHttpClient,
    connect_protocol::transitions::TransitionCommand,
) {
    let (device, endpoint) = replacement_device(&call.f, device_index);
    let (mut controller, _) = controller(&call.f, true).await;
    let revision = topology_revision(&call).await;
    let command = command(call, operation, &endpoint, revision);
    let (done, prepared) = while_speaking(call, async {
        let (_root, mut prepared) = prepare(&mut controller, device, &command).await;
        confirm(&mut prepared).await;
        let done = wait_state(
            &mut controller,
            &call.cid,
            Some("codec-target"),
            operation,
            &["completed", "failed", "cancelled", "unknown"],
            Duration::from_secs(15),
        )
        .await;
        (done, prepared)
    })
    .await;
    assert_eq!(done["state"], "completed", "{done}");
    (done, prepared, controller, command)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replace_native_success_switches_device_without_a_gap_beyond_the_bound() {
    let call = call().await;
    let (heard, listener) = listen(&call.retained);
    let (done, prepared, _controller, _) =
        replace_to_completion(&call, "replace-success", 301).await;
    assert_eq!(done["result"]["generation"], 2, "{done}");
    assert_eq!(
        done["result"]["connection_id"],
        prepared.connection.as_str()
    );
    assert_eq!(done["result"]["replaces"], "codec-target");
    assert_eq!(
        done["result"]["retired_connection_ids"],
        json!(["codec-target"])
    );
    assert_eq!(
        done["result"]["retained_connection_ids"],
        json!(["codec-source"])
    );
    // Every device keeps speaking; the retained listener must hear only the
    // successor, and the switch must stay within the existing cut bound.
    speak(
        &[
            (&call.old, call.old_handle, OLD_SSRC),
            (&call.retained, call.retained_handle, RETAINED_SSRC),
            (&prepared.device, prepared.handle, NEW_SSRC),
        ],
        tokio::time::sleep(Duration::from_millis(1500)),
    )
    .await;
    let new = heard.of(NEW_SSRC);
    eprintln!("replace behaviour: heard by ssrc {:?}", heard.counts());
    assert!(
        new.len() >= 40,
        "successor not heard: {} packets",
        new.len()
    );
    let cut = heard
        .transition(OLD_SSRC, NEW_SSRC)
        .expect("old then new at the retained listener");
    assert!(cut <= CUT_GAP, "cut gap {cut:?}");
    let first_new = new[0];
    let late_old = heard
        .of(OLD_SSRC)
        .into_iter()
        .filter(|t| *t > first_new + Duration::from_millis(100))
        .count();
    assert_eq!(late_old, 0, "old device still heard after the cut");
    assert!(
        heard.max_gap(NEW_SSRC) <= CLEAN_GAP,
        "successor gap {:?}",
        heard.max_gap(NEW_SSRC)
    );
    eprintln!(
        "replace behaviour: success cut_gap_ms={} new_packets={} max_new_gap_ms={}",
        cut.as_millis(),
        new.len(),
        heard.max_gap(NEW_SSRC).as_millis()
    );
    listener.abort();
    finish(call, vec![prepared.device]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replace_native_without_replace_permission_is_refused_and_changes_nothing() {
    let call = call().await;
    let (heard, listener) = listen(&call.retained);
    let (_, endpoint) = replacement_device(&call.f, 302);
    let (mut controller, _) = controller(&call.f, false).await;
    let revision = topology_revision(&call).await;
    let command = command(&call, "replace-forbidden", &endpoint, revision);
    let since = Instant::now();
    let refused = while_speaking(&call, async {
        let refused = controller.transition(command.clone()).await;
        tokio::time::sleep(Duration::from_millis(800)).await;
        refused
    })
    .await;
    match refused {
        Err(connect_client::ClientError::Application(problem)) => {
            assert!(
                matches!(
                    problem.code.as_str(),
                    "forbidden" | "unauthorized" | "scope"
                ),
                "{problem:?}"
            )
        }
        Ok(record) => {
            let value = serde_json::to_value(record).unwrap();
            assert!(
                matches!(value["state"].as_str(), Some("failed" | "rejected")),
                "replace without permission was accepted: {value}"
            );
        }
        Err(other) => panic!("unexpected refusal {other:?}"),
    }
    assert_eq!(shared_runtime_snapshot(&call.f).replacement_preparations, 0);
    assert_eq!(topology_revision(&call).await, revision);
    old_kept_playing(&heard, since);
    listener.abort();
    finish(call, vec![]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replace_native_revocation_mid_replace_fails_it_and_keeps_the_old_device() {
    let call = call().await;
    let (heard, listener) = listen(&call.retained);
    let (device, endpoint) = replacement_device(&call.f, 303);
    let device_token = device.credential.clone();
    let (mut controller, _) = controller(&call.f, true).await;
    let revision = topology_revision(&call).await;
    let command = command(&call, "replace-revoked", &endpoint, revision);
    let (state, prepared, since) = while_speaking(&call, async {
        let (_root, prepared) = prepare(&mut controller, device, &command).await;
        let admin = call.f.server.store.authenticate(&call.f.admin).unwrap();
        let credential = call
            .f
            .server
            .store
            .authenticate(&device_token)
            .unwrap()
            .credential_id;
        let store = call.f.server.store.clone();
        tokio::task::spawn_blocking(move || store.revoke(&admin, &credential))
            .await
            .unwrap()
            .unwrap();
        let since = Instant::now();
        let state = wait_state(
            &mut controller,
            &call.cid,
            Some("codec-target"),
            &command.operation_id,
            &["failed", "cancelled", "completed", "unknown"],
            Duration::from_secs(10),
        )
        .await;
        tokio::time::sleep(Duration::from_millis(800)).await;
        (state, prepared, since)
    })
    .await;
    // Not completed, with no result. The Store path records `unknown` (its
    // start effect was in flight); the old device's audio below shows the
    // switch did not happen either way.
    assert!(
        matches!(state["state"].as_str(), Some("failed" | "unknown")),
        "{state}"
    );
    assert!(state["result"].is_null(), "{state}");
    old_kept_playing(&heard, since);
    assert_eq!(topology_revision(&call).await, revision);
    listener.abort();
    finish(call, vec![prepared.device]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replace_native_target_lost_before_the_switch_keeps_the_old_device() {
    let call = call().await;
    let (heard, listener) = listen(&call.retained);
    let (device, endpoint) = replacement_device(&call.f, 304);
    let (mut controller, _) = controller(&call.f, true).await;
    let revision = topology_revision(&call).await;
    let command = command(&call, "replace-target-lost-early", &endpoint, revision);
    let (state, since) = while_speaking(&call, async {
        let (_root, prepared) = prepare(&mut controller, device, &command).await;
        prepared.device.shutdown().await.unwrap();
        let since = Instant::now();
        let state = wait_state(
            &mut controller,
            &call.cid,
            Some("codec-target"),
            &command.operation_id,
            &["failed", "cancelled", "completed", "unknown"],
            Duration::from_secs(10),
        )
        .await;
        tokio::time::sleep(Duration::from_millis(800)).await;
        (state, since)
    })
    .await;
    assert!(
        matches!(state["state"].as_str(), Some("failed" | "cancelled")),
        "{state}"
    );
    old_kept_playing(&heard, since);
    assert_eq!(topology_revision(&call).await, revision);
    listener.abort();
    finish(call, vec![]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replace_native_target_lost_after_the_switch_keeps_the_completed_outcome() {
    let call = call().await;
    let (heard, listener) = listen(&call.retained);
    let (done, prepared, mut controller, command) =
        replace_to_completion(&call, "replace-target-lost-late", 305).await;
    speak(
        &[(&prepared.device, prepared.handle, NEW_SSRC)],
        tokio::time::sleep(Duration::from_millis(500)),
    )
    .await;
    assert!(!heard.of(NEW_SSRC).is_empty(), "successor not heard");
    prepared.device.shutdown().await.unwrap();
    let lost = Instant::now();
    // The old device was retired at the cut; losing the successor does not
    // bring it back, and the replace keeps its recorded outcome.
    while_speaking(&call, tokio::time::sleep(Duration::from_millis(1000))).await;
    let late_old = heard.of(OLD_SSRC).into_iter().filter(|t| *t > lost).count();
    assert_eq!(
        late_old, 0,
        "retired device came back after the successor was lost"
    );
    let after = wait_state(
        &mut controller,
        &call.cid,
        Some("codec-target"),
        &command.operation_id,
        &["completed", "failed", "cancelled", "unknown"],
        Duration::from_secs(5),
    )
    .await;
    assert_eq!(after["state"], "completed");
    assert_eq!(after["record_id"], done["record_id"]);
    assert_eq!(after["result"], done["result"]);
    listener.abort();
    finish(call, vec![]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replace_native_lost_result_retry_with_same_operation_gets_same_outcome_without_second_switch(
) {
    let call = call().await;
    let (heard, listener) = listen(&call.retained);
    let (device, endpoint) = replacement_device(&call.f, 306);
    let (mut controller, _) = controller(&call.f, true).await;
    let revision = topology_revision(&call).await;
    let command = command(&call, "replace-retry", &endpoint, revision);
    let (done, prepared) = while_speaking(&call, async {
        let (root, mut prepared) = prepare(&mut controller, device, &command).await;
        // The first result was lost: resubmit the same original while it is
        // still preparing. Same record, no second preparation.
        let again = controller.transition(command.clone()).await.unwrap();
        assert_eq!(again.record_id, root.record_id);
        assert_eq!(shared_runtime_snapshot(&call.f).replacement_preparations, 1);
        confirm(&mut prepared).await;
        let done = wait_state(
            &mut controller,
            &call.cid,
            Some("codec-target"),
            &command.operation_id,
            &["completed", "failed", "cancelled", "unknown"],
            Duration::from_secs(15),
        )
        .await;
        (done, prepared)
    })
    .await;
    assert_eq!(done["state"], "completed", "{done}");
    let revision_after = topology_revision(&call).await;
    // The completed result is lost too: the retry returns the same outcome
    // and the successor keeps playing with no second switch.
    let replays = speak(
        &[
            (&call.retained, call.retained_handle, RETAINED_SSRC),
            (&prepared.device, prepared.handle, NEW_SSRC),
        ],
        async {
            tokio::time::sleep(Duration::from_millis(400)).await;
            heard.clear();
            let mut replays = Vec::new();
            for _ in 0..2 {
                replays.push(
                    serde_json::to_value(controller.transition(command.clone()).await.unwrap())
                        .unwrap(),
                );
            }
            tokio::time::sleep(Duration::from_millis(1000)).await;
            replays
        },
    )
    .await;
    for replay in replays {
        assert_eq!(replay["record_id"], done["record_id"], "{replay}");
        assert_eq!(replay["state"], "completed", "{replay}");
        assert_eq!(replay["result"], done["result"], "{replay}");
    }
    assert_eq!(topology_revision(&call).await, revision_after);
    assert_eq!(shared_runtime_snapshot(&call.f).replacement_preparations, 0);
    assert!(
        heard.of(NEW_SSRC).len() >= 40,
        "successor interrupted by the retry"
    );
    assert!(
        heard.max_gap(NEW_SSRC) <= CLEAN_GAP,
        "retry gap {:?}",
        heard.max_gap(NEW_SSRC)
    );
    assert!(heard.of(OLD_SSRC).is_empty());
    listener.abort();
    finish(call, vec![prepared.device]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replace_native_server_restart_ends_live_replace_and_the_client_rejoins() {
    let call = call().await;
    let (device, endpoint) = replacement_device(&call.f, 307);
    let (mut controller, key) = controller(&call.f, true).await;
    let revision = topology_revision(&call).await;
    let command = command(&call, "replace-restart", &endpoint, revision);
    let (root, prepared) = while_speaking(&call, prepare(&mut controller, device, &command)).await;
    // Abrupt stop: live preparation was only in the process.
    let Call {
        f,
        cid,
        retained,
        retained_config,
        old,
        ..
    } = call;
    let mut f = f;
    drop(controller);
    drop(prepared);
    drop(old);
    drop(retained);
    drop(f.server);
    let end = Instant::now() + Duration::from_secs(5);
    f.server = loop {
        match RunningCanonicalServer::start(f.config.clone()).await {
            Ok(server) => break server,
            Err(error)
                if error
                    .downcast_ref::<connect_protocol::Error>()
                    .is_some_and(|e| e.code == "installation-busy")
                    && Instant::now() < end =>
            {
                tokio::time::sleep(Duration::from_millis(20)).await
            }
            Err(error) => panic!("server could not restart: {error}"),
        }
    };
    f.client.endpoint = f.server.address;
    let mut controller = http_as(&f, &key.token).await;
    let ended = wait_state(
        &mut controller,
        &cid,
        Some("codec-target"),
        &command.operation_id,
        &["failed", "cancelled", "unknown", "completed"],
        Duration::from_secs(10),
    )
    .await;
    assert!(
        matches!(
            ended["state"].as_str(),
            Some("failed" | "unknown" | "cancelled")
        ),
        "live replace survived the restart: {ended}"
    );
    assert_eq!(
        ended["record_id"].as_str(),
        root.record_id.as_ref().map(|r| r.as_str())
    );
    // The same original stays ended on retry.
    let replay =
        serde_json::to_value(controller.transition(command.clone()).await.unwrap()).unwrap();
    assert_eq!(replay["record_id"], ended["record_id"]);
    assert_eq!(replay["state"], ended["state"]);
    // Restart recovery retires the live slots before anyone rejoins.
    let until = Instant::now() + Duration::from_secs(5);
    while shared_runtime_snapshot(&f).connections != 0 {
        assert!(Instant::now() < until, "restart left live slots");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    // Both devices rejoin the Session with fresh connections.
    let mut retained_config = retained_config;
    retained_config.endpoint = f.server.address;
    let mut old = CanonicalClient::open(f.client.clone()).await.unwrap();
    let mut retained = CanonicalClient::open(retained_config.clone())
        .await
        .unwrap();
    offer_audio(
        &mut old,
        &cid,
        "rejoin-target-offer",
        "rejoin-target",
        "rejoin-monitor",
    )
    .await;
    offer_audio(
        &mut retained,
        &cid,
        "rejoin-source-offer",
        "rejoin-source",
        "rejoin-voice",
    )
    .await;
    for (credential, operation) in [
        (f.client.credential.clone(), "rejoin-target-offer"),
        (retained_config.credential.clone(), "rejoin-source-offer"),
    ] {
        let mut http = http_as(&f, &credential).await;
        wait_state(
            &mut http,
            &cid,
            None,
            operation,
            &["completed"],
            Duration::from_secs(10),
        )
        .await;
    }
    let _ = old.shutdown().await;
    let _ = retained.shutdown().await;
    f.server.shutdown().await.unwrap();
}
