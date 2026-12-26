//! Installed Session replacement stops. A pre-send refusal never claims
//! a physical switch. Exercise a refused journal append separately from
//! real last-route loss while the lifecycle receipt writer is queued.
use super::*;
use std::time::Duration;
use tokio::time::timeout;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn allocation_only_stop_rolls_back_before_a_required_departure_writer() {
    stopped(false, Stop::RefusedAppend).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn candidate_cleanup_still_records_an_actual_participant_departure() {
    stopped(true, Stop::RefusedAppend).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn allocation_stop_settles_while_the_last_route_writer_is_queued() {
    stopped(false, Stop::PendingDeparture).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn started_candidate_stop_settles_while_the_last_route_writer_is_queued() {
    stopped(true, Stop::PendingDeparture).await;
}

#[derive(Clone, Copy)]
enum Stop {
    RefusedAppend,
    PendingDeparture,
}

async fn stopped(started: bool, stop: Stop) {
    let host = Host::start("EdDSA").await;
    let mut call = establish_call(&host).await;
    let (reader, _) = host.device(&host.owner.identity_id, "stop-reader", &[]);
    let (config, endpoint) =
        host.device(&host.owner.identity_id, "stop-new", &["stream.subscribe"]);
    let revision = topology_revision(&reader, &call.cid).await;
    let command = replace_command("stopped-movement", &call.cid, revision, &endpoint);
    let (mut controller, sdk_client) = match stop {
        Stop::RefusedAppend => (Controller::open(&host, REPLACE_OPS).await, None),
        Stop::PendingDeparture => {
            let (credential, _) =
                host.device(&host.owner.identity_id, "stop-controller", REPLACE_OPS);
            let controller = Controller::resume(&host, credential.credential.clone()).await;
            let signed = sdk::Client::connect(credential, TENANT.parse().unwrap())
                .await
                .unwrap();
            (controller, Some(signed))
        }
    };
    let mut target = Target::open(&config).await;
    let service = &host.server().service;
    let probe = service.watch_native_stop_for_test(&command.operation_id, &call.cid);
    let (root, operation) = if let Some(client) = &sdk_client {
        let signed = client
            .conversation_by_id(call.cid.parse().unwrap())
            .session_by_id(SESSION.parse().unwrap())
            .connection_by_id(OLD.parse().unwrap())
            .replace_device(
                MoveInput {
                    video: None,
                    retain: REMOTE.parse().unwrap(),
                    target: MoveTarget::Endpoint(endpoint.parse().unwrap()),
                    expected_topology_revision: sdk::TopologyRevision::try_from(revision).unwrap(),
                },
                mutation(&command.operation_id),
            )
            .await
            .unwrap();
        (None, Some(signed))
    } else {
        probe.arm_writer_refusal();
        (
            Some(controller.http.transition(command.clone()).await.unwrap()),
            None,
        )
    };
    let prepared = wait_preparing(&mut controller, &command).await;
    let record = prepared.record_id.as_ref().unwrap().as_str();
    if let Some(root) = root {
        assert_eq!(root.record_id, prepared.record_id);
    }
    if let Some(operation) = &operation {
        let observed = operation.status(request_options()).await.unwrap();
        assert_eq!(observed.record_id.unwrap().as_str(), record);
        assert_eq!(observed.state, sdk::OperationState::Preparing);
    }
    target
        .allocate_when_prepared(&mut controller, &command, &prepared)
        .await;
    if started {
        while_talking(&mut call.remote, &mut call.old, async {
            target.begin_media(&command, &prepared).await;
            target.decode_private_audio().await;
            target.confirm_ready().await.unwrap();
            timeout(Duration::from_secs(8), probe.before_send())
                .await
                .expect("no durable cut begin");
        })
        .await;
    }
    let pending = probe.pending(record, started).await;
    assert_eq!(probe.effects(), ["prepare"]);
    let position = journal_position(&mut call.old.client, &call.cid).await;
    let departure = if matches!(stop, Stop::PendingDeparture) {
        // The installed membership writer serializes appearances on the
        // directory receipt fence. A failed move settles only its own
        // receipt, so there must be no manufactured Conversation write.
        assert!(hears(&mut call.remote, &mut call.old).await);
        Some(
            timeout(
                Duration::from_secs(8),
                service.hold_retained_departure_for_test(record, &call.remote_participant),
            )
            .await
            .expect("could not pin the original joined appearances"),
        )
    } else {
        None
    };
    let held = service.replacement_sibling_for_test(record, OLD, REMOTE);
    assert_eq!(
        held.target().connection.participant_id,
        call.owner_participant
    );
    let snapshot = || connect_store::Store::inspect_snapshot(host.server().store.path()).unwrap();
    let before = snapshot();
    let observe_stop = async {
        if let Some(loss) = &departure {
            call.remote.client.close();
            timeout(Duration::from_secs(8), loss.pending())
                .await
                .expect("retained route loss never queued the real departure writer");
            assert!(held.current());
            assert_eq!(probe.pending(record, started).await, pending);
            assert_eq!(probe.effects(), ["prepare"]);
        }
        if started {
            // Return through the production Completion guard, after recording
            // DeviceSignal but before Core has been called.
            probe.refuse_send();
        } else {
            // No Start or takeover. A real target transport loss drives the
            // allocation watch and the owner's preparation refusal.
            target.client.close();
        }
    };
    if !started && departure.is_some() {
        // Loss of the retained route can itself stop preparation. Capture
        // the queued writer and close the target before either loss settles.
        service
            .while_native_refusal_held_for_test(record, observe_stop)
            .await;
    } else {
        observe_stop.await;
    }
    if let Some(loss) = departure {
        // No fault is armed. Prove the actual replacement finish committed
        // while that same physical loss and both appearances are pending.
        timeout(Duration::from_secs(8), probe.committed_without_fault())
            .await
            .expect("the replacement stop waited for an unrelated receipt");
        let _ = probe.settled(&pending).await;
        timeout(Duration::from_secs(8), loss.pending())
            .await
            .expect("a departure leaked past the held receipt");
        assert!(held.current());
        drop(held);
        drop(loss);
    } else {
        timeout(Duration::from_secs(8), probe.refused())
            .await
            .expect("finish did not roll back");
        assert_eq!(snapshot(), before);
        assert_eq!(probe.pending(record, started).await, pending);
        assert!(held.current());
        assert_eq!(
            connection_state(&reader, &call.cid, REMOTE).await,
            Some(("ready".into(), 1))
        );
        let parked = controller.status(&command).await.unwrap();
        assert_eq!(parked.record_id, prepared.record_id);
        assert_eq!(state_of(&parked), "committing");
        assert!(held.current());
        drop(held);
        tokio::task::block_in_place(|| probe.release_writer());

        // Replay the same signed command with the same controller. Only the
        // parked writer can retry, with its original handle and effect key.
        let resumed = controller.http.transition(command.clone()).await.unwrap();
        assert_eq!(resumed.record_id, prepared.record_id);
    }
    let done = wait_terminal(&mut controller, &command).await;
    assert_eq!(state_of(&done), "failed");
    assert_eq!(done.record_id, prepared.record_id);
    let settled = probe.settled(&pending).await;
    let effects = probe.effects();
    assert_eq!(effects.len(), 2);
    assert_eq!(effects, ["prepare", "discard"]);
    if let Some(operation) = &operation {
        let observed = operation.status(request_options()).await.unwrap();
        assert_eq!(observed.record_id.unwrap().as_str(), record);
        assert_eq!(observed.state, sdk::OperationState::Failed);
        assert_eq!(observed.revision, done.revision);
        journaled_presence(
            &mut call.old.client,
            &call.cid,
            &position,
            &call.remote_participant,
            &["left"],
            None,
        )
        .await;
    }
    let after = snapshot();
    let replay = controller.http.transition(command).await.unwrap();
    assert_eq!(replay.record_id, done.record_id);
    assert_eq!(replay.revision, done.revision);
    assert_eq!(state_of(&replay), "failed");
    assert_eq!(probe.settled(&pending).await, settled);
    assert_eq!(probe.effects(), effects);
    assert_eq!(snapshot(), after);
    if operation.is_none() {
        // The real retained route still carries media. Only its actual loss
        // can publish the last-route departure to the original sibling.
        assert!(hears(&mut call.remote, &mut call.old).await);
        journaled_presence(
            &mut call.old.client,
            &call.cid,
            &position,
            &call.remote_participant,
            &["left"],
            Some(&call.remote.client),
        )
        .await;
    }
    if let Some(client) = sdk_client {
        client.close(request_options()).await.unwrap();
    }

    assert_eq!(
        connection_state(&reader, &call.cid, OLD).await,
        Some(("ready".into(), 1))
    );
    let _ = target.client.shutdown().await;
    let _ = call.old.client.shutdown().await;
    let _ = call.remote.client.shutdown().await;
    host.finish().await;
}

// A physically witnessed public move survives loss of the exact target
// before Session publication, on either side of the custody transfer.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn public_target_revoked_after_cut_before_install_replays_one_stopped_move() {
    stopped_after_public_cut(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn public_target_revoked_after_install_before_projection_replays_one_stopped_move() {
    stopped_after_public_cut(true).await;
}

// A stopped cut can settle while the last-route receipt still owns the
// snapshot fence. Arm before reading so even a release during the signed
// round trip wakes us. A missing Connection or any other error must fail.
async fn stopped_connection_state(
    host: &Host,
    reader: &connect_client::canonical::CanonicalClientConfig,
    cid: &str,
    id: &str,
) -> (String, u64) {
    let client = sdk::Client::connect(reader.clone(), TENANT.parse().unwrap())
        .await
        .unwrap();
    let connection = client
        .conversation_by_id(cid.parse().unwrap())
        .session_by_id(SESSION.parse().unwrap())
        .connection_by_id(id.parse().unwrap());
    let mut options = request_options();
    let cutoff = tokio::time::Instant::now() + options.timeout;
    let result = tokio::time::timeout_at(cutoff, async {
        loop {
            let changed = host.server().service.journal_change_for_test();
            options.timeout = cutoff.saturating_duration_since(tokio::time::Instant::now());
            match connection.refresh(options.clone()).await {
                Err(error)
                    if error.kind == sdk::ErrorKind::Application
                        && error.certainty == sdk::Certainty::ReadOnly
                        && error.operation.is_none()
                        && error.observation.is_none()
                        && error.problem.as_ref().is_some_and(|problem| {
                            problem.code == 503
                                && problem.category == "authorization"
                                && problem.reason == "authority_unavailable"
                        }) =>
                {
                    changed.await;
                }
                result => break result,
            }
        }
    })
    .await;
    client.close(request_options()).await.unwrap();
    let state = result
        .expect("stopped move snapshot did not become available by the original deadline")
        .expect("signed Connection refresh after a stopped move");
    (state.state, state.generation)
}

async fn stopped_after_public_cut(installed: bool) {
    use serde_json::{json, Value};

    let mut host = Host::start("EdDSA").await;
    let mut call = establish_call(&host).await;
    let (reader, _) = host.device(&host.owner.identity_id, "cut-reader", &[]);
    let (config, endpoint) =
        host.device(&host.owner.identity_id, "cut-target", &["stream.subscribe"]);
    let revision = topology_revision(&reader, &call.cid).await;
    let command = replace_command("public-cut-loss", &call.cid, revision, &endpoint);
    let mut controller = Controller::open(&host, REPLACE_OPS).await;
    let mut target = Target::open(&config).await;
    let original = controller.http.transition(command.clone()).await.unwrap();
    let prepared = wait_preparing(&mut controller, &command).await;
    assert_eq!(prepared.record_id, original.record_id);
    let record = prepared.record_id.as_ref().unwrap().as_str();
    let service = &host.server().service;
    let pause = if installed {
        service.pause_canonical_replacement_ordinary_promotion_for_test(record)
    } else {
        service.pause_canonical_replacement_projection_for_test(record)
    }
    .unwrap();
    let (_, media) =
        while_talking_with_tail(&mut call.remote, &mut call.old, Duration::ZERO, async {
            target
                .allocate_when_prepared(&mut controller, &command, &prepared)
                .await;
            target.begin_media(&command, &prepared).await;
            target.decode_private_audio().await;
            let pending = controller.status(&command).await.unwrap();
            assert_eq!(state_of(&pending), "preparing");
            assert_eq!(pending.record_id, prepared.record_id);
            assert!(pending.result.is_none());
            target.confirm_ready().await.unwrap();
            timeout(Duration::from_secs(8), pause.entered())
                .await
                .expect("no observed public Core cut");
        })
        .await;
    assert!(media.heard > 0, "incumbent lost audio before the cut");

    let candidate = target.connection_id();
    let current = || pause.pending_public_target_current(record, &candidate, installed);
    assert_eq!(current(), Some(true));
    let pending = controller.status(&command).await.unwrap();
    assert_eq!(pending.record_id, prepared.record_id);
    assert_eq!(state_of(&pending), "committing");
    assert!(pending.result.is_none());
    // A separate controller retains access to the original. The physical
    // target must lose authority even while its projection is paused.
    timeout(Duration::from_secs(8), host.revoke(&config.credential))
        .await
        .expect("target withdrawal waited for projection");
    assert_eq!(current(), Some(false));
    pause.release();
    timeout(Duration::from_secs(8), pause.left())
        .await
        .expect("public cut did not resume");
    let done = wait_terminal(&mut controller, &command).await;
    assert_eq!(done.record_id, prepared.record_id);
    assert_eq!(state_of(&done), "completed");
    let result = done.result.as_ref().unwrap();
    assert_eq!(result["activation_state"], "stopped");
    assert_eq!(result.get("readiness"), Some(&Value::Null));
    assert_eq!(result["connection_id"], candidate);
    assert_eq!(result["replaces"], OLD);
    assert_eq!(result["generation"], 2);
    assert_eq!(result["retained_connection_ids"], json!([REMOTE]));
    assert_eq!(result["admitted_connection_ids"], json!([candidate]));
    assert_eq!(result["retired_connection_ids"], json!([OLD, candidate]));
    let proof = &result["native_activation"];
    assert_eq!(proof["operation_record_id"], record);
    assert_eq!(proof["target_connection_id"], candidate);
    assert_eq!(proof["audience"]["scope"], "public");
    let physical = &result["physical_readiness"];
    assert_eq!(physical["streams"], json!(["replacement-voice"]));
    assert_eq!(physical["stream_revision"], proof["stream_revision"]);
    assert_eq!(
        stopped_connection_state(&host, &reader, &call.cid, &candidate).await,
        ("retired".into(), 3)
    );
    assert_eq!(
        stopped_connection_state(&host, &reader, &call.cid, REMOTE).await,
        ("ready".into(), 1)
    );

    let token = controller.token.clone();
    drop(controller);
    let _ = target.client.shutdown().await;
    host.restart().await;
    let mut controller = Controller::resume(&host, token).await;
    let restored = controller.status(&command).await.unwrap();
    let replay = controller.http.transition(command).await.unwrap();
    for receipt in [restored, replay] {
        assert_eq!(state_of(&receipt), "completed");
        assert_eq!(receipt.record_id, done.record_id);
        assert_eq!(receipt.revision, done.revision);
        assert_eq!(receipt.result, done.result);
    }
    let _ = call.old.client.shutdown().await;
    let _ = call.remote.client.shutdown().await;
    host.finish().await;
}
