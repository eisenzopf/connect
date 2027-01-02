//! Behaviour tests for `connection.replace` (B1): moving a call from one of
//! the owner's devices to another while the other party stays connected.
//!
//! These tests describe what a client can observe, not how the server stores
//! it: no SQL, no table names, no fault triggers. They are the safety net for
//! moving replace onto the in-memory Session runtime with simplified durable
//! writes, so they must pass on both the old and the new path.
//!
//! The core rule they guard: signalling and orchestration never block or
//! disturb established media. The retained call keeps flowing to the old
//! device for the whole preparation, and only moves at the cut.
#![allow(clippy::unwrap_used)]

#[path = "replace_harness.rs"]
mod replace_harness;
#[path = "replacement_allocation.rs"]
mod replacement_allocation;
use replace_harness::*;

use connect_client::sdk::{self, MoveInput, MoveTarget, MutationOptions};

const REPLACE_OPS: &[&str] = &["connection.replace", "operation.cancel"];

/// Keep wire payloads, identifiers and untrusted strings out of diagnostics.
fn move_problem(problem: Option<&serde_json::Value>) -> &str {
    match problem.and_then(|p| p.get("code")).and_then(|v| v.as_str()) {
        Some(
            code @ ("expired" | "refused" | "forbidden" | "conflict" | "invalid" | "unavailable"
            | "provider-failed" | "timeout" | "credential-revoked" | "uncertain"
            | "target-lost" | "not-published" | "interrupted"),
        ) => code,
        Some(_) => "unrecognized",
        None => "absent",
    }
}

#[test]
fn replacement_failure_diagnostics_accept_only_known_problem_codes() {
    assert_eq!(move_problem(None), "absent");
    assert_eq!(
        move_problem(Some(
            &serde_json::json!({"code":"not-published","body":"ignored"})
        )),
        "not-published"
    );
    assert_eq!(
        move_problem(Some(&serde_json::json!({"code":"untrusted-detail"}))),
        "unrecognized"
    );
}

fn mutation(id: &str) -> MutationOptions {
    MutationOptions {
        operation_id: id.parse().unwrap(),
        request: request_options(),
        extensions: None,
    }
}

/// Prepare and complete one move to `target`, with the retained party talking
/// to the old device throughout. Returns the terminal status and what the old
/// device heard while the move was being prepared.
async fn drive_move(
    controller: &mut Controller,
    target: &mut Target,
    command: &TransitionCommand,
) -> OperationUpdated {
    let root = controller.http.transition(command.clone()).await.unwrap();
    assert_eq!(root.operation_id.as_str(), command.operation_id);
    let prepared = wait_preparing(controller, command).await;
    assert_eq!(prepared.record_id, root.record_id, "one original record");
    assert!(prepared.result.is_none(), "preparation is not a move");
    target
        .allocate_when_prepared(controller, command, &prepared)
        .await;
    target.begin_media(command, &prepared).await;
    target.decode_private_audio().await;
    // Media flowing and decoding alone must not commit the move.
    assert_eq!(
        state_of(&controller.status(command).await.unwrap()),
        "preparing",
        "replace committed before the target submitted decoded readiness"
    );
    target.confirm_ready().await.unwrap();
    wait_terminal(controller, command).await
}

use connect_protocol::transitions::TransitionCommand;
use rvoip_uctp::v2::payloads::OperationUpdated;

// ---------------------------------------------------------------------------
// Success, media continuity and the moved call
// ---------------------------------------------------------------------------

/// The happy path through the public Rust SDK: the move completes with a
/// generation-2 connection on the new device, the remote party hears the new
/// device and not the old one, the old device is retired, and the retained
/// call never drops out while the move is prepared.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replace_moves_call_to_new_device_without_disturbing_retained_audio() {
    for algorithm in ["EdDSA", "ES256"] {
        let host = Host::start(algorithm).await;
        let mut call = establish_call(&host).await;
        assert!(
            hears(&mut call.remote, &mut call.old).await,
            "baseline remote→old"
        );
        assert!(
            hears(&mut call.old, &mut call.remote).await,
            "baseline old→remote"
        );
        let (reader, _) = host.device(&host.owner.identity_id, "replace-reader", &[]);
        let (target_config, endpoint) = host.device(
            &host.owner.identity_id,
            "replace-new",
            &["stream.subscribe"],
        );
        let (controller_config, _) = host.device(
            &host.owner.identity_id,
            "replace-sdk-controller",
            REPLACE_OPS,
        );
        let revision = topology_revision(&reader, &call.cid).await;
        let command = replace_command("replace-sdk-move", &call.cid, revision, &endpoint);
        let sdk_client = sdk::Client::connect(controller_config.clone(), TENANT.parse().unwrap())
            .await
            .unwrap();
        let mut status_reader = Controller::open(&host, REPLACE_OPS).await;
        let mut target = Target::open(&target_config).await;
        let ((operation, value), _, during) = audio::while_moving(
            &mut call.remote,
            &mut call.old,
            &mut target,
            async |target, span| {
                let operation = sdk_client
                    .conversation_by_id(call.cid.parse().unwrap())
                    .session_by_id(SESSION.parse().unwrap())
                    .connection_by_id(OLD.parse().unwrap())
                    .replace_device(
                        MoveInput {
                            video: None,
                            retain: REMOTE.parse().unwrap(),
                            target: MoveTarget::Endpoint(endpoint.parse().unwrap()),
                            expected_topology_revision: sdk::TopologyRevision::try_from(revision)
                                .unwrap(),
                        },
                        mutation(&command.operation_id),
                    )
                    .await
                    .unwrap();
                let prepared = wait_preparing(&mut status_reader, &command).await;
                target
                    .allocate_when_prepared(&mut status_reader, &command, &prepared)
                    .await;
                target.begin_media(&command, &prepared).await;
                span.decode_private_audio(target).await;
                assert_ne!(
                    operation.status(request_options()).await.unwrap().state,
                    sdk::OperationState::Completed,
                    "decoded media alone is not a committed move"
                );
                span.confirm_ready(target).await;
                let value = operation
                    .wait(request_options())
                    .await
                    .unwrap_or_else(|error| {
                        let seen = error.observation.as_ref();
                        panic!(
                            "SDK replacement after readiness algorithm={algorithm} kind={:?} certainty={:?} state={:?} revision={:?} problem={}",
                            error.kind,
                            error.certainty,
                            seen.map(|s| &s.state),
                            seen.map(|s| s.revision),
                            move_problem(seen.and_then(|s| s.problem.as_ref())),
                        )
                    })
                    .value;
                span.terminal();
                let original = status_reader.status(&command).await.unwrap();
                assert_eq!(original.record_id, prepared.record_id);
                ((operation, value), original)
            },
        )
        .await;
        // The authenticated public path follows the activation sequence
        // from the retiring device to the new one.
        assert!(
            during.heard >= 10,
            "retained call went quiet during replace: {}",
            during.heard
        );
        assert!(
            during.max_gap <= MAX_PRE_CUT_GAP,
            "retained audio dropped out for {:?} during replace (limit {:?})",
            during.max_gap,
            MAX_PRE_CUT_GAP
        );
        let new_connection = target.connection_id();
        assert_eq!(value.connection.id().as_str(), new_connection);
        assert_eq!(value.binding.generation, 2);
        assert_eq!(value.binding.endpoint_id.as_str(), endpoint);
        assert_eq!(value.topology.retained[0].id().as_str(), REMOTE);
        assert_eq!(value.topology.retired[0].as_str(), OLD);
        assert!(value.topology.topology_revision.get() > revision);
        assert_eq!(
            topology_revision(&reader, &call.cid).await,
            value.topology.topology_revision.get()
        );
        assert_eq!(
            connection_state(&reader, &call.cid, &new_connection).await,
            Some(("ready".into(), 2))
        );
        assert_ne!(
            connection_state(&reader, &call.cid, OLD).await.map(|s| s.0),
            Some("ready".into()),
            "old device must be retired after the cut"
        );
        // The moved call: remote ↔ new device both ways; old device hears nothing.
        let mut moved = target.party();
        drain(&mut call.old).await;
        assert!(
            hears(&mut call.remote, &mut moved).await,
            "remote must reach the new device"
        );
        assert!(
            hears(&mut moved, &mut call.remote).await,
            "new device must reach the remote"
        );
        assert!(
            !hears(&mut call.remote, &mut call.old).await,
            "retired old device must not keep receiving the call"
        );
        // A fresh SDK client restores the original operation and observes the
        // same committed result without another move.
        let fresh = sdk::Client::connect(controller_config.clone(), TENANT.parse().unwrap())
            .await
            .unwrap();
        let restored = fresh
            .restore(
                operation.reference_json(),
                fresh.operation_kinds().connection_replace,
            )
            .unwrap();
        let replay = restored.wait(request_options()).await.unwrap().value;
        assert_eq!(replay.connection.id(), value.connection.id());
        assert_eq!(replay.binding.generation, 2);
        assert_eq!(
            topology_revision(&reader, &call.cid).await,
            value.topology.topology_revision.get(),
            "observing the result must not move again"
        );
        fresh.close(request_options()).await.unwrap();
        sdk_client.close(request_options()).await.unwrap();
        let _ = moved.client.shutdown().await;
        let _ = call.old.client.shutdown().await;
        let _ = call.remote.client.shutdown().await;
        host.finish().await;
    }
}

/// Everybody in the call is asked about at the cut, not only the two people
/// whose audio moves. The third person keeps hearing the remote party and
/// never hears the moved device, which they never subscribed to.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_device_move_completes_with_a_third_person_in_the_call() {
    let host = Host::start("EdDSA").await;
    let (mut call, mut third, _) = three_person_call(&host).await;
    let (reader, _) = host.device(&host.owner.identity_id, "replace-reader", &[]);
    let (target_config, endpoint) = host.device(
        &host.owner.identity_id,
        "replace-new",
        &["stream.subscribe"],
    );
    let revision = topology_revision(&reader, &call.cid).await;
    let command = replace_command("replace-with-third", &call.cid, revision, &endpoint);
    let mut controller = Controller::open(&host, REPLACE_OPS).await;
    let mut target = Target::open(&target_config).await;
    let done = drive_move(&mut controller, &mut target, &command).await;
    assert_eq!(state_of(&done), "completed", "{:?}", done.problem);
    let mut moved = target.party();
    assert!(hears(&mut call.remote, &mut moved).await, "remote→moved");
    assert!(hears(&mut moved, &mut call.remote).await, "moved→remote");
    assert!(hears(&mut call.remote, &mut third).await, "remote→third");
    drain(&mut third).await;
    assert!(!hears(&mut moved, &mut third).await, "moved→third");
    // The move counted once for them. Their next command goes on from there.
    subscribe(
        &mut third.client,
        &call.cid,
        THIRD,
        "third-hears-moved",
        3,
        "replacement-voice",
    )
    .await;
    assert!(
        hears(&mut moved, &mut third).await,
        "moved→third, asked for"
    );
    assert!(hears(&mut call.remote, &mut third).await, "remote→third");
    let _ = moved.client.shutdown().await;
    let _ = third.client.shutdown().await;
    let _ = call.old.client.shutdown().await;
    let _ = call.remote.client.shutdown().await;
    host.finish().await;
}

/// The third person is revoked while the move is being prepared. They are
/// cut off, and nobody else is: the move still completes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn revoking_a_third_person_during_a_device_move_cuts_only_them() {
    let host = Host::start("EdDSA").await;
    let (mut call, mut third, third_token) = three_person_call(&host).await;
    let (reader, _) = host.device(&host.owner.identity_id, "replace-reader", &[]);
    let (target_config, endpoint) = host.device(
        &host.owner.identity_id,
        "replace-new",
        &["stream.subscribe"],
    );
    let revision = topology_revision(&reader, &call.cid).await;
    let command = replace_command("replace-revoke-third", &call.cid, revision, &endpoint);
    let mut controller = Controller::open(&host, REPLACE_OPS).await;
    let mut target = Target::open(&target_config).await;
    controller.http.transition(command.clone()).await.unwrap();
    let prepared = wait_preparing(&mut controller, &command).await;
    target
        .allocate_when_prepared(&mut controller, &command, &prepared)
        .await;
    target.begin_media(&command, &prepared).await;
    target.decode_private_audio().await;
    host.revoke(&third_token).await;
    target.confirm_ready().await.unwrap();
    let done = wait_terminal(&mut controller, &command).await;
    drain(&mut third).await;
    assert!(!hears(&mut call.remote, &mut third).await, "revoked third");
    assert_eq!(state_of(&done), "completed", "{:?}", done.problem);
    let mut moved = target.party();
    assert!(hears(&mut call.remote, &mut moved).await, "remote→moved");
    assert!(hears(&mut moved, &mut call.remote).await, "moved→remote");
    let _ = moved.client.shutdown().await;
    let _ = third.client.shutdown().await;
    let _ = call.old.client.shutdown().await;
    let _ = call.remote.client.shutdown().await;
    host.finish().await;
}

/// Media continuity measured strictly: across the whole preparation (target
/// allocation, media start, private decode, readiness) the retained audio at
/// the old device never has a gap above MAX_PRE_CUT_GAP.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replace_preparation_never_interrupts_established_media() {
    let host = Host::start("EdDSA").await;
    let mut call = establish_call(&host).await;
    let (reader, _) = host.device(&host.owner.identity_id, "replace-reader", &[]);
    let (target_config, endpoint) = host.device(
        &host.owner.identity_id,
        "replace-new",
        &["stream.subscribe"],
    );
    let revision = topology_revision(&reader, &call.cid).await;
    let command = replace_command("replace-continuity", &call.cid, revision, &endpoint);
    let mut controller = Controller::open(&host, REPLACE_OPS).await;
    let mut target = Target::open(&target_config).await;
    // Warm the route first so the measurement starts on established media.
    assert!(hears(&mut call.remote, &mut call.old).await);
    let (preparing, during) = while_talking(&mut call.remote, &mut call.old, async {
        controller.http.transition(command.clone()).await.unwrap();
        let prepared = wait_preparing(&mut controller, &command).await;
        target
            .allocate_when_prepared(&mut controller, &command, &prepared)
            .await;
        target.begin_media(&command, &prepared).await;
        target.decode_private_audio().await;
        state_of(&controller.status(&command).await.unwrap())
    })
    .await;
    assert_eq!(preparing, "preparing");
    assert!(
        during.heard >= 10,
        "retained call went quiet: heard {}",
        during.heard
    );
    assert!(
        during.max_gap <= MAX_PRE_CUT_GAP,
        "retained audio dropped out for {:?} while replace was prepared (limit {:?})",
        during.max_gap,
        MAX_PRE_CUT_GAP
    );
    // Old device still talks to the remote party before the cut.
    assert!(hears(&mut call.old, &mut call.remote).await);
    // Cancelling the unfinished move leaves the call exactly where it was.
    // Contract (integrator ruling): the cancel reply only says "cancel
    // requested"; the outcome is learned from the original's finish record.
    let reply = controller
        .http
        .request_value(
            "operation.cancel",
            serde_json::json!({"operation_id":command.operation_id}),
            connect_client::canonical::CommandScope {
                operation_id: Some("replace-continuity-cancel".into()),
                ..source_scope(&call.cid)
            },
        )
        .await
        .unwrap();
    reply.ack().unwrap();
    // Record what today's reply and an immediate status read tell the client
    // before the finish, so the switch can be compared against the ruling.
    for frame in &reply.frames {
        eprintln!(
            "CONTRACT-OBSERVATION cancel-reply kind={} payload={}",
            frame.kind(),
            frame.original()["payload"]
        );
    }
    let immediately = controller.status(&command).await.unwrap();
    eprintln!(
        "CONTRACT-OBSERVATION status-right-after-cancel-ack state={}",
        state_of(&immediately)
    );
    let done = wait_terminal(&mut controller, &command).await;
    eprintln!(
        "CONTRACT-OBSERVATION cancel-finish state={}",
        state_of(&done)
    );
    assert_ne!(
        state_of(&done),
        "completed",
        "a cancelled move must not complete"
    );
    assert!(done.result.is_none());
    assert_eq!(
        connection_state(&reader, &call.cid, OLD).await,
        Some(("ready".into(), 1))
    );
    assert_eq!(topology_revision(&reader, &call.cid).await, revision);
    drain(&mut call.old).await;
    assert!(
        hears(&mut call.remote, &mut call.old).await,
        "call stays on the old device"
    );
    assert!(hears(&mut call.old, &mut call.remote).await);
    let _ = target.client.shutdown().await;
    let _ = call.old.client.shutdown().await;
    let _ = call.remote.client.shutdown().await;
    host.finish().await;
}

// ---------------------------------------------------------------------------
// Permission refusal
// ---------------------------------------------------------------------------

/// Both controllers are permitted and the public streams negotiated. Neither
/// can reserve the original until the two accepted participants have flowed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replace_before_session_start_is_refused_on_http_and_signed_native_without_reservation() {
    use connect_client::{canonical::CanonicalClient, ClientError};
    let host = Host::start("EdDSA").await;
    let mut call = negotiate_call(&host).await;
    let (config, _) = host.device(&host.owner.identity_id, "start-controller", REPLACE_OPS);
    let (device, endpoint) = host.device(
        &host.owner.identity_id,
        "start-target",
        &["stream.subscribe"],
    );
    let mut signed = CanonicalClient::open(config).await.unwrap();
    let mut controller = Controller::open(&host, REPLACE_OPS).await;
    let before = signed_session(&mut call).await;
    assert!(matches!(before.state.as_str(), "accepted" | "ready"));
    let command = replace_command(
        "replace-before-start",
        &call.cid,
        before.topology_revision,
        &endpoint,
    );
    for refused in [
        controller.http.transition(command.clone()).await,
        signed.transition(command.clone()).await,
    ] {
        assert!(
            matches!(&refused, Err(ClientError::Application(problem)) if problem.code == "forbidden"),
            "negotiation alone permitted replacement or lost its refusal: {refused:?}"
        );
    }
    assert!(matches!(
        controller.status(&command).await,
        Err(ClientError::Application(problem)) if matches!(problem.code.as_str(), "not-found" | "forbidden")
    ));

    // The exact same command and ID must now reserve one original. The
    // target's first signed allocation needs no retry or extra status read.
    activate_call(&mut call).await;
    let root = signed.transition(command.clone()).await.unwrap();
    let prepared = wait_preparing(&mut controller, &command).await;
    assert_eq!(root.record_id, prepared.record_id);
    let mut target = Target::open(&device).await;
    target
        .allocate_when_prepared(&mut controller, &command, &prepared)
        .await;
    let _ = target.client.shutdown().await;
    let _ = signed.shutdown().await;
    let _ = call.old.client.shutdown().await;
    let _ = call.remote.client.shutdown().await;
    host.finish().await;
}

/// A controller without `connection.replace` is refused before anything is
/// recorded or reserved; the call is untouched.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replace_without_permission_is_refused_and_call_is_untouched() {
    let host = Host::start("EdDSA").await;
    let mut call = establish_call(&host).await;
    let (reader, _) = host.device(&host.owner.identity_id, "replace-reader", &[]);
    let (target_config, endpoint) = host.device(
        &host.owner.identity_id,
        "replace-new",
        &["stream.subscribe"],
    );
    let revision = topology_revision(&reader, &call.cid).await;
    let command = replace_command("replace-unpermitted", &call.cid, revision, &endpoint);
    let mut unpermitted = Controller::open(&host, &["operation.cancel"]).await;
    let refused = unpermitted.http.transition(command.clone()).await;
    let Err(connect_client::ClientError::Application(problem)) = refused else {
        panic!(
            "replace without permission must be refused, got {:?}",
            refused.map(|r| serde_json::to_value(r).unwrap())
        );
    };
    assert_eq!(problem.code, "forbidden", "{problem:?}");
    // Nothing was recorded under that operation ID: a permitted controller
    // that later uses the same ID starts a fresh operation, not a replay.
    let mut permitted = Controller::open(&host, REPLACE_OPS).await;
    assert!(
        permitted.status(&command).await.is_err(),
        "a refused command must not leave an operation behind"
    );
    // Contract: a refused request writes nothing, so the same operation ID is
    // evaluated from scratch when a permitted controller submits it.
    let fresh = permitted.http.transition(command.clone()).await.unwrap();
    assert_eq!(fresh.operation_id.as_str(), command.operation_id);
    assert!(
        matches!(state_of(&fresh).as_str(), "accepted" | "preparing"),
        "same ID after a refusal must start a fresh replace, got {}",
        state_of(&fresh)
    );
    permitted
        .http
        .request_value(
            "operation.cancel",
            serde_json::json!({"operation_id":command.operation_id}),
            connect_client::canonical::CommandScope {
                operation_id: Some("replace-unpermitted-cancel".into()),
                ..source_scope(&call.cid)
            },
        )
        .await
        .unwrap()
        .ack()
        .unwrap();
    assert_ne!(
        state_of(&wait_terminal(&mut permitted, &command).await),
        "completed"
    );
    // The target cannot allocate against an operation that does not exist.
    let mut target = Target::open(&target_config).await;
    let unknown = replace_command("replace-never-submitted", &call.cid, revision, &endpoint);
    let fake_root: OperationUpdated = serde_json::from_value(serde_json::json!({
        "operation_id": unknown.operation_id, "record_id": "record_never_created",
        "state": "preparing", "revision": 1
    }))
    .unwrap();
    assert!(target.allocate(&unknown, &fake_root).await.is_err());
    assert_eq!(topology_revision(&reader, &call.cid).await, revision);
    assert_eq!(
        connection_state(&reader, &call.cid, OLD).await,
        Some(("ready".into(), 1))
    );
    assert!(hears(&mut call.remote, &mut call.old).await);
    assert!(hears(&mut call.old, &mut call.remote).await);
    let _ = target.client.shutdown().await;
    let _ = call.old.client.shutdown().await;
    let _ = call.remote.client.shutdown().await;
    host.finish().await;
}

/// Hearing the call is the new device's own permission. Without
/// `stream.subscribe` its signed offer is refused, nothing it hears is
/// prepared, and the call stays where it was.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_device_without_listen_permission_cannot_take_over_the_call() {
    let host = Host::start("EdDSA").await;
    let mut call = establish_call(&host).await;
    let (reader, _) = host.device(&host.owner.identity_id, "replace-reader", &[]);
    let (target_config, endpoint) = host.device(&host.owner.identity_id, "replace-deaf", &[]);
    let revision = topology_revision(&reader, &call.cid).await;
    let command = replace_command("replace-deaf-target", &call.cid, revision, &endpoint);
    let mut controller = Controller::open(&host, REPLACE_OPS).await;
    let mut target = Target::open(&target_config).await;
    controller.http.transition(command.clone()).await.unwrap();
    let prepared = wait_preparing(&mut controller, &command).await;
    let refused = target.allocate(&command, &prepared).await;
    let Err(connect_client::ClientError::Application(problem)) = refused else {
        panic!("the offer must be refused, got {:?}", refused.map(|_| ()));
    };
    assert_eq!(problem.code, "forbidden", "{problem:?}");
    controller
        .http
        .request_value(
            "operation.cancel",
            serde_json::json!({"operation_id":command.operation_id}),
            connect_client::canonical::CommandScope {
                operation_id: Some("replace-deaf-cancel".into()),
                ..source_scope(&call.cid)
            },
        )
        .await
        .unwrap()
        .ack()
        .unwrap();
    assert_ne!(
        state_of(&wait_terminal(&mut controller, &command).await),
        "completed"
    );
    assert_eq!(
        connection_state(&reader, &call.cid, OLD).await,
        Some(("ready".into(), 1))
    );
    assert!(hears(&mut call.remote, &mut call.old).await);
    assert!(hears(&mut call.old, &mut call.remote).await);
    let _ = target.client.shutdown().await;
    let _ = call.old.client.shutdown().await;
    let _ = call.remote.client.shutdown().await;
    host.finish().await;
}

// ---------------------------------------------------------------------------
// Revocation mid-operation
// ---------------------------------------------------------------------------

/// Revoking the controller's credential while the move is being prepared
/// stops the move. It never completes on the strength of the revoked
/// authority, and the call stays on the old device without a dropout.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replace_controller_revoked_mid_operation_never_completes_and_call_continues() {
    let host = Host::start("EdDSA").await;
    let mut call = establish_call(&host).await;
    let (reader, _) = host.device(&host.owner.identity_id, "replace-reader", &[]);
    let (target_config, endpoint) = host.device(
        &host.owner.identity_id,
        "replace-new",
        &["stream.subscribe"],
    );
    let revision = topology_revision(&reader, &call.cid).await;
    let command = replace_command("replace-revoked-controller", &call.cid, revision, &endpoint);
    let mut controller = Controller::open(&host, REPLACE_OPS).await;
    let mut target = Target::open(&target_config).await;
    let mut observer = Controller::open(&host, REPLACE_OPS).await;
    let revoke = async {
        controller.http.transition(command.clone()).await.unwrap();
        let prepared = wait_preparing(&mut controller, &command).await;
        target
            .allocate_when_prepared(&mut controller, &command, &prepared)
            .await;
        host.revoke(&controller.token).await;
        // The target keeps trying to start media after the revocation; it may
        // be refused at any step, but it must never produce a completed move.
        let _ = target
            .client
            .begin_native_replacement_media(
                &command,
                &prepared,
                serde_json::from_value(serde_json::json!({"substrate":"quic","capabilities":pcmu_capabilities(),"streams_offered":[{"id":"replacement-voice","kind":"audio","direction":"sendrecv","codec_preferences":["g.711-mu"]}]})).unwrap(),
            )
            .await;
        let outcome = wait_terminal(&mut observer, &command).await;
        (outcome, tokio::time::Instant::now())
    };
    // Revocation can finish inside a single frame. Reserve ten full frame
    // periods plus the allowed gap even if signalling completes immediately.
    const MIN_FRAMES: u32 = 10;
    let tail = AUDIO_FRAME_PERIOD * MIN_FRAMES + MAX_PRE_CUT_GAP;
    let start = tokio::time::Instant::now();
    let ((outcome, settled), during) =
        while_talking_with_tail(&mut call.remote, &mut call.old, tail, revoke).await;
    assert!(
        settled.elapsed() >= tail,
        "retained listener stopped before the observation window closed"
    );
    replacement_allocation::assert_continuous(&during, start);
    eprintln!(
        "CONTRACT-OBSERVATION controller-revoked finish={}",
        state_of(&outcome)
    );
    assert_ne!(
        state_of(&outcome),
        "completed",
        "a move whose controller was revoked must not complete"
    );
    assert!(outcome.result.is_none());
    assert!(
        during.sent >= MIN_FRAMES as usize,
        "insufficient retained audio samples sent: {}",
        during.sent
    );
    assert!(
        during.heard >= MIN_FRAMES as usize,
        "retained call went quiet: {}",
        during.heard
    );
    assert!(
        during.max_gap <= MAX_PRE_CUT_GAP,
        "revocation disturbed established media: gap {:?}",
        during.max_gap
    );
    assert_eq!(topology_revision(&reader, &call.cid).await, revision);
    assert_eq!(
        connection_state(&reader, &call.cid, OLD).await,
        Some(("ready".into(), 1))
    );
    // The revoked controller cannot drive the operation any further.
    assert!(controller.http.transition(command.clone()).await.is_err());
    drain(&mut call.old).await;
    assert!(hears(&mut call.remote, &mut call.old).await);
    assert!(hears(&mut call.old, &mut call.remote).await);
    let _ = target.client.shutdown().await;
    let _ = call.old.client.shutdown().await;
    let _ = call.remote.client.shutdown().await;
    host.finish().await;
}

/// Revoking the new device's credential after it allocated, but before it
/// proved decoded readiness, stops the move; the call stays on the old device.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replace_target_revoked_before_readiness_never_completes_and_call_continues() {
    let host = Host::start("EdDSA").await;
    let mut call = establish_call(&host).await;
    let (reader, _) = host.device(&host.owner.identity_id, "replace-reader", &[]);
    let (target_config, endpoint) = host.device(
        &host.owner.identity_id,
        "replace-new",
        &["stream.subscribe"],
    );
    let revision = topology_revision(&reader, &call.cid).await;
    let command = replace_command("replace-revoked-target", &call.cid, revision, &endpoint);
    let mut controller = Controller::open(&host, REPLACE_OPS).await;
    let mut target = Target::open(&target_config).await;
    let start = tokio::time::Instant::now();
    let (outcome, during) = while_talking(&mut call.remote, &mut call.old, async {
        controller.http.transition(command.clone()).await.unwrap();
        let prepared = wait_preparing(&mut controller, &command).await;
        target
            .allocate_when_prepared(&mut controller, &command, &prepared)
            .await;
        target.begin_media(&command, &prepared).await;
        target.decode_private_audio().await;
        host.revoke(&target_config.credential).await;
        // Readiness from a revoked device must not be accepted.
        let confirmed = target.confirm_ready().await;
        let terminal = wait_terminal(&mut controller, &command).await;
        (confirmed, prepared, terminal)
    })
    .await;
    let (confirmed, prepared, terminal) = outcome;
    replacement_allocation::assert_continuous(&during, start);
    let status = controller.status(&command).await.unwrap();
    assert_eq!(status.record_id, terminal.record_id);
    replacement_allocation::assert_revoked(confirmed, &status);
    assert!(prepared.record_id.is_some());
    assert_eq!(terminal.record_id, prepared.record_id);
    assert_eq!(terminal.operation_id.as_str(), command.operation_id);
    assert_ne!(
        state_of(&terminal),
        "completed",
        "readiness from a revoked device must not complete the move"
    );
    assert!(terminal.result.is_none());
    assert_eq!(topology_revision(&reader, &call.cid).await, revision);
    assert_eq!(
        connection_state(&reader, &call.cid, OLD).await,
        Some(("ready".into(), 1))
    );
    drain(&mut call.old).await;
    assert!(hears(&mut call.remote, &mut call.old).await);
    assert!(hears(&mut call.old, &mut call.remote).await);
    let _ = target.client.shutdown().await;
    let _ = call.old.client.shutdown().await;
    let _ = call.remote.client.shutdown().await;
    host.finish().await;
}

/// Revoking the old device's own credential while the move is prepared ends
/// that move: a withdrawn source has nothing left to hand over, and the
/// target does not inherit its place in the call.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replace_source_revoked_before_readiness_never_completes_or_lends_its_place() {
    let host = Host::start("EdDSA").await;
    let mut call = establish_call(&host).await;
    let (reader, _) = host.device(&host.owner.identity_id, "replace-reader", &[]);
    let (target_config, endpoint) = host.device(
        &host.owner.identity_id,
        "replace-new",
        &["stream.subscribe"],
    );
    let revision = topology_revision(&reader, &call.cid).await;
    let command = replace_command("replace-revoked-source", &call.cid, revision, &endpoint);
    let mut controller = Controller::open(&host, REPLACE_OPS).await;
    let mut target = Target::open(&target_config).await;
    assert!(hears(&mut call.remote, &mut call.old).await);
    controller.http.transition(command.clone()).await.unwrap();
    let prepared = wait_preparing(&mut controller, &command).await;
    target
        .allocate_when_prepared(&mut controller, &command, &prepared)
        .await;
    target.begin_media(&command, &prepared).await;
    target.decode_private_audio().await;
    let candidate = target.connection_id();
    host.revoke(&host.owner.credential).await;
    // The target still holds a current credential of the same person, and
    // its decoded readiness is real. It cannot finish the withdrawn move.
    let _ = target.confirm_ready().await;
    let done = wait_terminal(&mut controller, &command).await;
    assert_eq!(done.record_id, prepared.record_id);
    assert_ne!(state_of(&done), "completed");
    assert!(done.result.is_none());
    for connection in [OLD, candidate.as_str()] {
        assert_ne!(
            connection_state(&reader, &call.cid, connection)
                .await
                .map(|s| s.0),
            Some("ready".into()),
            "{connection}"
        );
    }
    assert_eq!(
        connection_state(&reader, &call.cid, REMOTE).await,
        Some(("ready".into(), 1))
    );
    let _ = target.client.shutdown().await;
    let _ = call.old.client.shutdown().await;
    let _ = call.remote.client.shutdown().await;
    host.finish().await;
}

/// After the move the two devices hold independent grants. The old device's
/// credential neither carries nor ends the new device's call; only the new
/// device's own credential does.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replace_successor_keeps_its_own_grant_when_the_old_credential_is_revoked() {
    let host = Host::start("EdDSA").await;
    let mut call = establish_call(&host).await;
    let (reader, _) = host.device(&host.owner.identity_id, "replace-reader", &[]);
    let (target_config, endpoint) = host.device(
        &host.owner.identity_id,
        "replace-new",
        &["stream.subscribe"],
    );
    let revision = topology_revision(&reader, &call.cid).await;
    let command = replace_command("replace-then-revoke", &call.cid, revision, &endpoint);
    let mut controller = Controller::open(&host, REPLACE_OPS).await;
    let mut target = Target::open(&target_config).await;
    let (done, _) = while_talking(&mut call.remote, &mut call.old, async {
        controller.http.transition(command.clone()).await.unwrap();
        let prepared = wait_preparing(&mut controller, &command).await;
        target
            .allocate_when_prepared(&mut controller, &command, &prepared)
            .await;
        target.begin_media(&command, &prepared).await;
        target.decode_private_audio().await;
        target.confirm_ready().await.unwrap();
        wait_terminal(&mut controller, &command).await
    })
    .await;
    assert_eq!(state_of(&done), "completed");
    let new_connection = target.connection_id();
    let mut moved = target.party();
    host.revoke(&host.owner.credential).await;
    assert!(hears(&mut call.remote, &mut moved).await);
    assert!(hears(&mut moved, &mut call.remote).await);
    assert_eq!(
        connection_state(&reader, &call.cid, &new_connection).await,
        Some(("ready".into(), 2))
    );
    host.revoke(&target_config.credential).await;
    let until = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        let state = connection_state(&reader, &call.cid, &new_connection).await;
        if state.as_ref().is_some_and(|s| s.0 == "retired") {
            break;
        }
        assert!(tokio::time::Instant::now() < until, "{state:?}");
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    assert_eq!(
        connection_state(&reader, &call.cid, REMOTE).await,
        Some(("ready".into(), 1))
    );
    let _ = moved.client.shutdown().await;
    let _ = call.old.client.shutdown().await;
    let _ = call.remote.client.shutdown().await;
    host.finish().await;
}

// ---------------------------------------------------------------------------
// Lost result and retry with the same operation ID
// ---------------------------------------------------------------------------

/// The controller loses the reply and retries from a fresh connection with the
/// same operation ID: it gets the same original operation, not a second move.
/// After completion, the same retry returns the original result and moves
/// nothing. Reusing the ID for a different move is refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replace_retry_with_same_operation_id_returns_original_and_moves_once() {
    let host = Host::start("EdDSA").await;
    let mut call = establish_call(&host).await;
    let (reader, _) = host.device(&host.owner.identity_id, "replace-reader", &[]);
    let (target_config, endpoint) = host.device(
        &host.owner.identity_id,
        "replace-new",
        &["stream.subscribe"],
    );
    let (_, other_endpoint) = host.device(&host.owner.identity_id, "replace-other", &[]);
    let revision = topology_revision(&reader, &call.cid).await;
    let command = replace_command("replace-retried", &call.cid, revision, &endpoint);
    let mut first = Controller::open(&host, REPLACE_OPS).await;
    let token = first.token.clone();
    // First submission; its reply is treated as lost.
    let lost = first.http.transition(command.clone()).await.unwrap();
    drop(first);
    // Retry on a brand-new connection with the same credential and ID.
    let mut retry = Controller::resume(&host, token.clone()).await;
    let again = retry.http.transition(command.clone()).await.unwrap();
    assert_eq!(
        again.record_id, lost.record_id,
        "retry must find the original operation"
    );
    assert_ne!(state_of(&again), "completed");
    // Same ID, different move: refused, and the original is unchanged.
    let conflicting = replace_command("replace-retried", &call.cid, revision, &other_endpoint);
    assert!(
        retry.http.transition(conflicting).await.is_err(),
        "an operation ID must not be reused for a different move"
    );
    let mut target = Target::open(&target_config).await;
    let (done, during) = while_talking(&mut call.remote, &mut call.old, async {
        let prepared = wait_preparing(&mut retry, &command).await;
        assert_eq!(prepared.record_id, lost.record_id);
        target
            .allocate_when_prepared(&mut retry, &command, &prepared)
            .await;
        // A second allocation for the same move is not a second candidate.
        let mut duplicate = Target::open(&target_config).await;
        assert!(
            duplicate.allocate(&command, &prepared).await.is_err(),
            "the reserved candidate is consumed once"
        );
        let _ = duplicate.client.shutdown().await;
        target.begin_media(&command, &prepared).await;
        target.decode_private_audio().await;
        // Retrying while preparing still returns the original, uncommitted.
        let mid = retry.http.transition(command.clone()).await.unwrap();
        assert_eq!(mid.record_id, lost.record_id);
        assert!(mid.result.is_none());
        target.confirm_ready().await.unwrap();
        // The frozen readiness is idempotent: a replay does not move twice.
        let _ = target.confirm_ready().await;
        wait_terminal(&mut retry, &command).await
    })
    .await;
    assert_eq!(
        state_of(&done),
        "completed",
        "{:?}",
        serde_json::to_value(&done).unwrap()
    );
    assert!(
        during.max_gap <= MAX_PRE_CUT_GAP,
        "gap {:?}",
        during.max_gap
    );
    let committed = topology_revision(&reader, &call.cid).await;
    assert!(committed > revision);
    // Lost completion: the retry after the fact returns the same result.
    let replay = retry.http.transition(command.clone()).await.unwrap();
    assert_eq!(state_of(&replay), "completed");
    assert_eq!(replay.record_id, lost.record_id);
    assert_eq!(replay.result, done.result);
    assert_eq!(
        topology_revision(&reader, &call.cid).await,
        committed,
        "a replayed completed replace must not move again"
    );
    let result = done.result.clone().unwrap();
    assert_eq!(result["connection_id"], target.connection_id());
    assert_eq!(result["generation"], 2);
    let mut moved = target.party();
    assert!(hears(&mut call.remote, &mut moved).await);
    let _ = moved.client.shutdown().await;
    let _ = call.old.client.shutdown().await;
    let _ = call.remote.client.shutdown().await;
    host.finish().await;
}

/// The other person is removed from the conversation and let back in after a
/// device move. The Session owner reconciles the change, and the moved device
/// can still end its own connection.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_moved_device_can_hang_up_after_the_other_person_is_removed_and_readmitted() {
    use connect_protocol::membership::{MembershipAction, MembershipRequest};
    let host = Host::start("EdDSA").await;
    let mut call = establish_call(&host).await;
    let (reader, _) = host.device(&host.owner.identity_id, "replace-reader", &[]);
    let (target_config, endpoint) = host.device(
        &host.owner.identity_id,
        "replace-new",
        &["stream.subscribe", "connection.end"],
    );
    let revision = topology_revision(&reader, &call.cid).await;
    let command = replace_command("replace-then-readmit", &call.cid, revision, &endpoint);
    let mut controller = Controller::open(&host, REPLACE_OPS).await;
    let mut target = Target::open(&target_config).await;
    let (done, _) = while_talking(
        &mut call.remote,
        &mut call.old,
        drive_move(&mut controller, &mut target, &command),
    )
    .await;
    assert_eq!(state_of(&done), "completed");
    let mut moved = target.party();
    assert!(hears(&mut call.remote, &mut moved).await);
    assert_eq!(
        connection_state(&reader, &call.cid, &moved.connection).await,
        Some(("ready".into(), 2))
    );

    let store = host.server().store.clone();
    let service = host.server().service.clone();
    // A conversation member with the right to change its membership.
    let admin = store
        .issue(
            &host.owner.identity_id,
            connect_store::Scope::operator(),
            chrono::Utc::now().timestamp() + 600,
        )
        .unwrap()
        .id;
    let snapshot = || store.membership_snapshot(&admin, &call.cid).unwrap();
    let remote = || {
        let mut people = snapshot().participants.into_iter();
        people
            .find(|p| p.participant_id == call.remote_participant)
            .unwrap()
    };
    let before = remote();
    for (operation, change) in [
        (
            "remove-remote",
            MembershipAction::Remove {
                participant_id: before.participant_id.clone(),
                reason: None,
            },
        ),
        (
            "readmit-remote",
            MembershipAction::Add {
                identity_id: before.identity_id.clone(),
                kind: before.kind.clone(),
                role: before.role.clone(),
            },
        ),
    ] {
        service
            .execute_membership(
                admin.clone(),
                MembershipRequest {
                    operation_id: operation.into(),
                    conversation_id: call.cid.clone(),
                    expected_revision: snapshot().revision,
                    change,
                },
            )
            .await
            .unwrap();
    }
    assert_eq!(remote().membership_epoch, before.membership_epoch + 1);
    assert_eq!(
        connection_state(&reader, &call.cid, &moved.connection).await,
        Some(("ready".into(), 2)),
        "removing the other person must not end the moved connection"
    );

    let scope = connect_client::canonical::CommandScope {
        connection_id: Some(moved.connection.clone()),
        operation_id: Some("moved-hangs-up".into()),
        ..source_scope(&call.cid)
    };
    moved
        .client
        .send_value(
            "connection.end",
            serde_json::json!({"reason_code":1000,"reason":"finished"}),
            scope,
        )
        .await
        .unwrap();
    let reply = receive_control(&mut moved.client).await.unwrap();
    assert_ne!(reply.kind(), "error", "{:?}", reply.original());
    wait_command_completed(
        &host,
        &target_config.credential,
        &call.cid,
        "moved-hangs-up",
        "connection.end",
    )
    .await;
    assert_ne!(
        connection_state(&reader, &call.cid, &moved.connection)
            .await
            .map(|s| s.0),
        Some("ready".into())
    );
    drop((store, service));
    let _ = moved.client.shutdown().await;
    let _ = call.old.client.shutdown().await;
    let _ = call.remote.client.shutdown().await;
    host.finish().await;
}

// ---------------------------------------------------------------------------
// Server restart
// ---------------------------------------------------------------------------

/// A restart in the middle of preparation ends all live state. The
/// unfinished move is never reported as completed, retrying it with the same
/// ID does not complete it either, and both parties can rejoin and talk.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replace_interrupted_by_restart_does_not_complete_and_clients_rejoin() {
    let mut host = Host::start("EdDSA").await;
    let mut call = establish_call(&host).await;
    let (reader, _) = host.device(&host.owner.identity_id, "replace-reader", &[]);
    let (target_config, endpoint) = host.device(
        &host.owner.identity_id,
        "replace-new",
        &["stream.subscribe"],
    );
    let revision = topology_revision(&reader, &call.cid).await;
    let command = replace_command("replace-restarted", &call.cid, revision, &endpoint);
    let mut controller = Controller::open(&host, REPLACE_OPS).await;
    let mut target = Target::open(&target_config).await;
    let root = controller.http.transition(command.clone()).await.unwrap();
    let prepared = wait_preparing(&mut controller, &command).await;
    target
        .allocate_when_prepared(&mut controller, &command, &prepared)
        .await;
    target.begin_media(&command, &prepared).await;
    drop(target);
    let token = controller.token.clone();
    drop(controller);
    host.restart().await;
    // Live media ended with the process: the old clients hear nothing more.
    assert!(
        !hears(&mut call.remote, &mut call.old).await,
        "live state must end at restart"
    );
    // The original operation is still known by its ID and never completed.
    let mut controller = Controller::resume(&host, token).await;
    let after = wait_terminal(&mut controller, &command).await;
    eprintln!(
        "CONTRACT-OBSERVATION restart-mid-prepare state={}",
        state_of(&after)
    );
    assert_eq!(after.record_id, root.record_id);
    assert_ne!(
        state_of(&after),
        "completed",
        "an uncommitted move must not survive as completed"
    );
    assert!(after.result.is_none());
    // Contract: a retry with the same ID after a restart returns the same
    // record and never starts a fresh attempt; Unknown is never resubmitted.
    let retried = controller.http.transition(command.clone()).await.unwrap();
    eprintln!(
        "CONTRACT-OBSERVATION restart-retry state={} same_record={}",
        state_of(&retried),
        retried.record_id == root.record_id
    );
    assert_eq!(
        retried.record_id, root.record_id,
        "retry after restart must return the original record"
    );
    assert_eq!(
        state_of(&retried),
        state_of(&after),
        "retry after restart must not start a fresh attempt"
    );
    assert!(retried.result.is_none());
    let later = controller.status(&command).await.unwrap();
    assert_eq!(
        state_of(&later),
        state_of(&after),
        "the interrupted move was resubmitted"
    );
    // Clients rejoin: fresh connections in the same call, audio both ways.
    let _ = call.old.client.shutdown().await;
    let _ = call.remote.client.shutdown().await;
    let mut old = connect_client::canonical::CanonicalClient::open(host.owner.clone())
        .await
        .unwrap();
    let mut remote = connect_client::canonical::CanonicalClient::open(call.remote_config.clone())
        .await
        .unwrap();
    let old_handle = join_audio(
        &mut old,
        &call.cid,
        "rejoin-old-offer",
        "rejoin-old",
        "rejoin-old-voice",
    )
    .await;
    let remote_handle = join_audio(
        &mut remote,
        &call.cid,
        "rejoin-remote-offer",
        "rejoin-remote",
        "rejoin-remote-voice",
    )
    .await;
    wait_completed(&host, &host.owner.credential, &call.cid, "rejoin-old-offer").await;
    wait_completed(
        &host,
        &call.remote_config.credential,
        &call.cid,
        "rejoin-remote-offer",
    )
    .await;
    subscribe(
        &mut old,
        &call.cid,
        "rejoin-old",
        "rejoin-old-hears",
        1,
        "rejoin-remote-voice",
    )
    .await;
    subscribe(
        &mut remote,
        &call.cid,
        "rejoin-remote",
        "rejoin-remote-hears",
        1,
        "rejoin-old-voice",
    )
    .await;
    let mut old = Party::new(old, "rejoin-old", old_handle, 0x6f6c_6402);
    let mut remote = Party::new(remote, "rejoin-remote", remote_handle, 0x7265_6d02);
    assert!(hears(&mut remote, &mut old).await, "rejoined remote→old");
    assert!(hears(&mut old, &mut remote).await, "rejoined old→remote");
    let _ = old.client.shutdown().await;
    let _ = remote.client.shutdown().await;
    host.finish().await;
}

/// A live departure notice is only a hint. It can be withdrawn while it waits
/// to be written, because the same participant rejoining replaces it. A client
/// that rejoins after a restart must still learn that the old appearance ended.
///
/// The first participant to return keeps its appearance, so the order is fixed
/// here: the owner's audio flows both ways while the remote still hears nothing.
/// Only after the remote's departure is journaled does the remote return, which
/// replaces the hint. It then reads the departure from the journal.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_client_rejoining_after_a_restart_reads_its_old_departure_from_the_journal() {
    use connect_client::canonical::CanonicalClient;
    let mut host = Host::start("EdDSA").await;
    let mut call = establish_call(&host).await;
    let old_before = journal_position(&mut call.old.client, &call.cid).await;
    // The same person returns on a device that may also read the journal and
    // the Session's facts in it.
    let (returning, _) = host.device(
        &host.peer.identity_id,
        "back-remote",
        &["stream.subscribe", "conversation.subscribe", "session_get"],
    );
    // A journal position holds only for the credential that read it.
    let mut reader = CanonicalClient::open(returning.clone()).await.unwrap();
    let remote_before = journal_position(&mut reader, &call.cid).await;
    let _ = reader.shutdown().await;
    host.restart().await;
    let _ = call.old.client.shutdown().await;
    let _ = call.remote.client.shutdown().await;
    let cid = &call.cid;
    let gone = &call.remote_participant;
    let mut old = CanonicalClient::open(host.owner.clone()).await.unwrap();
    let mut remote = CanonicalClient::open(returning.clone()).await.unwrap();
    let old_handle = join_audio(
        &mut old,
        cid,
        "back-old-offer",
        "back-old",
        "back-old-voice",
    )
    .await;
    let remote_handle = join_audio(
        &mut remote,
        cid,
        "back-remote-offer",
        "back-remote",
        "back-remote-voice",
    )
    .await;
    wait_completed(&host, &host.owner.credential, cid, "back-old-offer").await;
    wait_completed(&host, &returning.credential, cid, "back-remote-offer").await;
    subscribe(
        &mut old,
        cid,
        "back-old",
        "back-old-hears",
        1,
        "back-remote-voice",
    )
    .await;
    let mut old = Party::new(old, "back-old", old_handle, 0x6f6c_6403);
    let mut remote = Party::new(remote, "back-remote", remote_handle, 0x7265_6d03);
    assert!(hears(&mut remote, &mut old).await, "returned remote→old");
    assert!(
        !hears(&mut old, &mut remote).await,
        "the remote has not subscribed yet"
    );
    journaled_presence(&mut old.client, cid, &old_before, gone, &["left"], None).await;
    subscribe(
        &mut remote.client,
        cid,
        "back-remote",
        "back-remote-hears",
        1,
        "back-old-voice",
    )
    .await;
    assert!(hears(&mut old, &mut remote).await, "returned old→remote");
    journaled_presence(
        &mut remote.client,
        cid,
        &remote_before,
        gone,
        &["left", "joined"],
        None,
    )
    .await;
    let _ = old.client.shutdown().await;
    let _ = remote.client.shutdown().await;
    host.finish().await;
}

/// Everybody else loses the connection while somebody's device joins on a slow
/// line. The call now waits for them, and nobody's rights changed, so the
/// device gets in and holds the call for the others.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_slow_device_joins_while_everybody_else_loses_the_connection() {
    use connect_client::canonical::CanonicalClient;
    let host = Host::start("EdDSA").await;
    let call = establish_call(&host).await;
    let (config, _) = host.device(&host.peer.identity_id, "slow", &["stream.subscribe"]);
    let cid = &call.cid;
    let mut slow = CanonicalClient::open(config.clone()).await.unwrap();
    let held = hold_audio(&mut slow, cid, "slow-offer", "slow", "slow-voice").await;
    let _ = call.old.client.shutdown().await;
    let _ = call.remote.client.shutdown().await;
    // The server notices it and publishes the members with a deadline.
    tokio::time::sleep(std::time::Duration::from_millis(1500)).await;
    let slow_handle = held.confirm(&mut slow).await;
    wait_completed(&host, &config.credential, cid, "slow-offer").await;
    let mut back = CanonicalClient::open(host.owner.clone()).await.unwrap();
    let handle = join_audio(&mut back, cid, "back-offer", "back", "back-voice").await;
    wait_completed(&host, &host.owner.credential, cid, "back-offer").await;
    subscribe(&mut back, cid, "back", "back-hears", 1, "slow-voice").await;
    let mut back = Party::new(back, "back", handle, 0x6261_6303);
    let mut slow = Party::new(slow, "slow", slow_handle, 0x736c_6f03);
    assert!(hears(&mut slow, &mut back).await, "slow→back");
    let _ = back.client.shutdown().await;
    let _ = slow.client.shutdown().await;
    host.finish().await;
}

/// After a restart everybody comes back at once. One of them answers the
/// server's parameter request late. In the meantime two others are back and
/// talk, which ends the wait for the call. Nobody's rights changed, so all
/// three get in.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_slow_client_rejoins_after_a_restart_while_the_others_are_already_back() {
    use connect_client::canonical::CanonicalClient;
    let mut host = Host::start("EdDSA").await;
    let identity = host.server().store.create_identity(THIRD).unwrap().id;
    let mut call = negotiate_call_with(&host, &[&identity]).await;
    let cid = call.cid.clone();
    let listens = &["stream.subscribe"];
    let (friend, _) = host.device(&identity, THIRD, listens);
    let mut client = CanonicalClient::open(friend.clone()).await.unwrap();
    let handle = join_audio(&mut client, &cid, "third-offer", THIRD, "third-voice").await;
    wait_completed(&host, &friend.credential, &cid, "third-offer").await;
    // Everybody has to hear and be heard, or the call never starts.
    let hears_remote = "third-hears-remote";
    subscribe(&mut client, &cid, THIRD, hears_remote, 1, "remote-voice").await;
    let hears_third = "old-hears-third";
    let old = &mut call.old.client;
    subscribe(old, &cid, OLD, hears_third, 2, "third-voice").await;
    let mut third = Party::new(client, THIRD, handle, 0x7468_6902);
    activate_call_with(&mut call, Some(&mut third)).await;
    let (returning, _) = host.device(&host.peer.identity_id, "slow", listens);
    host.restart().await;
    for client in [call.old.client, call.remote.client, third.client] {
        let _ = client.shutdown().await;
    }
    let mut quick = CanonicalClient::open(host.owner.clone()).await.unwrap();
    let mut other = CanonicalClient::open(friend.clone()).await.unwrap();
    let mut slow = CanonicalClient::open(returning.clone()).await.unwrap();
    let held = hold_audio(&mut slow, &cid, "slow-offer", "slow", "slow-voice").await;
    let quick_handle = join_audio(&mut quick, &cid, "quick-offer", "quick", "quick-voice").await;
    wait_completed(&host, &host.owner.credential, &cid, "quick-offer").await;
    let other_handle = join_audio(&mut other, &cid, "other-offer", "other", "other-voice").await;
    wait_completed(&host, &friend.credential, &cid, "other-offer").await;
    subscribe(&mut quick, &cid, "quick", "quick-hears", 1, "other-voice").await;
    subscribe(&mut other, &cid, "other", "other-hears", 1, "quick-voice").await;
    let mut quick = Party::new(quick, "quick", quick_handle, 0x7175_6903);
    let mut other = Party::new(other, "other", other_handle, 0x6f74_6803);
    assert!(hears(&mut other, &mut quick).await, "other→quick");
    assert!(hears(&mut quick, &mut other).await, "quick→other");
    let slow_handle = held.confirm(&mut slow).await;
    wait_completed(&host, &returning.credential, &cid, "slow-offer").await;
    let hears_slow = "quick-hears-slow";
    let client = &mut quick.client;
    subscribe(client, &cid, "quick", hears_slow, 2, "slow-voice").await;
    let mut slow = Party::new(slow, "slow", slow_handle, 0x736c_6f03);
    assert!(hears(&mut slow, &mut quick).await, "slow→quick");
    for client in [quick.client, other.client, slow.client] {
        let _ = client.shutdown().await;
    }
    host.finish().await;
}

/// A call starts with the first sound of everybody who accepted. Somebody's
/// second device that joins on a slow line in that moment still gets in.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_slow_second_device_joins_while_the_call_becomes_active() {
    use connect_client::canonical::CanonicalClient;
    let host = Host::start("EdDSA").await;
    let mut call = negotiate_call(&host).await;
    let (config, _) = host.device(&host.peer.identity_id, "slow-second", &["stream.subscribe"]);
    let mut client = CanonicalClient::open(config.clone()).await.unwrap();
    let cid = call.cid.clone();
    let held = hold_audio(&mut client, &cid, "second-offer", "second", "second-voice").await;
    activate_call(&mut call).await;
    let handle = held.confirm(&mut client).await;
    wait_completed(&host, &config.credential, &cid, "second-offer").await;
    subscribe(
        &mut call.old.client,
        &cid,
        OLD,
        "old-hears-second",
        2,
        "second-voice",
    )
    .await;
    let mut second = Party::new(client, "second", handle, 0x7365_6303);
    assert!(hears(&mut second, &mut call.old).await, "second→old");
    let _ = second.client.shutdown().await;
    let _ = call.old.client.shutdown().await;
    let _ = call.remote.client.shutdown().await;
    host.finish().await;
}

async fn hold_audio(
    client: &mut connect_client::canonical::CanonicalClient,
    cid: &str,
    operation: &str,
    connection: &str,
    stream: &str,
) -> HeldOffer {
    let offer = serde_json::json!({"substrate":"quic","capabilities":pcmu_capabilities(),"streams_offered":[{"id":stream,"kind":"audio","direction":"sendrecv","codec_preferences":["g.711-mu"]}]});
    hold_offer(client, (cid, SESSION), operation, connection, offer).await
}

async fn journal_position(
    client: &mut connect_client::canonical::CanonicalClient,
    cid: &str,
) -> String {
    client
        .conversation_snapshot(
            cid,
            serde_json::from_value(serde_json::json!({"limit":100})).unwrap(),
        )
        .await
        .unwrap()
        .cursor
}

/// Resume the journal at `after` and read `participant`'s presence facts until
/// the `expected` ones have arrived, in exactly that order.
async fn journaled_presence(
    client: &mut connect_client::canonical::CanonicalClient,
    cid: &str,
    after: &str,
    participant: &str,
    expected: &[&str],
    mut close_after_ack: Option<&connect_client::canonical::CanonicalClient>,
) {
    use connect_protocol::events::{JournalData, JournalEvent};
    let reading = async {
        let batch = client
            .subscribe_conversation(
                cid,
                serde_json::from_value(serde_json::json!({"after":after,"live":true,"limit":100}))
                    .unwrap(),
            )
            .await
            .unwrap();
        let details = batch
            .frames
            .iter()
            .find(|frame| frame.kind() == "ack")
            .map(|ack| &ack.original()["payload"]["details"])
            .expect("the journal subscription was not acknowledged");
        assert_eq!(
            details["resync_required"], false,
            "the saved journal position was not accepted"
        );
        if close_after_ack.is_some() {
            assert_eq!(details["live"], true);
            assert_eq!(details["has_more"], false);
        }
        let mut frames = std::collections::VecDeque::from(batch.frames);
        let mut seen = Vec::new();
        while seen.len() < expected.len() {
            let frame = match frames.pop_front() {
                Some(frame) => frame,
                None => {
                    // The first page owns exactly its admitted sources. Wait
                    // until the signed live subscription is armed before
                    // changing the participant set, then require live delivery.
                    if let Some(remote) = close_after_ack.take() {
                        remote.close();
                    }
                    match client.receive().await {
                        Ok(frame) => frame,
                        Err(error) => panic!("journal read ended with {error:?} after {seen:?}"),
                    }
                }
            };
            if frame.kind() != "conversation.event" {
                continue;
            }
            let event: JournalEvent =
                serde_json::from_value(frame.original()["payload"]["data"].clone()).unwrap();
            match event.data {
                JournalData::SessionParticipantLeft(left) if left.participant_id == participant => {
                    assert!(
                        close_after_ack.is_none(),
                        "departure preceded real route loss"
                    );
                    assert_eq!(left.session.id, SESSION);
                    assert_eq!(left.reason, "disconnected");
                    seen.push("left");
                }
                JournalData::SessionParticipantJoined(joined)
                    if joined.participant.participant_id == participant =>
                {
                    assert_eq!(joined.session.id, SESSION);
                    seen.push("joined");
                }
                _ => {}
            }
        }
        seen
    };
    let seen = tokio::time::timeout(std::time::Duration::from_secs(60), reading)
        .await
        .expect("the journal never recorded the expected presence facts");
    assert_eq!(seen, expected);
}

/// A completed move is durable: after a restart the original operation still
/// reports the same completed result, and replaying it moves nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replace_completed_result_survives_restart() {
    let mut host = Host::start("EdDSA").await;
    let mut call = establish_call(&host).await;
    let (reader, _) = host.device(&host.owner.identity_id, "replace-reader", &[]);
    let (target_config, endpoint) = host.device(
        &host.owner.identity_id,
        "replace-new",
        &["stream.subscribe"],
    );
    let revision = topology_revision(&reader, &call.cid).await;
    let command = replace_command("replace-durable", &call.cid, revision, &endpoint);
    let mut controller = Controller::open(&host, REPLACE_OPS).await;
    let mut target = Target::open(&target_config).await;
    let (done, _) = while_talking(
        &mut call.remote,
        &mut call.old,
        drive_move(&mut controller, &mut target, &command),
    )
    .await;
    assert_eq!(
        state_of(&done),
        "completed",
        "{:?}",
        serde_json::to_value(&done).unwrap()
    );
    let committed = topology_revision(&reader, &call.cid).await;
    let _ = target.client.shutdown().await;
    let token = controller.token.clone();
    drop(controller);
    host.restart().await;
    let mut controller = Controller::resume(&host, token).await;
    let after = controller.status(&command).await.unwrap();
    assert_eq!(state_of(&after), "completed");
    assert_eq!(after.record_id, done.record_id);
    assert_eq!(after.result, done.result);
    let replay = controller.http.transition(command.clone()).await.unwrap();
    assert_eq!(state_of(&replay), "completed");
    assert_eq!(replay.result, done.result);
    assert_eq!(topology_revision(&reader, &call.cid).await, committed);
    let _ = call.old.client.shutdown().await;
    let _ = call.remote.client.shutdown().await;
    host.finish().await;
}

// ---------------------------------------------------------------------------
// Strict acceptance checks for the installed replacement path. Each remaining
// ignored case records the behavior that still needs verification.
// ---------------------------------------------------------------------------

/// The first allocation after public preparing status must succeed. The
/// incumbent remains ready throughout all five independent preparations.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn strict_replace_allocation_is_accepted_as_soon_as_status_says_preparing() {
    for attempt in 0..5 {
        let host = Host::start("EdDSA").await;
        let mut call = establish_call(&host).await;
        let (reader, _) = host.device(&host.owner.identity_id, "replace-reader", &[]);
        let (target_config, endpoint) = host.device(
            &host.owner.identity_id,
            "replace-new",
            &["stream.subscribe"],
        );
        let revision = topology_revision(&reader, &call.cid).await;
        let command = replace_command("replace-strict-allocate", &call.cid, revision, &endpoint);
        let mut controller = Controller::open(&host, REPLACE_OPS).await;
        let mut target = Target::open(&target_config).await;
        let start = tokio::time::Instant::now();
        let (_, during) = while_talking(
            &mut call.remote,
            &mut call.old,
            replacement_allocation::first_offer(
                &mut controller,
                &mut target,
                &target_config,
                &command,
                attempt,
            ),
        )
        .await;
        replacement_allocation::assert_continuous(&during, start);
        assert_eq!(topology_revision(&reader, &call.cid).await, revision);
        assert_eq!(
            connection_state(&reader, &call.cid, OLD).await,
            Some(("ready".into(), 1))
        );
        let _ = target.client.shutdown().await;
        let _ = call.old.client.shutdown().await;
        let _ = call.remote.client.shutdown().await;
        host.finish().await;
    }
}

/// Acknowledge the cancel request while preparation is still in flight.
/// The original operation must then confirm cancellation before the cut.
/// Check its record ID so a different operation cannot supply the result.
///
/// ORCH-REPLACE/move.cancel-preparing keeps the incumbent route alive.
/// The topology revision must remain unchanged and the old device must
/// still receive newly transmitted audio after the decision.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn strict_replace_cancel_replies_only_requested_and_finishes_cancelled() {
    let host = Host::start("EdDSA").await;
    let mut call = establish_call(&host).await;
    let (reader, _) = host.device(&host.owner.identity_id, "replace-reader", &[]);
    let (target_config, endpoint) = host.device(
        &host.owner.identity_id,
        "replace-new",
        &["stream.subscribe"],
    );
    let revision = topology_revision(&reader, &call.cid).await;
    let command = replace_command("replace-strict-cancel", &call.cid, revision, &endpoint);
    let mut controller = Controller::open(&host, REPLACE_OPS).await;
    let mut target = Target::open(&target_config).await;
    controller.http.transition(command.clone()).await.unwrap();
    let prepared = wait_preparing(&mut controller, &command).await;
    target
        .allocate_when_prepared(&mut controller, &command, &prepared)
        .await;
    target.begin_media(&command, &prepared).await;
    let reply = controller
        .http
        .request_value(
            "operation.cancel",
            serde_json::json!({"operation_id":command.operation_id}),
            connect_client::canonical::CommandScope {
                operation_id: Some("replace-strict-cancel-request".into()),
                ..source_scope(&call.cid)
            },
        )
        .await
        .unwrap();
    reply.ack().unwrap();
    let decision = reply
        .frames
        .iter()
        .find(|frame| frame.kind() == "operation.updated")
        .expect("a cancellation decision must accompany the ACK");
    let payload = &decision.original()["payload"];
    let result = &payload["result"];
    assert_eq!(payload["operation_id"], "replace-strict-cancel-request");
    assert_eq!(result["target_operation_id"], command.operation_id);
    assert_eq!(result["disposition"], "cancel_requested");
    assert_eq!(result["state_at_decision"], "preparing");
    let done = wait_terminal(&mut controller, &command).await;
    assert!(prepared.record_id.is_some());
    assert_eq!(done.record_id, prepared.record_id);
    assert_eq!(
        state_of(&done),
        "cancelled",
        "a move cancelled before the cut must finish cancelled"
    );
    assert!(done.result.is_none());
    assert_eq!(topology_revision(&reader, &call.cid).await, revision);
    drain(&mut call.old).await;
    assert!(
        hears(&mut call.remote, &mut call.old).await,
        "call stays on the old device"
    );
    let _ = target.client.shutdown().await;
    let _ = call.old.client.shutdown().await;
    let _ = call.remote.client.shutdown().await;
    host.finish().await;
}

#[path = "moved_device_ends.rs"]
mod moved_device_ends;
#[path = "replacement_candidate.rs"]
mod replacement_candidate;

#[path = "replace_live_listener.rs"]
mod replace_live_listener;
#[path = "replacement_refusals.rs"]
mod replacement_refusals;
#[path = "replacement_stop.rs"]
mod replacement_stop;

/// Both people hang up their own device at the same moment. Each end is a
/// change of the same Session, and neither is refused because of the other.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_people_who_hang_up_at_the_same_moment_are_both_answered() {
    const ROUNDS: usize = 6;
    let mut refused = Vec::new();
    for round in 0..ROUNDS {
        let host = Host::start("EdDSA").await;
        let mut call = establish_call(&host).await;
        assert!(hears(&mut call.remote, &mut call.old).await, "before");
        let cid = call.cid.clone();
        let gate = std::sync::Arc::new(tokio::sync::Barrier::new(2));
        let ends = [call.old, call.remote].map(|mut party| {
            let (cid, gate) = (cid.clone(), gate.clone());
            tokio::spawn(async move {
                let scope = connect_client::canonical::CommandScope {
                    connection_id: Some(party.connection.clone()),
                    operation_id: Some(format!("{}-hangs-up", party.connection)),
                    ..source_scope(&cid)
                };
                gate.wait().await;
                party
                    .client
                    .send_value(
                        "connection.end",
                        serde_json::json!({"reason_code":1000,"reason":"finished"}),
                        scope,
                    )
                    .await
                    .unwrap();
                let reply = receive_control(&mut party.client).await.unwrap();
                let answer = (reply.kind() == "error").then(|| reply.original().to_string());
                (party, answer)
            })
        });
        for end in ends {
            let (party, answer) = end.await.unwrap();
            if let Some(answer) = answer {
                refused.push(format!("round {round} {}: {answer}", party.connection));
            }
            let _ = party.client.shutdown().await;
        }
        host.finish().await;
    }
    eprintln!("ends refused: {} of {}", refused.len(), ROUNDS * 2);
    assert!(refused.is_empty(), "{refused:#?}");
}
