//! Select a real provisional ordinary offer and require a new private
//! preparation. Observe both replies and the resulting call through clients.
use super::*;
use connect_client::canonical::CommandScope;
use connect_protocol::transitions::TransitionIntent;
use serde_json::json;
use std::time::Duration;

const CANDIDATE: &str = "explicit-replacement-target";
const OFFER: &str = "ordinary-provisional-offer";

async fn pending(target: &mut Target, cid: &str) -> String {
    let scope = CommandScope {
        operation_id: Some(OFFER.into()),
        conversation_id: Some(cid.into()),
        session_id: Some(SESSION.into()),
        connection_id: Some(CANDIDATE.into()),
        expected_revision: Some(0),
    };
    let offer = json!({
        "substrate":"quic", "capabilities":pcmu_capabilities(),
        "streams_offered":[{"id":"provisional-audio","kind":"audio",
            "direction":"sendrecv","codec_preferences":["g.711-mu"]}]
    });
    let id = target
        .client
        .send_value("connection.offer", offer, scope)
        .await
        .unwrap();
    let answer = receive_control(&mut target.client).await.unwrap();
    assert_eq!(answer.kind(), "connection.answer");
    assert_eq!(answer.original()["in_reply_to"], id);
    let negotiation = receive_control(&mut target.client).await.unwrap();
    assert_eq!(negotiation.kind(), "connection.offer");
    assert_eq!(negotiation.original()["connid"], CANDIDATE);
    // Leave the ordinary callback unanswered. It cannot attest readiness.
    id
}

fn command(cid: &str, operation: &str, revision: u64) -> TransitionCommand {
    TransitionCommand {
        operation_id: operation.into(),
        conversation_id: cid.to_owned(),
        session_id: SESSION.into(),
        connection_id: Some(OLD.into()),
        expected_revision: revision,
        intent: TransitionIntent::Replace {
            endpoint_id: None,
            candidate_connid: Some(CANDIDATE.into()),
            retained_connid: REMOTE.into(),
            video: None,
        },
        payload_extensions: Default::default(),
    }
}

async fn assert_retired(target: &mut Target, pending_id: &str, cid: &str) {
    let retired = tokio::time::timeout(Duration::from_secs(4), receive_control(&mut target.client))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(retired.kind(), "error");
    for (field, expected) in [
        ("in_reply_to", pending_id),
        ("operation_id", OFFER),
        ("cid", cid),
        ("sid", SESSION),
        ("connid", CANDIDATE),
    ] {
        assert_eq!(retired.original()[field], expected);
    }
    // The retired provisional offer ("offer-replaced") is superseded.
    assert_eq!(retired.original()["payload"]["code"], 409);
    assert_eq!(retired.original()["payload"]["reason"], "revision_conflict");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pending_candidate_is_retired_once_then_activated_under_its_public_id() {
    let host = Host::start("EdDSA").await;
    let mut call = establish_call(&host).await;
    assert!(hears(&mut call.remote, &mut call.old).await);
    let (reader, _) = host.device(&host.owner.identity_id, "candidate-reader", &[]);
    let (new, endpoint) = host.device(
        &host.owner.identity_id,
        "candidate-device",
        &["stream.subscribe"],
    );
    let (operator, _) = host.device(&host.owner.identity_id, "candidate-controller", REPLACE_OPS);
    let client = sdk::Client::connect(operator, TENANT.parse().unwrap())
        .await
        .unwrap();
    let mut limited = Controller::open(&host, &[]).await;
    let mut status = Controller::open(&host, REPLACE_OPS).await;
    let mut target = Target::open(&new).await;
    let pending_id = pending(&mut target, &call.cid).await;
    let revision = topology_revision(&reader, &call.cid).await;
    let command = command(&call.cid, "claim-candidate", revision);
    let mut unauthorized = command.clone();
    unauthorized.operation_id = "denied-candidate".into();
    assert!(limited.http.transition(unauthorized).await.is_err());
    let ((record, result), _, during) = audio::while_moving(
        &mut call.remote,
        &mut call.old,
        &mut target,
        async |target, span| {
            let operation = client
                .conversation_by_id(call.cid.parse().unwrap())
                .session_by_id(SESSION.parse().unwrap())
                .connection_by_id(OLD.parse().unwrap())
                .replace_device(
                    MoveInput {
                        video: None,
                        retain: REMOTE.parse().unwrap(),
                        target: MoveTarget::Candidate(CANDIDATE.parse().unwrap()),
                        expected_topology_revision: sdk::TopologyRevision::try_from(revision)
                            .unwrap(),
                    },
                    mutation(&command.operation_id),
                )
                .await
                .unwrap();
            let prepared = wait_preparing(&mut status, &command).await;
            assert_retired(target, &pending_id, &call.cid).await;
            // Its connection is gone, yet nobody else can take its name.
            name_refused(&host, &call.cid, CANDIDATE, "during").await;
            // The original is already retired. Replaying its selection must
            // recover the same accepted move without looking for a second offer.
            let replay = status.http.transition(command.clone()).await.unwrap();
            assert_eq!(replay.record_id, prepared.record_id);
            assert_eq!(state_of(&replay), "preparing");
            target.allocate(&command, &prepared).await.unwrap();
            target.begin_media(&command, &prepared).await;
            span.decode_private_audio(target).await;
            assert_eq!(
                state_of(&status.status(&command).await.unwrap()),
                "preparing"
            );
            span.confirm_ready(target).await;
            let result = operation.wait(request_options()).await.unwrap().value;
            span.terminal();
            let original = status.status(&command).await.unwrap();
            assert_eq!(original.record_id, prepared.record_id);
            ((prepared.record_id, result), original)
        },
    )
    .await;
    assert!(during.heard >= 10);
    assert!(during.max_gap <= MAX_PRE_CUT_GAP);
    assert_eq!(target.connection_id(), CANDIDATE);
    assert_eq!(result.connection.id().as_str(), CANDIDATE);
    assert_eq!(result.binding.endpoint_id.as_str(), endpoint);
    assert_eq!(result.binding.generation, 2);
    assert_eq!(result.topology.retired[0].as_str(), OLD);
    assert_eq!(result.topology.retained[0].id().as_str(), REMOTE);
    assert_eq!(
        connection_state(&reader, &call.cid, CANDIDATE).await,
        Some(("ready".into(), 2))
    );
    let replay = status.http.transition(command.clone()).await.unwrap();
    assert_eq!(replay.record_id, record);
    assert_eq!(state_of(&replay), "completed");
    let observed = topology_revision(&reader, &call.cid).await;
    assert_eq!(observed, result.topology.topology_revision.get());
    assert!(observed > revision);
    let mut moved = target.party();
    drain(&mut call.old).await;
    assert!(hears(&mut call.remote, &mut moved).await);
    assert!(hears(&mut moved, &mut call.remote).await);
    assert!(!hears(&mut call.remote, &mut call.old).await);
    client.close(request_options()).await.unwrap();
    let _ = moved.client.shutdown().await;
    let _ = call.old.client.shutdown().await;
    let _ = call.remote.client.shutdown().await;
    host.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancelled_candidate_preserves_the_same_terminal_record_and_revision_after_restart() {
    let mut host = Host::start("EdDSA").await;
    let mut call = establish_call(&host).await;
    let (reader, _) = host.device(&host.owner.identity_id, "abort-reader", &[]);
    let (new, _) = host.device(
        &host.owner.identity_id,
        "abort-device",
        &["stream.subscribe"],
    );
    let mut controller = Controller::open(&host, REPLACE_OPS).await;
    let mut target = Target::open(&new).await;
    let pending_id = pending(&mut target, &call.cid).await;
    let revision = topology_revision(&reader, &call.cid).await;
    let command = command(&call.cid, "cancel-candidate", revision);
    let root = controller.http.transition(command.clone()).await.unwrap();
    let prepared = wait_preparing(&mut controller, &command).await;
    assert_eq!(prepared.record_id, root.record_id);
    assert_retired(&mut target, &pending_id, &call.cid).await;
    // The ordinary offer was retired. No private allocation or target
    // readiness has occurred. Abort exactly the accepted reservation.
    controller
        .http
        .request_value(
            "operation.cancel",
            json!({"operation_id":command.operation_id}),
            CommandScope {
                operation_id: Some("abort-private-reservation".into()),
                ..source_scope(&call.cid)
            },
        )
        .await
        .unwrap();
    let cancelled = wait_terminal(&mut controller, &command).await;
    assert_eq!(state_of(&cancelled), "cancelled");
    assert_eq!(cancelled.record_id, root.record_id);
    assert!(cancelled.result.is_none());
    assert!(target.allocate(&command, &prepared).await.is_err());
    name_refused(&host, &call.cid, CANDIDATE, "cancelled").await;
    assert_eq!(topology_revision(&reader, &call.cid).await, revision);
    assert!(hears(&mut call.remote, &mut call.old).await);
    let token = controller.token.clone();
    drop(controller);
    let _ = target.client.shutdown().await;
    host.restart().await;
    let mut controller = Controller::resume(&host, token).await;
    let after = controller.status(&command).await.unwrap();
    let replay = controller.http.transition(command.clone()).await.unwrap();
    for receipt in [after, replay] {
        assert_eq!(receipt.record_id, cancelled.record_id);
        assert_eq!(receipt.revision, cancelled.revision);
        assert_eq!(state_of(&receipt), "cancelled");
        assert!(receipt.result.is_none());
    }
    let mut changed = command.clone();
    if let TransitionIntent::Replace {
        candidate_connid, ..
    } = &mut changed.intent
    {
        *candidate_connid = Some("another-candidate".into());
    }
    assert!(controller.http.transition(changed).await.is_err());
    let last = controller.status(&command).await.unwrap();
    assert_eq!(last.record_id, cancelled.record_id);
    assert_eq!(last.revision, cancelled.revision);
    assert_eq!(state_of(&last), "cancelled");
    let _ = call.old.client.shutdown().await;
    let _ = call.remote.client.shutdown().await;
    host.finish().await;
}

#[cfg(feature = "test-support")]
#[path = "replace_audio_probe.rs"]
mod audio_probe;
