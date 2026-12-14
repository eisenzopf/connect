//! Diagnostic only. Capture the ordinary switch at its natural pace while
//! an established, independently decoded PCMU stream is already live.
use super::*;
use tokio::time::timeout;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "explicit local signed audio timing diagnostic"]
async fn observe_a_continuous_endpoint_move() {
    timeout(Duration::from_secs(35), observe(false))
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "explicit local signed audio timing diagnostic"]
async fn observe_a_continuous_candidate_move() {
    timeout(Duration::from_secs(35), observe(true))
        .await
        .unwrap();
}

async fn observe(candidate: bool) {
    let host = Host::start("EdDSA").await;
    let mut call = establish_call(&host).await;
    assert!(hears(&mut call.remote, &mut call.old).await);
    assert!(hears(&mut call.old, &mut call.remote).await);
    let (reader, _) = host.device(&host.owner.identity_id, "span-reader", &[]);
    let (new, endpoint) = host.device(
        &host.owner.identity_id,
        "span-device",
        &["stream.subscribe"],
    );
    let (operator, _) = host.device(&host.owner.identity_id, "span-controller", REPLACE_OPS);
    let client = sdk::Client::connect(operator, TENANT.parse().unwrap())
        .await
        .unwrap();
    let mut status = Controller::open(&host, REPLACE_OPS).await;
    let mut target = Target::open(&new).await;
    let pending_id = if candidate {
        Some(pending(&mut target, &call.cid).await)
    } else {
        None
    };
    let revision = topology_revision(&reader, &call.cid).await;
    let step = if candidate {
        command(&call.cid, "span-move", revision)
    } else {
        replace_command("span-move", &call.cid, revision, &endpoint)
    };
    let destination = if candidate {
        MoveTarget::Candidate(CANDIDATE.parse().unwrap())
    } else {
        MoveTarget::Endpoint(endpoint.parse().unwrap())
    };
    audio::while_moving(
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
                        target: destination,
                        expected_topology_revision: sdk::TopologyRevision::try_from(revision)
                            .unwrap(),
                    },
                    mutation(&step.operation_id),
                )
                .await
                .unwrap();
            let prepared = wait_preparing(&mut status, &step).await;
            if let Some(id) = pending_id {
                assert_retired(target, &id, &call.cid).await;
                target.allocate(&step, &prepared).await.unwrap();
            } else {
                target
                    .allocate_when_prepared(&mut status, &step, &prepared)
                    .await;
            }
            target.begin_media(&step, &prepared).await;
            span.decode_private_audio(target).await;
            assert_eq!(state_of(&status.status(&step).await.unwrap()), "preparing");
            span.confirm_ready(target).await;
            let result = operation.wait(request_options()).await.unwrap().value;
            span.terminal();
            assert_eq!(result.binding.generation, 2);
            assert_eq!(result.connection.id().as_str(), target.connection_id());
            let original = status.status(&step).await.unwrap();
            assert_eq!(prepared.record_id, original.record_id);
            assert_eq!(state_of(&original), "completed");
            eprintln!(
                "activation candidate_grants={:?} original_grants={:?}",
                host.server()
                    .service
                    .native_audio_pair_for_test(&target.connection_id(), REMOTE),
                host.server()
                    .service
                    .native_audio_pair_for_test(OLD, REMOTE)
            );
            ((), original)
        },
    )
    .await;
    eprintln!(
        "after tail candidate_grants={:?} original_grants={:?}",
        host.server()
            .service
            .native_audio_pair_for_test(&target.connection_id(), REMOTE),
        host.server()
            .service
            .native_audio_pair_for_test(OLD, REMOTE)
    );
    client.close(request_options()).await.unwrap();
    let _ = target.client.shutdown().await;
    let _ = call.old.client.shutdown().await;
    let _ = call.remote.client.shutdown().await;
    host.finish().await;
}
