//! `session.handoff` (commit): the owner hands its Session role to a target
//! that prepared its own muted candidate. Observed through audio delivery,
//! typed SDK results and public snapshots only.
use crate::handoff_scene::*;
use connect_client::sdk::{self, Certainty, OperationState, Outgoing};
use std::time::Duration;

// Peers in the leg vectors below.
const REMOTE: usize = 0;
const OWNER: usize = 1;
const TARGET: usize = 2;
/// Largest tolerated gap in established audio while signaling runs. Twenty
/// millisecond frames: 200 ms is ten consecutive lost frames.
const MAX_GAP_MS: u128 = 200;

pub(crate) async fn prepared_scene() -> (Scene, Vec<Leg>, String) {
    let (scene, mut legs) = Scene::start().await;
    let prepared = scene
        .prepare_target(&scene.target_media, CANDIDATE_CONNECTION, "handoff-prepare")
        .await
        .unwrap();
    let policy = prepared.policy_record_id().to_owned();
    legs.push(Leg::Prepared(prepared));
    // The candidate proves its own audio path (decoded at the server, heard
    // by nobody) before any commit, as a real target would by speaking.
    assert_original_audio(&mut legs, "prepared-scene").await;
    (scene, legs, policy)
}

fn refs(legs: &mut [Leg]) -> Vec<&mut Leg> {
    legs.iter_mut().collect()
}

fn assert_role_change(result: &sdk::HandoffResult, scene: &Scene, outgoing: Outgoing) {
    let change = result
        .role_change
        .as_ref()
        .expect("a native handoff reports its role change");
    assert_eq!(change.source_participant.as_str(), scene.owner_participant);
    assert_eq!(change.target_participant.as_str(), scene.target_participant);
    assert_eq!(change.outgoing, outgoing);
    assert_eq!(change.role_scope, sdk::HandoffRoleScope::Session);
}

/// Audience after a committed handoff, by outgoing disposition.
pub(crate) async fn assert_committed_audio(legs: &mut [Leg], outgoing: Outgoing, label: &str) {
    let mut r = refs(legs);
    match outgoing {
        Outgoing::Observe => {
            probe(&mut r, REMOTE, &[OWNER, TARGET], &format!("{label}-remote")).await;
            probe(&mut r, TARGET, &[REMOTE, OWNER], &format!("{label}-target")).await;
            probe(
                &mut r,
                OWNER,
                &[],
                &format!("{label}-observer-cannot-publish"),
            )
            .await;
        }
        Outgoing::Leave => {
            probe(&mut r, REMOTE, &[TARGET], &format!("{label}-remote")).await;
            probe(&mut r, TARGET, &[REMOTE], &format!("{label}-target")).await;
        }
    }
}

/// Audience while the handoff has not happened: the original call is intact
/// and the prepared target neither hears nor is heard.
pub(crate) async fn assert_original_audio(legs: &mut [Leg], label: &str) {
    let mut r = refs(legs);
    probe(&mut r, REMOTE, &[OWNER], &format!("{label}-remote")).await;
    probe(&mut r, OWNER, &[REMOTE], &format!("{label}-owner")).await;
    probe(&mut r, TARGET, &[], &format!("{label}-isolated-target")).await;
}

async fn commit_case(outgoing: Outgoing) {
    let (scene, mut legs, policy) = prepared_scene().await;
    let controller = scene.client(&scene.controller).await;
    let input = scene
        .handoff_input(
            outgoing,
            Some(CANDIDATE_CONNECTION),
            OWNER_CONNECTION,
            REMOTE_CONNECTION,
        )
        .await;
    let before = input.expected_topology_revision.get();
    let session = scene.session(&controller);
    // The remote keeps talking through the whole commit. Under Observe the
    // owner keeps hearing it; under Leave the target takes over. Either way
    // remote audio must keep arriving somewhere without a gap.
    let watch: &[usize] = match outgoing {
        Outgoing::Observe => &[OWNER],
        Outgoing::Leave => &[OWNER, TARGET],
    };
    let (completion, delivery) = flow_during(
        &mut refs(&mut legs),
        REMOTE,
        watch,
        Duration::from_secs(2),
        "commit-remote-during-handoff",
        async {
            session
                .handoff(input, Scene::commit_options("handoff-commit", &policy))
                .await
                .unwrap()
                .wait(options())
                .await
        },
    )
    .await;
    let completion = completion.expect("the handoff commits");
    assert_eq!(completion.snapshot.state, OperationState::Completed);
    assert_role_change(&completion.value, &scene, outgoing);
    assert!(completion.value.topology.topology_revision.get() > before);
    assert!(
        delivery.max_gap_ms.is_some_and(|gap| gap <= MAX_GAP_MS),
        "established remote audio was disturbed by the handoff: {delivery:?}"
    );
    if outgoing == Outgoing::Leave {
        assert!(completion
            .value
            .topology
            .retired
            .iter()
            .any(|id| id.as_str() == OWNER_CONNECTION));
    }
    assert_committed_audio(&mut legs, outgoing, "commit").await;
    assert_eq!(
        scene.topology().await,
        completion.value.topology.topology_revision.get()
    );
    let _ = controller.close(options()).await;
    scene.shutdown().await;
}

/// Success and media continuity, owner stays as observer.
#[tokio::test]
async fn commit_observe_moves_role_and_never_interrupts_remote_audio() {
    commit_case(Outgoing::Observe).await;
}

/// Success and media continuity, owner leaves.
#[tokio::test]
async fn commit_leave_moves_role_retires_owner_and_never_interrupts_remote_audio() {
    commit_case(Outgoing::Leave).await;
}

/// Permission refusal: a controller without `session.handoff` cannot commit,
/// and nothing about the call changes.
#[tokio::test]
async fn commit_without_handoff_permission_is_refused_and_changes_nothing() {
    let (mut scene, mut legs, policy) = prepared_scene().await;
    let owner = scene.owner_identity();
    let unauthorized = scene.party(&owner, grant(&["session.consult"]), false);
    let client = scene.client(&unauthorized).await;
    let input = scene
        .handoff_input(
            Outgoing::Observe,
            Some(CANDIDATE_CONNECTION),
            OWNER_CONNECTION,
            REMOTE_CONNECTION,
        )
        .await;
    let before = input.expected_topology_revision.get();
    let ((), delivery) = flow_during(
        &mut refs(&mut legs),
        REMOTE,
        &[OWNER],
        Duration::from_secs(2),
        "commit-refused-remote",
        async {
            match scene
                .session(&client)
                .handoff(
                    input,
                    Scene::commit_options("handoff-unauthorized", &policy),
                )
                .await
            {
                Err(e) => assert!(
                    matches!(e.certainty, Certainty::Refused | Certainty::NotSubmitted),
                    "refusal must be certain, not uncertain: {e:?}"
                ),
                Ok(operation) => {
                    let outcome = operation.wait(options()).await;
                    assert!(
                        outcome.is_err(),
                        "an unauthorized handoff must not complete"
                    );
                }
            }
        },
    )
    .await;
    assert!(
        delivery.max_gap_ms.is_some_and(|gap| gap <= MAX_GAP_MS),
        "{delivery:?}"
    );
    assert_eq!(scene.topology().await, before);
    assert_original_audio(&mut legs, "commit-refused").await;
    let _ = client.close(options()).await;
    scene.shutdown().await;
}

/// Revocation mid-operation: the controller's credential is revoked right
/// after the commit is accepted. The operation must still reach one terminal
/// outcome, media must stay consistent with that outcome, and the revoked
/// credential must not be able to replay it.
#[tokio::test]
#[ignore = "B4/D3 finding on 8b1dfc93: revoking the submitter right after acceptance leaves the handoff Accepted (never terminal)"]
async fn commit_revoked_mid_operation_settles_consistently_and_refuses_replay() {
    let (mut scene, mut legs, policy) = prepared_scene().await;
    let owner = scene.owner_identity();
    let revocable = scene.party(&owner, grant(CONTROL), false);
    let client = scene.client(&revocable).await;
    let input = scene
        .handoff_input(
            Outgoing::Observe,
            Some(CANDIDATE_CONNECTION),
            OWNER_CONNECTION,
            REMOTE_CONNECTION,
        )
        .await;
    let before = input.expected_topology_revision.get();
    let operation = scene
        .session(&client)
        .handoff(
            input.clone(),
            Scene::commit_options("handoff-revoked", &policy),
        )
        .await
        .unwrap();
    let saved = operation.reference_json();
    scene.revoke(&revocable, "handoff-revoke-controller");
    // A separately authorized observer of the same owner reads the outcome.
    let observer = scene.client(&scene.controller).await;
    let restored = observer
        .restore(saved, observer.operation_kinds().session_handoff)
        .unwrap();
    let (outcome, delivery) = flow_during(
        &mut refs(&mut legs),
        REMOTE,
        &[OWNER],
        Duration::from_secs(2),
        "commit-revoked-remote",
        async {
            let until = tokio::time::Instant::now() + Duration::from_secs(30);
            loop {
                let snapshot = restored.status(options()).await.unwrap();
                if matches!(
                    snapshot.state,
                    OperationState::Completed | OperationState::Failed | OperationState::Cancelled
                ) {
                    return Ok(snapshot.state);
                }
                if tokio::time::Instant::now() >= until {
                    return Err(snapshot);
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        },
    )
    .await;
    eprintln!("revoked handoff settled as {outcome:?}");
    assert!(
        delivery.max_gap_ms.is_some_and(|gap| gap <= MAX_GAP_MS),
        "revocation disturbed established audio: {delivery:?}"
    );
    let outcome = outcome.unwrap_or_else(|snapshot| {
        panic!("revoked handoff never reached a terminal state in 30 s: {snapshot:?}")
    });
    if outcome == OperationState::Completed {
        assert!(scene.topology().await > before);
        assert_committed_audio(&mut legs, Outgoing::Observe, "commit-revoked-completed").await;
    } else {
        assert_eq!(scene.topology().await, before);
        assert_original_audio(&mut legs, "commit-revoked-refused").await;
    }
    // The revoked credential cannot replay the original operation.
    let mut config = revocable.config.clone();
    config.endpoint = scene.address();
    match sdk::Client::connect(config, TENANT.parse().unwrap()).await {
        Err(_) => {}
        Ok(revoked) => {
            let replay = scene
                .session(&revoked)
                .handoff(input, Scene::commit_options("handoff-revoked", &policy))
                .await;
            assert!(replay.is_err(), "a revoked credential replayed the handoff");
            let _ = revoked.close(options()).await;
        }
    }
    let _ = observer.close(options()).await;
    let _ = client.close(options()).await;
    scene.shutdown().await;
}

/// Lost result: the first client submits and disappears without reading the
/// result. A new client retries the same operation ID and input. The retry
/// returns the original record and the role moves exactly once.
#[tokio::test]
async fn commit_lost_result_retry_with_same_operation_id_applies_once() {
    let (scene, mut legs, policy) = prepared_scene().await;
    let input = scene
        .handoff_input(
            Outgoing::Observe,
            Some(CANDIDATE_CONNECTION),
            OWNER_CONNECTION,
            REMOTE_CONNECTION,
        )
        .await;
    let first = scene.client(&scene.controller).await;
    let lost = scene
        .session(&first)
        .handoff(
            input.clone(),
            Scene::commit_options("handoff-lost", &policy),
        )
        .await
        .unwrap();
    let saved = lost.reference_json();
    drop(lost);
    first.close(options()).await.unwrap();

    let second = scene.client(&scene.controller).await;
    let (retried, delivery) = flow_during(
        &mut refs(&mut legs),
        REMOTE,
        &[OWNER],
        Duration::from_secs(2),
        "commit-retry-remote",
        async {
            scene
                .session(&second)
                .handoff(
                    input.clone(),
                    Scene::commit_options("handoff-lost", &policy),
                )
                .await
                .expect("the same operation ID and input is a replay, not a conflict")
                .wait(options())
                .await
                .unwrap()
        },
    )
    .await;
    assert!(
        delivery.max_gap_ms.is_some_and(|gap| gap <= MAX_GAP_MS),
        "{delivery:?}"
    );
    assert_role_change(&retried.value, &scene, Outgoing::Observe);
    let after = scene.topology().await;
    assert_eq!(after, retried.value.topology.topology_revision.get());
    // The saved reference of the lost submission names the same record.
    let original = second
        .restore(saved, second.operation_kinds().session_handoff)
        .unwrap()
        .wait(options())
        .await
        .unwrap();
    assert_eq!(original.snapshot.record_id, retried.snapshot.record_id);
    assert_eq!(
        original.value.topology.topology_revision,
        retried.value.topology.topology_revision
    );
    // A further replay changes nothing.
    let again = scene
        .session(&second)
        .handoff(
            input.clone(),
            Scene::commit_options("handoff-lost", &policy),
        )
        .await
        .unwrap()
        .wait(options())
        .await
        .unwrap();
    assert_eq!(again.snapshot.record_id, retried.snapshot.record_id);
    assert_eq!(scene.topology().await, after);
    // The same operation ID with a different intent is refused.
    let mut changed = input;
    changed.outgoing = Outgoing::Leave;
    assert!(scene
        .session(&second)
        .handoff(changed, Scene::commit_options("handoff-lost", &policy))
        .await
        .is_err());
    assert_eq!(scene.topology().await, after);
    assert_committed_audio(&mut legs, Outgoing::Observe, "commit-retry").await;
    let _ = second.close(options()).await;
    scene.shutdown().await;
}

/// Server restart: live state ends with the process. The committed result is
/// durable and a replay does not apply it again. Clients rejoin the Session
/// with new connections and the target, now holding the role, talks to the
/// remote again.
#[tokio::test]
async fn commit_survives_restart_as_durable_result_and_clients_rejoin() {
    let (scene, mut legs, policy) = prepared_scene().await;
    let controller = scene.client(&scene.controller).await;
    let input = scene
        .handoff_input(
            Outgoing::Observe,
            Some(CANDIDATE_CONNECTION),
            OWNER_CONNECTION,
            REMOTE_CONNECTION,
        )
        .await;
    let operation = scene
        .session(&controller)
        .handoff(
            input.clone(),
            Scene::commit_options("handoff-restart", &policy),
        )
        .await
        .unwrap();
    let saved = operation.reference_json();
    let committed = operation.wait(options()).await.unwrap();
    let after = scene.topology().await;
    let _ = controller.close(options()).await;

    let scene = scene.restart().await;
    // Every live peer of the old process has ended.
    let ((), delivery) = flow_during(
        &mut refs(&mut legs),
        REMOTE,
        &[],
        Duration::from_millis(1500),
        "commit-after-restart-old-peers",
        async {},
    )
    .await;
    assert!(
        delivery.counts.iter().all(|c| *c == 0),
        "audio crossed a server restart: {delivery:?}"
    );
    drop(legs);

    let fresh = scene.client(&scene.controller).await;
    let durable = fresh
        .restore(saved, fresh.operation_kinds().session_handoff)
        .unwrap()
        .wait(options())
        .await
        .expect("a committed handoff result survives restart");
    assert_eq!(durable.snapshot.record_id, committed.snapshot.record_id);
    assert_role_change(&durable.value, &scene, Outgoing::Observe);
    let replay = scene
        .session(&fresh)
        .handoff(input, Scene::commit_options("handoff-restart", &policy))
        .await
        .expect("replaying a committed handoff after restart returns its result")
        .wait(options())
        .await
        .unwrap();
    assert_eq!(replay.snapshot.record_id, committed.snapshot.record_id);
    assert_eq!(
        scene.topology().await,
        after,
        "replay re-applied the handoff"
    );
    let _ = fresh.close(options()).await;

    // Rejoin: remote and the new role holder offer fresh connections.
    let remote = scene.canonical(&scene.remote_media).await;
    let target = scene.canonical(&scene.target_media).await;
    let mut rejoined = scene
        .join_pair(
            remote,
            &format!("{REMOTE_CONNECTION}-rejoin"),
            target,
            &format!("{CANDIDATE_CONNECTION}-rejoin"),
        )
        .await;
    probe(&mut refs(&mut rejoined), 0, &[1], "commit-rejoined-remote").await;
    scene.shutdown().await;
}
