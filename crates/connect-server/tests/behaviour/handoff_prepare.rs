//! Handoff preparation: the target opens its own muted, isolated candidate
//! with its own `session.handoff` grant, before anyone commits a handoff.
use crate::handoff_scene::*;
use connect_client::sdk::{OperationState, Outgoing};
use std::time::Duration;

const REMOTE: usize = 0;
const OWNER: usize = 1;
const TARGET: usize = 2;
const MAX_GAP_MS: u128 = 200;

fn refs(legs: &mut [Leg]) -> Vec<&mut Leg> {
    legs.iter_mut().collect()
}

/// The original call is intact and the target is isolated both ways.
async fn assert_isolated(legs: &mut [Leg], label: &str) {
    let mut r = refs(legs);
    probe(&mut r, REMOTE, &[OWNER], &format!("{label}-remote")).await;
    probe(&mut r, OWNER, &[REMOTE], &format!("{label}-owner")).await;
    if r.len() > TARGET {
        probe(&mut r, TARGET, &[], &format!("{label}-target")).await;
    }
}

/// Commit to `candidate` and prove the target now talks with the remote.
async fn commit_and_hear(scene: &Scene, legs: &mut [Leg], candidate: &str, policy: &str, op: &str) {
    let controller = scene.client(&scene.controller).await;
    let input = scene
        .handoff_input(
            Outgoing::Observe,
            Some(candidate),
            OWNER_CONNECTION,
            REMOTE_CONNECTION,
        )
        .await;
    let done = scene
        .session(&controller)
        .handoff(input, Scene::commit_options(op, policy))
        .await
        .unwrap()
        .wait(options())
        .await
        .expect("handoff to the prepared target commits");
    assert_eq!(done.snapshot.state, OperationState::Completed);
    let mut r = refs(legs);
    probe(&mut r, REMOTE, &[OWNER, TARGET], &format!("{op}-remote")).await;
    probe(&mut r, TARGET, &[REMOTE, OWNER], &format!("{op}-target")).await;
    let _ = controller.close(options()).await;
}

/// Success and media continuity: preparing a candidate does not disturb the
/// established call, changes no Session topology, and the candidate is muted
/// and closed until a commit.
#[tokio::test]
async fn prepare_creates_muted_isolated_candidate_without_disturbing_the_call() {
    let (scene, mut legs) = Scene::start().await;
    let before = scene.topology().await;
    let (prepared, delivery) = flow_during(
        &mut refs(&mut legs),
        REMOTE,
        &[OWNER],
        Duration::from_secs(2),
        "prepare-remote-during-preparation",
        scene.prepare_target(&scene.target_media, CANDIDATE_CONNECTION, "prepare-ok"),
    )
    .await;
    let prepared = prepared.expect("an authorized target prepares its own candidate");
    assert!(
        delivery.max_gap_ms.is_some_and(|gap| gap <= MAX_GAP_MS),
        "preparation disturbed established audio: {delivery:?}"
    );
    assert_eq!(prepared.connection_id(), CANDIDATE_CONNECTION);
    assert!(!prepared.policy_record_id().is_empty());
    assert_eq!(
        scene.topology().await,
        before,
        "preparation must not change the Session topology"
    );
    let policy = prepared.policy_record_id().to_owned();
    legs.push(Leg::Prepared(prepared));
    assert_isolated(&mut legs, "prepare-ok").await;
    commit_and_hear(
        &scene,
        &mut legs,
        CANDIDATE_CONNECTION,
        &policy,
        "prepare-ok-commit",
    )
    .await;
    scene.shutdown().await;
}

/// Permission refusal: the target's own credential lacks `session.handoff`.
/// No candidate is created and the call is untouched.
#[tokio::test]
async fn prepare_without_target_handoff_permission_is_refused() {
    let (mut scene, mut legs) = Scene::start().await;
    let target = scene.target_identity.clone();
    let unauthorized = scene.party(&target, grant(&[]), true);
    let (refused, delivery) = flow_during(
        &mut refs(&mut legs),
        REMOTE,
        &[OWNER],
        Duration::from_secs(2),
        "prepare-refused-remote",
        scene.prepare_target(&unauthorized, "prepare-refused-voice", "prepare-refused"),
    )
    .await;
    assert!(
        refused.is_err(),
        "preparation without session.handoff succeeded"
    );
    assert!(
        delivery.max_gap_ms.is_some_and(|gap| gap <= MAX_GAP_MS),
        "{delivery:?}"
    );
    assert!(
        !matches!(scene.connection_state("prepare-refused-voice").await.as_deref(), Some(s) if s != "retired"),
        "a refused preparation left a live connection"
    );
    assert_isolated(&mut legs, "prepare-refused").await;
    // The caller's broad control grant cannot lend the target permission
    // either: a commit naming the never-created candidate does not complete.
    let controller = scene.client(&scene.controller).await;
    let input = scene
        .handoff_input(
            Outgoing::Observe,
            Some("prepare-refused-voice"),
            OWNER_CONNECTION,
            REMOTE_CONNECTION,
        )
        .await;
    let before = input.expected_topology_revision.get();
    if let Ok(op) = scene
        .session(&controller)
        .handoff(
            input,
            Scene::commit_options("prepare-refused-commit", "none"),
        )
        .await
    {
        assert!(op.wait(options()).await.is_err());
    }
    assert_eq!(scene.topology().await, before);
    assert_isolated(&mut legs, "prepare-refused-after-commit").await;
    let _ = controller.close(options()).await;
    scene.shutdown().await;
}

/// Revocation mid-operation: the target's credential is revoked while its
/// candidate is prepared and the handoff is not yet committed. The candidate
/// ends, a commit naming it does not complete, and the call is undisturbed.
#[tokio::test]
async fn prepare_revoked_before_commit_ends_candidate_and_blocks_commit() {
    let (mut scene, mut legs) = Scene::start().await;
    let target = scene.target_identity.clone();
    let revocable = scene.party(&target, grant(&["session.handoff"]), true);
    let prepared = scene
        .prepare_target(&revocable, CANDIDATE_CONNECTION, "prepare-revoked")
        .await
        .unwrap();
    let policy = prepared.policy_record_id().to_owned();
    legs.push(Leg::Prepared(prepared));
    let ((), delivery) = flow_during(
        &mut refs(&mut legs),
        REMOTE,
        &[OWNER],
        Duration::from_secs(3),
        "prepare-revoked-remote",
        async { scene.revoke(&revocable, "prepare-revoke-target") },
    )
    .await;
    assert!(
        delivery.max_gap_ms.is_some_and(|gap| gap <= MAX_GAP_MS),
        "revoking the target disturbed the call: {delivery:?}"
    );
    assert_eq!(delivery.counts[TARGET], 0);
    let controller = scene.client(&scene.controller).await;
    let input = scene
        .handoff_input(
            Outgoing::Observe,
            Some(CANDIDATE_CONNECTION),
            OWNER_CONNECTION,
            REMOTE_CONNECTION,
        )
        .await;
    let before = input.expected_topology_revision.get();
    if let Ok(op) = scene
        .session(&controller)
        .handoff(
            input,
            Scene::commit_options("prepare-revoked-commit", &policy),
        )
        .await
    {
        assert!(
            op.wait(options()).await.is_err(),
            "a handoff committed to a revoked target's candidate"
        );
    }
    assert_eq!(scene.topology().await, before);
    assert_isolated(&mut legs, "prepare-revoked-after-commit").await;
    let _ = controller.close(options()).await;
    scene.shutdown().await;
}

/// Lost result: the first preparing peer disappears after submitting. A new
/// peer retries the same operation ID for the same connection. The retry may
/// return the original preparation or be refused, but it must never create a
/// second, different candidate; a handoff then commits exactly once.
#[tokio::test]
async fn prepare_lost_result_retry_with_same_operation_id_never_duplicates_candidate() {
    let (scene, mut legs) = Scene::start().await;
    let first = scene
        .prepare_target(&scene.target_media, CANDIDATE_CONNECTION, "prepare-lost")
        .await
        .unwrap();
    let original = first.policy_record_id().to_owned();
    first.close();
    drop(first);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let retry = scene
        .prepare_target(&scene.target_media, CANDIDATE_CONNECTION, "prepare-lost")
        .await;
    let (candidate, policy, leg) = match retry {
        Ok(again) => {
            assert_eq!(
                again.policy_record_id(),
                original,
                "a same-ID retry created a different candidate"
            );
            (CANDIDATE_CONNECTION.to_owned(), original.clone(), again)
        }
        Err(e) => {
            eprintln!("same-ID preparation retry refused: {e:?}");
            let fresh = format!("{CANDIDATE_CONNECTION}-fresh");
            let again = scene
                .prepare_target(&scene.target_media, &fresh, "prepare-lost-fresh")
                .await
                .expect("a fresh preparation after a lost one succeeds");
            assert_ne!(again.policy_record_id(), original);
            let policy = again.policy_record_id().to_owned();
            (fresh, policy, again)
        }
    };
    legs.push(Leg::Prepared(leg));
    assert_isolated(&mut legs, "prepare-retry").await;
    commit_and_hear(
        &scene,
        &mut legs,
        &candidate,
        &policy,
        "prepare-retry-commit",
    )
    .await;
    scene.shutdown().await;
}

/// Server restart: a prepared candidate is live state and ends with the
/// process; a commit naming it does not complete. Clients rejoin, the target
/// prepares again, and the handoff commits.
#[tokio::test]
async fn prepare_does_not_survive_restart_and_target_prepares_again_after_rejoin() {
    let (scene, mut legs) = Scene::start().await;
    let prepared = scene
        .prepare_target(&scene.target_media, CANDIDATE_CONNECTION, "prepare-restart")
        .await
        .unwrap();
    let stale_policy = prepared.policy_record_id().to_owned();
    legs.push(Leg::Prepared(prepared));
    let scene = scene.restart().await;
    let ((), delivery) = flow_during(
        &mut refs(&mut legs),
        REMOTE,
        &[],
        Duration::from_millis(1500),
        "prepare-after-restart-old-peers",
        async {},
    )
    .await;
    assert!(delivery.counts.iter().all(|c| *c == 0), "{delivery:?}");
    drop(legs);

    // Rejoin the call on fresh connections.
    let remote = scene.canonical(&scene.remote_media).await;
    let owner = scene.canonical(&scene.owner_media).await;
    let remote_id = format!("{REMOTE_CONNECTION}-rejoin");
    let owner_id = format!("{OWNER_CONNECTION}-rejoin");
    let mut legs = scene.join_pair(remote, &remote_id, owner, &owner_id).await;

    // The stale candidate cannot be committed.
    let controller = scene.client(&scene.controller).await;
    let stale = scene
        .handoff_input(
            Outgoing::Observe,
            Some(CANDIDATE_CONNECTION),
            &owner_id,
            &remote_id,
        )
        .await;
    let before = stale.expected_topology_revision.get();
    if let Ok(op) = scene
        .session(&controller)
        .handoff(
            stale,
            Scene::commit_options("prepare-restart-stale", &stale_policy),
        )
        .await
    {
        assert!(
            op.wait(options()).await.is_err(),
            "committed a pre-restart candidate"
        );
    }
    assert_eq!(scene.topology().await, before);

    // A fresh preparation and commit work after rejoin.
    let fresh = format!("{CANDIDATE_CONNECTION}-after-restart");
    let prepared = scene
        .prepare_target(&scene.target_media, &fresh, "prepare-after-restart")
        .await
        .expect("the target prepares again after restart");
    let policy = prepared.policy_record_id().to_owned();
    legs.push(Leg::Prepared(prepared));
    {
        let mut r = refs(&mut legs);
        probe(&mut r, REMOTE, &[OWNER], "prepare-rejoined-remote").await;
        probe(&mut r, TARGET, &[], "prepare-rejoined-target-isolated").await;
    }
    let input = scene
        .handoff_input(Outgoing::Observe, Some(&fresh), &owner_id, &remote_id)
        .await;
    scene
        .session(&controller)
        .handoff(
            input,
            Scene::commit_options("prepare-after-restart-commit", &policy),
        )
        .await
        .unwrap()
        .wait(options())
        .await
        .expect("handoff after rejoin commits");
    {
        let mut r = refs(&mut legs);
        probe(
            &mut r,
            REMOTE,
            &[OWNER, TARGET],
            "prepare-after-restart-remote",
        )
        .await;
        probe(
            &mut r,
            TARGET,
            &[REMOTE, OWNER],
            "prepare-after-restart-target",
        )
        .await;
    }
    let _ = controller.close(options()).await;
    scene.shutdown().await;
}
