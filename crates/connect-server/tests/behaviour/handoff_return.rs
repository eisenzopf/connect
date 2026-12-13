//! `session.consult.return`: the owner abandons a private consultation with
//! the target and returns to the retained remote. The retained remote
//! connection is never re-offered; its audio simply comes back.
use crate::handoff_scene::*;
use connect_client::sdk::{self, Certainty, Client, OperationState};
use std::time::Duration;

const REMOTE: usize = 0;
const OWNER: usize = 1;
const TARGET: usize = 2;

fn refs(legs: &mut [Leg]) -> Vec<&mut Leg> {
    legs.iter_mut().collect()
}

struct Consultation {
    client: Client,
    operation: sdk::Operation<sdk::ConsultationResult>,
    saved: serde_json::Value,
}

/// Start a consultation between owner and target, retaining the remote.
async fn consult(scene: &Scene, legs: &mut Vec<Leg>, operation: &str) -> Consultation {
    consult_on(scene, legs, operation, OWNER_CONNECTION, REMOTE_CONNECTION, CONSULT_CONNECTION).await
}
async fn consult_on(
    scene: &Scene,
    legs: &mut Vec<Leg>,
    operation: &str,
    via: &str,
    retain: &str,
    leg: &str,
) -> Consultation {
    let client = scene.client(&scene.controller).await;
    let revision = scene.topology().await;
    let input = scene.consult_input(revision, via, retain);
    let consultation = scene
        .session(&client)
        .consult(input.clone(), mutation(operation))
        .await
        .expect("an authorized consultation is accepted");
    let saved = consultation.reference_json();
    let record = scene.register_consultation_leg(operation, revision, via, retain, leg);
    let private = scene
        .join_consultation_leg(leg, &record)
        .await
        .expect("the target joins its private consultation leg");
    legs.push(Leg::Private(private));
    // Replaying the original command (same ID and input) resumes it now that
    // its private candidate exists; it is not a second consultation.
    let consultation = scene
        .session(&client)
        .consult(input, mutation(operation))
        .await
        .expect("replaying the original consultation is accepted");
    consultation
        .wait_until_ready(options())
        .await
        .expect("the consultation becomes ready once its private leg exists");
    {
        let mut r = refs(legs);
        probe(&mut r, OWNER, &[TARGET], &format!("{operation}-private-owner")).await;
        probe(&mut r, TARGET, &[OWNER], &format!("{operation}-private-target")).await;
        probe(&mut r, REMOTE, &[], &format!("{operation}-remote-held")).await;
    }
    consultation
        .wait(options())
        .await
        .expect("the consultation completes once its private audience is live");
    Consultation {
        client,
        operation: consultation,
        saved,
    }
}

/// Audience after a return: the original call again, target gone.
async fn assert_returned(legs: &mut [Leg], label: &str) {
    let mut r = refs(legs);
    probe(&mut r, REMOTE, &[OWNER], &format!("{label}-remote")).await;
    probe(&mut r, OWNER, &[REMOTE], &format!("{label}-owner")).await;
}
/// Audience while the consultation stands.
async fn assert_consulting(legs: &mut [Leg], label: &str) {
    let mut r = refs(legs);
    probe(&mut r, OWNER, &[TARGET], &format!("{label}-private-owner")).await;
    probe(&mut r, TARGET, &[OWNER], &format!("{label}-private-target")).await;
    probe(&mut r, REMOTE, &[], &format!("{label}-remote-held")).await;
}

/// Success and media continuity: the remote comes back on its original,
/// never re-offered connection; the private leg is retired.
#[tokio::test]
async fn return_restores_retained_remote_audio_and_retires_private_leg() {
    let (scene, mut legs) = Scene::start().await;
    let c = consult(&scene, &mut legs, "return-consult").await;
    let revision = sdk::TopologyRevision::try_from(scene.topology().await).unwrap();
    let returned = c
        .operation
        .return_to_retained(revision, mutation("return-ok"))
        .await
        .unwrap()
        .wait(options())
        .await
        .expect("the return completes");
    assert_eq!(returned.snapshot.state, OperationState::Completed);
    let receipt = returned
        .value
        .consultation_return_receipt()
        .expect("a return reports its receipt");
    assert!(receipt.remote_continuing);
    assert!(receipt
        .topology
        .retired
        .iter()
        .any(|id| id.as_str() == CONSULT_CONNECTION));
    assert!(!receipt
        .topology
        .retired
        .iter()
        .any(|id| id.as_str() == REMOTE_CONNECTION));
    assert_returned(&mut legs[..2], "return-ok").await;
    // The private leg no longer hears or carries anything.
    let mut r = refs(&mut legs);
    probe(&mut r, OWNER, &[REMOTE], "return-ok-owner-not-to-target").await;
    probe(&mut r, TARGET, &[], "return-ok-target-silenced").await;
    let _ = c.client.close(options()).await;
    scene.shutdown().await;
}

/// Permission refusal: a controller without `session.consult.return` cannot
/// return; the consultation stands unchanged.
#[tokio::test]
async fn return_without_permission_is_refused_and_consultation_stands() {
    let (mut scene, mut legs) = Scene::start().await;
    let c = consult(&scene, &mut legs, "return-refused-consult").await;
    let owner = scene.owner_identity();
    let unauthorized = scene.party(&owner, grant(&["session.consult", "session.handoff"]), false);
    let client = scene.client(&unauthorized).await;
    let restored = client
        .restore(c.saved.clone(), client.operation_kinds().session_consult)
        .unwrap();
    let before = scene.topology().await;
    match restored
        .return_to_retained(
            sdk::TopologyRevision::try_from(before).unwrap(),
            mutation("return-unauthorized"),
        )
        .await
    {
        Err(e) => assert!(
            matches!(e.certainty, Certainty::Refused | Certainty::NotSubmitted),
            "refusal must be certain: {e:?}"
        ),
        Ok(op) => assert!(op.wait(options()).await.is_err(), "unauthorized return completed"),
    }
    assert_eq!(scene.topology().await, before);
    assert_consulting(&mut legs, "return-refused").await;
    let _ = client.close(options()).await;
    let _ = c.client.close(options()).await;
    scene.shutdown().await;
}

/// Revocation mid-operation: the returning credential is revoked right after
/// the return is accepted. One terminal outcome, media consistent with it,
/// and no replay by the revoked credential.
#[tokio::test]
async fn return_revoked_mid_operation_settles_consistently_and_refuses_replay() {
    let (mut scene, mut legs) = Scene::start().await;
    let c = consult(&scene, &mut legs, "return-revoked-consult").await;
    let owner = scene.owner_identity();
    let revocable = scene.party(&owner, grant(CONTROL), false);
    let client = scene.client(&revocable).await;
    let restored = client
        .restore(c.saved.clone(), client.operation_kinds().session_consult)
        .unwrap();
    let before = scene.topology().await;
    let revision = sdk::TopologyRevision::try_from(before).unwrap();
    let returning = restored
        .return_to_retained(revision, mutation("return-revoked"))
        .await
        .unwrap();
    let saved = returning.reference_json();
    scene.revoke(&revocable, "return-revoke-controller");
    let observed = c
        .client
        .restore(saved, c.client.operation_kinds().session_consult_return)
        .unwrap();
    let until = tokio::time::Instant::now() + Duration::from_secs(30);
    let outcome = loop {
        let snapshot = observed.status(options()).await.unwrap();
        if matches!(
            snapshot.state,
            OperationState::Completed | OperationState::Failed | OperationState::Cancelled
        ) {
            break snapshot.state;
        }
        assert!(
            tokio::time::Instant::now() < until,
            "revoked return never settled: {snapshot:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    eprintln!("revoked return settled as {outcome:?}");
    if outcome == OperationState::Completed {
        assert_returned(&mut legs[..2], "return-revoked-completed").await;
    } else {
        assert_eq!(scene.topology().await, before);
        assert_consulting(&mut legs, "return-revoked-refused").await;
    }
    let mut config = revocable.config.clone();
    config.endpoint = scene.address();
    if let Ok(revoked) = Client::connect(config, TENANT.parse().unwrap()).await {
        let replay = revoked
            .restore(c.saved.clone(), revoked.operation_kinds().session_consult)
            .unwrap()
            .return_to_retained(revision, mutation("return-revoked"))
            .await;
        assert!(replay.is_err(), "a revoked credential replayed the return");
        let _ = revoked.close(options()).await;
    }
    let _ = client.close(options()).await;
    let _ = c.client.close(options()).await;
    scene.shutdown().await;
}

/// Lost result: a client submits the return and disappears. A new client
/// retries the same operation ID and gets the original result; the return
/// applies once.
#[tokio::test]
async fn return_lost_result_retry_with_same_operation_id_applies_once() {
    let (scene, mut legs) = Scene::start().await;
    let c = consult(&scene, &mut legs, "return-lost-consult").await;
    let revision = sdk::TopologyRevision::try_from(scene.topology().await).unwrap();
    let lost = c
        .operation
        .return_to_retained(revision, mutation("return-lost"))
        .await
        .unwrap();
    drop(lost);
    c.client.close(options()).await.unwrap();

    let second = scene.client(&scene.controller).await;
    let consultation = second
        .restore(c.saved.clone(), second.operation_kinds().session_consult)
        .unwrap();
    let retried = consultation
        .return_to_retained(revision, mutation("return-lost"))
        .await
        .expect("the same operation ID and input is a replay")
        .wait(options())
        .await
        .unwrap();
    let after = scene.topology().await;
    let receipt = retried.value.consultation_return_receipt().unwrap();
    assert!(receipt.remote_continuing);
    assert_eq!(after, receipt.topology.topology_revision.get());
    let again = consultation
        .return_to_retained(revision, mutation("return-lost"))
        .await
        .unwrap()
        .wait(options())
        .await
        .unwrap();
    assert_eq!(again.snapshot.record_id, retried.snapshot.record_id);
    assert_eq!(scene.topology().await, after);
    // A second, different return of the same consultation does not apply.
    if let Ok(op) = consultation
        .return_to_retained(
            sdk::TopologyRevision::try_from(after).unwrap(),
            mutation("return-lost-second"),
        )
        .await
    {
        assert!(op.wait(options()).await.is_err(), "a consultation returned twice");
    }
    assert_eq!(scene.topology().await, after);
    assert_returned(&mut legs[..2], "return-retry").await;
    let _ = second.close(options()).await;
    scene.shutdown().await;
}

/// Server restart after a completed return: the result is durable, a replay
/// does not apply it again, and the clients rejoin the call.
#[tokio::test]
async fn return_result_survives_restart_and_clients_rejoin() {
    let (scene, mut legs) = Scene::start().await;
    let c = consult(&scene, &mut legs, "return-restart-consult").await;
    let revision = sdk::TopologyRevision::try_from(scene.topology().await).unwrap();
    let op = c
        .operation
        .return_to_retained(revision, mutation("return-restart"))
        .await
        .unwrap();
    let saved = op.reference_json();
    let done = op.wait(options()).await.unwrap();
    let after = scene.topology().await;
    let _ = c.client.close(options()).await;
    let scene = scene.restart().await;
    drop(legs);
    let fresh = scene.client(&scene.controller).await;
    let durable = fresh
        .restore(saved, fresh.operation_kinds().session_consult_return)
        .unwrap()
        .wait(options())
        .await
        .expect("a completed return survives restart");
    assert_eq!(durable.snapshot.record_id, done.snapshot.record_id);
    let replay = fresh
        .restore(c.saved.clone(), fresh.operation_kinds().session_consult)
        .unwrap()
        .return_to_retained(revision, mutation("return-restart"))
        .await
        .expect("replaying a completed return after restart returns its result")
        .wait(options())
        .await
        .unwrap();
    assert_eq!(replay.snapshot.record_id, done.snapshot.record_id);
    assert_eq!(scene.topology().await, after, "replay re-applied the return");
    let _ = fresh.close(options()).await;
    let remote = scene.canonical(&scene.remote_media).await;
    let owner = scene.canonical(&scene.owner_media).await;
    scene
        .join_pair(
            remote,
            &format!("{REMOTE_CONNECTION}-rejoin"),
            owner,
            &format!("{OWNER_CONNECTION}-rejoin"),
        )
        .await;
    scene.shutdown().await;
}

/// Server restart while the consultation stands: the private audience is
/// live state and ends with the process. A return must still reach a
/// terminal outcome promptly (never hang), and the clients rejoin the call.
#[tokio::test]
async fn return_after_restart_during_consultation_settles_and_clients_rejoin() {
    let (scene, mut legs) = Scene::start().await;
    let c = consult(&scene, &mut legs, "return-pending-consult").await;
    let _ = c.client.close(options()).await;
    let scene = scene.restart().await;
    drop(legs);
    let fresh = scene.client(&scene.controller).await;
    let consultation = fresh
        .restore(c.saved.clone(), fresh.operation_kinds().session_consult)
        .unwrap();
    let revision = sdk::TopologyRevision::try_from(scene.topology().await).unwrap();
    let settled = tokio::time::timeout(Duration::from_secs(30), async {
        match consultation
            .return_to_retained(revision, mutation("return-after-restart"))
            .await
        {
            Err(e) => {
                eprintln!("return after restart refused: {e:?}");
                None
            }
            Ok(op) => Some(op.wait(options()).await.map(|c| c.snapshot.state)),
        }
    })
    .await
    .expect("a return after restart must settle, not hang");
    eprintln!("return after restart: {settled:?}");
    let _ = fresh.close(options()).await;
    let remote = scene.canonical(&scene.remote_media).await;
    let owner = scene.canonical(&scene.owner_media).await;
    scene
        .join_pair(
            remote,
            &format!("{REMOTE_CONNECTION}-rejoin"),
            owner,
            &format!("{OWNER_CONNECTION}-rejoin"),
        )
        .await;
    scene.shutdown().await;
}
