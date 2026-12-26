//! Native retirement before Session sealing, before the writer pins the
//! target, or after the pin. Only the third case may publish Ready.
use super::*;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};

#[tokio::test]
async fn production_native_retirement_between_observation_and_publication_never_emits_ready() {
    exercise_replacement_with_av_control(
        true,
        true,
        false,
        true,
        false,
        None,
        false,
        Some((false, false, false)),
        false,
        false,
        ActivationAudit::RetireAtPublication,
    )
    .await;
}

#[tokio::test]
async fn production_native_retirement_after_seal_before_append_never_emits_ready() {
    exercise_replacement_with_av_control(
        true,
        true,
        false,
        true,
        false,
        None,
        false,
        Some((false, false, false)),
        false,
        false,
        ActivationAudit::RetireBeforeAppend,
    )
    .await;
}

#[tokio::test]
async fn production_native_retirement_during_publication_orders_ready_before_retired_without_replay(
) {
    exercise_replacement_with_av_control(
        true,
        true,
        false,
        true,
        false,
        None,
        false,
        Some((false, false, false)),
        false,
        false,
        ActivationAudit::RetireDuringPublication,
    )
    .await;
}

pub(in super::super) fn arm(
    f: &Fixture,
    record: &str,
    runtime: &str,
    audit: ActivationAudit,
) -> Arc<AtomicBool> {
    // The runtime ID was independently derived from the signed admission.
    let service = &f.server.service;
    match audit {
        ActivationAudit::RetireAtPublication => {
            service.retire_canonical_replacement_at_publication_once_for_test(record, runtime)
        }
        ActivationAudit::RetireBeforeAppend => {
            service.retire_canonical_replacement_before_append_once_for_test(record, runtime)
        }
        ActivationAudit::RetireDuringPublication => {
            service.retire_canonical_replacement_during_publication_once_for_test(record, runtime)
        }
        _ => panic!("expected a publication retirement fixture"),
    }
    .unwrap()
}

pub(in super::super) async fn verify(
    f: &Fixture,
    credential: &str,
    command: &TransitionCommand,
    candidate: &str,
    prepared: &OperationRecord,
    controller: &mut CanonicalHttpClient,
    peers: &mut [Peer],
    armed: Arc<AtomicBool>,
    before: super::pre_core::Originals,
) {
    let stopped = operation_watch::observe(
        f,
        credential,
        &command.operation_id,
        operation_watch::Need::Completed,
        Duration::from_secs(10),
    )
    .await;
    assert!(
        !armed.load(Ordering::Acquire),
        "exact publication interleaving not reached"
    );
    completed_movement(f, credential, prepared, &stopped);
    super::stopped_without_ready(f, candidate, &stopped);
    let steps = movement_steps(f, &command.operation_id);
    super::settled(f, &command.operation_id, 1).await;
    before.verify(f, true, false);
    peers[1].live = false;
    peers[2].live = false;
    probe(
        peers,
        0,
        &[],
        "publication-retirement-retains-original-remote",
    )
    .await;
    controller.transition(command.clone()).await.unwrap();
    let repeated = status(f, credential, &command.operation_id).await;
    assert_eq!(repeated, stopped);
    assert_eq!(movement_steps(f, &command.operation_id), steps);
    super::stopped_without_ready(f, candidate, &repeated);
    super::settled(f, &command.operation_id, 1).await;
    before.verify(f, true, false);
}

/// Cancellation starts inside Core's actual publication boundary. The
/// callback still owns the installed ports until it seals Ready. Ordinary
/// shutdown comes afterward and cannot rewrite that immutable result.
pub(in super::super) async fn verify_during(
    f: &Fixture,
    credential: &str,
    command: &TransitionCommand,
    candidate: &str,
    prepared: &OperationRecord,
    controller: &mut CanonicalHttpClient,
    peers: &mut [Peer],
    armed: Arc<AtomicBool>,
    before: super::pre_core::Originals,
) {
    let done = operation_watch::observe(
        f,
        credential,
        &command.operation_id,
        operation_watch::Need::Completed,
        Duration::from_secs(10),
    )
    .await;
    assert!(!armed.load(Ordering::Acquire), "overlap hook not reached");
    completed_movement(f, credential, prepared, &done);
    let steps = movement_steps(f, &command.operation_id);
    let result = done.result.as_ref().unwrap();
    assert_eq!(result["activation_state"], "ready");
    assert_eq!(result["readiness"], result["physical_readiness"]);
    assert_eq!(result["generation"], 2);
    assert_eq!(result["connection_id"], candidate);
    assert_eq!(result["retired_connection_ids"], json!(["codec-target"]));
    let ready = f
        .server
        .store
        .held_origin_for_test("native-session", candidate)
        .unwrap();
    assert_eq!(ready.offer_record_id(), done.record_id);
    assert_eq!(ready.generation(), 2);
    assert_eq!(ready.runtime_connection_id(), before.target);
    assert_eq!(ready.runtime_successor_current(), Some(true));
    super::settled(f, &command.operation_id, 2).await;
    before.verify(f, true, true);
    peers[1].live = false;
    peers[2].live = false;
    peers[2].client.close();
    super::settled(f, &command.operation_id, 1).await;
    operation_watch::checkpoint(
        f,
        &command.operation_id,
        tokio::time::Instant::now() + Duration::from_secs(10),
        || (ready.runtime_successor_current() == Some(false)).then_some(()),
    )
    .await;
    super::absent(f, candidate);
    before.verify(f, true, false);
    // The signed Finish owns Ready. Retirement must reach the existing
    // lifecycle journal even if cancellation prevented every new packet.
    // Neither a missing retirement nor a second Ready can satisfy this cut.
    let history = operation_watch::checkpoint(
        f,
        &command.operation_id,
        tokio::time::Instant::now() + Duration::from_secs(10),
        || {
            let rows = super::publication_history(f, candidate, &done.record_id);
            (rows.len() >= 2).then_some(rows)
        },
    )
    .await;
    assert_eq!(history.len(), 2, "{history:?}");
    assert_eq!(history[0], (steps[8].seq, result.clone()));
    assert!(history[0].0 < history[1].0);
    let retired = &history[1].1;
    assert_eq!(retired["state"], "retired");
    for field in [
        "connection_id",
        "generation",
        "membership_epoch",
        "participant_id",
        "replaces",
    ] {
        assert_eq!(retired[field], result[field]);
    }
    controller.transition(command.clone()).await.unwrap();
    let replay = status(f, credential, &command.operation_id).await;
    assert_eq!(replay, done);
    assert_eq!(movement_steps(f, &command.operation_id), steps);
    assert_eq!(
        super::publication_history(f, candidate, &done.record_id),
        history
    );
    super::absent(f, candidate);
    super::settled(f, &command.operation_id, 1).await;
    before.verify(f, true, false);
}
