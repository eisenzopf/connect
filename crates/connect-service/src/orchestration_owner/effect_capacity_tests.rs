//! Exercise the default profile using installation, tenant and owner reservations.
use super::{
    effects::{EffectOutcome, EffectTicket, OriginalEffect},
    ControlOwners, ConversationOwner, OwnerError,
};
use connect_orchestration::{Effect, EffectOutcomeKind};
use std::{sync::Arc, time::Duration};
use tokio::{sync::oneshot, time::Instant};

#[test]
fn installation_caps_all_effect_classes_at_256_with_space_for_withdrawal() {
    let owners = ControlOwners::isolated();
    let mut held = Vec::new();
    // Spread reservations across owners and tenants so only the installation
    // limit can stop the next request.
    for n in 0..252 {
        let tenant = format!("tenant-{}", n % 12);
        let conversation = format!("conversation-{}", n % 24);
        let owner = owners.conversation(&tenant, &conversation).unwrap();
        held.push(
            owner
                .effect(Effect::CoreCompareAndPublishOriginal, false)
                .unwrap(),
        );
    }
    let spare = owners
        .conversation("tenant-spare", "conversation-spare")
        .unwrap();
    assert!(matches!(
        spare.effect(Effect::CoreCompareAndPublishOriginal, false),
        Err(OwnerError::Capacity)
    ));
    for _ in 0..4 {
        held.push(spare.effect(Effect::AuthorityFenceSession, true).unwrap());
    }
    assert_eq!(held.len(), 256);
    assert!(matches!(
        spare.effect(Effect::AuthorityFenceConnection, true),
        Err(OwnerError::Capacity)
    ));
    drop(held.pop());
    assert!(spare.effect(Effect::AuthorityFenceConnection, true).is_ok());
    drop(held);
    assert!(spare
        .effect(Effect::CoreCompareAndPublishOriginal, false)
        .is_ok());
}

fn reserve_blocking_upload(
    owner: &Arc<ConversationOwner>,
    record: &str,
) -> (
    EffectTicket,
    oneshot::Receiver<()>,
    std::sync::mpsc::Sender<()>,
) {
    let (start, entered) = oneshot::channel();
    let (release, held) = std::sync::mpsc::channel();
    let ticket = owner
        .effect(Effect::BulkVerifyReservedGeneration, false)
        .unwrap()
        .dispatch_blocking(
            OriginalEffect::new(record, "digest", "attempt"),
            Instant::now() + Duration::from_secs(10),
            move |_| {
                start.send(()).unwrap();
                held.recv_timeout(Duration::from_secs(5)).unwrap();
                EffectOutcome::Applied("digest-witness".into())
            },
        );
    (ticket, entered, release)
}

#[tokio::test]
async fn eight_bulk_reservations_share_two_physical_workers_with_one_per_tenant() {
    let owners = ControlOwners::isolated();
    let a = owners.conversation("a", "one").unwrap();
    let b = owners.conversation("b", "one").unwrap();
    let (first, a_entered, release_a) = reserve_blocking_upload(&a, "a");
    a_entered.await.unwrap();
    // An earlier queued transfer from a must leave the second worker for b.
    let (queued, mut queued_entry, release_queued) = reserve_blocking_upload(&a, "a2");
    let (second, b_entered, release_b) = reserve_blocking_upload(&b, "b");
    b_entered.await.unwrap();
    assert_eq!(a.pool.budget.bulk_workers().available_permits(), 0);
    assert_eq!(a.tenant.budget.bulk_workers().available_permits(), 0);
    assert_eq!(b.tenant.budget.bulk_workers().available_permits(), 0);
    let mut reserved = Vec::new();
    for _ in 0..3 {
        reserved.push(a.effect(Effect::BulkAppendOwnedChunk, false).unwrap());
    }
    assert!(matches!(
        a.effect(Effect::BulkAppendOwnedChunk, false),
        Err(OwnerError::Capacity)
    ));
    for _ in 0..2 {
        reserved.push(a.effect(Effect::BulkDiscardOwnedGeneration, true).unwrap());
    }
    assert!(matches!(
        a.effect(Effect::BulkDiscardOwnedGeneration, true),
        Err(OwnerError::Capacity)
    ));
    assert!(a.effect(Effect::AuthorityFenceArtifact, true).is_ok());

    // Cancellation after physical entry returns Unknown and keeps the worker
    // slot until the original blocking call actually finishes.
    first.cancel();
    assert_eq!(
        first.completion().await.outcome.kind(),
        EffectOutcomeKind::Unknown
    );
    drop(first);
    assert_eq!(a.tenant.budget.bulk_workers().available_permits(), 0);
    assert!(matches!(
        queued_entry.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));
    release_a.send(()).unwrap();
    queued_entry.await.unwrap();
    release_queued.send(()).unwrap();
    release_b.send(()).unwrap();
    assert_eq!(
        queued.completion().await.outcome.kind(),
        EffectOutcomeKind::Applied
    );
    assert_eq!(
        second.completion().await.outcome.kind(),
        EffectOutcomeKind::Applied
    );
    assert_eq!(a.pool.budget.bulk_workers().available_permits(), 2);
    assert_eq!(a.tenant.budget.bulk_workers().available_permits(), 1);
    assert_eq!(b.tenant.budget.bulk_workers().available_permits(), 1);
}
