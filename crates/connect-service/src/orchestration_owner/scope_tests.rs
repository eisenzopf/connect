use super::*;
use connect_orchestration::Value;
use std::time::Duration;
use tokio::sync::oneshot;

fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(30)
}
fn session_state() -> State {
    production_model()
        .state_with([("Session.engagement".into(), "active".into())].into())
        .unwrap()
}
fn session(id: &str) -> Footprint {
    Footprint::new().write("Session.engagement", id)
}
fn close_args() -> Values {
    [("custody".into(), Value::Token("original".into()))].into()
}
fn close_effects(record: &str) -> Vec<(Effect, OriginalEffect)> {
    [Effect::AuthorityFenceSession, Effect::ExecutorJoinSession]
        .map(|e| (e, OriginalEffect::new(record, e.id(), "attempt-1")))
        .to_vec()
}
async fn applied(_: Effect, original: OriginalEffect) -> EffectOutcome {
    EffectOutcome::Applied(original.effect_id().into())
}

#[test]
fn tenant_and_process_owner_limits_preserve_distinct_live_owners() {
    let registry = ControlOwners::isolated();
    let mut held = Vec::new();
    for t in 0..4 {
        for c in 0..64 {
            held.push(
                registry
                    .conversation(&format!("t{t}"), &format!("c{c}"))
                    .unwrap(),
            );
        }
        assert!(matches!(
            registry.conversation(&format!("t{t}"), "extra"),
            Err(OwnerError::Capacity)
        ));
    }
    assert!(!Arc::ptr_eq(&held[0], &held[64]));
    assert!(matches!(
        registry.conversation("fifth", "c0"),
        Err(OwnerError::Capacity)
    ));
    held.pop();
    assert!(registry.conversation("fifth", "c0").is_ok());
    assert_eq!(
        held[0].ordinary_turns.available_permits(),
        capacity::MAILBOX
    );
}

#[test]
fn scope_slots_include_original_native_handoffs_and_keep_fence_headroom() {
    let registry = ControlOwners::isolated();
    let normal = Effect::CoreCompareAndPublishOriginal;
    let a = registry.conversation("t", "a").unwrap();
    let b = registry.conversation("t", "b").unwrap();
    let c = registry.conversation("t", "c").unwrap();
    let other = registry.conversation("other", "c").unwrap();
    let mut held = Vec::new();
    for owner in [&a, &b] {
        for _ in 0..28 {
            held.push(owner.effect(normal, false).unwrap());
        }
    }
    assert!(matches!(
        registry.try_reserve_handoff("t", "a", "op"),
        Err(OwnerError::Capacity)
    ));
    for _ in 0..4 {
        held.push(c.effect(normal, false).unwrap());
    }
    assert!(matches!(
        registry.try_reserve_handoff("t", "c", "op"),
        Err(OwnerError::Capacity)
    ));
    for _ in 0..4 {
        held.push(a.effect(Effect::AuthorityFenceSession, true).unwrap());
    }
    assert!(a.effect(Effect::AuthorityFenceSession, true).is_err());
    assert!(c.effect(Effect::AuthorityFenceSession, true).is_err());
    assert!(other.effect(normal, false).is_ok());
    drop(held);
    assert!(registry.try_reserve_handoff("t", "a", "op").is_ok());
}

#[test]
fn session_handoff_custody_is_scoped_by_incarnation_with_shared_tenant_limits() {
    let registry = ControlOwners::isolated();
    let reserve = |session, incarnation| {
        registry.try_reserve_session_handoff("tenant", "conversation", session, incarnation, "op")
    };
    let mut held = Vec::new();
    while let Ok(permit) = reserve("one", "first") {
        held.push(permit);
    }
    assert_eq!(held.len(), 16);
    assert!(matches!(
        registry.try_reserve_session_handoff("tenant", "wrong-conversation", "one", "first", "op"),
        Err(OwnerError::Stale)
    ));
    assert!(matches!(reserve("one", "first"), Err(OwnerError::Capacity)));
    held.push(reserve("second-session", "other").unwrap());
    held.push(reserve("one", "second-incarnation").unwrap());
    held.push(
        registry
            .try_reserve_handoff("tenant", "conversation", "other-op")
            .unwrap(),
    );
    assert!(matches!(reserve("one", ""), Err(OwnerError::InvalidScope)));
    while let Ok(permit) = reserve("second-session", "other") {
        held.push(permit);
    }
    while let Ok(permit) = reserve("one", "second-incarnation") {
        held.push(permit);
    }
    assert_eq!(held.len(), 33);
    assert!(matches!(
        reserve("third", "fresh"),
        Err(OwnerError::Capacity)
    ));
    drop(held);
    assert!(reserve("one", "first").is_ok());
}

#[tokio::test]
async fn await_snapshot_without_blocking_and_refuse_if_the_same_resource_changed() {
    let registry = ControlOwners::isolated();
    let owner = registry.conversation("tenant", "conversation").unwrap();
    let suspended = owner.clone();
    let (entered, started) = oneshot::channel();
    let (release, held) = oneshot::channel();
    let pending = tokio::spawn(async move {
        suspended
            .reserve_resolved("delayed", session("s"), deadline(), || async {
                entered.send(()).unwrap();
                held.await.unwrap();
                Ok(session_state())
            })
            .await
    });
    started.await.unwrap();
    let live = owner
        .reserve("existing", session("s"), session_state(), deadline())
        .await
        .unwrap();
    let result = live
        .turn(
            EventId::parse("shutdown").unwrap(),
            &close_args(),
            &close_args(),
            &close_effects("existing"),
            applied,
        )
        .await
        .unwrap();
    assert_eq!(
        result.decision.state.get("Session.engagement"),
        Some("ending")
    );
    release.send(()).unwrap();
    assert!(matches!(pending.await.unwrap(), Err(OwnerError::Stale)));
    for ticket in result.tickets {
        live.settle(&ticket).await.unwrap();
    }
}

#[tokio::test]
async fn shutdown_after_original_deadline_can_still_fence_and_join() {
    let registry = ControlOwners::isolated();
    let owner = registry.conversation("t", "c").unwrap();
    let record = owner
        .reserve("op", session("s"), session_state(), deadline())
        .await
        .unwrap();
    {
        let mut state = owner.inner.lock().await;
        record.record(&mut state).unwrap().deadline = Instant::now() - Duration::from_secs(1);
    }
    let output = record
        .turn(
            EventId::parse("shutdown").unwrap(),
            &close_args(),
            &close_args(),
            &close_effects("op"),
            applied,
        )
        .await
        .unwrap();
    for ticket in output.tickets {
        assert!(matches!(
            record.settle(&ticket).await.unwrap().outcome,
            EffectOutcome::Applied(_)
        ));
    }
}

#[tokio::test]
async fn outbox_is_bounded_by_owner_tenant_and_process_before_any_worker_runs() {
    let registry = ControlOwners::isolated();
    let mut live = Vec::new();
    let reserve = async |owner: Arc<ConversationOwner>, id: String| {
        owner
            .reserve(
                &id,
                Footprint::new().write("Operation.notice", &id),
                production_model().initial_state(),
                deadline(),
            )
            .await
    };
    for t in 0..4 {
        let tenant = format!("t{t}");
        for c in 0..2 {
            let owner = registry.conversation(&tenant, &format!("c{c}")).unwrap();
            for i in 0..16 {
                live.push(reserve(owner.clone(), format!("n{i}")).await.unwrap());
            }
            assert!(matches!(
                reserve(owner, "extra".into()).await,
                Err(OwnerError::Capacity)
            ));
        }
        assert!(matches!(
            reserve(
                registry.conversation(&tenant, "c2").unwrap(),
                "extra".into()
            )
            .await,
            Err(OwnerError::Capacity)
        ));
    }
    let spare = registry.conversation("t4", "c0").unwrap();
    assert!(matches!(
        reserve(spare.clone(), "extra".into()).await,
        Err(OwnerError::Capacity)
    ));
    live.pop().unwrap().finish().await.unwrap();
    reserve(spare, "extra".into()).await.unwrap();
}

#[tokio::test]
async fn drain_wakes_snapshot_and_original_worker_but_preserves_scoped_fence() {
    let registry = ControlOwners::isolated();
    let owner = registry.conversation("t", "c").unwrap();
    let record = owner
        .reserve("ending", session("s"), session_state(), deadline())
        .await
        .unwrap();
    let snapshot_owner = owner.clone();
    let (entered, started) = oneshot::channel();
    let hydrating = tokio::spawn(async move {
        snapshot_owner
            .reserve_resolved("pending", session("other"), deadline(), || async {
                entered.send(()).unwrap();
                std::future::pending().await
            })
            .await
    });
    started.await.unwrap();
    let (worker_entered, worker_started) = oneshot::channel();
    let held = owner
        .effect(Effect::CoreCompareAndPublishOriginal, false)
        .unwrap()
        .dispatch(
            OriginalEffect::new("original", "cut", "a"),
            deadline(),
            move |_| async move {
                worker_entered.send(()).unwrap();
                std::future::pending().await
            },
        );
    worker_started.await.unwrap();
    registry.begin_shutdown();
    registry.begin_shutdown();
    assert!(matches!(
        hydrating.await.unwrap(),
        Err(OwnerError::ShuttingDown)
    ));
    assert!(matches!(
        held.completion().await.outcome,
        EffectOutcome::Unknown(_)
    ));
    assert!(registry.try_reserve_handoff("t", "c", "fresh").is_err());
    let output = record
        .turn(
            EventId::parse("shutdown").unwrap(),
            &close_args(),
            &close_args(),
            &close_effects("ending"),
            applied,
        )
        .await
        .unwrap();
    for ticket in output.tickets {
        assert!(matches!(
            record.settle(&ticket).await.unwrap().outcome,
            EffectOutcome::Applied(_)
        ));
    }
}

#[tokio::test]
async fn changed_attempt_cannot_reissue_an_existing_effect_id() {
    let registry = ControlOwners::isolated();
    let owner = registry.conversation("t", "c").unwrap();
    let initial = production_model()
        .state_with([("Artifact.content".into(), "ready".into())].into())
        .unwrap();
    let record = owner
        .reserve(
            "change",
            Footprint::new().write("Artifact.content", "file"),
            initial,
            deadline(),
        )
        .await
        .unwrap();
    let args = [("revision".into(), Value::U64(1))].into();
    let facts = [
        ("revision".into(), Value::U64(1)),
        ("currentAuthority".into(), Value::Bool(true)),
    ]
    .into();
    let event = EventId::parse("file-share-change").unwrap();
    let effect = Effect::AuthorityChangeArtifactAccess;
    let first = record
        .turn(
            event,
            &args,
            &facts,
            &[(effect, OriginalEffect::new("change", "existing", "a1"))],
            applied,
        )
        .await
        .unwrap();
    for ticket in first.tickets {
        record.settle(&ticket).await.unwrap();
    }
    assert!(matches!(
        record
            .turn(
                event,
                &args,
                &facts,
                &[(effect, OriginalEffect::new("change", "existing", "a2"))],
                applied
            )
            .await,
        Err(OwnerError::Duplicate)
    ));
}

#[test]
fn oversize_normalized_command_refused_before_owner_admission() {
    let values: Values = [("x".into(), Value::Token("x".repeat(65536)))].into();
    assert!(!bounded_values(&values, &Values::new()));
    assert!(bounded_values(&close_args(), &close_args()));
}

fn store_record(
    record: &str,
    conversation: &str,
    state: &str,
) -> connect_protocol::transitions::OperationRecord {
    serde_json::from_value(serde_json::json!({
        "operation_id":"logical","record_id":record,"command_type":"session.handoff",
        "conversation_id":conversation,"session_id":"a","connection_id":"b","expected_revision":1,
        "state":state,"revision":1,"created_at":1,"updated_at":1,"cancel_requested":false,
        "effects":[],"causal_event_ids":[],"events_omitted":0
    }))
    .unwrap()
}

#[tokio::test]
async fn fresh_admission_and_release_require_original_journal_state() {
    let registry = ControlOwners::isolated();
    let owner = registry.conversation("t", "c").unwrap();
    for (cid, id, state, error) in [
        ("x", "original", "accepted", OwnerError::Stale),
        ("c", "other", "accepted", OwnerError::Stale),
        ("c", "original", "unknown", OwnerError::Pending),
        ("c", "original", "completed", OwnerError::Pending),
    ] {
        let result = owner
            .reserve_original("original", session("s"), deadline(), || async {
                Ok((store_record(id, cid, state), session_state()))
            })
            .await;
        assert!(matches!(result,Err(observed) if observed==error));
    }
    let record = owner
        .reserve_original("original", session("s"), deadline(), || async {
            Ok((store_record("original", "c", "accepted"), session_state()))
        })
        .await
        .unwrap();
    assert_eq!(
        record
            .finish_with_record(&store_record("other", "c", "completed"))
            .await,
        Err(OwnerError::Stale)
    );
    assert_eq!(
        record
            .finish_with_record(&store_record("original", "c", "unknown"))
            .await,
        Err(OwnerError::Pending)
    );
    record
        .finish_with_record(&store_record("original", "c", "completed"))
        .await
        .unwrap();
    assert_eq!(record.state().await.unwrap_err(), OwnerError::Stale);
}

#[test]
fn idle_owner_quota_reclaims_across_installations_without_evicting_live_custody() {
    let pool = Arc::new(Pool::new(1));
    let first = ControlOwners::with_pool(pool.clone(), 128, EffectExecutor::new(256, 6, 32));
    let second = ControlOwners::with_pool(pool, 128, EffectExecutor::new(256, 6, 32));
    let old = first.conversation("tenant", "first").unwrap();
    assert!(matches!(
        second.conversation("tenant", "second"),
        Err(OwnerError::Capacity)
    ));
    drop(old);
    let current = second.conversation("tenant", "second").unwrap();
    let receipt = current
        .effect(Effect::CoreCompareAndPublishOriginal, false)
        .unwrap();
    drop(current);
    drop(second);
    // Even after the installation itself drops, original custody owns its slots.
    assert!(matches!(
        first.conversation("tenant", "third"),
        Err(OwnerError::Capacity)
    ));
    drop(receipt);
    assert!(first.conversation("tenant", "third").is_ok());
}

#[test]
fn bulk_queue_and_workers_are_shared_by_installations_in_the_same_process() {
    let pool = Arc::new(Pool::new(16));
    let install = || ControlOwners::with_pool(pool.clone(), 128, EffectExecutor::new(256, 6, 32));
    let a = install();
    let b = install();
    let left = a.conversation("tenant", "c").unwrap();
    let right = b.conversation("tenant", "c").unwrap();
    assert!(!Arc::ptr_eq(&left, &right));
    assert!(Arc::ptr_eq(
        &left.pool.budget.bulk_workers(),
        &right.pool.budget.bulk_workers()
    ));
    assert!(Arc::ptr_eq(
        &left.tenant.budget.bulk_workers(),
        &right.tenant.budget.bulk_workers()
    ));
    let mut held = Vec::new();
    for _ in 0..3 {
        held.push(left.effect(Effect::BulkAppendOwnedChunk, false).unwrap());
        held.push(right.effect(Effect::BulkAppendOwnedChunk, false).unwrap());
    }
    assert!(matches!(
        right.effect(Effect::BulkAppendOwnedChunk, false),
        Err(OwnerError::Capacity)
    ));
    held.push(
        left.effect(Effect::BulkDiscardOwnedGeneration, true)
            .unwrap(),
    );
    held.push(
        right
            .effect(Effect::BulkDiscardOwnedGeneration, true)
            .unwrap(),
    );
    assert!(matches!(
        left.effect(Effect::BulkDiscardOwnedGeneration, true),
        Err(OwnerError::Capacity)
    ));
    a.begin_shutdown();
    drop(held);
    assert!(right.effect(Effect::BulkAppendOwnedChunk, false).is_ok());
}
