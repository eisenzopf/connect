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
    let registry = ControlOwners::default();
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
    let registry = ControlOwners::default();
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

#[tokio::test]
async fn await_snapshot_without_blocking_and_refuse_if_the_same_resource_changed() {
    let registry = ControlOwners::default();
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
    let registry = ControlOwners::default();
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
    let registry = ControlOwners::default();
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
    let registry = ControlOwners::default();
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
    let registry = ControlOwners::default();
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
