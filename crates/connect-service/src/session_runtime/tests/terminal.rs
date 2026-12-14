use super::*;
mod offers;
mod successor;

fn conversation(owner: &SessionRuntime, slot: SlotRef) {
    owner
        .turn(slot, |s| ((), s.project_topology("room", 1).unwrap()))
        .unwrap();
}

#[tokio::test]
async fn terminal_release_requires_the_exact_namespace_and_conversation() {
    let stop = CancellationToken::new();
    let owner = SessionRuntime::start(1, 64, Arc::new(Fake::default()), stop.clone());
    let slot = two_party(&owner);
    conversation(&owner, slot);
    let other = two_party_in(&owner, "other");
    conversation(&owner, other);
    let audio = owner
        .read(slot, |s| {
            s.directed_audio_witness(&c("bob"), &c("laptop")).unwrap()
        })
        .unwrap();
    let mut foreign = key("s1");
    foreign.tenant = TenantId::new("other").unwrap();
    assert!(!owner.terminal(&foreign, "room").unwrap());
    assert!(!owner.terminal(&key("s1"), "other").unwrap());
    assert!(audio.current());
    assert!(owner.terminal(&key("s1"), "room").unwrap());
    assert!(!audio.current());
    assert_eq!(owner.read(slot, |_| ()), Err(RuntimeError::Stale));
    assert!(!owner.terminal(&key("s1"), "room").unwrap());
    assert_eq!(owner.read(other, |s| s.edges().count()).unwrap(), 2);
    assert_eq!(owner.runtime.stats().resident, 1);
    stop.cancel();
}

#[tokio::test]
async fn terminal_fences_immediately_but_keeps_only_the_pending_original_until_its_cut_answer() {
    for result in [CutOutcome::Published, CutOutcome::Unpublished] {
        let stop = CancellationToken::new();
        let fake = Arc::new(Fake::default());
        let owner = SessionRuntime::start(1, 64, fake.clone(), stop.clone());
        let slot = two_party(&owner);
        conversation(&owner, slot);
        owner.admit(slot, replace("move", true)).unwrap().unwrap();
        ready_all(&owner, &fake, slot, "move").await;
        eventually("physical cut issued", || {
            !fake.cuts.lock().unwrap().is_empty()
        })
        .await;
        let plan = fake.cuts.lock().unwrap()[0].1.clone();
        let audio = owner
            .read(slot, |s| {
                s.directed_audio_witness(&c("bob"), &c("laptop")).unwrap()
            })
            .unwrap();
        assert!(owner.terminal(&key("s1"), "room").unwrap());
        assert!(!audio.current());
        assert_eq!(owner.read(slot, |s| s.edges().count()).unwrap(), 0);
        let mut stale = plan.attempt.clone();
        stale.sequence += 1;
        assert_eq!(
            owner.complete_cut(slot, &stale, result).unwrap(),
            Err(MoveError::StaleAttempt)
        );
        assert_eq!(owner.runtime.stats().resident, 1);
        if result == CutOutcome::Published {
            owner
                .complete_cut(slot, &plan.attempt, CutOutcome::Uncertain)
                .unwrap()
                .unwrap();
            assert_eq!(
                owner.runtime.stats().resident,
                1,
                "indeterminate publication still owes reconciliation"
            );
            assert!(!audio.current());
        }
        owner
            .complete_cut(slot, &plan.attempt, result)
            .unwrap()
            .unwrap();
        assert_eq!(owner.runtime.stats().resident, 0);
        assert_eq!(
            owner.complete_cut(slot, &plan.attempt, result),
            Err(RuntimeError::Stale)
        );
        eventually("terminal settlement routed once", || {
            fake.durable()
                .iter()
                .filter(
                    |effect| matches!(effect,Effect::Settle{original,..} if original==&o("move")),
                )
                .count()
                == 1
        })
        .await;
        assert_eq!(fake.cuts.lock().unwrap().len(), 1);
        stop.cancel();
    }
}
