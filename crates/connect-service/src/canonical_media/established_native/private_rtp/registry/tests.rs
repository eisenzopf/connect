use super::*;
use std::{
    sync::{
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    thread,
    time::Duration,
};

struct Group {
    record: &'static str,
    pair: [ConnectionId; 2],
    staged: AtomicBool,
    selected: AtomicBool,
}

impl Group {
    fn new(record: &'static str, a: &str, b: &str) -> Arc<Self> {
        Arc::new(Self {
            record,
            pair: [ConnectionId::from_string(a), ConnectionId::from_string(b)],
            staged: AtomicBool::new(true),
            selected: AtomicBool::new(false),
        })
    }
}
impl Registration for Group {
    fn record(&self) -> &str {
        self.record
    }
    fn members(&self) -> impl Iterator<Item = &ConnectionId> {
        self.pair.iter()
    }
    fn staged(&self) -> bool {
        self.staged.load(Ordering::Acquire)
    }
    fn selected(&self) -> bool {
        self.selected.load(Ordering::Acquire)
    }
}

/// A staged private group keeps nobody apart. From the moment its switch is
/// visible, each of its two is apart from everybody else, in both directions,
/// and they are not apart from each other. Two people outside never are. A
/// restored call keeps nobody apart again.
#[test]
fn a_visible_switch_keeps_the_private_two_apart_from_everybody_else() {
    let registry = Registry::new(4);
    let private = Group::new("consult", "agent", "consulted");
    registry.register(&private, None, || true).unwrap();
    let id = ConnectionId::from_string;
    let pairs = |snapshot: &Snapshot<Group>| {
        [
            ("agent", "caller"),
            ("caller", "agent"),
            ("consulted", "caller"),
            ("caller", "consulted"),
            ("agent", "third"),
            ("agent", "consulted"),
            ("consulted", "agent"),
            ("caller", "third"),
        ]
        .map(|(one, other)| snapshot.apart(&id(one), &id(other)))
    };
    assert_eq!(pairs(&registry.snapshot()), [false; 8]);
    private.selected.store(true, Ordering::Release);
    // The same snapshot answers: the bit is read, nothing is registered anew.
    assert_eq!(
        pairs(&registry.snapshot()),
        [true, true, true, true, true, false, false, false]
    );
    // A second group of other people does not join them to the first.
    let other = Group::new("consult-2", "caller", "third");
    registry.register(&other, None, || true).unwrap();
    other.selected.store(true, Ordering::Release);
    assert_eq!(
        pairs(&registry.snapshot()),
        [true, true, true, true, true, false, false, false]
    );
    other.selected.store(false, Ordering::Release);
    private.selected.store(false, Ordering::Release);
    assert_eq!(pairs(&registry.snapshot()), [false; 8]);
}

fn contains(snapshot: &Snapshot<Group>, group: &Arc<Group>) -> bool {
    group.members().all(|id| {
        snapshot
            .get(id)
            .is_some_and(|v| v.iter().any(|g| Arc::ptr_eq(g, group)))
    }) && snapshot
        .for_record(group.record())
        .any(|g| Arc::ptr_eq(g, group))
}

#[test]
fn disjoint_registration_and_packet_snapshot_progress_while_another_proposal_stalls() {
    let registry = Registry::new(4);
    let a = Group::new("session-a-consult", "a1", "a2");
    let b = Group::new("session-b-consult", "b1", "b2");
    let before = registry.snapshot();
    thread::scope(|scope| {
        let (entered, held) = mpsc::channel();
        let (release, resume) = mpsc::channel();
        let (finished, done) = mpsc::channel();
        let registrar = &registry;
        let proposal = &a;
        let stalled = scope.spawn(move || {
            let mut calls = 0;
            registrar
                .change(|next| {
                    calls += 1;
                    next.register(proposal, None, registrar.capacity)?;
                    if calls == 1 {
                        entered.send(()).unwrap();
                        resume.recv().unwrap();
                    }
                    Ok(())
                })
                .unwrap();
            calls
        });
        held.recv().unwrap();
        let other = &b;
        scope.spawn(move || {
            finished
                .send(registrar.register(other, None, || true))
                .unwrap();
        });
        let result = done.recv_timeout(Duration::from_secs(2));
        let during = registry.snapshot();
        release.send(()).unwrap();
        result
            .expect("disjoint Session registration stalled")
            .unwrap();
        assert!(contains(&during, &b));
        assert!(!contains(&during, &a));
        assert_eq!(
            stalled.join().unwrap(),
            2,
            "stale writer must revalidate its entire proposal"
        );
    });
    let after = registry.snapshot();
    assert_eq!(before.len(), 0);
    assert_eq!(after.len(), 4);
    assert!(contains(&after, &a) && contains(&after, &b));
}

#[test]
fn overlapping_private_aliases_require_the_exact_predecessor_and_release_only_its_generation() {
    let registry = Registry::new(3);
    let old = Group::new("original", "old", "retained");
    let next = Group::new("original", "next", "retained");
    let impostor = Group::new("original", "old", "retained");
    registry.register(&old, None, || true).unwrap();
    assert!(registry.register(&next, None, || true).is_err());
    assert!(registry.register(&next, Some(&impostor), || true).is_err());
    registry.register(&next, Some(&old), || true).unwrap();
    let overlap = registry.snapshot();
    assert_eq!(overlap.len(), 3);
    assert!(contains(&overlap, &old) && contains(&overlap, &next));
    assert!(registry.register(&impostor, Some(&old), || true).is_err());
    registry.remove(&next); // cancellation before Core publishes the candidate
    let restored = registry.snapshot();
    assert_eq!(restored.len(), 2);
    assert!(contains(&restored, &old));
    assert!(!contains(&restored, &next));
    registry.register(&next, Some(&old), || true).unwrap();
    registry.remove(&old);
    assert!(contains(&registry.snapshot(), &next));
    registry.remove(&next);
    assert_eq!(registry.snapshot().len(), 0);
    assert!(
        registry.register(&next, Some(&old), || true).is_err(),
        "removed predecessors cannot be resurrected"
    );
}

#[test]
fn bounded_capacity_can_reclaim_an_aborted_unpublished_private_group() {
    let registry = Registry::new(2);
    let a = Group::new("a", "1", "2");
    let b = Group::new("b", "3", "4");
    registry.register(&a, None, || true).unwrap();
    assert!(registry.register(&b, None, || true).is_err());
    assert!(contains(&registry.snapshot(), &a));
    a.staged.store(false, Ordering::Release);
    registry.register(&b, None, || true).unwrap();
    registry.remove(&a); // late cleanup from the original
    let current = registry.snapshot();
    assert_eq!(current.len(), 2);
    assert!(!contains(&current, &a));
    assert!(contains(&current, &b));
}

#[test]
fn one_original_only_accepts_its_one_retained_successor_until_that_cut_finishes() {
    let registry = Registry::new(12);
    let old = Group::new("original", "old", "retained");
    let disjoint = Group::new("original", "different-a", "different-b");
    let next = Group::new("original", "next", "retained");
    let second = Group::new("original", "old", "second");
    registry.register(&old, None, || true).unwrap();
    assert!(registry.register(&disjoint, None, || true).is_err());
    assert!(registry.register(&disjoint, Some(&old), || true).is_err());
    assert!(
        registry.register(&next, Some(&old), || false).is_err(),
        "cancelled admission must not reserve either alias"
    );
    registry.register(&next, Some(&old), || true).unwrap();
    assert!(registry.register(&second, Some(&old), || true).is_err());
    assert!(registry.register(&disjoint, None, || true).is_err());
    let visible = registry.snapshot();
    assert_eq!(visible.len(), 3);
    assert_eq!(visible.for_record("original").count(), 2);
    assert!(contains(&visible, &old) && contains(&visible, &next));
}
