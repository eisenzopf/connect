use super::*;
use std::{sync::OnceLock, thread};

#[derive(Default)]
struct Owner {
    ticket: OnceLock<Registration>,
}

fn id(name: &str) -> ConnectionId {
    ConnectionId::from_string(name.to_owned())
}

fn attach(index: &Registry<Owner>, name: &str, session: &str) -> Arc<Owner> {
    let owner = Arc::new(Owner::default());
    let ticket = register(index, id(name), session, &owner, 100_000).unwrap();
    assert!(owner.ticket.set(ticket).is_ok());
    owner
}

#[test]
fn last_owner_drop_reclaims_both_views_even_on_aborted_preparation() {
    let index = new();
    let active = attach(&index, "one", "s");
    let before = index.snapshot().unwrap();
    let bucket = before.session("s");
    assert_eq!(bucket.owners().count(), 1);
    drop(active);
    let after = index.snapshot().unwrap();
    assert_eq!(after.counts(), (0, 0));
    assert_eq!(after.sessions.len(), 0);
    assert!(before.target(&id("one")).is_none());
    assert_eq!(bucket.owners().count(), 0);
}

#[test]
fn retired_handle_and_late_release_never_follow_id_reuse() {
    let index = new();
    let old = attach(&index, "reuse", "old");
    let before = index.snapshot().unwrap();
    let bucket = before.session("old");
    let probe = Arc::new(Owner::default());
    assert!(register(&index, id("reuse"), "new", &probe, 2).is_none());
    assert!(register(&index, id("other"), "new", &probe, 1).is_none());
    assert!(old.ticket.get().unwrap().remove());
    let fresh = attach(&index, "reuse", "new");
    assert!(!old.ticket.get().unwrap().remove());
    assert!(before.target(&id("reuse")).is_none());
    assert_eq!(bucket.owners().count(), 0);
    drop(old);
    let current = index.snapshot().unwrap();
    assert_eq!(current.session("old").owners().count(), 0);
    assert!(Arc::ptr_eq(&current.target(&id("reuse")).unwrap(), &fresh));
    assert!(Arc::ptr_eq(
        &current.session("new").owners().next().unwrap(),
        &fresh
    ));
}

#[test]
fn stale_weak_candidate_can_be_replaced_before_its_late_ticket_runs() {
    let index = new();
    let owner = Arc::new(Owner::default());
    let pending = register(&index, id("reuse"), "pending", &owner, 1).unwrap();
    drop(owner);
    let before = index.snapshot().unwrap();
    assert_eq!(before.counts(), (1, 0));
    let next = attach(&index, "reuse", "established");
    drop(pending);
    let current = index.snapshot().unwrap();
    assert_eq!(current.sessions.len(), 1);
    assert_eq!(current.session("pending").owners().count(), 0);
    assert!(Arc::ptr_eq(&current.target(&id("reuse")).unwrap(), &next));
}

#[test]
fn concurrent_registration_has_one_id_and_one_session_winner() {
    let index = new();
    let start = Arc::new(std::sync::Barrier::new(8));
    let mut attempts = Vec::new();
    for n in 0..8 {
        let index = index.clone();
        let begin = start.clone();
        attempts.push(thread::spawn(move || {
            let session = format!("s{n}");
            let owner = Arc::new(Owner::default());
            begin.wait();
            let registration = register(&index, id("shared"), &session, &owner, 8)?;
            assert!(owner.ticket.set(registration).is_ok());
            Some((session, owner))
        }));
    }
    let winners = attempts
        .into_iter()
        .filter_map(|task| task.join().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(winners.len(), 1);
    let (session, owner) = &winners[0];
    let published = index.snapshot().unwrap();
    assert_eq!(published.sessions.len(), 1);
    assert_eq!(published.counts(), (1, 1));
    assert!(Arc::ptr_eq(
        &published.target(&id("shared")).unwrap(),
        owner
    ));
    assert!(Arc::ptr_eq(
        &published.session(session).owners().next().unwrap(),
        owner
    ));
}

#[test]
fn unrelated_sessions_never_upgrade_or_visit_a_weak_target() {
    let index = new();
    let second = attach(&index, "b", "wanted");
    let first = attach(&index, "a", "wanted");
    let mut background = Vec::new();
    for total in [0, 10_000] {
        while background.len() < total {
            let name = format!("other-{:06}", background.len());
            background.push(attach(&index, &name, &name));
        }
        let snapshot = index.snapshot().unwrap();
        let selected = snapshot.session("wanted").owners().collect::<Vec<_>>();
        assert_eq!(selected.len(), 2);
        assert!(Arc::ptr_eq(&selected[0], &first));
        assert!(Arc::ptr_eq(&selected[1], &second));
        // Read the per-entry instrumentation only after the real lookup.
        let visits: usize = snapshot
            .by_id
            .values()
            .map(|entry| entry.visits.swap(0, Ordering::Relaxed))
            .sum();
        assert_eq!(visits, 2);
        eprintln!("unrelated Session count {total}, owner lookups {visits}");
    }
}
