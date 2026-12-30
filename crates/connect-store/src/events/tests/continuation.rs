//! A rejected or complete first page must not displace a valid continuation.
use super::*;
use std::{sync::Arc, time::Duration};

fn slots(f: &Fixture) -> Vec<String> {
    f.store
        .events
        .snapshots
        .lock()
        .unwrap()
        .keys()
        .cloned()
        .collect()
}

#[test]
fn complete_snapshot_and_event_pages_do_not_consume_continuation_slots() {
    let f = Fixture::new();
    let first = f.snapshot(1, 1);
    let second = f.snapshot(1, 1);
    assert!(first.next.is_some() && second.next.is_some());
    let before = slots(&f);
    assert_eq!(before.len(), 2);
    let snapshot = f.snapshot(1, 10);
    assert!(!snapshot.has_more && snapshot.next.is_none());
    let event = f
        .store
        .conversation_events(
            &f.keys[1],
            &f.cid,
            EventQuery {
                limit: Some(10),
                ..Default::default()
            },
        )
        .unwrap();
    assert!(!event.has_more && event.snapshot.unwrap().next.is_none());
    assert_eq!(slots(&f), before);
}

#[test]
fn busy_continuation_storage_refuses_without_waiting_or_recapturing() {
    let f = Fixture::new();
    let original = f.snapshot(1, 1);
    let held = f.store.events.snapshots.lock().unwrap();
    let (send, receive) = std::sync::mpsc::sync_channel(1);
    let result = std::thread::scope(|workers| {
        let f = &f;
        workers.spawn(move || {
            let before = snapshot_capture_count();
            let result = f.store.conversation_snapshot(
                &f.keys[1],
                &f.cid,
                SnapshotQuery {
                    page: None,
                    limit: Some(1),
                },
            );
            let _ = send.send((result, snapshot_capture_count() - before));
        });
        let result = receive.recv_timeout(Duration::from_secs(2));
        drop(held);
        result
    });
    let (attempt, captures) = result.unwrap();
    let error = attempt.unwrap_err();
    assert_eq!(error.code, "unavailable");
    assert_eq!(
        admission::ReadRefusal::of(&error),
        Some(admission::ReadRefusal::ContinuationInUse)
    );
    assert_eq!(captures, 1);
    assert_eq!(slots(&f), [original.snapshot_id]);
}

#[test]
fn continuation_wait_survives_an_early_unlock_and_rechecks_the_original_reader() {
    use std::future::Future;
    use std::task::{Context, Poll, Waker};

    let f = Fixture::new();
    let original = f.snapshot(1, 1);
    let mut cx = Context::from_waker(Waker::noop());
    let held = f.store.events.snapshots.lock().unwrap();
    let mut wait = std::pin::pin!(f.store.snapshot_slots_available());
    assert!(wait.as_mut().poll(&mut cx).is_pending());
    drop(held);
    assert_eq!(wait.as_mut().poll(&mut cx), Poll::Ready(true));
    // Also recover if a holder released before registration.
    let mut late = std::pin::pin!(f.store.snapshot_slots_available());
    assert_eq!(late.as_mut().poll(&mut cx), Poll::Ready(true));
    assert_eq!(slots(&f), [original.snapshot_id.clone()]);
    let next = SnapshotQuery {
        page: original.next,
        limit: Some(1),
    };
    assert!(f
        .store
        .conversation_snapshot(&f.keys[2], &f.cid, next.clone())
        .is_err());
    let page = f
        .store
        .conversation_snapshot(&f.keys[1], &f.cid, next)
        .unwrap();
    assert_eq!(page.snapshot_id, original.snapshot_id);
}

#[test]
fn refused_snapshot_and_event_pages_preserve_both_prior_continuations() {
    for events in [false, true] {
        let f = Arc::new(Fixture::new());
        let issued = [f.snapshot(1, 1), f.snapshot(1, 1)];
        let before = slots(&f);
        assert_eq!(before.len(), 2);
        let roster = event_roster(&f, "opening-after-capture");
        let publisher = f.clone();
        let captures = snapshot_capture_count();
        let error = snapshot_test_probe::with_before_validation(
            move || publisher.store.publish_runtime_roster(roster).unwrap(),
            || {
                if events {
                    let query = EventQuery {
                        limit: Some(1),
                        ..Default::default()
                    };
                    f.store
                        .conversation_events(&f.keys[1], &f.cid, query)
                        .unwrap_err()
                } else {
                    f.store
                        .conversation_snapshot(
                            &f.keys[1],
                            &f.cid,
                            SnapshotQuery {
                                page: None,
                                limit: Some(1),
                            },
                        )
                        .unwrap_err()
                }
            },
        );
        assert_eq!(error.code, "authority-busy");
        assert_eq!(snapshot_capture_count() - captures, 1);
        assert_eq!(slots(&f), before);
        for original in issued {
            let page = f
                .store
                .conversation_snapshot(
                    &f.keys[1],
                    &f.cid,
                    SnapshotQuery {
                        page: Some(original.next.unwrap()),
                        limit: Some(1),
                    },
                )
                .unwrap();
            assert_eq!(page.snapshot_id, original.snapshot_id);
        }
    }
}
