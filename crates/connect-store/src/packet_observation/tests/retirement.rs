use super::*;
use std::future::Future;
use std::task::{Context, Wake, Waker};

#[derive(Default)]
struct Notified(AtomicBool);
impl Wake for Notified {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::Release);
    }
}

#[test]
fn retirement_only_follows_both_original_leases_and_wakes_without_sql_polling() {
    let (_dir, store) = actual_store();
    let scope = store.retain_packet_observers().unwrap();
    let observation = store.packet_connections.observe().unwrap();
    let mut wake = std::pin::pin!(store.packet_observers_retiring());
    let notified = Arc::new(Notified::default());
    let waker = Waker::from(notified.clone());
    let mut context = Context::from_waker(&waker);
    assert!(wake.as_mut().poll(&mut context).is_pending());
    drop(scope);
    assert!(!notified.0.load(Ordering::Acquire));
    assert!(wake.as_mut().poll(&mut context).is_pending());
    drop(observation);
    assert!(notified.0.load(Ordering::Acquire));
    assert!(wake.as_mut().poll(&mut context).is_ready());
    assert!(store.reap_idle_packet_observers().unwrap());
    let mut idle = std::pin::pin!(store.packet_observers_retiring());
    assert!(idle.as_mut().poll(&mut context).is_pending());
}

#[test]
fn a_late_waiter_sees_the_pending_batch_and_a_stale_wake_cannot_close_a_successor() {
    let (_dir, store) = actual_store();
    let first = store.retain_packet_observers().unwrap();
    let first_generation = first._scope.generation;
    drop(first);
    let mut context = Context::from_waker(Waker::noop());
    let mut late = std::pin::pin!(store.packet_observers_retiring());
    assert!(late.as_mut().poll(&mut context).is_ready());
    let next = store.retain_packet_observers().unwrap();
    assert_ne!(first_generation, next._scope.generation);
    assert!(!store.reap_idle_packet_observers().unwrap());
    let mut active = std::pin::pin!(store.packet_observers_retiring());
    assert!(active.as_mut().poll(&mut context).is_pending());
    assert!(store.packet_connections.observe().is_ok());
    drop(next);
    assert!(active.as_mut().poll(&mut context).is_ready());
    assert!(store.reap_idle_packet_observers().unwrap());
}

#[test]
fn last_release_waits_for_the_exact_busy_slot_outside_the_ownership_lock() {
    let (_dir, store) = actual_store();
    let scope = store.retain_packet_observers().unwrap();
    let slot = store.packet_connections[1].lock().unwrap();
    drop(scope);
    assert!(!store.reap_idle_packet_observers().unwrap());
    std::thread::scope(|threads| {
        let reaper = threads.spawn(|| store.finish_retiring_packet_observers());
        drop(slot);
        reaper.join().unwrap().unwrap();
    });
    assert!(matches!(
        store
            .packet_connections
            .0
            .ownership
            .state
            .lock()
            .unwrap()
            .phase,
        Phase::Idle
    ));
}
