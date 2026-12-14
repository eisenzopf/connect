use super::*;
use std::task::{Context, Waker};

#[tokio::test(start_paused = true)]
async fn renewals_respect_original_deadlines_and_retired_capacity() {
    let slots = Semaphore::new(2);
    let now = Instant::now();
    let renewal = now + Duration::from_millis(12);
    let expiry = now + Duration::from_millis(80);
    let release = now + Duration::from_millis(32);
    assert_eq!(next_alarm(expiry, None, None, &slots), (expiry, false));
    assert_eq!(
        next_alarm(expiry, Some(renewal), None, &slots),
        (renewal, false)
    );
    assert_eq!(
        next_alarm(expiry, Some(renewal), Some(release), &slots),
        (release, false)
    );
    assert_eq!(
        next_alarm(
            expiry,
            Some(renewal),
            Some(expiry + Duration::from_secs(1)),
            &slots
        ),
        (expiry, false)
    );
    assert_eq!(
        next_alarm(expiry, Some(renewal), Some(now), &slots),
        (renewal, false)
    );
    assert_eq!(
        next_alarm(renewal, Some(expiry), None, &slots),
        (renewal, false)
    );
}

#[tokio::test(start_paused = true)]
async fn due_renewal_leaves_one_slot_and_never_polls_while_blocked() {
    let slots = Arc::new(Semaphore::new(2));
    let held = renewal_slot(&slots).unwrap();
    let due = Instant::now();
    let deadline = due + Duration::from_millis(500);
    assert_eq!(
        next_alarm(deadline, Some(due), None, &slots),
        (deadline, true)
    );
    assert!(renewal_slot(&slots).is_none());
    let caller = slots.try_acquire().expect("reserved foreground request");
    assert_eq!(
        next_alarm(deadline, Some(due), None, &slots),
        (deadline, true)
    );
    drop(caller);
    drop(held);
    assert_eq!(next_alarm(deadline, Some(due), None, &slots), (due, false));
}

#[tokio::test(start_paused = true)]
async fn abandoned_in_transit_grant_wakes_before_or_after_registration() {
    for arm_first in [false, true] {
        let slots = Arc::new(Semaphore::new(2));
        let held = slots.acquire_many(2).await.unwrap();
        let wake = Notify::new();
        let mut waiting = Box::pin(wake.notified());
        let mut cx = Context::from_waker(Waker::noop());
        if arm_first {
            assert!(waiting.as_mut().poll(&mut cx).is_pending());
        }
        let mut caller = Box::pin(async {
            let pending = PendingSlot::new(&wake);
            let _permit = slots.clone().acquire_owned().await.unwrap();
            pending.published();
        });
        assert!(caller.as_mut().poll(&mut cx).is_pending());
        drop(held);
        // The grant has left the semaphore but the request has not resumed.
        assert_eq!(slots.available_permits(), 1);
        assert!(renewal_slot(&slots).is_none());
        drop(caller);
        assert!(waiting.as_mut().poll(&mut cx).is_ready());
        assert_eq!(slots.available_permits(), 2);
        PendingSlot::new(&wake).published();
        assert!(Box::pin(wake.notified())
            .as_mut()
            .poll(&mut cx)
            .is_pending());
    }
}
