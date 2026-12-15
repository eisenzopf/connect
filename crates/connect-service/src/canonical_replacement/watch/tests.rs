use super::*;
use std::{cell::Cell, future::pending};

#[tokio::test(start_paused = true)]
async fn memory_evidence_is_latched_and_quiet_preparations_only_reach_their_real_deadline() {
    let stop = CancellationToken::new();
    let root = CancellationToken::new();
    let mut commits = CommitWaiter::default();
    let wake = Signals::default();
    let began = Instant::now();
    let until = began + Duration::from_secs(30);
    wake.changed();
    wake.changed();
    wake.wait(&stop, &root, until, &mut commits, pending())
        .await;
    assert_eq!(Instant::now(), began);
    wake.wait(&stop, &root, until, &mut commits, pending())
        .await;
    assert_eq!(Instant::now(), until);
}

#[tokio::test(start_paused = true)]
async fn shutdown_root_and_depended_on_routes_interrupt_a_parked_watcher() {
    for reason in 0..3 {
        let stop = CancellationToken::new();
        let root = CancellationToken::new();
        let physical = CancellationToken::new();
        let mut commits = CommitWaiter::default();
        let wake = Signals::default();
        let began = Instant::now();
        let wait = wake.wait(
            &stop,
            &root,
            began + Duration::from_secs(60),
            &mut commits,
            physical.cancelled(),
        );
        tokio::pin!(wait);
        tokio::select! {biased;
            _ = &mut wait => panic!("unsolicited wake"),
            _ = tokio::task::yield_now() => {},
        }
        [&stop, &root, &physical][reason].cancel();
        wait.await;
        assert_eq!(Instant::now(), began);
    }
}

#[tokio::test(start_paused = true)]
async fn release_requires_actual_absence_even_after_shutdown_or_a_stale_route_wake() {
    for reason in 0..4 {
        let stop = CancellationToken::new();
        let released = Signals::default();
        let live = Cell::new(true);
        let reads = Cell::new(0);
        let began = Instant::now();
        let until = began + Duration::from_secs(5);
        let wait = release(&stop, until, released.rtc_released.cancelled(), || {
            reads.set(reads.get() + 1);
            live.get()
        });
        tokio::pin!(wait);
        tokio::select! {biased;
            _ = &mut wait => panic!("healthy candidate had no release"),
            _ = tokio::time::sleep(Duration::from_secs(3)) => {},
        }
        assert_eq!(reads.get(), 1);
        match reason {
            0 => stop.cancel(),
            1 => released.rtc_released(),
            2 => {
                live.set(false);
                released.rtc_released();
            }
            _ => {}
        }
        assert_eq!(wait.await, reason == 2);
        assert_eq!(reads.get(), 2);
        assert_eq!(
            began.elapsed(),
            Duration::from_secs(if reason == 3 { 5 } else { 3 })
        );
    }
}

#[tokio::test(start_paused = true)]
async fn repeated_cleanup_wakes_cannot_renew_the_original_bound() {
    let stop = CancellationToken::new();
    let wake = Signals::default();
    let mut commits = CommitWaiter::default();
    let mut cleanup = Cleanup::default();
    let start = Instant::now();
    wake.changed();
    assert!(cleanup.retry(&stop, &wake, &mut commits).await);
    tokio::time::advance(Duration::from_secs(3)).await;
    wake.changed();
    assert!(cleanup.retry(&stop, &wake, &mut commits).await);
    assert!(cleanup.retry(&stop, &wake, &mut commits).await);
    assert!(!cleanup.retry(&stop, &wake, &mut commits).await);
    assert_eq!(start.elapsed(), Duration::from_secs(5));

    stop.cancel();
    assert!(!Cleanup::default().retry(&stop, &wake, &mut commits).await);
    assert_eq!(start.elapsed(), Duration::from_secs(5));
}
