//! OPS-010: a Core `MetadataBusy` observation parks on the refusing lock.
use super::busy_metadata_wait;
use rvoip_core::staged_streams::metadata_release::{recording, ReleaseMutex};
use std::time::Duration;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

fn refused(lock: &ReleaseMutex<()>) -> rvoip_core::staged_streams::metadata_release::Refused {
    let (attempt, refused) = recording(|| lock.try_lock().is_ok());
    assert!(!attempt);
    assert_eq!(refused.len(), 1);
    refused
}

#[tokio::test]
async fn release_wakes_promptly_and_an_idle_holder_never_wakes_it() {
    let lock = ReleaseMutex::new(());
    let (stop, cancel) = (CancellationToken::new(), CancellationToken::new());
    let held = lock.lock().unwrap();
    let until = Instant::now() + Duration::from_secs(10);
    let mut wait = std::pin::pin!(busy_metadata_wait(refused(&lock), until, &stop, &cancel));
    // No timer: nothing resolves while the holder keeps the lock.
    assert!(tokio::time::timeout(Duration::from_millis(40), &mut wait)
        .await
        .is_err());
    let began = std::time::Instant::now();
    drop(held);
    assert!(wait.await.is_ok());
    assert!(began.elapsed() < Duration::from_secs(1));
}

#[tokio::test]
async fn a_release_between_refusal_and_parking_is_not_lost() {
    let lock = ReleaseMutex::new(());
    let (stop, cancel) = (CancellationToken::new(), CancellationToken::new());
    let held = lock.lock().unwrap();
    let refused = refused(&lock);
    drop(held);
    let until = Instant::now() + Duration::from_secs(10);
    let wait = busy_metadata_wait(refused, until, &stop, &cancel);
    assert!(tokio::time::timeout(Duration::from_secs(1), wait)
        .await
        .unwrap()
        .is_ok());
}

#[tokio::test]
async fn stop_cancellation_and_the_real_deadline_end_the_wait() {
    let lock = ReleaseMutex::new(());
    let _held = lock.lock().unwrap();
    let far = Instant::now() + Duration::from_secs(10);
    for which in 0..3 {
        let (stop, cancel) = (CancellationToken::new(), CancellationToken::new());
        let until = if which == 2 {
            Instant::now() + Duration::from_millis(20)
        } else {
            far
        };
        match which {
            0 => stop.cancel(),
            1 => cancel.cancel(),
            _ => {}
        }
        let ended = tokio::time::timeout(
            Duration::from_secs(1),
            busy_metadata_wait(refused(&lock), until, &stop, &cancel),
        )
        .await
        .unwrap();
        assert!(ended.is_err());
    }
}

#[tokio::test(start_paused = true)]
async fn a_refusal_that_names_no_lock_ends_without_a_timer() {
    let (stop, cancel) = (CancellationToken::new(), CancellationToken::new());
    let began = Instant::now();
    let ended = busy_metadata_wait(
        Default::default(),
        began + Duration::from_secs(10),
        &stop,
        &cancel,
    )
    .await;
    assert_eq!(ended.unwrap_err().code, "authority-busy");
    assert_eq!(Instant::now(), began);
}
