//! Exercise the cursor before and after a real Store reservation. No
//! external adapter is called by this Store-only fixture.
use super::*;
use std::{
    future::Future,
    sync::atomic::{AtomicUsize, Ordering},
    task::{Context, Wake, Waker},
};

#[derive(Default)]
struct Count(AtomicUsize);

impl Wake for Count {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

#[test]
fn a_batch_after_idle_wakes_the_parked_reader_and_settles_only_its_original() {
    let (f, origin, manager) = fixture();
    let mut work = f.store.native_work_cursor().unwrap();
    assert!(!work.pending());
    assert_eq!(f.store.next_native_recovery_deadline().unwrap(), None);
    assert_eq!(f.store.reconcile_session_codec_jobs(8).unwrap(), 0);
    assert!(!f.store.native_media_work_pending().unwrap());
    let (operation, receipt, target) = {
        let count = Arc::new(Count::default());
        let waker = Waker::from(count.clone());
        let mut cx = Context::from_waker(&waker);
        let mut next = std::pin::pin!(work.changed());
        assert!(next.as_mut().poll(&mut cx).is_pending());
        let queued = queue(&f, &manager, "idle-to-active-policy");
        assert_eq!(count.0.load(Ordering::Relaxed), 1);
        assert!(next.as_mut().poll(&mut cx).is_ready());
        queued
    };
    assert!(work.pending());
    assert_eq!(
        f.store.next_native_recovery_deadline().unwrap(),
        Some(target.expires_at)
    );
    work.begin_scan();
    let read = f
        .store
        .try_native_session_codec_read(&origin, &target)
        .unwrap();
    let lease = f
        .store
        .begin_native_session_codec(read, "idle-to-active-child", json!({"streams":[]}))
        .unwrap();
    assert!(work.pending(), "child issued during scan must remain due");
    assert_eq!(
        f.store.next_native_recovery_deadline().unwrap(),
        Some(lease.expires_at())
    );
    work.begin_scan();
    let captured = lease
        .session_codecs_committed(2, true, observation())
        .unwrap();
    f.store.complete_native_stream(&captured).unwrap();
    assert!(work.pending(), "the old lease must be disarmed");
    assert_eq!(f.store.next_native_recovery_deadline().unwrap(), None);
    work.begin_scan();
    assert_eq!(f.store.reconcile_session_codec_jobs(8).unwrap(), 0);
    assert!(!f.store.native_media_work_pending().unwrap());
    let done = status(&f, &manager, &receipt);
    assert_eq!(done.record_id, target.batch_record_id);
    assert_eq!(done.state, OperationState::Completed);
    assert_eq!(counts(&done).updated, 1);
    assert_eq!(
        f.store.execute(&manager, &operation).unwrap(),
        Outcome::SessionControl(receipt)
    );
    assert!(f.store.pending_session_codec_targets(8).unwrap().is_empty());
    assert!(!work.pending());
    assert_eq!(f.count("operation_effects"), 2);
}

#[test]
fn codec_recovery_wakes_once_when_the_read_guard_releases_after_admission_timeout() {
    let (f, _, manager) = fixture();
    let (_, receipt, _) = queue(&f, &manager, "blocked-policy");
    queue(&f, &manager, "next-policy");
    let reader = f
        .store
        .try_acquire_authority(&[crate::AuthorityScope::conversation(
            &f.cid,
            crate::AuthorityMode::Read,
        )
        .unwrap()])
        .unwrap();
    let mut work = f.store.native_work_cursor().unwrap();
    work.begin_scan();
    let mut release = crate::NativeRecoveryWait::default();
    assert_eq!(
        f.store
            .recover_native_streams_waiting(8, &mut release)
            .unwrap(),
        0
    );
    assert_eq!(
        f.store
            .reconcile_session_codec_jobs_waiting(8, &mut release)
            .unwrap_err()
            .code,
        "authority-busy"
    );
    let count = Arc::new(Count::default());
    let waker = Waker::from(count.clone());
    let mut cx = Context::from_waker(&waker);
    {
        let mut next = std::pin::pin!(release.released());
        assert!(next.as_mut().poll(&mut cx).is_pending());
        drop(reader);
        assert!(!work.pending());
        assert_eq!(count.0.load(Ordering::Relaxed), 1);
        assert!(next.as_mut().poll(&mut cx).is_ready());
    }
    f.store
        .reconcile_session_codec_jobs_waiting(8, &mut release)
        .unwrap();
    assert_eq!(counts(&status(&f, &manager, &receipt)).superseded, 1);
    assert!(std::pin::pin!(release.released())
        .as_mut()
        .poll(&mut cx)
        .is_pending());
}
