//! A resume keeps its original closure across a full blocking worker set.
use super::*;
use std::sync::atomic::AtomicUsize;

#[tokio::test]
async fn a_resumed_control_waits_for_the_exact_slot_even_when_its_holder_loses_the_waiter() {
    for detached in [false, true] {
        let polls = Arc::new(Polls::default());
        let (release, held) = std::sync::mpsc::channel();
        let (running, active) = tokio::sync::oneshot::channel();
        let first = polls
            .submit(1, move || {
                running.send(()).unwrap();
                held.recv_timeout(Duration::from_secs(5)).unwrap();
                Poll::Ready(())
            })
            .unwrap();
        active.await.unwrap();
        assert!(polls.submit(1, || panic!("new command ran")).is_err());
        let calls = Arc::new(AtomicUsize::new(0));
        let actual = calls.clone();
        let resume = polls.resume(1, move || {
            actual.fetch_add(1, Ordering::AcqRel);
            Poll::Ready(())
        });
        tokio::pin!(resume);
        tokio::select! {
            biased;
            _ = &mut resume => panic!("resume lost or exceeded capacity"),
            _ = std::future::ready(()) => {}
        }
        assert_eq!(calls.load(Ordering::Acquire), 0);
        assert_eq!(polls.len(), Some(1));
        if detached {
            drop(first);
            assert_eq!(polls.len(), Some(1));
            release.send(()).unwrap();
        } else {
            release.send(()).unwrap();
            assert!(first.await.unwrap().is_ready());
        }
        let next = tokio::time::timeout(Duration::from_secs(3), resume)
            .await
            .unwrap()
            .unwrap();
        assert!(next.await.unwrap().is_ready());
        assert_eq!(calls.load(Ordering::Acquire), 1);
        assert_eq!(polls.len(), Some(0));
        let jobs = polls.jobs.lock().unwrap();
        assert!(jobs.abandoned.is_empty());
        assert_eq!(jobs.next, 2);
        assert!(!polls.failed.load(Ordering::Acquire));
    }
}

#[tokio::test]
async fn a_closed_poll_registry_never_reopens_for_a_late_resume() {
    let polls = Arc::new(Polls::default());
    polls.jobs.lock().unwrap().closed = true;
    let attempt = polls.resume(1, || panic!("closed worker ran")).await;
    assert!(matches!(attempt, Err(e) if e.code == "busy"));
    assert_eq!(polls.jobs.lock().unwrap().next, 0);
}
