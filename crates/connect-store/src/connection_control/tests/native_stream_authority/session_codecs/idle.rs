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
fn codec_recovery_wakes_once_when_the_read_guard_releases_after_admission_timeout() {
    let pair = CodecPair::new();
    let f = &pair.f;
    let retired = pair.first("before");
    let current = pair.first("replacement");
    let read = f.store.read_runtime_codec(&current).unwrap();
    let scope = crate::AuthorityScope::conversation(&f.cid, crate::AuthorityMode::Write).unwrap();
    let mut wait = crate::NativeRecoveryWait::default();
    assert_eq!(
        wait.signal_authority(&f.store, &[scope.clone()])
            .err()
            .unwrap()
            .code,
        "authority-busy"
    );
    let count = Arc::new(Count::default());
    let wake = Waker::from(count.clone());
    let mut cx = Context::from_waker(&wake);
    {
        let mut notified = std::pin::pin!(wait.released());
        assert!(notified.as_mut().poll(&mut cx).is_pending());
        drop(read);
        assert_eq!(count.0.load(Ordering::Relaxed), 1);
        assert!(notified.as_mut().poll(&mut cx).is_ready());
    }
    assert!(!wait.blocked());
    drop(wait.signal_authority(&f.store, &[scope]).unwrap());
    assert!(std::pin::pin!(wait.released())
        .as_mut()
        .poll(&mut cx)
        .is_pending());
    assert!(f.store.read_runtime_codec(&retired).is_err());
    assert!(f.store.read_runtime_codec(&current).unwrap().current());
}
