//! An invitation waits on its own Session even when a different commit
//! has arrived. The hint never substitutes for the cancellation record.
use super::*;
use std::future::Future;
use std::pin::pin;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};
use std::task::{Context, Wake, Waker};

#[path = "invitation_activation.rs"]
mod activation;

#[derive(Default)]
struct Wakes(AtomicUsize);
impl Wake for Wakes {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

#[test]
fn session_invitations_park_without_a_reader_and_late_waiters_recover_the_exact_cancellation() {
    let f = Fixture::new();
    f.apply(0, f.invite());
    let mut other = f.invite();
    other.operation_id = "parallel-invite".into();
    other.session_id = "parallel-session".into();
    f.apply(0, other);
    f.store.load_runtime_memberships().unwrap();
    let sources = invitation_sources(&f, "invite");
    let source = &sources[0];
    let other = invitation_sources(&f, "parallel-invite").remove(0);
    let calls = Arc::new(Wakes::default());
    let waker = Waker::from(calls.clone());
    let mut cx = Context::from_waker(&waker);
    let mut early = pin!(source.cancellation_hint("main-session").unwrap());
    let mut independent = pin!(other.cancellation_hint("parallel-session").unwrap());
    let mut racing = pin!(sources[1].cancellation_hint("main-session").unwrap());
    {
        let _occupied = f.store.connection().unwrap();
        assert!(early.as_mut().poll(&mut cx).is_pending());
        assert!(independent.as_mut().poll(&mut cx).is_pending());
    }
    f.store.create_identity("independent").unwrap();
    assert_eq!(calls.0.load(Ordering::Relaxed), 0);
    let cancel = f.request(
        "cancel-pending",
        Some(0),
        Action::Cancel {
            reason_code: 487,
            reason: "cancelled-by-owner".into(),
        },
    );
    f.apply(0, cancel);
    assert_eq!(calls.0.load(Ordering::Relaxed), 1);
    assert!(early.as_mut().poll(&mut cx).is_ready());
    assert!(racing.as_mut().poll(&mut cx).is_ready());
    assert!(independent.as_mut().poll(&mut cx).is_pending());
    assert!(source.cancellation_hint("main-session").is_none());
    assert!(f
        .store
        .session_invitation_cancellation_template(&other)
        .unwrap()
        .is_none());
    for source in &sources {
        let row = f
            .store
            .session_invitation_cancellation_template(source)
            .unwrap()
            .unwrap();
        assert_eq!(row.reason, "cancelled-by-owner");
        assert_eq!(row.session_id, "main-session");
    }
}
