//! Commit-hook side never calls the Store or waits for the reconnect worker.
use connect_store::{StoreChange, StoreChangeSignal};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};
use tokio::sync::{mpsc, Notify};

pub(super) struct Inputs {
    tx: mpsc::Sender<String>,
    recover: AtomicBool,
    authority: AtomicBool,
    pub wake: Notify,
}

impl Inputs {
    pub fn new(bound: usize) -> (Arc<Self>, mpsc::Receiver<String>) {
        let (tx, rx) = mpsc::channel(bound);
        (
            Arc::new(Self {
                tx,
                recover: AtomicBool::new(false),
                authority: AtomicBool::new(false),
                wake: Notify::new(),
            }),
            rx,
        )
    }
    pub fn recover(&self) -> bool {
        self.recover.swap(false, Ordering::AcqRel)
    }
    pub fn authority(&self) -> bool {
        self.authority.swap(false, Ordering::AcqRel)
    }
}

impl StoreChangeSignal for Inputs {
    fn changed(&self, change: &StoreChange) {
        match change {
            StoreChange::SessionInput(sid) => {
                if self.tx.try_send(sid.clone()).is_err() {
                    self.recover.store(true, Ordering::Release);
                }
            }
            StoreChange::RecoverSessions => self.recover.store(true, Ordering::Release),
            StoreChange::PeerAuthority | StoreChange::SessionAuthority => {
                self.authority.store(true, Ordering::Release)
            }
            _ => return,
        }
        self.wake.notify_one();
    }
}

#[tokio::test]
async fn idle_and_unrelated_commits_do_not_wake_reconnect_and_overflow_is_recoverable() {
    let (signal, mut rx) = Inputs::new(1);
    signal.committed();
    signal.changed(&StoreChange::SessionLifecycle);
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(10), signal.wake.notified())
            .await
            .is_err()
    );
    signal.changed(&StoreChange::SessionInput("a".into()));
    signal.changed(&StoreChange::SessionInput("b".into()));
    signal.wake.notified().await;
    assert_eq!(rx.try_recv().unwrap(), "a");
    assert!(signal.recover());
    assert!(!signal.recover());
    assert!(!signal.authority());
    signal.changed(&StoreChange::PeerAuthority);
    assert!(signal.authority());
    assert!(!signal.authority());
}
