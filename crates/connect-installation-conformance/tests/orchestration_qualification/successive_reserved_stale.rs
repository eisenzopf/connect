//! Order a real candidate disconnect on either side of the durable reservation.
//! The gate pauses one signed control operation and leaves the media pumps running.
use super::*;
use std::collections::BTreeMap;
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use tokio::sync::Notify;

const BEFORE: &str = "before-owned-handoff-reservation";
const RESERVED: &str = "owned-handoff-reserved";
pub(super) const PHYSICAL_CLOSED: &str = "observed-physical-eof-before-retirement";
pub(super) const AWAITING_RETIREMENT: &str = "awaiting-candidate-retirement";

struct Checkpoint {
    entered: Notify,
    released: Mutex<bool>,
    release: Condvar,
}

type Key = (String, &'static str);

fn checkpoints() -> &'static Mutex<BTreeMap<Key, Arc<Checkpoint>>> {
    static CHECKPOINTS: OnceLock<Mutex<BTreeMap<Key, Arc<Checkpoint>>>> = OnceLock::new();
    CHECKPOINTS.get_or_init(Mutex::default)
}

pub(super) struct Barrier {
    key: Key,
    checkpoint: Arc<Checkpoint>,
}

impl Barrier {
    pub(super) fn arm(record: &str, phase: &'static str) -> Self {
        assert!(matches!(
            phase,
            BEFORE | RESERVED | PHYSICAL_CLOSED | AWAITING_RETIREMENT
        ));
        let key = (record.to_owned(), phase);
        let checkpoint = Arc::new(Checkpoint {
            entered: Notify::new(),
            released: Mutex::new(false),
            release: Condvar::new(),
        });
        assert!(checkpoints()
            .lock()
            .unwrap()
            .insert(key.clone(), checkpoint.clone())
            .is_none());
        Self { key, checkpoint }
    }

    pub(super) async fn wait(&self) {
        tokio::time::timeout(Duration::from_secs(6), self.checkpoint.entered.notified())
            .await
            .expect("the original handoff reached its requested reservation boundary");
    }

    pub(super) fn release(self) {
        drop(self);
    }
}

impl Drop for Barrier {
    fn drop(&mut self) {
        checkpoints().lock().unwrap().remove(&self.key);
        *self.checkpoint.released.lock().unwrap() = true;
        self.checkpoint.release.notify_all();
    }
}

pub(super) fn observed(record: &str, phase: &str) {
    let phase = match phase {
        BEFORE => BEFORE,
        RESERVED => RESERVED,
        PHYSICAL_CLOSED => PHYSICAL_CLOSED,
        AWAITING_RETIREMENT => AWAITING_RETIREMENT,
        _ => return,
    };
    let checkpoint = checkpoints()
        .lock()
        .unwrap()
        .get(&(record.to_owned(), phase))
        .cloned();
    if let Some(checkpoint) = checkpoint {
        checkpoint.entered.notify_one();
        // The ordinary server's control worker is at a tracing checkpoint
        // outside the physical turn. The bounded guard also releases on panic.
        let (_released, timeout) = checkpoint
            .release
            .wait_timeout_while(
                checkpoint.released.lock().unwrap(),
                Duration::from_secs(15),
                |released| !*released,
            )
            .unwrap_or_else(|e| e.into_inner());
        assert!(
            !timeout.timed_out(),
            "the test did not release the handoff checkpoint"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn co_r025_lost_candidate_after_reservation_settles_only_the_unstarted_intent() {
    super::successive_stale::verify(RESERVED, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn co_r025_reserved_handoff_waits_for_delayed_candidate_retirement() {
    super::successive_stale::verify(RESERVED, true).await;
}
