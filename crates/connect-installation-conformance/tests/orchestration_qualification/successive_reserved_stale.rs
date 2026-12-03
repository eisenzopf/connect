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

#[derive(Clone, Copy, PartialEq, Eq)]
enum GateState {
    Held,
    Released,
    TimedOut,
}

struct Checkpoint {
    entered: Notify,
    state: Mutex<GateState>,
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
            state: Mutex::new(GateState::Held),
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
            .unwrap_or_else(|_| panic!("checkpoint {:?} was never reached", self.key));
    }

    pub(super) fn release(self) {
        let observed = self.unpark();
        assert!(
            observed != GateState::TimedOut,
            "test exceeded the hold for {:?}",
            self.key
        );
    }

    fn unpark(&self) -> GateState {
        let mut state = self
            .checkpoint
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let prior = *state;
        *state = GateState::Released;
        self.checkpoint.release.notify_all();
        prior
    }
}

impl Drop for Barrier {
    fn drop(&mut self) {
        checkpoints()
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&self.key);
        self.unpark();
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
        // Seeing the exact waiter is enough. The EOF gate already holds the
        // candidate's journal write, so the control worker can keep running.
        if phase == AWAITING_RETIREMENT {
            return;
        }
        // This synchronous subscriber may run on a Tokio I/O worker. Hand its
        // scheduler off while this exact control task is parked. The watchdog
        // records an expired hold for the driver without panicking in service code.
        tokio::task::block_in_place(|| {
            let (mut state, timeout) = checkpoint
                .release
                .wait_timeout_while(
                    checkpoint.state.lock().unwrap_or_else(|e| e.into_inner()),
                    Duration::from_secs(15),
                    |current| *current == GateState::Held,
                )
                .unwrap_or_else(|e| e.into_inner());
            if timeout.timed_out() && *state == GateState::Held {
                *state = GateState::TimedOut;
                eprintln!("qualification checkpoint timed out record={record} phase={phase}");
            }
        });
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
