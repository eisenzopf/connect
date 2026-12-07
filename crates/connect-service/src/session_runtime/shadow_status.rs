//! RT-8 first slice: ordinary status beside the Store. Each status read the
//! Store answers for a replacement the owner followed is also answered from
//! the owner's receipt index, without SQL, and the two are compared and
//! counted. The Store's answer is still the one returned.
//!
//! The owner settles after the Store's own terminal write, so it may briefly
//! trail the Store; it may also lead it while the Store retries a terminal
//! write. Only a different outcome (or a terminal owner receipt beside a
//! Store that has not begun its commit) is a contradiction.
use connect_protocol::transitions::OperationState;
use connect_session_runtime::{OriginalId, ReceiptState, SlotRef};
use std::collections::{HashMap, VecDeque};
use std::sync::{
    atomic::{AtomicU64, Ordering},
    Mutex,
};

const TARGET: &str = "connect_service::session_runtime";
/// Followed originals kept for status comparison, oldest evicted first.
const CAPACITY: usize = 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Relation {
    Agree,
    /// The owner has not yet reached the Store's phase.
    Behind,
    /// The owner reached a later phase than the Store's record.
    Ahead,
    Contradict,
}

#[derive(Default)]
pub(crate) struct StatusShadow {
    originals: Mutex<(HashMap<String, SlotRef>, VecDeque<String>)>,
    pub(crate) agreed: AtomicU64,
    pub(crate) behind: AtomicU64,
    pub(crate) ahead: AtomicU64,
    pub(crate) contradicted: AtomicU64,
    /// Followed, but the owner no longer holds a receipt (evicted or closed).
    pub(crate) missing: AtomicU64,
}

/// 1 preparing, 2 committing, 3 terminal; the bool is a successful outcome.
fn store_rank(state: OperationState) -> (u8, bool) {
    match state {
        OperationState::Accepted | OperationState::Preparing | OperationState::Ready => (1, false),
        OperationState::Committing | OperationState::Interrupted | OperationState::Unknown => {
            (2, false)
        }
        OperationState::Completed => (3, true),
        OperationState::Cancelled | OperationState::Failed => (3, false),
    }
}

fn owner_rank(state: &ReceiptState) -> (u8, bool) {
    match state {
        ReceiptState::Accepted | ReceiptState::Preparing => (1, false),
        ReceiptState::Publishing | ReceiptState::Uncertain => (2, false),
        ReceiptState::Published { .. } => (3, true),
        ReceiptState::Cancelled
        | ReceiptState::Expired
        | ReceiptState::Revoked
        | ReceiptState::Refused(_) => (3, false),
    }
}

pub(crate) fn relation(store: OperationState, owner: &ReceiptState) -> Relation {
    let (s, s_ok) = store_rank(store);
    let (o, o_ok) = owner_rank(owner);
    match (s, o) {
        (3, 3) if s_ok == o_ok => Relation::Agree,
        (3, 3) => Relation::Contradict,
        // A terminal owner beside a Store that never began its commit.
        (1, 3) => Relation::Contradict,
        _ if s == o => Relation::Agree,
        _ if o < s => Relation::Behind,
        _ => Relation::Ahead,
    }
}

impl StatusShadow {
    pub(crate) fn register(&self, operation: &str, slot: SlotRef) {
        let Ok(mut guard) = self.originals.lock() else {
            return;
        };
        let (map, order) = &mut *guard;
        if map.insert(operation.to_owned(), slot).is_none() {
            order.push_back(operation.to_owned());
            while order.len() > CAPACITY {
                if let Some(old) = order.pop_front() {
                    map.remove(&old);
                }
            }
        }
    }

    pub(crate) fn slot(&self, operation: &str) -> Option<SlotRef> {
        self.originals.lock().ok()?.0.get(operation).copied()
    }

    pub(crate) fn record(
        &self,
        operation: &str,
        store: OperationState,
        owner: Option<&ReceiptState>,
    ) {
        let Some(owner) = owner else {
            self.missing.fetch_add(1, Ordering::Relaxed);
            return;
        };
        let relation = relation(store, owner);
        let counter = match relation {
            Relation::Agree => &self.agreed,
            Relation::Behind => &self.behind,
            Relation::Ahead => &self.ahead,
            Relation::Contradict => &self.contradicted,
        };
        let n = counter.fetch_add(1, Ordering::Relaxed) + 1;
        if relation == Relation::Contradict {
            tracing::warn!(target: TARGET, operation, store = store.as_str(), ?owner,
                "Owner status contradicts the Store");
        } else if relation != Relation::Agree && n.is_power_of_two() {
            tracing::debug!(target: TARGET, operation, store = store.as_str(), ?owner,
                ?relation, "Owner status differs in phase");
        }
    }

    pub(crate) fn summary(&self) -> [u64; 5] {
        [
            self.agreed.load(Ordering::Relaxed),
            self.behind.load(Ordering::Relaxed),
            self.ahead.load(Ordering::Relaxed),
            self.contradicted.load(Ordering::Relaxed),
            self.missing.load(Ordering::Relaxed),
        ]
    }
}

impl super::SessionRuntime {
    /// Compare one Store status answer with the owner's receipt.
    pub(crate) fn shadow_status(&self, operation: &str, store: OperationState) {
        let Some(slot) = self.status.slot(operation) else {
            return;
        };
        let Ok(original) = OriginalId::new(operation) else {
            return;
        };
        let receipt = self.receipt(slot, &original).ok().flatten();
        self.status
            .record(operation, store, receipt.as_ref().map(|r| &r.state));
    }
}
