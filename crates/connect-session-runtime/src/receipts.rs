//! Per-owner index from original ID to its small current receipt. Ordinary
//! status reads this instead of the journal. Eviction removes only terminal
//! receipts; duplicate protection beyond hot retention stays in the ledger.
use crate::ids::OriginalId;
use std::collections::hash_map::Entry;
use std::collections::{HashMap, VecDeque};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReceiptState {
    Accepted,
    Preparing,
    Publishing,
    Uncertain,
    /// The successor serves; the old receiver may still be draining.
    Published {
        route_generation: u64,
    },
    Cancelled,
    Expired,
    Revoked,
    Refused(&'static str),
}

impl ReceiptState {
    pub fn is_terminal(&self) -> bool {
        matches!(
            self,
            Self::Published { .. }
                | Self::Cancelled
                | Self::Expired
                | Self::Revoked
                | Self::Refused(_)
        )
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Receipt {
    pub original: OriginalId,
    pub digest: String,
    pub state: ReceiptState,
    /// Increments on every change so a client can detect a new answer.
    pub revision: u64,
}

/// What [`ReceiptIndex::accept`] did with an original.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Admission<'a> {
    /// Recorded at Accepted, revision 1.
    New,
    /// Already held with the same digest: the stored receipt, unchanged.
    Replay(&'a Receipt),
    /// Already held with another digest: nothing changed.
    Conflict,
}

pub(crate) struct ReceiptIndex {
    receipts: HashMap<OriginalId, Receipt>,
    terminal: VecDeque<OriginalId>,
    capacity: usize,
}

impl ReceiptIndex {
    pub(crate) fn new(capacity: usize) -> Self {
        Self {
            receipts: HashMap::new(),
            terminal: VecDeque::new(),
            capacity: capacity.max(1),
        }
    }

    pub(crate) fn get(&self, original: &OriginalId) -> Option<&Receipt> {
        self.receipts.get(original)
    }

    /// Record a new original at Accepted, revision 1. An original already
    /// held is never overwritten: the same digest is a replay and gets the
    /// existing receipt back unchanged; another digest is a conflict.
    pub(crate) fn accept(&mut self, original: &OriginalId, digest: &str) -> Admission<'_> {
        match self.receipts.entry(original.clone()) {
            Entry::Occupied(held) => {
                let held = held.into_mut();
                if held.digest == digest {
                    Admission::Replay(held)
                } else {
                    Admission::Conflict
                }
            }
            Entry::Vacant(slot) => {
                slot.insert(Receipt {
                    original: original.clone(),
                    digest: digest.into(),
                    state: ReceiptState::Accepted,
                    revision: 1,
                });
                Admission::New
            }
        }
    }

    /// Move a receipt to `state`. A terminal receipt is final: any change
    /// from a terminal state is refused (orchestration/connect.yaml gives
    /// the terminal states no outgoing rows), so the receipt a client was
    /// told never changes and the eviction queue holds each original once.
    /// Returns whether the receipt changed.
    pub(crate) fn set(&mut self, original: &OriginalId, state: ReceiptState) -> bool {
        let Some(receipt) = self.receipts.get_mut(original) else {
            return false;
        };
        if receipt.state == state || receipt.state.is_terminal() {
            return false;
        }
        let terminal = state.is_terminal();
        receipt.state = state;
        receipt.revision += 1;
        if terminal {
            self.terminal.push_back(original.clone());
            while self.terminal.len() > self.capacity {
                if let Some(old) = self.terminal.pop_front() {
                    self.receipts.remove(&old);
                }
            }
        }
        true
    }

    pub(crate) fn len(&self) -> usize {
        self.receipts.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn id(s: &str) -> OriginalId {
        OriginalId::new(s).unwrap()
    }

    fn terminal_states() -> Vec<ReceiptState> {
        vec![
            ReceiptState::Published {
                route_generation: 3,
            },
            ReceiptState::Cancelled,
            ReceiptState::Expired,
            ReceiptState::Revoked,
            ReceiptState::Refused("preparation"),
        ]
    }

    fn every_state() -> Vec<ReceiptState> {
        let mut all = vec![
            ReceiptState::Accepted,
            ReceiptState::Preparing,
            ReceiptState::Publishing,
            ReceiptState::Uncertain,
            ReceiptState::Published {
                route_generation: 4,
            },
            ReceiptState::Refused("other"),
        ];
        all.extend(terminal_states());
        all
    }

    #[test]
    fn a_terminal_receipt_never_changes_again() {
        for end in terminal_states() {
            let mut index = ReceiptIndex::new(8);
            let o = id("op-1");
            index.accept(&o, "d");
            assert!(index.set(&o, ReceiptState::Preparing));
            assert!(index.set(&o, end.clone()));
            let settled = index.get(&o).cloned().unwrap();
            assert_eq!(settled.revision, 3);
            for next in every_state() {
                assert!(!index.set(&o, next.clone()), "{end:?} -> {next:?}");
                assert_eq!(index.get(&o), Some(&settled), "{end:?} -> {next:?}");
            }
        }
    }

    /// Without the guard, terminal -> Preparing -> terminal queued the
    /// original twice, and the second push evicted it while it was the
    /// newest terminal receipt.
    #[test]
    fn a_refused_change_keeps_the_eviction_queue_to_one_entry_per_original() {
        let mut index = ReceiptIndex::new(1);
        let (a, b) = (id("op-a"), id("op-b"));
        index.accept(&a, "d");
        index.set(&a, ReceiptState::Cancelled);
        index.set(&a, ReceiptState::Preparing);
        index.set(&a, ReceiptState::Expired);
        assert_eq!(
            index.get(&a).map(|r| &r.state),
            Some(&ReceiptState::Cancelled)
        );
        assert_eq!(index.terminal.len(), 1);
        index.accept(&b, "d");
        assert_eq!(index.len(), 2, "b is live, a is the one terminal receipt");
        index.set(&b, ReceiptState::Revoked);
        assert_eq!(index.get(&a), None, "a, the oldest terminal, is evicted");
        assert_eq!(
            index.get(&b).map(|r| &r.state),
            Some(&ReceiptState::Revoked)
        );
        assert_eq!(index.len(), 1);
    }

    #[test]
    fn non_terminal_states_still_move_freely_and_count_revisions() {
        let mut index = ReceiptIndex::new(8);
        let o = id("op-1");
        assert!(!index.set(&o, ReceiptState::Preparing), "unknown original");
        index.accept(&o, "d");
        for (state, revision) in [
            (ReceiptState::Preparing, 2),
            (ReceiptState::Publishing, 3),
            (ReceiptState::Uncertain, 4),
            (ReceiptState::Preparing, 5),
            (ReceiptState::Publishing, 6),
        ] {
            assert!(index.set(&o, state.clone()));
            assert_eq!(
                index.get(&o).map(|r| (&r.state, r.revision)),
                Some((&state, revision))
            );
        }
        assert!(!index.set(&o, ReceiptState::Publishing), "same state");
        assert_eq!(index.get(&o).map(|r| r.revision), Some(6));
        assert!(index.terminal.is_empty());
    }

    #[test]
    fn accept_never_overwrites_a_held_receipt() {
        let mut index = ReceiptIndex::new(8);
        let o = id("op-1");
        assert_eq!(index.accept(&o, "d1"), Admission::New);
        index.set(&o, ReceiptState::Preparing);
        let held = index.get(&o).cloned().unwrap();
        assert_eq!(index.accept(&o, "d1"), Admission::Replay(&held));
        assert_eq!(index.accept(&o, "d2"), Admission::Conflict);
        assert_eq!(
            index.get(&o),
            Some(&held),
            "state, digest and revision kept"
        );
        // A terminal receipt is not reopened by a replayed accept either.
        index.set(&o, ReceiptState::Cancelled);
        let settled = index.get(&o).cloned().unwrap();
        assert_eq!(index.accept(&o, "d1"), Admission::Replay(&settled));
        assert_eq!(index.accept(&o, "d2"), Admission::Conflict);
        assert_eq!(index.get(&o), Some(&settled));
        assert_eq!(index.terminal.len(), 1);
        // A new original is unaffected.
        let other = id("op-2");
        assert_eq!(index.accept(&other, "d2"), Admission::New);
        assert_eq!(
            index
                .get(&other)
                .map(|r| (&r.state, r.revision, r.digest.as_str())),
            Some((&ReceiptState::Accepted, 1, "d2"))
        );
    }
}
