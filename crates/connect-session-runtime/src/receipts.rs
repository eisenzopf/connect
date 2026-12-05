//! Per-owner index from original ID to its small current receipt. Ordinary
//! status reads this instead of the journal. Eviction removes only terminal
//! receipts; duplicate protection beyond hot retention stays in the ledger.
use crate::ids::OriginalId;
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

    pub(crate) fn accept(&mut self, original: &OriginalId, digest: &str) {
        self.receipts.insert(
            original.clone(),
            Receipt {
                original: original.clone(),
                digest: digest.into(),
                state: ReceiptState::Accepted,
                revision: 1,
            },
        );
    }

    pub(crate) fn set(&mut self, original: &OriginalId, state: ReceiptState) {
        let Some(receipt) = self.receipts.get_mut(original) else {
            return;
        };
        if receipt.state == state {
            return;
        }
        let terminal = state.is_terminal() && !receipt.state.is_terminal();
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
    }

    pub(crate) fn len(&self) -> usize {
        self.receipts.len()
    }
}
