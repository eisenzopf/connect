//! Per-owner index of recently applied originals. A retry with the same
//! digest replays the recorded revision; another digest conflicts. Retention
//! is bounded; duplicate protection beyond it is the durable ledger's, as for
//! [`crate::Receipt`]s.
use super::Refusal;
use crate::ids::OriginalId;
use std::collections::{HashMap, VecDeque};

pub(super) struct Originals {
    applied: HashMap<OriginalId, (Box<str>, u64)>,
    order: VecDeque<OriginalId>,
    capacity: usize,
}

impl Originals {
    pub(super) fn new(capacity: usize) -> Self {
        Self {
            applied: HashMap::new(),
            order: VecDeque::new(),
            capacity: capacity.max(1),
        }
    }

    /// `Ok(Some(revision))` replays, `Ok(None)` is new.
    pub(super) fn check(&self, id: &OriginalId, digest: &str) -> Result<Option<u64>, Refusal> {
        match self.applied.get(id) {
            None => Ok(None),
            Some((d, revision)) if &**d == digest => Ok(Some(*revision)),
            Some(_) => Err(Refusal::Conflict),
        }
    }

    pub(super) fn record(&mut self, id: &OriginalId, digest: &str, revision: u64) {
        if self
            .applied
            .insert(id.clone(), (digest.into(), revision))
            .is_none()
        {
            self.order.push_back(id.clone());
        }
        while self.order.len() > self.capacity {
            if let Some(old) = self.order.pop_front() {
                self.applied.remove(&old);
            }
        }
    }

    /// Forget originals whose writes were refused, so a retry is decided
    /// afresh against the reloaded state.
    pub(super) fn forget_revisions(&mut self, revisions: &std::collections::BTreeSet<u64>) {
        self.applied.retain(|_, (_, r)| !revisions.contains(r));
        let applied = &self.applied;
        self.order.retain(|id| applied.contains_key(id));
    }

    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.applied.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn o(s: &str) -> OriginalId {
        OriginalId::new(s).unwrap()
    }

    #[test]
    fn replays_same_digest_conflicts_on_another_and_stays_bounded() {
        let mut index = Originals::new(2);
        assert_eq!(index.check(&o("a"), "x"), Ok(None));
        index.record(&o("a"), "x", 4);
        assert_eq!(index.check(&o("a"), "x"), Ok(Some(4)));
        assert_eq!(index.check(&o("a"), "y"), Err(Refusal::Conflict));
        index.record(&o("b"), "x", 5);
        index.record(&o("c"), "x", 6);
        assert_eq!(index.len(), 2);
        assert_eq!(index.check(&o("a"), "x"), Ok(None), "evicted oldest");
    }
}
