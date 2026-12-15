//! Per-owner index of recently applied originals. A retry with the same
//! digest replays the recorded revision; another digest conflicts. Retention
//! is bounded; duplicate protection beyond it is the durable ledger's, as for
//! [`crate::Receipt`]s.
use super::Refusal;
use crate::ids::OriginalId;
use std::collections::{HashMap, VecDeque};

#[derive(Clone)]
pub(super) struct Originals<A = (), K = OriginalId> {
    applied: HashMap<K, (Box<str>, u64, A)>,
    order: VecDeque<K>,
    capacity: usize,
}

impl Originals {
    pub(super) fn check(&self, id: &OriginalId, digest: &str) -> Result<Option<u64>, Refusal> {
        self.check_with(id, digest, |_| Ok(()))
    }

    pub(super) fn record(&mut self, id: &OriginalId, digest: &str, revision: u64) {
        self.record_with(id, digest, revision, ());
    }
}

impl<A, K: Eq + std::hash::Hash + Clone> Originals<A, K> {
    pub(super) fn new(capacity: usize) -> Self {
        Self {
            applied: HashMap::new(),
            order: VecDeque::new(),
            capacity: capacity.max(1),
        }
    }

    /// Validate current authority before disclosing a saved revision or a conflict.
    pub(super) fn check_with(
        &self,
        id: &K,
        digest: &str,
        authorize: impl FnOnce(&A) -> Result<(), Refusal>,
    ) -> Result<Option<u64>, Refusal> {
        let Some((saved, revision, scope)) = self.applied.get(id) else {
            return Ok(None);
        };
        authorize(scope)?;
        if saved.as_ref() != digest {
            return Err(Refusal::Conflict);
        }
        Ok(Some(*revision))
    }

    pub(super) fn record_with(&mut self, id: &K, digest: &str, revision: u64, scope: A) {
        if self
            .applied
            .insert(id.clone(), (digest.into(), revision, scope))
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

    /// Capture only the issuer of the exact decision just published.
    pub(super) fn scope(&self, id: &K, digest: &str, revision: u64) -> Option<&A> {
        let (saved, applied, scope) = self.applied.get(id)?;
        (saved.as_ref() == digest && *applied == revision).then_some(scope)
    }

    /// Forget originals whose writes were refused, so a retry is decided
    /// afresh against the reloaded state.
    pub(super) fn forget_revisions(&mut self, revisions: &std::collections::BTreeSet<u64>) {
        self.applied.retain(|_, (_, r, _)| !revisions.contains(r));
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
