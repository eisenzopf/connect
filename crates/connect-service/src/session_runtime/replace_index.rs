//! Live replacement lookups. A target receives the public durable record ID
//! while the executor uses a tenant and principal scoped original. Publish
//! the association under the same lock as acceptance, before waking waiters.
use super::*;
use crate::session_runtime::replace_submit::Named;

#[derive(Default)]
pub(super) struct Index {
    originals: HashMap<OriginalId, Live>,
    by_record: HashMap<String, OriginalId>,
}

impl std::ops::Deref for Index {
    type Target = HashMap<OriginalId, Live>;
    fn deref(&self) -> &Self::Target {
        &self.originals
    }
}

impl Index {
    pub(super) fn get_mut(&mut self, original: &OriginalId) -> Option<&mut Live> {
        self.originals.get_mut(original)
    }

    pub(super) fn insert(&mut self, original: OriginalId, entry: Live) {
        debug_assert!(!self.originals.contains_key(&original));
        self.originals.insert(original, entry);
    }

    pub(super) fn accept(
        &mut self,
        original: &OriginalId,
        accepted: AcceptedRef,
    ) -> DurableOutcome {
        let Some(entry) = self.originals.get_mut(original) else {
            return DurableOutcome::Refused;
        };
        if accepted.key != entry.record.key
            || accepted.record_id.is_empty()
            || self
                .by_record
                .get(&accepted.record_id)
                .is_some_and(|id| id != original)
        {
            entry.settle_accept(Some(ReplaceRefusal::Conflict));
            return DurableOutcome::Refused;
        }
        self.by_record
            .insert(accepted.record_id.clone(), original.clone());
        entry.created_at = accepted.created_at;
        entry.accepted = Some(accepted);
        entry.settle_accept(None);
        DurableOutcome::Committed
    }

    pub(super) fn target(&self, record: &str) -> Option<(&OriginalId, &Live)> {
        let original = self.by_record.get(record)?;
        let entry = self.originals.get(original)?;
        if entry.accepted.as_ref()?.record_id != record
            || entry.finished.is_some()
            || entry.replayed.is_some()
            || entry.cancel_requested
            || entry.finishing
            || entry.owed.is_some()
            || entry.record.expires_at? <= i64::try_from(wall_ms()?).ok()?
        {
            return None;
        }
        Some((original, entry))
    }

    pub(super) fn remove(&mut self, original: &OriginalId) {
        if let Some(accepted) = self.originals.remove(original).and_then(|l| l.accepted) {
            self.by_record.remove(&accepted.record_id);
        }
    }
}

impl<S: DurableSink, M: ReplaceMedia> Replacer<S, M> {
    /// Resolve only a live target. The record ID is a selector, never proof
    /// of the signing participant, device, credential or Session.
    pub(crate) fn find_record(
        &self,
        record: &str,
    ) -> Option<(OperationKey, OriginalId, SlotRef, Named)> {
        let live = self.carriers.lock();
        let (original, entry) = live.target(record)?;
        Some((
            entry.record.key.clone(),
            original.clone(),
            entry.slot,
            entry.named.clone(),
        ))
    }
}
