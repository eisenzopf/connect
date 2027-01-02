//! Live replacement lookups. A target receives the public durable record ID
//! while the executor uses a tenant and principal scoped original. Publish
//! the association under the same lock as acceptance, before waking waiters.
use super::*;
use crate::session_runtime::replace_submit::Named;

#[derive(Default)]
pub(super) struct Index {
    originals: HashMap<OriginalId, Live>,
    // A weak incarnation avoids removing a newer admission after a
    // terminal entry was explicitly forgotten and then readmitted.
    recent: std::collections::VecDeque<(OriginalId, Weak<OnceLock<operations::SealedResult>>)>,
    by_record: HashMap<String, OriginalId>,
    by_incumbent: HashMap<ConnectionId, std::collections::HashSet<OriginalId>>,
    by_target: HashMap<(SlotRef, ConnectionId), std::collections::HashSet<OriginalId>>,
    /// Moves by the pending connection whose public name the client chose.
    by_candidate: HashMap<String, std::collections::HashSet<OriginalId>>,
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
        self.by_incumbent
            .entry(entry.old.clone())
            .or_default()
            .insert(original.clone());
        self.by_target
            .entry((entry.slot, entry.new.clone()))
            .or_default()
            .insert(original.clone());
        if let Some(name) = &entry.scope.candidate {
            self.by_candidate
                .entry(name.clone())
                .or_default()
                .insert(original.clone());
        }
        self.originals.insert(original, entry);
    }

    pub(super) fn moving(
        &self,
        connection: &ConnectionId,
    ) -> Vec<(OriginalId, SlotRef, ParticipantId)> {
        self.by_incumbent
            .get(connection)
            .into_iter()
            .flatten()
            .filter_map(|id| {
                let entry = self.get(id)?;
                (!entry.closed && entry.finished.is_none() && entry.replayed.is_none())
                    .then(|| (id.clone(), entry.slot, entry.participant.clone()))
            })
            .collect()
    }

    pub(super) fn successors(&self, slot: SlotRef, connection: &ConnectionId) -> Vec<OriginalId> {
        self.by_target
            .get(&(slot, connection.clone()))
            .into_iter()
            .flatten()
            .cloned()
            .collect()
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

    /// Whether a move keeps this public name for its new connection: the name
    /// of the pending connection that the client chose, or the one made from
    /// the move's record. A cancelled or failed move keeps it for as long as
    /// it is retained here. A completed move has handed it to a connection.
    fn reserves(&self, connection: &str) -> bool {
        let made = connection
            .strip_prefix("replacement_")
            .and_then(|record| self.by_record.get(record));
        let chosen = self.by_candidate.get(connection).into_iter().flatten();
        made.into_iter()
            .chain(chosen)
            .filter_map(|original| self.originals.get(original))
            .any(|entry| {
                entry.accept_refused.is_none()
                    && entry
                        .finished
                        .as_ref()
                        .is_none_or(|record| record.state != DurableState::Completed)
            })
    }

    /// The entry a status answer may describe. `target` ends as soon as the
    /// result is being saved, because nothing may act on the move any more.
    /// The answer still says "committing" then, so what it describes stays
    /// readable until the finished record replaces it.
    pub(super) fn reported(&self, record: &str) -> Option<&Live> {
        let entry = self.originals.get(self.by_record.get(record)?)?;
        (entry.accepted.as_ref()?.record_id == record
            && entry.prepared
            && entry.finished.is_none()
            && entry.replayed.is_none()
            && !entry.closed)
            .then_some(entry)
    }

    pub(super) fn remember(&mut self, original: &OriginalId, limit: usize) {
        let Some(entry) = self.originals.get(original) else {
            return;
        };
        if !entry.closed {
            return;
        }
        self.recent
            .push_back((original.clone(), Arc::downgrade(&entry.result_json)));
        while self.recent.len() > limit {
            let Some((id, stamp)) = self.recent.pop_front() else {
                break;
            };
            if self
                .originals
                .get(&id)
                .is_some_and(|old| old.closed && stamp.ptr_eq(&Arc::downgrade(&old.result_json)))
            {
                self.remove(&id);
            }
        }
    }

    pub(super) fn remove(&mut self, original: &OriginalId) {
        fn unlink<K: std::hash::Hash + Eq>(
            map: &mut HashMap<K, std::collections::HashSet<OriginalId>>,
            key: K,
            id: &OriginalId,
        ) {
            if let std::collections::hash_map::Entry::Occupied(mut entry) = map.entry(key) {
                entry.get_mut().remove(id);
                if entry.get().is_empty() {
                    entry.remove();
                }
            }
        }
        let Some(entry) = self.originals.remove(original) else {
            return;
        };
        unlink(&mut self.by_incumbent, entry.old, original);
        unlink(&mut self.by_target, (entry.slot, entry.new), original);
        if let Some(name) = entry.scope.candidate {
            unlink(&mut self.by_candidate, name, original);
        }
        if let Some(accepted) = entry.accepted {
            self.by_record.remove(&accepted.record_id);
        }
    }
}

impl<S: DurableSink, M: ReplaceMedia> Replacer<S, M> {
    /// Only a move's own target may be offered under its reserved name. A
    /// chosen name is in use until the move is accepted. A made name carries
    /// the record ID, a keyed permutation that no client can compute before.
    pub(crate) fn reserves_connection(&self, connection: &str) -> bool {
        self.carriers.lock().reserves(connection)
    }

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

impl<S: DurableSink, M: ReplaceMedia> Replacer<S, M> {
    /// Unlike a live target this is a bounded read-only receipt. No
    /// recovered record, unknown attempt or race with finishing qualifies.
    pub(crate) fn completed_decoder(
        &self,
        record: &str,
    ) -> Option<(Arc<crate::canonical_media::ReadyReceipt>, DurableRecord)> {
        let live = self.carriers.lock();
        let entry = live.originals.get(live.by_record.get(record)?)?;
        let saved = entry.finished.as_ref()?;
        if !entry.closed
            || entry.replayed.is_some()
            || entry.finishing
            || entry.owed.is_some()
            || saved.state != DurableState::Completed
            || saved.accepted.record_id != record
            || entry.accepted.as_ref() != Some(&saved.accepted)
            || !matches!(saved.outcome, Some(Finish::Completed { .. }))
        {
            return None;
        }
        Some((entry.decoder_receipt.as_ref()?.upgrade()?, saved.clone()))
    }

    pub(crate) fn signed_target_resources(
        &self,
        record: &str,
        intent: &connect_protocol::connection_control::OfferIntent,
    ) -> connect_protocol::Result<connect_store::RuntimeReplacement> {
        if let Some((receipt, saved)) = self.completed_decoder(record) {
            let mut original = super::peer::recovered(&saved.accepted.key, &saved)?;
            original.target = Some(receipt.resources(intent)?);
            return Ok(original);
        }
        self.target_resources(record)
    }
}

impl crate::session_runtime::replace_wiring::ServiceReplacer {
    /// A physical predecessor may outlive an older result. Look only at
    /// its own indexed moves, leaving the exact line and phase to the owner.
    pub(crate) fn moves_from_installed_phone(
        &self,
        slot: SlotRef,
        connection: &ConnectionId,
    ) -> Vec<Arc<crate::canonical_media::owner_move::NativeMove>> {
        let live = self.carriers.lock();
        live.by_incumbent
            .get(connection)
            .into_iter()
            .flatten()
            .filter_map(|id| live.get(id))
            .filter(|entry| {
                entry.slot == slot
                    && !entry.closed
                    && entry.finished.is_none()
                    && entry.replayed.is_none()
            })
            .filter_map(|entry| entry.scope.native.clone())
            .filter(|plan| plan.source.origin.installed().is_some())
            .collect()
    }

    /// Every native move that is prepared and has not ended.
    pub(crate) fn preparing_native_plans(
        &self,
    ) -> Vec<Arc<crate::canonical_media::owner_move::NativeMove>> {
        let live = self.carriers.lock();
        live.values()
            .filter(|entry| {
                entry.prepared
                    && !entry.closed
                    && !entry.cancel_requested
                    && entry.finished.is_none()
                    && entry.replayed.is_none()
            })
            .filter_map(|entry| entry.scope.native.clone())
            .collect()
    }
}
