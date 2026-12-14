//! Release private resources on the last of durable settlement and the
//! old receiver's retirement handoff. No scan or periodic cleanup.
use super::*;

impl<S: DurableSink, M: ReplaceMedia> Replacer<S, M> {
    pub(crate) fn source_retirement_started(&self, original: &OriginalId) {
        self.carriers.release_terminal(original);
    }
}

impl<S: DurableSink, M: ReplaceMedia> ReplaceCarriers<S, M> {
    pub(super) fn release_terminal(&self, original: &OriginalId) {
        let (scope, completed, negative, stamp) = {
            let mut live = self.lock();
            let Some(entry) = live.get_mut(original) else {
                return;
            };
            if entry.closed || entry.finishing || entry.owed.is_some() {
                return;
            }
            let completed = match entry.finished.as_ref().map(|r| &r.state) {
                Some(DurableState::Unknown) => return,
                Some(DurableState::Completed) => true,
                Some(state) if state.is_final() => false,
                None if entry.replayed.is_some() || entry.accept_refused.is_some() => false,
                _ => return,
            };
            if completed
                && entry
                    .scope
                    .source_pair()
                    .is_some_and(|p| !p.retirement_started())
            {
                // A draining receiver still needs this exact original.
                return;
            }
            if completed {
                entry.decoder_receipt = entry
                    .scope
                    .native
                    .as_ref()
                    .and_then(|p| p.decoder_receipt());
            }
            entry.closed = true;
            entry.media_effects = Vec::new();
            entry.required = Vec::new();
            entry.recipients = Vec::new();
            entry.target = None;
            entry.route = None;
            entry.credential = String::new();
            entry.result_json = Arc::default();
            // Drop the private call, its route and the pair only after
            // leaving this index. The source can drain past settlement.
            let scope = std::mem::take(&mut entry.scope);
            // Only the committed result belonging to this live acceptance
            // can prove non-publication. A replay never owns the driver.
            let negative = entry
                .finished
                .as_ref()
                .filter(|record| {
                    scope.native.is_some()
                        && !completed
                        && entry.accepted.as_ref() == Some(&record.accepted)
                        && entry.replayed.is_none()
                        && matches!(record.state, DurableState::Cancelled | DurableState::Failed)
                })
                .map(|r| r.accepted.record_id.clone());
            (scope, completed, negative, entry.result_json.clone())
        };
        // Never enter Core or the target registry under the original index.
        if let Some(plan) = scope.source_pair() {
            if completed {
                plan.release_preparation();
            } else {
                plan.discard();
                if let Some(record) = negative {
                    plan.settled_unpublished(&record);
                }
            }
        }
        drop(scope);
        self.release_targets(std::iter::once(original.clone()));
        let limit = self.owner().map_or(1, |o| o.receipt_capacity);
        let mut live = self.lock();
        if live
            .get(original)
            .is_some_and(|entry| Arc::ptr_eq(&entry.result_json, &stamp))
        {
            live.remember(original, limit);
        }
    }
}
