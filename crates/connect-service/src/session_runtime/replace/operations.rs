//! Resolve operation status, accepted views and durable receipts.
use super::*;

impl<S: DurableSink, M: ReplaceMedia> Replacer<S, M> {
    /// Ordinary status: owner memory plus the committed finish. A move the
    /// owner has published is Committing until its finish commits.
    pub(crate) fn status(&self, slot: SlotRef, original: &OriginalId) -> ReplaceStatus {
        if let Some(entry) = self.carriers.lock().get(original) {
            if let Some(done) = entry.finished.as_ref().or(entry.replayed.as_ref()) {
                return if done.state.is_final() {
                    ReplaceStatus::Finished(done.clone())
                } else if done.state == DurableState::Committing {
                    ReplaceStatus::Committing
                } else {
                    ReplaceStatus::Accepted
                };
            }
            if entry.cancel_requested {
                return ReplaceStatus::CancelRequested;
            }
        }
        let prepared = self
            .carriers
            .lock()
            .get(original)
            .is_some_and(|entry| entry.prepared);
        match self
            .owner
            .receipt(slot, original)
            .ok()
            .flatten()
            .map(|r| r.state)
        {
            Some(ReceiptState::Accepted) | None => ReplaceStatus::Accepted,
            // Strict gate 1: Preparing only once the target's allocation is
            // accepted, which the media path says by finishing preparation.
            Some(ReceiptState::Preparing) if prepared => ReplaceStatus::Preparing,
            Some(ReceiptState::Preparing) => ReplaceStatus::Accepted,
            Some(_) => ReplaceStatus::Committing,
        }
    }

    /// Wait for the accepted record of a submitted replace: woken by the
    /// durable worker when the write ends. The replayed record of a command
    /// accepted before (for example before a restart) answers as accepted.
    pub(crate) async fn accepted(
        &self,
        slot: SlotRef,
        original: &OriginalId,
    ) -> Result<AcceptView, ReplaceRefusal> {
        let waiting = {
            let mut live = self.carriers.lock();
            let entry = live.get_mut(original).ok_or(ReplaceRefusal::Stopped)?;
            if entry.accept_settled {
                None
            } else {
                let (tx, rx) = tokio::sync::oneshot::channel();
                entry.accept_waiters.push(tx);
                Some(rx)
            }
        };
        if let Some(rx) = waiting {
            match tokio::time::timeout(ACCEPT_WAIT, rx).await {
                Ok(Ok(())) => {}
                _ => return Err(ReplaceRefusal::Stopped),
            }
        }
        self.view(slot, original).ok_or(ReplaceRefusal::Stopped)
    }

    /// The record view of an accepted live replace, if it is accepted.
    pub(crate) fn view(&self, slot: SlotRef, original: &OriginalId) -> Option<AcceptView> {
        let (record_id, created_at, expires_at) = {
            let live = self.carriers.lock();
            let entry = live.get(original)?;
            if let Some(refused) = entry.accept_refused {
                let _ = refused;
                return None;
            }
            let record_id = entry
                .accepted
                .as_ref()
                .map(|a| a.record_id.clone())
                .or_else(|| {
                    entry
                        .replayed
                        .as_ref()
                        .map(|r| r.accepted.record_id.clone())
                })?;
            (
                record_id,
                entry.created_at,
                entry.record.expires_at.map(|ms| ms / 1000),
            )
        };
        let underlying = match self
            .owner
            .receipt(slot, original)
            .ok()
            .flatten()
            .map(|r| r.state)
        {
            Some(ReceiptState::Preparing)
                if self
                    .carriers
                    .lock()
                    .get(original)
                    .is_some_and(|entry| entry.prepared) =>
            {
                connect_protocol::transitions::OperationState::Preparing
            }
            Some(ReceiptState::Accepted | ReceiptState::Preparing) | None => {
                connect_protocol::transitions::OperationState::Accepted
            }
            Some(_) => connect_protocol::transitions::OperationState::Committing,
        };
        Some(AcceptView {
            record_id,
            created_at,
            expires_at,
            underlying,
        })
    }

    /// Why the accepted record was refused, once its write ended.
    pub(crate) fn accept_refused(&self, original: &OriginalId) -> Option<ReplaceRefusal> {
        self.carriers
            .lock()
            .get(original)
            .and_then(|entry| entry.accept_refused)
    }

    /// Resolve the original under its exact tenant, principal and public ID.
    pub(crate) fn find(
        &self,
        key: &OperationKey,
    ) -> Option<(
        OriginalId,
        SlotRef,
        crate::session_runtime::replace_submit::Named,
    )> {
        let original = key.replacement_id()?;
        let live = self.carriers.lock();
        let entry = live.get(&original)?;
        (&entry.record.key == key).then(|| (original, entry.slot, entry.named.clone()))
    }

    /// The stored record of a replace this process does not hold live
    /// (after a restart, or forgotten): one durable read.
    pub(crate) fn stored(&self, key: &OperationKey) -> Result<Option<DurableRecord>, DurableError> {
        self.carriers.sink.stored(key)
    }

    #[cfg(test)]
    pub(crate) fn receipt_state_for_test(
        &self,
        slot: SlotRef,
        original: &OriginalId,
    ) -> Option<ReceiptState> {
        self.owner
            .receipt(slot, original)
            .ok()
            .flatten()
            .map(|r| r.state)
    }

    /// The result the finish records when the move publishes.
    pub(crate) fn set_result(&self, original: &OriginalId, result_json: String) {
        if let Some(entry) = self.carriers.lock().get_mut(original) {
            entry.result_json = Some(result_json);
        }
    }
}
