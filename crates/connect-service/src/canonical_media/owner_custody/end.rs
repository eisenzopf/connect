//! An End belongs to the physical worker, not the earlier offer worker or
//! the mover. A failed or ambiguous issue cannot yield a release receipt.
use super::*;
use crate::canonical_native_streams::end::{Claim, Custody};
use connect_store::ControlOrigin;

pub(in crate::canonical_media) struct End {
    claim: Box<dyn Claim>,
    reference: ControlOrigin,
    runtime: connect_session_runtime::ConnectionId,
    attachment: (connect_session_runtime::SlotRef, u64),
}

impl End {
    fn prepare(host: &Runtime, entry: &Arc<Connection>, claim: Box<dyn Claim>) -> Option<Self> {
        let origin = &entry.origin;
        let reference = claim.reference(origin).ok()?;
        let view = &entry.original_view;
        let ready = &view.connection;
        if origin.runtime_successor_current() != Some(true)
            || origin.session_offer_live() != Some(true)
            || ready.state != "ready"
            || ready.revision != reference.revision
            || ready.generation != reference.generation
            || ready.connection_id != reference.connection_id
            || ready.participant_id != reference.participant_id
            || ready.membership_epoch != reference.membership_epoch
            || ready.endpoint_id != reference.endpoint_id
            || view.device_id != reference.device_id
            || origin.offer_record_id() != reference.record_id
            || reference.predecessor.is_none()
        {
            return None;
        }
        let runtime =
            connect_session_runtime::ConnectionId::new(origin.runtime_connection_id()).ok()?;
        let attachment = entry.session_attachment()?;
        let owner = host.session_owner.get()?;
        let current = owner
            .read(attachment.0, |s| {
                s.conversation() == Some(origin.conversation_id())
                    && s.attachment(&runtime).is_some_and(|a| {
                        a.generation == attachment.1
                            && a.state == connect_session_runtime::AttachmentState::Active
                            && a.participant.as_str() == reference.participant_id
                            && a.membership_epoch == reference.membership_epoch
                    })
            })
            .ok()?;
        current.then_some(Self {
            claim,
            reference,
            runtime,
            attachment,
        })
    }

    pub(in crate::canonical_media) fn release(
        self,
        host: &Runtime,
        id: &ConnectionId,
        entry: &Arc<Connection>,
    ) {
        // The successful Core response must agree with every adapter.
        if host.native_connection_live(id) {
            host.retirement_failed.store(true, Ordering::Release);
            return;
        }
        let Some(removed) = host
            .media
            .take_selected(id, |live| live.is_some_and(|e| Arc::ptr_eq(e, entry)))
        else {
            return;
        };
        let (slot, generation) = self.attachment;
        if let Some(fact) = host.session_owner.get().and_then(|owner| {
            owner.release_successor(slot, &self.runtime, generation, &self.reference)
        }) {
            self.claim.released(fact);
        } else {
            // No positive observation for a deferred detach, replaced
            // projection, or stale slot. Finish any exact ordinary cleanup.
            host.media.project_detach(&removed);
        }
    }
}

impl Runtime {
    /// Both native and RTC physical custodians wake on the installed
    /// credential or endpoint. A replaced credential on the same physical
    /// attachment must never be mistaken for loss of its successor.
    fn fence_withdrawn_successor(&self, id: &ConnectionId, prior: &Arc<Connection>) {
        let Ok(current) = self.media.entry(id) else {
            return;
        };
        if !Arc::ptr_eq(&current.physical_retirement, &prior.physical_retirement)
            || !current.origin.runtime_target_withdrawn()
            || self.media.credential_install_pending(id, &current)
        {
            return;
        }
        let (Some(owner), Some(bound), Ok(target)) = (
            self.session_owner.get(),
            current.owner_attachment.get(),
            connect_session_runtime::ConnectionId::new(current.origin.runtime_connection_id()),
        ) else {
            return;
        };
        let _ = owner.withdraw_installed_target(&target, bound);
    }

    pub(in crate::canonical_media) async fn await_successor_end(
        &self,
        id: &ConnectionId,
        entry: &Arc<Connection>,
        physical: &Physical,
        terminal: impl std::future::Future<Output = ()> + Send,
    ) -> Option<End> {
        // Close on every exit, including task cancellation. A posted but
        // unclaimed request then settles without reporting an adapter call.
        let custody = Custody(entry.physical_retirement.clone());
        tokio::pin!(terminal);
        loop {
            // Only the idle wait can lose to spontaneous driver closure.
            // After begin, our own End can wake that closure before Core
            // has returned its result. Keep custody until the join finishes.
            tokio::select! { biased;
                _ = &mut terminal => {
                    self.fence_withdrawn_successor(id, entry);
                    return None;
                },
                _ = self.follow_installed_successor(id, entry, physical) => {
                    self.fence_withdrawn_successor(id, entry);
                },
            }
            let claim = custody.0.end.take()?;
            let Some(mut pending) = End::prepare(self, entry, claim) else {
                continue;
            };
            if !self.native_connection_live(id)
                || !self
                    .media
                    .entry(id)
                    .is_ok_and(|current| Arc::ptr_eq(&current, entry))
                || pending.claim.begin(self, physical).is_err()
            {
                continue;
            }
            if self
                .core
                .end_connection(id.clone(), EndReason::Normal)
                .await
                .is_ok()
                && !self.native_connection_live(id)
            {
                return Some(pending);
            }
            // The claim drops as uncertain. A still-live attachment keeps
            // its custodian until an independent terminal observation.
        }
    }
}
