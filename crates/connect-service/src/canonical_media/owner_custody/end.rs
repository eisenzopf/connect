//! An End belongs to the physical worker, not the earlier offer worker or
//! the mover. A failed or ambiguous issue cannot yield a release receipt.
use super::*;
use crate::canonical_native_streams::end::{Claim, Custody};
use connect_store::ControlOrigin;

pub(in crate::canonical_media) struct End {
    claim: Box<dyn Claim>,
    issued: Arc<Connection>,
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
            issued: entry.clone(),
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
        // A reused ID cannot supply evidence about this physical join.
        if !host
            .media
            .entry(id)
            .is_ok_and(|live| same_successor(entry, &live))
        {
            return;
        }
        // The successful Core response must agree with every adapter.
        if host.native_connection_live(id) {
            host.retirement_failed.store(true, Ordering::Release);
            return;
        }
        let Some(removed) = host
            .media
            .take_selected(id, |live| live.is_some_and(|e| same_successor(entry, e)))
        else {
            return;
        };
        // The physical join belongs to this registration. Only the exact
        // credential view that began the claim may confirm its receipt.
        if !Arc::ptr_eq(&removed, &self.issued) {
            host.media.project_detach(&removed);
            return;
        }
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

// Evaluate under the same registry writer that can install a new credential.
// A terminal driver belongs to the physical owner, even after renewal.
fn observed_retirement<T>(observed: &Arc<T>, installed: &Arc<T>, driver_ended: bool) -> bool {
    driver_ended || Arc::ptr_eq(observed, installed)
}

impl Runtime {
    /// Both native and RTC physical custodians wake on the installed
    /// credential or endpoint. A replaced credential on the same physical
    /// attachment must never be mistaken for loss of its successor.
    fn fence_withdrawn_successor(&self, id: &ConnectionId, prior: &Arc<Connection>) {
        let Ok(current) = self.media.entry(id) else {
            return;
        };
        if !Arc::ptr_eq(&current, prior)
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
            let selected = self
                .media
                .entry(id)
                .ok()
                .filter(|live| same_successor(entry, live))?;
            let terminal_loss = tokio::select! { biased;
                _ = &mut terminal => true,
                _ = self.follow_installed_successor(id, &selected, physical) => false,
            };
            // A physical driver exit survives rotation. A credential observation
            // belongs only to the Arc we followed. Serialize this decision with
            // install_successors, without holding a registry lock across IO.
            let (current, claim) = {
                let entries = self.media.entries.lock().ok()?;
                let live = entries.get(id).filter(|live| same_successor(entry, live))?;
                if !observed_retirement(&selected, live, terminal_loss)
                    || (!terminal_loss
                        && !self.stop.is_cancelled()
                        && !physical.lifetime.is_cancelled()
                        && self.media.credential_install_pending(id, live))
                {
                    // follow_installed_successor arms the registry change
                    // signal before checking the pending installation again.
                    continue;
                }
                let claim = if terminal_loss {
                    None
                } else {
                    custody.0.end.take()
                };
                if claim.is_none() {
                    live.physical_retirement.reserve_successor_retirement();
                }
                (live.clone(), claim)
            };
            let Some(claim) = claim else {
                self.fence_withdrawn_successor(id, &current);
                return None;
            };
            let Some(mut pending) = End::prepare(self, &current, claim) else {
                continue;
            };
            if !self.native_connection_live(id)
                || !self
                    .media
                    .entry(id)
                    .is_ok_and(|live| Arc::ptr_eq(&live, &current))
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_selected_credential_can_win_retirement_against_renewal() {
        let physical = PhysicalRetirement::default();
        let previous = Arc::new("identity");
        let next = Arc::new("identity");
        let registry = Published::new(previous.clone());
        // The same principal renewed while its old loss observation waited.
        *registry.lock().unwrap() = next.clone();
        {
            let installed = registry.lock().unwrap();
            assert!(!observed_retirement(&previous, &installed, false));
            assert!(observed_retirement(&previous, &installed, true));
            assert!(!physical.can_install_credential(&previous, Some(&installed)));
            assert!(physical.can_install_credential(&next, Some(&installed)));
            assert!(observed_retirement(&next, &installed, false));
            physical.reserve_successor_retirement();
        }
        // A late credential writer sees the reservation before the IO join.
        let installed = registry.lock().unwrap();
        assert!(Arc::ptr_eq(&installed, &next));
        assert!(!physical.can_install_credential(&next, Some(&installed)));
        assert!(!physical.ended());
    }
}
