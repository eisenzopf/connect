//! Join the Session's terminal decision and the SIP adapter's physical
//! outcome. The Session index serializes these small transitions. No lock
//! survives an adapter call, a write, or a wait for either one.
use super::super::*;
use crate::session_runtime::terminal::Ticket;
use tokio_util::sync::CancellationToken;

/// The owner's candidate generation and record are frozen before Core may
/// allocate anything. Callback code must return this exact registration.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(in crate::session_runtime::replace) struct Registration {
    pub(in crate::session_runtime::replace) slot: SlotRef,
    pub(in crate::session_runtime::replace) original: OriginalId,
    pub(in crate::session_runtime::replace) accepted: AcceptedRef,
    pub(in crate::session_runtime::replace) candidate: ConnectionId,
    pub(in crate::session_runtime::replace) generation: u64,
}

impl Registration {
    fn matches(&self, slot: SlotRef, original: &OriginalId, entry: &Live) -> bool {
        self.slot == slot
            && entry.slot == slot
            && &self.original == original
            && entry.record.key.replacement_id().as_ref() == Some(original)
            && entry.accepted.as_ref() == Some(&self.accepted)
            && entry.new == self.candidate
            && !entry.closed
            && entry.finished.is_none()
            && entry.replayed.is_none()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::session_runtime::replace) enum Physical {
    /// No transaction began, or the adapter confirmed teardown.
    Gone,
    /// The adapter could not establish the result.
    Uncertain,
}

struct Waiting {
    // Kept through a delayed callback AND all write failures and retries.
    _ticket: Ticket,
    effect: Effect,
    finish: Finish,
}

#[derive(Default)]
pub(in crate::session_runtime::replace) struct Settlement {
    stop: CancellationToken,
    running: Option<Registration>,
    physical: Option<Physical>,
    waiting: Option<Waiting>,
    writing: Option<Finish>,
}

impl Settlement {
    pub(in crate::session_runtime::replace) fn permits_finish(&self, finish: &Finish) -> bool {
        self.writing.as_ref() == Some(finish)
    }
}

impl Live {
    pub(in crate::session_runtime::replace) fn start_telephone(
        &mut self,
        stamp: &Registration,
    ) -> Option<CancellationToken> {
        if !stamp.matches(self.slot, &stamp.original, self) || self.cancel_requested {
            return None;
        }
        let call = self.telephone.as_mut()?;
        if call.running.is_some() || call.waiting.is_some() || call.stop.is_cancelled() {
            return None;
        }
        call.running = Some(stamp.clone());
        Some(call.stop.clone())
    }

    pub(in crate::session_runtime::replace) fn request_discard(
        &self,
        slot: SlotRef,
        candidate: &ConnectionId,
    ) {
        if self.slot == slot && &self.new == candidate {
            if let Some(call) = &self.telephone {
                call.stop.cancel();
            }
        }
    }

    /// No registration means the terminal decision won before allocation.
    /// Sealing the entry under the index prevents a late Prepare from starting.
    pub(in crate::session_runtime::replace) fn decide(
        &mut self,
        slot: SlotRef,
        original: &OriginalId,
        effect: &Effect,
        requested: Finish,
        ticket: &mut Option<Ticket>,
    ) -> Result<Finish, DurableOutcome> {
        if self.slot != slot {
            return Err(DurableOutcome::Refused);
        }
        let Some(call) = self.telephone.as_mut() else {
            return Ok(requested);
        };
        if self.finished.is_some() || self.replayed.is_some() || self.closed {
            return Err(DurableOutcome::Committed);
        }
        if self.accepted.is_none() || self.record.key.replacement_id().as_ref() != Some(original) {
            return Err(DurableOutcome::Refused);
        }
        if call.writing.is_some() {
            return Err(DurableOutcome::Deferred);
        }
        if let Some(previous) = &call.waiting {
            // A duplicate or contradictory callback cannot change the first
            // decision, including while its wake is in the ordered queue.
            if &previous.effect != effect {
                return Err(DurableOutcome::Deferred);
            }
        } else {
            if ticket
                .as_ref()
                .is_none_or(|first| !first.covers(slot, original))
            {
                return Err(DurableOutcome::Refused);
            }
            let first = ticket.take().ok_or(DurableOutcome::Refused)?;
            call.waiting = Some(Waiting {
                _ticket: first,
                effect: effect.clone(),
                finish: requested.clone(),
            });
            call.stop.cancel();
            if call.running.is_none() {
                call.physical = Some(Physical::Gone);
            }
        }
        let physical = call.physical.ok_or(DurableOutcome::Deferred)?;
        let finish = &call.waiting.as_ref().ok_or(DurableOutcome::Refused)?.finish;
        let decided = match (physical, finish) {
            (Physical::Gone, Finish::Completed { .. }) | (Physical::Uncertain, _) => {
                Finish::Unknown
            }
            (Physical::Gone, finish) if *finish == Finish::expired() => {
                Finish::ExpiredAfterTeardown
            }
            (Physical::Gone, finish) => finish.clone(),
        };
        call.writing = Some(decided.clone());
        Ok(decided)
    }
}

impl<S: DurableSink, M: ReplaceMedia> ReplaceCarriers<S, M> {
    /// The owner can already have retired its Session slot. Only the matching
    /// accepted record and candidate can resume a parked settlement.
    pub(in crate::session_runtime::replace) fn telephone_done(
        &self,
        stamp: &Registration,
        proof: Physical,
    ) -> bool {
        let effect = {
            let mut live = self.lock();
            let Some(entry) = live.get_mut(&stamp.original) else {
                return false;
            };
            if !stamp.matches(stamp.slot, &stamp.original, entry) {
                return false;
            }
            let Some(call) = entry.telephone.as_mut() else {
                return false;
            };
            if call.running.as_ref() != Some(stamp) || call.physical.is_some() {
                return false;
            }
            call.physical = Some(proof);
            call.waiting.as_ref().map(|wait| wait.effect.clone())
        };
        if let (Some(effect), Some(owner)) = (effect, self.owner()) {
            // The original ticket remains in Waiting. This queue delivery
            // merely wakes the writer and never reads or creates a record.
            use connect_session_runtime::Dispatch;
            owner.lanes.store(stamp.slot, effect);
        }
        true
    }
}
