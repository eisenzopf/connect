//! Causes belong to one committed appearance. A physical detach is only
//! evidence of loss. Neither an operation name nor a dispatch proves End.
use super::*;
use tokio::sync::oneshot;

pub(super) struct EndReceipt {
    predecessor: Arc<Flow>,
    done: oneshot::Sender<()>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Departure {
    Leave,
    Kicked,
    Transfer,
    Ended,
    Disconnected,
}

impl Departure {
    pub(super) fn reason(self) -> &'static str {
        match self {
            Self::Leave => "explicit-leave",
            Self::Kicked => "kicked",
            Self::Transfer => "transferred-out",
            Self::Ended => "all-connections-ended",
            Self::Disconnected => "disconnected",
        }
    }
}

impl Live {
    pub(super) fn record_flow(&mut self, runtime: String, flow: Arc<Flow>) {
        let pid = &flow.connection.participant_id;
        if self.end_receipts.get(pid).is_some_and(|receipt| {
            let old = &receipt.predecessor;
            old.epoch == flow.epoch
                && flow.physical > old.physical
                && flow.connection.connid != old.connection.connid
                && flow.replaces.as_deref() == Some(old.connection.connid.as_str())
        }) && self.departures.get(pid) == Some(&(flow.epoch, Departure::Ended))
        {
            // The owner has admitted a verified successor of this exact
            // predecessor. The public appearance never ended.
            self.departures.remove(pid);
            self.appearance_settled(pid, flow.epoch);
        }
        self.flows.insert(runtime, flow);
    }

    pub(super) fn appearance_settled(&mut self, pid: &str, epoch: u64) {
        if self
            .end_receipts
            .get(pid)
            .is_some_and(|r| r.predecessor.epoch == epoch)
        {
            if let Some(receipt) = self.end_receipts.remove(pid) {
                let _ = receipt.done.send(());
            }
        }
    }

    fn departure(&mut self, pid: &str, epoch: u64, reason: Departure) {
        if self.joined.get(pid) != Some(&epoch) || self.terminal {
            return;
        }
        // A confirmed roster command is more specific than the physical
        // release it caused. Preserve the first such command until fold.
        let current = self.departures.entry(pid.into()).or_insert((epoch, reason));
        if current.0 == epoch && current.1 == Departure::Ended {
            current.1 = reason;
        }
    }
}

impl DeliveryIndex {
    /// The removal of the last person who could answer was this call's end.
    /// No command says so, neither now nor after a restart.
    fn ended_by_removal(&self, sid: &str) -> Result<(), Refusal> {
        let mut index = self.index.lock().map_err(|_| Refusal::Unavailable)?;
        if let Some(session) = index.sessions.get_mut(sid) {
            session.close();
            session.replay.retire();
        }
        drop(index);
        if let Some(events) = self.events.get() {
            if let Some(live) = events.lock().sessions.get_mut(sid) {
                live.retire();
            }
        }
        Ok(())
    }

    fn departure(&self, sid: &str, pid: &str, epoch: u64, cause: Departure) -> Result<(), Refusal> {
        if let Some(events) = self.events.get() {
            if let Some(live) = events.lock().sessions.get_mut(sid) {
                live.departure(pid, epoch, cause);
            }
        } else {
            // The cold fold interleaves roster and lifecycle receipts. A
            // crash between a confirmed command and the left observation
            // therefore restores exactly the same outstanding cause.
            if let Some(session) = self
                .index
                .lock()
                .map_err(|_| Refusal::Unavailable)?
                .sessions
                .get_mut(sid)
            {
                session.replay.departure(pid, epoch, cause);
            }
        }
        Ok(())
    }

    pub(in crate::session_runtime::membership_journal) fn roster_departure(
        &self,
        sid: &str,
        fact: &Change,
    ) -> Result<(), Refusal> {
        match fact {
            Change::ParticipantLeft {
                participant,
                epoch,
                by,
                ..
            } => self.departure(
                sid,
                participant.as_str(),
                *epoch,
                if by.as_ref() == Some(participant) {
                    Departure::Leave
                } else {
                    Departure::Kicked
                },
            ),
            Change::ParticipantRemoved {
                participant,
                epoch,
                ending,
                ..
            } => {
                self.departure(sid, participant.as_str(), *epoch, Departure::Kicked)?;
                if ending.is_some() {
                    self.ended_by_removal(sid)?;
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }

    pub(in crate::session_runtime::membership_journal) fn transfer_departure(
        &self,
        effect: &connect_store::ConfirmedTopology,
    ) -> Result<(), Refusal> {
        if let Some(handoff) = effect.handoff.as_ref().filter(|h| h.leave) {
            self.departure(
                &effect.session,
                &handoff.outgoing,
                handoff.prior_epoch,
                Departure::Transfer,
            )?;
        }
        Ok(())
    }

    pub(crate) fn begin_end(
        self: &Arc<Self>,
        origin: &connect_store::NativeMediaOrigin,
    ) -> Option<EndClaim> {
        self.track_end(
            origin.session_id(),
            origin.runtime_connection_id(),
            origin.connection_id(),
            origin.participant_id(),
            origin.membership_epoch(),
            origin.generation(),
        )
    }

    pub(super) fn track_end(
        self: &Arc<Self>,
        sid: &str,
        runtime: &str,
        public: &str,
        pid: &str,
        epoch: u64,
        physical: u64,
    ) -> Option<EndClaim> {
        let events = self.events.get()?;
        let mut queue = events.lock();
        let live = queue.sessions.get_mut(sid)?;
        let flow = live.flows.get(runtime)?;
        if live.terminal
            || live.ending.contains_key(runtime)
            || flow.connection.connid != public
            || flow.connection.participant_id != pid
            || flow.epoch != epoch
            || flow.physical != physical
        {
            return None;
        }
        let flow = flow.clone();
        live.ending.insert(runtime.into(), flow.clone());
        live.generation += 1;
        Some(EndClaim {
            delivery: self.clone(),
            session: sid.into(),
            runtime: runtime.into(),
            flow,
            settled: false,
        })
    }
}

/// The owner task can see detach before End receives the physical retirement
/// proof. Hold this one appearance until that proof or the custodian's drop.
pub(crate) struct EndClaim {
    delivery: Arc<DeliveryIndex>,
    session: String,
    runtime: String,
    flow: Arc<Flow>,
    settled: bool,
}

impl EndClaim {
    pub(crate) fn confirmed(mut self) -> Option<oneshot::Receiver<()>> {
        self.settled = true;
        self.release(true)
    }

    fn release(&self, confirmed: bool) -> Option<oneshot::Receiver<()>> {
        let events = self.delivery.events.get()?;
        let mut queue = events.lock();
        let live = queue.sessions.get_mut(&self.session)?;
        if !live
            .ending
            .get(&self.runtime)
            .is_some_and(|f| Arc::ptr_eq(f, &self.flow))
        {
            return None;
        }
        live.ending.remove(&self.runtime);
        let pid = &self.flow.connection.participant_id;
        let epoch = self.flow.epoch;
        let mut wait = None;
        if confirmed {
            if live.flows.get(&self.runtime).is_some_and(|f| {
                f.generation == self.flow.generation
                    && f.physical == self.flow.physical
                    && f.epoch == epoch
                    && f.connection == self.flow.connection
            }) {
                live.flows.remove(&self.runtime);
            }
            if !live
                .flows
                .values()
                .chain(live.ending.values())
                .any(|f| f.connection.participant_id == *pid && f.epoch == epoch)
            {
                live.departure(pid, epoch, Departure::Ended);
                if live.departures.get(pid) == Some(&(epoch, Departure::Ended)) {
                    // Register before waking the owner. A later connection
                    // cannot replace a pending proof for this appearance.
                    let (done, receive) = oneshot::channel();
                    live.end_receipts
                        .entry(pid.clone())
                        .or_insert_with(|| EndReceipt {
                            predecessor: self.flow.clone(),
                            done,
                        });
                    wait = Some(receive);
                }
            }
        }
        live.generation += 1;
        queue.dirty(&self.session);
        events.wake.notify_one();
        wait
    }
}

impl Drop for EndClaim {
    fn drop(&mut self) {
        if !self.settled {
            let _ = self.release(false);
        }
    }
}

#[cfg(test)]
#[path = "departure/tests.rs"]
mod tests;
