//! Public connection lifetime events require actual Session registration.
//! A failed public name claim can only end the caller's operation.
use super::{durable, Arc, JournalWriter, Open, Pending};
use connect_protocol::{Error, Result};
use connect_session_runtime::connection::{ConnectionFact, ConnectionState};
use std::sync::atomic::Ordering;

impl Open {
    /// Called immediately after the owner registered its exact R1 attempt.
    /// A later failure can then retire only the public name this worker owns.
    pub(crate) fn registered(&self, lease: &connect_store::SessionOfferLease) -> Result<()> {
        let writer = self.writer.upgrade().ok_or_else(Error::storage)?;
        let origin = lease.origin();
        let request = &self.request;
        let actor = request.source.offer().ok_or_else(Error::forbidden)?;
        if !self.attempt.acknowledged()
            || self.attempt.answer.get().is_some()
            || request.audience.is_none()
            || !lease.current()
            || origin.offer_record_id() != writer.ids().encode(self.op())
            || lease.operation_id() != request.operation
            || origin.conversation_id() != request.source.conversation_id
            || origin.session_id() != request.source.session_id
            || Some(origin.connection_id()) != request.source.connection_id.as_deref()
            || origin.participant_id() != actor.actor_participant_id
            || origin.membership_epoch() != actor.actor_epoch
            || !request
                .ready
                .as_ref()
                .is_some_and(|r| r.matches_origin(origin))
        {
            return Err(Error::forbidden());
        }
        self.attempt
            .registered
            .set(true)
            .map_err(|_| Error::forbidden())
    }

    #[cfg(test)]
    pub(crate) fn retire(
        &self,
        journal: Arc<dyn JournalWriter>,
        fact: &ConnectionFact,
    ) -> Result<Pending<()>> {
        self.retire_with(journal, fact, &[])
    }

    /// Retirement after Ready or Unknown is a new observation. The completed
    /// command and its result stay immutable. Keep this pending job through
    /// the reply even if the physical peer or original caller disappears.
    pub(crate) fn retire_with(
        &self,
        journal: Arc<dyn JournalWriter>,
        fact: &ConnectionFact,
        ended: &[durable::device_ledger::EndedStream],
    ) -> Result<Pending<()>> {
        let request = &self.request;
        let actor = request.source.offer().ok_or_else(Error::forbidden)?;
        let audience = request.audience.as_ref().ok_or_else(Error::forbidden)?;
        let row = self.committed.get().ok_or_else(Error::forbidden)?;
        let writer = self.writer.upgrade().ok_or_else(Error::storage)?;
        if self.attempt.registered.get() != Some(&true)
            || self.attempt.retired.load(Ordering::Acquire)
            || !self.owns(row)
            || fact.state != ConnectionState::Retired
            || fact.replaces.is_some()
            || fact.stream_revision.is_some()
            || Some(fact.connection.as_str()) != request.source.connection_id.as_deref()
            || fact.participant.as_str() != actor.actor_participant_id
            || fact.membership_epoch != actor.actor_epoch
            || !request
                .ready
                .as_ref()
                .is_some_and(|r| r.matches_release(fact))
        {
            return Err(Error::forbidden());
        }
        // R1 counts its Preparing hint as revision 1. The public preparation
        // is revision 0. Ready or Unknown was R1 revision 2.
        let release = (fact.generation, fact.revision - 1);
        let entries = audience.connection_events(writer.ids(), row, Some(release))?;
        if entries.len() != request.subjects.len()
            || *self.attempt.retirement.get_or_init(|| release) != release
        {
            return Err(Error::forbidden());
        }
        let attempt = self.attempt.clone();
        let committed = self.committed.clone();
        // Uncertain readiness never described a stream, so it ends none.
        let ended = ended.to_vec();
        Ok(Pending(Some(Box::pin(async move {
            let guard = journal.unit().map_err(|_| durable::Error::Storage)?;
            let done = writer
                .write_retained(move |tx| {
                    let original = committed.get().ok_or(durable::Error::Storage)?;
                    // The original, generation, public revision and exact
                    // audience must all match. A replay consumes no reservation
                    // and publishes no additional event, even after a lost ACK.
                    match tx.retire_device_with(
                        original,
                        release.0,
                        release.1,
                        entries.len(),
                        &ended,
                    )? {
                        durable::device_ledger::Retirement::Append => {
                            journal.append_in(tx, &entries)?;
                        }
                        durable::device_ledger::Retirement::Replay => {}
                    }
                    Ok(guard)
                })
                .await?;
            #[cfg(test)]
            if attempt.lose_retirement.swap(false, Ordering::AcqRel) {
                return Err(durable::Error::Storage);
            }
            attempt.retired.store(true, Ordering::Release);
            Ok(durable::Done {
                value: (),
                cost: done.cost,
                group: done.group,
            })
        }))))
    }
}
