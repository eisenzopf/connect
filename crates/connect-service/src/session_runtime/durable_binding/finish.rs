//! Only the job committing both the signed result and its last device
//! confirmation can install the successor. Retries return historical data.
use super::*;

impl DurableBinding {
    pub(super) fn commit_finish(
        &self,
        accepted: &AcceptedRef,
        outcome: &Finish,
        journal: &[JournalNote],
    ) -> Result<super::super::durable_sink::Finished, DurableError> {
        self.commit_pinned_finish(accepted, outcome, journal, None)
    }

    pub(super) fn commit_pinned_finish(
        &self,
        accepted: &AcceptedRef,
        outcome: &Finish,
        journal: &[JournalNote],
        pin: Option<super::super::durable_sink::PublicationPin>,
    ) -> Result<super::super::durable_sink::Finished, DurableError> {
        if journal
            .iter()
            .any(|note| note.recipient != accepted.key.owner)
        {
            return Err(DurableError::Refused);
        }
        let open = self
            .lock()
            .get(&accepted.key)
            .filter(|o| o.accepted_revision == accepted.accepted_revision)
            .map(|o| (o.attempt.clone(), o.op, o.conversation.clone()));
        let Some((current, op, conversation)) = open else {
            return self
                .finished_answer(accepted, outcome)
                .map(|record| (record, None));
        };
        if self.record_id(op) != accepted.record_id {
            return Err(DurableError::NotOpen);
        }
        let written = outcome.clone();
        let (key, record_id, notes) = (
            accepted.key.clone(),
            accepted.record_id.clone(),
            journal.to_vec(),
        );
        let writer = self.journal.clone();
        // Held across the job: the Store sees the append once it settled.
        let mut open = current.lock().unwrap_or_else(|p| p.into_inner());
        let (handle, effects) = open.for_finish(self, accepted, outcome)?;
        let confirmation = open.confirmation(outcome);
        let handoff = confirmation.clone();
        let unit = self.journal.unit()?;
        #[cfg(feature = "test-support")]
        let probe = self
            .stop_probe
            .lock()
            .unwrap()
            .upgrade()
            .filter(|p| p.covers(&record_id));
        #[cfg(feature = "test-support")]
        let check = probe.clone().filter(|p| p.inject_refusal());
        let ids = self.durable.ids().clone();
        let append = move |tx: &mut durable::Tx<'_>| {
            let withdrawn_cut = written == Finish::UnknownAfterCut;
            let finished = finish_in(tx, &handle, !effects.is_empty(), written)?;
            for effect in effects {
                match finished.state {
                    durable::OperationState::Succeeded => {
                        tx.settle_effect(effect, durable::Settlement::Confirmed, None)?;
                    }
                    durable::OperationState::Failed | durable::OperationState::Cancelled => {
                        tx.settle_effect(effect, durable::Settlement::Failed, None)?;
                    }
                    durable::OperationState::Unknown => {
                        tx.lose_effect_outcome(effect)?;
                    }
                    _ => return Err(durable::Error::Invalid("expected a terminal outcome")),
                }
            }
            let mut view = record_of(&finished, &key, &record_id, &ids)?;
            if withdrawn_cut {
                view.outcome = Some(Finish::UnknownAfterCut);
            }
            let entries = entries_of(&finished, &view, &conversation, &notes)?;
            // The entries commit with the finish, or neither does.
            writer.append_in(tx, &entries)?;
            // The writer checks the exact effect and the unmodified terminal
            // result. Telephone and synthetic no-submit fixtures have no
            // eligible native physical origin.
            if let Some(slot) = handoff.filter(|_| {
                finished.state == durable::OperationState::Succeeded
                    && matches!(
                        finished
                            .source
                            .as_ref()
                            .and_then(|s| s.replacement())
                            .and_then(|r| r.transport),
                        Some(
                            durable::ReplacementTransport::Native
                                | durable::ReplacementTransport::Webrtc
                        )
                    )
            }) {
                *slot.lock().map_err(|_| durable::Error::Storage)? =
                    Some(tx.successor_publication(&handle, finished)?);
            }
            #[cfg(feature = "test-support")]
            if let Some(probe) = check {
                // Fault after staging the actual candidate publication as
                // well as all journal entries. Neither can escape rollback.
                if probe.installed() {
                    assert_eq!(view.state, DurableState::Completed);
                } else {
                    assert_eq!(view.state, DurableState::Failed);
                }
                probe.writer_check()?;
            }
            Ok(view)
        };
        let written = if let Some(pin) = pin {
            self.runtime
                .block_on(
                    self.durable
                        .write_published(move |commit| pin.publish(commit), append),
                )
                .map(|done| self.charge(done))
        } else {
            self.write(append)
        };
        drop(unit);
        #[cfg(feature = "test-support")]
        if let Some(probe) = &probe {
            match &written {
                Ok(_) => probe.finish_committed(),
                Err(durable::Error::Busy) => probe.rolled_back(),
                _ => {}
            }
        }
        // Lose only the reply, after the real atomic commit. The original
        // handle and its confirmation remain available to the ordered retry.
        #[cfg(feature = "test-support")]
        if matches!(&written, Ok(view) if view.state == DurableState::Completed)
            && self
                .sip_readers
                .lock()
                .unwrap()
                .as_ref()
                .is_some_and(|readers| readers.finish_reply(&accepted.record_id))
        {
            return Err(DurableError::Unknown);
        }
        let view = match written {
            Ok(view) => view,
            Err(durable::Error::Conflict(_)) => self.finished_answer(accepted, outcome)?,
            // A prior commit may have lost its acknowledgement before the
            // physical target retired. Only the identical terminal answer
            // can resolve that uncertainty. No activation is reconstructed.
            Err(durable::Error::Forbidden("installed resource withdrawn")) => {
                match self.finished_answer(accepted, outcome) {
                    Ok(record) => record,
                    Err(DurableError::NotOpen) => return Err(DurableError::Refused),
                    Err(error) => return Err(error),
                }
            }
            // Keep the handle for a retry after a failed write.
            Err(other) => return Err(error(other)),
        };
        #[cfg(feature = "test-support")]
        if view.state == DurableState::Completed {
            let readers = self.sip_readers.lock().unwrap();
            if let Some(reader) = readers.as_ref() {
                assert!(!reader.finish_reply(&accepted.record_id));
            }
        }
        let mut handles = self.lock();
        if handles
            .get(&accepted.key)
            .is_some_and(|o| Arc::ptr_eq(&o.attempt, &current))
        {
            handles.remove(&accepted.key);
        }
        let publication =
            confirmation.and_then(|slot| slot.lock().unwrap_or_else(|p| p.into_inner()).take());
        Ok((view, publication))
    }
}
