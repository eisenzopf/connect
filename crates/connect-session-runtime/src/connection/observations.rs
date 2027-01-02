use super::*;

impl<B> ConnectionBook<B> {
    // ---- adapter reports ------------------------------------------------

    /// The adapter answered the offer for this attempt.
    pub fn answered(
        &mut self,
        runtime: &RuntimeConnectionId,
        attempt: AttemptId,
        answer: Answer,
    ) -> Observed {
        let Some(id) = self.bound(runtime, attempt) else {
            return Observed::Stale;
        };
        let e = self.entries.get_mut(&id).expect("indexed");
        match e.offer.as_ref().map(|o| o.phase) {
            Some(OfferPhase::Negotiating) => {}
            Some(OfferPhase::Answered) => {
                return if e.answer.as_ref() == Some(&answer) {
                    Observed::Duplicate
                } else {
                    Observed::Invalid
                };
            }
            _ => return Observed::Stale,
        }
        let facts = (self.authority)(&e.binding, &e.spec, e.revision);
        if e.transport
            .answer(
                answer_fits(&e.spec.offer, e.generation, &answer),
                facts.binding,
            )
            .is_err()
        {
            return Observed::Invalid;
        }
        e.answer = Some(answer);
        e.offer.as_mut().expect("negotiating").phase = OfferPhase::Answered;
        Observed::Applied(Vec::new())
    }

    /// The adapter admitted media on the answered streams. The Connection is
    /// ready in this turn; the `Finished` record follows on the store lane.
    pub fn ready(
        &mut self,
        runtime: &RuntimeConnectionId,
        attempt: AttemptId,
        report: ReadyReport,
        now: u64,
    ) -> Observed {
        let Some(id) = self.bound(runtime, attempt) else {
            return Observed::Stale;
        };
        let e = self.entries.get_mut(&id).expect("indexed");
        match e.offer.as_ref().map(|o| o.phase) {
            Some(OfferPhase::Answered) => {}
            Some(OfferPhase::Negotiating) => return Observed::Invalid,
            Some(OfferPhase::Finished(OfferOutcome::Completed)) => {
                return if e.readiness.as_ref().is_some_and(|ready| {
                    ready.stream_revision == report.stream_revision
                        && ready.participant_revision == report.participant_revision
                        && report.covers(&ready.streams)
                }) {
                    Observed::Duplicate
                } else {
                    Observed::Invalid
                };
            }
            _ => return Observed::Stale,
        }
        let facts = (self.authority)(&e.binding, &e.spec, e.revision);
        let deadline = e.offer.as_ref().expect("answered").deadline;
        match e.transport.ready(
            facts,
            report.stream_revision > 0
                && report.participant_revision > 0
                && report.covers(&e.answer.as_ref().expect("answered").streams),
            deadline,
            now,
        ) {
            Ok(()) => {}
            Err(ConnectionError::Expired) => {
                return Observed::Applied(
                    self.expire(&self.entries[&id].spec.offer_original.clone(), now),
                )
            }
            Err(_) => return Observed::Invalid,
        }
        let answer = e.answer.as_ref().expect("answered");
        let readiness = Readiness {
            streams: answer.streams.clone(),
            stream_revision: report.stream_revision,
            participant_revision: report.participant_revision,
        };
        e.readiness = Some(readiness.clone());
        e.observed_at = Some(now);
        let op = e.offer.as_mut().expect("answered");
        op.phase = OfferPhase::Finished(OfferOutcome::Completed);
        let original = op.original.clone();
        let fact = e.publish(ConnectionState::Ready);
        Observed::Applied(vec![ConnectionEffect::Durable(Durable::Finished {
            original,
            outcome: OfferOutcome::Completed,
            fact,
            readiness: Some(readiness),
            recipients: e.spec.recipients.clone(),
        })])
    }

    /// The adapter definitely allocated nothing for this attempt.
    pub fn refused(&mut self, runtime: &RuntimeConnectionId, attempt: AttemptId) -> Observed {
        let Some(id) = self.bound(runtime, attempt) else {
            return Observed::Stale;
        };
        let outcome = match self.entries[&id].offer.as_ref().map(|o| o.phase) {
            Some(OfferPhase::Negotiating | OfferPhase::Answered) => OfferOutcome::Refused,
            Some(OfferPhase::Aborting(why)) => why,
            _ => return Observed::Stale,
        };
        Observed::Applied(self.unestablished(&id, outcome))
    }

    /// The adapter could not say whether it allocated. The original ends as
    /// `Unknown`; the attempt stays bound until the adapter reports release.
    pub fn uncertain(&mut self, runtime: &RuntimeConnectionId, attempt: AttemptId) -> Observed {
        let Some(id) = self.bound(runtime, attempt) else {
            return Observed::Stale;
        };
        let e = self.entries.get_mut(&id).expect("indexed");
        let requested = match e.offer.as_ref().map(|o| o.phase) {
            Some(OfferPhase::Negotiating | OfferPhase::Answered) => None,
            Some(OfferPhase::Aborting(why)) => Some(why),
            Some(OfferPhase::Finished(OfferOutcome::Unknown)) => return Observed::Duplicate,
            _ => return Observed::Stale,
        };
        let op = e.offer.as_mut().expect("present");
        op.phase = OfferPhase::Finished(OfferOutcome::Unknown);
        let original = op.original.clone();
        e.answer = None;
        e.retire = requested.map(RetireCause::Unestablished);
        let fact = e.publish(ConnectionState::Unknown);
        Observed::Applied(vec![ConnectionEffect::Durable(Durable::Finished {
            original,
            outcome: OfferOutcome::Unknown,
            fact,
            readiness: None,
            recipients: e.spec.recipients.clone(),
        })])
    }

    /// A spontaneous driver completion fences just the exact Ready offer.
    /// Keep the lifetime bound until its owner reports the physical join.
    pub(crate) fn remote_end(
        &mut self,
        runtime: &RuntimeConnectionId,
        attempt: AttemptId,
        original: &OriginalId,
        confirmed: bool,
    ) -> Result<(), ConnectionError> {
        let id = self
            .bound(runtime, attempt)
            .ok_or(ConnectionError::UnknownConnection)?;
        let e = self.entries.get_mut(&id).expect("indexed");
        if e.state != ConnectionState::Ready || e.retire.is_some() || e.releasing {
            return Err(ConnectionError::WrongState);
        }
        let correlated = e.offer.as_ref().is_some_and(|o| {
            &o.original == original
                && matches!(o.phase, OfferPhase::Finished(OfferOutcome::Completed))
        });
        let binding = e.spec.runtime_connection == *runtime
            && e.spec.connection == id
            && e.generation == e.spec.generation
            && e.readiness.is_some();
        e.transport.remote_end(correlated, binding, confirmed)?;
        e.state = ConnectionState::Retiring;
        e.retire = Some(RetireCause::Lost);
        e.releasing = true;
        Ok(())
    }

    /// The adapter released this attempt's physical binding, asked or not.
    pub fn released(&mut self, runtime: &RuntimeConnectionId, attempt: AttemptId) -> Observed {
        let Some(id) = self.bound(runtime, attempt) else {
            return Observed::Stale;
        };
        let e = self.entries.get_mut(&id).expect("indexed");
        match e.state {
            ConnectionState::Preparing => {
                let outcome = match e.offer.as_ref().map(|o| o.phase) {
                    Some(OfferPhase::Aborting(why)) => why,
                    // Dropped before ready without being asked.
                    _ => OfferOutcome::Failed,
                };
                Observed::Applied(self.unestablished(&id, outcome))
            }
            ConnectionState::Ready | ConnectionState::Retiring | ConnectionState::Unknown => {
                if matches!(e.retire, Some(RetireCause::Lost))
                    && e.transport
                        .remote_joined(
                            e.attempt == Some(attempt),
                            e.releasing && &e.spec.runtime_connection == runtime,
                        )
                        .is_err()
                {
                    return Observed::Invalid;
                }
                let cause = e.retire.unwrap_or(RetireCause::Lost);
                let (fact, was_bound) = e.retire_now(cause);
                let recipients = e.spec.recipients.clone();
                self.end_lifetime(&id, was_bound);
                Observed::Applied(vec![ConnectionEffect::Durable(Durable::Retired {
                    fact,
                    cause,
                    recipients,
                })])
            }
            ConnectionState::Retired => Observed::Stale,
        }
    }
}

impl ReadyReport {
    fn covers(&self, expected: &[NegotiatedStream]) -> bool {
        // The answer has unique IDs and at most MAX_STREAMS entries.
        // Equal cardinality plus inclusion rejects duplicates and extras.
        self.streams.len() == expected.len()
            && expected.iter().all(|stream| self.streams.contains(stream))
    }
}
