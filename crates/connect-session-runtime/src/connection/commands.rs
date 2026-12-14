use super::*;

impl<B> ConnectionBook<B> {
    // ---- commands -------------------------------------------------------

    /// `connection.prepare`: hold a new Connection in `preparing` with its
    /// immutable offer. Nothing durable: a crash before the offer finishes
    /// loses it and the client prepares again.
    ///
    /// `binding` is the shared binding module's value for this Connection;
    /// the book keeps it until the entry is evicted and never interprets it.
    pub fn prepare_bound(
        &mut self,
        spec: PrepareSpec,
        binding: B,
    ) -> Result<Effects, ConnectionError> {
        if spec.generation == 0
            || spec.membership_epoch == 0
            || !spec.offer.valid()
            || spec.replaces.as_ref() == Some(&spec.connection)
        {
            return Err(ConnectionError::InvalidRequest);
        }
        if self.entries.contains_key(&spec.connection)
            || self.by_runtime.contains_key(&spec.runtime_connection)
            || self.by_original.contains_key(&spec.offer_original)
        {
            return Err(ConnectionError::Exists);
        }
        if let Some(old) = spec.replaces.as_ref().and_then(|r| self.entries.get(r)) {
            // Lineage: the same participant, a strictly newer generation than
            // any the replaced Connection had while live.
            let live_generation = if old.terminal() {
                old.generation - 1
            } else {
                old.generation
            };
            if old.spec.participant != spec.participant || spec.generation <= live_generation {
                return Err(ConnectionError::InvalidRequest);
            }
        }
        let transport = self
            .model
            .declare_offer((self.authority)(&binding, &spec, 0))?;
        let id = spec.connection.clone();
        self.by_runtime
            .insert(spec.runtime_connection.clone(), id.clone());
        self.by_original
            .insert(spec.offer_original.clone(), id.clone());
        let mut entry = Entry {
            transport,
            generation: spec.generation,
            revision: 0,
            state: ConnectionState::Preparing,
            observed_at: None,
            offer: None,
            attempt: None,
            answer: None,
            readiness: None,
            retire: None,
            releasing: false,
            spec,
            binding,
        };
        let fact = entry.publish(ConnectionState::Preparing);
        let recipients = entry.spec.recipients.clone();
        self.entries.insert(id, entry);
        self.live += 1;
        Ok(vec![ConnectionEffect::Hint { fact, recipients }])
    }

    /// `connection.offer`: accept the original bound at prepare. Negotiation
    /// starts only once the store commits `Accepted` ([`Self::reserved`]).
    pub fn offer(
        &mut self,
        request: OfferRequest,
        now: u64,
    ) -> Result<OfferAdmit, ConnectionError> {
        let Some(e) = self.entries.get(&request.connection) else {
            return Err(ConnectionError::UnknownConnection);
        };
        if e.spec.offer_original != request.original {
            return Err(ConnectionError::Conflict);
        }
        if let Some(op) = &e.offer {
            let facts = (self.authority)(&e.binding, &e.spec, e.revision);
            if !facts.current || !facts.binding {
                return Err(ConnectionError::WrongState);
            }
            return if op.digest == request.digest {
                Ok(OfferAdmit::Replay(e.status().expect("offer present")))
            } else {
                Err(ConnectionError::Conflict)
            };
        }
        if e.state != ConnectionState::Preparing {
            return Err(ConnectionError::WrongState);
        }
        if request.digest.is_empty() {
            return Err(ConnectionError::InvalidRequest);
        }
        let mut effects = Vec::with_capacity(2);
        let e = self.entries.get_mut(&request.connection).expect("checked");
        e.transport.reserve(
            (self.authority)(&e.binding, &e.spec, e.revision),
            &e.spec,
            e.revision,
            request.deadline,
            now,
        )?;
        let reservation = Reservation::issue();
        e.offer = Some(OfferOp {
            reservation: reservation.clone(),
            original: request.original.clone(),
            digest: request.digest.clone(),
            deadline: request.deadline,
            phase: OfferPhase::Reserving,
        });
        effects.push(ConnectionEffect::Durable(Durable::Accepted {
            reservation,
            original: request.original.clone(),
            digest: request.digest,
            connection: request.connection.clone(),
            participant: e.spec.participant.clone(),
            membership_epoch: e.spec.membership_epoch,
            deadline: request.deadline,
        }));
        effects.push(ConnectionEffect::Schedule {
            original: request.original,
            connection: request.connection.clone(),
            at: request.deadline,
        });
        Ok(OfferAdmit::Accepted(effects))
    }

    /// The store committed `Accepted`. Start negotiating, or, if the
    /// original was stopped while the acceptance was pending, finish it now
    /// that there is an acceptance to finish.
    pub fn reserved(
        &mut self,
        original: &OriginalId,
        reservation: &Reservation,
        now: u64,
    ) -> Result<Effects, ConnectionError> {
        let id = self.connection_of(original)?;
        let e = self.entries.get_mut(&id).expect("indexed");
        if e.offer
            .as_ref()
            .is_some_and(|op| &op.reservation != reservation)
        {
            return Err(ConnectionError::WrongState);
        }
        let outcome = match e.offer.as_ref().map(|o| o.phase) {
            Some(OfferPhase::Reserving) => {
                // The store can answer after a timer or a revocation, even
                // when the corresponding owner wake is still queued.
                let facts = (self.authority)(&e.binding, &e.spec, e.revision);
                let deadline = e.offer.as_ref().expect("reserving").deadline;
                let stop = if !facts.current || !facts.binding {
                    e.retire = Some(RetireCause::Revoked);
                    Some(OfferOutcome::Ended)
                } else if deadline <= now {
                    Some(OfferOutcome::Expired)
                } else {
                    None
                };
                if let Some(why) = stop {
                    e.transport.stop(why, false, now, deadline, e.revision)?;
                }
                stop
            }
            Some(OfferPhase::Aborting(why)) if e.attempt.is_none() => Some(why),
            Some(_) => return Ok(Vec::new()),
            None => return Err(ConnectionError::UnknownOriginal),
        };
        match (e.transport.reply(true)?, outcome) {
            (flow::Reply::Negotiate, None) => Ok(vec![self.negotiate(&id)]),
            (flow::Reply::Finish, Some(why)) => Ok(self.unestablished(&id, why)),
            _ => Err(ConnectionError::WrongState),
        }
    }

    /// The store refused `Accepted` (duplicate original, quota). The original
    /// was never accepted, so nothing is recorded for it, now or later. The
    /// declaration remains available after an ordinary refusal. Cancellation,
    /// expiry and end before refusal retire the original with a hint.
    ///
    /// Only an original still waiting for its acceptance can be refused. A
    /// refusal after [`Self::reserved`] contradicts the store's own answer and
    /// is rejected with `WrongState` without changing anything.
    pub fn reservation_failed(
        &mut self,
        original: &OriginalId,
        reservation: &Reservation,
    ) -> Result<Effects, ConnectionError> {
        let id = self.connection_of(original)?;
        let e = self.entries.get_mut(&id).expect("indexed");
        if e.offer
            .as_ref()
            .is_some_and(|op| &op.reservation != reservation)
        {
            return Err(ConnectionError::WrongState);
        }
        let phase = e
            .offer
            .as_ref()
            .ok_or(ConnectionError::UnknownOriginal)?
            .phase;
        if e.attempt.is_some() || !matches!(phase, OfferPhase::Reserving | OfferPhase::Aborting(_))
        {
            return Err(ConnectionError::WrongState);
        }
        match e.transport.reply(false)? {
            flow::Reply::Refused => {
                e.offer = None;
                Ok(Vec::new())
            }
            flow::Reply::Retire => {
                e.offer = None;
                let cause = e.retire.take().unwrap_or(RetireCause::Ended);
                let (fact, was_bound) = e.retire_now(cause);
                let recipients = e.spec.recipients.clone();
                self.end_lifetime(&id, was_bound);
                Ok(vec![ConnectionEffect::Hint { fact, recipients }])
            }
            _ => Err(ConnectionError::WrongState),
        }
    }

    /// The owner cancels the original before it is ready.
    pub fn cancel(&mut self, original: &OriginalId) -> Result<Effects, ConnectionError> {
        let id = self.connection_of(original)?;
        let e = &self.entries[&id];
        if !(self.authority)(&e.binding, &e.spec, e.revision).current {
            return Err(ConnectionError::WrongState);
        }
        match e.offer.as_ref().map(|o| o.phase) {
            None => Err(ConnectionError::UnknownOriginal),
            Some(OfferPhase::Finished(_)) => Err(ConnectionError::Finished),
            Some(OfferPhase::Aborting(_)) => Ok(Vec::new()),
            Some(_) => self.abandon(&id, OfferOutcome::Cancelled, 0),
        }
    }

    /// A scheduled deadline fired. Acts only if the original is still
    /// unfinished and its deadline has passed; any other wake is stale.
    pub fn expire(&mut self, original: &OriginalId, now: u64) -> Effects {
        let Ok(id) = self.connection_of(original) else {
            return Vec::new();
        };
        let due = self.entries[&id].offer.as_ref().is_some_and(|o| {
            now >= o.deadline
                && matches!(
                    o.phase,
                    OfferPhase::Reserving | OfferPhase::Negotiating | OfferPhase::Answered
                )
        });
        if !due {
            return Vec::new();
        }
        self.abandon(&id, OfferOutcome::Expired, now)
            .expect("live offer deadline row")
    }

    /// End a Connection's lifetime. Idempotent. A ready Connection releases
    /// its physical binding and retires when the adapter confirms; one still
    /// negotiating is aborted and its original ends as `Ended`.
    pub fn retire(
        &mut self,
        connection: &ConnectionId,
        cause: RetireCause,
    ) -> Result<Effects, ConnectionError> {
        if matches!(cause, RetireCause::Lost | RetireCause::Unestablished(_)) {
            // Only adapter reports and offer outcomes produce these.
            return Err(ConnectionError::InvalidRequest);
        }
        let Some(e) = self.entries.get_mut(connection) else {
            return Err(ConnectionError::UnknownConnection);
        };
        match (e.state, e.offer.as_ref().map(|o| o.phase)) {
            (ConnectionState::Retired | ConnectionState::Retiring, _) => Ok(Vec::new()),
            (ConnectionState::Preparing, None) => {
                // Never offered: nothing was recorded, so its end is a hint.
                let (fact, was_bound) = e.retire_now(cause);
                let recipients = e.spec.recipients.clone();
                self.end_lifetime(connection, was_bound);
                Ok(vec![ConnectionEffect::Hint { fact, recipients }])
            }
            (ConnectionState::Preparing, Some(OfferPhase::Aborting(_))) => {
                // Already stopping. Remember the retire, so a refused
                // acceptance still ends the Connection rather than
                // returning it to `preparing`.
                e.retire.get_or_insert(cause);
                Ok(Vec::new())
            }
            (ConnectionState::Preparing, Some(_)) => {
                e.retire = Some(cause);
                self.abandon(connection, OfferOutcome::Ended, 0)
            }
            (ConnectionState::Unknown, _) if e.releasing => Ok(Vec::new()),
            (ConnectionState::Ready | ConnectionState::Unknown, _) => {
                let attempt = e.attempt.expect("ready and unknown keep their binding");
                if e.state == ConnectionState::Ready {
                    e.state = ConnectionState::Retiring;
                }
                e.retire = Some(cause);
                e.releasing = true;
                Ok(vec![ConnectionEffect::Release {
                    connection: connection.clone(),
                    runtime_connection: e.spec.runtime_connection.clone(),
                    attempt,
                    generation: e.generation,
                }])
            }
        }
    }
}
