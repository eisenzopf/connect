//! Admit a scoped request and reserve its capacity.
use super::*;

impl<S: DurableSink, M: ReplaceMedia> Replacer<S, M> {
    /// Admit one replace. Authorization is decided from the grant the
    /// service holds; nothing here reads storage.
    pub(crate) fn submit(
        &self,
        slot: SlotRef,
        grant: &ReplaceGrant,
        submit: ReplaceSubmit,
    ) -> Result<ReplaceStatus, ReplaceRefusal> {
        self.submit_until(slot, grant, submit, None)
    }

    /// A library request may carry a shorter absolute deadline. Preserve
    /// both the exact durable cutoff and the remaining monotonic window.
    pub(crate) fn submit_until(
        &self,
        slot: SlotRef,
        grant: &ReplaceGrant,
        submit: ReplaceSubmit,
        until: Option<i64>,
    ) -> Result<ReplaceStatus, ReplaceRefusal> {
        let native = submit.scope.native.clone();
        let (original, request) = self.reserve_command_until(slot, grant, submit, until)?;
        let Some(request) = request else {
            return Ok(self.status(slot, &original));
        };
        // Resolve receive permissions, attach the candidate and decide in
        // one owner turn. A rejected intent leaves no unowned candidate.
        let decision = self
            .owner
            .turn(slot, |s| match s.admit_replacement(request) {
                Ok(connect_session_runtime::AdmitOutcome::Accepted(effects)) => (Ok(()), effects),
                // A Session receipt can outlive the global service window.
                // The journal lookup preceding admission already handles
                // accepted originals. A Session replay here has no writer
                // to wake our waiter, so release our fresh reservation.
                Ok(connect_session_runtime::AdmitOutcome::Replay(_)) => {
                    (Err(MoveError::Conflict), Vec::new())
                }
                Err(refused) => (Err(refused), Vec::new()),
            });
        let refused = match decision {
            Ok(Ok(())) => {
                if let Some(plan) = native {
                    plan.watch_authority(&self.carriers.runtime);
                }
                return Ok(self.status(slot, &original));
            }
            Ok(Err(MoveError::Conflict | MoveError::StaleRevision)) => ReplaceRefusal::Conflict,
            Ok(Err(MoveError::NotPermitted)) => ReplaceRefusal::Forbidden,
            Ok(Err(MoveError::Busy)) => ReplaceRefusal::Busy,
            Ok(Err(_)) => ReplaceRefusal::Invalid,
            Err(_) => ReplaceRefusal::Stopped,
        };
        // Not admitted: nothing was written, so nothing stays reserved.
        let mut live = self.carriers.lock();
        if live
            .get(&original)
            .is_some_and(|l| l.accepted.is_none() && l.replayed.is_none())
        {
            live.remove(&original);
            self.carriers.capacity().release(&original);
        }
        Err(refused)
    }

    /// Reserve capacity once before the Session turn. Existing originals
    /// have no new request and must never dispatch a second intent.
    #[cfg(test)]
    pub(super) fn reserve_command(
        &self,
        slot: SlotRef,
        grant: &ReplaceGrant,
        submit: ReplaceSubmit,
    ) -> Result<(OriginalId, Option<MoveRequest>), ReplaceRefusal> {
        self.reserve_command_until(slot, grant, submit, None)
    }

    fn reserve_command_until(
        &self,
        slot: SlotRef,
        grant: &ReplaceGrant,
        mut submit: ReplaceSubmit,
        until: Option<i64>,
    ) -> Result<(OriginalId, Option<MoveRequest>), ReplaceRefusal> {
        let explicit = if let Some(until) = until {
            let at = until.checked_mul(1000).ok_or(ReplaceRefusal::Invalid)?;
            let remaining = at
                .checked_sub(chrono::Utc::now().timestamp_millis())
                .filter(|left| {
                    *left > 0 && *left <= connect_protocol::transitions::MAX_OPERATION_TTL * 1000
                })
                .ok_or(ReplaceRefusal::Invalid)?;
            if submit.scope.request.as_ref().map(|v| v.expires_at) != Some(until) {
                return Err(ReplaceRefusal::Invalid);
            }
            submit.within = submit
                .within
                .min(u64::try_from(remaining).map_err(|_| ReplaceRefusal::Invalid)?);
            Some(at)
        } else {
            None
        };
        if !grant.may_replace
            || grant
                .credential_expires_at
                .is_none_or(|until| until <= chrono::Utc::now().timestamp())
            || grant.identity != grant.participant_identity
            || grant.identity != grant.target_identity
            || grant.identity != submit.key.owner
            || grant.keys != submit.key.keys
            || grant.tenant != submit.key.tenant
            || grant.session.session.as_str() != submit.session
        {
            return Err(ReplaceRefusal::Forbidden);
        }
        if self.owner.resolve(&grant.session).ok() != Some(slot)
            || !self
                .owner
                .read(slot, |s| {
                    s.conversation() == Some(submit.conversation.as_str())
                })
                .unwrap_or(false)
        {
            return Err(ReplaceRefusal::Forbidden);
        }
        let expected_revision = submit
            .named
            .expected_revision
            .ok_or(ReplaceRefusal::Invalid)?;
        let original = submit.key.replacement_id().ok_or(ReplaceRefusal::Invalid)?;
        {
            let mut live = self.carriers.lock();
            if let Some(existing) = live.get_mut(&original) {
                if explicit.is_some() && existing.record.expires_at != explicit
                    || existing.record.digest != submit.digest
                    || existing.record.key != submit.key
                    || existing.slot != slot
                {
                    return Err(ReplaceRefusal::Conflict);
                }
                if let Some(refusal) = existing.accept_refused {
                    return Err(refusal);
                }
                // A duplicate can wake a stalled journal write. Only the
                // original lane has custody of its exact reservation.
                if !existing.accept_settled {
                    self.owner.wake_reservation(slot, &original);
                }
                existing.resume_finish();
                // Only the submitter that inserted the reservation may
                // enter admission. Concurrent retries await the same accept.
                drop(live);
                return Ok((original, None));
            } else {
                let reservation = match submit.scope.source_pair() {
                    Some(pair) => {
                        let route = submit
                            .scope
                            .telephone
                            .as_ref()
                            .map(|leg| leg.account.witness.clone());
                        Reservation::guarded(pair.intent_guard(route))
                    }
                    // Isolated media fixtures do not have an installed controller.
                    #[cfg(test)]
                    None => Reservation::default(),
                    #[cfg(not(test))]
                    None => return Err(ReplaceRefusal::Forbidden),
                };
                let tenant =
                    capacity_tenant(submit.key.keys.tenant).ok_or(ReplaceRefusal::Invalid)?;
                let (journal, receipts) = self.carriers.budgets.budgets(&tenant);
                // One unit per recipient of the finish, plus one (the
                // runtime's `Resources::reserve` rule), at most 257.
                if submit.recipients.len() > 256 {
                    return Err(ReplaceRefusal::Capacity);
                }
                let reserve = submit.recipients.len() as u16 + 1;
                // The accepted record is the admission's own receipt.
                let immediate = Units {
                    journal: 0,
                    receipts: 1,
                };
                let mut capacity = self.carriers.capacity();
                // A recovered Unknown retains its original promise. Durable
                // replay is resolved before a fresh command enters this path.
                if capacity.kind(&original).is_some() {
                    return Err(ReplaceRefusal::Conflict);
                }
                // The writer reserves one terminal delivery per recipient,
                // including at least the submitter. Keep a known-full
                // rejection out of both the original index and the Session.
                let deliveries = u64::from(reserve - 1).max(1);
                if self
                    .carriers
                    .budgets
                    .journal_room()
                    .is_some_and(|room| room < deliveries)
                {
                    return Err(ReplaceRefusal::Capacity);
                }
                capacity
                    .admit(
                        original.clone(),
                        tenant.clone(),
                        reserve,
                        immediate,
                        Scope::All,
                        journal,
                        receipts,
                    )
                    .map_err(|_| ReplaceRefusal::Capacity)?;
                live.insert(
                    original.clone(),
                    Live {
                        telephone: submit.scope.telephone.as_ref().map(|_| Box::default()),
                        reservation: Some(reservation),
                        record: AcceptRecord {
                            key: submit.key.clone(),
                            command_type: "connection.replace",
                            digest: submit.digest.clone(),
                            conversation: submit.conversation.clone(),
                            conversation_k: submit.conversation_k,
                            session: submit.session.clone(),
                            connection: submit.named.connection_id.clone(),
                            expected_revision: submit.named.expected_revision,
                            authority: submit.authority.clone(),
                            terminal_reserve: reserve,
                            expires_at: explicit.or_else(|| {
                                wall_ms()
                                    .and_then(|now| now.checked_add(submit.within))
                                    .and_then(|at| i64::try_from(at).ok())
                            }),
                        },
                        credential: grant.credential.clone(),
                        fresh_at_switch: grant.revocable_elsewhere,
                        recipients: submit.recipients.clone(),
                        accepted: None,
                        replayed: None,
                        finished: None,
                        decoder_receipt: None,
                        result_json: Arc::default(),
                        closed: false,
                        cancel_requested: false,
                        cancel_during_cut: false,
                        revision: 0,
                        media_effects: Vec::new(),
                        finishing: false,
                        owed: None,
                        finish_hint: None,
                        settlement_ticket: None,
                        saved: Arc::default(),
                        slot,
                        participant: submit.participant.clone(),
                        old: submit.old.clone(),
                        new: submit.new.clone(),
                        required: submit.required.clone(),
                        prepared: false,
                        named: submit.named.clone(),
                        scope: submit.scope.clone(),
                        identity: grant.identity.clone(),
                        tenant: submit.key.tenant.clone(),
                        may_replace: grant.may_replace,
                        credential_expires_at: grant.credential_expires_at,
                        target: submit.scope.source_pair().map(|plan| plan.target()),
                        route: submit.scope.telephone.as_ref().map(|leg| leg.route.clone()),
                        created_at: wall_ms().map_or(0, |ms| i64::try_from(ms / 1000).unwrap_or(0)),
                        accept_settled: false,
                        accept_refused: None,
                        accept_waiters: None,
                    },
                );
            }
        }
        let request = MoveRequest {
            engagement: grant.engagement,
            expected_revision,
            original: original.clone(),
            digest: submit.digest,
            variant: MoveVariant::ReplaceAttachment {
                participant: submit.participant,
                old: submit.old,
                new: submit.new,
            },
            required: submit.required,
            deadline: self
                .owner
                .now()
                .saturating_add(submit.scope.source_pair().map_or(submit.within, |plan| {
                    let remaining = plan
                        .deadline
                        .saturating_duration_since(tokio::time::Instant::now());
                    submit
                        .within
                        .min(u64::try_from(remaining.as_millis()).unwrap_or(u64::MAX))
                })),
            drain: None,
            durable: true,
            successor_may_receive: Default::default(),
        };
        Ok((original, Some(request)))
    }
}
