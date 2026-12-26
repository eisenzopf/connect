use super::*;

const STALE: Error = Error::Conflict("operation attempt is no longer open");
const CHANGED: Error = Error::Conflict("operation changed since it was read");

fn fact(owner: PrincipalKey, op: OpKey, revision: u64, phase: Phase) -> Fact {
    Fact {
        tenant_k: owner.tenant,
        actor_k: owner.key,
        conversation_k: None,
        session_k: None,
        subject_kind: SUBJECT_RECEIPT,
        subject_k: op.get(),
        revision: Some(revision as i64),
        occurred_ms: now_ms(),
        body: vec![],
        deliveries: vec![],
        phase,
    }
}

impl Tx<'_> {
    fn receipt_event(&mut self, op: OpKey, event: Event) -> Result<()> {
        let row = self.live.moves.record(op).ok_or(CHANGED)?;
        let (revision, phase) = self.live.moves.receipt_step(op, &event)?;
        self.stage_move(fact(row.owner, op, revision, phase), Change::Receipt(event))
    }

    pub(crate) fn accept_receipt(
        &mut self,
        intent: AcceptIntent<'_>,
        name: Name,
    ) -> Result<Accept> {
        let epoch = self.epoch as u64;
        let reserve = intent.terminal_reserve;
        let expires = intent.expires_at;
        let op = if let Some(row) = self.live.moves.lookup(name) {
            if !self.live.moves.receipt(row.op)
                || row.owner != intent.owner
                || row.operation_id != intent.operation_id
                || row.command != intent.command
                || row.digest != *intent.digest
            {
                return Err(Error::Conflict(
                    "operation ID was used for a different command",
                ));
            }
            if row.status()? != Status::Interrupted {
                return Ok(Accept::Replay(row.clone()));
            }
            let op = row.op;
            self.receipt_event(
                op,
                Event::Retry {
                    epoch,
                    reserve,
                    expires,
                },
            )?;
            op
        } else {
            let op = OpKey(self.keys.op.checked_add(1).ok_or(Error::Storage)?);
            let phase = Phase::Admission {
                mutation_id: expiry_key(intent.operation_id)?,
                digest: *intent.digest,
            };
            let change = Event::Admit {
                command: intent.command,
                epoch,
                session: intent.session.map(|s| s.get()),
                reserve,
                expires,
            };
            self.claim_original(name, crate::originals::Owner::Operation)?;
            self.stage_move(fact(intent.owner, op, 1, phase), Change::Receipt(change))?;
            self.keys.op = op.get();
            self.keys.operation_tail_removed = true;
            self.tenant_add(intent.owner.tenant, 1, 0);
            op
        };
        let row = self.live.moves.record(op).ok_or(BAD)?;
        let revision = row.revision;
        let accepted_at = row.accepted_at;
        self.reserve_terminal(intent, op.get(), revision, None)?;
        Ok(Accept::New(Accepted {
            issuance: self.issue(),
            device: None,
            device_signal: None,
            op: op.get(),
            revision,
            epoch: self.epoch,
            writer: self.keys.writer,
            operation_id: intent.operation_id.to_vec(),
            committing: false,
            accepted_at,
        }))
    }

    pub(crate) fn begin_receipt(
        &mut self,
        handle: &mut Accepted,
        intent: crate::EffectIntent<'_>,
    ) -> Result<EffectKey> {
        let op = handle.op();
        let row = self.live.moves.record(op).ok_or(STALE)?;
        if row.revision != handle.revision
            || row.owner_epoch != handle.epoch as u64
            || row.operation_id != handle.operation_id
            || !row.state.is_open()
            || handle.committing != (row.state == OperationState::Committing)
        {
            return Err(STALE);
        }
        if intent.provider == Provider::DeviceSignal && !row.command.signals_device() {
            return Err(Error::Invalid("this command signals no device"));
        }
        let effect = self.keys.effect.checked_add(1).ok_or(Error::Storage)?;
        self.receipt_event(
            op,
            Event::Issue {
                effect,
                provider: intent.provider,
                reference: intent.provider_ref.map(str::to_owned),
            },
        )?;
        self.keys.effect = effect;
        handle.revision = self.live.moves.record(op).ok_or(BAD)?.revision;
        handle.issuance = self.issue();
        handle.device_signal =
            (intent.provider == Provider::DeviceSignal).then_some(EffectKey(effect));
        handle.committing = true;
        Ok(EffectKey(effect))
    }

    pub(crate) fn settle_receipt(
        &mut self,
        effect: EffectKey,
        state: EffectState,
        reference: Option<&str>,
        from: Option<i64>,
    ) -> Result<EffectRecord> {
        let prior = self.live.moves.effect(effect).ok_or(Error::NotFound)?;
        if let Some(epoch) = from {
            if prior.owner_epoch != epoch as u64 || prior.state != EffectState::Submitting {
                return Err(Error::Conflict("external effect changed since it was read"));
            }
        } else if !matches!(prior.state, EffectState::Submitting | EffectState::Unknown) {
            return Err(Error::Conflict("external effect is already settled"));
        }
        if reference.is_some()
            && prior.provider_ref.is_some()
            && prior.provider_ref.as_deref() != reference
        {
            return self.poison(Error::Conflict("provider reference is already known"));
        }
        let op = prior.op;
        self.receipt_event(
            op,
            Event::Settle {
                effect: effect.get(),
                state,
                reference: reference.map(str::to_owned),
            },
        )?;
        self.live.moves.effect(effect).cloned().ok_or(BAD)
    }

    pub(crate) fn answer_receipt(
        &mut self,
        op: OpKey,
        revision: u64,
        from: OperationState,
        state: OperationState,
        code: Option<FailureCode>,
        payload: Option<&[u8]>,
        handle: Option<&Accepted>,
    ) -> Result<OperationRecord> {
        check::to_i64(revision, "revision")?;
        let err = if handle.is_some() { STALE } else { CHANGED };
        let row = self.live.moves.record(op).ok_or_else(|| err.clone())?;
        if row.state != from
            || row.revision != revision
            || handle.is_some_and(|h| {
                h.epoch as u64 != row.owner_epoch || h.operation_id != row.operation_id
            })
        {
            return Err(err);
        }
        self.receipt_event(
            op,
            Event::Answer {
                state,
                code,
                payload: payload.map(<[u8]>::to_vec),
            },
        )?;
        let row = self.live.moves.record(op).cloned().ok_or(BAD)?;
        self.finished.push(row.clone());
        Ok(row)
    }
}
