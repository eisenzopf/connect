use super::*;

impl Tx<'_> {
    pub(super) fn stage_move(&mut self, mut fact: Fact, change: Change) -> Result<()> {
        let private = fact.subject_kind == crate::session_journal::SUBJECT_RECEIPT;
        if self.session_appended
            || (!private && self.movement.facts.len() >= crate::session_journal::MAX_FACTS)
        {
            return self.poison(Error::Invalid("movement batch size"));
        }
        if let Err(error) = change.check_principals(&fact, &self.live.originals) {
            return self.poison(error);
        }
        let seq = self
            .keys
            .session_seq
            .checked_add(self.movement.facts.len() as i64 + 1)
            .ok_or(Error::Storage)?;
        fact.body = evidence::seal(
            self.live.moves.ids.as_ref().ok_or(Error::Storage)?,
            self.installation,
            seq,
            &fact,
            &change,
        )?;
        if private {
            // Recovery may close many prior attempts atomically. Bound
            // each private INSERT, keeping the entire job provisional.
            let bytes = fact.body.len()
                + 160
                + match &fact.phase {
                    Phase::Admission { mutation_id, .. } => mutation_id.len(),
                    _ => 0,
                };
            if self.movement.facts.len() >= crate::session_journal::MAX_FACTS
                || self.movement.private_bytes + bytes > check::MAX_BODY
            {
                if self
                    .movement
                    .facts
                    .iter()
                    .any(|f| f.subject_kind != crate::session_journal::SUBJECT_RECEIPT)
                {
                    return self.poison(Error::Invalid("mixed receipt batch size"));
                }
                let page = self.movement.take_page();
                if let Err(e) = self.write_batch(&page) {
                    return self.poison(e);
                }
                self.movement.private_bytes = 0;
            }
            self.movement.private_bytes += bytes;
        }
        let prior = match self.live.moves.apply(seq, &fact, change, self.installation) {
            Ok(prior) => prior,
            Err(error) => return self.poison(error),
        };
        self.undo.push(Undo::Move(Box::new(prior)));
        self.movement.push(fact);
        Ok(())
    }

    pub(crate) fn accept_move(
        &mut self,
        intent: AcceptIntent<'_>,
        source: &OperationSource,
    ) -> Result<Accept> {
        let actor = intent.owner;
        let name = Name::new(actor.tenant, actor.key, intent.operation_id);
        let cid = intent
            .journal
            .ok_or(Error::Invalid("missing conversation"))?;
        let authority = source
            .replacement()
            .ok_or(Error::Invalid("missing replacement"))?;
        let reserve = intent
            .terminal_reserve
            .ok_or(Error::Invalid("missing reserve"))?;
        let now = now_ms();
        let owner_epoch = self.epoch as u64;
        let expires_at = intent.expires_at;
        let (op, revision, phase, change) = if self.live.originals.holds_operation(name) {
            let existing = self
                .live
                .moves
                .lookup(name)
                .ok_or(Error::Conflict("different operation owner"))?;
            if existing.owner != actor
                || existing.command != intent.command
                || existing.operation_id != intent.operation_id
                || existing.digest != *intent.digest
                || existing.source.as_deref() != Some(source)
                || existing.journal != intent.journal
            {
                return Err(Error::Conflict(
                    "operation ID was used for a different command",
                ));
            }
            if existing.status()? != Status::Interrupted {
                return Ok(Accept::Replay(existing.clone()));
            }
            let original = self
                .live
                .moves
                .by_key
                .get(&existing.op)
                .ok_or(Error::Storage)?;
            (
                existing.op.get(),
                existing.revision.checked_add(1).ok_or(Error::Storage)?,
                Phase::Observation {
                    original_seq: original.seq,
                },
                Change::Retry {
                    owner_epoch,
                    reserve,
                    expires_at,
                },
            )
        } else {
            let id = std::str::from_utf8(intent.operation_id)
                .map_err(|_| Error::Invalid("invalid movement ID"))?;
            let op = self.keys.op.checked_add(1).ok_or(Error::Storage)?;
            (
                op,
                1,
                Phase::Admission {
                    mutation_id: id.to_owned(),
                    digest: *intent.digest,
                },
                Change::Admit {
                    owner_epoch,
                    reserve,
                    expires_at,
                    conversation: source.conversation_id.clone(),
                    session: source.session_id.clone(),
                    expected_revision: source.expected_revision,
                    authority: Box::new(authority.clone()),
                },
            )
        };
        let fact = Fact {
            tenant_k: actor.tenant,
            actor_k: actor.key,
            conversation_k: Some(cid),
            session_k: Some(session_address(actor.tenant, cid, &source.session_id)),
            subject_kind: SUBJECT_MOVEMENT,
            subject_k: op,
            revision: Some(check::to_i64(revision, "movement revision")?),
            occurred_ms: now,
            body: vec![],
            deliveries: vec![],
            phase,
        };
        if revision == 1 {
            self.claim_original(name, crate::originals::Owner::Operation)?;
        }
        self.stage_move(fact, change)?;
        if revision == 1 {
            self.keys.op = op;
            self.keys.operation_tail_removed = true;
            self.tenant_add(actor.tenant, 1, 0);
        }
        self.reserve_terminal(intent, op, revision, Some(source))?;
        Ok(Accept::New(Accepted {
            issuance: self.issue(),
            device: None,
            device_signal: None,
            op,
            revision,
            epoch: self.epoch,
            writer: self.keys.writer,
            operation_id: intent.operation_id.to_vec(),
            committing: false,
            accepted_at: now,
        }))
    }

    pub(crate) fn begin_move(
        &mut self,
        handle: &mut Accepted,
        intent: crate::EffectIntent<'_>,
    ) -> Result<EffectKey> {
        let op = handle.op();
        self.live.moves.require_current(handle)?;
        let before = self.live.moves.by_key.get(&op).ok_or(Error::NotFound)?;
        if before.cancelled_start() || self.movement.completed.contains_key(&op) {
            return Err(Error::Conflict("unmatched movement attempt"));
        }
        if intent.provider == Provider::DeviceSignal && !before.row.command.signals_device() {
            return Err(Error::Invalid("this command signals no device"));
        }
        let seq = before.seq;
        let next = self.keys.effect.checked_add(1).ok_or(Error::Storage)?;
        if before.device.is_some() && before.active.is_some() {
            return Err(Error::Conflict("device attempt already issued"));
        }
        let telephone = before.telephone();
        let change =
            match (telephone, intent.provider, intent.provider_ref) {
                (true, Provider::SipReplace, Some(call_id)) if before.active.is_none() => {
                    check::id(call_id, "telephone Call-ID")?;
                    Change::Dial {
                        effect: next,
                        call_id: call_id.to_owned(),
                    }
                }
                (true, Provider::DeviceSignal, None)
                    if before.dial().is_some_and(|key| {
                        before.active == Some(key)
                            && !self.movement.settlements.contains_key(&key)
                            && !self.movement.facts.iter().any(|f| {
                                f.subject_k == op.get() && f.subject_kind == SUBJECT_MOVEMENT
                            })
                    }) =>
                {
                    Change::Issue { effect: next }
                }
                (false, Provider::DeviceSignal, None) => Change::Issue { effect: next },
                _ => return Err(Error::Conflict("unmatched movement attempt")),
            };
        if let Some(old) = before.active.filter(|_| !telephone) {
            if self.movement.settlements.remove(&old) != Some(EffectState::Failed) {
                return self.poison(Error::Conflict("movement attempt still outstanding"));
            }
            let attempt_seq = self.live.moves.attempts.get(&old).ok_or(Error::Storage)?.0;
            let fact = before.fact(
                now_ms(),
                before.row.revision,
                Phase::Settlement {
                    original_seq: seq,
                    attempt_seq,
                    terminal: false,
                },
            )?;
            self.stage_move(fact, Change::Unpublished { effect: old.get() })?;
        }
        let current = self.live.moves.by_key.get(&op).ok_or(Error::Storage)?;
        let revision = current.row.revision + u64::from(!handle.committing);
        let fact = current.fact(now_ms(), revision, Phase::Attempt { original_seq: seq })?;
        self.stage_move(fact, change)?;
        self.keys.effect = next;
        handle.issuance = self.issue();
        handle.device_signal =
            (intent.provider == Provider::DeviceSignal).then_some(EffectKey(next));
        if let Some(device) = &handle.device {
            self.offer_changes
                .push(crate::offer_dispatch::Change::Begin(
                    op,
                    EffectKey(next),
                    device.clone(),
                ));
        }
        handle.committing = true;
        handle.revision = revision;
        Ok(EffectKey(next))
    }

    pub(crate) fn settle_move(
        &mut self,
        key: EffectKey,
        state: EffectState,
        epoch: Option<i64>,
    ) -> Result<EffectRecord> {
        let mut row = self
            .live
            .moves
            .effect(key)
            .cloned()
            .ok_or(Error::NotFound)?;
        if row.state != EffectState::Submitting
            || epoch.is_some_and(|e| row.owner_epoch != e as u64)
            || self.movement.settlements.contains_key(&key)
        {
            return Err(Error::Conflict("movement attempt already resolved"));
        }
        row.state = state;
        if state != EffectState::Unknown {
            row.settled_at = Some(
                self.movement
                    .completed
                    .get(&row.op)
                    .map_or_else(now_ms, |finish| finish.row.updated_at),
            );
        }
        self.movement.settlements.insert(key, state);
        if row.provider == Provider::DeviceSignal {
            self.offer_changes.push(crate::offer_dispatch::Change::End(
                row.op,
                key,
                state == EffectState::Confirmed,
            ));
        }
        Ok(row)
    }

    pub(crate) fn finish_move(
        &mut self,
        op: OpKey,
        revision: u64,
        from: OperationState,
        state: OperationState,
        code: Option<FailureCode>,
        payload: Option<&[u8]>,
    ) -> Result<OperationRecord> {
        let current = self.live.moves.original(op).ok_or(Error::NotFound)?;
        if self.movement.completed.contains_key(&op)
            || current.row.revision != revision
            || current.row.state != from
            || !from.is_open()
        {
            return Err(Error::Conflict("stale movement finish"));
        }
        let (state, code, payload) = if current.cancelled_start() {
            if !matches!(state, OperationState::Failed | OperationState::Cancelled) {
                return Err(Error::Conflict("Start was cancelled before publication"));
            }
            // ORCH-REPLACE/preparation-withdrawn discarded the candidate. A
            // restart between that observation and the terminal delivery
            // retains the TargetLost failure (StoredFailure::Refused).
            if code == Some(FailureCode::Interrupted) {
                (
                    OperationState::Failed,
                    Some(FailureCode::Refused),
                    Some(br#"{"problem":"target-lost"}"#.as_slice()),
                )
            } else {
                (state, code, payload)
            }
        } else if current.pending().is_some() {
            if state == OperationState::Succeeded {
                return Err(Error::Conflict("unobserved setup"));
            }
            (OperationState::Unknown, None, None)
        } else {
            (state, code, payload)
        };
        let mut row = current.row.clone();
        row.state = state;
        row.code = code;
        row.outcome = payload.map(<[u8]>::to_vec);
        row.revision += 1;
        row.updated_at = now_ms();
        row.finished_at = Some(row.updated_at);
        // The flush accepts exactly this end for every attempt still open,
        // so the caller's record already equals the committed one.
        row.close_attempts(telephone::disposition(state));
        self.finished.push(row.clone());
        self.movement.completed.insert(
            op,
            Completion {
                row: row.clone(),
                projection: None,
                withdrawn_cut: None,
            },
        );
        Ok(row)
    }

    pub(crate) fn project_move(&mut self, projection: Projection) -> Result<bool> {
        let op = projection.operation(self.live.moves.ids.as_ref().ok_or(Error::Storage)?)?;
        let Some(finish) = self.movement.completed.get_mut(&op) else {
            return Ok(false);
        };
        projection.validate(&finish.row)?;
        if finish.projection.is_some() {
            return Err(Error::Conflict("ambiguous movement delivery"));
        }
        finish.projection = Some(projection);
        Ok(true)
    }

    pub(crate) fn flush_moves(&mut self) -> Result<()> {
        // Restart can close an entire installation in one transaction.
        // Bound every independent append, including the byte budget, and
        // keep all pages provisional until the outer recovery commit.
        // Standalone close-outs are staged immediately. Their last page
        // can precede an arbitrarily large set of addressed close-outs.
        let recovering = !self.session_appended
            && self
                .movement
                .facts
                .iter()
                .all(|f| f.subject_kind == crate::session_journal::SUBJECT_RECEIPT)
            && self
                .movement
                .completed
                .values()
                .all(|finish| finish.row.owner_epoch != self.epoch as u64);
        self.flush_admissions()?;
        let mut bytes = self.movement.private_bytes;
        for (op, finish) in std::mem::take(&mut self.movement.completed) {
            let Completion {
                row,
                projection,
                withdrawn_cut,
            } = finish;
            let current = self.live.moves.by_key.get(&op).ok_or(Error::Storage)?;
            let original_seq = current.seq;
            let phase = if let Some(key) = current.active {
                let attempt_seq = self.live.moves.attempts.get(&key).ok_or(Error::Storage)?.0;
                let expected = telephone::disposition(row.state);
                if self.movement.settlements.remove(&key) != Some(expected) {
                    return Err(Error::Conflict("unconfirmed movement outcome"));
                }
                if row.state == OperationState::Unknown {
                    Phase::Unknown {
                        original_seq,
                        attempt_seq,
                    }
                } else {
                    Phase::Settlement {
                        original_seq,
                        attempt_seq,
                        terminal: true,
                    }
                }
            } else if let Some(attempt_seq) = current.pending() {
                Phase::Unknown {
                    original_seq,
                    attempt_seq,
                }
            } else if row.status()? == Status::Interrupted {
                // The prior attempt is closed. The original name is still
                // eligible for a fresh, authorized admission, never a resend.
                Phase::Observation { original_seq }
            } else {
                Phase::Final { original_seq }
            };
            if current.device.is_some() {
                if projection.is_some() {
                    return Err(Error::Invalid("crossed owner projection"));
                }
                let (fact, change) = self.device_finish(row, phase)?;
                if recovering {
                    let bound = serde_json::to_vec(&change)
                        .map_err(|_| Error::Storage)?
                        .len()
                        + 384;
                    if self.movement.facts.len() >= crate::session_journal::MAX_FACTS
                        || bytes + bound > check::MAX_BODY
                    {
                        let batch = self.movement.take_page();
                        self.write_batch(&batch)?;
                        bytes = 0;
                    }
                    bytes += bound;
                }
                self.stage_move(fact, change)?;
                self.device_public(op, None)?;
                continue;
            }
            let dial =
                current.dial_answer(&self.live.moves, &mut self.movement.settlements, &row)?;
            let projection = projection.ok_or(Error::Invalid("missing movement delivery"))?;
            let mut fact = current.fact(row.updated_at, row.revision, phase)?;
            fact.deliveries.push(Delivery {
                recipient_k: row.owner.key,
                membership_epoch: Some(projection.epoch as i64),
                projection: 1,
            });
            let change = Change::Finish {
                state: row.state,
                code: row.code,
                payload: row.outcome,
                withdrawn_cut: withdrawn_cut.map(|effect| effect.get()),
                projection: Box::new(projection),
            };
            if recovering {
                let bound = serde_json::to_vec(&change)
                    .map_err(|_| Error::Storage)?
                    .len()
                    + 384
                    + usize::from(dial.is_some()) * 512;
                // The dial answer and its cut stay in the same bounded append.
                if self.movement.facts.len() + usize::from(dial.is_some())
                    >= crate::session_journal::MAX_FACTS
                    || bytes + bound > check::MAX_BODY
                {
                    let batch = self.movement.take_page();
                    self.write_batch(&batch)?;
                    bytes = 0;
                }
                bytes += bound;
            }
            if let Some((dial_fact, answer)) = dial {
                self.stage_move(dial_fact, answer)?;
            }
            self.stage_move(fact, change)?;
        }
        self.finish_devices()?;
        if !self.movement.settlements.is_empty() {
            return Err(Error::Conflict("orphan movement settlement"));
        }
        let facts = self.movement.take_page();
        if facts.is_empty() {
            return Ok(());
        }
        if std::mem::replace(&mut self.session_appended, true) {
            return Err(Error::Conflict("mixed movement batch"));
        }
        self.write_batch(&facts)?;
        Ok(())
    }
}

impl Original {
    pub(super) fn fact(&self, now: i64, revision: u64, phase: Phase) -> Result<Fact> {
        let row = &self.row;
        Ok(Fact {
            tenant_k: row.owner.tenant,
            conversation_k: row.journal,
            session_k: Some(session_address(
                row.owner.tenant,
                row.journal.ok_or(Error::Storage)?,
                &row.source.as_ref().ok_or(Error::Storage)?.session_id,
            )),
            subject_kind: if self.device.is_some() {
                crate::session_journal::SUBJECT_DEVICE
            } else {
                SUBJECT_MOVEMENT
            },
            subject_k: row.op.get(),
            revision: Some(revision as i64),
            actor_k: row.owner.key,
            occurred_ms: now,
            phase,
            body: vec![],
            deliveries: vec![],
        })
    }
}
