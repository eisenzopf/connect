use super::*;

impl Ledger {
    /// The same checks must pass before a live write and during cold replay.
    pub(in crate::movement_ledger) fn apply_device(
        &mut self,
        seq: i64,
        f: &Fact,
        change: Change,
        installation: &[u8; 16],
    ) -> Result<Prior> {
        let op = OpKey(f.subject_k);
        let ids = self.ids.as_ref().ok_or(BAD)?;
        let mut prior = Prior {
            publication: None,
            op,
            before: self.by_key.get(&op).cloned(),
            effect: None,
        };
        let mut update = None;
        let mut expected = Vec::new();
        if op.get() <= 0
            || f.subject_kind != SUBJECT_DEVICE
            || f.actor_k <= 0
            || f.tenant_k <= 0
            || f.conversation_k.is_none_or(|id| id <= 0)
        {
            return Err(BAD);
        }
        let mut next = match change {
            Change::Device(Event::Accept {
                seed: Some(seed),
                epoch,
                expires,
                owner,
                event,
            }) => {
                let Phase::Admission {
                    mutation_id,
                    digest,
                } = &f.phase
                else {
                    return Err(BAD);
                };
                if prior.before.is_some()
                    || owner != f.actor_k
                    || epoch == 0
                    || epoch > i64::MAX as u64
                {
                    return Err(BAD);
                }
                check::id(mutation_id, "device mutation")?;
                check::key_bytes(mutation_id.as_bytes(), "device mutation")?;
                check::time(expires, "device expiry")?;
                let principal = PrincipalKey {
                    tenant: f.tenant_k,
                    key: owner,
                };
                seed.validate(principal, digest)?;
                let row = OperationRecord {
                    op,
                    owner: principal,
                    operation_id: mutation_id.as_bytes().to_vec(),
                    command: seed.command,
                    digest: *digest,
                    state: OperationState::Accepted,
                    code: None,
                    revision: 1,
                    owner_epoch: epoch,
                    terminal_reserve: seed.reserve,
                    expires_at: Some(expires),
                    accepted_at: f.occurred_ms,
                    accepted_revision: 1,
                    updated_at: f.occurred_ms,
                    session: None,
                    source: Some(Arc::new(seed.source()?)),
                    finished_at: None,
                    journal: f.conversation_k,
                    outcome: None,
                    attempts: Vec::new(),
                };
                if self.names.contains_key(&name(&row)) {
                    return Err(BAD);
                }
                expected.push(seed.owner(ids, &row, &event)?);
                prior.publication =
                    Some(Publication::Acceptance(Admission::new(&row, seq, *event)?));
                Original {
                    receipt: None,
                    row,
                    seq,
                    last: seq,
                    active: None,
                    setup: None,
                    device: Some(State {
                        seed: seed.into(),
                        generation: None,
                        public: None,
                    }),
                }
            }
            change => {
                let mut original = prior.before.as_deref().cloned().ok_or(BAD)?;
                let state = original.device.as_mut().ok_or(BAD)?;
                let row = &mut original.row;
                let original_seq = original.seq;
                if seq <= original.last {
                    return Err(BAD);
                }
                match change {
                    Change::Device(Event::Accept {
                        seed: None,
                        epoch,
                        expires,
                        owner,
                        event,
                    }) => {
                        if row.status()? != Status::Interrupted
                            || original.active.is_some()
                            || state.generation.is_some()
                            || owner != row.owner.key
                            || epoch == 0
                            || epoch > i64::MAX as u64
                            || f.phase != (Phase::Observation { original_seq })
                        {
                            return Err(BAD);
                        }
                        check::time(expires, "device expiry")?;
                        row.state = OperationState::Accepted;
                        row.code = None;
                        row.owner_epoch = epoch;
                        row.expires_at = Some(expires);
                        row.revision += 1;
                        row.accepted_revision = row.revision;
                        row.accepted_at = f.occurred_ms;
                        row.updated_at = f.occurred_ms;
                        row.finished_at = None;
                        expected.push(state.seed.owner(ids, row, &event)?);
                        prior.publication = Some(Publication::Acceptance(Admission::new(
                            row,
                            original_seq,
                            *event,
                        )?));
                    }
                    Change::Issue { effect } => {
                        let key = EffectKey(effect);
                        if row.state != OperationState::Accepted
                            || original.active.is_some()
                            || effect <= 0
                            || self.attempts.contains_key(&key)
                            || f.phase != (Phase::Attempt { original_seq })
                        {
                            return Err(BAD);
                        }
                        original.active = Some(key);
                        row.state = OperationState::Committing;
                        row.revision += 1;
                        row.updated_at = f.occurred_ms;
                        update = Some((
                            seq,
                            EffectRecord {
                                effect: key,
                                op,
                                provider: Provider::DeviceSignal,
                                state: EffectState::Submitting,
                                owner_epoch: row.owner_epoch,
                                idempotency_key: crate::idempotency_key(installation, key),
                                provider_ref: None,
                                created_at: f.occurred_ms,
                                settled_at: None,
                            },
                        ));
                    }
                    Change::Device(Event::Result {
                        state: outcome,
                        code,
                        payload,
                        generation,
                        owner,
                        event,
                    }) => {
                        check::payload(payload.as_deref(), check::MAX_OUTCOME, "device outcome")?;
                        let status = Status::from_stored(outcome, code)?;
                        if owner != row.owner.key
                            || !row.state.is_open()
                            || outcome.is_open()
                            || (generation.is_some()
                                && (generation != Some(1) || state.seed.delivery.is_none()))
                            || (status == Status::Succeeded) != payload.is_some()
                            || (state.seed.delivery.is_some()
                                && status == Status::Succeeded
                                && generation.is_none())
                            || (code.is_some_and(FailureCode::selection_refusal)
                                && !matches!(
                                    row.command,
                                    Command::StreamSubscribe | Command::StreamUnsubscribe
                                ))
                        {
                            return Err(BAD);
                        }
                        if let Some(key) = original.active {
                            if row.state != OperationState::Committing
                                || status == Status::Interrupted
                            {
                                return Err(BAD);
                            }
                            let (attempt_seq, mut effect) =
                                self.attempts.get(&key).cloned().ok_or(BAD)?;
                            if effect.op != op || effect.state != EffectState::Submitting {
                                return Err(BAD);
                            }
                            if status == Status::Unknown {
                                if f.phase
                                    != (Phase::Unknown {
                                        original_seq,
                                        attempt_seq,
                                    })
                                {
                                    return Err(BAD);
                                }
                                effect.state = EffectState::Unknown;
                            } else {
                                if f.phase
                                    != (Phase::Settlement {
                                        original_seq,
                                        attempt_seq,
                                        terminal: generation.is_none(),
                                    })
                                {
                                    return Err(BAD);
                                }
                                effect.state = if status == Status::Succeeded {
                                    EffectState::Confirmed
                                } else {
                                    EffectState::Failed
                                };
                                effect.settled_at = Some(f.occurred_ms);
                                original.active = None;
                            }
                            update = Some((attempt_seq, effect));
                        } else {
                            let phase = if status == Status::Interrupted {
                                Phase::Observation { original_seq }
                            } else {
                                Phase::Final { original_seq }
                            };
                            if f.phase != phase
                                || generation.is_some()
                                || row.state != OperationState::Accepted
                                || !matches!(
                                    outcome,
                                    OperationState::Failed | OperationState::Cancelled
                                )
                            {
                                return Err(BAD);
                            }
                        }
                        state.generation = generation;
                        row.state = outcome;
                        row.code = code;
                        row.outcome = payload;
                        row.revision += 1;
                        row.updated_at = f.occurred_ms;
                        row.finished_at = Some(f.occurred_ms);
                        expected.push(state.seed.owner(ids, row, &event)?);
                    }
                    Change::Device(Event::Public {
                        generation,
                        revision,
                        events,
                        streams,
                    }) => {
                        let registered = state.generation.ok_or(BAD)?;
                        if revision == 2 && registered.checked_add(1) != Some(generation) {
                            return Err(BAD);
                        }
                        let status = row.status()?;
                        let terminal = match (status, state.public, generation, revision) {
                            (Status::Succeeded, None, 1, 1) if seq == original.last + 1 => false,
                            (
                                Status::Failed(_) | Status::Expired | Status::Cancelled,
                                None,
                                2,
                                1,
                            ) if seq == original.last + 1 => true,
                            (Status::Succeeded, Some((1, 1)), 2.., 2) => true,
                            (Status::Unknown, None, 2.., 2) => false,
                            _ => return Err(BAD),
                        };
                        let phase = if terminal {
                            Phase::Final { original_seq }
                        } else {
                            Phase::Observation { original_seq }
                        };
                        if f.phase != phase
                            || (!streams.is_empty() && (revision != 2 || !terminal))
                        {
                            return Err(BAD);
                        }
                        streams::validate(&streams)?;
                        expected = state
                            .seed
                            .lifetime(ids, row, generation, revision, &events)?;
                        prior.publication =
                            Some(Publication::Lifetime(lifetimes::Observation::new(
                                row,
                                seq,
                                &state.seed,
                                generation,
                                revision,
                                streams,
                            )?));
                        state.public = Some((generation, revision));
                    }
                    _ => return Err(BAD),
                }
                original
            }
        };
        let row = &next.row;
        let seed = &next.device.as_ref().ok_or(BAD)?.seed;
        if expected != f.deliveries
            || row.owner.tenant != f.tenant_k
            || row.owner.key != f.actor_k
            || row.journal != f.conversation_k
            || f.revision != Some(row.revision as i64)
            || f.session_k
                != Some(session_address(
                    row.owner.tenant,
                    row.journal.ok_or(BAD)?,
                    &seed.session,
                ))
        {
            return Err(BAD);
        }
        if prior.before.is_none() && row.command == Command::ConnectionOffer {
            self.devices.reserve(&seed.connection)?;
        }
        if prior.before.is_none() {
            self.names.insert(name(row), op);
        }
        if let Some((attempt, e)) = update {
            next.row.observe_attempt(&e);
            prior.effect = Some((e.effect, self.attempts.insert(e.effect, (attempt, e))))
        }
        next.last = seq;
        self.by_key.insert(op, std::sync::Arc::new(next));
        Ok(prior)
    }
}

impl State {
    pub(in crate::movement_ledger) fn live_registration(&self) -> bool {
        self.generation.is_some() && self.public.is_none_or(|(generation, _)| generation == 1)
    }
    pub(in crate::movement_ledger) fn can_expire(&self) -> bool {
        self.generation.is_none() || self.public.is_some_and(|(generation, _)| generation > 1)
    }
    pub(in crate::movement_ledger) fn requires_publication(&self, row: &OperationRecord) -> bool {
        self.generation.is_some() && self.public.is_none() && row.state != OperationState::Unknown
    }
}
