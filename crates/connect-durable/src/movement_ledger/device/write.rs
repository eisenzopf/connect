use super::*;

impl Tx<'_> {
    pub fn accept_device_with_source(
        &mut self,
        intent: AcceptIntent<'_>,
        source: &OperationSource,
        scope: Scope<'_>,
    ) -> Result<Accept> {
        self.accept_device(intent, source, scope, false)
    }

    /// The caller holds the live connection's exclusive control slot and
    /// verified its revision. Stale requests use ordinary admission.
    pub fn accept_current_connection_end(
        &mut self,
        intent: AcceptIntent<'_>,
        source: &OperationSource,
        scope: Scope<'_>,
    ) -> Result<Accept> {
        if intent.command != Command::ConnectionEnd || intent.terminal_reserve.is_some() {
            return self.poison(BAD);
        }
        self.accept_device(intent, source, scope, true)
    }

    fn accept_device(
        &mut self,
        intent: AcceptIntent<'_>,
        source: &OperationSource,
        scope: Scope<'_>,
        closing: bool,
    ) -> Result<Accept> {
        let actor = intent.owner;
        let expires = intent.expires_at.ok_or(BAD)?;
        let cid = intent.journal.filter(|v| *v > 0).ok_or(BAD)?;
        if intent.session.is_some()
            || actor.tenant <= 0
            || !self.transition.is_some_and(|j| j.device)
        {
            return Err(BAD);
        }
        check::assigned(actor.key, self.keys.principal, "owner")?;
        check::key_bytes(intent.operation_id, "mutation ID")?;
        check::time(expires, "device expiry")?;
        if !matches!(
            intent.command,
            Command::ConnectionOffer
                | Command::ConnectionUpdate
                | Command::ConnectionEnd
                | Command::StreamSubscribe
                | Command::StreamUnsubscribe
                | Command::StreamReconcile
                | Command::CapabilityAdvertise
        ) {
            return Err(BAD);
        }
        let mutation_id = std::str::from_utf8(intent.operation_id).map_err(|_| BAD)?;
        check::id(mutation_id, "mutation ID")?;
        let subject = source.device_subject(intent.command).ok_or(BAD)?;
        let seed = Seed {
            command: intent.command,
            request: *scope.request_digest,
            conversation: source.conversation_id.clone(),
            session: source.session_id.clone(),
            connection: source.connection_id.clone().ok_or(BAD)?,
            revision: source.expected_revision,
            participant: subject.actor_participant_id.clone(),
            epoch: subject.actor_epoch,
            issuer: subject.initiator_identity.clone(),
            subscription: source.subscription().map(|k| k.get()),
            subjects: scope.subjects.to_vec(),
            delivery: scope
                .recipients
                .map(|recipients| {
                    if recipients.len() != scope.subjects.len() {
                        return Err(BAD);
                    }
                    recipients
                        .iter()
                        .zip(scope.subjects)
                        .map(|(r, id)| {
                            if &r.identity != id || r.principal.tenant != actor.tenant {
                                return Err(BAD);
                            }
                            check::assigned(
                                r.principal.key,
                                self.keys.principal,
                                "device recipient",
                            )?;
                            Ok(Address {
                                principal: r.principal.key,
                                participant: r.participant.clone(),
                                epoch: r.epoch,
                            })
                        })
                        .collect::<Result<Vec<_>>>()
                })
                .transpose()?,
            target: scope
                .target
                .map(|(ep, device)| (ep.to_owned(), device.to_owned())),
            reserve: intent.terminal_reserve,
        };
        seed.validate(actor, intent.digest)?;
        if &seed.source()? != source {
            return Err(BAD);
        }
        let name = Name::new(actor.tenant, actor.key, intent.operation_id);
        self.live
            .originals
            .check_operation(name, intent.command, intent.digest)?;
        let now = now_ms();
        let (op, revision, phase, first) = if self.live.originals.holds_operation(name) {
            let row = self
                .live
                .moves
                .lookup(name)
                .ok_or(Error::Conflict("different operation owner"))?;
            let original = self.live.moves.by_key.get(&row.op).ok_or(BAD)?;
            if original.device.as_ref().is_none_or(|d| *d.seed != seed)
                || row.digest != *intent.digest
                || row.journal != intent.journal
            {
                return Err(Error::Conflict("different device command"));
            }
            if row.status()? != Status::Interrupted {
                return Ok(Accept::Replay(row.clone()));
            }
            (
                row.op,
                row.revision.checked_add(1).ok_or(BAD)?,
                Phase::Observation {
                    original_seq: original.seq,
                },
                None,
            )
        } else {
            let op = OpKey(self.keys.op.checked_add(1).ok_or(Error::Storage)?);
            self.claim_original(name, crate::originals::Owner::Operation)?;
            self.keys.op = op.get();
            self.keys.operation_tail_removed = true;
            self.tenant_add(actor.tenant, 1, 0);
            (
                op,
                1,
                Phase::Admission {
                    mutation_id: mutation_id.to_string(),
                    digest: *intent.digest,
                },
                Some(Box::new(seed)),
            )
        };
        if intent.command == Command::StreamReconcile {
            if let Err(error) = self.require_selection(intent, Some(source), op.get()) {
                return self.poison(error);
            }
        }
        if closing {
            self.reserve_connection_end(op, revision)?;
        } else {
            self.reserve_terminal(intent, op.get(), revision, Some(source))?;
        }
        let fact = Fact {
            tenant_k: actor.tenant,
            actor_k: actor.key,
            conversation_k: Some(cid),
            session_k: Some(session_address(actor.tenant, cid, &source.session_id)),
            subject_kind: SUBJECT_DEVICE,
            subject_k: op.get(),
            revision: Some(revision as i64),
            occurred_ms: now,
            phase,
            body: vec![],
            deliveries: vec![],
        };
        if self
            .movement
            .device
            .admissions
            .insert(op, (fact, first, self.epoch as u64, expires))
            .is_some()
        {
            return self.poison(BAD);
        }
        Ok(Accept::New(Accepted {
            issuance: self.issue(),
            device: crate::offer_dispatch::Original::capture(intent, Some(source)),
            device_signal: None,
            op: op.get(),
            revision,
            epoch: self.epoch,
            writer: self.keys.writer,
            operation_id: intent.operation_id.to_vec(),
            committing: false,
            accepted_at: now,
        }))
    }

    pub fn record_device_registration(
        &mut self,
        row: &OperationRecord,
        generation: u64,
    ) -> Result<()> {
        if generation != 1
            || row.command != Command::ConnectionOffer
            || self
                .movement
                .completed
                .get(&row.op)
                .is_none_or(|finish| &finish.row != row)
            || self
                .live
                .moves
                .by_key
                .get(&row.op)
                .and_then(|o| o.device.as_ref())
                .is_none_or(|s| s.seed.delivery.is_none())
            || self
                .movement
                .device
                .registrations
                .insert(row.op, generation)
                .is_some()
        {
            return self.poison(BAD);
        }
        Ok(())
    }
    pub fn retire_device(
        &mut self,
        row: &OperationRecord,
        generation: u64,
        revision: u64,
        entries: usize,
    ) -> Result<Retirement> {
        self.retire_device_with(row, generation, revision, entries, &[])
    }

    /// The same single release, with the final description of each stream the
    /// connection had. They share its fact, so they add no statement.
    pub fn retire_device_with(
        &mut self,
        row: &OperationRecord,
        generation: u64,
        revision: u64,
        entries: usize,
        ended: &[EndedStream],
    ) -> Result<Retirement> {
        let original = self.live.moves.by_key.get(&row.op).ok_or(BAD)?;
        let state = original.device.as_ref().ok_or(BAD)?;
        if &original.row != row
            || row.command != Command::ConnectionOffer
            || revision != 2
            || state.generation.and_then(|g| g.checked_add(1)) != Some(generation)
            || state
                .seed
                .delivery
                .as_ref()
                .is_none_or(|d| d.len() != entries)
            || !matches!(
                row.state,
                OperationState::Succeeded | OperationState::Unknown
            )
            || self.movement.device.retiring.is_some()
            || (!ended.is_empty() && row.state != OperationState::Succeeded)
        {
            return Err(BAD);
        }
        streams::validate(ended)?;
        if state.public == Some((generation, revision)) {
            return Ok(Retirement::Replay);
        }
        self.retiring_offer(row, entries)?;
        self.movement.device.retiring = Some((row.op, generation, revision, ended.to_vec()));
        Ok(Retirement::Append)
    }
    pub(crate) fn project_end_acceptance(&mut self, op: OpKey, event: Projection) -> Result<()> {
        if event.kind != "operation_accepted"
            || !self.movement.device.admissions.contains_key(&op)
            || !self.project_device(event)?
            || !self.movement.device.owner.contains_key(&op)
        {
            return Err(BAD);
        }
        Ok(())
    }

    pub(crate) fn project_device(&mut self, event: Projection) -> Result<bool> {
        let d = &mut self.movement.device;
        if matches!(
            event.kind.as_str(),
            "connection_ready" | "connection_retired"
        ) {
            let mut ops = d
                .registrations
                .keys()
                .copied()
                .chain(d.retiring.as_ref().map(|v| v.0));
            let Some(op) = ops.next() else {
                return Ok(false);
            };
            if ops.next().is_some() {
                return Err(BAD);
            }
            d.events.entry(op).or_default().push(event);
            return Ok(true);
        }
        if !matches!(
            event.kind.as_str(),
            "operation_accepted" | "operation_updated"
        ) {
            return Ok(false);
        }
        let data: serde_json::Value = serde_json::from_str(&event.data_json).map_err(|_| BAD)?;
        let op: OpKey = self
            .live
            .moves
            .ids
            .as_ref()
            .ok_or(BAD)?
            .decode(data["record_id"].as_str().ok_or(BAD)?)?;
        if !d.admissions.contains_key(&op)
            && !(self.movement.completed.contains_key(&op)
                && self
                    .live
                    .moves
                    .by_key
                    .get(&op)
                    .is_some_and(|o| o.device.is_some()))
        {
            return Ok(false);
        }
        if d.owner.insert(op, event).is_some() {
            return Err(BAD);
        }
        Ok(true)
    }

    pub(in crate::movement_ledger) fn flush_admissions(&mut self) -> Result<()> {
        for (op, (mut fact, seed, epoch, expires)) in
            std::mem::take(&mut self.movement.device.admissions)
        {
            let event = self.movement.device.owner.remove(&op).ok_or(BAD)?;
            let owner = fact.actor_k;
            fact.deliveries.push(Delivery {
                recipient_k: owner,
                membership_epoch: Some(event.epoch as i64),
                projection: 1,
            });
            self.stage_move(
                fact,
                Change::Device(Event::Accept {
                    seed,
                    epoch,
                    expires,
                    owner,
                    event: Box::new(event),
                }),
            )?;
        }
        Ok(())
    }
    pub(in crate::movement_ledger) fn device_finish(
        &mut self,
        row: OperationRecord,
        mut phase: Phase,
    ) -> Result<(Fact, Change)> {
        let op = row.op;
        let owner = row.owner.key;
        let event = self.movement.device.owner.remove(&op).ok_or(BAD)?;
        let generation = self.movement.device.registrations.remove(&op);
        if generation.is_none()
            && row.command == Command::ConnectionOffer
            && matches!(
                row.state,
                OperationState::Succeeded | OperationState::Unknown
            )
        {
            self.no_lifetime(op);
        }
        let current = self.live.moves.by_key.get(&op).ok_or(BAD)?;
        if row.status()? == Status::Interrupted {
            phase = Phase::Observation {
                original_seq: current.seq,
            };
        } else if generation.is_some() {
            if let Phase::Settlement { terminal, .. } = &mut phase {
                *terminal = false
            }
        }
        let mut fact = current.fact(row.updated_at, row.revision, phase)?;
        fact.deliveries.push(Delivery {
            recipient_k: owner,
            membership_epoch: Some(event.epoch as i64),
            projection: 1,
        });
        Ok((
            fact,
            Change::Device(Event::Result {
                generation,
                state: row.state,
                code: row.code,
                payload: row.outcome,
                owner,
                event: Box::new(event),
            }),
        ))
    }
    pub(in crate::movement_ledger) fn device_public(
        &mut self,
        op: OpKey,
        retiring: Option<(u64, u64, Vec<EndedStream>)>,
    ) -> Result<()> {
        let current = self.live.moves.by_key.get(&op).ok_or(BAD)?;
        let Some(state) = &current.device else {
            return Ok(());
        };
        if retiring.is_none() && !state.requires_publication(&current.row) {
            return Ok(());
        }
        let group = self.movement.device.events.remove(&op).ok_or(BAD)?;
        let addresses = state.seed.delivery.as_ref().ok_or(BAD)?;
        if addresses.len() != group.len() {
            return Err(BAD);
        }
        let (generation, revision, streams) = retiring.unwrap_or_else(|| {
            if current.row.state == OperationState::Succeeded {
                (1, 1, Vec::new())
            } else {
                (2, 1, Vec::new())
            }
        });
        let phase = if generation == 1 || current.row.state == OperationState::Unknown {
            Phase::Observation {
                original_seq: current.seq,
            }
        } else {
            Phase::Final {
                original_seq: current.seq,
            }
        };
        let mut fact = current.fact(now_ms(), current.row.revision, phase)?;
        let events = addresses
            .iter()
            .zip(group)
            .map(|(a, p)| (a.principal, p))
            .collect();
        fact.deliveries = addresses
            .iter()
            .map(|a| Delivery {
                recipient_k: a.principal,
                membership_epoch: Some(a.epoch as i64),
                projection: 2,
            })
            .collect();
        fact.deliveries.sort_unstable_by_key(|d| d.recipient_k);
        self.stage_move(
            fact,
            Change::Device(Event::Public {
                generation,
                revision,
                events,
                streams,
            }),
        )
    }
    pub(in crate::movement_ledger) fn finish_devices(&mut self) -> Result<()> {
        if let Some((op, g, r, ended)) = self.movement.device.retiring.take() {
            self.device_public(op, Some((g, r, ended)))?
        }
        let d = &self.movement.device;
        if !d.events.is_empty() || !d.owner.is_empty() || !d.registrations.is_empty() {
            return Err(BAD);
        }
        Ok(())
    }
}

impl Staging {
    pub(in crate::movement_ledger) fn pending(&self) -> bool {
        !self.admissions.is_empty() || self.retiring.is_some()
    }
}
