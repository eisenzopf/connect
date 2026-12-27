//! Standalone receipts have no Session grant, route or projection.
//! Answers and attempts share one original key. Explicit retirement
//! hides the answer while retaining its signed chain.
use super::*;
use crate::session_journal::{expiry_key, receipt_id, SUBJECT_RECEIPT};

mod write;
const BAD: Error = Error::Invalid("inconsistent standalone receipt");

#[derive(Clone, Copy, Default)]
pub(super) struct Effects {
    pub(super) pending: u64,
    unknown: u64,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) enum Event {
    Admit {
        command: Command,
        epoch: u64,
        session: Option<i64>,
        reserve: Option<u16>,
        expires: Option<i64>,
    },
    Retry {
        epoch: u64,
        reserve: Option<u16>,
        expires: Option<i64>,
    },
    Issue {
        effect: i64,
        provider: Provider,
        reference: Option<String>,
    },
    Settle {
        effect: i64,
        state: EffectState,
        reference: Option<String>,
    },
    Answer {
        state: OperationState,
        code: Option<FailureCode>,
        payload: Option<Vec<u8>>,
    },
}

pub(crate) fn standalone(command: Command) -> bool {
    // Invitation lookup and its expiry pin still use the scoped writer.
    // End and stream reconciliation require a signed scope.
    !matches!(
        command,
        Command::SessionInvite
            | Command::SessionAccept
            | Command::SessionReject
            | Command::SessionCancel
            | Command::SessionEnd
            | Command::StreamReconcile
    )
}

fn admission(
    command: Command,
    epoch: u64,
    reserve: Option<u16>,
    expires: Option<i64>,
) -> Result<()> {
    if !standalone(command) || epoch == 0 || epoch > i64::MAX as u64 {
        return Err(BAD);
    }
    if let Some(at) = expires {
        check::time(at, "expires_at")?;
    }
    crate::operations::check_reserve(command, reserve)
}

fn resolved(row: &OperationRecord) -> bool {
    !row.state.is_open()
        && row.state != OperationState::Unknown
        && row.code != Some(FailureCode::Interrupted)
}

impl Ledger {
    pub(crate) fn receipt_sequence(&self, tenant: i64, op: OpKey) -> Option<i64> {
        let o = self.by_key.get(&op)?;
        (o.receipt.is_some()
            && o.row.owner.tenant == tenant
            && !self.retention.expired.contains(&op))
        .then_some(o.seq)
    }
    pub(crate) fn receipt(&self, op: OpKey) -> bool {
        self.by_key.get(&op).is_some_and(|o| o.receipt.is_some())
    }

    /// An operation answer may precede reconciliation of an external
    /// effect. Close only after the command and every attempt are
    /// definitive. An interrupted command can still be readmitted.
    fn receipt_step(&self, op: OpKey, event: &Event) -> Result<(u64, Phase)> {
        let current = self.by_key.get(&op).ok_or(BAD)?;
        let effects = current.receipt.ok_or(BAD)?;
        let pending = effects.pending;
        let row = &current.row;
        let original_seq = current.seq;
        let mut revision = row.revision;
        let phase = match event {
            Event::Admit { .. } => return Err(BAD),
            Event::Retry { .. } => {
                revision += 1;
                Phase::Observation { original_seq }
            }
            Event::Issue { .. } => {
                if effects.unknown != 0 {
                    return Err(Error::Conflict("external outcome still unknown"));
                }
                revision += u64::from(row.state == OperationState::Accepted);
                Phase::Attempt { original_seq }
            }
            Event::Settle { effect, state, .. } => {
                let (attempt_seq, prior) = self.attempts.get(&EffectKey(*effect)).ok_or(BAD)?;
                if prior.op != op || pending == 0 {
                    return Err(BAD);
                }
                let attempt_seq = *attempt_seq;
                if *state == EffectState::Unknown {
                    Phase::Unknown {
                        original_seq,
                        attempt_seq,
                    }
                } else {
                    Phase::Settlement {
                        original_seq,
                        attempt_seq,
                        terminal: pending == 1 && resolved(row),
                    }
                }
            }
            Event::Answer { state, code, .. } => {
                revision += 1;
                if pending > 0
                    || *state == OperationState::Unknown
                    || *code == Some(FailureCode::Interrupted)
                {
                    Phase::Observation { original_seq }
                } else {
                    Phase::Final { original_seq }
                }
            }
        };
        check::to_i64(revision, "revision")?;
        Ok((revision, phase))
    }

    pub(super) fn apply_receipt(
        &mut self,
        seq: i64,
        f: &Fact,
        change: Change,
        installation: &[u8; 16],
    ) -> Result<Prior> {
        let Change::Receipt(event) = change else {
            return Err(BAD);
        };
        let op = OpKey(f.subject_k);
        let owner = PrincipalKey {
            tenant: f.tenant_k,
            key: f.actor_k,
        };
        if seq <= 0
            || op.get() <= 0
            || owner.tenant <= 0
            || owner.key <= 0
            || f.conversation_k.is_some()
            || f.session_k.is_some()
            || !f.deliveries.is_empty()
            || self.retention.expired.contains(&op)
        {
            return Err(BAD);
        }
        let mut prior = Prior {
            publication: None,
            op,
            before: self.by_key.get(&op).cloned(),
            effect: None,
        };
        let mut update = None;
        let mut next = match event {
            Event::Admit {
                command,
                epoch,
                session,
                reserve,
                expires,
            } => {
                let Phase::Admission {
                    mutation_id,
                    digest,
                } = &f.phase
                else {
                    return Err(BAD);
                };
                admission(command, epoch, reserve, expires)?;
                if prior.before.is_some()
                    || f.revision != Some(1)
                    || session.is_some_and(|k| k <= 0)
                {
                    return Err(BAD);
                }
                let row = OperationRecord {
                    op,
                    owner,
                    operation_id: receipt_id(mutation_id)?,
                    command,
                    digest: *digest,
                    session: session.map(crate::SessionKey::new),
                    state: OperationState::Accepted,
                    code: None,
                    revision: 1,
                    owner_epoch: epoch,
                    terminal_reserve: reserve,
                    expires_at: expires,
                    accepted_at: f.occurred_ms,
                    accepted_revision: 1,
                    updated_at: f.occurred_ms,
                    source: None,
                    finished_at: None,
                    journal: None,
                    outcome: None,
                    attempts: Vec::new(),
                };
                if self.names.contains_key(&name(&row)) {
                    return Err(BAD);
                }
                Original {
                    receipt: Some(Effects::default()),
                    device: None,
                    row,
                    seq,
                    active: None,
                    setup: None,
                    last: seq,
                }
            }
            event => {
                let mut next = prior.before.as_deref().cloned().ok_or(BAD)?;
                let (revision, phase) = self.receipt_step(op, &event)?;
                let effects = next.receipt.as_mut().ok_or(BAD)?;
                let pending = &mut effects.pending;
                let row = &mut next.row;
                if row.owner != owner
                    || next.last >= seq
                    || phase != f.phase
                    || f.revision != Some(revision as i64)
                {
                    return Err(BAD);
                }
                let now = f.occurred_ms;
                match event {
                    Event::Admit { .. } => return Err(BAD),
                    Event::Retry {
                        epoch,
                        reserve,
                        expires,
                    } => {
                        if *pending != 0 || row.status()? != Status::Interrupted {
                            return Err(BAD);
                        }
                        admission(row.command, epoch, reserve, expires)?;
                        row.state = OperationState::Accepted;
                        row.code = None;
                        row.owner_epoch = epoch;
                        row.terminal_reserve = reserve;
                        row.expires_at = expires;
                        row.accepted_at = now;
                        row.accepted_revision = revision;
                        row.updated_at = now;
                        row.finished_at = None;
                    }
                    Event::Issue {
                        effect,
                        provider,
                        reference,
                    } => {
                        check::optional_id(reference.as_deref(), "provider_ref")?;
                        let key = EffectKey(effect);
                        if effect <= 0 || self.attempts.contains_key(&key) || !row.state.is_open() {
                            return Err(BAD);
                        }
                        if row.state == OperationState::Accepted {
                            row.state = OperationState::Committing;
                            row.updated_at = now.max(row.accepted_at);
                        }
                        *pending = pending.checked_add(1).ok_or(BAD)?;
                        update = Some((
                            seq,
                            EffectRecord {
                                effect: key,
                                op,
                                provider,
                                idempotency_key: crate::idempotency_key(installation, key),
                                state: EffectState::Submitting,
                                owner_epoch: row.owner_epoch,
                                provider_ref: reference,
                                created_at: now,
                                settled_at: None,
                            },
                        ));
                    }
                    Event::Settle {
                        effect,
                        state,
                        reference,
                    } => {
                        check::optional_id(reference.as_deref(), "provider_ref")?;
                        let (attempt, mut actual) =
                            self.attempts.get(&EffectKey(effect)).cloned().ok_or(BAD)?;
                        if !matches!(actual.state, EffectState::Submitting | EffectState::Unknown) {
                            return Err(BAD);
                        }
                        match state {
                            EffectState::Unknown
                                if actual.state == EffectState::Submitting
                                    && reference.is_none() =>
                            {
                                effects.unknown = effects.unknown.checked_add(1).ok_or(BAD)?;
                            }
                            EffectState::Confirmed | EffectState::Failed => {
                                if let Some(id) = reference {
                                    if actual.provider_ref.as_ref().is_some_and(|old| old != &id) {
                                        return Err(BAD);
                                    }
                                    actual.provider_ref = Some(id);
                                }
                                *pending = pending.checked_sub(1).ok_or(BAD)?;
                                if actual.state == EffectState::Unknown {
                                    effects.unknown = effects.unknown.checked_sub(1).ok_or(BAD)?;
                                }
                                actual.settled_at = Some(now);
                            }
                            _ => return Err(BAD),
                        }
                        actual.state = state;
                        update = Some((attempt, actual));
                    }
                    Event::Answer {
                        state,
                        code,
                        payload,
                    } => {
                        check::payload(payload.as_deref(), check::MAX_OUTCOME, "outcome")?;
                        let status = Status::from_stored(state, code)?;
                        if (!row.state.is_open() && row.state != OperationState::Unknown)
                            || state.is_open()
                            || code.is_some_and(FailureCode::selection_refusal)
                            || (status == Status::Interrupted
                                && (row.state != OperationState::Accepted || payload.is_some()))
                            || (state == OperationState::Unknown
                                && (row.state != OperationState::Committing || payload.is_some()))
                        {
                            return Err(BAD);
                        }
                        row.state = state;
                        row.code = code;
                        row.outcome = payload;
                        row.updated_at = now.max(row.accepted_at);
                        row.finished_at = Some(now);
                    }
                }
                row.revision = revision;
                next.last = seq;
                next
            }
        };
        if let Some((attempt, effect)) = update {
            next.row.observe_attempt(&effect);
            prior.effect = Some((
                effect.effect,
                self.attempts.insert(effect.effect, (attempt, effect)),
            ));
        }
        if prior.before.is_none() {
            self.names.insert(name(&next.row), op);
        }
        self.by_key.insert(op, std::sync::Arc::new(next));
        Ok(prior)
    }
}
