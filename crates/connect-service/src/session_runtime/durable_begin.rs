//! One accepted operation owns its issued effects until terminal settlement.
//! A lost transaction reply is never permission to send. Only its exact
//! private receipt can restore the handle for a later finish or takeover.
use super::*;
use std::sync::OnceLock;

struct Effect {
    attempt: ExternalAttempt,
    key: Option<durable::EffectKey>,
    acknowledged: bool,
}

#[derive(Clone)]
struct Issued {
    handle: Arc<durable::Accepted>,
    key: durable::EffectKey,
}

struct Pending {
    attempt: ExternalAttempt,
    previous: Option<usize>,
    issued: Issued,
}

type Confirmation = Arc<Mutex<Option<durable::SuccessorPublication>>>;

pub(super) struct Attempt {
    handle: Arc<durable::Accepted>,
    effects: Vec<Effect>,
    pending: Option<Box<Pending>>,
    publication: Option<Confirmation>,
}

impl Attempt {
    pub(super) fn new(handle: Arc<durable::Accepted>) -> Self {
        Self {
            handle,
            effects: Vec::new(),
            pending: None,
            publication: None,
        }
    }

    /// A lost reply must not discard the only job-bound receipt. Never
    /// look up a caller-provided result to recreate this capability.
    pub(super) fn confirmation(&mut self, outcome: &Finish) -> Option<Confirmation> {
        if !matches!(outcome, Finish::Completed { .. })
            || !self
                .effects
                .last()
                .is_some_and(|e| e.key.is_some() && e.attempt.provider == "device-takeover")
        {
            return None;
        }
        Some(
            self.publication
                .get_or_insert_with(Default::default)
                .clone(),
        )
    }

    fn register(
        &mut self,
        issued: Issued,
        attempt: ExternalAttempt,
        previous: Option<usize>,
        acknowledged: bool,
    ) {
        if let Some(index) = previous {
            self.effects[index].key = None;
        }
        self.publication = None;
        self.handle = issued.handle;
        self.effects.push(Effect {
            attempt,
            key: Some(issued.key),
            acknowledged,
        });
    }

    /// Read only after a possible commit. A rolled-back effect key can
    /// already name an unrelated operation, since keys are densely assigned.
    /// Never settle it or change this operation's handle in that case.
    fn resolve(
        &mut self,
        writer: &DurableBinding,
        accepted: &AcceptedRef,
    ) -> Result<(), DurableError> {
        let Some(pending) = self.pending.as_ref() else {
            return Ok(());
        };
        let op = self.handle.op();
        let key = pending.issued.key;
        let (record, effect) = writer
            .runtime
            .block_on(
                writer
                    .durable
                    .read(move |r| Ok((r.operation_by_key(op)?, r.effect(key)?))),
            )
            .map(|done| writer.charge(done))
            .map_err(|_| DurableError::Unknown)?;
        let row = record.ok_or(DurableError::NotOpen)?;
        if row.owner_epoch != writer.durable.owner_epoch()
            || row.op != op
            || row.accepted_at != self.handle.accepted_at()
            || record_of(
                &row,
                &accepted.key,
                &writer.record_id(op),
                writer.durable.ids(),
            )
            .map_err(error)?
            .accepted
                != *accepted
        {
            return Err(DurableError::NotOpen);
        }
        let committed = if let Some(found) = effect.filter(|e| e.op == op) {
            let attempt = &pending.attempt;
            let provider = provider_of(attempt.provider).ok_or(DurableError::Unknown)?;
            let call_id = (provider == durable::Provider::SipReplace)
                .then_some(attempt.idempotency_key.as_str());
            if row.state != durable::OperationState::Committing
                || row.revision != pending.issued.handle.revision()
                || found.owner_epoch != row.owner_epoch
                || found.state != durable::EffectState::Submitting
                || found.provider != provider
                || found.provider_ref.as_deref() != call_id
            {
                return Err(DurableError::Unknown);
            }
            true
        } else {
            let expected = if self.handle.revision() == accepted.accepted_revision {
                durable::OperationState::Accepted
            } else {
                durable::OperationState::Committing
            };
            if row.revision != self.handle.revision() || row.state != expected {
                return Err(DurableError::Unknown);
            }
            false
        };
        let pending = self.pending.take().expect("exclusive attempt");
        if committed {
            self.register(pending.issued, pending.attempt, pending.previous, false);
        } else {
            self.effects.push(Effect {
                attempt: pending.attempt,
                key: None,
                acknowledged: false,
            });
        }
        Ok(())
    }

    pub(super) fn begin(
        &mut self,
        writer: &DurableBinding,
        accepted: &AcceptedRef,
        attempt: &ExternalAttempt,
        provider: durable::Provider,
    ) -> Result<(), DurableError> {
        self.resolve(writer, accepted)?;
        // A private cut cannot cross from SIP into a device takeover.
        // An ambiguous SIP step also closes any earlier dial's send gate.
        let device = attempt.provider == "device-takeover";
        if self
            .effects
            .first()
            .is_some_and(|e| (e.attempt.provider == "device-takeover") != device)
            || (!device && self.effects.iter().any(|e| !e.acknowledged))
        {
            return Err(DurableError::Refused);
        }
        if let Some(old) = self.effects.iter().find(|e| e.attempt.id == attempt.id) {
            return if old.attempt == *attempt && old.key.is_some() && old.acknowledged {
                Ok(())
            } else {
                Err(DurableError::Refused)
            };
        }
        // Only a correlated Unpublished permits another takeover. Dial
        // and telephone cut are distinct, ordered phases.
        let previous = if device {
            self.effects
                .iter_mut()
                .enumerate()
                .find_map(|(index, old)| {
                    if old.attempt.provider != attempt.provider {
                        return None;
                    }
                    let key = old.key?;
                    old.acknowledged = false;
                    Some((index, key))
                })
        } else {
            None
        };
        let handle = self.handle.clone();
        let call_id =
            (provider == durable::Provider::SipReplace).then(|| attempt.idempotency_key.clone());
        let issued = Arc::new(OnceLock::new());
        let receipt = issued.clone();
        #[cfg(test)]
        let rollback = tests::rolled_back_begin::rollback_next();
        let result = writer.write(move |tx| {
            if let Some((_, prior)) = previous {
                tx.settle_effect(prior, durable::Settlement::Failed, None)?;
            }
            let (next, key) = tx.begin_effect_kept(
                &handle,
                durable::EffectIntent {
                    provider,
                    provider_ref: call_id.as_deref(),
                },
            )?;
            receipt
                .set(Issued {
                    handle: Arc::new(next),
                    key,
                })
                .map_err(|_| durable::Error::Invalid("duplicate effect receipt"))?;
            #[cfg(test)]
            if let Some(probe) = rollback {
                probe.set(key).expect("one issued effect");
                return Err(durable::Error::Storage);
            }
            Ok(())
        });
        let Some(issued) = issued.get().cloned() else {
            return Err(result.err().map(error).unwrap_or(DurableError::Unknown));
        };
        let previous = previous.map(|(index, _)| index);
        if result.is_err() {
            self.pending = Some(Box::new(Pending {
                attempt: attempt.clone(),
                previous,
                issued,
            }));
            return Err(DurableError::Unknown);
        }
        self.register(issued, attempt.clone(), previous, true);
        Ok(())
    }

    pub(super) fn for_finish(
        &mut self,
        writer: &DurableBinding,
        accepted: &AcceptedRef,
        outcome: &Finish,
    ) -> Result<(Arc<durable::Accepted>, Vec<durable::EffectKey>), DurableError> {
        self.resolve(writer, accepted)?;
        // Recovering a committed Begin after a lost reply is not proof that
        // the worker had permission to place the call or apply its cut.
        if *outcome == Finish::UnknownAfterCut
            && !matches!(self.effects.as_slice(), [dial, cut]
                if dial.acknowledged && dial.attempt.provider == "sip-invite"
                    && cut.acknowledged && cut.attempt.provider == "telephone-cut")
        {
            return Err(DurableError::Refused);
        }
        Ok((
            self.handle.clone(),
            self.effects
                .iter()
                .filter_map(|effect| effect.key)
                .collect(),
        ))
    }
}
