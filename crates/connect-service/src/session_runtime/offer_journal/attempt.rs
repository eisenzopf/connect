//! The writer marks one device exchange before dispatch. A pending or lost
//! receipt grants no send, even when SQLite did commit its operation.
use super::{durable, finish::Answer, live::Active, Arc, Open};
use connect_protocol::{Error, Result};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    OnceLock, Weak,
};

struct Issued {
    handle: durable::Accepted,
    effect: durable::EffectKey,
}

#[derive(Default)]
pub(super) struct Attempt {
    active: OnceLock<Weak<Active>>,
    started: AtomicBool,
    issued: OnceLock<Issued>,
    acknowledged: AtomicBool,
    pub(super) registered: OnceLock<bool>,
    pub(super) retirement: OnceLock<(u64, u64)>,
    pub(super) retired: AtomicBool,
    pub(super) answer: OnceLock<Answer>,
    // The slot has acknowledged this exact device signal. A replay cannot
    // install a turn, nor can a different worker settle the original.
    pub(super) turn: OnceLock<connect_session_runtime::connection::ControlTurn>,
    pub(super) codec: OnceLock<super::CodecSelection>,
    // A rolled back job's proof cannot be used. Only a retried write for
    // this very same answer may replace it.
    pub(super) control: std::sync::Mutex<Option<durable::ControlPublication>>,
    pub(super) written_revision: std::sync::atomic::AtomicU64,
    #[cfg(test)]
    pub(super) lose_begin: AtomicBool,
    #[cfg(test)]
    pub(super) lose_retirement: AtomicBool,
    #[cfg(feature = "test-support")]
    pub(super) catalog_probe: super::catalog_probe::Slot,
    #[cfg(any(test, feature = "test-support"))]
    pub(super) lose_finish: AtomicBool,
    #[cfg(test)]
    pub(super) rollback_begin: AtomicBool,
}

impl Attempt {
    pub(super) fn register(&self, active: &Arc<Active>) -> Result<()> {
        if self.started.load(Ordering::Acquire) || self.answer.get().is_some() {
            return Err(Error::forbidden());
        }
        self.active
            .set(Arc::downgrade(active))
            .map_err(|_| Error::forbidden())
    }

    /// The device signal this attempt issued, once its receipt committed.
    pub(super) fn issued_effect(&self) -> Option<durable::EffectKey> {
        self.issued.get().map(|issued| issued.effect)
    }

    pub(super) fn acknowledged(&self) -> bool {
        self.acknowledged.load(Ordering::Acquire)
    }

    pub(super) fn has_status_owner(&self) -> bool {
        self.active.get().is_some()
    }

    fn current(&self) -> Option<Arc<Active>> {
        self.active.get().and_then(Weak::upgrade)
    }

    pub(super) fn stopped_before_activation(&self) -> bool {
        self.current()
            .is_some_and(|active| active.stopped_before_activation())
    }

    pub(super) fn activating(&self) -> bool {
        self.acknowledged() && self.current().is_some_and(|active| active.activating())
    }
}

impl Open {
    pub(crate) fn begun(&self) -> Result<(&durable::Accepted, durable::EffectKey)> {
        let attempt = &self.attempt;
        if !attempt.acknowledged()
            || attempt.answer.get().is_some()
            || !attempt
                .current()
                .is_some_and(|active| active.dispatchable())
            || chrono::Utc::now().timestamp_millis() >= self.request.until
        {
            return Err(Error::forbidden());
        }
        let issued = attempt.issued.get().ok_or_else(Error::forbidden)?;
        Ok((&issued.handle, issued.effect))
    }

    pub(super) async fn issue(&self) -> durable::Result<durable::Done<()>> {
        let writer = self.writer.upgrade().ok_or(durable::Error::Closed)?;
        if self.attempt.started.swap(true, Ordering::AcqRel) {
            return Err(durable::Error::Conflict("offer attempt already issued"));
        }
        let open = self.clone();
        let done = writer
            .write(move |tx| {
                if open.attempt.answer.get().is_some()
                    || !open
                        .attempt
                        .current()
                        .is_some_and(|active| active.dispatchable())
                    || chrono::Utc::now().timestamp_millis() >= open.request.until
                {
                    return Err(durable::Error::Forbidden("offer withdrawn before dispatch"));
                }
                let (handle, effect) = tx.begin_effect_kept(
                    &open.handle,
                    durable::EffectIntent {
                        provider: durable::Provider::DeviceSignal,
                        provider_ref: None,
                    },
                )?;
                open.request.guard_issuance(tx, &handle)?;
                open.attempt
                    .issued
                    .set(Issued { handle, effect })
                    .map_err(|_| durable::Error::Conflict("offer receipt already issued"))?;
                #[cfg(test)]
                if open.attempt.rollback_begin.swap(false, Ordering::AcqRel) {
                    return Err(durable::Error::Storage);
                }
                Ok(())
            })
            .await?;
        #[cfg(test)]
        if self.attempt.lose_begin.swap(false, Ordering::AcqRel) {
            return Err(durable::Error::Storage);
        }
        self.attempt.acknowledged.store(true, Ordering::Release);
        Ok(done)
    }

    pub(super) fn issued_control(&self) -> bool {
        self.request.ready.is_none()
            && self.attempt.acknowledged()
            && self.attempt.issued.get().is_some_and(|issued| {
                issued.handle.control_dispatched(issued.effect)
                    && issued.handle.op() == self.op()
                    && issued.handle.link().operation_id() == self.request.operation.as_bytes()
                    && issued.handle.control().is_some_and(|original| {
                        self.request.command().ok() == Some(original.command)
                            && original.owner == self.request.owner
                            && original.source == self.request.source
                            && original.journal == self.request.conversation
                    })
            })
    }

    pub(crate) fn bind_control_turn(
        &self,
        turn: connect_session_runtime::connection::ControlTurn,
    ) -> Result<()> {
        if !self.issued_control()
            || self.attempt.answer.get().is_some()
            || (turn.effect()
                == connect_session_runtime::connection::ControlEffect::PrepareParameters)
                != self.attempt.codec.get().is_some()
        {
            return Err(Error::forbidden());
        }
        self.attempt.turn.set(turn).map_err(|_| Error::forbidden())
    }

    pub(super) fn owns(&self, row: &durable::OperationRecord) -> bool {
        row.op == self.op()
            && row.accepted_at == self.handle.accepted_at()
            && row.accepted_revision == self.handle.revision()
            && self.request.matches_record(row)
    }

    /// Resolve a lost BEGIN acknowledgment in the terminal job. A rolled
    /// back effect key may already belong to an unrelated operation.
    pub(super) fn settlement<'a>(
        &'a self,
        tx: &durable::Tx<'_>,
    ) -> durable::Result<(&'a durable::Accepted, Option<durable::EffectKey>)> {
        let Some(issued) = self.attempt.issued.get() else {
            return Ok((&self.handle, None));
        };
        if !self.attempt.acknowledged() {
            let conflict = durable::Error::Conflict("offer attempt receipt mismatch");
            let read = tx.reads();
            let Some(row) = read.operation_by_key(self.op())? else {
                return Err(conflict);
            };
            if !self.owns(&row)
                || !self
                    .writer
                    .upgrade()
                    .is_some_and(|w| row.owner_epoch == w.owner_epoch())
            {
                return Err(conflict);
            }
            if row.state == durable::OperationState::Accepted
                && row.revision == self.handle.revision()
            {
                return Ok((&self.handle, None));
            }
            let Some(effect) = read.effect(issued.effect)? else {
                return Err(conflict);
            };
            if row.state != durable::OperationState::Committing
                || row.revision != issued.handle.revision()
                || effect.op != row.op
                || effect.owner_epoch != row.owner_epoch
                || effect.state != durable::EffectState::Submitting
                || effect.provider != durable::Provider::DeviceSignal
                || effect.provider_ref.is_some()
            {
                return Err(conflict);
            }
        }
        Ok((&issued.handle, Some(issued.effect)))
    }
}
