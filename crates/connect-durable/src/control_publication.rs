//! A Session control may update live state only after the very device
//! attempt issued at dispatch and its exact result commit together.
use crate::{Accepted, Command, Durable, EffectKey, Error, OpKey, OperationRecord, Result, Tx};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};

/// Immutable accepted facts, shared with the begun effect handle. There is
/// no lookup at dispatch, no per-connection index, and no replay constructor.
#[derive(Debug)]
pub struct ControlAcceptance {
    pub owner: crate::PrincipalKey,
    pub command: Command,
    pub digest: [u8; 32],
    pub journal: i64,
    pub expires_at: i64,
    pub source: crate::OperationSource,
    claimed: AtomicBool,
}

impl ControlAcceptance {
    pub(crate) fn capture(
        input: crate::AcceptIntent<'_>,
        source: Option<&crate::OperationSource>,
    ) -> Option<Arc<Self>> {
        let source = source?;
        source.control(input.command)?;
        Some(Arc::new(Self {
            owner: input.owner,
            command: input.command,
            digest: *input.digest,
            journal: input.journal?,
            expires_at: input.expires_at?,
            source: source.clone(),
            claimed: AtomicBool::new(false),
        }))
    }

    fn matches(&self, row: &OperationRecord) -> bool {
        self.owner == row.owner
            && self.command == row.command
            && self.digest == row.digest
            && Some(self.journal) == row.journal
            && Some(self.expires_at) == row.expires_at
            && Some(&self.source) == row.source.as_deref()
    }
}

impl Accepted {
    pub fn control(&self) -> Option<&ControlAcceptance> {
        self.control.as_deref()
    }
}

pub struct ControlSignal {
    issued: Arc<AtomicBool>,
    op: OpKey,
    effect: EffectKey,
}

impl Durable {
    /// Correlate with this writer's committed BEGIN. This is not an actor
    /// grant. The physical owner checks that separately before dispatch.
    pub fn control_signal(&self, handle: &Accepted, effect: EffectKey) -> Result<ControlSignal> {
        let original = handle
            .control()
            .ok_or(Error::Conflict("unscoped control signal"))?;
        if self.writer != handle.writer
            || !handle.committing
            || handle.offer.is_some()
            || handle.device_signal != Some(effect)
            || !handle.issuance.load(Ordering::Acquire)
            || original.claimed.swap(true, Ordering::AcqRel)
        {
            return Err(Error::Conflict("uncommitted control signal"));
        }
        Ok(ControlSignal {
            issued: handle.issuance.clone(),
            op: handle.op(),
            effect,
        })
    }
}

pub struct ControlPublication {
    job: Arc<AtomicBool>,
    issued: Arc<AtomicBool>,
    effect: EffectKey,
    record: Option<OperationRecord>,
}

impl ControlPublication {
    /// Check the exact enrollment as well as the terminal job. A rolled
    /// back job may subsequently reuse numeric keys but never these latches.
    pub fn consume(&mut self, signal: &ControlSignal, record: &OperationRecord) -> Result<()> {
        if !self.job.load(Ordering::Acquire)
            || !Arc::ptr_eq(&self.issued, &signal.issued)
            || self.effect != signal.effect
            || record.op != signal.op
            || self.record.as_ref() != Some(record)
        {
            return Err(Error::Conflict("unconfirmed control publication"));
        }
        self.record.take();
        Ok(())
    }
}

impl Tx<'_> {
    pub fn control_publication(
        &mut self,
        handle: &Accepted,
        record: &OperationRecord,
    ) -> Result<ControlPublication> {
        if handle.control().is_none_or(|a| !a.matches(record))
            || !matches!(
                record.command,
                Command::StreamSubscribe | Command::StreamUnsubscribe | Command::ConnectionUpdate
            )
            || record
                .source
                .as_ref()
                .and_then(|s| s.control(record.command))
                .is_none()
        {
            return Err(Error::Conflict("unmatched control operation"));
        }
        let effect = handle
            .device_signal
            .ok_or(Error::Conflict("missing control signal"))?;
        self.take_confirmed_device(handle, record)?;
        Ok(ControlPublication {
            job: self.issue(),
            issued: handle.issuance.clone(),
            effect,
            record: Some(record.clone()),
        })
    }
}
