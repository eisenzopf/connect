//! A Session control may update live state only after the very device
//! attempt issued at dispatch and its exact result commit together.
use crate::{Accepted, Command, Durable, EffectKey, Error, OpKey, OperationRecord, Result, Tx};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};

impl crate::DeviceAcceptance {
    fn matches(&self, row: &OperationRecord) -> bool {
        self.owner == row.owner
            && self.command == row.command
            && self.digest == row.digest
            && Some(self.journal) == row.journal
            && Some(self.expires_at) == row.expires_at
            && Some(&self.source) == row.source.as_deref()
    }
}

pub struct ControlSignal {
    issued: Arc<AtomicBool>,
    op: OpKey,
    effect: EffectKey,
}

impl Accepted {
    /// Check the existing one-use claim without claiming it again. A
    /// committed BEGIN alone is insufficient evidence of device dispatch.
    pub fn control_dispatched(&self, effect: EffectKey) -> bool {
        self.committing
            && self.device_signal == Some(effect)
            && self.issuance.load(Ordering::Acquire)
            && self.control().is_some_and(|original| original.dispatched())
    }

    /// The writer publishes this job's ticket only after the containing
    /// transaction commits. A reservation may use this fact on rollback.
    /// Dispatch still requires the original writer's one-use ControlSignal.
    pub fn session_end_committed(&self) -> bool {
        self.committing
            && self.device_signal.is_some()
            && self
                .control()
                .is_some_and(|original| original.command == Command::SessionEnd)
            && self.issuance.load(Ordering::Acquire)
    }
}

impl ControlSignal {
    /// Verify the still-issued Session dispatch before the physical turn.
    pub fn permits_session_end(&self, handle: &Accepted) -> bool {
        self.end_effect(handle).is_ok()
    }

    pub(crate) fn end_effect(&self, handle: &Accepted) -> Result<EffectKey> {
        if self.op != handle.op()
            || !Arc::ptr_eq(&self.issued, &handle.issuance)
            || handle.device_signal != Some(self.effect)
            || handle
                .control()
                .is_none_or(|a| a.command != Command::SessionEnd || !a.dispatched())
        {
            return Err(Error::Conflict("unmatched Session end signal"));
        }
        Ok(self.effect)
    }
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
            || handle.device_signal != Some(effect)
            || !handle.issuance.load(Ordering::Acquire)
            || !original.claim()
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
                Command::SessionEnd
                    | Command::StreamSubscribe
                    | Command::StreamReconcile
                    | Command::StreamUnsubscribe
                    | Command::ConnectionUpdate
                    | Command::CapabilityAdvertise
            )
            || record
                .source
                .as_ref()
                .and_then(|s| s.device_subject(record.command))
                .is_none()
        {
            return Err(Error::Conflict("unmatched control operation"));
        }
        let effect = handle
            .device_signal
            .ok_or(Error::Conflict("missing control signal"))?;
        self.take_confirmed_device(handle, record)?;
        // A provisional proof can leave an aborted closure, but an unclaimed
        // dispatch never satisfies the writer's commit condition.
        if handle
            .control()
            .is_some_and(|a| a.requires_publication() && a.dispatched())
        {
            self.pending_control_publications = self
                .pending_control_publications
                .checked_sub(1)
                .ok_or(Error::Conflict("unexpected control publication"))?;
        }
        Ok(ControlPublication {
            job: self.issue(),
            issued: handle.issuance.clone(),
            effect,
            record: Some(record.clone()),
        })
    }
}
