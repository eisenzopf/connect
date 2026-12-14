//! A signed successor may carry on after its initiating controller goes
//! away only when the writer confirms the exact device effect and receipt.
//! Reuse the two terminal statements and the job's existing commit latch.
use crate::{
    offer_dispatch::Change, Accepted, Command, Durable, Error, OperationRecord, OperationState,
    ReplacementTransport, Result, Tx,
};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};

/// A one-use confirmation. No deserialization, cloning or mutable result view.
pub struct SuccessorPublication {
    job: Arc<AtomicBool>,
    writer: u64,
    record: OperationRecord,
}

impl SuccessorPublication {
    pub fn record(&self) -> &OperationRecord {
        &self.record
    }

    /// A provisional value leaked by a failing job remains unusable after
    /// rollback, even if the same logical operation later succeeds.
    pub fn consume(self, writer: &Durable) -> Result<OperationRecord> {
        if self.writer != writer.writer || !self.job.load(Ordering::Acquire) {
            return Err(Error::Conflict("unconfirmed successor publication"));
        }
        Ok(self.record)
    }
}

impl Tx<'_> {
    /// Move the already produced row into its publication. The transaction's
    /// own immutable copy and effect settlement must both match. A replay,
    /// an independently settled effect, or a historical success gives no grant.
    pub fn successor_publication(
        &mut self,
        handle: &Accepted,
        record: OperationRecord,
    ) -> Result<SuccessorPublication> {
        if record.command != Command::ConnectionReplace
            || !matches!(
                record
                    .source
                    .as_ref()
                    .and_then(|s| s.replacement())
                    .and_then(|a| a.transport),
                Some(ReplacementTransport::Native | ReplacementTransport::Webrtc)
            )
        {
            return Err(Error::Conflict("unmatched successor operation"));
        }
        self.take_confirmed_device(handle, &record)?;
        Ok(SuccessorPublication {
            job: self.issue(),
            writer: handle.writer,
            record,
        })
    }

    /// Only non-offer operations may consume a terminal signal directly.
    /// Keep the immutable finish available to the commit worker.
    pub(crate) fn take_confirmed_device(
        &mut self,
        handle: &Accepted,
        record: &OperationRecord,
    ) -> Result<()> {
        self.require_issuance(handle)?;
        if handle.writer != self.keys.writer
            || handle.epoch != self.epoch
            || !handle.committing
            || (handle.device.is_some() && handle.control().is_none())
            || handle.op() != record.op
            || record.state != OperationState::Succeeded
            || record.outcome.as_ref().is_none_or(Vec::is_empty)
            || record.journal.is_none()
            || !self.finished.contains(record)
        {
            return Err(Error::Conflict("unmatched device operation"));
        }
        let index = self
            .offer_changes
            .iter()
            .position(|entry| {
                matches!(entry, Change::End(op, effect, true)
                if *op == record.op && Some(*effect) == handle.device_signal)
            })
            .ok_or(Error::Conflict("unconfirmed device effect"))?;
        self.offer_changes.remove(index);
        Ok(())
    }
}
