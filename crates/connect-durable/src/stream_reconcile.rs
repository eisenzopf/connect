//! Only a concrete successful public selection can start a materialization.
//! Current route, credential and device authority belongs to the live owner.
//! The immutable operation key, never the materialization plan, survives here.
use crate::{AcceptIntent, Command, Error, OperationSource, Result, Status, Tx};

impl Tx<'_> {
    /// Called on new admissions and the retry of a never-dispatched original.
    /// Terminal replay uses its own immutable parent key even after purge.
    pub(crate) fn require_selection(
        &self,
        intent: AcceptIntent<'_>,
        source: Option<&OperationSource>,
        op: i64,
    ) -> Result<()> {
        let mismatch = Error::Conflict("reconciliation requires its original selection");
        let source = source.ok_or_else(|| mismatch.clone())?;
        let parent = source
            .subscription()
            .filter(|p| p.get() < op)
            .ok_or_else(|| mismatch.clone())?;
        let row = self
            .reads()
            .operation_by_key(parent)?
            .ok_or_else(|| mismatch.clone())?;
        let original = row.source.as_ref().ok_or_else(|| mismatch.clone())?;
        if !matches!(
            row.command,
            Command::StreamSubscribe | Command::StreamUnsubscribe
        ) || row.status()? != Status::Succeeded
            || row.accepted_revision.checked_add(2) != Some(row.revision)
            || row.outcome.as_ref().is_none_or(Vec::is_empty)
            || row.owner != intent.owner
            || row.session != intent.session
            || row.journal != intent.journal
            || row.expires_at.is_none()
            || original.conversation_id != source.conversation_id
            || original.session_id != source.session_id
            || original.connection_id != source.connection_id
            || original.control(row.command) != source.control(Command::StreamReconcile)
            || !matches!((original.expected_revision,source.expected_revision),(Some(prior),Some(current)) if prior>0 && prior<=current)
            || self.finished.iter().any(|r| r.op == parent)
        {
            return Err(mismatch);
        }
        Ok(())
    }
}
