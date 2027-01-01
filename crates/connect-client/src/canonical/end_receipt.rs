//! Signed native and canonical HTTP requests already correlate each envelope
//! and check resource scope. Require the same operation in the signed payload
//! and bind any terminal result to the original Session and topology.
use super::{payloads, ClientError, Payload, ReplyBatch, Result};
use crate::sdk::{OperationRecordId, SessionSnapshot};
use connect_protocol::{
    session_control::{Action, ControlOutcome, Request},
    Outcome,
};
use payloads::OperationState as State;

const MAX_REVISION: u64 = 9_007_199_254_740_991;

/// An end or a leave stops the sound at once and is recorded after a handoff
/// whose media switch came before it. That one record may stand between the
/// revision the caller named and the one the command produced.
pub(crate) fn follows(expected: u64, revision: u64) -> bool {
    revision
        .checked_sub(expected)
        .is_some_and(|steps| matches!(steps, 1 | 2))
}

pub(super) fn original(request: &Request) -> Result<Option<(&str, u64)>> {
    let Action::End { reason, .. } = &request.action else {
        return Ok(None);
    };
    let revision = request
        .expected_revision
        .filter(|r| *r < MAX_REVISION)
        .ok_or_else(|| super::calls::invalid("Session end requires a current topology revision"))?;
    Ok(Some((reason, revision)))
}

pub(crate) struct Checked<'a> {
    pub(crate) update: &'a payloads::OperationUpdated,
    pub(crate) record: OperationRecordId,
    pub(crate) expected: u64,
    pub(crate) completed: Option<ControlOutcome>,
}

impl Checked<'_> {
    pub(super) fn outcome(self) -> Result<Outcome> {
        self.completed
            .map(Outcome::SessionControl)
            .ok_or_else(|| ClientError::SessionEnd(Box::new(self.update.clone())))
    }
}

/// A restored SDK handle may have the operation key alone. Its first
/// authorized status then establishes the record and expected revision.
pub(crate) fn check<'a>(
    batch: &'a ReplyBatch,
    operation: &str,
    conversation: &str,
    session: &str,
    issued: Option<(&str, u64)>,
) -> Result<Checked<'a>> {
    batch.ack()?;
    let [reply, _] = batch.frames.as_slice() else {
        return Err(ClientError::Protocol);
    };
    let Payload::OperationUpdated(update) = reply.payload() else {
        return Err(ClientError::Protocol);
    };
    let record = update
        .record_id
        .as_ref()
        .ok_or(ClientError::Protocol)?
        .as_str()
        .parse::<OperationRecordId>()
        .map_err(|_| ClientError::Protocol)?;
    let expected = update.expected_revision.ok_or(ClientError::Protocol)?;
    if update.operation_id.as_str() != operation
        || update.command_type.as_deref() != Some("session.end")
        || update.subscription_record_id.is_some()
        || update.revision > MAX_REVISION
        || expected >= MAX_REVISION
        || issued.is_some_and(|(_, revision)| revision != expected)
    {
        return Err(ClientError::Protocol);
    }
    let mut checked = Checked {
        update,
        record,
        expected,
        completed: None,
    };
    if update.state != State::Completed {
        if update.result.is_some()
            || update.problem.is_some()
                && matches!(
                    update.state,
                    State::Accepted | State::Preparing | State::Ready | State::Committing
                )
        {
            return Err(ClientError::Protocol);
        }
        return Ok(checked);
    }
    let result = update.result.as_ref().ok_or(ClientError::Protocol)?;
    let Outcome::SessionControl(control) =
        serde_json::from_value(result.clone()).map_err(|_| ClientError::Protocol)?
    else {
        return Err(ClientError::Protocol);
    };
    let view =
        SessionSnapshot::try_from(control.session.clone()).map_err(|_| ClientError::Protocol)?;
    let reason = view.ended_reason.as_deref().ok_or(ClientError::Protocol)?;
    if update.problem.is_some()
        || control.action != "session.end"
        || control.operation_id != operation
        || control.codec_reconciliation.is_some()
        || view.conversation_id.as_str() != conversation
        || view.id.as_str() != session
        || view.state != "ended"
        || issued.is_some_and(|(original, _)| original != reason)
        || !follows(expected, view.topology_revision.get())
    {
        return Err(ClientError::Protocol);
    }
    checked.completed = Some(control);
    Ok(checked)
}
