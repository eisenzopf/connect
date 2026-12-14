//! Scope and continuity of one signed Session End operation. Incomplete
//! observations retain the original handle without granting a retirement.
use super::*;
use connect_protocol::Outcome;
use rvoip_uctp::v2::payloads::OperationState as State;

const MAX_REVISION: u64 = 9_007_199_254_740_991;

pub(in crate::sdk) struct Receipt {
    pub(in crate::sdk) record: OperationRecordId,
    expected: u64,
    reason: Option<Box<str>>,
    state: State,
    revision: u64,
}

impl Receipt {
    // A status read can skip intermediate journal entries. Accepted has
    // no incoming transition and Unknown can only resolve to a terminal.
    fn follows_state(&self, previous: &Self) -> bool {
        if self.state == previous.state {
            return true;
        }
        if self.revision == previous.revision || self.state == State::Accepted {
            return false;
        }
        match previous.state {
            State::Completed | State::Cancelled | State::Failed => false,
            State::Unknown => matches!(
                self.state,
                State::Completed | State::Cancelled | State::Failed
            ),
            State::Accepted
            | State::Preparing
            | State::Ready
            | State::Committing
            | State::Interrupted => true,
        }
    }

    // Repeating an unchanged authorized status read keeps the original
    // record, topology and reason in place without rewriting the handle.
    pub(in crate::sdk) fn observe(&mut self, next: Self) -> bool {
        if self.expected != next.expected
            || self.revision > next.revision
            || self.record != next.record
            || !next.follows_state(self)
            || self
                .reason
                .as_ref()
                .zip(next.reason.as_ref())
                .is_some_and(|(a, b)| a != b)
        {
            return false;
        }
        if self.revision != next.revision {
            self.revision = next.revision;
            self.state = next.state;
        }
        if self.reason.is_none() && next.reason.is_some() {
            self.reason = next.reason;
        }
        true
    }
}

/// Exchange authenticated the whole batch and checked every envelope's reply
/// ID, resource scope and operation root. Bind the payload to the same subject.
pub(in crate::sdk) fn check<'a>(
    key: &'a OperationKey,
    batch: &ReplyBatch,
    issued: Option<(&Value, u64)>,
) -> Result<(Receipt, Option<Terminal<'a>>)> {
    let bad = || Error::request(ErrorKind::Protocol, Some(key), issued.is_some());
    let [reply, ack] = batch.frames.as_slice() else {
        return Err(bad());
    };
    let (Payload::OperationUpdated(update), Payload::Ack(_)) = (reply.payload(), ack.payload())
    else {
        return Err(bad());
    };
    let conversation = key.scope.conversation_id.as_ref().ok_or_else(bad)?;
    let session = key.scope.session_id.as_ref().ok_or_else(bad)?;
    if key.command != "session.end"
        || key.scope.connection_id.is_some()
        || update.operation_id.as_str() != key.operation_id.as_str()
        || update.command_type.as_deref() != Some(key.command.as_str())
        || update.subscription_record_id.is_some()
        || update.revision > MAX_REVISION
    {
        return Err(bad());
    }
    let record = update
        .record_id
        .as_ref()
        .ok_or_else(bad)?
        .as_str()
        .parse::<OperationRecordId>()
        .map_err(|_| bad())?;
    let expected = update.expected_revision.ok_or_else(bad)?;
    if expected >= MAX_REVISION || issued.is_some_and(|(_, v)| v != expected) {
        return Err(bad());
    }
    let mut receipt = Receipt {
        record,
        expected,
        reason: issued
            .map(|(input, _)| input["reason"].as_str().map(Into::into).ok_or_else(bad))
            .transpose()?,
        state: update.state,
        revision: update.revision,
    };
    if update.state != State::Completed {
        if update.result.is_some()
            || update.problem.is_some()
                && matches!(
                    update.state,
                    State::Accepted | State::Preparing | State::Ready | State::Committing
                )
        {
            return Err(bad());
        }
        return Ok((receipt, None));
    }
    let result = update.result.as_ref().ok_or_else(bad)?;
    let Outcome::SessionControl(control) =
        serde_json::from_value(result.clone()).map_err(|_| bad())?
    else {
        return Err(bad());
    };
    let view = SessionSnapshot::try_from(control.session).map_err(|_| bad())?;
    let reason = view.ended_reason.ok_or_else(bad)?;
    if update.problem.is_some()
        || control.action != key.command
        || control.operation_id != key.operation_id.as_str()
        || control.codec_reconciliation.is_some()
        || &view.conversation_id != conversation
        || &view.id != session
        || view.state != "ended"
        || receipt.reason.as_deref().is_some_and(|v| v != reason)
        || expected.checked_add(1) != Some(view.topology_revision.get())
    {
        return Err(bad());
    }
    receipt.reason = Some(reason.into());
    Ok((
        receipt,
        Some(Terminal {
            conversation,
            session,
        }),
    ))
}
