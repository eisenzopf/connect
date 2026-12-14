//! Scope and continuity of one signed Session End operation. Incomplete
//! observations retain the original handle without granting a retirement.
use super::*;
use rvoip_uctp::v2::payloads::OperationState as State;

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
    let conversation = key.scope.conversation_id.as_ref().ok_or_else(bad)?;
    let session = key.scope.session_id.as_ref().ok_or_else(bad)?;
    if key.command != "session.end" || key.scope.connection_id.is_some() {
        return Err(bad());
    }
    let original = issued
        .map(|(input, v)| input["reason"].as_str().map(|r| (r, v)).ok_or_else(bad))
        .transpose()?;
    let checked = crate::canonical::end_receipt::check(
        batch,
        key.operation_id.as_str(),
        conversation.as_str(),
        session.as_str(),
        original,
    )
    .map_err(|_| bad())?;
    let terminal = checked.completed.as_ref().map(|_| Terminal {
        conversation,
        session,
    });
    let reason = original.map(|(reason, _)| reason.into()).or_else(|| {
        checked
            .completed?
            .session
            .ended_reason
            .map(String::into_boxed_str)
    });
    let receipt = Receipt {
        record: checked.record,
        expected: checked.expected,
        reason,
        state: checked.update.state,
        revision: checked.update.revision,
    };
    Ok((receipt, terminal))
}
