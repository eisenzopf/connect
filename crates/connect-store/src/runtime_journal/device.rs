//! Project the sealed device entries without exposing generic journal rows.
//! Recovery and live publication use the same typed owner and lifetime forms.
use super::{offer, RuntimeJournalEntry};
use connect_durable::{device_ledger::Projection, Error, Result};
use connect_protocol::events::{ConnectionState, EventSource};
use serde::Deserialize;

const INVALID: Error = Error::Invalid("inconsistent device projection");

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Owner {
    runtime_operation: bool,
    operation_id: String,
    record_id: String,
    session_id: String,
    connection_id: String,
    command_type: String,
    accepted_revision: u64,
    offer_subjects: Option<Vec<String>>,
    control_memberships: Option<Vec<(String, u64)>>,
    control_binding: Option<crate::ControlBinding>,
    state: String,
    code: Option<String>,
}

impl Owner {
    fn validate(&self, entry: &RuntimeJournalEntry) -> Result<()> {
        let acceptance = entry.kind == "operation_accepted";
        let id = connect_protocol::transitions::id;
        if !self.runtime_operation
            || id(&self.operation_id).is_err()
            || id(&self.record_id).is_err()
            || id(&self.session_id).is_err()
            || id(&self.connection_id).is_err()
            || self.accepted_revision == 0
            || self.accepted_revision > entry.resource_revision
            || entry.id != format!("rt-{}-{}-0", self.record_id, entry.resource_revision)
            || self.code.as_deref().is_some_and(|value| id(value).is_err())
        {
            return Err(INVALID);
        }
        if !acceptance {
            if self.offer_subjects.is_some()
                || self.control_memberships.is_some()
                || self.control_binding.is_some()
                || self.accepted_revision == entry.resource_revision
                || !matches!(
                    self.state.as_str(),
                    "completed" | "cancelled" | "failed" | "unknown"
                )
                || (self.state == "failed") != self.code.is_some()
            {
                return Err(INVALID);
            }
            return Ok(());
        }
        let subjects = self.offer_subjects.as_deref().ok_or(INVALID)?;
        if self.accepted_revision != entry.resource_revision
            || self.state != "accepted"
            || self.code.is_some()
            || subjects.len() > 256
            || subjects
                .iter()
                .any(|id| id.is_empty() || id.len() > 256 || id.chars().any(char::is_control))
            || subjects.binary_search(&entry.recipient).is_err()
            || !subjects.windows(2).all(|w| w[0] < w[1])
        {
            return Err(INVALID);
        }
        match (self.command_type.as_str(), self.control_binding.as_ref()) {
            ("connection.offer", None) if self.control_memberships.is_none() => Ok(()),
            ("connection.offer", _) | (_, None) => Err(INVALID),
            (command, Some(binding)) => {
                let (pid, epoch) = entry.membership.as_ref().ok_or(INVALID)?;
                if binding.origin.record_id == self.record_id
                    || binding.origin.connection_id != self.connection_id
                    || &binding.origin.participant_id != pid
                    || binding.origin.membership_epoch != *epoch
                {
                    return Err(INVALID);
                }
                binding
                    .seal(
                        command,
                        &self.operation_id,
                        subjects,
                        self.control_memberships.as_deref(),
                    )
                    .map_err(|_| INVALID)?;
                Ok(())
            }
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Lifetime {
    pub source_kind: String,
    pub source_id: String,
    pub session_id: String,
    pub connection_id: String,
    pub participant_id: String,
    pub identity_id: String,
    pub connection: ConnectionState,
    pub operation_id: Option<String>,
}

impl Lifetime {
    pub(crate) fn matches(&self, kind: &str, revision: u64) -> bool {
        let state = &self.connection;
        let ready = kind == "connection_ready";
        self.source_kind == "session"
            && self.source_id == self.session_id
            && self.session_id == state.session_id
            && self.connection_id == state.connection_id
            && self.participant_id == state.participant_id
            && kind.strip_prefix("connection_") == Some(state.state.as_str())
            && state.replaces.is_none()
            && state.membership_epoch > 0
            && state.generation == (if ready { 1 } else { 2 })
            && state.revision == revision
            && (revision == 1 || (!ready && revision == 2))
            && (if ready {
                state.stream_revision.is_some_and(|v| v > 0)
            } else {
                state.stream_revision.is_none()
            })
    }
}

pub(super) fn project(entry: &RuntimeJournalEntry) -> Result<Option<Projection>> {
    let lifecycle = entry.connection_source.is_some();
    if !lifecycle
        && !matches!(
            entry.kind.as_str(),
            "operation_accepted" | "operation_updated"
        )
    {
        return Ok(None);
    }
    let row = entry.journal_row().map_err(|_| INVALID)?;
    let data_json = row.data_json.ok_or(INVALID)?;
    let raw: serde_json::Value = serde_json::from_str(&data_json).map_err(|_| INVALID)?;
    if !lifecycle
        && !raw["command_type"]
            .as_str()
            .is_some_and(offer::connection_command)
    {
        return Ok(None);
    }
    let source_json = row.source_json.ok_or(INVALID)?;
    let source: EventSource = serde_json::from_str(&source_json).map_err(|_| INVALID)?;
    if lifecycle {
        let event: Lifetime = serde_json::from_value(raw.clone()).map_err(|_| INVALID)?;
        if !matches!(
            entry.kind.as_str(),
            "connection_ready" | "connection_retired"
        ) || !event.matches(&entry.kind, entry.resource_revision)
            || source.kind != "connect-native-runtime"
            || source.correlation_id != event.connection_id
            || (event.identity_id == entry.recipient) != event.operation_id.is_some()
            || raw["connection"] != serde_json::to_value(&event.connection).map_err(|_| INVALID)?
        {
            return Err(INVALID);
        }
    } else {
        let event: Owner = serde_json::from_value(raw).map_err(|_| INVALID)?;
        event.validate(entry)?;
        if source.kind != "operation-ledger" || source.correlation_id != event.operation_id {
            return Err(INVALID);
        }
    }
    let (participant, epoch) = entry.membership.as_ref().ok_or(INVALID)?;
    Ok(Some(Projection {
        event_id: entry.id.clone(),
        kind: entry.kind.clone(),
        participant: participant.clone(),
        recipient: entry.recipient.clone(),
        conversation_id: entry.conversation_id.clone(),
        data_json,
        source_json,
        epoch: *epoch,
        revision: entry.resource_revision,
    }))
}

#[cfg(test)]
mod tests;
