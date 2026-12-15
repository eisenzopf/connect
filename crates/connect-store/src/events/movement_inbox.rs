//! An addressed device replacement outcome shares the installation cursor
//! with Session facts. Only its recorded owner can read the operation.
use super::*;
use connect_durable::movement_ledger;
use connect_protocol::membership::MemberView;

pub(super) fn project(
    c: &Connection,
    actor: &Actor,
    member: &MemberView,
    body: &[u8],
    revision: u64,
    observed_ms: i64,
) -> Result<Option<journal::Projection>> {
    let Some(entry) = movement_ledger::projection(body).map_err(|_| Error::storage())? else {
        return Ok(None);
    };
    addressed(c, actor, member, entry, revision, observed_ms)
}

fn addressed(
    c: &Connection,
    actor: &Actor,
    member: &MemberView,
    entry: movement_ledger::Projection,
    revision: u64,
    observed_ms: i64,
) -> Result<Option<journal::Projection>> {
    // The inbox query binds tenant, operation actor, conversation, recipient
    // and epoch by installation key. Require the original public names too.
    if !member.active
        || actor.identity_id != member.identity_id
        || entry.recipient != actor.identity_id
        || entry.conversation_id != member.conversation_id
        || entry.participant != member.participant_id
        || entry.epoch != member.membership_epoch
        || !actor.permits("operation.get")
    {
        return Ok(None);
    }
    if entry.revision != revision || entry.kind != "operation_updated" {
        return Err(Error::storage());
    }
    let data: serde_json::Value =
        serde_json::from_str(&entry.data_json).map_err(|_| Error::storage())?;
    // Check the current replacement grant and both captured identities
    // before resolving the private connection or disclosing any result.
    if !crate::runtime_journal::visible(actor, &data) {
        return Ok(None);
    }
    let text = |key: &str| {
        data[key]
            .as_str()
            .map(str::to_owned)
            .ok_or_else(Error::storage)
    };
    let connection = text("connection_id")?;
    if !crate::connection_control::private_consultation::visible(c, actor, &connection)? {
        return Ok(None);
    }
    let (operation, payload) = journal::runtime_payload(&data)?;
    Ok(Some(journal::Projection {
        owner: None,
        runtime_operation: true,
        event: JournalEvent {
            event_id: entry.event_id,
            cursor: String::new(),
            conversation_id: entry.conversation_id,
            session_id: Some(text("session_id")?),
            connection_id: Some(connection),
            participant_id: None,
            operation_id: Some(operation.clone()),
            kind: entry.kind,
            revision,
            source: EventSource {
                kind: "operation-ledger".into(),
                correlation_id: operation,
            },
            observed_at: observed_ms / 1000,
            audience: vec![connect_protocol::messages::MessageRecipient {
                participant_id: entry.participant,
                membership_epoch: entry.epoch,
            }],
            data: payload,
        },
    }))
}

#[cfg(test)]
#[path = "movement_inbox_tests.rs"]
mod tests;
