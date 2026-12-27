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

/// The owner gets only the recorded revision and state. Current permission
/// must still cover every original participant and private movement source.
pub(super) fn topology(
    c: &Connection,
    actor: &Actor,
    member: &MemberView,
    subject: i64,
    body: &[u8],
    revision: u64,
    observed_ms: i64,
) -> Result<Option<journal::Projection>> {
    use crate::runtime_membership::topology::{progress_name, Progress};
    let (saved, event_id, kind) = if subject
        == connect_durable::session_journal::SUBJECT_NATIVE_CONTROL
    {
        crate::runtime_membership::topology::attempts::control::projection(body)?
    } else if subject == connect_durable::session_journal::SUBJECT_PRIVATE_CONSULTATION {
        if let Some((p, id, notice)) = crate::transitions::private_execution::sip::projection(body)?
        {
            if let Some(n) = notice {
                return private_call(c, actor, member, p, id, n, revision, observed_ms);
            }
            let kind = if revision == 1 {
                "operation_accepted"
            } else {
                "operation_updated"
            };
            (p, id, kind)
        } else {
            let (p, id) = crate::transitions::private_execution::projection(body)?;
            (p, id, "operation_updated")
        }
    } else if subject == connect_durable::session_journal::SUBJECT_NATIVE_ATTEMPT {
        let (p, id) = crate::runtime_membership::topology::attempts::projection(body)?;
        (p, id, "operation_updated")
    } else {
        let progress: Progress = serde_json::from_slice(body).map_err(|_| Error::storage())?;
        let id = progress_name(&progress.record, progress.state);
        (progress, id, "operation_updated")
    };
    if !member.active
        || !actor.permits("operation.get")
        || !actor.permits(&saved.command)
        || actor.identity_id != member.identity_id
        || saved.issuer != actor.identity_id
        || saved.participant != member.participant_id
        || saved.epoch != member.membership_epoch
        || saved.conversation != member.conversation_id
    {
        return Ok(None);
    }
    let record = match crate::transitions::snapshot_record(c, actor, &saved.record) {
        Ok(record) => record,
        Err(e) if matches!(e.code.as_str(), "forbidden" | "gone") => return Ok(None),
        Err(e) => return Err(e),
    };
    if saved.operation != record.operation_id
        || saved.command != record.command_type
        || record.session_id.as_deref().unwrap_or_default() != saved.session
        || record.conversation_id.as_ref() != Some(&saved.conversation)
        || saved.revision != revision
        || revision > record.revision
    {
        return Err(Error::storage());
    }
    Ok(Some(journal::Projection {
        owner: None,
        // Keep operation source scopes in the page's final authority cut.
        runtime_operation: false,
        event: JournalEvent {
            event_id,
            cursor: String::new(),
            conversation_id: saved.conversation,
            // A finished command outside any Session has none to name.
            session_id: record.session_id,
            connection_id: None,
            participant_id: None,
            operation_id: Some(saved.operation.clone()),
            kind: kind.into(),
            revision,
            source: EventSource {
                kind: "operation-ledger".into(),
                correlation_id: saved.operation.clone(),
            },
            observed_at: observed_ms / 1000,
            audience: vec![connect_protocol::messages::MessageRecipient {
                participant_id: saved.participant,
                membership_epoch: saved.epoch,
            }],
            data: JournalData::Operation {
                operation_id: saved.operation,
                record_id: saved.record,
                state: saved.state,
            },
        },
    }))
}

fn private_call(
    c: &Connection,
    actor: &Actor,
    m: &MemberView,
    p: crate::runtime_membership::topology::Progress,
    event_id: String,
    n: crate::transitions::private_execution::sip::Notice,
    revision: u64,
    observed_ms: i64,
) -> Result<Option<journal::Projection>> {
    use connect_protocol::membership::ContentKind;
    let v = n.connection;
    if !m.active
        || m.identity_id != actor.identity_id
        || m.conversation_id != p.conversation
        || !actor.permits("session_get")
        || !n.audience.iter().any(|(_, i, pid, e)| {
            i == &m.identity_id && pid == &m.participant_id && *e == m.membership_epoch
        })
    {
        return Ok(None);
    }
    if v.session_id != p.session
        || p.revision != revision
        || n.private && n.audience.len() != 2
        || !(2..=256).contains(&n.audience.len())
    {
        return Err(Error::storage());
    }
    let (_, target, _, _) = n
        .audience
        .iter()
        .find(|(_, _, pid, e)| pid == &v.participant_id && *e == v.membership_epoch)
        .ok_or_else(Error::storage)?;
    if !actor.permits_recipient(target)
        || !audience::session_runtime(c)?.memberships.matches_original(
            &p.conversation,
            &p.session,
            &[
                (&m.participant_id, m.membership_epoch, &actor.identity_id),
                (&v.participant_id, v.membership_epoch, target),
            ],
        )?
        || !audience::visible(c, actor, &p.conversation, ContentKind::Session, &p.session)?
        || !crate::connection_control::private_consultation::visible(c, actor, &v.connection_id)?
    {
        return Ok(None);
    }
    let current = if let Some(endpoint) = crate::operations::application::installed(c)
        .map(|o| o.resources.endpoint(&v.endpoint_id))
        .transpose()?
        .flatten()
    {
        endpoint.verified()
            && endpoint.device.identity == *target
            && endpoint.device.spec.id == v.device_id
    } else {
        c.query_row("SELECT EXISTS(SELECT 1 FROM endpoints e JOIN devices d ON d.id=e.device_id AND d.identity_id=e.identity_id AND d.tenant_id=e.tenant_id
           WHERE e.id=?1 AND e.device_id=?2 AND e.identity_id=?3 AND e.verification_state='verified' AND d.revoked=0)",
           params![v.endpoint_id,v.device_id,target],|r|r.get(0)).map_err(|_|Error::storage())?
    };
    if !current {
        return Ok(None);
    }
    let ready = v.state == "ready";
    let event = JournalEvent {
        event_id,
        cursor: String::new(),
        conversation_id: p.conversation,
        session_id: Some(p.session),
        connection_id: Some(v.connection_id.clone()),
        participant_id: Some(v.participant_id.clone()),
        operation_id: (p.issuer == actor.identity_id && actor.permits("operation.get"))
            .then_some(p.operation),
        kind: if ready {
            "connection_ready"
        } else {
            "connection_retired"
        }
        .into(),
        revision: v.revision,
        source: EventSource {
            kind: "connect-sip-runtime".into(),
            correlation_id: v.connection_id.clone(),
        },
        observed_at: observed_ms / 1000,
        audience: vec![connect_protocol::messages::MessageRecipient {
            participant_id: m.participant_id.clone(),
            membership_epoch: m.membership_epoch,
        }],
        data: if ready {
            JournalData::ConnectionReady(v)
        } else {
            JournalData::ConnectionRetired(v)
        },
    };
    Ok(Some(journal::Projection {
        owner: Some(target.clone()),
        runtime_operation: false,
        event,
    }))
}

#[cfg(test)]
#[path = "movement_inbox_tests.rs"]
mod tests;
