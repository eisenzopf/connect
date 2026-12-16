//! Every delivery belongs to the original membership epoch. Recheck the
//! source and current ceiling before exposing a historical projection.
use super::*;
use connect_protocol::{
    events::{ConnectionState, EventSource, JournalData, JournalEvent},
    membership::{ContentKind, MemberView},
};
pub(crate) fn event(
    c: &Connection,
    actor: &Actor,
    member: &MemberView,
    body: &[u8],
    history: bool,
) -> Result<Option<JournalEvent>> {
    if !member.active || member.identity_id != actor.identity_id {
        return Ok(None);
    }
    let Signed { data: d, .. } = serde_json::from_slice(body).map_err(err)?;
    let cmd = get(c, &d.record)?.ok_or_else(Error::storage)?;
    let a = &cmd.base;
    if a.conversation != member.conversation_id
        || cmd.scope != (d.tenant, d.actor, d.room)
        || d.epoch != a.epoch
        || d.ordinal > cmd.n
    {
        return Err(Error::storage());
    }
    if cmd.requires_handoff()
        && (!actor.permits("session.handoff") || !actor.permits("connection.offer"))
    {
        return Ok(None);
    }
    let mut out = JournalEvent {
        event_id: d.event(),
        cursor: String::new(),
        conversation_id: a.conversation.clone(),
        session_id: Some(a.session.clone()),
        connection_id: cmd.record.connection_id.clone(),
        participant_id: Some(a.participant.clone()),
        operation_id: None,
        kind: String::new(),
        revision: 0,
        source: EventSource {
            kind: "connect-native-runtime".into(),
            correlation_id: a.connection.clone(),
        },
        observed_at: d.at,
        audience: vec![connect_protocol::messages::MessageRecipient {
            participant_id: member.participant_id.clone(),
            membership_epoch: member.membership_epoch,
        }],
        data: JournalData::Operation {
            operation_id: a.operation.clone(),
            record_id: d.record.clone(),
            state: OperationState::Accepted,
        },
    };
    if let Some(media) = d.media.as_ref().filter(|m| !m.audience.is_empty()) {
        let Source::Offer { endpoint, .. } = &a.source else {
            return Err(Error::storage());
        };
        if !actor.permits("session_get")
            || !actor.permits_recipient(&a.issuer)
            || !a.resources.contains(&member.identity_id)
        {
            return Ok(None);
        }
        let source = match crate::audience::member(c, &a.issuer, &a.conversation, true) {
            Ok(v) => v,
            Err(e) if e.code == "forbidden" => return Ok(None),
            Err(e) => return Err(e),
        };
        if !source.active
            || source.participant_id != a.participant
            || source.membership_epoch != a.epoch
        {
            return Ok(None);
        }
        match crate::audience::require_original(
            c,
            actor,
            &a.conversation,
            ContentKind::Session,
            &a.session,
        ) {
            Ok(()) => {}
            Err(e) if e.code == "forbidden" => return Ok(None),
            Err(e) => return Err(e),
        }
        let value = ConnectionState {
            connection_id: a.connection.clone(),
            session_id: a.session.clone(),
            participant_id: a.participant.clone(),
            membership_epoch: a.epoch,
            endpoint_id: endpoint.clone(),
            device_id: a.device.clone(),
            generation: media.generation,
            revision: media.revision,
            state: media.state.clone(),
            replaces: None,
            stream_revision: media
                .readiness
                .as_ref()
                .and_then(|s| s["stream_revision"].as_u64()),
        };
        out.operation_id = (actor.identity_id == a.issuer).then(|| a.operation.clone());
        out.revision = media.revision;
        (out.kind, out.data) = match media.state.as_str() {
            "ready" => (
                "connection_ready".into(),
                JournalData::ConnectionReady(value),
            ),
            "retired" => (
                "connection_retired".into(),
                JournalData::ConnectionRetired(value),
            ),
            _ => return Err(Error::storage()),
        };
        return Ok(Some(out));
    }
    if !history
        || !actor.permits("operation.get")
        || !actor.permits(if a.data().is_some() {
            "send"
        } else {
            &a.command
        })
        || member.participant_id != a.participant
        || member.membership_epoch != a.epoch
        || actor.identity_id != a.issuer
    {
        return Ok(None);
    }
    let (id, operation, state, revision) = match &d.change {
        Change::Cancel(decision) => (
            &decision.id,
            &decision.operation,
            OperationState::Completed,
            0,
        ),
        _ => {
            let state = match &d.change {
                Change::Admit {
                    admission, problem, ..
                } if problem.is_some() || matches!(admission.source, Source::Refused { .. }) => {
                    OperationState::Failed
                }
                Change::Admit { dispatch: None, .. } => OperationState::Accepted,
                Change::Admit { .. } | Change::Begin(_) => OperationState::Preparing,
                Change::Finish { state, .. } => *state,
                _ => return Err(Error::storage()),
            };
            (
                &d.record,
                &a.operation,
                state,
                d.ordinal - 1 + u64::from(a.command == "stream.reconcile"),
            )
        }
    };
    let current = match crate::transitions::snapshot_record(c, actor, id) {
        Ok(v) => v,
        Err(e) if matches!(e.code.as_str(), "forbidden" | "gone") => return Ok(None),
        Err(e) => return Err(e),
    };
    if current.operation_id != *operation
        || current.revision < revision
        || current.conversation_id.as_ref() != Some(&a.conversation)
        || current.session_id.as_ref() != Some(&a.session)
    {
        return Err(Error::storage());
    }
    out.kind = if state == OperationState::Accepted {
        "operation_accepted"
    } else {
        "operation_updated"
    }
    .into();
    out.operation_id = Some(operation.clone());
    out.source = EventSource {
        kind: "operation-ledger".into(),
        correlation_id: operation.clone(),
    };
    out.revision = revision;
    out.data = JournalData::Operation {
        operation_id: operation.clone(),
        record_id: id.clone(),
        state,
    };
    Ok(Some(out))
}
