//! Public history reads the original deliveries. This path never mirrors
//! Session mutations into the per-recipient Store journal.
use super::*;
use connect_protocol::membership::{ContentKind, MemberView};

// Use the same installation rank for each original delivery. A movement
// outcome additionally requires its operation actor to be the addressee.
pub(super) const DELIVERY_QUERY: &str = concat!(
    device_inbox::addressed!(),
    "AND d.seq>?5 AND d.seq<=?6
       AND ((d.projection=1 AND ((?9 AND f.subject_kind=6) OR (?7 AND f.subject_kind IN (7,8,41,42,44))
             OR f.subject_kind IN (21,22,23,26,27,29,30,33,35,46,50)
             OR (?8 AND f.subject_kind=12 AND f.actor_k=d.recipient_k)
             OR (?10 AND f.subject_kind IN (13,17,34,39,40,41,47) AND f.actor_k=d.recipient_k)))
            OR (?7 AND d.projection=2 AND f.subject_kind IN (7,13)))
     ORDER BY d.seq"
);

pub(super) fn events(
    c: &Connection,
    actor: &Actor,
    member: &MemberView,
    after: i64,
    maximum: i64,
    size: usize,
) -> Result<Vec<(i64, journal::Projection)>> {
    if after >= maximum {
        return Ok(Vec::new());
    }
    let owner = crate::authority_facts::active_owner(c).ok_or_else(Error::storage)?;
    let media = owner
        .session_media
        .get()
        .and_then(std::sync::Weak::upgrade)
        .ok_or_else(Error::storage)?;
    let cid = member.conversation_id.as_str();
    if !media.snapshot_ready(cid) {
        return Err(admission::unsettled());
    }
    let (principal, room, tenant) = crate::events::delivery_address(c, &actor.identity_id, cid)?;
    let mut q = c
        .prepare_cached(DELIVERY_QUERY)
        .map_err(|_| Error::storage())?;
    let mut rows = q
        .query(params![
            principal,
            room,
            member.membership_epoch,
            tenant,
            after,
            maximum,
            actor.permits("session_get"),
            actor.permits("operation.get") && actor.permits("connection.replace"),
            actor.permits("conversation.get"),
            actor.permits("operation.get")
        ])
        .map_err(|_| Error::storage())?;
    let mut result = Vec::new();
    let mut bytes = 0;
    while let Some(row) = rows.next().map_err(|_| Error::storage())? {
        let Some(projection) = project(c, media.as_ref(), actor, member, row)? else {
            continue;
        };
        bytes += serde_json::to_vec(&projection.event)
            .map_err(|_| Error::storage())?
            .len();
        let rank = order::session_rank(c, row.get(0).map_err(|_| Error::storage())?)?;
        result.push((rank, projection));
        if result.len() > size || bytes > connect_protocol::MAX_PAGE_BYTES {
            break;
        }
    }
    Ok(result)
}

/// Context and history share the original recipient binding, privacy
/// checks and historical payloads. A current Session cannot replace a fact.
pub(crate) fn context_event(
    c: &Connection,
    actor: &Actor,
    member: &MemberView,
    row: &rusqlite::Row<'_>,
) -> Result<Option<JournalEvent>> {
    let subject: i64 = row.get(1).map_err(|_| Error::storage())?;
    let seq = row.get(0).map_err(|_| Error::storage())?;
    match subject {
        42 => crate::transitions::provider_sessions::journal::event(c, actor, member, seq),
        41 => crate::transitions::native_command::event(
            c,
            actor,
            member,
            row.get_ref(2)
                .map_err(|_| Error::storage())?
                .as_blob()
                .map_err(|_| Error::storage())?,
            false,
        ),
        44 => crate::connection_control::preparation::event(c, actor, member, seq),
        7 | 8 if actor.permits("session_get") => {
            let owner = crate::authority_facts::active_owner(c).ok_or_else(Error::storage)?;
            let media = owner
                .session_media
                .get()
                .and_then(std::sync::Weak::upgrade)
                .ok_or_else(Error::storage)?;
            if !media.snapshot_ready(&member.conversation_id) {
                return Err(admission::unsettled());
            }
            Ok(project(c, media.as_ref(), actor, member, row)?.map(|p| p.event))
        }
        23 | 30 => {
            let body = row
                .get_ref(2)
                .map_err(|_| Error::storage())?
                .as_blob()
                .map_err(|_| Error::storage())?;
            let when = row.get(3).map_err(|_| Error::storage())?;
            if subject == 23 {
                crate::artifacts::journal_event(c, actor, member, seq, body, 1, when)
            } else {
                crate::membership::journal::event(
                    c,
                    actor,
                    member,
                    seq,
                    subject,
                    body,
                    row.get(4).map_err(|_| Error::storage())?,
                    when,
                )
            }
        }
        29 => crate::records::mutations::journal::event(c, actor, member, seq),
        33 => crate::records::objects::context_event(c, actor, member, seq),
        _ => Ok(None),
    }
}

fn project(
    c: &Connection,
    media: &dyn crate::RuntimeSessionMedia,
    actor: &Actor,
    member: &MemberView,
    row: &rusqlite::Row<'_>,
) -> Result<Option<journal::Projection>> {
    let cid = member.conversation_id.as_str();
    let epoch = member.membership_epoch;
    let seq: i64 = row.get(0).map_err(|_| Error::storage())?;
    let subject: i64 = row.get(1).map_err(|_| Error::storage())?;
    if subject == connect_durable::session_journal::SUBJECT_TELEPHONE {
        return Ok(
            crate::voice::journal::event(c, actor, member, seq)?.map(|event| journal::Projection {
                event,
                owner: None,
                runtime_operation: false,
            }),
        );
    }
    if subject == connect_durable::session_journal::SUBJECT_ASSISTANT_LIFECYCLE {
        return Ok(
            crate::assistant_lifecycle::event(c, actor, member, seq)?.map(|event| {
                journal::Projection {
                    event,
                    owner: None,
                    runtime_operation: false,
                }
            }),
        );
    }
    if subject == connect_durable::session_journal::SUBJECT_PROVIDER_EFFECT {
        return Ok(
            crate::transitions::provider_sessions::journal::event(c, actor, member, seq)?.map(
                |event| journal::Projection {
                    event,
                    owner: None,
                    runtime_operation: false,
                },
            ),
        );
    }
    if subject == connect_durable::session_journal::SUBJECT_CONNECTION_PREPARATION {
        return Ok(
            crate::connection_control::preparation::event(c, actor, member, seq)?.map(|event| {
                journal::Projection {
                    event,
                    owner: None,
                    runtime_operation: false,
                }
            }),
        );
    }
    if subject == connect_durable::session_journal::SUBJECT_DEVICE {
        return device_inbox::project(c, actor, member, row);
    }
    let body = row
        .get_ref(2)
        .map_err(|_| Error::storage())?
        .as_blob()
        .map_err(|_| Error::storage())?;
    let observed_ms: i64 = row.get(3).map_err(|_| Error::storage())?;
    if subject == connect_durable::session_journal::SUBJECT_NATIVE_DATA_WRITE {
        return Ok(
            crate::transitions::native_command::writes::event(c, actor, member, body)?.map(
                |event| journal::Projection {
                    event,
                    owner: None,
                    runtime_operation: false,
                },
            ),
        );
    }
    if subject == connect_durable::session_journal::SUBJECT_NATIVE_COMMAND {
        return Ok(
            crate::transitions::native_command::event(c, actor, member, body, true)?.map(|event| {
                journal::Projection {
                    event,
                    owner: None,
                    runtime_operation: false,
                }
            }),
        );
    }
    if subject == connect_durable::session_journal::SUBJECT_PROVIDER_JOB {
        let event =
            crate::messages::journal::providers::discard_event(c, actor, member, seq, body)?;
        return Ok(event.map(|event| journal::Projection {
            event,
            owner: None,
            runtime_operation: false,
        }));
    }
    if matches!(subject, 26 | 27 | 30) {
        let event = crate::membership::journal::event(
            c,
            actor,
            member,
            seq,
            subject,
            body,
            row.get(4).map_err(|_| Error::storage())?,
            observed_ms,
        )?;
        return Ok(event.map(|event| journal::Projection {
            event,
            owner: None,
            runtime_operation: false,
        }));
    }
    if matches!(subject, 21..=23 | 29 | 33) {
        let event = if subject == 33 {
            crate::records::objects::event(c, actor, member, seq)?
        } else if subject == 29 {
            crate::records::mutations::journal::event(c, actor, member, seq)?
        } else if subject == 23 {
            if !actor.permits("artifact_get") {
                return Ok(None);
            }
            crate::artifacts::journal_event(
                c,
                actor,
                member,
                seq,
                body,
                row.get(5).map_err(|_| Error::storage())?,
                observed_ms,
            )?
        } else {
            crate::messages::journal::event(c, actor, member, seq, subject)?
        };
        return Ok(event.map(|event| journal::Projection {
            event,
            owner: None,
            runtime_operation: false,
        }));
    }
    if subject == connect_durable::session_journal::SUBJECT_MOVEMENT {
        let revision = row.get(4).map_err(|_| Error::storage())?;
        return movement_inbox::project(c, actor, member, body, revision, observed_ms);
    }
    if matches!(
        subject,
        connect_durable::session_journal::SUBJECT_NATIVE_ATTEMPT
            | connect_durable::session_journal::SUBJECT_TOPOLOGY_PROGRESS
            | connect_durable::session_journal::SUBJECT_PRIVATE_CONSULTATION
            | connect_durable::session_journal::SUBJECT_NATIVE_CONTROL
    ) {
        return movement_inbox::topology(
            c,
            actor,
            member,
            subject,
            body,
            row.get(4).map_err(|_| Error::storage())?,
            observed_ms,
        );
    }
    let (sid, data, operation_id) = if subject == 6 {
        let Some(crate::RuntimeConversationClose::Closed {
            sequence,
            revision,
            event,
        }) = media.conversation_close(cid)?
        else {
            return Err(Error::new(
                "unavailable",
                "Conversation close publication is in progress",
            ));
        };
        if seq != sequence
            || revision != row.get::<_, u64>(4).map_err(|_| Error::storage())?
            || event.conversation_id != cid
            || event.closed_at != observed_ms / 1000
        {
            return Err(Error::storage());
        }
        (String::new(), JournalData::ConversationClosed(event), None)
    } else {
        let Some(value) =
            media.journal(subject, seq, body, actor, &member.participant_id, epoch)?
        else {
            return Ok(None);
        };
        value
    };
    let projection: i64 = row.get(5).map_err(|_| Error::storage())?;
    if projection == 2 {
        if !matches!(data, JournalData::SessionControl(_))
            || operation_id.is_some()
            || !audience::session_history(c, &actor.identity_id, cid, &sid)?
            || !audience::visible(c, actor, cid, ContentKind::Session, &sid)?
        {
            return Ok(None);
        }
    } else if subject != 6 {
        match audience::require_original(c, actor, cid, ContentKind::Session, &sid) {
            Ok(()) => {}
            Err(e) if e.code == "forbidden" => return Ok(None),
            Err(e) => return Err(e),
        }
    }
    let (kind, view, participant_id) = match &data {
        JournalData::ConversationClosed(_) if subject == 6 => ("conversation_closed", None, None),
        JournalData::SessionControl(v) => ("session_control", Some(v), None),
        JournalData::SessionEnded(v) => (
            if subject == 7 {
                "session_control"
            } else {
                "session_ended"
            },
            Some(&v.session),
            v.by_participant.clone(),
        ),
        JournalData::SessionParticipantJoined(v) => {
            if !crate::connection_control::private_consultation::visible(
                c,
                actor,
                &v.via_connection,
            )? {
                return Ok(None);
            }
            (
                "session_participant_joined",
                Some(&v.session),
                Some(v.participant.participant_id.clone()),
            )
        }
        JournalData::SessionParticipantLeft(v) => (
            "session_participant_left",
            Some(&v.session),
            Some(v.participant_id.clone()),
        ),
        JournalData::SessionStarted(v) => {
            let mut visible = true;
            for connection in &v.active_connections {
                if !crate::connection_control::private_consultation::visible(
                    c,
                    actor,
                    &connection.connid,
                )? {
                    visible = false;
                    break;
                }
            }
            if !visible {
                return Ok(None);
            }
            ("session_started", Some(&v.session), None)
        }
        JournalData::Changed {
            resource_kind,
            resource_id,
        } if resource_kind.as_deref() == Some("session")
            && resource_id.as_deref() == Some(sid.as_str()) =>
        {
            ("session_changed", None, None)
        }
        _ => return Err(Error::storage()),
    };
    let revision = if let Some(v) = view {
        if v.id != sid || v.conversation_id != cid {
            return Err(Error::storage());
        }
        v.revision
    } else {
        row.get(4).map_err(|_| Error::storage())?
    };
    // Keep physical sequence numbers, credential data and other readers'
    // operation IDs out of the public event identifier.
    let source = serde_json::to_vec(&(
        "session-journal-v1",
        cid,
        &sid,
        seq,
        &member.participant_id,
        epoch,
    ))
    .map_err(|_| Error::storage())?;
    let event_id = format!("evt_{}", hex::encode(Sha256::digest(source)));
    let event = JournalEvent {
        source: EventSource {
            kind: if subject == 6 {
                "connect-conversation-lifecycle"
            } else {
                "connect-session-lifecycle"
            }
            .into(),
            correlation_id: correlation(&data, cid, &sid, &event_id).into(),
        },
        event_id,
        cursor: String::new(),
        conversation_id: cid.into(),
        session_id: (subject != 6).then_some(sid),
        participant_id,
        connection_id: None,
        operation_id,
        kind: kind.into(),
        revision,
        observed_at: observed_ms / 1000,
        audience: vec![connect_protocol::messages::MessageRecipient {
            participant_id: member.participant_id.clone(),
            membership_epoch: epoch,
        }],
        data,
    };
    Ok(Some(journal::Projection {
        event,
        owner: None,
        runtime_operation: false,
    }))
}

/// What contracts/gate6-event-writers.json names for each fact. The event
/// already carries every one of these IDs, so this reveals nothing more.
fn correlation<'a>(data: &JournalData, cid: &'a str, sid: &'a str, event: &'a str) -> &'a str {
    match data {
        JournalData::ConversationClosed(_) => cid,
        JournalData::SessionParticipantJoined(_) | JournalData::SessionParticipantLeft(_) => event,
        _ => sid,
    }
}

/// Every journal entry that `context_event` shows this reader, oldest first.
#[cfg(test)]
pub(crate) fn history_for_test(
    c: &Connection,
    actor: &Actor,
    cid: &str,
) -> Result<Vec<JournalEvent>> {
    let member = audience::member(c, &actor.identity_id, cid, true)?;
    let (principal, room, tenant) = device_inbox::delivery_address(c, &actor.identity_id, cid)?;
    let mut entries = c
        .prepare(concat!(
            device_inbox::addressed!(),
            "AND d.projection=1 AND f.subject_kind=7 ORDER BY d.seq"
        ))
        .map_err(|_| Error::storage())?;
    let mut rows = entries
        .query(params![principal, room, member.membership_epoch, tenant])
        .map_err(|_| Error::storage())?;
    let mut shown = Vec::new();
    while let Some(row) = rows.next().map_err(|_| Error::storage())? {
        shown.extend(context_event(c, actor, &member, row)?);
    }
    Ok(shown)
}
