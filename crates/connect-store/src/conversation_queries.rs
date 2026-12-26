//! Read-only conversation queries kept separate from the mutation dispatcher.

use crate::{
    conversations::{authorized_conversation, page_limit},
    cursor, Actor,
};
use connect_protocol::{Error, Event, Identity, Outcome, Result};
use rusqlite::{params, Connection, OptionalExtension};

pub(crate) fn resolve(connection: &Connection, actor: &Actor, address: &str) -> Result<Outcome> {
    resolve_identity(connection, actor, address).map(Outcome::Identity)
}

pub(crate) fn resolve_identity(
    connection: &Connection,
    actor: &Actor,
    address: &str,
) -> Result<Identity> {
    let alias = address
        .strip_prefix("connect:")
        .and_then(|value| value.strip_suffix("@local"))
        .ok_or_else(|| invalid("Use connect:alias@local"))?;
    if let Some(owner) = crate::authority_facts::active_owner(connection) {
        if let Some(directory) = owner.identities.get() {
            crate::authority_facts::used_process_state();
            if !owner.current() {
                return Err(Error::forbidden());
            }
            let target = directory.resolve(&actor.identity_id, alias)?;
            if !actor.permits_recipient(&target.id) {
                return Err(Error::forbidden());
            }
            return Ok(target);
        }
    }
    let (id, alias, capabilities): (String, String, String) = connection
        .query_row(
            "SELECT target.id,target.alias,target.capabilities FROM identities target JOIN identities owner ON owner.tenant_id=target.tenant_id WHERE target.alias=?1 AND owner.id=?2 AND target.revoked=0 AND owner.revoked=0",
            params![alias,actor.identity_id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()
        .map_err(|_| Error::storage())?
        .ok_or_else(Error::forbidden)?;
    if !actor.permits_recipient(&id) {
        return Err(Error::forbidden());
    }
    Ok(Identity {
        id,
        alias,
        capabilities: serde_json::from_str(&capabilities).map_err(|_| Error::storage())?,
    })
}

pub(crate) fn history(
    connection: &Connection,
    actor: &Actor,
    conversation_id: &str,
    after: Option<&str>,
    limit: u32,
    maximum_page_size: u32,
) -> Result<Outcome> {
    history_query(
        connection,
        actor,
        conversation_id,
        &connect_protocol::messages::HistoryQuery {
            cursor: after.map(str::to_owned),
            limit: Some(limit),
            ..Default::default()
        },
        maximum_page_size,
    )
}

pub(crate) fn history_query(
    connection: &Connection,
    actor: &Actor,
    conversation_id: &str,
    query: &connect_protocol::messages::HistoryQuery,
    maximum_page_size: u32,
) -> Result<Outcome> {
    let after = query.cursor.as_deref();
    let limit = query.limit.unwrap_or(maximum_page_size.min(100));
    if query.since.zip(query.until).is_some_and(|(a, b)| a > b) {
        return Err(invalid("Invalid history interval"));
    }
    authorized_conversation(connection, actor, conversation_id)?;
    page_limit(limit, maximum_page_size)?;
    let mut after = cursor::decode(
        connection,
        &actor.identity_id,
        &format!("history:{conversation_id}"),
        after,
    )?;
    if let Some(id) = &query.since_msg_id {
        crate::audience::require(
            connection,
            actor,
            conversation_id,
            connect_protocol::membership::ContentKind::Message,
            id,
        )?;
        after = after.max(crate::messages::journal::since_rank(
            connection,
            conversation_id,
            id,
        )?);
    }
    let bounds = crate::messages::journal::history_bounds(connection, conversation_id, after)?;
    if after > bounds.maximum {
        return Err(invalid("Cursor is newer than this state snapshot"));
    }

    let ordered = if let Some(page) = crate::messages::journal::history(
        connection,
        actor,
        conversation_id,
        query,
        after,
        bounds.prefix_after,
        limit as usize,
    )? {
        page
    } else {
        let mut statement = connection
            .prepare(
                "SELECT m.sequence,m.id FROM messages m JOIN content_audiences a ON a.kind='message' AND a.id=m.id AND a.conversation_id=m.conversation_id JOIN participants p ON p.participant_id=a.participant_id AND p.membership_epoch=a.membership_epoch AND p.active=1 JOIN identities sender ON sender.id=m.sender AND sender.tenant_id=p.tenant_id WHERE m.conversation_id=?1 AND m.sequence>?2 AND p.identity_id=?4 AND (m.sender=?4 OR EXISTS(SELECT 1 FROM json_each(?5) WHERE value IN (m.sender,'*'))) AND (?6 IS NULL OR m.accepted_at>=?6) AND (?7 IS NULL OR m.accepted_at<=?7) ORDER BY m.sequence LIMIT ?3",
            )
            .map_err(|_| Error::storage())?;
        let rows = statement
            .query_map(
                params![
                    conversation_id,
                    after,
                    limit,
                    actor.identity_id,
                    serde_json::to_string(&actor.scope.recipients).map_err(|_| Error::storage())?,
                    query.since,
                    query.until
                ],
                |row| Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?)),
            )
            .map_err(|_| Error::storage())?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(|_| Error::storage())?;
        rows
    };
    // Avoid projecting the remainder of a full page. Stored attachment
    // references are summaries and must remain discoverable.
    let mut bounded = Vec::new();
    let mut bytes = 0;
    for (rank, id) in ordered {
        let message =
            crate::messages::project(connection, actor, conversation_id, &id, None, None)?;
        let row_bytes = serde_json::to_vec(&message)
            .map_err(|_| Error::storage())?
            .len();
        if bytes + row_bytes > connect_protocol::MAX_PAGE_BYTES {
            break;
        }
        bytes += row_bytes;
        bounded.push((rank, message));
    }
    let next = bounded
        .last()
        .map(|(sequence, _)| {
            cursor::encode(
                connection,
                &actor.identity_id,
                &format!("history:{conversation_id}"),
                *sequence,
            )
        })
        .transpose()?;
    Ok(Outcome::History {
        messages: bounded.into_iter().map(|(_, message)| message).collect(),
        next,
    })
}

pub(crate) fn inbox(
    connection: &Connection,
    actor: &Actor,
    after: Option<&str>,
    limit: u32,
    wait_ms: u32,
    maximum_page_size: u32,
    maximum_wait_ms: u32,
) -> Result<Outcome> {
    page_limit(limit, maximum_page_size)?;
    if wait_ms > maximum_wait_ms {
        return Err(invalid("Inbox wait exceeds configured limit"));
    }
    let after_sequence = cursor::decode(connection, &actor.identity_id, "inbox", after)?;
    let installed = crate::voice::journal::installed(connection).is_some();
    let (maximum, prefix, ordinary_end): (i64, i64, i64) = if installed {
        let cut = crate::events::order::cut(connection, after_sequence)?;
        (
            cut.ordinary
                .checked_add(cut.sessions)
                .ok_or_else(Error::storage)?,
            cut.session_prefix,
            cut.ordinary,
        )
    } else {
        let end = connection
            .query_row("SELECT COALESCE(MAX(sequence),0) FROM journal", [], |r| {
                r.get(0)
            })
            .map_err(|_| Error::storage())?;
        (end, 0, end)
    };
    if after_sequence > maximum {
        return Err(invalid("Cursor is newer than this state snapshot"));
    }

    // The cut counts every ordinary allocation (including conflicts).
    // With no remaining slot, avoid opening the historical visibility view.
    let ordinary_after = after_sequence
        .checked_sub(prefix)
        .ok_or_else(Error::storage)?;
    enum Source<T> {
        OrdinaryOrCall(T),
        Message(i64),
        HiddenReceipt,
    }
    let mut rows = Vec::new();
    // The rank where a stream reached its scan bound. Nothing later may join
    // this page, or the cursor would pass events that were never looked at.
    let mut stop: Option<i64> = None;
    if installed {
        let deliveries = crate::voice::journal::inbox(connection, actor, prefix, limit as usize)?;
        if !deliveries.is_empty() {
            // The typed telephone directory owns the authenticated event
            // and recipient address. The rank index supplies only its order.
            for (seq, id, call) in deliveries {
                let rank = crate::events::order::session_rank(connection, seq)?;
                rows.push((
                    rank,
                    Source::OrdinaryOrCall((
                        id,
                        call.conversation_id.clone(),
                        "call_state".into(),
                        None,
                        Some(serde_json::to_string(&call).map_err(|_| Error::storage())?),
                        None,
                        None,
                        None,
                    )),
                ));
            }
        }
        let found =
            crate::messages::journal::inbox_positions(connection, actor, prefix, limit as usize)?;
        for (seq, hidden) in found.positions {
            let rank = crate::events::order::session_rank(connection, seq)?;
            let source = if hidden {
                Source::HiddenReceipt
            } else {
                Source::Message(seq)
            };
            rows.push((rank, source));
            if found.stopped {
                stop = Some(rank);
            }
        }
    }
    // The next ordinary allocation is a lower bound even when a conflicting
    // ID consumed a slot. Count only addressed candidates strictly before
    // that boundary. As on a merged page, a candidate outside the reader's
    // scope consumes its position and advances the caller's cursor without
    // revealing content. A receipt hidden by a preference or by the reader's
    // recipient ceiling takes no slot: the read goes on past it, up to a fixed
    // scan bound, and the cursor still advances.
    let ordinary_limit = if ordinary_after >= ordinary_end {
        0
    } else if rows.is_empty() {
        limit as usize
    } else {
        let first = crate::events::order::ordinary_rank(connection, ordinary_after + 1)?;
        if stop.is_some_and(|rank| rank < first) {
            0
        } else {
            let earlier = rows
                .iter()
                .filter(|(rank, source)| *rank < first && !matches!(source, Source::HiddenReceipt))
                .count();
            (limit as usize).saturating_sub(earlier)
        }
    };
    // The mounted caller holds its generation across this read. Open a
    // deferred snapshot only when historical authorization and projection
    // need it. An enclosing task or standalone transaction owns its own cut.
    let snapshot = if installed && ordinary_limit > 0 && connection.is_autocommit() {
        Some(
            connection
                .unchecked_transaction()
                .map_err(|_| Error::storage())?,
        )
    } else {
        None
    };
    if ordinary_limit > 0 {
        let mut statement = connection
        .prepare(&format!(
            "SELECT sequence,id,conversation_id,kind,message_id,call_json,session_json,artifact_json,data_json FROM visible_journal WHERE recipient=?1 AND sequence>?2 AND (source_owner IS NULL OR source_owner=?1 OR EXISTS(SELECT 1 FROM json_each(?4) WHERE value IN (source_owner,'*'))) AND {} ORDER BY sequence LIMIT ?3", crate::audience::journal_scope(4)
        ))
        .map_err(|_| Error::storage())?;
        let ordinary = statement
            .query_map(
                params![
                    actor.identity_id,
                    ordinary_after,
                    ordinary_limit + crate::messages::journal::HIDDEN_RECEIPT_SCAN,
                    serde_json::to_string(&actor.scope.recipients).map_err(|_| Error::storage())?
                ],
                |row| {
                    Ok((
                        row.get::<_, i64>(0)?,
                        Source::OrdinaryOrCall((
                            row.get::<_, String>(1)?,
                            row.get::<_, String>(2)?,
                            row.get::<_, String>(3)?,
                            row.get::<_, Option<String>>(4)?,
                            row.get::<_, Option<String>>(5)?,
                            row.get::<_, Option<String>>(6)?,
                            row.get::<_, Option<String>>(7)?,
                            row.get::<_, Option<String>>(8)?,
                        )),
                    ))
                },
            )
            .map_err(|_| Error::storage())?;
        let (mut slots, mut hidden) = (0, 0);
        for row in ordinary {
            let (sequence, mut event) = row.map_err(|_| Error::storage())?;
            if let Source::OrdinaryOrCall((_, conversation, .., data)) = &event {
                if hidden_receipt(connection, actor, conversation, data.as_deref())? {
                    event = Source::HiddenReceipt;
                }
            }
            let rank = if installed {
                crate::events::order::ordinary_rank(connection, sequence)?
            } else {
                sequence
            };
            if matches!(event, Source::HiddenReceipt) {
                hidden += 1;
            } else {
                slots += 1;
            }
            rows.push((rank, event));
            if slots == ordinary_limit {
                break;
            }
            if hidden == crate::messages::journal::HIDDEN_RECEIPT_SCAN {
                stop = Some(stop.map_or(rank, |other| other.min(rank)));
                break;
            }
        }
    }
    if installed {
        rows.sort_unstable_by_key(|v| v.0);
        if let Some(stop) = stop {
            rows.retain(|(rank, _)| *rank <= stop);
        }
        let mut slots = 0;
        rows.retain(|(_, source)| {
            let open = slots < limit;
            slots += u32::from(!matches!(source, Source::HiddenReceipt));
            open
        });
    }
    let mut events = Vec::new();
    let mut next = after.map(str::to_owned);
    let mut bytes = 0;
    for (sequence, source) in rows {
        let token = cursor::encode(connection, &actor.identity_id, "inbox", sequence)?;
        let event = match source {
            Source::HiddenReceipt => {
                next = Some(token);
                continue;
            }
            Source::Message(seq) => {
                let Some(mut event) =
                    crate::messages::journal::inbox_event(connection, actor, seq)?
                else {
                    next = Some(token);
                    continue;
                };
                event.cursor = token;
                event
            }
            Source::OrdinaryOrCall((
                id,
                conversation_id,
                kind,
                message_id,
                call,
                session,
                artifact,
                data,
            )) => {
                match authorized_conversation(connection, actor, &conversation_id) {
                    Ok(_) => {}
                    Err(error) if error.code == "forbidden" => {
                        next = Some(token);
                        continue;
                    }
                    Err(error) => return Err(error),
                }
                let source_id = |raw: &Option<String>| -> Result<Option<String>> {
                    raw.as_ref()
                        .map(|s| {
                            serde_json::from_str::<serde_json::Value>(s)
                                .map_err(|_| Error::storage())
                                .map(|v| v.get("id").and_then(|v| v.as_str()).map(str::to_owned))
                        })
                        .transpose()
                        .map(Option::flatten)
                };
                if !crate::audience::event_visible(
                    connection,
                    actor,
                    &conversation_id,
                    message_id.as_deref(),
                    source_id(&session)?.as_deref(),
                    source_id(&artifact)?.as_deref(),
                    source_id(&call)?.as_deref(),
                )? {
                    next = Some(token);
                    continue;
                }
                let message = message_id
                    .map(|id| {
                        crate::messages::project(
                            connection,
                            actor,
                            &conversation_id,
                            &id,
                            None,
                            None,
                        )
                    })
                    .transpose()?;
                Event {
                    id,
                    kind,
                    conversation_id,
                    message,
                    cursor: token,
                    call: decode_optional(call)?,
                    session: decode_optional(session)?,
                    artifact: decode_optional(artifact)?,
                    receipt: data
                        .map(|v| {
                            serde_json::from_str::<serde_json::Value>(&v)
                                .map_err(|_| Error::storage())
                        })
                        .transpose()?
                        .and_then(|v| v.get("receipt").cloned())
                        .map(serde_json::from_value)
                        .transpose()
                        .map_err(|_| Error::storage())?,
                }
            }
        };
        let event_bytes = serde_json::to_vec(&event)
            .map_err(|_| Error::storage())?
            .len();
        if bytes + event_bytes > connect_protocol::MAX_PAGE_BYTES {
            break;
        }
        bytes += event_bytes;
        next = Some(event.cursor.clone());
        events.push(event);
    }
    if let Some(snapshot) = snapshot {
        snapshot.commit().map_err(|_| Error::storage())?;
    }
    Ok(Outcome::Inbox {
        events,
        cursor: next,
    })
}

/// Whether this ordinary row is a receipt that the reader may not see now.
fn hidden_receipt(
    connection: &Connection,
    actor: &Actor,
    conversation: &str,
    data: Option<&str>,
) -> Result<bool> {
    let Some(raw) = data else {
        return Ok(false);
    };
    let envelope: serde_json::Value = serde_json::from_str(raw).map_err(|_| Error::storage())?;
    let Some(value) = envelope.get("receipt").filter(|v| !v.is_null()) else {
        return Ok(false);
    };
    match authorized_conversation(connection, actor, conversation) {
        Ok(_) => {}
        Err(error) if error.code == "forbidden" => return Ok(true),
        Err(error) => return Err(error),
    }
    let report = serde_json::from_value(value.clone()).map_err(|_| Error::storage())?;
    Ok(!crate::messages::journal::report_allowed(
        connection, actor, &report,
    )?)
}

fn decode_optional<T: serde::de::DeserializeOwned>(value: Option<String>) -> Result<Option<T>> {
    value
        .map(|encoded| serde_json::from_str(&encoded).map_err(|_| Error::storage()))
        .transpose()
}

fn invalid(message: &str) -> Error {
    Error::new("invalid-request", message)
}
