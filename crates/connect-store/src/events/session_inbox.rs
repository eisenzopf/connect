//! Public history reads the original deliveries. This path never mirrors
//! Session mutations into the per-recipient Store journal.
use super::*;
use connect_protocol::membership::ContentKind;

pub(super) fn high_watermark(c: &Connection) -> Result<i64> {
    // Standalone Store installations have no Session host or journal.
    let Some(owner) = crate::authority_facts::active_owner(c) else {
        return Ok(0);
    };
    if owner.session_media.get().is_none() {
        return Ok(0);
    }
    c.query_row(
        "SELECT coalesce(max(seq),0) FROM durable_journal_facts",
        [],
        |r| r.get(0),
    )
    .map_err(|_| Error::storage())
}

pub(super) fn events(
    c: &Connection,
    actor: &Actor,
    cid: &str,
    epoch: u64,
    after: i64,
    maximum: i64,
    size: usize,
) -> Result<Vec<(i64, JournalEvent)>> {
    if after >= maximum || !actor.permits("session_get") {
        return Ok(Vec::new());
    }
    let owner = crate::authority_facts::active_owner(c).ok_or_else(Error::storage)?;
    let media = owner
        .session_media
        .get()
        .and_then(std::sync::Weak::upgrade)
        .ok_or_else(Error::storage)?;
    if !media.snapshot_ready(cid) {
        return Err(Error::new(
            "unavailable",
            "Session publication is in progress",
        ));
    }
    let member = audience::member(c, &actor.identity_id, cid, true)?;
    if member.membership_epoch != epoch {
        return Err(Error::forbidden());
    }
    // Both numeric keys are installation-issued. Bind the public conversation,
    // actual tenant, authenticated principal and captured appearance together.
    let mut q = c
        .prepare_cached(
            "SELECT f.seq,f.subject_kind,f.body,f.occurred_ms,f.revision,d.projection
         FROM identities i JOIN conversations c ON c.tenant_id=i.tenant_id
         JOIN durable_journal_deliveries d ON d.recipient_k=i.durable_principal_k
         JOIN durable_journal_facts f ON f.seq=d.seq AND f.tenant_k=i.durable_tenant_k
           AND f.conversation_k=c.conversation_k
         WHERE i.id=?1 AND c.id=?2 AND d.membership_epoch=?3 AND (d.projection=1 OR (d.projection=2 AND f.subject_kind=7))
           AND d.seq>?4 AND d.seq<=?5 AND f.subject_kind IN (7,8)
         ORDER BY d.seq",
        )
        .map_err(|_| Error::storage())?;
    let mut rows = q
        .query(params![actor.identity_id, cid, epoch, after, maximum])
        .map_err(|_| Error::storage())?;
    let mut result = Vec::new();
    let mut bytes = 0;
    while let Some(row) = rows.next().map_err(|_| Error::storage())? {
        let seq: i64 = row.get(0).map_err(|_| Error::storage())?;
        let subject: i64 = row.get(1).map_err(|_| Error::storage())?;
        let body = row
            .get_ref(2)
            .map_err(|_| Error::storage())?
            .as_blob()
            .map_err(|_| Error::storage())?;
        let observed_ms: i64 = row.get(3).map_err(|_| Error::storage())?;
        let Some((sid, data, operation_id)) =
            media.journal(subject, seq, body, actor, &member.participant_id, epoch)?
        else {
            continue;
        };
        let projection: i64 = row.get(5).map_err(|_| Error::storage())?;
        if projection == 2 {
            if !matches!(data, JournalData::SessionControl(_))
                || operation_id.is_some()
                || !audience::session_history(c, &actor.identity_id, cid, &sid)?
                || !audience::visible(c, actor, cid, ContentKind::Session, &sid)?
            {
                continue;
            }
        } else {
            match audience::require_original(c, actor, cid, ContentKind::Session, &sid) {
                Ok(()) => {}
                Err(e) if e.code == "forbidden" => continue,
                Err(e) => return Err(e),
            }
        }
        let (kind, view, participant_id) = match &data {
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
                    continue;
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
                    continue;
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
                kind: "connect-session-lifecycle".into(),
                correlation_id: event_id.clone(),
            },
            event_id,
            cursor: String::new(),
            conversation_id: cid.into(),
            session_id: Some(sid),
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
        bytes += serde_json::to_vec(&event)
            .map_err(|_| Error::storage())?
            .len();
        result.push((seq, event));
        if result.len() > size || bytes > connect_protocol::MAX_PAGE_BYTES {
            break;
        }
    }
    Ok(result)
}
