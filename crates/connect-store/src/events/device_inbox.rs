//! The operation and lifetime have independent addresses and privileges.
//! The original remains a private join key, never a public event field.
use super::*;
use crate::runtime_journal::{device::Lifetime, offer};
use connect_durable::device_ledger;
use connect_protocol::membership::{ContentKind, MemberView};

// Cursor paging binds to the same original validated by the lifetime fold.
// Resolve only device rows, by the integer primary key of their admission.
macro_rules! addressed {
    () => {
        "SELECT f.seq,f.subject_kind,f.body,f.occurred_ms,f.revision,d.projection,
          d.recipient_k,f.original_seq,f.actor_k,
          CASE WHEN f.subject_kind=13 THEN (
            SELECT o.mutation_id FROM durable_journal_facts o
            WHERE o.seq=f.original_seq AND o.original_seq=o.seq AND o.kind=2
              AND o.format_version=1 AND f.format_version=1 AND o.terminal=0
              AND length(o.digest)=32 AND o.seq<=f.seq AND o.tenant_k=f.tenant_k
              AND o.subject_kind=f.subject_kind AND o.subject_k=f.subject_k
              AND o.actor_k=f.actor_k AND o.conversation_k=f.conversation_k
              AND o.session_k IS f.session_k) END
         FROM durable_journal_deliveries d INDEXED BY journal_inbox
         CROSS JOIN durable_journal_facts f ON f.seq=d.seq AND f.tenant_k=?4
           AND f.conversation_k=?2
         WHERE d.recipient_k=?1 AND d.membership_epoch=?3 "
    };
}
pub(crate) use addressed;

/// Resolve both sides of the address through the admitted directories
/// before seeking the recipient index. Never accept numeric IDs from a peer.
pub(crate) fn delivery_address(c: &Connection, who: &str, cid: &str) -> Result<(i64, i64, i64)> {
    let room = crate::membership::journal::room(c, cid)?;
    let (tenant, principal) = crate::identity::directory::keys(c, who, &room.tenant)?;
    Ok((principal, room.key, tenant))
}

pub(super) fn project(
    c: &Connection,
    actor: &Actor,
    member: &MemberView,
    row: &rusqlite::Row<'_>,
) -> Result<Option<journal::Projection>> {
    let storage = |_: rusqlite::Error| Error::storage();
    let body = row
        .get_ref(2)
        .map_err(storage)?
        .as_blob()
        .map_err(|_| Error::storage())?;
    let observed_ms: i64 = row.get(3).map_err(storage)?;
    let operation_revision: u64 = row.get(4).map_err(storage)?;
    let projection: i64 = row.get(5).map_err(storage)?;
    let recipient: i64 = row.get(6).map_err(storage)?;
    let original: i64 = row.get(7).map_err(storage)?;
    let owner: i64 = row.get(8).map_err(storage)?;
    let mutation: String = row.get(9).map_err(storage)?;
    if !member.active || member.identity_id != actor.identity_id {
        return Ok(None);
    }
    let event = device_ledger::projection(body, recipient)
        .map_err(|_| Error::storage())?
        .ok_or_else(Error::storage)?;
    if event.recipient != member.identity_id
        || event.participant != member.participant_id
        || event.epoch != member.membership_epoch
        || event.conversation_id != member.conversation_id
    {
        return Ok(None);
    }
    // The fact revision belongs to the operation. Its accompanying
    // connection observation has its own revision stream.
    let revision = event.revision;
    if original <= 0
        || match projection {
            1 => revision != operation_revision,
            2 => operation_revision < 3 || !matches!(revision, 1 | 2),
            _ => true,
        }
    {
        return Err(Error::storage());
    }
    let cid = &event.conversation_id;
    let source: EventSource =
        serde_json::from_str(&event.source_json).map_err(|_| Error::storage())?;
    let (issuer, session, connection, participant, operation, data) = match projection {
        1 if recipient == owner
            && matches!(
                event.kind.as_str(),
                "operation_accepted" | "operation_updated"
            ) =>
        {
            let data: serde_json::Value =
                serde_json::from_str(&event.data_json).map_err(|_| Error::storage())?;
            if source.kind != "operation-ledger"
                || source.correlation_id != mutation
                || data["operation_id"] != mutation
                || (event.kind == "operation_accepted") != (data["state"] == "accepted")
                || data["record_id"]
                    .as_str()
                    .is_none_or(|record| event.event_id != format!("rt-{record}-{revision}-0"))
            {
                return Err(Error::storage());
            }
            if !offer::visible_at(
                c,
                actor,
                cid,
                &event.participant,
                event.epoch,
                &data,
                Some(original),
            )? {
                return Ok(None);
            }
            let text = |field: &str| {
                data[field]
                    .as_str()
                    .map(str::to_owned)
                    .ok_or_else(Error::storage)
            };
            let (_, payload) = journal::runtime_payload(&data)?;
            (
                None,
                text("session_id")?,
                text("connection_id")?,
                None,
                Some(mutation),
                payload,
            )
        }
        2 if matches!(
            event.kind.as_str(),
            "connection_ready" | "connection_retired"
        ) =>
        {
            let details: Lifetime =
                serde_json::from_str(&event.data_json).map_err(|_| Error::storage())?;
            if !details.matches(&event.kind, revision)
                || source.kind != "connect-native-runtime"
                || source.correlation_id != details.connection_id
                || (details.identity_id == member.identity_id) != (recipient == owner)
                || details.operation_id.as_deref()
                    != (recipient == owner).then_some(mutation.as_str())
            {
                return Err(Error::storage());
            }
            if !authorized(
                c,
                actor,
                member,
                owner,
                &details.identity_id,
                &details.connection,
            )? {
                return Ok(None);
            }
            let payload = if event.kind == "connection_ready" {
                JournalData::ConnectionReady(details.connection)
            } else {
                JournalData::ConnectionRetired(details.connection)
            };
            (
                Some(details.identity_id),
                details.session_id,
                details.connection_id,
                Some(details.participant_id),
                details.operation_id,
                payload,
            )
        }
        _ => return Err(Error::storage()),
    };
    if !crate::connection_control::private_consultation::visible(c, actor, &connection)? {
        return Ok(None);
    }
    Ok(Some(journal::Projection {
        owner: issuer,
        runtime_operation: projection == 1,
        event: JournalEvent {
            event_id: event.event_id,
            cursor: String::new(),
            conversation_id: event.conversation_id,
            session_id: Some(session),
            connection_id: Some(connection),
            participant_id: participant,
            operation_id: operation,
            kind: event.kind,
            revision,
            source,
            observed_at: observed_ms / 1000,
            audience: vec![connect_protocol::messages::MessageRecipient {
                participant_id: event.participant,
                membership_epoch: event.epoch,
            }],
            data,
        },
    }))
}

pub(super) fn authorized(
    c: &Connection,
    actor: &Actor,
    member: &MemberView,
    owner: i64,
    issuer: &str,
    v: &ConnectionState,
) -> Result<bool> {
    if !member.active
        || member.identity_id != actor.identity_id
        || !actor.permits("session_get")
        || !actor.permits_recipient(issuer)
    {
        return Ok(false);
    }
    let cid = &member.conversation_id;
    let sid = &v.session_id;
    // A guest can issue the offer. The Session's original owner, the guest
    // and the reader's exact appearance must all still authorize disclosure.
    if !audience::session_runtime(c)?.memberships.matches_original(
        cid,
        sid,
        &[
            (
                &member.participant_id,
                member.membership_epoch,
                &actor.identity_id,
            ),
            (&v.participant_id, v.membership_epoch, issuer),
        ],
    )? || !audience::visible(c, actor, cid, ContentKind::Session, sid)?
    {
        return Ok(false);
    }
    publications::endpoint_visible(c, actor, cid, v, Some((issuer, owner)))
}
