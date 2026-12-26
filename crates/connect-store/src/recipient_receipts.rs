//! Receipt facts use original recipient epochs and current preference/reader ceilings.
use crate::{audience, cursor, Actor, Store};
use connect_protocol::{membership::ContentKind, receipts::*, Error, Outcome, Result};
use rusqlite::{params, Connection, OptionalExtension};

pub(crate) fn preferences(c: &Connection, actor: &Actor, cid: &str) -> Result<ReceiptPreferences> {
    let member = audience::member(c, &actor.identity_id, cid, true)?;
    if let Some((delivery, read)) = crate::messages::journal::preference(c, &member)? {
        return Ok(ReceiptPreferences {
            conversation_id: cid.into(),
            participant_id: member.participant_id,
            membership_epoch: member.membership_epoch,
            delivery,
            read,
        });
    }
    let flags=c.query_row("SELECT delivery,read FROM receipt_preferences WHERE participant_id=?1 AND membership_epoch=?2",params![member.participant_id,member.membership_epoch],|r|Ok((r.get(0)?,r.get(1)?))).optional().map_err(|_|Error::storage())?.unwrap_or((true,false));
    Ok(ReceiptPreferences {
        conversation_id: cid.into(),
        participant_id: member.participant_id,
        membership_epoch: member.membership_epoch,
        delivery: flags.0,
        read: flags.1,
    })
}
/// Shared admission before mutation receipt replay. A read share is insufficient.
pub(crate) fn acknowledge_authority(
    c: &Connection,
    actor: &Actor,
    cid: &str,
    message: &str,
) -> Result<Vec<String>> {
    audience::require_original(c, actor, cid, ContentKind::Message, message)?;
    let member = audience::member(c, &actor.identity_id, cid, true)?;
    if let Some((_, source)) = crate::messages::journal::lookup(c, cid, message)? {
        if source.sender == actor.identity_id {
            return Err(Error::forbidden());
        }
        return Ok(vec![actor.identity_id.clone(), source.sender]);
    }
    let sender:Option<String>=c.query_row("SELECT m.sender FROM messages m JOIN message_audiences a ON a.message_id=m.id WHERE m.id=?1 AND m.conversation_id=?2 AND a.participant_id=?3 AND a.membership_epoch=?4 AND a.purpose='recipient'",params![message,cid,member.participant_id,member.membership_epoch],|r|r.get(0)).optional().map_err(|_|Error::storage())?;
    Ok(vec![
        actor.identity_id.clone(),
        sender.ok_or_else(Error::forbidden)?,
    ])
}

pub(crate) fn page(
    c: &Connection,
    actor: &Actor,
    cid: &str,
    message: &str,
    after: Option<&str>,
    limit: u32,
    store: &Store,
) -> Result<ReceiptPage> {
    audience::require_original(c, actor, cid, ContentKind::Message, message)?;
    crate::conversations::page_limit(limit, store.limits.page_size)?;
    let resource = format!("message-receipts:{cid}:{message}");
    let after = cursor::decode(c, &actor.identity_id, &resource, after)?;
    if let Some(page) =
        crate::messages::journal::receipt_page(c, actor, cid, message, after, limit, &resource)?
    {
        return Ok(page);
    }
    if let Some(page) =
        crate::messages::journal::older_page(c, actor, cid, message, after, limit, &resource)?
    {
        return Ok(page);
    }
    // Filter source audience, current epoch, reader ceiling, self/sender role and
    // current preferences before grouping, paging or returning a cursor.
    let mut statement=c.prepare("WITH allowed AS (
 SELECT f.*,m.conversation_id FROM receipt_facts f JOIN messages m ON m.id=f.message_id
 JOIN participants p ON p.participant_id=f.participant_id AND p.membership_epoch=f.membership_epoch AND p.active=1
 JOIN identities i ON i.id=p.identity_id AND i.revoked=0 AND i.tenant_id=p.tenant_id
 LEFT JOIN receipt_preferences pref ON pref.participant_id=p.participant_id AND pref.membership_epoch=p.membership_epoch
 WHERE m.id=?1 AND m.conversation_id=?2 AND (m.sender=?3 OR p.identity_id=?3)
 AND (p.identity_id=?3 OR EXISTS(SELECT 1 FROM json_each(?4) WHERE value IN(p.identity_id,'*')))
 AND CASE WHEN f.kind='read' THEN COALESCE(pref.read,0) ELSE COALESCE(pref.delivery,1) END=1
 ), groups AS (
 SELECT participant_id,membership_epoch,channel,delivery_id,MIN(sequence) position,MAX(rank) rank FROM allowed GROUP BY participant_id,membership_epoch,channel,delivery_id
 ) SELECT g.position,a.participant_id,a.membership_epoch,a.channel,a.delivery_id,a.kind,a.provenance,a.observed_at
 FROM groups g JOIN allowed a ON a.participant_id=g.participant_id AND a.membership_epoch=g.membership_epoch AND a.channel=g.channel AND a.delivery_id=g.delivery_id AND a.rank=g.rank WHERE g.position>?5 ORDER BY g.position LIMIT ?6").map_err(|_|Error::storage())?;
    let rows = statement
        .query_map(
            params![
                message,
                cid,
                actor.identity_id,
                serde_json::to_string(&actor.scope.recipients).map_err(|_| Error::storage())?,
                after,
                limit
            ],
            |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, u64>(2)?,
                    r.get::<_, String>(3)?,
                    r.get::<_, String>(4)?,
                    r.get::<_, String>(5)?,
                    r.get::<_, String>(6)?,
                    r.get::<_, i64>(7)?,
                ))
            },
        )
        .map_err(|_| Error::storage())?
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(|_| Error::storage())?;
    let mut receipts = vec![];
    let mut next = None;
    let mut bytes = 0;
    for (
        seq,
        participant_id,
        membership_epoch,
        channel,
        delivery_id,
        state,
        provenance,
        observed_at,
    ) in rows
    {
        let state = serde_json::from_value(serde_json::Value::String(state))
            .map_err(|_| Error::storage())?;
        let fact = RecipientReceipt {
            conversation_id: cid.into(),
            message_id: message.into(),
            participant_id,
            membership_epoch,
            channel,
            delivery_id,
            state,
            provenance,
            observed_at,
        };
        let size = serde_json::to_vec(&fact)
            .map_err(|_| Error::storage())?
            .len();
        if bytes + size > connect_protocol::MAX_PAGE_BYTES {
            break;
        }
        bytes += size;
        receipts.push(fact);
        next = Some(cursor::encode(c, &actor.identity_id, &resource, seq)?);
    }
    Ok(ReceiptPage { receipts, next })
}
/// Verified adapter projection can prove delivery even when the job also has an
/// answer and therefore retains the job state `completed`.
pub(crate) fn provider_fact(
    c: &Connection,
    job: &str,
    state: DeliveryState,
    provenance: &str,
) -> Result<()> {
    c.execute("INSERT OR IGNORE INTO message_receipts(message_id,participant_id,membership_epoch,channel,delivery_id,kind,provenance,observed_at) SELECT message_id,participant_id,membership_epoch,'provider',delivery_id,?2,?4,?3 FROM message_receipts WHERE channel='provider' AND delivery_id=?1 ORDER BY sequence LIMIT 1",params![job,state.as_str(),crate::now(),provenance]).map_err(|_|Error::storage())?;
    Ok(())
}
