//! Fold the sealed pre-installation prefix once. Keep original read access
//! distinct from the exact sender and recipient addresses for new receipts.
//! Neither proves delivery, a signed send, nor any current grant.
use super::*;

pub(super) struct Imported {
    pub(super) sequence: i64,
    pub(super) value: Message,
    originals: Vec<Original>,
}

struct Original {
    who: String,
    recipient: MessageRecipient,
    purpose: Purpose,
    principal: Option<i64>,
}

#[derive(PartialEq, Eq)]
enum Purpose {
    Sender,
    Recipient,
    Resource,
}

impl Original {
    fn address(&self) -> Result<Address> {
        Ok(Address {
            identity: self.who.clone(),
            principal: self.principal.ok_or_else(Error::storage)?,
            participant: self.recipient.participant_id.clone(),
            epoch: self.recipient.membership_epoch,
        })
    }
}

impl Imported {
    // A resource audience alone can never produce delivery evidence.
    // Bind the exact original sender even if its current epoch has changed.
    pub(super) fn receipt_pair(&self, member: &MemberView) -> Result<(Address, Address)> {
        let mut senders = self
            .originals
            .iter()
            .filter(|a| a.purpose == Purpose::Sender);
        let sender = senders.next().ok_or_else(Error::forbidden)?;
        if sender.who != self.value.sender || senders.next().is_some() {
            return Err(Error::forbidden());
        }
        let mut recipients = self.originals.iter().filter(|a| {
            a.purpose == Purpose::Recipient
                && a.recipient.participant_id == member.participant_id
                && a.recipient.membership_epoch == member.membership_epoch
        });
        let reporter = recipients.next().ok_or_else(Error::forbidden)?;
        if reporter.who != member.identity_id || recipients.next().is_some() {
            return Err(Error::forbidden());
        }
        Ok((sender.address()?, reporter.address()?))
    }

    pub(super) fn matches(&self, member: &MemberView) -> bool {
        member.active
            && self.value.conversation_id == member.conversation_id
            && self.originals.iter().any(|a| {
                a.who == member.identity_id
                    && a.recipient.participant_id == member.participant_id
                    && a.recipient.membership_epoch == member.membership_epoch
            })
    }
    pub(super) fn message(&self) -> Message {
        let mut value = self.value.clone();
        value.audience = self
            .originals
            .iter()
            .filter(|a| a.purpose != Purpose::Resource)
            .map(|a| a.recipient.clone())
            .collect();
        value
    }
}

impl State {
    pub(super) fn restore_history(&mut self, c: &Connection) -> Result<()> {
        // Do not silently drop a name on a malformed owner or tenant link.
        let mut query = c
            .prepare(
                "SELECT m.id,m.conversation_id,m.sender,m.body,m.sender_participant_id,
                    m.content_type,m.body_encoding,m.label,m.in_reply_to_msg_id,m.accepted_at,
                    m.sequence,i.id,r.owner_id
             FROM main.messages m
             LEFT JOIN main.conversations v ON v.id=m.conversation_id
             LEFT JOIN main.identities i ON i.id=m.sender AND i.tenant_id=v.tenant_id
                AND (m.sender_participant_id IS NULL OR EXISTS (
                    SELECT 1 FROM main.participants sender
                    WHERE sender.conversation_id=m.conversation_id
                    AND sender.participant_id=m.sender_participant_id
                    AND sender.identity_id=i.id AND sender.tenant_id=i.tenant_id))
             LEFT JOIN main.audience_resources r ON r.kind='message' AND r.id=m.id
                AND r.conversation_id=m.conversation_id",
            )
            .map_err(storage)?;
        let mut rows = query.query([]).map_err(storage)?;
        while let Some(row) = rows.next().map_err(storage)? {
            let value = super::super::stored_message(row).map_err(storage)?;
            let sequence: i64 = row.get(10).map_err(storage)?;
            if sequence <= 0 {
                return Err(Error::storage());
            }
            self.historical_high = self.historical_high.max(sequence);
            // Retained bytes without an audience resource still occupy
            // their original name and sequence. They convey no read grant.
            let Some(owner) = row.get::<_, Option<String>>(12).map_err(storage)? else {
                if !self.unaddressed.insert(value.id) {
                    return Err(Error::storage());
                }
                continue;
            };
            if row.get::<_, String>(11).map_err(storage)? != value.sender || owner != value.sender {
                return Err(Error::storage());
            }
            let cid = &value.conversation_id;
            let last = self.last_activity.entry(cid.clone()).or_default();
            *last = (*last).max(value.accepted_at.unwrap_or_default());
            if self
                .historical_rooms
                .entry(cid.clone())
                .or_default()
                .insert(sequence, value.id.clone())
                .is_some()
                || self
                    .historical
                    .insert(
                        value.id.clone(),
                        Imported {
                            sequence,
                            value,
                            originals: Vec::new(),
                        },
                    )
                    .is_some()
            {
                return Err(Error::storage());
            }
        }
        if self.historical.is_empty() {
            return Ok(());
        }
        // The original read ceiling includes resource audiences. Only the
        // actual address list is exposed in the returned Message. Never
        // freeze history shares, active flags, or a participant's new epoch.
        let mut query = c
            .prepare(
                "SELECT a.mid,a.cid,a.pid,a.epoch,p.identity_id,a.purpose,i.durable_principal_k
             FROM (
                SELECT message_id mid,conversation_id cid,participant_id pid,
                    membership_epoch epoch,purpose FROM main.message_audiences
                UNION ALL
                SELECT id,conversation_id,participant_id,membership_epoch,NULL
                    FROM main.resource_audiences WHERE kind='message'
             ) a
             LEFT JOIN main.conversations v ON v.id=a.cid
             LEFT JOIN main.participants p ON p.conversation_id=a.cid AND p.participant_id=a.pid
                AND p.tenant_id=v.tenant_id
             LEFT JOIN identities i ON i.id=p.identity_id AND i.tenant_id=p.tenant_id
             ORDER BY a.mid,a.pid,a.epoch",
            )
            .map_err(storage)?;
        let mut rows = query.query([]).map_err(storage)?;
        while let Some(row) = rows.next().map_err(storage)? {
            let original = self.imported_mut(row)?;
            original.originals.push(Original {
                who: row.get(4).map_err(storage)?,
                recipient: MessageRecipient {
                    participant_id: row.get(2).map_err(storage)?,
                    membership_epoch: row.get(3).map_err(storage)?,
                },
                purpose: match row.get::<_, Option<String>>(5).map_err(storage)?.as_deref() {
                    Some("sender") => Purpose::Sender,
                    Some("recipient") => Purpose::Recipient,
                    None => Purpose::Resource,
                    _ => return Err(Error::storage()),
                },
                // Resolve through the same directory view as recovery. A journaled
                // assignment may have no principal in main.identities.
                principal: row.get(6).map_err(storage)?,
            });
        }
        let mut query = c
            .prepare(
                "SELECT message_id,conversation_id,artifact_id,content_type,size_bytes
             FROM main.message_attachments ORDER BY message_id,artifact_id",
            )
            .map_err(storage)?;
        let mut rows = query.query([]).map_err(storage)?;
        while let Some(row) = rows.next().map_err(storage)? {
            self.imported_mut(row)?
                .value
                .attachments
                .push(AttachmentRef {
                    id: row.get(2).map_err(storage)?,
                    content_type: row.get(3).map_err(storage)?,
                    size_bytes: row.get(4).map_err(storage)?,
                });
        }
        Ok(())
    }

    fn imported_mut(&mut self, row: &rusqlite::Row<'_>) -> Result<&mut Imported> {
        let id: String = row.get(0).map_err(storage)?;
        let cid: String = row.get(1).map_err(storage)?;
        self.historical
            .get_mut(&id)
            .filter(|item| item.value.conversation_id == cid)
            .ok_or_else(Error::storage)
    }
}

/// Resolve a read without treating a pre-installation message as a local
/// command. A mounted miss is final.
pub(crate) fn read_message(c: &Connection, cid: &str, id: &str) -> Result<Option<Message>> {
    let Some(index) = index(c) else {
        return Ok(None);
    };
    let s = index.0.read().map_err(storage)?;
    if let Some((_, v)) = s.messages.get(id) {
        if v.cid()? != cid {
            return Err(Error::forbidden());
        }
        return v.message().map(Some);
    }
    s.historical
        .get(id)
        .filter(|item| item.value.conversation_id == cid)
        .map(|item| Some(item.message()))
        .ok_or_else(Error::forbidden)
}

/// Enumerating the current audience uses one lock and no message body.
pub(crate) fn reader_epochs(
    c: &Connection,
    cid: &str,
    id: &str,
) -> Result<Option<std::collections::BTreeSet<Appearance>>> {
    let Some(index) = index(c) else {
        return Ok(None);
    };
    let state = index.0.read().map_err(storage)?;
    if let Some((_, change)) = state.messages.get(id) {
        if change.cid()? != cid {
            return Err(Error::forbidden());
        }
        return Ok(Some(
            change
                .recipients
                .iter()
                .map(|a| (a.participant.clone(), a.epoch))
                .collect(),
        ));
    }
    let item = state
        .historical
        .get(id)
        .filter(|item| item.value.conversation_id == cid)
        .ok_or_else(Error::forbidden)?;
    Ok(Some(
        item.originals
            .iter()
            .map(|a| {
                (
                    a.recipient.participant_id.clone(),
                    a.recipient.membership_epoch,
                )
            })
            .collect(),
    ))
}
