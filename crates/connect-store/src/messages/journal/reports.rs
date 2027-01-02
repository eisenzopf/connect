//! Native evidence for a message remains independent of any provider's
//! delivery. Only the reporter and the original sender are addressable.
use super::*;

#[derive(Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(super) struct External {
    cid: String,
    message: String,
    pub(super) sender: Address,
    reporter: Address,
}
/// Only an unmounted store may use the standalone SQL receipt path.
pub(crate) fn receipt_sender(
    c: &Connection,
    cid: &str,
    id: &str,
    current: &MemberView,
) -> Result<Option<String>> {
    let Some(index) = index(c) else {
        return Ok(None);
    };
    let state = index.0.read().map_err(storage)?;
    let (sender, _) = state.receipt_source(cid, id, current)?;
    Ok(Some(sender.identity))
}

impl State {
    pub(super) fn receipt_source(
        &self,
        cid: &str,
        id: &str,
        current: &MemberView,
    ) -> Result<(Address, Option<External>)> {
        if !current.active || current.conversation_id != cid {
            return Err(Error::forbidden());
        }
        if let Some((_, source)) = self.messages.get(id) {
            if source.cid()? != cid || !source.recipients.iter().any(|a| a.matches(current)) {
                return Err(Error::forbidden());
            }
            return Ok((source.actor.clone(), None));
        }
        let external = External::load(self, id, current)?;
        Ok((external.sender.clone(), Some(external)))
    }
}

impl External {
    fn load(state: &State, id: &str, current: &MemberView) -> Result<Self> {
        let cid = &current.conversation_id;
        let item = state
            .historical
            .get(id)
            .filter(|item| &item.value.conversation_id == cid)
            .ok_or_else(Error::forbidden)?;
        let (sender, reporter) = item.receipt_pair(current)?;
        Ok(Self {
            cid: cid.clone(),
            message: id.into(),
            sender,
            reporter,
        })
    }

    // The sender and reporter are anchored to immutable message audiences.
    // Current room members may be in a later epoch during recovery.
    pub(super) fn verify(&self, c: &Connection) -> Result<()> {
        let original = Self::source(
            c,
            &self.cid,
            &self.message,
            &self.reporter.participant,
            self.reporter.epoch,
        )?;
        if &original != self {
            return Err(Error::storage());
        }
        Ok(())
    }
    fn source(c: &Connection, cid: &str, id: &str, participant: &str, epoch: u64) -> Result<Self> {
        let mut sender = None;
        let mut reporter = None;
        let mut statement=c.prepare_cached(
            "SELECT a.purpose,i.durable_principal_k,p.identity_id,a.participant_id,a.membership_epoch,m.sender
             FROM message_audiences a JOIN messages m ON m.conversation_id=a.conversation_id AND m.id=a.message_id
             JOIN participants p ON p.conversation_id=a.conversation_id AND p.participant_id=a.participant_id
             JOIN identities i ON i.id=p.identity_id AND i.tenant_id=p.tenant_id
             WHERE a.message_id=?1 AND a.conversation_id=?2 AND (a.purpose='sender' OR
                 (a.purpose='recipient' AND a.participant_id=?3 AND a.membership_epoch=?4))").map_err(storage)?;
        let mut rows = statement
            .query(params![id, cid, participant, epoch])
            .map_err(storage)?;
        while let Some(row) = rows.next().map_err(storage)? {
            let address = Address {
                principal: row.get(1).map_err(storage)?,
                identity: row.get(2).map_err(storage)?,
                participant: row.get(3).map_err(storage)?,
                epoch: row.get(4).map_err(storage)?,
            };
            let purpose: String = row.get(0).map_err(storage)?;
            let owner: String = row.get(5).map_err(storage)?;
            if purpose == "sender" && address.identity == owner && sender.is_none() {
                sender = Some(address)
            } else if purpose == "recipient" && reporter.is_none() {
                reporter = Some(address)
            } else {
                return Err(Error::forbidden());
            }
        }
        Ok(Self {
            cid: cid.to_owned(),
            message: id.to_owned(),
            sender: sender.ok_or_else(Error::forbidden)?,
            reporter: reporter.ok_or_else(Error::forbidden)?,
        })
    }
}
pub(super) fn eligible(value: Result<MemberView>, address: &Address) -> Result<Option<MemberView>> {
    match value {
        Ok(m) => Ok((address.matches(&m) && m.active).then_some(m)),
        Err(e) if e.code == "forbidden" => Ok(None),
        Err(e) => Err(e),
    }
}
pub(super) fn current(c: &Connection, cid: &str, address: &Address) -> Result<Option<MemberView>> {
    eligible(audience::member(c, &address.identity, cid, true), address)
}
impl State {
    pub(super) fn check_report(&self, v: &Change, message: &str) -> Result<()> {
        let cid = v.cid()?;
        let reporter = &v.actor;
        let sender = match (self.messages.get(message), &v.external) {
            (Some((_, source)), None)
                if source.cid()? == cid
                    && source.tenant == v.tenant
                    && source.tenant_name == v.tenant_name
                    && source.conversation == v.conversation
                    && source.recipients.contains(reporter) =>
            {
                &source.actor
            }
            (None, Some(origin))
                if origin.cid == cid
                    && origin.message == message
                    && &origin.reporter == reporter =>
            {
                &origin.sender
            }
            _ => return Err(Error::forbidden()),
        };
        if v.message.is_some()
            || v.legacy_anchor != 0
            || sender.identity == reporter.identity
            || sender.participant == reporter.participant
            || sender.principal == reporter.principal
            || !v.recipients.contains(reporter)
            || !v
                .recipients
                .windows(2)
                .all(|p| p[0].participant < p[1].participant)
            || v.recipients.iter().any(|m| m != reporter && m != sender)
        {
            return Err(Error::forbidden());
        }
        Ok(())
    }

    /// Read the prior installation's durable preferences once. A missing
    /// preference has defaults. A stored suppression survives the cutover.
    pub(super) fn bootstrap_reports(&mut self, c: &Connection) -> Result<()> {
        let mut q=c.prepare("SELECT participant_id,membership_epoch,delivery,read FROM main.receipt_preferences").map_err(storage)?;
        let mut rows = q.query([]).map_err(storage)?;
        while let Some(row) = rows.next().map_err(storage)? {
            self.preferences.insert(
                (row.get(0).map_err(storage)?, row.get(1).map_err(storage)?),
                (row.get(2).map_err(storage)?, row.get(3).map_err(storage)?),
            );
        }
        let mut q=c.prepare("SELECT m.conversation_id,f.message_id,f.participant_id,f.membership_epoch,f.kind,f.observed_at
            FROM main.message_receipts f JOIN main.messages m ON m.id=f.message_id
            WHERE f.channel='native' AND f.kind IN ('delivered','read') ORDER BY f.sequence").map_err(storage)?;
        let mut rows = q.query([]).map_err(storage)?;
        while let Some(row) = rows.next().map_err(storage)? {
            let pid: String = row.get(2).map_err(storage)?;
            let kind: String = row.get(4).map_err(storage)?;
            let value = RecipientReceipt {
                conversation_id: row.get(0).map_err(storage)?,
                message_id: row.get(1).map_err(storage)?,
                participant_id: pid.clone(),
                membership_epoch: row.get(3).map_err(storage)?,
                channel: "native".into(),
                delivery_id: pid.clone(),
                state: if kind == "read" {
                    DeliveryState::Read
                } else {
                    DeliveryState::Delivered
                },
                provenance: "client_reported".into(),
                observed_at: row.get(5).map_err(storage)?,
            };
            let key = (value.message_id.clone(), (pid, value.membership_epoch));
            self.delivered
                .entry(key.clone())
                .or_insert(value.observed_at);
            if self
                .ranks
                .get(&key)
                .is_none_or(|r| r.state != DeliveryState::Read)
            {
                self.ranks.insert(key, value);
            }
        }
        Ok(())
    }

    pub(super) fn visible_native(&self, queued: RecipientReceipt) -> Option<RecipientReceipt> {
        let appearance = (queued.participant_id.clone(), queued.membership_epoch);
        let (delivery, read) = self.flags(&appearance);
        let key = (queued.message_id.clone(), appearance);
        let Some(latest) = self.ranks.get(&key) else {
            return (delivery && queued.state == DeliveryState::Queued).then_some(queued);
        };
        if latest.state == DeliveryState::Read && read {
            return Some(latest.clone());
        }
        if !delivery {
            return None;
        }
        let mut delivered = latest.clone();
        delivered.state = DeliveryState::Delivered;
        delivered.observed_at = *self.delivered.get(&key)?;
        Some(delivered)
    }
}

pub(crate) fn report_allowed(
    c: &Connection,
    actor: &Actor,
    report: &RecipientReceipt,
) -> Result<bool> {
    let Some(index) = index(c) else {
        return Ok(true);
    };
    // A historic journal view may still describe the original SQL
    // appearance. Verify both ends against the installed generation.
    let cid = &report.conversation_id;
    match audience::require_original(c, actor, cid, ContentKind::Message, &report.message_id) {
        Ok(()) => (),
        Err(e) if e.code == "forbidden" => return Ok(false),
        Err(e) => return Err(e),
    }
    let active = crate::membership::journal::active(c, cid)?.ok_or_else(Error::storage)?;
    if !active.iter().any(|(m, _)| {
        m.participant_id == report.participant_id
            && m.membership_epoch == report.membership_epoch
            && actor.permits_recipient(&m.identity_id)
    }) {
        return Ok(false);
    }
    let s = index.0.read().map_err(storage)?;
    let (delivery, read) = s.flags(&(report.participant_id.clone(), report.membership_epoch));
    Ok(if report.state == DeliveryState::Read {
        read
    } else {
        delivery
    })
}

/// Older provider transactions own independent attempts. Select one rank
/// per channel and delivery ID. The provider's strongest observation can
/// neither replace nor imply a native read. Current privacy is applied before
/// pagination and only a visible channel can advance the cursor.
pub(crate) fn older_page(
    c: &Connection,
    actor: &Actor,
    cid: &str,
    id: &str,
    after: i64,
    limit: u32,
    resource: &str,
) -> Result<Option<ReceiptPage>> {
    let Some(index) = index(c) else {
        return Ok(None);
    };
    let mut q=c.prepare_cached("WITH ranked AS (
        SELECT f.*, MIN(f.sequence) OVER lane AS position,
               ROW_NUMBER() OVER (lane ORDER BY f.rank DESC,f.sequence) AS place
          FROM receipt_facts f JOIN messages m ON m.id=f.message_id AND m.conversation_id=?2
          JOIN participants p ON p.participant_id=f.participant_id AND p.conversation_id=m.conversation_id
            AND p.membership_epoch=f.membership_epoch AND p.active=1
          JOIN identities i ON i.id=p.identity_id AND i.tenant_id=p.tenant_id AND i.revoked=0
         WHERE f.message_id=?1 AND (m.sender=?3 OR p.identity_id=?3)
           AND (p.identity_id=?3 OR EXISTS(SELECT 1 FROM json_each(?4) WHERE value IN(p.identity_id,'*')))
         WINDOW lane AS (PARTITION BY f.participant_id,f.membership_epoch,f.channel,f.delivery_id)
    ) SELECT position,participant_id,membership_epoch,channel,delivery_id,kind,provenance,observed_at
        FROM ranked WHERE place=1 AND position>?5 ORDER BY position").map_err(storage)?;
    let mut rows = q
        .query(params![
            id,
            cid,
            actor.identity_id,
            serde_json::to_string(&actor.scope.recipients).map_err(storage)?,
            after
        ])
        .map_err(storage)?;
    let state = index.0.read().map_err(storage)?;
    let mut receipts = Vec::new();
    let mut last = None;
    let mut used = 0;
    while let Some(row) = rows.next().map_err(storage)? {
        let fact = RecipientReceipt {
            conversation_id: cid.into(),
            message_id: id.into(),
            participant_id: row.get(1).map_err(storage)?,
            membership_epoch: row.get(2).map_err(storage)?,
            channel: row.get(3).map_err(storage)?,
            delivery_id: row.get(4).map_err(storage)?,
            state: serde_json::from_value(serde_json::Value::String(row.get(5).map_err(storage)?))
                .map_err(storage)?,
            provenance: row.get(6).map_err(storage)?,
            observed_at: row.get(7).map_err(storage)?,
        };
        let Some(value) = state.visible_channel(fact) else {
            continue;
        };
        used += serde_json::to_vec(&value).map_err(storage)?.len();
        if used > connect_protocol::MAX_PAGE_BYTES {
            break;
        }
        receipts.push(value);
        last = Some(row.get::<_, i64>(0).map_err(storage)?);
        if receipts.len() == limit as usize {
            break;
        }
    }
    drop(state);
    let next = last
        .map(|position| crate::cursor::encode(c, &actor.identity_id, resource, position))
        .transpose()?;
    Ok(Some(ReceiptPage { receipts, next }))
}
impl State {
    pub(super) fn visible_channel(&self, value: RecipientReceipt) -> Option<RecipientReceipt> {
        if value.channel == "native" {
            return self.visible_native(value);
        }
        let (delivery, _) = self.flags(&(value.participant_id.clone(), value.membership_epoch));
        (value.channel == "provider" && delivery && value.state != DeliveryState::Read)
            .then_some(value)
    }
}
