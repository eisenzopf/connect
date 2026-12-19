//! Idle expiry is an installation decision. It has no acting user, public
//! mutation receipt or external step. The writer has already fenced this
//! exact Conversation and checked the empty Session set at the cut.
use super::*;
#[cfg(test)]
mod tests;
use connect_protocol::events::ConversationClosed;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Signed {
    expiry: Expiry,
    seal: [u8; 32],
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Expiry {
    tenant: i64,
    room: i64,
    cid: String,
    revision: u64,
    at: i64,
    deadline: i64,
    recipients: Vec<Address>,
}
impl Expiry {
    fn timer(&self) -> Result<idle_rule::Timer> {
        Ok(idle_rule::Timer {
            tenant: self.tenant,
            room: self.room,
            revision: self.revision.checked_sub(1).ok_or_else(Error::storage)?,
            deadline: self.deadline,
        })
    }
    fn sign(&self, writer: &Durable) -> Result<[u8; 32]> {
        let bytes = serde_json::to_vec(&("conversation-expiry/v1", self)).map_err(storage)?;
        Ok(writer
            .ids()
            .close_witness(&writer.installation_id(), &bytes))
    }
    fn fact(&self, body: Vec<u8>) -> Result<Fact> {
        if self.at < self.deadline
            || self.revision == 0
            || self.revision > 9_007_199_254_740_991
            || self
                .recipients
                .windows(2)
                .any(|v| v[0].principal >= v[1].principal)
        {
            return Err(Error::storage());
        }
        Ok(Fact {
            tenant_k: self.tenant,
            actor_k: 0,
            conversation_k: Some(self.room),
            session_k: None,
            subject_kind: SUBJECT_MEMBERSHIP,
            subject_k: self.room,
            revision: Some(self.revision as i64),
            occurred_ms: self.at.checked_mul(1000).ok_or_else(Error::storage)?,
            phase: Phase::Immediate {
                mutation_id: format!("idle_close_{}", self.room),
                digest: Sha256::digest(&body).into(),
            },
            body,
            deliveries: self.recipients.iter().map(Address::delivery).collect(),
        })
    }
    fn apply(
        &self,
        state: &mut State,
        closing: idle_rule::Closing,
        entry: &Entry,
        originals: &crate::operations::application::Originals,
    ) -> Result<()> {
        let room = state.rooms.get_mut(&self.cid).ok_or_else(Error::storage)?;
        let info = room.parent.as_mut().ok_or_else(Error::storage)?;
        let timeout = i64::try_from(info.idle.ok_or_else(Error::storage)?).map_err(storage)?;
        if room.idle_close.is_some()
            || info.closed
            || info.policy != "ephemeral"
            || timeout <= 0
            || info
                .created
                .checked_add(timeout)
                .is_none_or(|first| self.deadline < first)
        {
            return Err(Error::storage());
        }
        let current = idle_rule::Timer {
            tenant: originals.identities.tenant_address(&info.tenant)?,
            room: info.key,
            revision: info
                .revision
                .checked_add(room.advances)
                .ok_or_else(Error::storage)?,
            deadline: self.deadline,
        };
        let applied = match &entry.fact.phase {
            Phase::Immediate { digest, .. } => Some((entry.seq, *digest)),
            _ => None,
        };
        let proof = closing.settle(current, Sha256::digest(&entry.fact.body).into(), applied)?;
        for a in &self.recipients {
            let current = room.members.get(&a.identity).ok_or_else(Error::storage)?;
            let person = originals.identities.get(&a.identity).map_err(storage)?;
            if !a.matches(&current.member)
                || person.keys != Some((self.tenant, a.principal))
                || person.tenant_id != info.tenant
            {
                return Err(Error::storage());
            }
        }
        info.revision += 1;
        info.closed = true;
        info.closed_at = Some(self.at);
        info.reason_code = Some(0);
        info.reason = Some("idle timeout".into());
        room.idle_close = Some(proof);
        Ok(())
    }
}

pub(super) fn is_idle(body: &[u8]) -> bool {
    body.starts_with(b"{\"expiry\":")
}
pub(super) fn decode(entry: &Entry) -> Result<Signed> {
    let v: Signed = serde_json::from_slice(&entry.fact.body).map_err(storage)?;
    if !is_idle(&entry.fact.body) || v.expiry.fact(entry.fact.body.clone())? != entry.fact {
        return Err(Error::storage());
    }
    Ok(v)
}
pub(super) fn restore(
    entry: &Entry,
    writer: &Durable,
    state: &mut State,
    originals: &crate::operations::application::Originals,
) -> Result<()> {
    let v = decode(entry)?;
    if v.expiry.sign(writer)? != v.seal {
        return Err(Error::storage());
    }
    let closing = idle_rule::Closing::recovered(v.expiry.timer()?);
    v.expiry.apply(state, closing, entry, originals)
}
pub(super) fn project(
    c: &Connection,
    actor: &Actor,
    member: &MemberView,
    seq: i64,
    body: &[u8],
    revision: u64,
) -> Result<Option<ConversationClosed>> {
    if !actor.permits("conversation.get") {
        return Ok(None);
    }
    let cid = &member.conversation_id;
    let grants = index(c).ok_or_else(Error::storage)?;
    let proof = grants
        .0
        .read()
        .map_err(storage)?
        .rooms
        .get(cid)
        .and_then(|r| r.idle_close);
    if proof != Some((seq, Sha256::digest(body).into())) {
        return Err(Error::storage());
    }
    let v: Signed = serde_json::from_slice(body).map_err(storage)?;
    if v.expiry.cid != *cid || revision != v.expiry.revision {
        return Err(Error::storage());
    }
    if !v.expiry.recipients.iter().any(|a| a.matches(member)) {
        return Ok(None);
    }
    Ok(Some(ConversationClosed {
        conversation_id: cid.clone(),
        reason_code: 0,
        reason: "idle timeout".into(),
        closed_at: v.expiry.at,
    }))
}
pub(crate) struct Due {
    pub timer: idle_rule::Timer,
    pub closed: bool,
    pub no_pending: bool,
    pub empty: bool,
}
pub(crate) fn commit(
    store: &Store,
    sql: rusqlite::Transaction<'_>,
    cid: &str,
    armed: idle_rule::Timer,
    due: Due,
) -> Result<()> {
    let c = &*sql;
    let deadline = due.timer.deadline;
    let owner = store.require_runtime_owner()?;
    let bound = owner.session_writer.get().ok_or_else(Error::storage)?;
    let writer = bound.durable.upgrade().ok_or_else(Error::storage)?;
    let index = bound.grants.clone();
    let originals = bound.originals.clone();
    let info = room(c, cid)?;
    let expiry = Expiry {
        tenant: originals.identities.tenant_address(&info.tenant)?,
        room: info.key,
        cid: cid.into(),
        revision: info.revision.checked_add(1).ok_or_else(Error::storage)?,
        at: now(),
        deadline,
        recipients: command::roster(c, cid)?,
    };
    let envelope = Signed {
        seal: expiry.sign(&writer)?,
        expiry,
    };
    let fact = envelope
        .expiry
        .fact(serde_json::to_vec(&envelope).map_err(storage)?)?;
    if envelope.expiry.timer()? != due.timer {
        return Err(Error::storage());
    }
    let tx = connect_durable::MovementTransaction::new(sql);
    let charge = store.reserve_journal_deliveries(&tx, fact.deliveries.len())?;
    // The reservation is live until commit or rollback. Consume the generated
    // authority.closeScope and journal.close effects in their declared order.
    let closing = idle_rule::admit(
        armed,
        due.timer,
        envelope.expiry.at,
        due.closed,
        due.no_pending,
        due.empty,
        true,
    )?;
    store.authority_writer_boundary.stage_membership(cid, &[])?;
    writer.append_application(&tx, &fact).map_err(storage)?;
    if !owner.current() {
        return Err(Error::forbidden());
    }
    let mut state = index.0.write().map_err(storage)?;
    let seq = tx.commit().map_err(storage)?;
    charge.committed();
    envelope
        .expiry
        .apply(&mut state, closing, &Entry { seq, fact }, &originals)
}
