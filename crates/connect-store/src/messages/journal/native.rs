//! Native Data publishes ordinary message history in the same commit as
//! its engine reservation. Only the native command owns an operation ID.
use super::*;

pub(crate) struct Pending {
    index: Arc<Index>,
    change: Change,
    pub(crate) fact: Fact,
}

impl Pending {
    pub(crate) fn body_bytes(&self) -> u64 {
        self.change.body_bytes()
    }

    pub(crate) fn at(&self) -> i64 {
        self.change.at
    }

    pub(crate) fn publish<T>(
        self,
        originals: &crate::operations::application::Originals,
        commit: impl FnOnce() -> Result<(i64, T)>,
    ) -> Result<T> {
        let mut state = self.index.0.write().map_err(storage)?;
        state.check(&self.change)?;
        let (first, result) = commit()?;
        state.apply(
            first.checked_add(1).ok_or_else(Error::storage)?,
            self.change,
            originals,
        )?;
        Ok(result)
    }
}

pub(crate) fn stage(
    c: &Connection,
    store: &Store,
    actor: &Actor,
    cid: &str,
    record: &str,
    draft: MessageDraft,
    members: &[MemberView],
) -> Result<Pending> {
    actor.require("send")?;
    if draft.body.len()
        > store
            .limits
            .message_bytes
            .saturating_mul(4)
            .saturating_div(3)
            .saturating_add(4)
        || draft.bytes()?.len() > store.limits.message_bytes
    {
        return Err(Error::new(
            "invalid-request",
            "Message exceeds its byte limit",
        ));
    }
    let index = index(c).ok_or_else(Error::storage)?;
    let owner = store.require_runtime_owner()?;
    let directory = owner
        .session_directories
        .live(cid)?
        .filter(|d| d.current() && !d.closed)
        .ok_or_else(Error::forbidden)?;
    let sender = directory.resolve(&actor.identity_id)?;
    let address = |m: &MemberView| -> Result<Address> {
        let r = directory.resolve(&m.identity_id)?;
        if !m.active
            || m.conversation_id != cid
            || !r.member.active
            || r.member.identity_id != m.identity_id
            || r.member.participant_id != m.participant_id
            || r.member.membership_epoch != m.membership_epoch
        {
            return Err(Error::forbidden());
        }
        Ok(Address {
            identity: m.identity_id.clone(),
            participant: m.participant_id.clone(),
            epoch: m.membership_epoch,
            principal: r.principal_k,
        })
    };
    let issuer = address(&sender.member)?;
    let mut recipients = members.iter().map(address).collect::<Result<Vec<_>>>()?;
    if !recipients.contains(&issuer) {
        recipients.push(issuer.clone());
    }
    recipients.sort_by(|a, b| a.participant.cmp(&b.participant));
    let id = draft.msg_id.clone().ok_or_else(Error::storage)?;
    // Account for historical ordinary messages in the same rank namespace.
    let (legacy_anchor,ordinary_anchor,exists):(i64,i64,bool)=c.query_row(
        "SELECT COALESCE(MAX(sequence),0), COALESCE((SELECT seq FROM main.sqlite_sequence WHERE name='journal'),0),
          EXISTS(SELECT 1 FROM messages WHERE id=?1) FROM messages",
        [&id], |r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).map_err(storage)?;
    if exists {
        return Err(conflict());
    }
    let change = Change {
        native_record: Some(record.into()),
        transcript: None,
        observation: None,
        tenant: directory.tenant_k,
        tenant_name: directory.tenant.clone(),
        conversation: directory.conversation_k,
        actor: issuer,
        operation: Operation::Send {
            request_id: format!("native_data_{record}"),
            conversation_id: cid.into(),
            message: draft,
        },
        recipients,
        message: Some(id),
        external: None,
        legacy_anchor,
        ordinary_anchor: Some(ordinary_anchor),
        at: crate::now(),
        receipt: None,
        publish: true,
        task: None,
        reply: None,
        jobs: Vec::new(),
        settlement: None,
        incoming: None,
    };
    // Read the budget before the index lock. A rebuild issues SQL.
    let stored = crate::tasks::budget::message_bytes(
        c,
        store.limits.message_storage_bytes,
        change.body_bytes(),
    )?;
    {
        let state = index.0.read().map_err(storage)?;
        state.check(&change)?;
        if !stored
            || state
                .deliveries
                .saturating_add(change.recipients.len() as u64)
                > store.limits.journal_events
        {
            return Err(Error::new(
                "capacity-exceeded",
                "Message journal capacity exceeded",
            ));
        }
    }
    let writer = owner
        .session_writer
        .get()
        .and_then(|w| w.durable.upgrade())
        .ok_or_else(Error::storage)?;
    let env = Envelope {
        seal: change.seal(&writer)?,
        change,
    };
    let fact = env
        .change
        .fact(serde_json::to_vec(&env).map_err(storage)?)?;
    Ok(Pending {
        index,
        change: env.change,
        fact,
    })
}
