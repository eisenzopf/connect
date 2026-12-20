use super::*;
use crate::operations::receipts;
use rusqlite::Transaction;

/// Compile the audience once. Resolve all durable keys in the same snapshot
/// as the grants. Missing keys can never narrow an accepted delivery.
fn addresses(
    c: &Connection,
    cid: &str,
    members: &[MemberView],
) -> Result<(i64, i64, String, Vec<Address>)> {
    let room = crate::membership::journal::room(c, cid)?;
    let mut scope = None;
    let mut result = Vec::with_capacity(members.len());
    for m in members {
        let owner = crate::identity::directory::lookup(c, &m.identity_id)?;
        let (tenant, principal) = owner.keys.ok_or_else(Error::forbidden)?;
        if !m.active
            || owner.revoked
            || owner.tenant_id != room.tenant
            || m.conversation_id != cid
            || scope.replace(tenant).is_some_and(|p| p != tenant)
        {
            return Err(Error::forbidden());
        }
        result.push(Address {
            principal,
            identity: m.identity_id.clone(),
            participant: m.participant_id.clone(),
            epoch: m.membership_epoch,
        });
    }
    Ok((
        scope.ok_or_else(Error::forbidden)?,
        room.key,
        room.tenant,
        result,
    ))
}

impl Store {
    pub(crate) fn local_message(
        &self,
        c: &Connection,
        _actor: &Actor,
        op: &Operation,
    ) -> Result<bool> {
        Ok(index(c).is_some()
            && matches!(
                op,
                Operation::Send { .. }
                    | Operation::MessageReceipt { .. }
                    | Operation::ReceiptPreferencesSet { .. }
            ))
    }

    /// A nested task invocation, provider observation and any corresponding
    /// reply join the same commit as their immutable Send evidence.
    pub(crate) fn stage_send(
        &self,
        tx: &Connection,
        actor: &Actor,
        mut op: Operation,
        task: Option<&crate::artifact_links::TaskLinkContext>,
        reply: Option<Reply>,
        settlement: Option<providers::Progress>,
        incoming: Option<providers::Incoming>,
    ) -> Result<Outcome> {
        let Operation::Send { message, .. } = &mut op else {
            return Err(Error::storage());
        };
        message.normalize()?;
        actor.require("send")?;
        let id = op.request_id().ok_or_else(Error::storage)?;
        let cid = op.conversation_id().ok_or_else(Error::storage)?;
        receipts::valid_id(id)?;
        crate::transitions::reject_reserved_id(tx, actor, id)?;
        let index = index(tx).ok_or_else(Error::storage)?;
        let current = audience::member(tx, &actor.identity_id, cid, true)?;
        let v = self.prepare_message(
            tx,
            actor,
            op,
            current,
            &index,
            task.cloned(),
            reply,
            settlement,
            incoming,
        )?;
        let owner = self.require_runtime_owner()?;
        let binding = owner.session_writer.get().ok_or_else(Error::storage)?;
        let writer = binding.durable.upgrade().ok_or_else(Error::storage)?;
        let answer = v.outcome()?;
        let env = Envelope {
            seal: v.seal(&writer)?,
            change: v,
        };
        let fact = env
            .change
            .fact(serde_json::to_vec(&env).map_err(storage)?)?;
        let bytes = env.change.body_bytes();
        self.stage_message(fact, actor.expires_at, bytes, move |seq| {
            let binding = owner.session_writer.get().ok_or_else(Error::storage)?;
            let mut state = index.0.write().map_err(storage)?;
            state.install_extras(&env.change, &binding.effects, &binding.work)?;
            state.apply(seq, env.change, &binding.originals)
        })?;
        Ok(answer)
    }
    pub(super) fn prepare_message(
        &self,
        tx: &Connection,
        actor: &Actor,
        op: Operation,
        current: MemberView,
        index: &Index,
        task: Option<crate::artifact_links::TaskLinkContext>,
        reply: Option<Reply>,
        settlement: Option<providers::Progress>,
        incoming: Option<providers::Incoming>,
    ) -> Result<Change> {
        let cid = op.conversation_id().ok_or_else(Error::storage)?;
        let mut message_id = None;
        let mut receipt = None;
        let mut external = None;
        let mut publish = false;
        let mut anchor = 0;
        let mut ordinary_anchor = None;
        let mut members = match &op {
            Operation::Send { message, .. } => {
                if (message.body.is_empty() && message.attachments.is_empty())
                    || message.body.len()
                        > self
                            .limits
                            .message_bytes
                            .saturating_mul(4)
                            .saturating_div(3)
                            .saturating_add(4)
                    || message.bytes()?.len() > self.limits.message_bytes
                {
                    return Err(Error::new(
                        "invalid-request",
                        "Message size is outside configured limits",
                    ));
                }
                if authorized_conversation(tx, actor, cid)?.closed {
                    return Err(Error::new(
                        "conversation-closed",
                        "Conversation no longer accepts messages",
                    ));
                }
                let members = super::super::recipients(tx, actor, cid, message)?;
                let name = message
                    .msg_id
                    .clone()
                    .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
                let exists: bool;
                (anchor, ordinary_anchor, exists) = tx
                    .query_row(
                        "SELECT COALESCE(MAX(sequence),0),
                    COALESCE((SELECT seq FROM main.sqlite_sequence WHERE name='journal'),0),
                    EXISTS(SELECT 1 FROM messages WHERE id=?1) FROM messages",
                        [&name],
                        |r| Ok((r.get(0)?, Some(r.get(1)?), r.get(2)?)),
                    )
                    .map_err(storage)?;
                if exists {
                    return Err(conflict());
                }
                message_id = Some(name);
                publish = true;
                members
            }
            Operation::ReceiptPreferencesSet { .. } => vec![current.clone()],
            Operation::MessageReceipt {
                message_id, state, ..
            } => {
                audience::require_original(tx, actor, cid, ContentKind::Message, message_id)?;
                let sender = match index
                    .0
                    .read()
                    .map_err(storage)?
                    .messages
                    .get(message_id)
                    .map(|(_, row)| row.actor.clone())
                {
                    Some(sender) => sender,
                    None => {
                        let source = reports::External::load(tx, cid, message_id, &current)?;
                        let sender = source.sender.clone();
                        external = Some(source);
                        sender
                    }
                };
                if sender.identity == actor.identity_id
                    || !actor.permits_recipient(&sender.identity)
                {
                    return Err(Error::forbidden());
                }
                (receipt, publish) = index.0.read().map_err(storage)?.decision(
                    message_id,
                    &appearance(&current),
                    *state,
                );
                let mut members = vec![current.clone()];
                if let Some(sender) = reports::current(tx, cid, &sender)? {
                    members.push(sender);
                }
                members
            }
            _ => return Err(Error::storage()),
        };
        members.sort_by(|a, b| a.participant_id.cmp(&b.participant_id));
        let (tenant, conversation, tenant_name, mut recipients) = addresses(tx, cid, &members)?;
        let issuer = recipients
            .iter()
            .find(|x| x.matches(&current))
            .cloned()
            .ok_or_else(Error::forbidden)?;
        if matches!(op, Operation::ReceiptPreferencesSet { .. }) {
            recipients.clear();
        }
        let jobs = providers::plan(self, tx, actor, &op, &recipients)?;
        let v = Change {
            native_record: None,
            transcript: None,
            observation: None,
            task,
            reply,
            jobs,
            settlement,
            incoming,
            tenant,
            tenant_name,
            conversation,
            actor: issuer,
            operation: op,
            recipients,
            message: message_id,
            external,
            legacy_anchor: anchor,
            ordinary_anchor,
            at: crate::now(),
            receipt,
            publish,
        };
        // Read the budget before the index lock. A rebuild issues SQL.
        let stored = crate::tasks::budget::message_bytes(
            tx,
            self.limits.message_storage_bytes,
            v.body_bytes(),
        )?;
        {
            let live = index.0.read().map_err(storage)?;
            live.check(&v)?;
            if live.routes.len().saturating_add(v.jobs.len()) as u64
                > self.limits.operation_receipts
            {
                return Err(Error::new(
                    "capacity-exceeded",
                    "Provider job capacity exceeded",
                ));
            }
            if !stored
                || live.originals.len() as u64 >= self.limits.operation_receipts
                || live.deliveries.saturating_add(if publish {
                    v.recipients.len() as u64
                } else {
                    0
                }) > self.limits.journal_events
            {
                return Err(Error::new(
                    "capacity-exceeded",
                    "Message journal capacity exceeded",
                ));
            }
        }
        Ok(v)
    }
    pub(crate) fn commit_message(
        &self,
        tx: Transaction<'_>,
        actor: &Actor,
        operation: &Operation,
        peer: Option<&crate::PeerAuthorityGuard>,
    ) -> Result<Outcome> {
        let mut op = operation.clone();
        if let Operation::Send { message, .. } = &mut op {
            message.normalize()?;
        }
        actor.require(op.required_scope())?;
        let id = op.request_id().ok_or_else(Error::storage)?;
        let cid = op.conversation_id().ok_or_else(Error::storage)?;
        receipts::valid_id(id)?;
        crate::artifact_links::check_operation(&tx, actor, &op, None, self)?;
        let index = index(&tx).ok_or_else(Error::storage)?;
        if let Some(saved) = receipts::receipt(&tx, &actor.identity_id, id)? {
            receipts::check_receipt_authority(&tx, actor, &saved, None)?;
            if saved.digest != hex::encode(canonical(&op)?) {
                return Err(conflict());
            }
            if let Some(proof) = peer {
                self.require_peer_source(&tx, proof, &actor.credential_id)?;
            }
            if actor.expires_at <= crate::now() {
                return Err(Error::forbidden());
            }
            return receipts::view_result(&tx, actor, &saved)?;
        }
        crate::transitions::reject_reserved_id(&tx, actor, id)?;
        let current = audience::member(&tx, &actor.identity_id, cid, true)?;
        let v = self.prepare_message(&tx, actor, op, current, &index, None, None, None, None)?;
        let owner = self.require_runtime_owner()?;
        let binding = owner.session_writer.get().ok_or_else(Error::storage)?;
        let writer = binding.durable.upgrade().ok_or_else(Error::storage)?;
        let answer = v.outcome()?;
        let env = Envelope {
            seal: v.seal(&writer)?,
            change: v,
        };
        let fact = env
            .change
            .fact(serde_json::to_vec(&env).map_err(storage)?)?;
        let tx = MovementTransaction::new(tx);
        let receipt_debit = self.reserve_application_receipt(&tx)?;
        let debit = self.reserve_journal_deliveries(&tx, fact.deliveries.len())?;
        let stored = self.reserve_message_bytes(&tx, env.change.body_bytes())?;
        writer
            .append_application(&tx, &fact)
            .map_err(|error| match error {
                connect_durable::Error::Conflict(_) => conflict(),
                _ => Error::storage(),
            })?;
        #[cfg(feature = "test-support")]
        crate::fault_point("before-commit", env.change.id()?);
        if let Some(proof) = peer {
            self.require_peer_source(&tx, proof, &actor.credential_id)?;
        }
        if actor.expires_at <= crate::now() || !owner.current() {
            return Err(Error::forbidden());
        }
        let mut state = index.0.write().map_err(storage)?;
        let seq = tx.commit().map_err(storage)?;
        debit.committed();
        stored.committed();
        receipt_debit.committed();
        state.apply(seq, env.change, &binding.originals)?;
        drop(state);
        #[cfg(feature = "test-support")]
        crate::fault_point(
            "after-commit",
            operation.request_id().ok_or_else(Error::storage)?,
        );
        Ok(answer)
    }
}

impl Store {
    /// A final provider callback is an observation with a frozen pair.
    /// It cannot confer Send, create a provider job or enter shared recall.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn append_private_voice(
        &self,
        tx: Transaction<'_>,
        root: &str,
        session: &str,
        candidate: &str,
        delivery: &str,
        cid: &str,
        audience: &[(String, String, u64)],
        sender: &str,
        id: &str,
        body: &str,
        until: i64,
    ) -> Result<Message> {
        let owner = self.require_runtime_owner()?;
        let index = index(&tx).ok_or_else(Error::storage)?;
        let mut members = Vec::with_capacity(audience.len());
        for (who, pid, epoch) in audience {
            let m = crate::audience::member(&tx, who, cid, true)?;
            if m.participant_id != *pid || m.membership_epoch != *epoch {
                return Err(Error::forbidden());
            }
            members.push(m);
        }
        members.sort_by(|a, b| a.participant_id.cmp(&b.participant_id));
        let (tenant, conversation, tenant_name, recipients) = addresses(&tx, cid, &members)?;
        let actor = recipients
            .iter()
            .find(|r| r.identity == sender)
            .cloned()
            .ok_or_else(Error::forbidden)?;
        let stored = crate::tasks::budget::message_bytes(
            &tx,
            self.limits.message_storage_bytes,
            body.len() as u64,
        )?;
        {
            let s = index.0.read().map_err(storage)?;
            if let Some((_, old)) = s.messages.get(id) {
                let m = old.message()?;
                if old.cid()? != cid
                    || !old.transcript.as_ref().is_some_and(|t| {
                        t.root == root
                            && t.candidate == candidate
                            && t.delivery == delivery
                            && t.session == session
                            && t.audience == recipients
                    })
                    || old.actor != actor
                    || m.body != body
                {
                    return Err(conflict());
                }
                if !owner.current() || crate::now() >= until {
                    return Err(Error::forbidden());
                }
                return Ok(m);
            }
            if !stored || s.originals.len() as u64 >= self.limits.operation_receipts {
                return Err(Error::new(
                    "capacity-exceeded",
                    "Private transcript capacity exceeded",
                ));
            }
        }
        let (legacy_anchor,ordinary_anchor)=tx.query_row(
            "SELECT COALESCE(MAX(sequence),0),COALESCE((SELECT seq FROM main.sqlite_sequence WHERE name='journal'),0) FROM messages",
            [],|r|Ok((r.get(0)?,Some(r.get(1)?)))).map_err(storage)?;
        let mut message = MessageDraft::text(
            MessageAudience::Participants(
                recipients.iter().map(|r| r.participant.clone()).collect(),
            ),
            body,
        );
        message.msg_id = Some(id.into());
        message.label = "voice_transcript".into();
        let change = Change {
            tenant,
            conversation,
            tenant_name,
            actor,
            native_record: None,
            observation: None,
            transcript: Some(Transcript {
                root: root.into(),
                session: session.into(),
                candidate: candidate.into(),
                delivery: delivery.into(),
                audience: recipients.clone(),
            }),
            operation: Operation::Send {
                request_id: format!("private_voice_{id}"),
                conversation_id: cid.into(),
                message,
            },
            task: None,
            reply: None,
            jobs: Vec::new(),
            settlement: None,
            incoming: None,
            recipients,
            message: Some(id.into()),
            external: None,
            legacy_anchor,
            ordinary_anchor,
            at: crate::now(),
            receipt: None,
            publish: true,
        };
        self.append_voice(tx, change, until)
    }

    /// Record one provider report under the original Session audience. The
    /// caller proved the sender and audience inside this transaction.
    pub(crate) fn append_observation(
        &self,
        tx: Transaction<'_>,
        session: &str,
        cid: &str,
        mut members: Vec<MemberView>,
        sender: &str,
        id: &str,
        label: &str,
        body: &str,
    ) -> Result<Message> {
        let index = index(&tx).ok_or_else(Error::storage)?;
        members.sort_by(|a, b| a.participant_id.cmp(&b.participant_id));
        let (tenant, conversation, tenant_name, recipients) = addresses(&tx, cid, &members)?;
        let actor = recipients
            .iter()
            .find(|r| r.identity == sender)
            .cloned()
            .ok_or_else(Error::forbidden)?;
        // Read the budget before the index lock. A rebuild issues SQL.
        let stored = crate::tasks::budget::message_bytes(
            &tx,
            self.limits.message_storage_bytes,
            body.len() as u64,
        )?;
        {
            let s = index.0.read().map_err(storage)?;
            if !stored || s.originals.len() as u64 >= self.limits.operation_receipts {
                return Err(Error::new(
                    "capacity-exceeded",
                    "Durable provider observation capacity exceeded",
                ));
            }
        }
        let (legacy_anchor,ordinary_anchor)=tx.query_row(
            "SELECT COALESCE(MAX(sequence),0),COALESCE((SELECT seq FROM main.sqlite_sequence WHERE name='journal'),0) FROM messages",
            [],|r|Ok((r.get(0)?,Some(r.get(1)?)))).map_err(storage)?;
        let mut message = MessageDraft::text(
            MessageAudience::Participants(
                recipients.iter().map(|r| r.participant.clone()).collect(),
            ),
            body,
        );
        message.msg_id = Some(id.into());
        message.label = label.into();
        message.content_type = "application/json".into();
        let change = Change {
            tenant,
            conversation,
            tenant_name,
            actor,
            native_record: None,
            transcript: None,
            observation: Some(Observation {
                session: session.into(),
            }),
            operation: Operation::Send {
                request_id: Observation::request(id),
                conversation_id: cid.into(),
                message,
            },
            task: None,
            reply: None,
            jobs: Vec::new(),
            settlement: None,
            incoming: None,
            recipients,
            message: Some(id.into()),
            external: None,
            legacy_anchor,
            ordinary_anchor,
            at: crate::now(),
            receipt: None,
            publish: true,
        };
        self.append_voice(tx, change, i64::MAX)
    }
    /// One fact, sealed and published before any reader can see it.
    fn append_voice(&self, tx: Transaction<'_>, change: Change, until: i64) -> Result<Message> {
        let owner = self.require_runtime_owner()?;
        let index = index(&tx).ok_or_else(Error::storage)?;
        let binding = owner.session_writer.get().ok_or_else(Error::storage)?;
        let writer = binding.durable.upgrade().ok_or_else(Error::storage)?;
        index.0.read().map_err(storage)?.check(&change)?;
        let result = change.message()?;
        let env = Envelope {
            seal: change.seal(&writer)?,
            change,
        };
        let fact = env
            .change
            .fact(serde_json::to_vec(&env).map_err(storage)?)?;
        let tx = MovementTransaction::new(tx);
        let receipt = self.reserve_application_receipt(&tx)?;
        let debit = self.reserve_journal_deliveries(&tx, fact.deliveries.len())?;
        let stored = self.reserve_message_bytes(&tx, env.change.body_bytes())?;
        writer.append_application(&tx, &fact).map_err(storage)?;
        let mut s = index.0.write().map_err(storage)?;
        if !owner.current() || crate::now() >= until {
            return Err(Error::forbidden());
        }
        let seq = tx.commit().map_err(storage)?;
        debit.committed();
        stored.committed();
        receipt.committed();
        s.apply(seq, env.change, &binding.originals)?;
        Ok(result)
    }
}
