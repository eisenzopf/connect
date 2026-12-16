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
    let ids: Vec<_> = members.iter().map(|m| &m.identity_id).collect();
    let mut q = c
        .prepare_cached(
            "SELECT i.id,i.durable_tenant_k,i.durable_principal_k,v.conversation_k,i.tenant_id
        FROM json_each(?1) a JOIN identities i ON i.id=a.value JOIN conversations v ON v.id=?2
        AND v.tenant_id=i.tenant_id WHERE i.revoked=0 ORDER BY a.key",
        )
        .map_err(storage)?;
    let mut rows = q
        .query(params![serde_json::to_string(&ids).map_err(storage)?, cid])
        .map_err(storage)?;
    let mut scope = None;
    let mut tenant_name = None;
    let mut result = Vec::with_capacity(members.len());
    for m in members {
        let row = rows.next().map_err(storage)?.ok_or_else(Error::forbidden)?;
        let identity: String = row.get(0).map_err(storage)?;
        if tenant_name.is_none() {
            tenant_name = Some(row.get(4).map_err(storage)?);
        }
        let pair: (i64, i64) = (row.get(1).map_err(storage)?, row.get(3).map_err(storage)?);
        if identity != m.identity_id
            || !m.active
            || m.conversation_id != cid
            || scope.replace(pair).is_some_and(|p| p != pair)
        {
            return Err(Error::forbidden());
        }
        result.push(Address {
            principal: row.get(2).map_err(storage)?,
            identity,
            participant: m.participant_id.clone(),
            epoch: m.membership_epoch,
        });
    }
    if rows.next().map_err(storage)?.is_some() {
        return Err(Error::storage());
    }
    let (tenant, conversation) = scope.ok_or_else(Error::forbidden)?;
    Ok((
        tenant,
        conversation,
        tenant_name.ok_or_else(Error::storage)?,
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
        self.stage_application(fact, actor.expires_at, move |seq| {
            let binding = owner.session_writer.get().ok_or_else(Error::storage)?;
            let mut state = index.0.write().map_err(storage)?;
            state.install_extras(&env.change, &binding.effects, &binding.work)?;
            state.apply(seq, env.change, &binding.originals)
        })?;
        Ok(answer)
    }
    fn prepare_message(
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
                let exists: bool = tx
                    .query_row(
                        "SELECT EXISTS(SELECT 1 FROM messages WHERE id=?1)",
                        [&name],
                        |r| r.get(0),
                    )
                    .map_err(storage)?;
                if exists {
                    return Err(conflict());
                }
                (anchor,ordinary_anchor)=tx.query_row("SELECT COALESCE(MAX(sequence),0),
                    COALESCE((SELECT seq FROM main.sqlite_sequence WHERE name='journal'),0) FROM messages",
                    [],|r|Ok((r.get(0)?,Some(r.get(1)?)))).map_err(storage)?;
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
            let bytes = match &v.operation {
                Operation::Send { message, .. } => message.body.len() as u64,
                _ => 0,
            };
            if live.bytes.saturating_add(bytes) > self.limits.message_storage_bytes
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
            if s.bytes.saturating_add(body.len() as u64) > self.limits.message_storage_bytes
                || s.originals.len() as u64 >= self.limits.operation_receipts
            {
                return Err(Error::new(
                    "capacity-exceeded",
                    "Private transcript capacity exceeded",
                ));
            }
        }
        let (legacy_anchor,ordinary_anchor)=tx.query_row(
            "SELECT COALESCE(MAX(sequence),0),COALESCE((SELECT seq FROM main.sqlite_sequence WHERE name='journal'),0) FROM messages",
            [],|r|Ok((r.get(0)?,Some(r.get(1)?)))).map_err(storage)?;
        let binding = owner.session_writer.get().ok_or_else(Error::storage)?;
        let writer = binding.durable.upgrade().ok_or_else(Error::storage)?;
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
        writer.append_application(&tx, &fact).map_err(storage)?;
        let mut s = index.0.write().map_err(storage)?;
        if !owner.current() || crate::now() >= until {
            return Err(Error::forbidden());
        }
        let seq = tx.commit().map_err(storage)?;
        debit.committed();
        receipt.committed();
        s.apply(seq, env.change, &binding.originals)?;
        Ok(result)
    }
}
