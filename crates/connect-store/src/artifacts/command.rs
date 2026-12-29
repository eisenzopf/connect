//! The caller's transaction owns any task effect and its artifact receipt.
//! A failed transaction drops the candidate, so a reader never sees a
//! provisional generation. No disk staging or worker wait under SQL.
use super::{
    journal::{Action, Decision, Recipient},
    *,
};
use crate::{artifact_links::TaskLinkContext, operations::OperationCommit};
use connect_protocol::{Operation, Outcome};
use rusqlite::params;

pub(super) enum Pending {
    Artifact(Prepared),
    Application {
        fact: connect_durable::session_journal::Fact,
        deadline: i64,
        bytes: u64,
        apply: Box<dyn FnOnce(i64) -> Result<()> + Send>,
    },
}
impl Store {
    /// Only for the immediate application/task transaction that owns this
    /// thread's Store connection. Rollback drops the uncommitted projection.
    pub(crate) fn pending_message_body(&self) -> Result<Option<Vec<u8>>> {
        let pending = self.uploads.pending.lock().map_err(io)?;
        Ok(match &*pending {
            Some(Pending::Application { fact, .. })
                if fact.subject_kind == connect_durable::session_journal::SUBJECT_MESSAGE =>
            {
                Some(fact.body.clone())
            }
            _ => None,
        })
    }
    pub(crate) fn limit_preparation(&self, until: i64) -> Result<()> {
        match self.uploads.pending.lock().map_err(io)?.as_mut() {
            Some(Pending::Application { deadline, fact, .. })
                if fact.subject_kind
                    == connect_durable::session_journal::SUBJECT_CONNECTION_PREPARATION =>
            {
                *deadline = (*deadline).min(until);
                Ok(())
            }
            _ => Err(Error::storage()),
        }
    }
    pub(crate) fn stage_application(
        &self,
        fact: connect_durable::session_journal::Fact,
        deadline: i64,
        apply: impl FnOnce(i64) -> Result<()> + Send + 'static,
    ) -> Result<()> {
        self.stage_message(fact, deadline, 0, apply)
    }
    /// The message body bytes join the storage ledger with this commit.
    pub(crate) fn stage_message(
        &self,
        fact: connect_durable::session_journal::Fact,
        deadline: i64,
        bytes: u64,
        apply: impl FnOnce(i64) -> Result<()> + Send + 'static,
    ) -> Result<()> {
        let mut slot = self.uploads.pending.lock().map_err(io)?;
        if slot.is_some() {
            return Err(Error::storage());
        }
        *slot = Some(Pending::Application {
            fact,
            deadline,
            bytes,
            apply: Box::new(apply),
        });
        Ok(())
    }
}
pub(super) struct Prepared {
    decision: Arc<Decision>,
    deadline: i64,
    bytes: Option<Arc<[u8]>>,
}

pub(crate) struct Transaction<'s, 'c> {
    store: &'s Store,
    inner: Option<rusqlite::Transaction<'c>>,
}
impl<'c> std::ops::Deref for Transaction<'_, 'c> {
    type Target = rusqlite::Transaction<'c>;
    fn deref(&self) -> &Self::Target {
        self.inner.as_ref().expect("unconsumed Store transaction")
    }
}
impl Drop for Transaction<'_, '_> {
    fn drop(&mut self) {
        if self.inner.is_some() {
            self.store
                .uploads
                .pending
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .take();
            self.store
                .uploads
                .effect
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .take();
        }
    }
}
impl<'s, 'c> Transaction<'s, 'c> {
    pub(crate) fn new(store: &'s Store, tx: rusqlite::Transaction<'c>) -> Self {
        Self {
            store,
            inner: Some(tx),
        }
    }
    pub(crate) fn commit(mut self) -> Result<()> {
        let pending = self.store.uploads.pending.lock().map_err(io)?.take();
        let mut effect = self.store.uploads.effect.lock().map_err(io)?.take();
        let tx = self.inner.take().ok_or_else(Error::storage)?;
        if pending.is_none() && effect.is_none() {
            return tx.commit().map_err(io);
        }
        let owner = self.store.require_runtime_owner()?;
        let bound = owner.session_writer.get().ok_or_else(Error::storage)?;
        let writer = bound.durable.upgrade().ok_or_else(Error::storage)?;
        let mut deadline = effect.as_ref().map_or(i64::MAX, |v| v.deadline);
        let (mut group, proposal) = match &pending {
            Some(Pending::Artifact(a)) => {
                deadline = deadline.min(a.deadline);
                (vec![a.decision.fact(Some(writer.ids()))?], None)
            }
            Some(Pending::Application {
                fact,
                deadline: until,
                ..
            }) => {
                deadline = deadline.min(*until);
                crate::membership::journal::prepared(fact.clone())?
            }
            None => (Vec::new(), None),
        };
        let mut charge = group
            .iter()
            .map(|f| {
                f.deliveries.len()
                    + usize::from(f.subject_kind == connect_durable::session_journal::SUBJECT_WORK)
            })
            .sum::<usize>();
        if let Some(first) = group.first() {
            charge = charge
                .checked_add(
                    connect_durable::session_journal::reply_event_charge(first).map_err(io)?,
                )
                .ok_or_else(Error::storage)?;
        }
        if let Some(v) = &mut effect {
            charge = charge.checked_add(v.charge()).ok_or_else(Error::storage)?;
            group.push(v.fact(&writer, group.first())?);
        }
        let tx = connect_durable::MovementTransaction::new(tx);
        let receipt = (pending.is_some()
            && group.first().is_some_and(|f| {
                !f.is_task_grant_revocation()
                    && !matches!(
                        f.subject_kind,
                        connect_durable::session_journal::SUBJECT_PROVIDER_JOB
                            | connect_durable::session_journal::SUBJECT_PROTECTED_PARENT
                    )
            }))
        .then(|| self.store.reserve_application_receipt(&tx))
        .transpose()?;
        let debit = self.store.reserve_journal_deliveries(&tx, charge)?;
        let stored = match &pending {
            Some(Pending::Application { bytes, .. }) if *bytes != 0 => {
                Some(self.store.reserve_message_bytes(&tx, *bytes)?)
            }
            _ => None,
        };
        let current = owner.current() && now() < deadline;
        let reserved = receipt.is_some();
        let opening = crate::membership::journal::opening_rule::admit(&group, current, reserved)?;
        let member =
            crate::membership::journal::member_rule::admit(proposal, &tx, current, reserved)?;
        let send = crate::messages::journal::rule::admit_staged(&group, current, reserved)?;
        if let Err(error) = writer
            .append_application_group(&tx, &group)
            .map_err(|e| match e {
                connect_durable::Error::Conflict(_) => {
                    conflict("Application request ID is occupied")
                }
                _ => Error::storage(),
            })
        {
            if let Some(member) = member {
                member.rollback(tx, &group)?;
            }
            return Err(error);
        }
        let state = if matches!(&pending, Some(Pending::Artifact(_))) {
            Some(bound.artifacts.state.lock().map_err(io)?)
        } else {
            None
        };
        // A task can reject the paired effect before it invokes commit.
        // Retain rollback custody only until the first commit attempt.
        let mut uncommitted = Some(tx);
        let commit = || {
            if !owner.current() || now() >= deadline {
                return Err(Error::forbidden());
            }
            let seq = uncommitted
                .take()
                .ok_or_else(Error::storage)?
                .commit()
                .map_err(io)?;
            debit.committed();
            if let Some(stored) = stored {
                stored.committed();
            }
            if let Some(receipt) = receipt {
                receipt.committed();
            }
            Ok(seq)
        };
        let outcome = if let Some(v) = effect {
            v.commit(commit)
        } else {
            commit()
        };
        let seq = match outcome {
            Ok(seq) => seq,
            Err(error) => {
                if let (Some(tx), Some(member)) = (uncommitted, member) {
                    member.rollback(tx, &group)?;
                }
                return Err(error);
            }
        };
        let pending = match pending {
            Some(Pending::Application { apply, .. }) => {
                if let Some(opening) = opening {
                    opening.commit(&group, seq)?;
                }
                if let Some(member) = member {
                    member.commit(&group, seq)?;
                }
                if let Some(send) = send {
                    send.commit(&group, seq)?;
                }
                apply(seq)?;
                return bound.recall.committed(seq, &group);
            }
            Some(Pending::Artifact(a)) => a,
            None => return Ok(()),
        };
        let mut state = state.ok_or_else(Error::storage)?;
        let mut earliest = None;
        let d = pending.decision;
        state.apply(d.clone(), seq)?;
        state
            .receipts
            .get(&(d.owner.identity.clone(), d.request.clone()))
            .ok_or_else(Error::storage)?
            .register(&bound.originals)?;
        if let (Action::Range(piece), Some(bytes)) = (&d.action, pending.bytes) {
            if let Some((expiry, size)) = state.uploads.get(&d.id).and_then(|u| {
                u.metadata
                    .expires_at
                    .map(|expiry| (expiry, u.metadata.received))
            }) {
                state
                    .payload_expiry
                    .insert((expiry, d.id.clone()), (size, d.revision));
                earliest = state
                    .payload_expiry
                    .first_key_value()
                    .filter(|((_, id), _)| *id == d.id)
                    .map(|_| expiry);
            }
            state.memory.insert(piece.name.clone(), bytes);
        }
        if matches!(d.action, Action::Delete) {
            if let Some(upload) = state.uploads.get_mut(&d.id) {
                let pieces = std::mem::take(&mut upload.pieces);
                for piece in pieces {
                    state.memory.remove(&piece.name);
                }
            }
        }
        drop(state);
        if let Some(second) = earliest {
            owner.store_changed(&[crate::StoreChange::PayloadExpiry(second)], false, &[]);
        }
        bound.recall.committed(seq, &group)
    }
}

/// Resolve the complete authorized audience in the current transaction.
/// A disappeared member or a crossed tenant invalidates the entire plan.
fn addresses(
    c: &Connection,
    cid: &str,
    resources: &[String],
    identity: &str,
) -> Result<(i64, i64, String, Recipient, Vec<Recipient>)> {
    let rows = if crate::membership::journal::index(c).is_some() {
        let room = crate::membership::journal::room(c, cid)?;
        let mut rows = Vec::with_capacity(resources.len());
        for id in resources {
            let member = crate::audience::member(c, id, cid, true)?;
            let (tenant, key) = crate::identity::directory::keys(c, id, &room.tenant)?;
            rows.push((
                tenant,
                room.key,
                room.tenant.clone(),
                Recipient {
                    identity: id.clone(),
                    key,
                    participant: member.participant_id,
                    epoch: member.membership_epoch,
                },
            ));
        }
        rows
    } else {
        crate::authority_facts::all(c,
        "SELECT i.durable_tenant_k,v.conversation_k,i.durable_principal_k,p.participant_id,p.membership_epoch,i.id,i.tenant_id
         FROM json_each(?2) r JOIN participants p ON p.conversation_id=?1 AND p.identity_id=r.value
         JOIN identities i ON i.id=p.identity_id AND i.tenant_id=p.tenant_id
         JOIN conversations v ON v.id=p.conversation_id AND v.tenant_id=p.tenant_id
         WHERE p.active=1 AND i.revoked=0 ORDER BY r.key",
        params![cid,serde_json::to_string(resources).map_err(io)?],|r| Ok((r.get::<_,i64>(0)?,r.get::<_,i64>(1)?,r.get::<_,String>(6)?,
            Recipient{identity:r.get(5)?,key:r.get(2)?,participant:r.get(3)?,epoch:r.get(4)?})))?
    };
    if rows.len() != resources.len() {
        return Err(Error::forbidden());
    }
    let (tenant, conversation, tenant_name, owner) = rows
        .iter()
        .find(|(_, _, _, r)| r.identity == identity)
        .cloned()
        .ok_or_else(Error::forbidden)?;
    let mut audience = Vec::with_capacity(rows.len());
    for ((t, k, _, r), expected) in rows.into_iter().zip(resources) {
        if tenant != t || conversation != k || &r.identity != expected {
            return Err(Error::forbidden());
        }
        audience.push(r);
    }
    Ok((tenant, conversation, tenant_name, owner, audience))
}

pub(crate) fn mutate(
    c: &Connection,
    actor: &Actor,
    op: &Operation,
    store: &Store,
    context: Option<&TaskLinkContext>,
    hash: &str,
) -> Result<OperationCommit> {
    let cid = op.conversation_id().ok_or_else(Error::forbidden)?;
    let request = op.request_id().ok_or_else(Error::forbidden)?;
    let reg = registry(c)?;
    let mut digest = [0u8; 32];
    hex::decode_to_slice(hash, &mut digest).map_err(io)?;
    if let Some(saved) = reg.answer(&actor.identity_id, request)? {
        saved.authorized(c, actor, context)?;
        if saved.decision.digest != digest {
            return Err(conflict("Original artifact request has different inputs"));
        }
        return Ok(OperationCommit {
            outcome: saved.result.clone().map(Outcome::Artifact),
            new_receipt: false,
        });
    }
    crate::transitions::reject_reserved_id(c, actor, request)?;
    let resources = crate::operations::resources::authorize(c, actor, op, store)?;
    if resources.iter().any(|id| !actor.permits_recipient(id)) {
        return Err(Error::forbidden());
    }
    let (tenant, conversation, tenant_name, owner, audience) =
        addresses(c, cid, &resources, &actor.identity_id)?;
    let at = now();
    let mut deadline = actor.expires_at;
    if let Operation::ArtifactLinkAppend {
        artifact_id, link, ..
    } = op
    {
        deadline = deadline.min(crate::artifact_links::upload_expiry(
            c,
            actor,
            cid,
            artifact_id,
            link,
            context,
            store,
        )?);
    }
    let mut d = Decision {
        owner,
        tenant,
        tenant_name,
        conversation,
        cid: cid.into(),
        id: uuid::Uuid::new_v4().to_string(),
        request: request.into(),
        digest,
        context: context.cloned(),
        revision: 1,
        at,
        scope: op.required_scope().into(),
        action: Action::Unchanged,
        addressed: vec![],
    };
    let mut bytes = None;
    let result = (|| -> Result<Artifact> {
        if let Operation::ArtifactBegin {
            name,
            media_type,
            size,
            sha256,
            expires_at,
            to,
            ..
        } = op
        {
            let artifact = begin(
                actor,
                BeginRequest {
                    conversation_id: cid,
                    name,
                    media_type,
                    size: *size,
                    sha256,
                    expires_at: *expires_at,
                },
                store,
            )?;
            let mut state = reg.state.lock().map_err(io)?;
            state.expire(at)?;
            let available = state
                .reserved
                .checked_add(*size)
                .is_some_and(|v| v <= store.limits.artifact_bytes);
            super::rules::begin(at < deadline, available, audience.contains(&d.owner))?;
            d.id = artifact.id.clone();
            d.action = Action::Begin {
                metadata: artifact.clone(),
                audience,
                to: to.clone(),
                requested: *expires_at,
            };
            return Ok(artifact);
        }
        let id = match op {
            Operation::ArtifactAppend { artifact_id, .. }
            | Operation::ArtifactLinkAppend { artifact_id, .. }
            | Operation::ArtifactDelete { artifact_id, .. }
            | Operation::ArtifactFinish { artifact_id, .. } => artifact_id,
            _ => return Err(Error::forbidden()),
        };
        d.id = id.clone();
        let (mut a, revision) = reg.metadata(cid, id)?;
        d.revision = revision;
        if a.owner_id != actor.identity_id {
            return Err(Error::forbidden());
        }
        if !matches!(op, Operation::ArtifactDelete { .. }) {
            if expired(&a) {
                return Err(Error::forbidden());
            }
            if let Some(expiry) = a.expires_at {
                deadline = deadline.min(expiry);
            }
        }
        if !matches!(op, Operation::ArtifactFinish { .. } if a.state == "ready")
            && !matches!(op, Operation::ArtifactDelete { .. } if a.state == "deleted")
        {
            let room = reg.state.lock().map_err(io)?.receipts.len() as u64;
            super::rules::request(
                op,
                &a,
                revision,
                at,
                at < deadline,
                room < store.limits.operation_receipts,
            )?;
        }
        match op {
            Operation::ArtifactAppend { data, .. } | Operation::ArtifactLinkAppend { data, .. } => {
                let (piece, memory) = store.uploads.range(&a, revision, data)?;
                bytes = memory;
                a.received += piece.size;
                d.action = Action::Range(piece);
            }
            Operation::ArtifactFinish { .. } => {
                if a.state == "ready" {
                    return Ok(a);
                }
                store
                    .uploads
                    .verified_blob(&a, revision, at, at < deadline)?;
                a.state = "ready".into();
                d.action = Action::Publish;
            }
            Operation::ArtifactDelete { .. } => {
                if a.state == "deleted" {
                    return Ok(a);
                }
                a.state = "deleted".into();
                a.received = 0;
                d.action = Action::Delete;
            }
            _ => return Err(Error::forbidden()),
        }
        d.revision += 1;
        if matches!(d.action, Action::Publish | Action::Delete) {
            d.addressed = audience;
        }
        Ok(a)
    })();
    if let Err(e) = &result {
        if matches!(
            e.code.as_str(),
            "storage-unavailable" | "forbidden" | "authority-busy" | "capacity-exceeded"
        ) {
            return Err(e.clone());
        }
        let retained = match op {
            Operation::ArtifactAppend { offset, .. }
            | Operation::ArtifactLinkAppend { offset, .. } => Operation::ArtifactAppend {
                request_id: d.request.clone(),
                conversation_id: d.cid.clone(),
                artifact_id: d.id.clone(),
                offset: *offset,
                data: String::new(),
            },
            other => other.clone(),
        };
        d.action = Action::Rejected {
            error: e.clone(),
            operation: Box::new(retained),
            resources,
        };
        d.addressed.clear();
        bytes = None;
    }
    if reg.state.lock().map_err(io)?.receipts.len() as u64 >= store.limits.operation_receipts {
        return Err(Error::new(
            "capacity-exceeded",
            "Artifact receipt capacity reached",
        ));
    }
    if matches!(d.action, Action::Delete) {
        store
            .authority_writer_boundary
            .stage_given_content(&d.cid)?;
    }
    let mut pending = store.uploads.pending.lock().map_err(io)?;
    if pending.is_some() {
        return Err(Error::storage());
    }
    *pending = Some(Pending::Artifact(Prepared {
        decision: Arc::new(d),
        deadline,
        bytes,
    }));
    Ok(OperationCommit {
        outcome: result.map(Outcome::Artifact),
        new_receipt: true,
    })
}
