//! Signed private enrollment decisions. Approval reserves both public names.
//! A completion closes its own reservation without consuming another receipt.
use super::*;
use crate::operations::application::{self, Original, Originals};
use connect_durable::{
    movement_ledger::session_address,
    session_journal::{Entry, Fact, Phase, SUBJECT_PROVISIONING},
    Durable, MovementTransaction,
};
use connect_protocol::transitions::{OperationRecord, OperationState};
use serde::{Deserialize, Serialize};
use serde_json::json;

fn err<T>(_: T) -> Error {
    Error::storage()
}
#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct Proof {
    pub(crate) tenant: String,
    tenant_key: i64,
    principal: i64,
    owner: String,
    enrollment_id: String,
    endpoint: String,
    approval: String,
    completion: String,
    digest: String,
    created: i64,
    expires: i64,
    at: i64,
    decision: Decision,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    approval_row: Option<Box<Row>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    issued: Option<Box<crate::identity::grants::Issued>>,
}
#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
enum Decision {
    Approved,
    Accepted,
    Completed {
        credential: String,
        device: String,
        key: String,
    },
    Failed,
    Cancelled,
    Revoked {
        id: String,
        credential: Option<String>,
        cancel: Option<Box<Proof>>,
    },
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Signed {
    enrollment: Proof,
    witness: [u8; 32],
}

impl Proof {
    fn id(&self) -> &str {
        match &self.decision {
            Decision::Approved => &self.approval,
            Decision::Revoked { id, .. } => id,
            _ => &self.completion,
        }
    }
    pub(crate) fn original(&self) -> Original {
        let (command, result) = match &self.decision {
            Decision::Approved => (
                "enrollment.approve",
                Some(json!({"enrollment_id":self.enrollment_id,"endpoint_id":self.endpoint})),
            ),
            Decision::Revoked { credential, .. } => (
                "enrollment.revoke",
                Some(json!({"enrollment_id":self.enrollment_id,
                "credential_id":credential,"revoked":true})),
            ),
            Decision::Completed {
                credential,
                device,
                key,
            } => (
                "enrollment.complete",
                Some(json!({"enrollment_id":self.enrollment_id,
                "endpoint_id":self.endpoint,"credential_id":credential,"device_id":device,"key_id":key,
                "issued_at":self.at,"expires_at":self.expires})),
            ),
            _ => ("enrollment.complete", None),
        };
        Original {
            tenant: self.tenant.clone(),
            owner: self.owner.clone(),
            id: self.id().into(),
            command: command.into(),
            digest: self.digest.clone(),
            conversation: None,
            at: self.created,
            receipt: None,
            result,
        }
    }
    pub(crate) fn project(&self, r: &mut OperationRecord) -> Result<()> {
        r.state = match self.decision {
            Decision::Accepted => OperationState::Accepted,
            Decision::Failed => OperationState::Failed,
            Decision::Cancelled => OperationState::Cancelled,
            _ => OperationState::Completed,
        };
        r.updated_at = self.at;
        r.expires_at = Some(self.expires);
        if self.settlement() {
            r.revision = 2
        }
        Ok(())
    }
    pub(crate) fn settlement(&self) -> bool {
        matches!(
            self.decision,
            Decision::Completed { .. } | Decision::Failed | Decision::Cancelled
        )
    }
    pub(crate) fn accepts(&self, next: &Proof) -> bool {
        if !matches!(self.decision, Decision::Accepted) || !next.settlement() || next.at < self.at {
            return false;
        }
        let mut expected = self.clone();
        expected.at = next.at;
        expected.decision = next.decision.clone();
        expected.issued = next.issued.clone();
        expected == *next
    }
    pub(crate) fn cancellation(&self) -> Option<Proof> {
        match &self.decision {
            Decision::Revoked { cancel, .. } => cancel.as_deref().cloned(),
            _ => None,
        }
    }
    pub(super) fn issuing(mut self, grant: crate::identity::grants::Issued) -> Self {
        self.issued = Some(Box::new(grant));
        self
    }
    pub(crate) fn publish(&self, index: &Originals, record: &str) -> Result<()> {
        let rows = &index.enrollment_rows;
        if let Some(row) = &self.approval_row {
            self.check_row(row)?;
            return rows.approve((**row).clone(), (self.tenant_key, self.principal), self.at);
        }
        let Some(mut row) = rows.get(&self.enrollment_id)? else {
            if self.issued.is_some() {
                return Err(Error::storage());
            }
            return Ok(());
        };
        if !matches!(self.decision, Decision::Revoked { .. }) {
            self.check_row(&row)?;
        }
        match &self.decision {
            Decision::Approved => Err(Error::storage()),
            Decision::Accepted if row.state == "pending" => Ok(()),
            Decision::Accepted => Err(Error::storage()),
            Decision::Completed {
                credential,
                device,
                key,
            } => {
                let grant = self.issued.as_deref().ok_or_else(Error::storage)?;
                if credential != &grant.id
                    || self.at != grant.issued
                    || device != &row.request.device.id
                    || key != &row.request.key_id
                {
                    return Err(Error::storage());
                }
                installed::complete(index, row, grant.clone(), record)
            }
            Decision::Failed => {
                if self.at >= row.request.challenge_expires_at {
                    row.state = "expired".into()
                } else if row.attempts == 4 {
                    row.state = "exhausted".into();
                    row.attempts = 5;
                } else {
                    return Err(Error::storage());
                }
                rows.save(row)
            }
            Decision::Cancelled => {
                row.state = "cancelled".into();
                rows.save(row)
            }
            Decision::Revoked {
                credential, cancel, ..
            } => {
                if row.tenant != self.tenant
                    || row.endpoint != self.endpoint
                    || &row.credential != credential
                    || row.request.operation_id != self.approval
                    || row.request.completion_operation_id != self.completion
                    || (row.state == "cancelled") != cancel.is_some()
                    || row.state == "pending"
                {
                    return Err(Error::storage());
                }
                if let Some(id) = credential {
                    index
                        .resources
                        .withdraw_enrollment(&row.request.key_id, id)?;
                    if index.credentials.get(id)?.is_some() {
                        index.credentials.withdraw(id, &row.request.identity_id)?;
                    } else {
                        index
                            .credentials
                            .withdraw_bootstrap(id, &row.request.identity_id)?;
                    }
                }
                row.state = "revoked".into();
                rows.save(row)
            }
        }
    }
    fn validate(&self) -> Result<()> {
        if (self.approval_row.is_some() && !matches!(self.decision, Decision::Approved))
            || (self.issued.is_some() && !matches!(self.decision, Decision::Completed { .. }))
        {
            return Err(Error::storage());
        }
        if self.tenant_key <= 0
            || self.principal <= 0
            || self.owner.is_empty()
            || self.tenant.is_empty()
            || self.enrollment_id.is_empty()
            || self.endpoint.is_empty()
            || self.approval == self.completion
            || self.created <= 0
            || self.at < self.created
            || self.expires <= self.created
            || (!self.settlement() && self.created != self.at)
            || self.digest.len() != 64
        {
            return Err(Error::storage());
        }
        for id in [&self.approval, &self.completion, self.id()] {
            connect_protocol::transitions::id(id).map_err(err)?;
        }
        match &self.decision {
            Decision::Completed {
                credential,
                device,
                key,
            } if credential.is_empty()
                || device.is_empty()
                || key.is_empty()
                || self.at >= self.expires =>
            {
                return Err(Error::storage())
            }
            Decision::Revoked {
                credential, cancel, ..
            } => {
                let intent = crate::provisioning::canonical_json(
                    &json!({"enrollment_id":self.enrollment_id}),
                )?;
                if digest(&intent) != self.digest {
                    return Err(Error::storage());
                }
                if let Some(cancel) = cancel {
                    if credential.is_some()
                        || !matches!(cancel.decision, Decision::Cancelled)
                        || cancel.enrollment_id != self.enrollment_id
                        || cancel.tenant != self.tenant
                        || cancel.tenant_key != self.tenant_key
                        || cancel.approval != self.approval
                        || cancel.completion != self.completion
                        || cancel.at != self.at
                        || cancel.endpoint != self.endpoint
                    {
                        return Err(Error::storage());
                    }
                }
            }
            Decision::Cancelled => return Err(Error::storage()),
            _ => {}
        }
        Ok(())
    }
    fn seal(&self, writer: &Durable) -> Result<[u8; 32]> {
        let bytes = serde_json::to_vec(&("enrollment/v1", self)).map_err(err)?;
        Ok(writer
            .ids()
            .close_witness(&writer.installation_id(), &bytes))
    }
    fn fact(&self, body: Vec<u8>) -> Result<Fact> {
        self.validate()?;
        let mutation_id = if self.settlement() {
            format!("enrollment_progress_{}", digest(&self.enrollment_id))
        } else {
            self.id().into()
        };
        Ok(Fact {
            tenant_k: self.tenant_key,
            actor_k: self.principal,
            conversation_k: None,
            session_k: None,
            subject_kind: SUBJECT_PROVISIONING,
            subject_k: session_address(self.tenant_key, self.principal, &self.enrollment_id),
            revision: Some(if self.settlement() { 2 } else { 1 }),
            occurred_ms: self.at.checked_mul(1000).ok_or_else(Error::storage)?,
            phase: Phase::Immediate {
                mutation_id,
                digest: hex::decode(&self.digest)
                    .map_err(err)?
                    .try_into()
                    .map_err(err)?,
            },
            body,
            deliveries: vec![],
        })
    }
    fn check_row(&self, row: &Row) -> Result<()> {
        if self.tenant != row.tenant
            || self.owner != row.issuer_identity
            || self.enrollment_id != row.id
            || self.endpoint != row.endpoint
            || self.approval != row.request.operation_id
            || self.completion != row.request.completion_operation_id
            || self.digest != row.digest
            || self.expires != row.request.credential_expires_at
        {
            return Err(conflict());
        }
        Ok(())
    }
}
pub(crate) fn matches(e: &Entry) -> bool {
    e.fact.subject_kind == SUBJECT_PROVISIONING && e.fact.body.starts_with(b"{\"enrollment\":")
}
fn decode(e: &Entry) -> Result<Signed> {
    let signed: Signed = serde_json::from_slice(&e.fact.body).map_err(err)?;
    if signed.enrollment.fact(e.fact.body.clone())? != e.fact {
        return Err(Error::storage());
    }
    Ok(signed)
}
pub(crate) fn check(e: &Entry) -> Result<()> {
    decode(e).map(|_| ())
}
pub(crate) fn verify(writer: &Durable, e: &Entry) -> Result<Proof> {
    let value = decode(e)?;
    if value.witness != value.enrollment.seal(writer)? {
        return Err(Error::storage());
    }
    Ok(value.enrollment)
}

/// Reconstruct only the signed credential binding for private attempt
/// history. Full enrollment activation owns reservations and device state.
pub(crate) fn inspect(
    c: &Connection,
    entry: &Entry,
    verifier: &connect_durable::InstallationVerifier,
    index: &Originals,
) -> Result<()> {
    let Signed {
        enrollment: p,
        witness,
    } = decode(entry)?;
    let bytes = serde_json::to_vec(&("enrollment/v1", &p)).map_err(err)?;
    if !verifier.verify(&bytes, &witness) {
        return Err(Error::storage());
    }
    let admin = index.identities.get(&p.owner).map_err(err)?;
    if admin.keys != Some((p.tenant_key, p.principal)) || admin.tenant_id != p.tenant {
        return Err(Error::storage());
    }
    match &p.decision {
        Decision::Completed {
            credential,
            device,
            key,
        } => {
            let record = p.original().record()?;
            let grant = p.issued.ok_or_else(Error::storage)?;
            let binding = grant.enrollment.as_deref().ok_or_else(Error::storage)?;
            let child = index.identities.get(&grant.identity).map_err(err)?;
            if grant.id != *credential
                || grant.tenant != p.tenant
                || grant.issued != p.at
                || grant.expires != p.expires
                || grant.metadata(p.at)?.installation_id != index.identities.installation()?
                || child.keys != Some(grant.keys)
                || child.tenant_id != p.tenant
                || binding.identity_id != grant.identity
                || binding.enrollment_id != p.enrollment_id
                || binding.endpoint_id != p.endpoint
                || binding.device_id != *device
                || binding.key_id != *key
            {
                return Err(Error::storage());
            }
            // A reservation adopted at activation keeps its bootstrap record.
            if binding.completion_record_id != record
                && !c
                    .query_row(
                        "SELECT EXISTS(SELECT 1 FROM main.operations WHERE record_id=?1
                 AND tenant_id=?2 AND owner_id=?3 AND operation_id=?4 AND digest=?5
                 AND command_type='enrollment.complete' AND state='accepted')",
                        params![
                            binding.completion_record_id,
                            p.tenant,
                            p.owner,
                            p.completion,
                            p.digest
                        ],
                        |r| r.get::<_, bool>(0),
                    )
                    .map_err(err)?
            {
                return Err(Error::storage());
            }
            index.credentials.issue(*grant)
        }
        Decision::Revoked {
            credential: Some(id),
            ..
        } => {
            if let Some(grant) = index.credentials.get(id)? {
                let binding = grant.enrollment.as_deref().ok_or_else(Error::storage)?;
                if grant.tenant != p.tenant
                    || binding.enrollment_id != p.enrollment_id
                    || binding.endpoint_id != p.endpoint
                {
                    return Err(Error::storage());
                }
                index.credentials.withdraw(id, &grant.identity)
            } else {
                let child: String = c
                    .query_row(
                        "SELECT identity_id FROM main.credentials WHERE id=?1",
                        [id],
                        |r| r.get(0),
                    )
                    .map_err(err)?;
                index.credentials.withdraw_bootstrap(id, &child)
            }
        }
        _ => Ok(()),
    }
}

pub(crate) fn group(proofs: &[Proof]) -> Result<()> {
    match proofs {
        [approval, reservation] if matches!(approval.decision, Decision::Approved) => {
            let mut expected = approval.clone();
            expected.decision = Decision::Accepted;
            expected.approval_row = None;
            if expected != *reservation {
                return Err(Error::storage());
            }
        }
        [p] if matches!(
            p.decision,
            Decision::Completed { .. } | Decision::Failed | Decision::Revoked { .. }
        ) => {}
        _ => return Err(Error::storage()),
    }
    Ok(())
}

#[derive(Default)]
pub(crate) struct Replay(Option<(i64, Proof)>);
impl Replay {
    pub(crate) fn fold(
        &mut self,
        writer: &Durable,
        e: &Entry,
        originals: &Originals,
    ) -> Result<bool> {
        if !matches(e) {
            return Ok(false);
        }
        let p = verify(writer, e)?;
        if let Some((previous, approval)) = self.0.take() {
            if previous.checked_add(1) != Some(e.seq) {
                return Err(Error::storage());
            }
            originals.install_enrollments(vec![approval, p])?;
        } else if matches!(p.decision, Decision::Approved) {
            self.0 = Some((e.seq, p));
        } else {
            originals.install_enrollments(vec![p])?
        }
        Ok(true)
    }
    pub(crate) fn finish(self) -> Result<()> {
        if self.0.is_some() {
            return Err(Error::storage());
        }
        Ok(())
    }
}

// During startup the direct directory needs the verified completion before
// the installed writer can be published. Tie the loan to this one connection.
thread_local! {
    static RESTORING:std::cell::RefCell<Option<(usize,Arc<Originals>)>>=const{std::cell::RefCell::new(None)};
}
pub(crate) fn during_recovery<T>(
    c: &mut Connection,
    originals: &Arc<Originals>,
    f: impl FnOnce(&mut Connection) -> Result<T>,
) -> Result<T> {
    struct Clear;
    impl Drop for Clear {
        fn drop(&mut self) {
            RESTORING.with(|v| {
                v.borrow_mut().take();
            });
        }
    }
    if RESTORING.with(|v| v.borrow().is_some()) {
        return Err(Error::storage());
    }
    RESTORING
        .with(|v| *v.borrow_mut() = Some((c as *const Connection as usize, originals.clone())));
    let _clear = Clear;
    f(c)
}
/// Only this connection may use the unpublished, authenticated originals
/// while rebuilding enrollment, issuer and delegated credential bindings.
pub(crate) fn index(c: &Connection) -> Option<Arc<Originals>> {
    application::installed(c).or_else(|| {
        RESTORING.with(|v| {
            v.borrow()
                .as_ref()
                .filter(|(ptr, _)| *ptr == c as *const Connection as usize)
                .map(|(_, index)| index.clone())
        })
    })
}
pub(super) fn installed(c: &Connection) -> bool {
    application::installed(c).is_some()
}
fn saved(c: &Connection, row: &Row) -> Result<Option<(String, Proof)>> {
    let Some(index) = index(c) else {
        return Ok(None);
    };
    let Some((record, p)) = index.enrollment(
        &row.tenant,
        &row.issuer_identity,
        &row.request.completion_operation_id,
    )?
    else {
        return Ok(None);
    };
    p.check_row(row)?;
    let (_, approval) = index
        .enrollment(&row.tenant, &row.issuer_identity, &row.request.operation_id)?
        .ok_or_else(conflict)?;
    approval.check_row(row)?;
    if !matches!(approval.decision, Decision::Approved) || approval.created != p.created {
        return Err(conflict());
    }
    Ok(Some((record, p)))
}
pub(super) fn attempt_keys(c: &Connection, row: &Row) -> Result<(i64, i64)> {
    let (_, p) = saved(c, row)?.ok_or_else(conflict)?;
    if !matches!(p.decision, Decision::Accepted) {
        return Err(conflict());
    }
    Ok((p.tenant_key, p.principal))
}
pub(super) fn checked(c: &Connection, row: &Row, completed: bool) -> Result<Option<String>> {
    let Some((record, p)) = saved(c, row)? else {
        return Ok(None);
    };
    match p.decision {
        Decision::Accepted if !completed => {}
        Decision::Completed {
            credential,
            device,
            key,
        } if completed
            && row.credential.as_ref() == Some(&credential)
            && row.issued_at == Some(p.at)
            && row.request.device.id == device
            && row.request.key_id == key => {}
        _ => return Err(Error::forbidden()),
    }
    Ok(Some(record))
}
fn base(c: &Connection, actor: &Actor, row: &Row) -> Result<Proof> {
    let (tenant_key, principal) =
        crate::identity::directory::keys(c, &actor.identity_id, &row.tenant)?;
    let at = crate::now();
    Ok(Proof {
        tenant: row.tenant.clone(),
        tenant_key,
        principal,
        owner: actor.identity_id.clone(),
        enrollment_id: row.id.clone(),
        endpoint: row.endpoint.clone(),
        approval: row.request.operation_id.clone(),
        completion: row.request.completion_operation_id.clone(),
        created: at,
        at,
        expires: row.request.credential_expires_at,
        digest: row.digest.clone(),
        decision: Decision::Approved,
        approval_row: None,
        issued: None,
    })
}
/// Adopt valid bootstrap reservations once. Preserve both original receipt
/// names and attempt counts. No bootstrap row is updated on settlement.
pub(crate) fn bootstrap(c: &Connection, index: &Originals) -> Result<()> {
    index.enrollment_rows.bootstrap(c)?;
    // Keep reservations even when receipt retention removed the original.
    // Only a complete authenticated pair can resume a pending enrollment.
    let mut query=c.prepare("SELECT e.id,i.durable_tenant_k,i.durable_principal_k,
            a.record_id,b.record_id,a.created_at,
            COALESCE(a.command_type='enrollment.approve' AND a.state='completed'
            AND a.digest=e.intent_digest AND b.digest=e.intent_digest AND b.command_type='enrollment.complete'
            AND ((e.state='pending' AND b.state='accepted') OR (e.state='completed' AND b.state='completed'))
            AND a.tombstoned=0 AND b.tombstoned=0 AND b.cancel_requested=0
            AND i.durable_tenant_k>0 AND i.durable_principal_k>0,0)
        FROM client_enrollments e LEFT JOIN identities i ON i.id=e.issuer_identity_id AND i.tenant_id=e.tenant_id
        LEFT JOIN operations a ON a.tenant_id=e.tenant_id AND a.owner_id=e.issuer_identity_id AND a.operation_id=e.approve_operation_id
        LEFT JOIN operations b ON b.tenant_id=e.tenant_id AND b.owner_id=e.issuer_identity_id AND b.operation_id=e.complete_operation_id
        ORDER BY a.created_at,e.id").map_err(err)?;
    let mut entries = query.query([]).map_err(err)?;
    while let Some(r) = entries.next().map_err(err)? {
        let id: String = r.get(0).map_err(err)?;
        let mut row = load(c, &id)?;
        let keys = (
            r.get::<_, Option<i64>>(1).map_err(err)?.unwrap_or(0),
            r.get::<_, Option<i64>>(2).map_err(err)?.unwrap_or(0),
        );
        let live: bool = r.get(6).map_err(err)?;
        if !live || row.state != "pending" {
            let record = if live {
                Some(r.get(4).map_err(err)?)
            } else {
                None
            };
            index.enrollment_rows.restore_history(row, keys, record)?;
            continue;
        }
        let at = r.get(5).map_err(err)?;
        let attempts = std::mem::take(&mut row.attempts);
        let mut proof = Proof {
            tenant: row.tenant.clone(),
            tenant_key: keys.0,
            principal: keys.1,
            owner: row.issuer_identity.clone(),
            enrollment_id: id.clone(),
            endpoint: row.endpoint.clone(),
            approval: row.request.operation_id.clone(),
            completion: row.request.completion_operation_id.clone(),
            created: at,
            at,
            expires: row.request.credential_expires_at,
            digest: row.digest.clone(),
            decision: Decision::Approved,
            approval_row: None,
            issued: None,
        };
        proof.validate()?;
        let mut reservation = proof.clone();
        reservation.decision = Decision::Accepted;
        proof.approval_row = Some(Box::new(row));
        index.install_enrollment_group(
            vec![proof, reservation],
            Some([r.get(3).map_err(err)?, r.get(4).map_err(err)?]),
        )?;
        for number in 1..=attempts {
            index.enrollment_rows.attempt(&id, keys, number)?;
        }
    }
    Ok(())
}
pub(super) fn approve(c: &Connection, actor: &Actor, row: &Row) -> Result<Vec<Proof>> {
    let mut approval = base(c, actor, row)?;
    let mut reservation = approval.clone();
    reservation.decision = Decision::Accepted;
    approval.approval_row = Some(Box::new(row.clone()));
    Ok(vec![approval, reservation])
}
pub(super) fn settlement(c: &Connection, row: &Row) -> Result<Option<Proof>> {
    let Some((_, mut p)) = saved(c, row)? else {
        return Ok(None);
    };
    if !matches!(p.decision, Decision::Accepted) {
        return Err(conflict());
    }
    p.at = row.issued_at.unwrap_or_else(crate::now);
    p.decision = if let Some(credential) = &row.credential {
        Decision::Completed {
            credential: credential.clone(),
            device: row.request.device.id.clone(),
            key: row.request.key_id.clone(),
        }
    } else {
        Decision::Failed
    };
    Ok(Some(p))
}
pub(super) fn recorded_revoke(
    c: &Connection,
    actor: &Actor,
    row: &Row,
    id: &str,
    intent: &str,
) -> Result<bool> {
    let Some(index) = application::installed(c) else {
        return Ok(false);
    };
    let Some((_, p)) = index.enrollment(&row.tenant, &actor.identity_id, id)? else {
        return index.enrollment_rows.revocation(
            &row.tenant,
            &actor.identity_id,
            id,
            &digest(intent),
        );
    };
    if p.digest != digest(intent)
        || p.enrollment_id != row.id
        || p.endpoint != row.endpoint
        || row.state != "revoked"
        || !matches!(p.decision,Decision::Revoked{credential,..} if credential==row.credential)
    {
        return Err(conflict());
    }
    Ok(true)
}
pub(super) fn revoke(
    c: &Connection,
    actor: &Actor,
    row: &Row,
    id: &str,
    intent: &str,
) -> Result<Proof> {
    let mut p = base(c, actor, row)?;
    p.digest = digest(intent);
    p.expires = actor.expires_at;
    let cancel = if row.state == "pending" {
        let Some((_, mut prior)) = saved(c, row)? else {
            return Err(conflict());
        };
        if !matches!(prior.decision, Decision::Accepted) {
            return Err(conflict());
        }
        prior.at = p.at;
        prior.decision = Decision::Cancelled;
        Some(Box::new(prior))
    } else {
        None
    };
    p.decision = Decision::Revoked {
        id: id.into(),
        credential: row.credential.clone(),
        cancel,
    };
    Ok(p)
}
pub(super) fn commit(
    store: &Store,
    tx: rusqlite::Transaction<'_>,
    actor: &Actor,
    proofs: Vec<Proof>,
    until: i64,
) -> Result<()> {
    if proofs.is_empty() {
        return tx.commit().map_err(err);
    }
    group(&proofs)?;
    let owner = store.require_runtime_owner()?;
    let bound = owner.session_writer.get().ok_or_else(Error::storage)?;
    let writer = bound.durable.upgrade().ok_or_else(Error::storage)?;
    let tx = MovementTransaction::new(tx);
    let mut facts = Vec::new();
    let mut debits = vec![];
    for proof in &proofs {
        if proof.owner != actor.identity_id {
            return Err(Error::forbidden());
        }
        let value = Signed {
            enrollment: proof.clone(),
            witness: proof.seal(&writer)?,
        };
        facts.push(proof.fact(serde_json::to_vec(&value).map_err(err)?)?);
        if !proof.settlement() {
            debits.push(store.reserve_application_receipt(&tx)?)
        }
    }
    writer
        .append_application_group(&tx, &facts)
        .map_err(|e| match e {
            connect_durable::Error::Conflict(_) => conflict(),
            _ => Error::storage(),
        })?;
    if !owner.current() || crate::now() >= until.min(actor.expires_at) {
        return Err(Error::unauthorized());
    }
    tx.commit().map_err(err)?;
    for debit in debits {
        debit.committed()
    }
    bound.originals.install_enrollments(proofs)
}

#[cfg(test)]
mod tests {
    use super::*;
    fn approved() -> Proof {
        Proof {
            tenant: "tenant".into(),
            tenant_key: 1,
            principal: 2,
            owner: "admin".into(),
            enrollment_id: "enrollment".into(),
            endpoint: "endpoint".into(),
            approval: "approve".into(),
            completion: "complete".into(),
            digest: digest("intent"),
            created: 10,
            expires: 99,
            at: 10,
            decision: Decision::Approved,
            approval_row: None,
            issued: None,
        }
    }
    #[test]
    fn approval_reserves_both_names_and_cannot_be_crossed_with_another_device() {
        let index = Originals::default();
        let a = approved();
        let mut r = a.clone();
        r.decision = Decision::Accepted;
        assert!(group(std::slice::from_ref(&r)).is_err());
        let mut crossed = r.clone();
        crossed.endpoint = "another".into();
        assert!(group(&[a.clone(), crossed]).is_err());
        index.install_enrollments(vec![a, r.clone()]).unwrap();
        let (before, _) = index
            .enrollment("tenant", "admin", "complete")
            .unwrap()
            .unwrap();
        let mut settled = r.clone();
        settled.at = 12;
        settled.decision = Decision::Completed {
            credential: "child".into(),
            key: "public-key-id".into(),
            device: "device".into(),
        };
        let mut changed = settled.clone();
        changed.digest = digest("different");
        assert!(index.install_enrollments(vec![changed]).is_err());
        index.install_enrollments(vec![settled.clone()]).unwrap();
        assert!(index.install_enrollments(vec![settled]).is_err());
        let (after, p) = index
            .enrollment("tenant", "admin", "complete")
            .unwrap()
            .unwrap();
        assert_eq!(after, before);
        assert!(matches!(p.decision, Decision::Completed { .. }));
        assert!(index.enrollment("other", "admin", "complete").is_err());
    }
    #[test]
    fn a_cancelled_enrollment_cannot_issue_later() {
        let mut r = approved();
        r.decision = Decision::Accepted;
        let mut cancelled = r.clone();
        cancelled.at = 11;
        cancelled.decision = Decision::Cancelled;
        assert!(r.accepts(&cancelled));
        let mut next = r;
        next.at = 12;
        next.decision = Decision::Completed {
            credential: "child".into(),
            device: "device".into(),
            key: "id".into(),
        };
        assert!(!cancelled.accepts(&next));
        assert!(group(&[cancelled]).is_err());
    }
}
