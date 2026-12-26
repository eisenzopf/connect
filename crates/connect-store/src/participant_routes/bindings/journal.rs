//! The installation key authenticates private addresses and consent. Live
//! publication and activation share validation and the typed reducer.
use super::*;
use crate::operations::{application::Original, receipts::Saved, OperationCommit};
use connect_durable::{
    movement_ledger::session_address,
    session_journal::{routing_recovery, Entry, Fact, Phase, MAX_BATCH_BYTES, SUBJECT_ROUTING},
    MovementTransaction,
};
use connect_protocol::{Operation, Outcome};
use sha2::{Digest, Sha256};

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Change {
    Manifest(connect_connector_api::manifest::Manifest),
    Message(Route),
    Voice(VoiceRoute),
    Bind(Vec<Binding>),
    Sms(SmsChange),
    Pairing(crate::contacts::Proof),
    Presence {
        operation: Operation,
        tenant: String,
        owner: String,
        digest: String,
        resources: Vec<String>,
        task: Option<String>,
        grant: Option<String>,
        result: Result<Availability>,
    },
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Decision {
    installation: String,
    tenant: i64,
    principal: i64,
    at: i64,
    change: Change,
}
impl Decision {
    fn fact(&self, body: Vec<u8>) -> Result<Fact> {
        if body.len() > MAX_BATCH_BYTES {
            return Err(Error::new(
                "capacity-exceeded",
                "Private route decision exceeds the journal limit",
            ));
        }
        let digest: [u8; 32] = Sha256::digest(&body).into();
        let (mutation_id, revision) = match &self.change {
            Change::Presence {
                operation: Operation::AvailabilitySet { request_id, .. },
                ..
            } => (request_id.clone(), 2),
            Change::Presence { .. } => return Err(Error::storage()),
            Change::Pairing(p) => (p.request.clone(), 2),
            _ => (format!("route_{}", hex::encode(digest)), 1),
        };
        Ok(Fact {
            tenant_k: self.tenant,
            actor_k: self.principal,
            conversation_k: None,
            session_k: None,
            subject_k: session_address(self.tenant, self.principal, &mutation_id),
            subject_kind: SUBJECT_ROUTING,
            revision: Some(revision),
            occurred_ms: self.at.checked_mul(1000).ok_or_else(Error::storage)?,
            phase: Phase::Immediate {
                mutation_id,
                digest,
            },
            body,
            deliveries: vec![],
        })
    }
    fn seal(&self, vault: &crate::protected_sdp::Vault) -> Result<Fact> {
        let bytes = serde_json::to_vec(&self).map_err(err)?;
        self.fact(vault.seal_provider(bytes)?)
    }
    fn validate(&self, s: &State, limit: u64) -> Result<bool> {
        if self.installation != s.installation
            || self.tenant <= 0
            || self.at <= 0
            || self.principal < 0
            || (self.principal == 0) != matches!(&self.change, Change::Sms(_) | Change::Manifest(_))
            || (self.principal == 0) != (self.tenant == i64::MAX)
        {
            return Err(Error::storage());
        }
        match &self.change {
            Change::Manifest(v) => {
                v.validate().map_err(err)?;
                if let Some(old) = s.manifests.get(&v.name) {
                    if old != v {
                        return Err(Error::new(
                            "conflict",
                            "Connector manifest differs from persisted contract",
                        ));
                    }
                    return Ok(false);
                }
            }
            Change::Voice(v) => {
                if let Some(old) = s.voice.get(&v.id) {
                    let mut expected = old.clone();
                    expected.enabled = v.enabled;
                    if expected != *v {
                        return Err(conflict());
                    }
                    return Ok(old.enabled != v.enabled);
                }
            }
            Change::Message(v) => {
                if let Some(old) = s.routes.get(&v.id) {
                    let mut expected = old.clone();
                    expected.enabled = v.enabled;
                    if expected != *v {
                        return Err(conflict());
                    }
                    return Ok(old.enabled != v.enabled);
                }
            }
            Change::Bind(values) => {
                let mut ids = BTreeSet::new();
                let mut changed = false;
                for v in values {
                    let id = &v.policy.route_id;
                    if !ids.insert(id) || !s.routes.contains_key(id) {
                        return Err(conflict());
                    }
                    match s.bindings.get(id) {
                        Some(old) if old != v => return Err(conflict()),
                        Some(_) => (),
                        None => changed = true,
                    }
                }
                return Ok(changed);
            }
            Change::Sms(v) => return s.sms.validate(v, limit),
            Change::Pairing(p) => {
                if s.receipts
                    .contains_key(&(p.actor.clone(), p.request.clone()))
                {
                    return Err(Error::storage());
                }
            }
            Change::Presence {
                operation,
                owner,
                result,
                ..
            } => {
                let id = operation.request_id().ok_or_else(Error::storage)?;
                if s.receipts.contains_key(&(owner.clone(), id.into()))
                    || result
                        .as_ref()
                        .is_ok_and(|a| a.identity_id != *owner || a.observed_at != Some(self.at))
                {
                    return Err(Error::storage());
                }
            }
        }
        Ok(true)
    }
    fn apply(self, s: &mut State, index: &Originals, seq: i64) -> Result<()> {
        match self.change {
            Change::Manifest(v) => {
                s.manifests.insert(v.name.clone(), v);
            }
            Change::Voice(r) => s.voice(r),
            Change::Message(r) => s.message(r),
            Change::Bind(values) => {
                for v in values {
                    s.bindings.insert(v.policy.route_id.clone(), v);
                }
            }
            Change::Sms(v) => s.sms.apply(v, seq, self.at)?,
            Change::Pairing(p) => {
                let step = p.reduce(&s.pairings, self.at)?;
                publish_pairing(s, index, p, self.at, step)?;
            }
            Change::Presence {
                operation,
                owner,
                tenant,
                digest,
                resources,
                task,
                grant,
                result,
            } => {
                let id = operation
                    .request_id()
                    .ok_or_else(Error::storage)?
                    .to_owned();
                if let Ok(value) = &result {
                    s.availability.insert(owner.clone(), value.clone());
                }
                let receipt = Saved {
                    digest: digest.clone(),
                    operation,
                    resources,
                    result: result.map(Outcome::Availability),
                    task_id: task,
                    grant_id: grant,
                    conversation_id: None,
                    participant: None,
                    authority: "unbound".into(),
                };
                if receipt.task_id.is_none() {
                    index.install(Original {
                        tenant,
                        owner: owner.clone(),
                        id: id.clone(),
                        command: receipt.operation.required_scope().into(),
                        digest,
                        conversation: None,
                        at: self.at,
                        receipt: Some(Arc::new(receipt.clone())),
                        result: None,
                    })?;
                }
                s.receipts.insert((owner, id), receipt);
            }
        }
        Ok(())
    }
}

impl Store {
    pub fn check_routing(entry: &Entry) -> Result<()> {
        let f = &entry.fact;
        let Phase::Immediate {
            mutation_id,
            digest,
        } = &f.phase
        else {
            return Err(Error::storage());
        };
        if entry.seq <= 0
            || f.tenant_k <= 0
            || f.actor_k < 0
            || f.conversation_k.is_some()
            || f.session_k.is_some()
            || !f.deliveries.is_empty()
            || f.subject_kind != SUBJECT_ROUTING
            || f.body.len() <= 28
            || !matches!(f.revision, Some(1 | 2))
            || mutation_id.is_empty()
            || f.occurred_ms <= 0
            || f.subject_k != session_address(f.tenant_k, f.actor_k, mutation_id)
            || (f.revision == Some(1) && mutation_id != &format!("route_{}", hex::encode(digest)))
            || (f.revision == Some(2) && f.actor_k <= 0)
            || (f.actor_k == 0) != (f.tenant_k == i64::MAX)
            || <[u8; 32]>::from(Sha256::digest(&f.body)) != *digest
        {
            return Err(Error::storage());
        }
        Ok(())
    }
}
pub(super) fn restore(
    c: &Connection,
    vault: &crate::protected_sdp::Vault,
    index: &Originals,
    state: &mut State,
) -> Result<()> {
    let mut cursor = 0;
    loop {
        let page = routing_recovery(c, cursor).map_err(err)?;
        if page.is_empty() {
            return Ok(());
        }
        for e in page {
            Store::check_routing(&e)?;
            let mut bytes = e.fact.body.clone();
            let decision: Decision =
                serde_json::from_slice(vault.open_provider(&mut bytes)?).map_err(err)?;
            if e.seq <= cursor
                || decision.fact(e.fact.body.clone())? != e.fact
                || !decision.validate(state, u64::MAX)?
            {
                return Err(Error::storage());
            }
            cursor = e.seq;
            decision.apply(state, index, e.seq)?;
        }
    }
}

pub(crate) fn commit(
    store: &Store,
    tx: rusqlite::Transaction<'_>,
    actor: Option<&Actor>,
    change: Change,
) -> Result<bool> {
    let owner = store.require_runtime_owner()?;
    let mounted = owner.session_writer.get().ok_or_else(Error::storage)?;
    let writer = mounted.durable.upgrade().ok_or_else(Error::storage)?;
    let index = &mounted.originals;
    let (tenant, principal) = if let Some(actor) = actor {
        let p = crate::identity::directory::lookup(&tx, &actor.identity_id)?;
        if p.revoked {
            return Err(Error::forbidden());
        }
        p.keys.ok_or_else(Error::storage)?
    } else {
        // Installation-wide policy shares the reserved system namespace used
        // by record policy. A fresh installation may have no tenants at all.
        (i64::MAX, 0)
    };
    let decision = Decision {
        installation: index.routing.installation()?,
        tenant,
        principal,
        change,
        at: crate::now(),
    };
    let stop = match &decision.change {
        Change::Sms(SmsChange::Control(v))
            if crate::sms_eligibility::control_kind(&v.keyword) == Some(Some(true)) =>
        {
            Some(v.phone.clone())
        }
        _ => None,
    };
    // Lock messages before routing, matching normal message authorization.
    // Never publish a cancellation unless the STOP itself committed.
    let mut pending = stop
        .as_ref()
        .map(|_| mounted.messages.pending_sms())
        .transpose()?;
    let mut s = index.routing.state.write().map_err(err)?;
    if !decision.validate(&s, store.limits.operation_receipts)? {
        return Ok(false);
    }
    let fact = decision.seal(&mounted.sdp)?;
    let tx = MovementTransaction::new(tx);
    writer.append_application(&tx, &fact).map_err(err)?;
    if !owner.current() || actor.is_some_and(|a| a.expires_at <= crate::now()) {
        return Err(Error::unauthorized());
    }
    let seq = tx.commit().map_err(err)?;
    decision.apply(&mut s, index, seq)?;
    if let (Some(phone), Some(pending)) = (stop, pending.as_mut()) {
        if let Some(at) = s.sms.stop(&phone, seq) {
            for route in s.sms_targets.get(&phone).into_iter().flatten() {
                pending.cancel_before(route, seq, at)?;
            }
        }
    }
    Ok(true)
}

pub(crate) fn stage_availability(
    c: &Connection,
    store: &Store,
    actor: &Actor,
    operation: &Operation,
    resources: Vec<String>,
    digest: &str,
    context: Option<&crate::artifact_links::TaskLinkContext>,
) -> Result<OperationCommit> {
    let Operation::AvailabilitySet {
        state,
        preferred_route,
        expires_at,
        ..
    } = operation
    else {
        return Err(Error::storage());
    };
    let owner = store.require_runtime_owner()?;
    let mounted = owner.session_writer.get().ok_or_else(Error::storage)?;
    let index = mounted.originals.clone();
    let person = crate::identity::directory::lookup(c, &actor.identity_id)?;
    if person.revoked {
        return Err(Error::forbidden());
    }
    let (tenant, principal) = person.keys.ok_or_else(Error::storage)?;
    let at = crate::now();
    let result =
        crate::availability::observation(actor, state, preferred_route.as_deref(), *expires_at, at);
    let change = Change::Presence {
        operation: operation.clone(),
        tenant: person.tenant_id,
        owner: actor.identity_id.clone(),
        digest: digest.into(),
        resources,
        task: context.map(|v| v.task_id.clone()),
        grant: context.and_then(|v| v.grant_id.clone()),
        result: result.clone(),
    };
    let decision = Decision {
        installation: index.routing.installation()?,
        tenant,
        principal,
        at,
        change,
    };
    {
        let s = index.routing.state.read().map_err(err)?;
        decision.validate(&s, store.limits.operation_receipts)?;
    }
    let fact = decision.seal(&mounted.sdp)?;
    store.stage_application(fact, actor.expires_at, move |seq| {
        let mut s = index.routing.state.write().map_err(err)?;
        decision.apply(&mut s, &index, seq)
    })?;
    Ok(OperationCommit {
        outcome: result.map(Outcome::Availability),
        new_receipt: true,
    })
}

fn publish_pairing(
    s: &mut State,
    index: &Originals,
    proof: crate::contacts::Proof,
    at: i64,
    step: crate::contacts::Step,
) -> Result<()> {
    let saved = step.saved;
    index.install(Original {
        tenant: proof.tenant,
        owner: proof.actor.clone(),
        id: proof.request.clone(),
        command: saved.operation.name().into(),
        digest: saved.digest.clone(),
        conversation: None,
        at,
        receipt: Some(Arc::new(saved.clone())),
        result: None,
    })?;
    if let Some(next) = step.next {
        s.pairings.publish(next);
    }
    s.receipts.insert((proof.actor, proof.request), saved);
    Ok(())
}

pub(crate) fn stage_pairing(
    c: &Connection,
    store: &Store,
    actor: &Actor,
    operation: &Operation,
    digest: &str,
    completion: Option<crate::contacts::Completion>,
) -> Result<OperationCommit> {
    let owner = store.require_runtime_owner()?;
    let mounted = owner.session_writer.get().ok_or_else(Error::storage)?;
    let index = mounted.originals.clone();
    let person = crate::identity::directory::lookup(c, &actor.identity_id)?;
    if person.revoked {
        return Err(Error::forbidden());
    }
    let (tenant, principal) = person.keys.ok_or_else(Error::storage)?;
    let (proof, mut deadline) = crate::contacts::Proof::prepare(
        completion,
        actor,
        person.tenant_id,
        operation,
        digest,
        &mounted.sdp,
    )?;
    let at = crate::now();
    let decision = Decision {
        installation: index.routing.installation()?,
        tenant,
        principal,
        at,
        change: Change::Pairing(proof),
    };
    let fact = decision.seal(&mounted.sdp)?;
    let step = {
        let s = index.routing.state.read().map_err(err)?;
        decision.validate(&s, store.limits.operation_receipts)?;
        let Change::Pairing(p) = &decision.change else {
            return Err(Error::storage());
        };
        p.reduce(&s.pairings, at)?
    };
    let Change::Pairing(p) = decision.change else {
        return Err(Error::storage());
    };
    let outcome = p.response(&step, &mounted.sdp, &mut deadline)?;
    store.stage_application(fact, deadline, move |_| {
        let mut s = index.routing.state.write().map_err(err)?;
        publish_pairing(&mut s, &index, p, at, step)
    })?;
    Ok(OperationCommit {
        outcome,
        new_receipt: true,
    })
}
