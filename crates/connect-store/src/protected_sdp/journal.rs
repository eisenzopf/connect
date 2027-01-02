//! Original WebRTC peer custody. A live receipt grants no authority by itself.
//! The only mutable projections are here. The ordered worker persists private,
//! authenticated transitions containing references to immutable objects.
use super::{
    ice::{Binding, Evidence},
    *,
};
use connect_durable::{
    movement_ledger::session_address,
    session_journal::{Entry, Fact, Phase, SUBJECT_ICE},
};
use connect_protocol::transitions::{OperationRecord, OperationState};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeSet, HashMap};
fn conflict() -> Error {
    Error::new("conflict", "Original ICE generation or attempt conflicts")
}
mod cancel;
mod fold;
mod read;
mod repair;
pub(crate) use fold::recover;

#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) enum Origin {
    Session,
    Direct(crate::transitions::native_command::parent::IceAnchor),
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Source {
    pub origin: Origin,
    pub binding: Binding,
    pub parent_operation: String,
    pub previous_scope: Value,
    pub participant: String,
    pub epoch: u64,
    pub resources: Vec<String>,
    pub runtime: String,
    pub core_connection: String,
    pub peer: String,
    pub created: i64,
    pub expires: i64,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) enum Change {
    Admit(Box<Source>),
    Start { attempt: String, effect: String },
    Baseline(String),
    Answer(String),
    Uncertain,
    Committed(u64),
    Refused,
    Cancel(cancel::Decision),
    NoEffect,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct Address {
    pub tenant: i64,
    pub actor: i64,
    pub conversation: i64,
}

pub(crate) struct Receipt {
    pub source: Source,
    address: Address,
    pub original: i64,
    pub(crate) lifetime: crate::SessionLifetime,
    state: Mutex<State>,
}

#[derive(Clone)]
pub(crate) struct State {
    // Projected from Start and Committed, never a second serialized state.
    transport: connect_orchestration::typed::connection_selection::ConnectionTransport,
    pub binding: Binding,
    pub status: OperationState,
    pub attempt_seq: Option<i64>,
    revision: i64,
    updated: i64,
    // A lost writer acknowledgement must never issue a second attempt.
    pub(crate) blocked: bool,
    pub(crate) cancelled: bool,
}

#[derive(Default)]
struct Maps {
    by_actor: HashMap<(String, String), Arc<Receipt>>,
    by_record: HashMap<String, Arc<Receipt>>,
    names: BTreeSet<String>,
    decisions: HashMap<(String, String), (Arc<Receipt>, cancel::Decision, [u8; 32])>,
    pending: HashMap<String, String>,
    heads: HashMap<String, Arc<Receipt>>,
}

#[derive(Default)]
pub(crate) struct Index(Mutex<Maps>);

impl Store {
    pub(crate) fn ice_vault(&self) -> Result<Arc<Vault>> {
        let owner = self.require_runtime_owner()?;
        Ok(owner
            .session_writer
            .get()
            .ok_or_else(Error::storage)?
            .sdp
            .clone())
    }
    /// The catalog checks the private envelope. Activation independently
    /// authenticates, folds and verifies every retained object before use.
    pub fn replay_ice_entry(entry: &Entry) -> Result<()> {
        decode(entry, None).map(|_| ())
    }
}

impl Vault {
    pub(crate) fn ice_peer(
        &self,
        credential: &str,
        proof: &crate::PeerAuthorityGuard,
    ) -> Result<String> {
        self.reference(
            &json!([
                "ice-peer-v1",
                proof.request.key_id,
                proof.key.device_id,
                proof.key.public_key
            ]),
            credential.as_bytes(),
        )
    }
}

fn seal(vault: &Vault, f: &Fact, body: &[u8]) -> Result<hmac::Tag> {
    let mut mac = hmac::Context::with_key(&vault.refs);
    mac.update(
        &serde_json::to_vec(&(
            "protected-ice-fact-v1",
            f.tenant_k,
            f.actor_k,
            f.conversation_k,
            f.session_k,
            f.subject_kind,
            f.subject_k,
            f.revision,
            f.occurred_ms,
            &f.phase,
        ))
        .map_err(io)?,
    );
    mac.update(&[0]);
    mac.update(body);
    Ok(mac.sign())
}

fn decode(e: &Entry, vault: Option<&Vault>) -> Result<Change> {
    let f = &e.fact;
    if f.subject_kind != SUBJECT_ICE
        || !f.deliveries.is_empty()
        || f.body.len() <= 32
        || f.tenant_k <= 0
        || f.actor_k <= 0
        || f.subject_k <= 0
        || !f.conversation_k.is_some_and(|v| v > 0)
        || !f.session_k.is_some_and(|v| v > 0)
        || !f.revision.is_some_and(|v| v > 0)
        || f.occurred_ms <= 0
        || f.occurred_ms % 1000 != 0
    {
        return Err(Error::storage());
    }
    let (body, tag) = f.body.split_at(f.body.len() - 32);
    if let Some(vault) = vault {
        if seal(vault, f, body)?.as_ref() != tag {
            return Err(Error::storage());
        }
    }
    let change: Change = serde_json::from_slice(body).map_err(io)?;
    match (&change, &f.phase) {
        (
            Change::Admit(source),
            Phase::Admission {
                mutation_id,
                digest,
            },
        ) => {
            let b = &source.binding;
            if f.revision != Some(1)
                || &b.operation != mutation_id
                || b.digest != hex::encode(digest)
                || source.created != f.occurred_ms / 1000
                || source.created >= source.expires
                || source.epoch == 0
                || b.generation == 0
                || b.revision == 0
                || b.attempt.is_some()
                || b.effect.is_some()
                || b.runtime.is_some()
                || b.local.is_some()
                || b.answer.is_some()
                || f.subject_k != session_address(f.tenant_k, f.actor_k, &b.record)
                || f.session_k
                    != Some(session_address(
                        f.tenant_k,
                        f.conversation_k.ok_or_else(Error::storage)?,
                        &b.session,
                    ))
            {
                return Err(Error::storage());
            }
            identifier(&source.peer)?;
            identifier(&b.proposed)?;
            identifier(&b.previous)?;
        }
        (Change::Cancel(d), Phase::Immediate { mutation_id, .. })
            if d.original > 0
                && d.original < e.seq
                && d.at == f.occurred_ms / 1000
                && mutation_id == &d.operation =>
        {
            connect_protocol::transitions::id(&d.record)?
        }
        (Change::Start { attempt, effect }, Phase::Attempt { .. }) => {
            connect_protocol::transitions::id(attempt)?;
            connect_protocol::transitions::id(effect)?;
        }
        (Change::Baseline(r) | Change::Answer(r), Phase::Observation { .. }) => identifier(r)?,
        (Change::Uncertain, Phase::Unknown { .. })
        | (Change::Refused, Phase::Final { .. })
        | (Change::Committed(_) | Change::NoEffect, Phase::Settlement { terminal: true, .. }) => (),
        _ => return Err(Error::storage()),
    }
    Ok(change)
}

impl Address {
    #[allow(clippy::too_many_arguments)]
    fn append(
        self,
        store: &Store,
        vault: &Vault,
        b: &Binding,
        revision: i64,
        at: i64,
        phase: Phase,
        change: &Change,
        slot: Option<connect_durable::worker::WriteSlot>,
        guard: impl Fn() -> bool + Send + 'static,
    ) -> Result<i64> {
        let writer = crate::transitions::native_streams::witness::writer(store)?;
        let mut fact = Fact {
            tenant_k: self.tenant,
            actor_k: self.actor,
            conversation_k: Some(self.conversation),
            session_k: Some(session_address(self.tenant, self.conversation, &b.session)),
            subject_kind: SUBJECT_ICE,
            subject_k: session_address(self.tenant, self.actor, &b.record),
            revision: Some(revision),
            occurred_ms: at.checked_mul(1000).ok_or_else(Error::storage)?,
            phase,
            body: serde_json::to_vec(change).map_err(io)?,
            deliveries: vec![],
        };
        let tag = seal(vault, &fact, &fact.body)?;
        fact.body.extend_from_slice(tag.as_ref());
        let owner = store.require_runtime_owner()?;
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        writer
            .write_observed_in_slot(
                slot,
                move |db| {
                    let result = db.append_session_facts(&[fact])?;
                    db.guard_session_commit(move || owner.current() && guard())?;
                    Ok(result)
                },
                move |done| {
                    let _ = tx.send(done);
                },
            )
            .map_err(io)?;
        rx.recv()
            .map_err(io)?
            .map_err(|e| match e {
                connect_durable::Error::Forbidden(_) => Error::forbidden(),
                _ => Error::storage(),
            })?
            .value
            .first()
            .copied()
            .ok_or_else(Error::storage)
    }
}

impl Index {
    pub(crate) fn find(&self, owner: &str, operation: &str) -> Result<Option<Arc<Receipt>>> {
        Ok(self
            .0
            .lock()
            .map_err(io)?
            .by_actor
            .get(&(owner.into(), operation.into()))
            .cloned())
    }
    pub(crate) fn by_record(&self, record: &str) -> Result<Arc<Receipt>> {
        self.0
            .lock()
            .map_err(io)?
            .by_record
            .get(record)
            .cloned()
            .ok_or_else(Error::forbidden)
    }
    pub(crate) fn head(&self, parent: &str) -> Result<Option<Arc<Receipt>>> {
        Ok(self.0.lock().map_err(io)?.heads.get(parent).cloned())
    }
    pub(crate) fn occupied(&self, parent: &str) -> Result<bool> {
        Ok(self.0.lock().map_err(io)?.pending.contains_key(parent))
    }
    pub(crate) fn reserve(
        &self,
        source: &Source,
        lifetime: &crate::SessionLifetime,
        limit: u64,
    ) -> Result<()> {
        let b = &source.binding;
        let mut maps = self.0.lock().map_err(io)?;
        if (maps.by_record.len() + maps.decisions.len() + maps.pending.len()) as u64 >= limit {
            return Err(Error::new(
                "capacity-exceeded",
                "ICE receipt capacity reached",
            ));
        }
        if maps
            .by_actor
            .contains_key(&(b.owner.clone(), b.operation.clone()))
            || maps.pending.contains_key(&b.parent)
            || maps
                .heads
                .get(&b.parent)
                .map_or(0, |r| r.source.binding.expected + 1)
                != b.expected
        {
            return Err(conflict());
        }
        lifetime.reserve_ice(&b.record, b.revision, source.expires)?;
        maps.pending.insert(b.parent.clone(), b.record.clone());
        Ok(())
    }
    pub(crate) fn admit(
        &self,
        store: &Store,
        vault: &Vault,
        source: Source,
        address: Address,
        lifetime: crate::SessionLifetime,
        guard: impl Fn() -> bool + Send + 'static,
    ) -> Result<Arc<Receipt>> {
        let b = &source.binding;
        let mut digest = [0u8; 32];
        hex::decode_to_slice(&b.digest, &mut digest).map_err(io)?;
        let phase = Phase::Admission {
            mutation_id: b.operation.clone(),
            digest,
        };
        let result = address.append(
            store,
            vault,
            b,
            1,
            source.created,
            phase,
            &Change::Admit(Box::new(source.clone())),
            None,
            guard,
        );
        let mut maps = self.0.lock().map_err(io)?;
        let seq = match result {
            Ok(seq) => seq,
            Err(err) => {
                // No physical grant has been issued. A committed but
                // unacknowledged Admission cannot be started on replay.
                lifetime.release_ice(&b.record);
                maps.pending.remove(&b.parent);
                return Err(err);
            }
        };
        maps.open(source, address, seq, lifetime)
    }
}

impl Receipt {
    pub(crate) fn lock(&self) -> Result<std::sync::MutexGuard<'_, State>> {
        self.state.lock().map_err(io)
    }
    pub(crate) fn evidence(&self, vault: &Vault) -> Result<Evidence> {
        super::ice::evidence(vault, &self.lock()?.binding, &self.source.previous_scope)
    }
    pub(crate) fn advance(
        self: &Arc<Self>,
        store: &Store,
        vault: &Vault,
        state: &mut State,
        change: Change,
        guard: impl Fn() -> bool + Send + 'static,
    ) -> Result<()> {
        self.advance_in(store, vault, state, change, None, guard)
    }
    pub(crate) fn advance_in(
        self: &Arc<Self>,
        store: &Store,
        vault: &Vault,
        state: &mut State,
        change: Change,
        slot: Option<connect_durable::worker::WriteSlot>,
        guard: impl Fn() -> bool + Send + 'static,
    ) -> Result<()> {
        if state.blocked || self.source.runtime != store.runtime_epoch() {
            return Err(Error::forbidden());
        }
        let (mut next, phase) =
            state.advance(self, &change, crate::now(), repair::Authority::Live(&guard))?;
        let result = self.address.append(
            store,
            vault,
            &next.binding,
            next.revision,
            next.updated,
            phase,
            &change,
            slot,
            guard,
        );
        match result {
            Ok(seq) => {
                if matches!(change, Change::Start { .. }) {
                    next.attempt_seq = Some(seq);
                }
                if next.status.terminal() {
                    vault.ice.0.lock().map_err(io)?.finish(self, next.status)?;
                } else if next.status == OperationState::Unknown {
                    self.lifetime.lose_ice(&next.binding.record);
                }
                *state = next;
                Ok(())
            }
            Err(err) => {
                state.blocked = true;
                self.lifetime.lose_ice(&next.binding.record);
                Err(err)
            }
        }
    }
}
