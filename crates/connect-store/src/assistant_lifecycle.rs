//! Installed native assistant provider lifecycle. The encrypted preparation
//! freezes the destination, export and audience. Issue records contain only
//! the new deadline. Replaying these records never grants a provider handle.
use crate::{protected_sdp::Vault, Actor, Error, Result, Store};
use connect_durable::{
    movement_ledger::session_address,
    session_journal::{Delivery, Entry, Fact, Phase, SUBJECT_ASSISTANT_LIFECYCLE},
    MovementTransaction,
};
use rusqlite::Connection;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, RwLock},
};
mod projection;
pub(crate) mod session_context;
pub(crate) use projection::{contexts, event, merge, ranked_before, ranked_entry};
use session_context::Staged;
mod apply;

fn err<T>(_: T) -> Error {
    Error::storage()
}
fn conflict() -> Error {
    Error::new("conflict", "Assistant context operation changed")
}
fn repeated() -> Error {
    Error::new(
        "reconciliation-required",
        "Provider IO was already admitted",
    )
}

#[derive(Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub(crate) struct Target {
    pub owner: String,
    pub runtime: String,
    pub conversation: String,
    pub session: String,
    pub credential: String,
    pub connection: String,
    pub generation: u64,
    pub participant: String,
    pub epoch: u64,
    pub delegate: String,
    pub endpoint: String,
    pub endpoint_json: String,
    pub initialization: bool,
    pub ready_record: Option<String>,
    pub ready_sequence: i64,
    pub audience: Vec<(String, String, u64)>,
}
impl Target {
    /// Everything but the listeners is the same.
    fn same_call(&self, other: &Self) -> bool {
        let other = Self {
            audience: self.audience.clone(),
            ..other.clone()
        };
        &other == self
    }
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Seed {
    pub target: Target,
    pub operation: String,
    pub attempt: String,
    pub expires: i64,
    pub selection: String,
    pub watermark: u64,
    pub parent: Option<String>,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Admission {
    seed: Seed,
    principals: Vec<i64>,
    anchor: i64,
}
#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Change {
    SessionContext {
        action: Box<session_context::Action>,
    },
    Prepare {
        admission: Box<Admission>,
    },
    Create {
        until: i64,
    },
    Created {
        reference: String,
    },
    Export {
        reference: String,
        until: i64,
    },
    Delivered {
        reference: String,
    },
    Reject {
        reference: Option<String>,
        export: bool,
        problem: String,
    },
    Unknown {
        problem: String,
    },
    End {
        reference: String,
        until: i64,
    },
    EndUnknown {
        reference: String,
    },
    Closed {
        reference: String,
    },
    Interrupt,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Decision {
    installation: String,
    seq: i64,
    id: String,
    version: i64,
    at: i64,
    runtime: String,
    tenant: i64,
    actor: i64,
    room: i64,
    previous: Option<[u8; 32]>,
    change: Change,
}
#[derive(Clone)]
pub(crate) struct Row {
    pub id: String,
    pub seed: Arc<Seed>,
    principals: Arc<Vec<i64>>,
    tenant: i64,
    actor: i64,
    room: i64,
    version: i64,
    digest: [u8; 32],
    anchor: i64,
    at: i64,
    updated: i64,
    pub creating: Option<i64>,
    created: Option<i64>,
    pub reference: Option<String>,
    pub exporting: Option<i64>,
    pub delivered: bool,
    pub rejected: bool,
    pub uncertain: bool,
    problem: Option<String>,
    ending: Option<i64>,
    end_unknown: bool,
    closed: bool,
}
impl Row {
    pub fn state(&self) -> &'static str {
        if self.delivered {
            "delivered"
        } else if self.rejected {
            "failed"
        } else if self.uncertain {
            "uncertain"
        } else {
            "pending"
        }
    }
    pub fn live(&self) -> bool {
        !self.uncertain
            && !self.rejected
            && !self.end_unknown
            && self.ending.is_none()
            && !self.closed
    }
    pub fn selection(&self, reference: Option<&str>) -> Result<(String, String, String)> {
        if !self.live()
            || self.seed.parent.is_some()
            || match reference {
                Some(v) => !self.delivered || self.reference.as_deref() != Some(v),
                None => {
                    self.delivered
                        || self.exporting.is_some()
                        || (self.creating.is_some() && self.created.is_none())
                }
            }
        {
            return Err(Error::forbidden());
        }
        self.data()
    }
    pub fn data(&self) -> Result<(String, String, String)> {
        let t = &self.seed.target;
        Ok((
            self.seed.selection.clone(),
            t.endpoint_json.clone(),
            serde_json::to_string(&t.audience).map_err(err)?,
        ))
    }
    /// Each of these listeners already belongs to the call. Some may have left.
    fn remain(&self, audience: &[(String, String, u64)], principals: &[i64]) -> bool {
        let listens = |who| {
            self.seed
                .target
                .audience
                .iter()
                .zip(self.principals.iter())
                .any(|known| known == who)
        };
        audience.len() == principals.len() && audience.iter().zip(principals).all(listens)
    }
    fn held(&self) -> bool {
        self.seed.parent.is_none()
            && self.creating.is_some()
            && !self.closed
            && (self.reference.is_some() || !self.rejected)
    }
    fn deliveries(&self) -> Result<Vec<Delivery>> {
        let mut v = self
            .seed
            .target
            .audience
            .iter()
            .zip(self.principals.iter())
            .map(|((_, _, epoch), key)| {
                Ok(Delivery {
                    recipient_k: *key,
                    membership_epoch: Some((*epoch).try_into().map_err(err)?),
                    projection: 1,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        v.sort_by_key(|d| d.recipient_k);
        if v.is_empty()
            || v.len() > 256
            || v.len() != self.seed.target.audience.len()
            || v.len() != self.principals.len()
            || v[0].recipient_k <= 0
            || !self
                .seed
                .target
                .audience
                .iter()
                .zip(self.principals.iter())
                .any(|((id, _, _), principal)| {
                    id == &self.seed.target.owner && *principal == self.actor
                })
            || v.windows(2).any(|p| p[0].recipient_k == p[1].recipient_k)
        {
            return Err(Error::storage());
        }
        Ok(v)
    }
}
type Scope = (String, String, u64);
#[derive(Default)]
struct Rows {
    sessions: BTreeMap<String, session_context::Receipt>,
    by_id: BTreeMap<String, Arc<Row>>,
    operations: BTreeMap<(String, String), String>,
    prior_operations: BTreeSet<(String, String)>,
    children: BTreeMap<String, Vec<String>>,
    references: BTreeMap<String, String>,
    deadlines: BTreeSet<(i64, String)>,
    pending: BTreeSet<String>,
    notices: BTreeMap<i64, (String, u64, i64)>,
    anchors: crate::context::Ranks,
    contexts: BTreeMap<Scope, BTreeMap<String, BTreeMap<i64, String>>>,
}
#[derive(Default)]
pub(crate) struct Index(RwLock<Rows>, i64);
impl Index {
    pub(crate) fn releases(&self) -> Result<Vec<(String, String, String)>> {
        let rows = self.0.read().map_err(err)?;
        Ok(rows
            .by_id
            .values()
            .filter(|r| r.held())
            .map(|r| {
                let t = &r.seed.target;
                (
                    t.conversation.clone(),
                    t.session.clone(),
                    format!("assistant:{}", r.id),
                )
            })
            .collect())
    }
}
pub(crate) fn installed(c: &Connection) -> Option<Arc<Index>> {
    let owner = crate::authority_facts::active_owner(c)?;
    crate::authority_facts::used_process_state();
    Some(owner.session_writer.get()?.assistants.clone())
}
pub(crate) fn get(c: &Connection, id: &str) -> Result<Option<Arc<Row>>> {
    let Some(index) = installed(c) else {
        return Ok(None);
    };
    let rows = index.0.read().map_err(err)?;
    Ok(rows.by_id.get(id).cloned())
}
pub(crate) fn updates(c: &Connection, id: &str) -> Result<Vec<Arc<Row>>> {
    let Some(index) = installed(c) else {
        return Ok(vec![]);
    };
    let rows = index.0.read().map_err(err)?;
    rows.children
        .get(id)
        .into_iter()
        .flatten()
        .map(|v| rows.by_id.get(v).cloned().ok_or_else(Error::storage))
        .collect()
}
pub(crate) fn find(c: &Connection, owner: &str, op: &str) -> Result<Option<Arc<Row>>> {
    let Some(index) = installed(c) else {
        return Ok(None);
    };
    let rows = index.0.read().map_err(err)?;
    let key = (owner.to_owned(), op.to_owned());
    if rows.prior_operations.contains(&key) {
        return Err(conflict());
    }
    Ok(rows
        .operations
        .get(&key)
        .and_then(|k| rows.by_id.get(k))
        .cloned())
}
pub(crate) fn reserved(c: &Connection, reference: &str, id: &str) -> Result<bool> {
    let Some(index) = installed(c) else {
        return Ok(false);
    };
    let rows = index.0.read().map_err(err)?;
    Ok(rows.references.get(reference).is_some_and(|v| v != id))
}
fn mutation_id(id: &str, version: i64) -> String {
    format!("assistant_effect_{id}_{version}")
}
fn fact(d: &Decision, body: Vec<u8>, deliveries: Vec<Delivery>) -> Result<Fact> {
    Ok(Fact {
        tenant_k: d.tenant,
        actor_k: d.actor,
        conversation_k: Some(d.room),
        session_k: None,
        subject_k: session_address(d.tenant, d.actor, &d.id),
        subject_kind: SUBJECT_ASSISTANT_LIFECYCLE,
        revision: Some(d.version),
        occurred_ms: d.at.checked_mul(1000).ok_or_else(Error::storage)?,
        phase: Phase::Immediate {
            mutation_id: mutation_id(&d.id, d.version),
            digest: Sha256::digest(&body).into(),
        },
        body,
        deliveries,
    })
}
impl Store {
    pub fn check_assistant_lifecycle(entry: &Entry) -> Result<()> {
        let f = &entry.fact;
        let Phase::Immediate {
            mutation_id,
            digest,
        } = &f.phase
        else {
            return Err(Error::storage());
        };
        if f.subject_kind != SUBJECT_ASSISTANT_LIFECYCLE
            || entry.seq <= 0
            || f.session_k.is_some()
            || !f.conversation_k.is_some_and(|v| v > 0)
            || !f.revision.is_some_and(|v| v > 0)
            || !mutation_id.starts_with("assistant_effect_")
            || f.body.len() <= 28
            || <[u8; 32]>::from(Sha256::digest(&f.body)) != *digest
            || f.deliveries.len() > 256
            || f.deliveries
                .iter()
                .any(|d| d.projection != 1 || d.membership_epoch.is_none())
        {
            return Err(Error::storage());
        }
        Ok(())
    }
}
/// The pre-cutover namespace is immutable after mount. Carry its insertion
/// boundary and the occupied operation names into the new owner once. Neither
/// an old provider handle nor a model selection is a live capability.
fn import_prior(c: &Connection, rows: &mut Rows) -> Result<i64> {
    let boundary: i64 = c
        .query_row(
            "SELECT coalesce(max(sequence),0) FROM context_deliveries",
            [],
            |r| r.get(0),
        )
        .map_err(err)?;
    if boundary < 0 {
        return Err(Error::storage());
    }
    let mut names = c
        .prepare(
            "SELECT owner_id,operation_id FROM native_assistant_providers
        UNION ALL SELECT owner_id,operation_id FROM native_assistant_context_updates",
        )
        .map_err(err)?;
    for row in names
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
        .map_err(err)?
    {
        if !rows.prior_operations.insert(row.map_err(err)?) {
            return Err(Error::storage());
        }
    }
    Ok(boundary)
}

pub(crate) fn recover(c: &Connection, vault: &Vault) -> Result<Arc<Index>> {
    let mut rows = Rows::default();
    let prior = import_prior(c, &mut rows)?;
    let mut after = 0;
    let mut installation = None;
    loop {
        let page = connect_durable::session_journal::assistant_lifecycle_recovery(c, after)
            .map_err(err)?;
        if page.is_empty() {
            break;
        }
        for entry in page {
            Store::check_assistant_lifecycle(&entry)?;
            if installation.is_none() {
                installation = Some(
                    c.query_row("SELECT id FROM installation WHERE singleton=1", [], |r| {
                        r.get::<_, String>(0)
                    })
                    .map_err(err)?,
                );
            }
            let mut bytes = entry.fact.body.clone();
            let d: Decision =
                serde_json::from_slice(vault.open_provider(&mut bytes)?).map_err(err)?;
            if d.seq != entry.seq || installation.as_ref() != Some(&d.installation) {
                return Err(Error::storage());
            }
            let next = rows
                .stage(&d, true)
                .map_err(err)?
                .ok_or_else(Error::storage)?;
            let ds = next.deliveries()?;
            if entry.fact != fact(&d, entry.fact.body.clone(), ds)? {
                return Err(Error::storage());
            }
            next.publish(&mut rows, &d, Sha256::digest(&entry.fact.body).into());
            after = entry.seq;
        }
    }
    Ok(Arc::new(Index(RwLock::new(rows), prior)))
}

fn append(
    store: &Store,
    tx: rusqlite::Transaction<'_>,
    id: &str,
    change: Change,
    scope: Option<(i64, i64, i64)>,
    valid: impl FnOnce() -> bool,
) -> Result<bool> {
    let owner = store.require_runtime_owner()?;
    let writer = owner.session_writer.get().ok_or_else(Error::storage)?;
    let durable = writer.durable.upgrade().ok_or_else(Error::storage)?;
    let mut rows = writer.assistants.0.write().map_err(err)?;
    let old = rows.by_id.get(id);
    let receipt = rows.sessions.get(id);
    let (tenant, actor, room) = scope
        .or_else(|| receipt.map(|p| p.keys))
        .or_else(|| old.map(|p| (p.tenant, p.actor, p.room)))
        .ok_or_else(Error::storage)?;
    let (installation, seq) = crate::ephemeral_journal::application_address(&tx)?;
    let d = Decision {
        installation,
        seq,
        id: id.into(),
        version: old
            .map_or_else(|| receipt.map_or(0, |r| r.version), |c| c.version)
            .checked_add(1)
            .ok_or_else(Error::storage)?,
        at: crate::now(),
        runtime: store.runtime_epoch().into(),
        tenant,
        actor,
        room,
        previous: old.map(|p| p.digest).or_else(|| receipt.map(|r| r.digest)),
        change,
    };
    let Some(next) = rows.stage(&d, false)? else {
        return Ok(false);
    };
    let body = writer
        .sdp
        .seal_provider(serde_json::to_vec(&d).map_err(err)?)?;
    let digest = Sha256::digest(&body).into();
    let f = fact(&d, body, next.deliveries()?)?;
    let tx = MovementTransaction::new(tx);
    let debit = store.reserve_journal_deliveries(&tx, f.deliveries.len())?;
    durable.append_application(&tx, &f).map_err(err)?;
    let provider = match &next {
        Staged::Assistant(row, _) => Some(row),
        Staged::Session(_) => None,
    };
    let opening = provider
        .filter(|_| matches!(d.change, Change::Create { .. }))
        .map(|r| &r.seed.target);
    if let Some(t) = opening {
        store.hold_assistant_provider(&t.conversation, &t.session, id)?;
    }
    if !owner.current() || !valid() {
        if let Some(t) = opening {
            store.release_assistant_provider(&t.conversation, &t.session, id)?;
        }
        return Err(Error::forbidden());
    }
    // A commit error may follow durable issuance. Keep custody on uncertainty.
    let release = provider
        .filter(|row| old.is_some_and(|v| v.held()) && !row.held())
        .map(|row| {
            (
                row.seed.target.conversation.clone(),
                row.seed.target.session.clone(),
            )
        });
    if let Some(row) = provider {
        let instance = row.seed.parent.as_deref().unwrap_or(id);
        store
            .authority_writer_boundary
            .stage_assistant_context(instance)?;
    }
    tx.commit().map_err(err)?;
    debit.committed();
    next.publish(&mut rows, &d, digest);
    drop(rows);
    if let Some((cid, sid)) = release {
        store.release_assistant_provider(&cid, &sid, id)?;
    }
    Ok(true)
}

fn scope(tx: &Connection, source: &Target) -> Result<(i64, i64, i64, Vec<i64>)> {
    let info = crate::membership::journal::room(tx, &source.conversation)?;
    let (tenant, actor) = crate::identity::directory::keys(tx, &source.owner, &info.tenant)?;
    let room = info.key;
    let mut principals = Vec::with_capacity(source.audience.len());
    for a in &source.audience {
        let (t, key) = crate::identity::directory::keys(tx, &a.0, &info.tenant)?;
        if t != tenant {
            return Err(Error::forbidden());
        }
        principals.push(key);
    }
    Ok((tenant, actor, room, principals))
}

pub(crate) fn prior_context_end(c: &Connection) -> Result<i64> {
    installed(c).map(|index| index.1).ok_or_else(Error::storage)
}

fn context_anchor(c: &Connection) -> Result<i64> {
    prior_context_end(c)?
        .checked_add(crate::messages::journal::providers::context_count(c)?)
        .ok_or_else(Error::storage)
}

pub(crate) fn prepare(
    store: &Store,
    tx: rusqlite::Transaction<'_>,
    id: &str,
    seed: Seed,
    valid: impl FnOnce() -> bool,
) -> Result<()> {
    let (tenant, actor, room, principals) = scope(&tx, &seed.target)?;
    let anchor = context_anchor(&tx)?;
    let until = seed.expires;
    let admission = Box::new(Admission {
        seed,
        principals,
        anchor,
    });
    append(
        store,
        tx,
        id,
        Change::Prepare { admission },
        Some((tenant, actor, room)),
        || crate::now() < until && valid(),
    )
    .map(drop)
}
pub(crate) fn commit(
    store: &Store,
    tx: rusqlite::Transaction<'_>,
    id: &str,
    change: Change,
    valid: impl FnOnce() -> bool,
) -> Result<()> {
    append(store, tx, id, change, None, valid).map(drop)
}
pub(crate) fn reconcile(store: &Store, limit: usize, startup: bool) -> Result<usize> {
    let owner = store.require_runtime_owner()?;
    let Some(bound) = owner.session_writer.get() else {
        return Ok(0);
    };
    let batch = {
        let rows = bound.assistants.0.read().map_err(err)?;
        let now = crate::now();
        let get = |id: &String| rows.by_id.get(id).cloned().ok_or_else(Error::storage);
        if startup {
            rows.pending
                .iter()
                .map(get)
                .filter(|r| {
                    r.as_ref()
                        .map_or(true, |r| r.seed.target.runtime != store.runtime_epoch())
                })
                .take(limit)
                .collect::<Result<Vec<_>>>()?
        } else {
            rows.deadlines
                .iter()
                .take_while(|(at, _)| *at <= now)
                .take(limit)
                .map(|(_, id)| get(id))
                .collect::<Result<Vec<_>>>()?
        }
    };
    let mut count = 0;
    for row in batch {
        let needed = [crate::AuthorityScope::conversation(
            &row.seed.target.conversation,
            crate::AuthorityMode::Write,
        )?];
        let guard = store.stable_authority(
            &crate::AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT),
            || Ok(needed.to_vec()),
        )?;
        let mut c = store.connection_with_authority(&guard)?;
        let tx = c
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .map_err(err)?;
        if !store.authority_covers(&guard, &needed) {
            return Err(Error::forbidden());
        }
        if append(store, tx, &row.id, Change::Interrupt, None, || true)? {
            count += 1;
        }
    }
    Ok(count)
}

#[cfg(test)]
mod tests;
