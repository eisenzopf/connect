//! Installed outbound provider custody. An issue is durable before transport
//! obtains the request. Replaying the signed stream can only reconstruct
//! pending obligations, never return another transport capability.
use super::*;
use connect_durable::{
    movement_ledger::session_address,
    session_journal::{Delivery, Entry, Fact, Phase, SUBJECT_PROVIDER_EFFECT},
    MovementTransaction,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::RwLock,
};

mod apply;
mod contacts;
use crate::incoming_contacts::voice;
pub(crate) mod incoming;
mod reads;
pub(super) mod routes;
use crate::protected_sdp::Vault;
pub(crate) use reads::{counts, event, occupied, reserved};

fn err<T>(_: T) -> Error {
    Error::storage()
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Admission {
    source: Source,
    credential: String,
    policy: ProviderSessionVoicePolicy,
    expires: i64,
    principals: Vec<i64>,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Answer {
    action: ProviderSessionVoiceAction,
    provider: Option<String>,
    control: Option<String>,
    reason: Option<String>,
    observation: Observation,
    ticket: Option<String>,
    collision: bool,
}
#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum Change {
    Prepare {
        admission: Box<Admission>,
    },
    Import {
        admission: Box<Admission>,
        ingress: String,
        answer: Box<Answer>,
        cursor: Option<routes::Cursor>,
    },
    Route {
        route: Box<routes::Route>,
    },
    Scanned {
        cursor: routes::Cursor,
        #[serde(default)]
        contacts: u32,
    },
    Start,
    End,
    Observe {
        answer: Box<Answer>,
    },
    Recover,
    Refuse {
        code: String,
    },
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
#[derive(Clone, Copy, Eq, PartialEq)]
enum Status {
    Submitting,
    Unknown,
    Confirmed,
    Failed,
}
#[derive(Clone)]
struct Attempt {
    runtime: String,
    state: Status,
}
#[derive(Clone)]
pub(super) struct Call {
    admission: Arc<Admission>,
    ingress: Option<String>,
    id: String,
    tenant: i64,
    actor: i64,
    room: i64,
    version: i64,
    digest: [u8; 32],
    projection: Projection,
    revision: u64,
    observed: Option<i64>,
    closed: Option<i64>,
    create: Option<Attempt>,
    end: Option<Attempt>,
    provider: Option<String>,
    control: Option<String>,
    reason: Option<String>,
    refusal: Option<String>,
    quarantine: Option<Answer>,
    resolution: Option<String>,
}
type Resource = (String, String, String, String);
#[derive(Default)]
struct Calls {
    contacts: voice::State,
    routes: routes::Routes,
    by_id: BTreeMap<String, Arc<Call>>,
    resources: BTreeMap<Resource, String>,
    rooms: BTreeMap<String, BTreeSet<String>>,
    pending: BTreeSet<String>,
    interrupted: BTreeSet<String>,
    effects: BTreeMap<String, (usize, usize)>,
    notices: BTreeMap<i64, ProviderSessionVoiceView>,
    times: BTreeMap<i64, i64>,
}
#[derive(Default)]
pub(crate) struct Index(RwLock<Calls>);

pub(super) fn installed(c: &Connection) -> Option<Arc<Index>> {
    let owner = crate::authority_facts::active_owner(c)?;
    crate::authority_facts::used_process_state();
    Some(owner.session_writer.get()?.voice.clone())
}
pub(super) fn get(c: &Connection, id: &str) -> Result<Option<Arc<Call>>> {
    let Some(index) = installed(c) else {
        return Ok(None);
    };
    let rows = index.0.read().map_err(err)?;
    Ok(rows.by_id.get(id).cloned())
}
fn name(record: &str, target: &str) -> String {
    format!(
        "pvoice_{}",
        hex::encode(Sha256::digest(format!("{record}\0{target}")))
    )
}
impl Call {
    fn resource(&self, id: &str) -> Resource {
        let a = &self.admission;
        (
            a.policy.provider.clone(),
            a.policy.route_reference.clone(),
            a.source.route_owner_id.clone(),
            id.into(),
        )
    }
    fn deliveries(&self) -> Result<Vec<Delivery>> {
        let a = &self.admission;
        let mut ds = a
            .source
            .audience
            .iter()
            .zip(&a.principals)
            .map(|(member, key)| {
                Ok(Delivery {
                    recipient_k: *key,
                    membership_epoch: Some(member.membership_epoch.try_into().map_err(err)?),
                    projection: 1,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        ds.sort_by_key(|d| d.recipient_k);
        if ds.is_empty()
            || ds.len() > 256
            || ds.len() != a.source.audience.len()
            || ds.len() != a.principals.len()
            || ds.windows(2).any(|d| d[0].recipient_k == d[1].recipient_k)
            || ds[0].recipient_k <= 0
            || !ds.iter().any(|d| d.recipient_k == self.actor)
        {
            return Err(Error::storage());
        }
        Ok(ds)
    }
}
impl Calls {
    fn publish(&mut self, next: Call, seq: i64, at: i64, event: bool) {
        let id = &next.id;
        let source = &next.admission.source;
        let prior = self.by_id.get(id);
        let (created, total) = self
            .effects
            .entry(source.invitation_record_id.clone())
            .or_default();
        if next.create.is_some() && !prior.is_some_and(|old| old.create.is_some()) {
            *created += 1;
            *total += 1;
        }
        if next.end.is_some() && !prior.is_some_and(|old| old.end.is_some()) {
            *total += 1;
        }
        if let Some(provider) = &next.provider {
            self.resources.insert(next.resource(provider), id.clone());
        }
        if next.closed.is_none() {
            self.pending.insert(id.clone());
        } else {
            self.pending.remove(id);
        }
        if next.closed.is_none() && next.submitting() {
            self.interrupted.insert(id.clone());
        } else {
            self.interrupted.remove(id);
        }
        if event {
            self.notices.insert(seq, next.view());
            self.times.insert(seq, at);
        }
        self.rooms
            .entry(source.request.conversation_id.clone())
            .or_default()
            .insert(id.clone());
        self.by_id.insert(id.clone(), Arc::new(next));
    }
}
fn mutation_id(id: &str, version: i64) -> String {
    format!("voice_{id}_{version}")
}
fn fact(d: &Decision, body: Vec<u8>, deliveries: Vec<Delivery>) -> Result<Fact> {
    Ok(Fact {
        tenant_k: d.tenant,
        actor_k: d.actor,
        conversation_k: Some(d.room),
        session_k: None,
        subject_k: session_address(d.tenant, d.actor, &d.id),
        subject_kind: SUBJECT_PROVIDER_EFFECT,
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
    pub fn check_provider_effect(entry: &Entry) -> Result<()> {
        let f = &entry.fact;
        let Phase::Immediate {
            mutation_id,
            digest,
        } = &f.phase
        else {
            return Err(Error::storage());
        };
        if f.subject_kind != SUBJECT_PROVIDER_EFFECT
            || entry.seq <= 0
            || f.session_k.is_some()
            || !f.conversation_k.is_some_and(|v| v > 0)
            || !f.revision.is_some_and(|v| v > 0)
            || !mutation_id.starts_with("voice_pvoice_")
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
pub(crate) fn recover(c: &Connection, vault: &Vault) -> Result<Arc<Index>> {
    let mut rows = Calls::default();
    let mut pending = contacts::Replay::default();
    let mut after = 0;
    let mut installation = None;
    loop {
        let page =
            connect_durable::session_journal::provider_effect_recovery(c, after).map_err(err)?;
        if page.is_empty() {
            break;
        }
        for entry in page {
            if entry.fact.subject_kind == connect_durable::session_journal::SUBJECT_INCOMING_CONTACT
            {
                Store::check_incoming_contact(&entry)?;
            } else {
                Store::check_provider_effect(&entry)?;
            }
            if installation.is_none() {
                installation = Some(
                    c.query_row("SELECT id FROM installation WHERE singleton=1", [], |r| {
                        r.get::<_, String>(0)
                    })
                    .map_err(err)?,
                );
            }
            if entry.fact.subject_kind == connect_durable::session_journal::SUBJECT_INCOMING_CONTACT
            {
                pending.contact(
                    &mut rows,
                    &entry,
                    installation.as_deref().ok_or_else(Error::storage)?,
                    vault,
                )?;
                after = entry.seq;
                continue;
            }
            let mut bytes = entry.fact.body.clone();
            let d: Decision =
                serde_json::from_slice(vault.open_provider(&mut bytes)?).map_err(err)?;
            if d.seq != entry.seq || installation.as_ref() != Some(&d.installation) {
                return Err(Error::storage());
            }
            pending.observe(&d, &entry.fact.body)?;
            if rows.routes.replay(&d, &entry.fact.body)? {
                if entry.fact != fact(&d, entry.fact.body.clone(), vec![])? {
                    return Err(Error::storage());
                }
                after = entry.seq;
                continue;
            }
            let (mut next, event) = rows.apply(&d).map_err(err)?.ok_or_else(Error::storage)?;
            let ds = if event {
                next.deliveries()?
            } else {
                Vec::new()
            };
            if entry.fact != fact(&d, entry.fact.body.clone(), ds)? {
                return Err(Error::storage());
            }
            next.digest = Sha256::digest(&entry.fact.body).into();
            rows.publish(next, entry.seq, d.at, event);
            after = entry.seq;
        }
    }
    pending.finish()?;
    Ok(Arc::new(Index(RwLock::new(rows))))
}

fn commit(
    store: &Store,
    tx: rusqlite::Transaction<'_>,
    id: &str,
    change: Change,
    scope: Option<(i64, i64, i64)>,
    until: i64,
) -> Result<bool> {
    let owner = store.require_runtime_owner()?;
    let writer = owner.session_writer.get().ok_or_else(Error::storage)?;
    let durable = writer.durable.upgrade().ok_or_else(Error::storage)?;
    let mut rows = writer.voice.0.write().map_err(err)?;
    let old = rows.by_id.get(id);
    let (tenant, actor, room) = scope
        .or_else(|| old.map(|p| (p.tenant, p.actor, p.room)))
        .ok_or_else(Error::storage)?;
    let (installation, seq): (String, i64) = tx
        .query_row(
            "SELECT id,(SELECT coalesce(max(seq),0)+1 FROM durable_journal_facts)
            FROM installation WHERE singleton=1",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .map_err(err)?;
    let d = Decision {
        installation,
        seq,
        id: id.into(),
        version: old
            .map_or(0, |c| c.version)
            .checked_add(1)
            .ok_or_else(Error::storage)?,
        at: crate::now(),
        runtime: store.runtime_epoch().into(),
        tenant,
        actor,
        room,
        previous: old.map(|p| p.digest),
        change,
    };
    let Some((mut next, event)) = rows.apply(&d)? else {
        return Ok(false);
    };
    let body = writer
        .sdp
        .seal_provider(serde_json::to_vec(&d).map_err(err)?)?;
    next.digest = Sha256::digest(&body).into();
    let f = fact(&d, body, if event { next.deliveries()? } else { vec![] })?;
    let tx = MovementTransaction::new(tx);
    let debit = store.reserve_journal_deliveries(&tx, f.deliveries.len())?;
    durable.append_application(&tx, &f).map_err(err)?;
    if !owner.current() || crate::now() >= until {
        return Err(Error::forbidden());
    }
    let seq = tx.commit().map_err(err)?;
    debit.committed();
    rows.publish(next, seq, d.at, event);
    Ok(true)
}

fn scope(tx: &Connection, source: &Source) -> Result<(i64, i64, i64, Vec<i64>)> {
    let (tenant,actor,room):(i64,i64,i64)=tx.query_row("SELECT i.durable_tenant_k,i.durable_principal_k,v.conversation_k
        FROM identities i JOIN conversations v ON v.tenant_id=i.tenant_id WHERE i.id=?1 AND v.id=?2 AND i.revoked=0",
        params![source.caller.identity_id,source.request.conversation_id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).map_err(err)?;
    let principals = {
        let names: Vec<_> = source.audience.iter().map(|a| &a.identity_id).collect();
        let mut q = tx
            .prepare_cached(
                "SELECT i.durable_principal_k FROM json_each(?1) a JOIN identities i
            ON i.id=a.value AND i.durable_tenant_k=?2 AND i.revoked=0 ORDER BY a.key",
            )
            .map_err(err)?;
        let values = q
            .query_map(
                params![serde_json::to_string(&names).map_err(err)?, tenant],
                |r| r.get(0),
            )
            .map_err(err)?
            .collect::<rusqlite::Result<Vec<i64>>>()
            .map_err(err)?;
        values
    };
    Ok((tenant, actor, room, principals))
}

pub(super) fn prepare(
    store: &Store,
    tx: rusqlite::Transaction<'_>,
    origin: &ProviderSessionVoiceOrigin,
) -> Result<()> {
    let source = &origin.source;
    let sip: bool = tx
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM initial_telephone_operations
        WHERE parent_kind='invitation' AND parent_record_id=?1 AND target_participant_id=?2)",
            params![source.invitation_record_id, source.target.participant_id],
            |r| r.get(0),
        )
        .map_err(err)?;
    if sip
        || crate::transitions::private_execution::sip::reserved(
            &tx,
            &source.invitation_record_id,
            &source.target.participant_id,
        )?
    {
        return Err(conflict());
    }
    let (tenant, actor, room, principals) = scope(&tx, source)?;
    let admission = Box::new(Admission {
        source: source.clone(),
        credential: origin.credential.clone(),
        policy: origin.policy.clone(),
        expires: origin.expires,
        principals,
    });
    commit(
        store,
        tx,
        &origin.id,
        Change::Prepare { admission },
        Some((tenant, actor, room)),
        origin.expires,
    )
    .map(drop)
}
pub(super) fn pending(c: &Connection) -> Result<Vec<String>> {
    let Some(index) = installed(c) else {
        return Ok(Vec::new());
    };
    let rows = index.0.read().map_err(err)?;
    Ok(rows.pending.iter().cloned().collect())
}
pub(super) fn ids(c: &Connection, cid: &str) -> Result<Vec<String>> {
    let Some(index) = installed(c) else {
        return Ok(Vec::new());
    };
    let rows = index.0.read().map_err(err)?;
    Ok(rows.rooms.get(cid).into_iter().flatten().cloned().collect())
}
pub(super) fn reconcile_all(store: &Store) -> Result<usize> {
    let owner = store.require_runtime_owner()?;
    let Some(bound) = owner.session_writer.get() else {
        return Ok(0);
    };
    let pending = {
        let rows = bound.voice.0.read().map_err(err)?;
        rows.interrupted
            .iter()
            .map(|id| rows.by_id.get(id).cloned().ok_or_else(Error::storage))
            .collect::<Result<Vec<_>>>()?
    };
    if pending.len() > store.limits.connections {
        return Err(Error::storage());
    }
    let mut repaired = 0;
    for call in pending {
        let cid = &call.admission.source.request.conversation_id;
        let needed = [AuthorityScope::conversation(
            cid,
            crate::AuthorityMode::Write,
        )?];
        let guard = store.stable_authority(
            &AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT),
            || Ok(needed.to_vec()),
        )?;
        let mut c = store.connection_with_authority(&guard)?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(err)?;
        if !store.authority_covers(&guard, &needed) {
            return Err(Error::forbidden());
        }
        if commit(store, tx, &call.id, Change::Recover, None, i64::MAX)? {
            repaired += 1;
        }
    }
    Ok(repaired)
}
pub(super) fn issue(
    store: &Store,
    tx: rusqlite::Transaction<'_>,
    origin: &ProviderSessionVoiceOrigin,
    action: ProviderSessionVoiceAction,
    call: &Call,
    mut expires: i64,
) -> Result<
    Option<(
        i64,
        Option<String>,
        Option<String>,
        Option<quarantine::Ticket>,
    )>,
> {
    use ProviderSessionVoiceAction as Action;
    let mut quarantine = None;
    if call.closed.is_some() {
        return Ok(None);
    }
    match action {
        Action::Start | Action::End => {
            if action == Action::Start && call.create.is_some()
                || action == Action::End && call.end.is_some()
            {
                return Ok(None);
            }
            let change = if action == Action::Start {
                expires = expires.min(origin.current(store, &tx)?);
                Change::Start
            } else {
                Change::End
            };
            let key = format!("voice:{}", origin.id);
            if action == Action::Start {
                store.hold_voice_provider(
                    origin.conversation_id(),
                    origin.session_id(),
                    key.clone(),
                )?;
            }
            let committed = commit(store, tx, &origin.id, change, None, expires);
            if action == Action::Start
                && !matches!(&committed, Ok(true))
                && !committed
                    .as_ref()
                    .is_err_and(|e| e.code == "storage-unavailable")
            {
                store.retire_provider_release(
                    origin.conversation_id(),
                    origin.session_id(),
                    key,
                )?;
            }
            if !committed? {
                return Ok(None);
            }
        }
        Action::Status => {
            if call.create.is_none() || call.provider.is_none() {
                return Err(Error::new(
                    "reconciliation-required",
                    "Provider Session has no attributed resource to observe",
                ));
            }
        }
        Action::Reconcile | Action::ResolveQuarantine => {
            let resolving = action == Action::ResolveQuarantine;
            if call.provider.is_some()
                || call.quarantine.is_some() != resolving
                || !call
                    .create
                    .as_ref()
                    .is_some_and(|v| v.state == Status::Unknown)
            {
                return Err(Error::new(
                    "reconciliation-required",
                    "Provider Session requires an original unknown submission",
                ));
            }
            if resolving {
                quarantine = Some(quarantine::Ticket {
                    digest: call.ticket()?,
                });
            }
        }
    }
    Ok(Some((
        expires,
        call.provider.clone(),
        call.control.clone(),
        quarantine,
    )))
}
pub(super) fn observe(
    store: &Store,
    tx: rusqlite::Transaction<'_>,
    captured: &ProviderSessionVoiceCapture,
    call: &Call,
) -> Result<()> {
    let origin = &captured.origin;
    let mut collision = false;
    if let Some(provider) = &captured.provider_id {
        collision=tx.query_row("SELECT EXISTS(SELECT 1 FROM provider_session_voice WHERE id!=?1 AND provider_id=?2
            AND json_extract(policy_json,'$.provider')=?3 AND json_extract(policy_json,'$.route_reference')=?4
            AND json_extract(source_json,'$.route_owner_id')=?5)",
            params![origin.id,provider,origin.policy.provider,origin.policy.route_reference,origin.source.route_owner_id], |r|r.get(0)).map_err(err)?;
        let index = installed(&tx).ok_or_else(Error::storage)?;
        let rows = index.0.read().map_err(err)?;
        collision |= rows
            .resources
            .get(&call.resource(provider))
            .is_some_and(|id| id != &origin.id);
    }
    let answer = Answer {
        action: captured.action,
        provider: captured.provider_id.clone(),
        control: captured.control_url.clone(),
        reason: captured.ended_reason.clone(),
        observation: captured.observation.clone(),
        ticket: captured.quarantine.as_ref().map(|t| t.digest.clone()),
        collision,
    };
    commit(
        store,
        tx,
        &origin.id,
        Change::Observe {
            answer: Box::new(answer),
        },
        None,
        i64::MAX,
    )
    .map(drop)
}
pub(super) fn refuse(
    store: &Store,
    tx: rusqlite::Transaction<'_>,
    id: &str,
    code: &str,
) -> Result<bool> {
    commit(
        store,
        tx,
        id,
        Change::Refuse { code: code.into() },
        None,
        i64::MAX,
    )
}

#[cfg(test)]
mod tests;
