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
mod roles;
pub use roles::ProviderRoleChange;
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
    /// The installation copy that accepted this call. Another copy of the
    /// same state never dials or ends it, because the original may be on it.
    /// Absent means unknown, so not this copy.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    installation_copy: Option<String>,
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
    selecting: BTreeSet<String>,
    sms_links: BTreeMap<i64, ([u8; 32], String, i64)>,
    routes: routes::Routes,
    by_id: BTreeMap<String, Arc<Call>>,
    resources: BTreeMap<Resource, String>,
    historical: BTreeMap<Resource, BTreeSet<String>>,
    historical_ids: BTreeMap<String, Vec<String>>,
    // Immutable pre-journal identities are loaded once with their capacity.
    // They may prevent a conflicting admission but supply no current grant.
    originals: BTreeMap<String, HistoricalOrigin>,
    retained: u64,
    active: u64,
    rooms: BTreeMap<String, BTreeSet<String>>,
    pending: BTreeSet<String>,
    interrupted: BTreeSet<String>,
    effects: BTreeMap<String, (usize, usize)>,
    notices: BTreeMap<i64, ProviderSessionVoiceView>,
    times: BTreeMap<i64, i64>,
    /// When a provider read last found a call live. Never durable.
    live: BTreeMap<String, std::time::Instant>,
    /// When an end of such a call was first refused for want of that read.
    asked: BTreeMap<String, std::time::Instant>,
}
#[derive(Default)]
pub(crate) struct Index(RwLock<Calls>, roles::Gate);

pub(super) type HistoricalOrigin = (String, String, String, i64);

pub(super) struct AdmissionSnapshot {
    pub(super) saved: Option<Arc<Call>>,
    pub(super) historical: Option<HistoricalOrigin>,
    pub(super) total: u64,
    pub(super) active: u64,
}

impl Index {
    pub(super) fn admission_snapshot(&self, id: &str) -> Result<AdmissionSnapshot> {
        let state = self.0.read().map_err(err)?;
        Ok(AdmissionSnapshot {
            saved: state.by_id.get(id).cloned(),
            historical: state.originals.get(id).cloned(),
            total: state.retained.saturating_add(state.by_id.len() as u64),
            active: state.active.saturating_add(state.pending.len() as u64),
        })
    }
}

impl Index {
    pub(crate) fn take_sms_links(&self) -> Result<BTreeMap<i64, ([u8; 32], String, i64)>> {
        Ok(std::mem::take(&mut self.0.write().map_err(err)?.sms_links))
    }

    pub(crate) fn sms_hold(&self, id: &str) -> Result<voice::Hold> {
        self.0
            .read()
            .map_err(err)?
            .contacts
            .hold(id)
            .ok_or_else(Error::storage)
    }
}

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
    // Imported owners reserve names even after termination. An exact replay
    // of the same owner is allowed, even if it was present at activation.
    fn collides(&self, key: &Resource, owner: &str) -> bool {
        self.historical
            .get(key)
            .is_some_and(|ids| ids.len() > 1 || !ids.contains(owner))
            || self.resources.get(key).is_some_and(|id| id != owner)
    }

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
impl Index {
    /// After a takeover the search for incoming calls starts at that moment.
    pub(crate) fn search_from(&self, since: i64) -> Result<()> {
        self.0.write().map_err(err)?.routes.start_at(since);
        Ok(())
    }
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
    // Unsigned private rows cannot establish a predecessor in this journal.
    // Never start a second resource lineage for an earlier installation.
    if c.query_row("SELECT EXISTS(SELECT 1 FROM main.incoming_contact_resources) OR EXISTS(SELECT 1 FROM main.provider_voice_ingress)", [], |r|r.get::<_,bool>(0)).map_err(err)? {
        return Err(Error::storage());
    }
    // Retain the names and capacity of pre-installation outbound calls.
    // They can block a duplicate, never supply an inbound origin or authority.
    let mut historical = c
        .prepare(
            "SELECT json_extract(policy_json,'$.provider'),
        json_extract(policy_json,'$.route_reference'), json_extract(source_json,'$.route_owner_id'),
        provider_id, closed_at IS NULL, id, json_extract(source_json,'$.request.conversation_id'),
        caller_credential_id, source_json, policy_json, expires_at
        FROM main.provider_session_voice",
        )
        .map_err(err)?;
    let mut legacy = historical.query([]).map_err(err)?;
    while let Some(row) = legacy.next().map_err(err)? {
        // The ordinary provider binding is immutable. Mounted admissions
        // always publish into rooms below, including on journal replay.
        rows.historical_ids
            .entry(row.get(6).map_err(err)?)
            .or_default()
            .push(row.get(5).map_err(err)?);
        let legacy_id: String = row.get(5).map_err(err)?;
        let original = (
            row.get(7).map_err(err)?,
            row.get(8).map_err(err)?,
            row.get(9).map_err(err)?,
            row.get(10).map_err(err)?,
        );
        if rows.originals.insert(legacy_id, original).is_some() {
            return Err(Error::storage());
        }
        rows.retained += 1;
        rows.active += u64::from(row.get::<_, bool>(4).map_err(err)?);
        if let Some(id) = row.get::<_, Option<String>>(3).map_err(err)? {
            rows.historical
                .entry((
                    row.get(0).map_err(err)?,
                    row.get(1).map_err(err)?,
                    row.get(2).map_err(err)?,
                    id,
                ))
                .or_default()
                .insert(row.get(5).map_err(err)?);
        }
    }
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
    Ok(Arc::new(Index(RwLock::new(rows), Default::default())))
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
    let (installation, seq) = crate::ephemeral_journal::application_address(&tx)?;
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

fn principal_room(c: &Connection, identity: &str, cid: &str) -> Result<(i64, i64, i64)> {
    let who = crate::identity::directory::lookup(c, identity)?;
    let room = crate::membership::journal::room(c, cid)?;
    if who.revoked || who.tenant_id != room.tenant {
        return Err(Error::forbidden());
    }
    let (tenant, actor) = who.keys.ok_or_else(Error::forbidden)?;
    Ok((tenant, actor, room.key))
}
fn scope(tx: &Connection, source: &Source) -> Result<(i64, i64, i64, Vec<i64>)> {
    let (tenant, actor, room) = principal_room(
        tx,
        &source.caller.identity_id,
        &source.request.conversation_id,
    )?;
    let mut principals = Vec::with_capacity(source.audience.len());
    for member in &source.audience {
        let who = crate::identity::directory::lookup(tx, &member.identity_id)?;
        let (t, k) = who.keys.ok_or_else(Error::forbidden)?;
        if who.revoked || t != tenant {
            return Err(Error::forbidden());
        }
        principals.push(k);
    }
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
        installation_copy: Some(store.authority.state_identity().into()),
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
        return crate::authority_facts::all(c,
            "SELECT id FROM provider_session_voice WHERE json_extract(source_json,'$.request.conversation_id')=?1 ORDER BY id",
            rusqlite::params![cid],|r|r.get(0));
    };
    let rows = index.0.read().map_err(err)?;
    let mut ids = rows.historical_ids.get(cid).cloned().unwrap_or_default();
    ids.extend(rows.rooms.get(cid).into_iter().flatten().cloned());
    Ok(ids)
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
/// Remember a read that found a call of another copy live, for one end of it
/// after a takeover.
pub(super) fn seen_live(c: &Connection, captured: &ProviderSessionVoiceCapture) -> Result<()> {
    if matches!(
        captured.action,
        ProviderSessionVoiceAction::Start | ProviderSessionVoiceAction::End
    ) || !matches!(
        captured.observation.state,
        State::Voice(VoiceState::Starting | VoiceState::Active)
    ) {
        return Ok(());
    }
    let index = installed(c).ok_or_else(Error::storage)?;
    let mut rows = index.0.write().map_err(err)?;
    rows.live.insert(captured.origin.id.clone(), captured.began);
    Ok(())
}
/// Whether a read made for this end found the call live. Uses the read up.
pub(super) fn take_live(c: &Connection, id: &str) -> Result<bool> {
    let index = installed(c).ok_or_else(Error::storage)?;
    let mut rows = index.0.write().map_err(err)?;
    let live = rows.live.remove(id);
    let asked = *rows
        .asked
        .entry(id.into())
        .or_insert_with(std::time::Instant::now);
    Ok(live.is_some_and(|read| crate::proves_live(read, asked)))
}
pub(super) fn observe(
    store: &Store,
    tx: rusqlite::Transaction<'_>,
    captured: &ProviderSessionVoiceCapture,
    call: &Call,
) -> Result<()> {
    let origin = &captured.origin;
    let collision = if let Some(provider) = &captured.provider_id {
        let index = installed(&tx).ok_or_else(Error::storage)?;
        let rows = index.0.read().map_err(err)?;
        rows.collides(&call.resource(provider), &origin.id)
    } else {
        false
    };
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
    let code = match get(&tx, id)? {
        Some(call) if call.foreign(store) => crate::RESTORED_COPY,
        _ => code,
    };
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

#[cfg(test)]
pub(super) fn test_latest_since(c: &Connection) -> Result<i64> {
    let index = installed(c).ok_or_else(Error::storage)?;
    let state = index.0.read().map_err(err)?;
    state.routes.test_latest_since()
}
#[cfg(test)]
pub(super) fn test_route_position(c: &Connection, id: &str) -> Result<(i64, i64)> {
    let index = installed(c).ok_or_else(Error::storage)?;
    let state = index.0.read().map_err(err)?;
    state.routes.test_position(id)
}
#[cfg(any(test, feature = "test-support"))]
pub(super) fn test_route_rewind(c: &Connection, id: &str, ms: i64) -> Result<()> {
    let index = installed(c).ok_or_else(Error::storage)?;
    let mut state = index.0.write().map_err(err)?;
    state.routes.test_rewind(id, ms)
}
#[cfg(any(test, feature = "test-support"))]
pub(super) fn test_route_cursors(c: &Connection, id: &str) -> Result<(i64, i64)> {
    let index = installed(c).ok_or_else(Error::storage)?;
    let state = index.0.read().map_err(err)?;
    state.routes.test_cursors(id)
}
#[cfg(test)]
pub(super) fn test_private_reason(c: &Connection, id: &str) -> Result<Option<String>> {
    Ok(get(c, id)?.ok_or_else(Error::storage)?.reason.clone())
}

/// Observe the actual admitted call's attempts, including a cleanup bound
/// to that call's creation. No attempt can be borrowed from another call.
#[cfg(test)]
pub(super) fn test_effects(
    c: &Connection,
    invitation: Option<&str>,
) -> Result<Vec<(String, Option<String>)>> {
    let index = installed(c).ok_or_else(Error::storage)?;
    let state = index.0.read().map_err(err)?;
    let mut attempts = Vec::new();
    let label = |a: &Attempt| {
        match a.state {
            Status::Submitting => "submitting",
            Status::Unknown => "unknown",
            Status::Confirmed => "confirmed",
            Status::Failed => "failed",
        }
        .to_owned()
    };
    for (id, call) in &state.by_id {
        if invitation.is_some_and(|i| i != call.admission.source.invitation_record_id) {
            continue;
        }
        if let Some(create) = &call.create {
            attempts.push((label(create), None));
        }
        if let Some(end) = &call.end {
            if call.create.is_none() {
                return Err(Error::storage());
            }
            attempts.push((label(end), Some(id.clone())));
        }
    }
    attempts.sort_by_key(|(_, id)| id.is_some());
    Ok(attempts)
}

#[cfg(test)]
pub(super) fn test_revision(c: &Connection, id: &str) -> Result<u64> {
    Ok(get(c, id)?.ok_or_else(Error::storage)?.revision)
}

/// The external resource and cleanup address a call may use, if any.
#[cfg(test)]
pub(super) fn test_binding(c: &Connection, id: &str) -> Result<(Option<String>, Option<String>)> {
    let call = get(c, id)?.ok_or_else(Error::storage)?;
    Ok((call.provider.clone(), call.control.clone()))
}
/// The unattributed answer retained beside, never inside, that binding.
#[cfg(test)]
pub(super) fn test_quarantine(c: &Connection, id: &str) -> Result<String> {
    let call = get(c, id)?.ok_or_else(Error::storage)?;
    serde_json::to_string(call.quarantine.as_ref().ok_or_else(Error::storage)?).map_err(err)
}
