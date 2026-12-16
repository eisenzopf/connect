//! Discovery starts at the retained account binding. Reassigning a worker is
//! process-local. Only the binding and acknowledged scan boundary survive.
use super::super::ingress::Binding;
use super::*;

#[derive(Serialize, Deserialize, Clone)]
#[serde(deny_unknown_fields)]
pub(in crate::transitions::provider_sessions) struct Route {
    policy: ProviderVoiceIngressPolicy,
    binding: Binding,
    since: i64,
    cursor: i64,
}
#[derive(Serialize, Deserialize, Clone)]
#[serde(deny_unknown_fields)]
pub(in crate::transitions::provider_sessions) struct Cursor {
    route: String,
    before: i64,
    until: i64,
}
impl Cursor {
    pub(in crate::transitions::provider_sessions) fn advance(
        route: &str,
        before: i64,
        until: i64,
    ) -> Option<Self> {
        (until != before).then(|| Self {
            route: route.into(),
            before,
            until,
        })
    }
}
struct EntryState {
    route: Route,
    scope: (i64, i64, i64),
    revision: i64,
    digest: [u8; 32],
    worker: Option<String>,
}
type Account = (String, String);
type Selector = (Account, String, String, String);
#[derive(Default)]
pub(super) struct Routes {
    ids: BTreeMap<String, EntryState>,
    accounts: BTreeMap<Account, String>,
    selectors: BTreeMap<Selector, BTreeSet<String>>,
}
fn account(p: &ProviderSessionVoicePolicy) -> Account {
    (p.provider.clone(), p.route_reference.clone())
}
fn selection(p: &ProviderSessionVoicePolicy, caller: &str) -> Selector {
    (
        account(p),
        p.assistant_id.clone(),
        p.phone_number_id.clone(),
        caller.into(),
    )
}
fn key(route: &str) -> String {
    format!(
        "pvoice_route_{}",
        hex::encode(Sha256::digest(route.as_bytes()))
    )
}
impl Routes {
    fn insert(
        &mut self,
        route: Route,
        scope: (i64, i64, i64),
        digest: [u8; 32],
        worker: Option<String>,
    ) -> Result<()> {
        let p = &route.policy;
        let b = &route.binding;
        let account = account(&p.policy);
        let caller = b.endpoint["address"].as_str().ok_or_else(Error::storage)?;
        if self.ids.contains_key(&p.id)
            || self
                .accounts
                .get(&account)
                .is_some_and(|old| old != &b.route_owner_id)
            || route.since <= 0
            || route.cursor < route.since.saturating_mul(1000)
            || b.caller.conversation_id != p.conversation_id
            || b.target.conversation_id != p.conversation_id
            || b.caller.identity_id == b.target.identity_id
            || !b.caller.active
            || !b.target.active
        {
            return Err(conflict());
        }
        p.policy.validate()?;
        self.accounts.insert(account, b.route_owner_id.clone());
        self.selectors
            .entry(selection(&p.policy, caller))
            .or_default()
            .insert(p.id.clone());
        self.ids.insert(
            p.id.clone(),
            EntryState {
                route,
                scope,
                revision: 1,
                digest,
                worker,
            },
        );
        Ok(())
    }
    /// Even an ambiguous scan with no new call advances the exact route
    /// together with its held contacts, in the same SQL append.
    pub(super) fn checkpoint(
        &self,
        cursor: &Cursor,
        head: &(String, i64, i64),
        runtime: &str,
        contacts: usize,
    ) -> Result<Decision> {
        let old = self.ids.get(&cursor.route).ok_or_else(Error::storage)?;
        self.require(cursor, old.scope)?;
        let (tenant, actor, room) = old.scope;
        Ok(Decision {
            installation: head.0.clone(),
            seq: head.1,
            at: head.2,
            runtime: runtime.into(),
            tenant,
            actor,
            room,
            id: key(&cursor.route),
            version: old.revision + 1,
            previous: Some(old.digest),
            change: Change::Scanned {
                cursor: cursor.clone(),
                contacts: u32::try_from(contacts).map_err(err)?,
            },
        })
    }
    pub(super) fn require(&self, c: &Cursor, scope: (i64, i64, i64)) -> Result<()> {
        let old = self.ids.get(&c.route).ok_or_else(Error::storage)?;
        if old.route.cursor != c.before
            || c.until <= c.before
            || c.until > c.before.saturating_add(60_000)
            || scope != old.scope
            || old.revision == i64::MAX
        {
            return Err(conflict());
        }
        Ok(())
    }
    pub(super) fn publish(&mut self, c: &Cursor, digest: [u8; 32]) -> Result<()> {
        let old = self.ids.get_mut(&c.route).ok_or_else(Error::storage)?;
        old.revision += 1;
        old.digest = digest;
        old.route.cursor = c.until;
        Ok(())
    }
    pub(super) fn replay(&mut self, d: &Decision, body: &[u8]) -> Result<bool> {
        let scope = (d.tenant, d.actor, d.room);
        let digest = Sha256::digest(body).into();
        match &d.change {
            Change::Route { route } => {
                if d.version != 1 || d.previous.is_some() || d.id != key(&route.policy.id) {
                    return Err(Error::storage());
                }
                self.insert(route.as_ref().clone(), scope, digest, None)?;
                Ok(true)
            }
            Change::Scanned { cursor: c, .. } => {
                self.require(c, scope)?;
                let old = self.ids.get(&c.route).ok_or_else(Error::storage)?;
                if d.id != key(&c.route)
                    || d.previous != Some(old.digest)
                    || d.version != old.revision + 1
                {
                    return Err(Error::storage());
                }
                self.publish(c, digest)?;
                Ok(true)
            }
            Change::Import {
                ingress,
                cursor: Some(c),
                ..
            } => {
                if ingress != &c.route {
                    return Err(Error::storage());
                }
                self.require(c, scope)?;
                self.publish(c, digest)?;
                Ok(false)
            }
            _ => Ok(false),
        }
    }
}
pub(in crate::transitions::provider_sessions) fn current(
    c: &Connection,
    policy: &ProviderVoiceIngressPolicy,
    binding: &Binding,
    worker: &str,
) -> Result<Option<(i64, i64)>> {
    let Some(index) = installed(c) else {
        return Ok(None);
    };
    let rows = index.0.read().map_err(err)?;
    let Some(old) = rows.routes.ids.get(&policy.id) else {
        return Ok(None);
    };
    if &old.route.policy != policy
        || &old.route.binding != binding
        || old.worker.as_deref() != Some(worker)
    {
        return Err(Error::forbidden());
    }
    Ok(Some((old.route.since, old.route.cursor)))
}
pub(in crate::transitions::provider_sessions) fn matches(
    c: &Connection,
    p: &ProviderSessionVoicePolicy,
    caller: &str,
) -> Result<Vec<(String, String, String, String, i64)>> {
    let Some(index) = installed(c) else {
        return Ok(vec![]);
    };
    let rows = index.0.read().map_err(err)?;
    let mut out = Vec::new();
    for id in rows
        .routes
        .selectors
        .get(&selection(p, caller))
        .into_iter()
        .flatten()
        .take(65)
    {
        let route = &rows.routes.ids.get(id).ok_or_else(Error::storage)?.route;
        out.push((
            id.clone(),
            route.policy.conversation_id.clone(),
            lifecycle::encoded(&route.policy.policy)?,
            lifecycle::encoded(&route.binding)?,
            route.since,
        ));
    }
    Ok(out)
}

pub(in crate::transitions::provider_sessions) fn configure(
    store: &Store,
    tx: rusqlite::Transaction<'_>,
    role: &ProviderSessionVoiceWorker,
    p: ProviderVoiceIngressPolicy,
    b: Binding,
) -> Result<()> {
    let owner = store.require_runtime_owner()?;
    let writer = owner.session_writer.get().ok_or_else(Error::storage)?;
    let mut state = writer.voice.0.write().map_err(err)?;
    if let Some(old) = state.routes.ids.get_mut(&p.id) {
        if old.route.policy != p || old.route.binding != b {
            return Err(conflict());
        }
        role.require(store)?;
        tx.commit().map_err(err)?;
        old.worker = Some(role.id.clone());
        return Ok(());
    }
    let legacy:(u64,bool)=tx.query_row("SELECT count(*),coalesce(max(json_extract(policy_json,'$.provider')=?1 AND json_extract(policy_json,'$.route_reference')=?2 AND json_extract(source_json,'$.route_owner_id')!=?3),0) FROM provider_voice_ingress",params![p.policy.provider,p.policy.route_reference,b.route_owner_id],|r|Ok((r.get(0)?,r.get(1)?))).map_err(err)?;
    if legacy.1
        || state
            .routes
            .accounts
            .get(&account(&p.policy))
            .is_some_and(|old| old != &b.route_owner_id)
    {
        return Err(conflict());
    }
    if legacy.0.saturating_add(state.routes.ids.len() as u64) >= store.limits().operation_receipts {
        return Err(Error::new(
            "capacity-exceeded",
            "Incoming provider configuration budget exhausted",
        ));
    }
    let (tenant,actor,room):(i64,i64,i64)=tx.query_row("SELECT i.durable_tenant_k,i.durable_principal_k,v.conversation_k FROM identities i JOIN conversations v ON v.tenant_id=i.tenant_id WHERE i.id=?1 AND v.id=?2 AND i.revoked=0",params![b.caller.identity_id,p.conversation_id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).map_err(err)?;
    let at = crate::now();
    let id = key(&p.id);
    let route = Route {
        policy: p,
        binding: b,
        since: at,
        cursor: at.saturating_mul(1000),
    };
    let digest = append(
        store,
        tx,
        Change::Route {
            route: Box::new(route.clone()),
        },
        id,
        (tenant, actor, room),
        1,
        None,
        || role.current(),
    )?;
    state
        .routes
        .insert(route, (tenant, actor, room), digest, Some(role.id.clone()))
}
pub(super) fn scanned(
    store: &Store,
    tx: rusqlite::Transaction<'_>,
    cursor: Cursor,
    current: impl Fn() -> bool,
) -> Result<()> {
    let owner = store.require_runtime_owner()?;
    let writer = owner.session_writer.get().ok_or_else(Error::storage)?;
    let mut state = writer.voice.0.write().map_err(err)?;
    let old = state
        .routes
        .ids
        .get(&cursor.route)
        .ok_or_else(Error::storage)?;
    state.routes.require(&cursor, old.scope)?;
    let digest = append(
        store,
        tx,
        Change::Scanned {
            cursor: cursor.clone(),
            contacts: 0,
        },
        key(&cursor.route),
        old.scope,
        old.revision + 1,
        Some(old.digest),
        current,
    )?;
    state.routes.publish(&cursor, digest)
}
fn append(
    store: &Store,
    tx: rusqlite::Transaction<'_>,
    change: Change,
    id: String,
    scope: (i64, i64, i64),
    version: i64,
    previous: Option<[u8; 32]>,
    current: impl Fn() -> bool,
) -> Result<[u8; 32]> {
    let owner = store.require_runtime_owner()?;
    let writer = owner.session_writer.get().ok_or_else(Error::storage)?;
    let durable = writer.durable.upgrade().ok_or_else(Error::storage)?;
    let (installation,seq)=tx.query_row("SELECT id,(SELECT coalesce(max(seq),0)+1 FROM durable_journal_facts) FROM installation WHERE singleton=1",[],|r|Ok((r.get(0)?,r.get(1)?))).map_err(err)?;
    let (tenant, actor, room) = scope;
    let d = Decision {
        installation,
        seq,
        id,
        version,
        at: crate::now(),
        runtime: store.runtime_epoch().into(),
        tenant,
        actor,
        room,
        previous,
        change,
    };
    let body = writer
        .sdp
        .seal_provider(serde_json::to_vec(&d).map_err(err)?)?;
    let digest = Sha256::digest(&body).into();
    let tx = MovementTransaction::new(tx);
    durable
        .append_application(&tx, &fact(&d, body, Vec::new())?)
        .map_err(err)?;
    if !owner.current() || !current() {
        return Err(Error::forbidden());
    }
    tx.commit().map_err(err)?;
    Ok(digest)
}
