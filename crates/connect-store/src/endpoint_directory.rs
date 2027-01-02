//! Verified device and endpoint facts. Bootstrap once, then suspend affected
//! entries before commit and refresh only those keys under the existing
//! writer. Runtime lookup never takes the Store connection.
mod native;
#[cfg(test)]
mod tests;
use crate::media_authorization::{established::Key, Registry};
use crate::runtime_membership::{Generation, Withdrawals};
use crate::Store;
use connect_protocol::{provisioning::EndpointTransport, Error, Result};
use rusqlite::{Connection, Row};
use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, OnceLock, RwLock, Weak};

/// Contains private route metadata. Authentication is a separate check.
pub struct VerifiedEndpoint {
    generation: Generation,
    pub id: String,
    pub tenant: String,
    pub identity: String,
    pub revision: u64,
    pub device: String,
    pub device_kind: String,
    pub device_platform: String,
    pub transport: EndpointTransport,
    pub address: String,
    pub capabilities: Vec<String>,
    pub secret_ref: Option<String>,
    pub route_owner: String,
}
/// A person's own device. Its route owner only records who provisioned it.
/// Any other transport reaches the person through the route owner's account.
fn personal(transport: &EndpointTransport) -> bool {
    matches!(
        transport,
        EndpointTransport::Quic | EndpointTransport::Webtransport | EndpointTransport::Webrtc
    )
}

/// The account whose own authority a route over `transport` needs, if any.
pub(crate) fn route_account<'a>(
    transport: &EndpointTransport,
    route_owner: &'a str,
) -> Option<&'a str> {
    (!personal(transport)).then_some(route_owner)
}

impl VerifiedEndpoint {
    /// The account that carries this route and needs its own authority, such
    /// as the SIP account of a telephone. A person's own device has none.
    pub fn route_account(&self) -> Option<&str> {
        route_account(&self.transport, &self.route_owner)
    }

    /// Whether `actor` may use the account behind this route, if it has one.
    pub fn permits_route(&self, actor: &crate::Actor) -> bool {
        self.route_account()
            .is_none_or(|account| actor.permits_recipient(account))
    }

    /// Whether `actor` may move a call to this endpoint. Moving it to a
    /// telephone places a call, so the mover needs that permission as well.
    pub fn permits_move(&self, actor: &crate::Actor) -> bool {
        let dials = matches!(
            self.transport,
            EndpointTransport::Telephone | EndpointTransport::Sip
        );
        self.permits_route(actor) && (!dials || actor.permits("sip_dial"))
    }

    /// A negative fence for a previously admitted physical stream. Never
    /// grants permission. Does not acquire the provisioning registry lock.
    pub fn withdrawn(&self) -> bool {
        !self.generation.current()
    }

    /// Wake a route waiting on this exact endpoint, even after a later
    /// grant installs another endpoint with identical public facts.
    pub async fn invalidated(&self) {
        self.generation.invalidated().await;
    }

    fn dependencies(&self) -> impl Iterator<Item = Key> {
        [
            Some(Key::new("identity", &self.identity, None)),
            self.route_account()
                .map(|account| Key::new("identity", account, None)),
            Some(Key::new("device", &self.device, None)),
        ]
        .into_iter()
        .flatten()
    }
}

#[derive(Clone)]
pub struct EndpointDirectory(Weak<Registry>);

impl EndpointDirectory {
    pub fn verified(&self, endpoint: &str) -> Option<Arc<VerifiedEndpoint>> {
        let registry = self.0.upgrade()?;
        if registry.stopped() {
            return None;
        }
        let index = registry.endpoints.0.get()?.read().ok()?;
        if index.suspended.contains_key(endpoint) {
            return None;
        }
        index.by_id.get(endpoint).cloned()
    }
    /// Fence an old observation even after a revoke and regrant.
    pub fn current(&self, original: &Arc<VerifiedEndpoint>) -> bool {
        self.verified(&original.id)
            .is_some_and(|active| Arc::ptr_eq(&active, original))
    }
}

#[derive(Default)]
struct Entries {
    by_id: HashMap<String, Arc<VerifiedEndpoint>>,
    native: native::Profiles,
    dependents: HashMap<Key, BTreeSet<String>>,
    suspended: HashMap<String, Arc<()>>,
}
impl Entries {
    fn insert(&mut self, value: VerifiedEndpoint) {
        for key in value.dependencies() {
            self.dependents
                .entry(key)
                .or_default()
                .insert(value.id.clone());
        }
        let value = Arc::new(value);
        self.native.insert(&value);
        self.by_id.insert(value.id.clone(), value);
    }
    fn remove(&mut self, id: &str) {
        let Some(value) = self.by_id.remove(id) else {
            return;
        };
        self.native.remove(&value);
        for key in value.dependencies() {
            if let Some(ids) = self.dependents.get_mut(&key) {
                ids.remove(id);
                if ids.is_empty() {
                    self.dependents.remove(&key);
                }
            }
        }
    }
}

/// Production latches both marks of a changing endpoint under one lock.
/// These set one alone, to show that a reader refuses on either.
#[cfg(test)]
impl Index {
    pub(crate) fn withdraw_only_for_test(&self, id: &str) {
        let entries = self.0.get().unwrap().read().unwrap();
        Withdrawals::default().invalidate(&entries.by_id[id].generation);
    }

    pub(crate) fn suspend_only_for_test(&self, id: &str) {
        let mut entries = self.0.get().unwrap().write().unwrap();
        entries.suspended.insert(id.to_owned(), Arc::new(()));
    }
}

#[derive(Default)]
pub(crate) struct Index(OnceLock<RwLock<Entries>>);
pub(crate) type Suspended = HashMap<String, Arc<()>>;

impl Index {
    pub(crate) fn suspend(&self, changes: &BTreeSet<Key>, pending: &mut Suspended) -> Result<()> {
        let Some(entries) = self.0.get() else {
            return Ok(());
        };
        let mut affected = BTreeSet::new();
        let mut entering = Vec::new();
        {
            let entries = entries.read().map_err(|_| Error::storage())?;
            for key in changes {
                if let Some(id) = key.endpoint_id() {
                    affected.insert(id.to_owned());
                }
                if let Some((id, transport, device, owner)) = key.native_endpoint()? {
                    affected.insert(id.to_owned());
                    entering.push((id, transport, device, owner));
                }
                if let Some(ids) = entries.dependents.get(key) {
                    affected.extend(ids.iter().cloned());
                }
            }
        }
        if !affected.is_empty() {
            let mut retired = Withdrawals::default();
            let mut entries = entries.write().map_err(|_| Error::storage())?;
            for id in affected {
                if let Some(previous) = entries.by_id.get(&id) {
                    retired.invalidate(&previous.generation);
                }
                let ticket = Arc::new(());
                entries.suspended.insert(id.clone(), ticket.clone());
                pending.insert(id, ticket);
            }
            for (id, transport, device, owner) in entering {
                entries.native.suspend(id, &device, transport, owner);
            }
        }
        Ok(())
    }
    pub(crate) fn settle(&self, c: &Connection, pending: Suspended, clean: bool) {
        let Some(entries) = self.0.get() else {
            return;
        };
        for (id, ticket) in pending {
            let next = if clean {
                one(c, &id)
            } else {
                Err(Error::storage())
            };
            let Ok(mut entries) = entries.write() else {
                return;
            };
            if entries
                .suspended
                .get(&id)
                .is_none_or(|current| !Arc::ptr_eq(current, &ticket))
            {
                continue;
            }
            let Ok(next) = next else {
                // Removing an unresolved member could make its sibling look
                // unambiguous. Keep the suspension until an exact refresh.
                tracing::error!("Endpoint refresh failed, authority withdrawn");
                continue;
            };
            entries.remove(&id);
            entries.suspended.remove(&id);
            entries.native.release(&id);
            if let Some(value) = next {
                entries.insert(value);
            }
        }
    }
}

const VERIFIED:&str=
    "SELECT e.id,e.tenant_id,e.identity_id,e.revision,e.device_id,d.kind,d.platform,
            e.transport,e.address,e.capabilities_json,e.secret_ref,r.id
     FROM endpoints e
     JOIN identities i ON i.id=e.identity_id AND i.tenant_id=e.tenant_id AND i.revoked=0
     JOIN identities r ON r.id=COALESCE(e.route_owner_id,e.identity_id) AND r.tenant_id=e.tenant_id
       AND (r.revoked=0 OR e.transport IN ('quic','webtransport','webrtc'))
     JOIN devices d ON d.id=e.device_id AND d.tenant_id=e.tenant_id AND d.identity_id=e.identity_id AND d.revoked=0
     WHERE e.verification_state='verified' AND e.verified_at IS NOT NULL AND e.verification_evidence IS NOT NULL";

fn decode(row: &Row<'_>) -> rusqlite::Result<Result<VerifiedEndpoint>> {
    let transport: String = row.get(7)?;
    let capabilities: String = row.get(9)?;
    let (Ok(transport), Ok(capabilities)) = (
        serde_json::from_value(serde_json::Value::String(transport)),
        serde_json::from_str(&capabilities),
    ) else {
        return Ok(Err(Error::storage()));
    };
    Ok(Ok(VerifiedEndpoint {
        generation: Generation::default(),
        id: row.get(0)?,
        tenant: row.get(1)?,
        identity: row.get(2)?,
        revision: row.get(3)?,
        device: row.get(4)?,
        device_kind: row.get(5)?,
        device_platform: row.get(6)?,
        transport,
        address: row.get(8)?,
        capabilities,
        secret_ref: row.get(10)?,
        route_owner: row.get(11)?,
    }))
}
fn installed(
    c: &Connection,
    e: crate::provisioning::resources::Endpoint,
) -> Result<Option<VerifiedEndpoint>> {
    if !e.verified() {
        return Ok(None);
    }
    // The installed endpoint and the identities it depends on come from
    // the same activation. Losing that owner must never reopen bootstrap.
    let owner = crate::authority_facts::active_owner(c)
        .filter(|owner| owner.current())
        .ok_or_else(Error::storage)?;
    crate::authority_facts::used_process_state();
    let identities = owner.identities.get().ok_or_else(Error::storage)?;
    if !identities.endpoint_principals(
        &e.device.tenant,
        &e.device.identity,
        &e.route_owner,
        personal(&e.transport),
    )? {
        return Ok(None);
    }
    Ok(Some(VerifiedEndpoint {
        generation: Generation::default(),
        id: e.id,
        revision: e.revision,
        identity: e.device.identity,
        tenant: e.device.tenant,
        device: e.device.spec.id,
        device_kind: e.device.spec.kind,
        device_platform: e.device.spec.platform,
        address: e.address,
        transport: e.transport,
        capabilities: e.capabilities,
        secret_ref: e.secret_ref,
        route_owner: e.route_owner,
    }))
}
/// The endpoint as it is verified now, read on the caller's connection.
pub(crate) fn current_in(c: &Connection, id: &str) -> Result<Option<VerifiedEndpoint>> {
    one(c, id)
}
fn one(c: &Connection, id: &str) -> Result<Option<VerifiedEndpoint>> {
    if let Some(index) = crate::operations::application::installed(c) {
        // Activation imports all bootstrap endpoints before journal replay.
        // A miss in that owner is final, even before directory publication.
        return match index.resources.endpoint(id)? {
            Some(endpoint) => installed(c, endpoint),
            None => Ok(None),
        };
    }
    use rusqlite::OptionalExtension;
    c.prepare_cached(&format!("{VERIFIED} AND e.id=?1"))
        .map_err(|_| Error::storage())?
        .query_row([id], decode)
        .optional()
        .map_err(|_| Error::storage())?
        .transpose()
}

impl Store {
    /// A caller already within a Store unit cannot acquire the same writer
    /// to initialize the directory. Resolve its single endpoint in that unit.
    pub(crate) fn verified_endpoint_in(
        &self,
        c: &Connection,
        id: &str,
    ) -> Result<Option<Arc<VerifiedEndpoint>>> {
        if self.media_authorization.stopped() {
            return Ok(None);
        }
        if self.media_authorization.endpoints.0.get().is_some() {
            return Ok(EndpointDirectory(Arc::downgrade(&self.media_authorization)).verified(id));
        }
        one(c, id).map(|v| v.map(Arc::new))
    }
    pub fn endpoint_directory(&self) -> Result<EndpointDirectory> {
        let index = &self.media_authorization.endpoints;
        if index.0.get().is_none() {
            let mut c = self.connection()?;
            // Serialize first installation with writers on joined handles.
            let tx = c
                .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
                .map_err(|_| Error::storage())?;
            if index.0.get().is_none() {
                let mut entries = Entries::default();
                if crate::operations::application::installed(&tx).is_none() {
                    let mut select = tx.prepare(VERIFIED).map_err(|_| Error::storage())?;
                    for row in select.query_map([], decode).map_err(|_| Error::storage())? {
                        entries.insert(row.map_err(|_| Error::storage())??);
                    }
                } else if let Some(owner) = crate::operations::application::installed(&tx) {
                    for endpoint in owner.resources.verified()? {
                        if let Some(value) = installed(&tx, endpoint)? {
                            entries.insert(value);
                        }
                    }
                }
                let _ = index.0.set(RwLock::new(entries));
            }
            tx.rollback().map_err(|_| Error::storage())?;
        }
        Ok(EndpointDirectory(Arc::downgrade(&self.media_authorization)))
    }
}
