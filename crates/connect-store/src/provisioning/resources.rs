//! Resource reducer for installed administrative commands. The signed
//! private decision carries the change. Public outcomes omit route and key
//! material. A verified endpoint is published only after the decision commits.
use super::*;
mod bootstrap;
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeSet, HashMap},
    sync::{Mutex, RwLock},
};

type Outcome = ProvisioningOutcome;
type Command = ProvisioningCommand;
fn err<T>(_: T) -> Error {
    Error::storage()
}
#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct Device {
    pub(crate) tenant: String,
    pub(crate) identity: String,
    pub(crate) spec: DeviceSpec,
    pub(crate) revoked: bool,
    revision: u64,
}
impl Device {
    fn outcome(&self) -> Outcome {
        Outcome::Device {
            device_id: self.spec.id.clone(),
            identity_id: self.identity.clone(),
            revision: self.revision,
            revoked: self.revoked,
        }
    }
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Endpoint {
    pub(crate) id: String,
    pub(crate) device: Device,
    pub(crate) address: String,
    pub(crate) transport: EndpointTransport,
    pub(crate) capabilities: Vec<String>,
    pub(crate) secret_ref: Option<String>,
    pub(crate) route_owner: String,
    pub(crate) revision: u64,
    evidence: Option<String>,
    pub(crate) revoked: bool,
}
impl Endpoint {
    pub(crate) fn verified(&self) -> bool {
        !self.revoked && !self.device.revoked && self.evidence.is_some()
    }
    fn address_key(&self) -> (String, String, String) {
        (
            self.device.tenant.clone(),
            self.transport.as_str().into(),
            self.address.to_ascii_lowercase(),
        )
    }
    fn outcome(&self) -> Outcome {
        Outcome::Endpoint {
            endpoint_id: self.id.clone(),
            identity_id: self.device.identity.clone(),
            device_id: self.device.spec.id.clone(),
            revision: self.revision,
            capabilities: self.capabilities.clone(),
            transport: self.transport.clone(),
            verification_state: if self.revoked {
                "revoked"
            } else if self.verified() {
                "verified"
            } else {
                "unverified"
            }
            .into(),
        }
    }
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Signing {
    pub(crate) id: String,
    pub(crate) device: Device,
    pub(crate) algorithm: SigningAlgorithm,
    pub(crate) public_key: Vec<u8>,
    pub(crate) not_before: i64,
    pub(crate) expires: i64,
    pub(crate) revoked: bool,
    revision: u64,
    bindings: BTreeSet<String>,
}
impl Signing {
    fn outcome(&self) -> Outcome {
        Outcome::SigningKey {
            key_id: self.id.clone(),
            identity_id: self.device.identity.clone(),
            device_id: self.device.spec.id.clone(),
            algorithm: self.algorithm,
            not_before: self.not_before,
            expires_at: self.expires,
            revision: self.revision,
            revoked: self.revoked,
        }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) enum Change {
    Endpoint(Endpoint),
    Key(Signing),
    Device(Device),
}
impl Change {
    pub(super) fn outcome(&self) -> Outcome {
        match self {
            Self::Endpoint(e) => e.outcome(),
            Self::Key(k) => k.outcome(),
            Self::Device(d) => d.outcome(),
        }
    }
}
#[derive(Default)]
struct State {
    // Import only operation names. Legacy results can be tombstoned after
    // activation, so a matching replay must still verify current retention.
    legacy_admin: BTreeSet<(String, String, String)>,
    endpoints: HashMap<String, Endpoint>,
    devices: HashMap<String, Device>,
    keys: HashMap<String, Signing>,
    claims: HashMap<(String, String, String), String>,
    by_device: HashMap<String, BTreeSet<String>>,
    by_identity: HashMap<String, BTreeSet<String>>,
    by_credential: HashMap<String, BTreeSet<String>>,
    history: HashMap<String, u64>,
}
#[derive(Default)]
pub(crate) struct Directory {
    pub(crate) writer: Mutex<()>,
    state: RwLock<State>,
}
impl Directory {
    pub(crate) fn legacy_admin(&self, tenant: &str, owner: &str, id: &str) -> Result<bool> {
        Ok(self.state.read().map_err(err)?.legacy_admin.contains(&(
            tenant.into(),
            owner.into(),
            id.into(),
        )))
    }
    /// Devices, endpoints, signing keys, and credentials bound to those keys.
    #[cfg(test)]
    pub(crate) fn counts_for_test(&self) -> (u64, u64, u64, u64) {
        let state = self.state.read().unwrap();
        (
            state.devices.len() as u64,
            state.endpoints.len() as u64,
            state.keys.len() as u64,
            state
                .by_credential
                .values()
                .map(BTreeSet::len)
                .sum::<usize>() as u64,
        )
    }
    pub(crate) fn endpoint(&self, id: &str) -> Result<Option<Endpoint>> {
        Ok(self.state.read().map_err(err)?.endpoints.get(id).cloned())
    }
    pub(crate) fn device(&self, id: &str) -> Result<Option<Device>> {
        Ok(self.state.read().map_err(err)?.devices.get(id).cloned())
    }
    /// Include unverified candidates so routing can report their actual
    /// status. Limit the live inventory before filtering by transport.
    pub(crate) fn participant_endpoints(
        &self,
        identity: &str,
        limit: usize,
    ) -> Result<Vec<Endpoint>> {
        let state = self.state.read().map_err(err)?;
        let mut rows = Vec::new();
        for id in state.by_identity.get(identity).into_iter().flatten() {
            let device = state.devices.get(id).ok_or_else(Error::storage)?;
            if device.identity != identity || device.spec.id != *id {
                return Err(Error::storage());
            }
            if device.revoked {
                continue;
            }
            for key in state.by_device.get(id).into_iter().flatten() {
                let endpoint = state.endpoints.get(key).ok_or_else(Error::storage)?;
                if endpoint.revoked {
                    continue;
                }
                if endpoint.device != *device || endpoint.id != *key {
                    return Err(Error::storage());
                }
                if rows.len() == limit {
                    return Err(Error::new(
                        "capacity-exceeded",
                        "Participant endpoint inventory exceeds its bound",
                    ));
                }
                rows.push(endpoint.clone());
            }
        }
        rows.sort_unstable_by(|a, b| a.id.cmp(&b.id));
        Ok(rows)
    }
    pub(crate) fn signing(&self, id: &str) -> Result<Option<Signing>> {
        Ok(self.state.read().map_err(err)?.keys.get(id).cloned())
    }
    pub(crate) fn verified(&self) -> Result<Vec<Endpoint>> {
        Ok(self
            .state
            .read()
            .map_err(err)?
            .endpoints
            .values()
            .filter(|e| e.verified())
            .cloned()
            .collect())
    }
    /// Resolve only the verified QUIC bindings of this exact Device.
    /// Ambiguous devices cannot qualify an assistant's native path.
    pub(crate) fn assistant_audio_device(
        &self,
        tenant: &str,
        identity: &str,
        spec: &DeviceSpec,
    ) -> Result<bool> {
        let state = self.state.read().map_err(err)?;
        let Some(d) = state.devices.get(&spec.id) else {
            return Ok(false);
        };
        if d.revoked || d.tenant != tenant || d.identity != identity || &d.spec != spec {
            return Ok(false);
        }
        let mut verified = state
            .by_device
            .get(&spec.id)
            .into_iter()
            .flatten()
            .filter_map(|id| state.endpoints.get(id))
            .filter(|e| e.verified() && e.transport.as_str() == "quic");
        Ok(verified
            .next()
            .is_some_and(|e| &e.device == d && e.capabilities.iter().any(|cap| cap == "audio"))
            && verified.next().is_none())
    }
    pub(crate) fn keys_for(&self, credential: &str) -> Result<Vec<Signing>> {
        let state = self.state.read().map_err(err)?;
        Ok(state
            .by_credential
            .get(credential)
            .into_iter()
            .flatten()
            .filter_map(|id| state.keys.get(id))
            .filter(|k| {
                !k.revoked
                    && k.expires > now()
                    && state
                        .devices
                        .get(&k.device.spec.id)
                        .is_some_and(|d| !d.revoked)
            })
            .cloned()
            .collect())
    }
    pub(crate) fn install(&self, change: Change, outcome: &Outcome) -> Result<()> {
        if change.outcome() != *outcome {
            return Err(Error::storage());
        }
        let mut state = self.state.write().map_err(err)?;
        match change {
            Change::Endpoint(e) => {
                let id = e.device.spec.id.clone();
                if state.devices.get(&id).is_some_and(|d| d != &e.device)
                    || state.endpoints.get(&e.id).map_or(e.revision != 0, |old| {
                        old.revision.checked_add(1) != Some(e.revision)
                            || old.device != e.device
                            || old.address_key() != e.address_key()
                            || old.route_owner != e.route_owner
                            || (old.revoked && !e.revoked)
                    })
                {
                    return Err(Error::storage());
                }
                let address = e.address_key();
                if e.revoked {
                    if state.claims.get(&address) == Some(&e.id) {
                        state.claims.remove(&address);
                    }
                } else {
                    if state
                        .claims
                        .get(&address)
                        .is_some_and(|prior| prior != &e.id)
                    {
                        return Err(Error::storage());
                    }
                    state.claims.insert(address, e.id.clone());
                }
                state
                    .by_identity
                    .entry(e.device.identity.clone())
                    .or_default()
                    .insert(id.clone());
                state
                    .devices
                    .entry(id.clone())
                    .or_insert_with(|| e.device.clone());
                state.by_device.entry(id).or_default().insert(e.id.clone());
                state.endpoints.insert(e.id.clone(), e);
            }
            Change::Key(key) => {
                let device = key.device.spec.id.clone();
                if key.bindings.is_empty()
                    || key.bindings.len() > 128
                    || state.devices.get(&device).is_none_or(|d| {
                        d != &key.device
                            && !(key.revoked
                                && d.revoked
                                && d.spec == key.device.spec
                                && d.tenant == key.device.tenant
                                && d.identity == key.device.identity)
                    })
                {
                    return Err(Error::storage());
                }
                if let Some(old) = state.keys.get(&key.id) {
                    let changed = old.bindings != key.bindings || old.revoked != key.revoked;
                    if old.revoked
                        || old.device != key.device
                        || old.public_key != key.public_key
                        || old.algorithm != key.algorithm
                        || old.not_before != key.not_before
                        || old.expires != key.expires
                        || !old.bindings.is_subset(&key.bindings)
                        || old.revision.checked_add(u64::from(changed)) != Some(key.revision)
                    {
                        return Err(Error::storage());
                    }
                } else {
                    if key.revision != 0 || key.revoked || key.bindings.len() != 1 {
                        return Err(Error::storage());
                    }
                    let count = state.history.entry(device).or_default();
                    if *count >= 64 {
                        return Err(Error::storage());
                    }
                    *count += 1;
                }
                for credential in &key.bindings {
                    state
                        .by_credential
                        .entry(credential.clone())
                        .or_default()
                        .insert(key.id.clone());
                }
                state.keys.insert(key.id.clone(), key);
            }
            Change::Device(d) => {
                let id = d.spec.id.clone();
                let old = state.devices.get(&id).ok_or_else(Error::storage)?;
                if old.revoked
                    || !d.revoked
                    || old.spec != d.spec
                    || old.identity != d.identity
                    || old.tenant != d.tenant
                    || old.revision.checked_add(1) != Some(d.revision)
                {
                    return Err(Error::storage());
                }
                for endpoint in state.by_device.get(&id).cloned().unwrap_or_default() {
                    let e = state
                        .endpoints
                        .get_mut(&endpoint)
                        .ok_or_else(Error::storage)?;
                    if !e.revoked {
                        e.revoked = true;
                        e.revision += 1;
                        e.secret_ref = None;
                        e.device = d.clone();
                        let address = e.address_key();
                        state.claims.remove(&address);
                    }
                }
                state.devices.insert(id, d);
            }
        }
        Ok(())
    }
    pub(super) fn prepare(
        &self,
        c: &Connection,
        store: &Store,
        actor: &Actor,
        tenant: &str,
        command: &Command,
    ) -> Result<Option<Change>> {
        let state = self.state.read().map_err(err)?;
        let auth = |d: &Device, active: bool| -> Result<()> {
            if d.tenant != tenant || (active && d.revoked) {
                return Err(Error::forbidden());
            }
            require_identity(c, actor, tenant, &d.identity, active)
        };
        let changed = match command {
            Command::Endpoint {
                identity_id,
                device,
                transport,
                address,
                capabilities,
                secret_ref,
                ..
            } => {
                require_identity(c, actor, tenant, identity_id, true)?;
                let d = Device {
                    spec: device.clone(),
                    tenant: tenant.into(),
                    identity: identity_id.clone(),
                    revoked: false,
                    revision: 0,
                };
                if state
                    .devices
                    .get(&device.id)
                    .is_some_and(|current| current != &d)
                {
                    return Err(conflict());
                }
                let e = Endpoint {
                    id: format!("ep_{}", uuid::Uuid::new_v4()),
                    device: d,
                    transport: transport.clone(),
                    address: address.clone(),
                    capabilities: capabilities.clone(),
                    secret_ref: secret_ref.clone(),
                    route_owner: actor.identity_id.clone(),
                    evidence: None,
                    revision: 0,
                    revoked: false,
                };
                if state.claims.contains_key(&e.address_key()) {
                    return Err(conflict());
                }
                Change::Endpoint(e)
            }
            Command::VerifyEndpoint {
                endpoint_id,
                expected_revision,
                ..
            }
            | Command::RevokeEndpoint {
                endpoint_id,
                expected_revision,
                ..
            } => {
                let Some(mut e) = state.endpoints.get(endpoint_id).cloned() else {
                    return Ok(None);
                };
                auth(&e.device, true)?;
                if e.revision != *expected_revision || e.revoked {
                    return Err(conflict());
                }
                e.revision += 1;
                if let Command::VerifyEndpoint { evidence_ref, .. } = command {
                    if !e.verified() {
                        store.authority_writer_boundary.stage_native_profile(
                            e.transport.as_str(),
                            endpoint_id,
                            &e.device.spec.id,
                            &e.device.tenant,
                            &e.device.identity,
                        )?;
                    }
                    e.evidence = Some(evidence_ref.clone())
                } else {
                    e.revoked = true;
                    e.secret_ref = None
                }
                store
                    .authority_writer_boundary
                    .stage_provisioning("endpoint", endpoint_id)?;
                Change::Endpoint(e)
            }
            Command::SigningKey {
                identity_id,
                credential_id,
                device_id,
                key_id,
                algorithm,
                public_key,
                not_before,
                expires_at,
                expected_revision,
                ..
            } => {
                if !state.keys.contains_key(key_id)
                    && crate::operations::application::installed(c)
                        .map(|i| i.enrollment_rows.reserved(key_id))
                        .transpose()?
                        .unwrap_or(false)
                {
                    return Err(conflict());
                }
                let Some(device) = state.devices.get(device_id) else {
                    if state.keys.contains_key(key_id) {
                        return Err(conflict());
                    }
                    return Ok(None);
                };
                auth(device, true)?;
                let grant = crate::peer_credentials::credential_metadata(c, credential_id)?;
                if &device.identity != identity_id
                    || &grant.actor.identity_id != identity_id
                    || grant.tenant_id != tenant
                    || grant.issued_at <= 0
                    || grant.issued_at > now()
                    || grant.issued_at >= grant.actor.expires_at
                {
                    return Err(Error::forbidden());
                }
                if *expires_at <= now() || *expires_at > now() + 365 * 86400 {
                    return Err(Error::new(
                        "invalid-request",
                        "Signing key expiry must be within one year",
                    ));
                }
                let key = crate::peer_credentials::key_material(*algorithm, public_key)?;
                let mut signing = if let Some(old) = state.keys.get(key_id) {
                    if old.revoked
                        || &old.device != device
                        || old.public_key != key
                        || old.algorithm != *algorithm
                        || old.expires != *expires_at
                        || old.not_before != *not_before
                        || Some(old.revision) != *expected_revision
                    {
                        return Err(conflict());
                    }
                    old.clone()
                } else {
                    if expected_revision.is_some() {
                        return Err(conflict());
                    }
                    if state.history.get(device_id).copied().unwrap_or(0) >= 64 {
                        return Err(Error::new(
                            "capacity-exceeded",
                            "Signing key history capacity exceeded",
                        ));
                    }
                    Signing {
                        id: key_id.clone(),
                        device: device.clone(),
                        public_key: key,
                        algorithm: *algorithm,
                        not_before: *not_before,
                        expires: *expires_at,
                        revoked: false,
                        revision: 0,
                        bindings: BTreeSet::new(),
                    }
                };
                if signing.bindings.insert(credential_id.clone()) && expected_revision.is_some() {
                    signing.revision += 1
                }
                if signing.bindings.len() > 128 {
                    return Err(Error::new(
                        "capacity-exceeded",
                        "Signing key binding capacity exceeded",
                    ));
                }
                Change::Key(signing)
            }
            Command::RevokeSigningKey {
                key_id,
                expected_revision,
                ..
            } => {
                let Some(mut k) = state.keys.get(key_id).cloned() else {
                    return Ok(None);
                };
                auth(&k.device, false)?;
                if k.revoked || k.revision != *expected_revision {
                    return Err(conflict());
                }
                store
                    .authority_writer_boundary
                    .stage_provisioning("signing-key", key_id)?;
                k.revoked = true;
                k.revision += 1;
                Change::Key(k)
            }
            Command::RevokeDevice {
                device_id,
                expected_revision,
                ..
            } => {
                let Some(mut d) = state.devices.get(device_id).cloned() else {
                    return Ok(None);
                };
                auth(&d, false)?;
                if d.revoked || d.revision != *expected_revision {
                    return Err(conflict());
                }
                store
                    .authority_writer_boundary
                    .stage_provisioning("device", device_id)?;
                d.revoked = true;
                d.revision += 1;
                Change::Device(d)
            }
            _ => return Ok(None),
        };
        Ok(Some(changed))
    }
}
pub(crate) fn parent(c: &Connection, kind: &str, id: &str) -> Result<Option<String>> {
    let Some(index) = crate::operations::application::installed(c) else {
        return Ok(None);
    };
    Ok(match kind {
        "device" => index.resources.device(id)?.map(|d| d.identity),
        "endpoint" => index.resources.endpoint(id)?.map(|e| e.device.identity),
        "signing-key" => index.resources.signing(id)?.map(|k| k.device.identity),
        _ => return Err(Error::storage()),
    })
}
pub(crate) fn outcome(c: &Connection, kind: &str, id: &str) -> Result<Option<Outcome>> {
    let Some(index) = crate::operations::application::installed(c) else {
        return Ok(None);
    };
    Ok(match kind {
        "device" => index.resources.device(id)?.map(|d| d.outcome()),
        "endpoint" => index.resources.endpoint(id)?.map(|e| e.outcome()),
        "signing-key" => index.resources.signing(id)?.map(|k| k.outcome()),
        _ => return Err(Error::storage()),
    })
}

/// Point projections for recovery readers still joining independent legacy
/// facts. No bearer, public key bytes, or secret reference cross this boundary.
/// A missing installation or an unknown resource returns NULL.
pub(crate) fn register(
    c: &Connection,
    owner: &std::sync::Weak<crate::InstallationOwnership>,
    opening: Option<std::sync::Weak<crate::operations::application::Originals>>,
) -> Result<()> {
    use rusqlite::functions::FunctionFlags;
    crate::identity::directory::register(c, owner, opening.clone())?;
    let live = owner.clone();
    let replay = opening.clone();
    c.create_scalar_function(
        "connect_bootstrap_operations_v1",
        2,
        FunctionFlags::SQLITE_UTF8 | FunctionFlags::SQLITE_INNOCUOUS,
        move |ctx| {
            let Some(owner) = live.upgrade() else {
                return Ok(None::<String>);
            };
            if !owner.current() {
                return Err(rusqlite::Error::InvalidQuery);
            }
            let Some(index) = owner
                .session_writer
                .get()
                .map(|b| b.originals.clone())
                .or_else(|| replay.as_ref().and_then(std::sync::Weak::upgrade))
            else {
                return Ok(None);
            };
            crate::authority_facts::used_process_state();
            index
                .credentials
                .bootstrap_operations(&ctx.get::<String>(0)?, &ctx.get::<String>(1)?)
                .map_err(|_| rusqlite::Error::InvalidQuery)
        },
    )
    .map_err(err)?;
    let live = owner.clone();
    let replay = opening.clone();
    c.create_scalar_function(
        "connect_withdrawn_v1",
        2,
        FunctionFlags::SQLITE_UTF8 | FunctionFlags::SQLITE_INNOCUOUS,
        move |ctx| {
            let identity: String = ctx.get(0)?;
            let credential: Option<String> = ctx.get(1)?;
            let Some(owner) = live.upgrade() else {
                return Ok(false);
            };
            if !owner.current() {
                return Err(rusqlite::Error::InvalidQuery);
            }
            let Some(index) = owner
                .session_writer
                .get()
                .map(|b| b.originals.clone())
                .or_else(|| replay.as_ref().and_then(std::sync::Weak::upgrade))
            else {
                return Ok(false);
            };
            crate::authority_facts::used_process_state();
            index
                .credentials
                .withdrawn(&identity, credential.as_deref())
                .map_err(|_| rusqlite::Error::InvalidQuery)
        },
    )
    .map_err(err)?;
    // Existing relational readers can see withdrawals but cannot reissue or
    // mutate an installed grant. These point checks own no SQL result state.
    if opening.is_some() {
        install_authority(c)?;
    }
    for kind in ["endpoint", "device", "credential", "signing_key"] {
        let current = owner.clone();
        let opening = opening.clone();
        c.create_scalar_function(&format!("connect_issued_{kind}_v1"),1,
            FunctionFlags::SQLITE_UTF8 | FunctionFlags::SQLITE_INNOCUOUS,move |ctx|{
            let Some(id)=ctx.get::<Option<String>>(0)? else{return Ok(None::<String>)};
            let Some(owner)=current.upgrade().filter(|o|o.current()) else{return Ok(None)};
            let Some(orig)=owner.session_writer.get().map(|w|w.originals.clone()).or_else(||opening.as_ref().and_then(std::sync::Weak::upgrade)) else{return Ok(None)};
            crate::authority_facts::used_process_state();
            let bad=|_:Error|rusqlite::Error::InvalidQuery;
            let record=match kind{
                "device"=>orig.resources.device(&id).map_err(bad)?.map(|d|serde_json::json!({
                    "id":d.spec.id,"kind":d.spec.kind,"platform":d.spec.platform,"tenant_id":d.tenant,
                    "identity_id":d.identity,"revoked":d.revoked,"revision":d.revision})),
                "endpoint"=>orig.resources.endpoint(&id).map_err(bad)?.map(|e|serde_json::json!({
                    "id":e.id,"identity_id":e.device.identity,"tenant_id":e.device.tenant,"device_id":e.device.spec.id,
                    "transport":e.transport.as_str(),"address":e.address,"revision":e.revision,
                    "route_owner_id":e.route_owner,"capabilities_json":serde_json::Value::from(e.capabilities.clone()).to_string(),
                    "verification_state":if e.revoked{"revoked"}else if e.verified(){"verified"}else{"unverified"}})),
                "signing_key"=>orig.resources.signing(&id).map_err(bad)?.map(|k|serde_json::json!({
                    "key_id":k.id,"identity_id":k.device.identity,"tenant_id":k.device.tenant,"device_id":k.device.spec.id,
                    "algorithm":k.algorithm.as_str(),"revision":k.revision,"not_before":k.not_before,"expires_at":k.expires,"revoked":k.revoked})),
                "credential"=>orig.credentials.get(&id).map_err(bad)?.map(|g|serde_json::json!({
                    "id":g.id,"identity_id":g.identity,"issued_at":g.issued,"expires_at":g.expires,"revoked":g.revoked})),
                _=>return Err(rusqlite::Error::InvalidQuery),
            };
            Ok(record.map(|v|v.to_string()))
        }).map_err(err)?;
    }
    Ok(())
}

impl Directory {
    pub(crate) fn withdraw_identity(&self, identity: &str) -> Result<()> {
        let devices = self
            .state
            .read()
            .map_err(err)?
            .by_identity
            .get(identity)
            .cloned()
            .unwrap_or_default();
        for id in devices {
            let mut device = self.device(&id)?.ok_or_else(Error::storage)?;
            if !device.revoked {
                device.revoked = true;
                device.revision = device.revision.checked_add(1).ok_or_else(Error::storage)?;
                let outcome = device.outcome();
                self.install(Change::Device(device), &outcome)?;
            }
        }
        Ok(())
    }
    pub(crate) fn at_address(
        &self,
        tenant: &str,
        transport: &str,
        address: &str,
    ) -> Result<Option<Endpoint>> {
        let state = self.state.read().map_err(err)?;
        let key = (
            tenant.into(),
            transport.into(),
            address.to_ascii_lowercase(),
        );
        state
            .claims
            .get(&key)
            .map(|id| state.endpoints.get(id).cloned().ok_or_else(Error::storage))
            .transpose()
    }

    /// Enrollment creates a device and endpoint only on the first claim.
    /// A rotation binds a fresh key to the exact same live device and route.
    /// Reuse the same preparation at admission and on signed journal replay.
    pub(crate) fn enrollment(
        &self,
        tenant: &str,
        owner: &str,
        endpoint: &str,
        request: &connect_protocol::enrollment::EnrollmentRequest,
        credential: &str,
        at: i64,
    ) -> Result<Vec<Change>> {
        let state = self.state.read().map_err(err)?;
        let device = Device {
            spec: request.device.clone(),
            tenant: tenant.into(),
            identity: request.identity_id.clone(),
            revoked: false,
            revision: 0,
        };
        if state
            .devices
            .get(&device.spec.id)
            .is_some_and(|d| d != &device)
            || state.keys.contains_key(&request.key_id)
        {
            return Err(conflict());
        }
        if state.history.get(&device.spec.id).copied().unwrap_or(0) >= 64 {
            return Err(Error::new(
                "capacity-exceeded",
                "Signing key history capacity exceeded",
            ));
        }
        let mut changes = Vec::with_capacity(2);
        let target = Endpoint {
            id: endpoint.into(),
            device: device.clone(),
            address: request.endpoint_address.clone(),
            route_owner: owner.into(),
            transport: request.transport.endpoint_transport(),
            capabilities: request.capabilities.clone(),
            revoked: false,
            revision: 0,
            secret_ref: None,
            evidence: None,
        };
        if let Some(old) = state.endpoints.get(endpoint) {
            if old.revoked
                || old.device != device
                || old.route_owner != owner
                || old.transport != target.transport
                || old.address != target.address
                || old.capabilities != target.capabilities
                || old.secret_ref.is_some()
            {
                return Err(conflict());
            }
        } else {
            if state.claims.contains_key(&target.address_key()) {
                return Err(conflict());
            }
            changes.push(Change::Endpoint(target));
        }
        changes.push(Change::Key(Signing {
            id: request.key_id.clone(),
            device,
            algorithm: request.algorithm,
            public_key: crate::peer_credentials::key_material(
                request.algorithm,
                &request.public_key,
            )?,
            not_before: at,
            expires: request.credential_expires_at,
            revoked: false,
            revision: 0,
            bindings: BTreeSet::from([credential.into()]),
        }));
        Ok(changes)
    }
    pub(crate) fn publish_enrollment(&self, changes: Vec<Change>) -> Result<()> {
        for change in changes {
            let outcome = change.outcome();
            self.install(change, &outcome)?;
        }
        Ok(())
    }
    pub(crate) fn withdraw_enrollment(&self, key: &str, credential: &str) -> Result<()> {
        let mut key = self.signing(key)?.ok_or_else(Error::storage)?;
        if !key.bindings.contains(credential) {
            return Err(Error::storage());
        }
        if key.revoked {
            return Ok(());
        }
        key.revoked = true;
        key.revision = key.revision.checked_add(1).ok_or_else(Error::storage)?;
        self.publish_enrollment(vec![Change::Key(key)])
    }
}

pub(crate) fn install_authority(c: &Connection) -> Result<()> {
    c.execute_batch(include_str!("resources/authority.sql"))
        .map_err(err)
}
impl Store {
    pub(crate) fn ensure_authority_projection(
        &self,
        c: &Connection,
        owner: &std::sync::Arc<crate::InstallationOwnership>,
    ) -> Result<()> {
        // Each Store serializes access to this handle. Joined writers can
        // predate activation and need the same projection on first use.
        if self.authority_projection.get().is_none() && owner.session_writer.get().is_some() {
            install_authority(c)?;
            crate::membership::journal::register(c, &std::sync::Arc::downgrade(owner))?;
            let _ = self.authority_projection.set(());
        }
        Ok(())
    }
}
