//! Route names and their physical parents belong to one installation. Imports
//! precede journal replay. A missing installed binding is a denial, never a
//! reason to consult an older provisioning row.
use super::*;
use crate::{
    operations::application::{self, Originals},
    ProviderMessageEndpoint, Route, VoiceRoute,
};
use connect_protocol::Availability;
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    sync::{Arc, RwLock},
};

mod journal;
mod policy;
pub(crate) use journal::{commit, stage_availability, stage_pairing, Change};
pub(crate) use policy::{Control, SmsChange};

fn err<T>(_: T) -> Error {
    Error::storage()
}
fn conflict() -> Error {
    Error::new("conflict", "Route binding is immutable")
}
pub(crate) fn installed(c: &Connection) -> Option<Arc<Originals>> {
    let original = application::installed(c)?;
    crate::authority_facts::used_process_state();
    Some(original)
}

#[derive(Default)]
pub(crate) struct Directory {
    state: RwLock<State>,
    pub(crate) physical: super::physical::Directory,
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct Binding {
    pub(crate) policy: ProviderMessageEndpoint,
    pub(crate) source: crate::provider_message_endpoints::Facts,
}

#[derive(Default)]
struct State {
    installation: String,
    cursor_key: String,
    routes: BTreeMap<String, Route>,
    route_ids: HashMap<String, BTreeSet<String>>,
    voice: BTreeMap<String, VoiceRoute>,
    voice_ids: HashMap<String, BTreeSet<String>>,
    targets: HashMap<String, BTreeSet<String>>,
    sms_ids: HashMap<(String, String), BTreeSet<String>>,
    sms_targets: HashMap<String, BTreeSet<String>>,
    bindings: HashMap<String, Binding>,
    manifests: HashMap<String, connect_connector_api::manifest::Manifest>,
    availability: HashMap<String, Availability>,
    pairings: crate::contacts::Directory,
    receipts: HashMap<(String, String), crate::operations::receipts::Saved>,
    sms: policy::Policy,
}
impl State {
    fn voice(&mut self, r: VoiceRoute) {
        self.voice_ids
            .entry(r.conversation_id.clone())
            .or_default()
            .insert(r.id.clone());
        self.voice.insert(r.id.clone(), r);
    }
    fn message(&mut self, r: Route) {
        self.targets
            .entry(r.target.clone())
            .or_default()
            .insert(r.conversation_id.clone());
        self.route_ids
            .entry(r.conversation_id.clone())
            .or_default()
            .insert(r.id.clone());
        if r.connector == "telnyx" {
            self.sms_targets
                .entry(r.target.clone())
                .or_default()
                .insert(r.id.clone());
            if let Some(source) = &r.source {
                self.sms_ids
                    .entry((r.target.clone(), source.clone()))
                    .or_default()
                    .insert(r.id.clone());
            }
        }
        self.routes.insert(r.id.clone(), r);
    }
}

impl Directory {
    pub(crate) fn bootstrap(
        &self,
        c: &Connection,
        vault: &crate::protected_sdp::Vault,
        originals: &Originals,
    ) -> Result<()> {
        let mut state = self.state.write().map_err(err)?;
        let (installation, key) = c
            .query_row(
                "SELECT id,cursor_key FROM main.installation WHERE singleton=1",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .map_err(err)?;
        state.installation = installation;
        state.cursor_key = key;
        let mut routes=c.prepare("SELECT id,identity_id,credential_id,conversation_id,connector,target,source,enabled,incoming_to_json FROM main.connector_routes").map_err(err)?;
        let mut rows = routes.query([]).map_err(err)?;
        while let Some(r) = rows.next().map_err(err)? {
            state.message(Route {
                id: r.get(0).map_err(err)?,
                identity_id: r.get(1).map_err(err)?,
                credential_id: r.get(2).map_err(err)?,
                conversation_id: r.get(3).map_err(err)?,
                connector: r.get(4).map_err(err)?,
                target: r.get(5).map_err(err)?,
                source: r.get(6).map_err(err)?,
                enabled: r.get(7).map_err(err)?,
                incoming_to: serde_json::from_str(&r.get::<_, String>(8).map_err(err)?)
                    .map_err(err)?,
            });
        }
        let mut voices=c.prepare("SELECT id,conversation_id,identity_id,assistant_id,phone_number_id,destinations,enabled FROM main.voice_routes").map_err(err)?;
        let mut rows = voices.query([]).map_err(err)?;
        while let Some(r) = rows.next().map_err(err)? {
            state.voice(VoiceRoute {
                id: r.get(0).map_err(err)?,
                conversation_id: r.get(1).map_err(err)?,
                identity_id: r.get(2).map_err(err)?,
                assistant_id: r.get(3).map_err(err)?,
                phone_number_id: r.get(4).map_err(err)?,
                destinations: serde_json::from_str(&r.get::<_, String>(5).map_err(err)?)
                    .map_err(err)?,
                enabled: r.get(6).map_err(err)?,
            });
        }
        for (id, policy, source) in crate::authority_facts::all(
            c,
            "SELECT route_id,policy_json,source_json FROM main.provider_message_endpoints",
            params![],
            |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                ))
            },
        )? {
            let binding = Binding {
                policy: serde_json::from_str(&policy).map_err(err)?,
                source: serde_json::from_str(&source).map_err(err)?,
            };
            if id != binding.policy.route_id || !state.routes.contains_key(&id) {
                return Err(Error::storage());
            }
            state.bindings.insert(id, binding);
        }
        for (name, raw) in crate::authority_facts::all(
            c,
            "SELECT name,manifest FROM main.connector_manifests",
            params![],
            |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
        )? {
            let manifest: connect_connector_api::manifest::Manifest =
                serde_json::from_str(&raw).map_err(err)?;
            manifest.validate().map_err(err)?;
            if manifest.name != name {
                return Err(Error::storage());
            }
            state.manifests.insert(name, manifest);
        }
        for v in crate::authority_facts::all(c,"SELECT identity_id,state,preferred_route,expires_at,observed_at FROM main.availability",params![],|r|Ok(Availability{identity_id:r.get(0)?,state:r.get(1)?,preferred_route:r.get(2)?,expires_at:r.get(3)?,observed_at:r.get(4)?}))? {
            state.availability.insert(v.identity_id.clone(),v);
        }
        state.sms.bootstrap(c)?;
        journal::restore(c, vault, originals, &mut state)?;
        // A prior process can prove a STOP but can never lend an authority
        // lease to a new process. An authenticated refresh is required.
        state.sms.expire();
        Ok(())
    }
    pub(crate) fn cursor(&self) -> Result<(String, String)> {
        let s = self.state.read().map_err(err)?;
        Ok((s.installation.clone(), s.cursor_key.clone()))
    }
    pub(crate) fn installation(&self) -> Result<String> {
        Ok(self.state.read().map_err(err)?.installation.clone())
    }
    pub(crate) fn registered(
        &self,
        id: &str,
    ) -> Result<Option<connect_connector_api::manifest::Manifest>> {
        Ok(self.state.read().map_err(err)?.manifests.get(id).cloned())
    }
    pub(crate) fn manifest(&self, id: &str) -> Result<connect_connector_api::manifest::Manifest> {
        self.registered(id)?.ok_or_else(Error::forbidden)
    }
    pub(crate) fn binding(&self, id: &str) -> Result<Option<Binding>> {
        Ok(self.state.read().map_err(err)?.bindings.get(id).cloned())
    }
    pub(crate) fn availability(&self, id: &str) -> Result<Option<Availability>> {
        Ok(self
            .state
            .read()
            .map_err(err)?
            .availability
            .get(id)
            .cloned())
    }
    pub(crate) fn pairing(&self, id: &str) -> Result<crate::contacts::Record> {
        self.state.read().map_err(err)?.pairings.record(id)
    }
    pub(crate) fn latest_pairing(
        &self,
        owner: &str,
        peer: &str,
    ) -> Result<Option<crate::contacts::Record>> {
        self.state.read().map_err(err)?.pairings.latest(owner, peer)
    }
    pub(crate) fn receipt(
        &self,
        identity: &str,
        id: &str,
    ) -> Result<Option<crate::operations::receipts::Saved>> {
        Ok(self
            .state
            .read()
            .map_err(err)?
            .receipts
            .get(&(identity.into(), id.into()))
            .cloned())
    }
    pub(crate) fn route(&self, id: &str) -> Result<Option<Route>> {
        Ok(self.state.read().map_err(err)?.routes.get(id).cloned())
    }
    pub(crate) fn voice(&self, id: &str) -> Result<Option<VoiceRoute>> {
        Ok(self.state.read().map_err(err)?.voice.get(id).cloned())
    }
    pub(crate) fn messages(&self, cid: &str) -> Result<Vec<Route>> {
        let s = self.state.read().map_err(err)?;
        s.route_ids
            .get(cid)
            .into_iter()
            .flatten()
            .map(|id| s.routes.get(id).cloned().ok_or_else(Error::storage))
            .collect()
    }
    pub(crate) fn voices(&self, cid: Option<&str>) -> Result<Vec<VoiceRoute>> {
        let s = self.state.read().map_err(err)?;
        let Some(cid) = cid else {
            return Ok(s.voice.values().cloned().collect());
        };
        s.voice_ids
            .get(cid)
            .into_iter()
            .flatten()
            .map(|id| s.voice.get(id).cloned().ok_or_else(Error::storage))
            .collect()
    }
}

pub(crate) fn voices(c: &Connection, cid: Option<&str>) -> Result<Vec<VoiceRoute>> {
    if let Some(index) = installed(c) {
        return index.routing.voices(cid);
    }
    let ids = crate::authority_facts::all(
        c,
        "SELECT id FROM voice_routes WHERE ?1 IS NULL OR conversation_id=?1 ORDER BY id",
        params![cid],
        |row| row.get::<_, String>(0),
    )?;
    ids.into_iter()
        .map(|id| crate::voice::route(c, &id))
        .collect()
}
pub(crate) fn outgoing(
    c: &Connection,
    cid: &str,
    sender: &str,
) -> Result<Vec<(String, String, String)>> {
    if let Some(index) = installed(c) {
        return Ok(index
            .routing
            .messages(cid)?
            .into_iter()
            .filter(|r| r.enabled && r.identity_id != sender)
            .map(|r| (r.id, r.identity_id, r.connector))
            .collect());
    }
    crate::authority_facts::all(c,"SELECT id,identity_id,connector FROM connector_routes WHERE conversation_id=?1 AND enabled=1 AND identity_id!=?2 ORDER BY id",params![cid,sender],|row|Ok((row.get(0)?,row.get(1)?,row.get(2)?)))
}
pub(crate) fn sms_ids(
    c: &Connection,
    from: &str,
    to: &str,
    scope: &Option<String>,
) -> Result<Vec<String>> {
    if let Some(index) = installed(c) {
        let allowed = scope
            .as_ref()
            .map(|raw| serde_json::from_str::<BTreeSet<String>>(raw))
            .transpose()
            .map_err(err)?;
        let s = index.routing.state.read().map_err(err)?;
        return Ok(s
            .sms_ids
            .get(&(from.into(), to.into()))
            .into_iter()
            .flatten()
            .filter(|id| allowed.as_ref().is_none_or(|a| a.contains(*id)))
            .take(65)
            .cloned()
            .collect());
    }
    crate::authority_facts::all(c,"SELECT id FROM connector_routes WHERE connector='telnyx' AND target=?1 AND source=?2 AND (?3 IS NULL OR id IN (SELECT value FROM json_each(?3))) ORDER BY id LIMIT 65",params![from,to,scope],|r|r.get(0))
}
pub(crate) fn historical(
    c: &Connection,
    from: &str,
    to: &str,
    secret: &str,
    owner: &str,
) -> Result<u64> {
    if let Some(index) = installed(c) {
        let s = index.routing.state.read().map_err(err)?;
        return Ok(s
            .sms_ids
            .get(&(from.into(), to.into()))
            .into_iter()
            .flatten()
            .filter_map(|id| s.bindings.get(id))
            .filter(|v| v.policy.secret_reference == secret && v.source.account_owner == owner)
            .count() as u64);
    }
    c.query_row("SELECT count(*) FROM connector_routes r JOIN provider_message_endpoints p ON p.route_id=r.id WHERE r.connector='telnyx' AND r.target=?1 AND r.source=?2 AND json_extract(p.policy_json,'$.secret_reference')=?3 AND json_extract(p.source_json,'$.account_owner')=?4",params![from,to,secret,owner],|r|r.get(0)).map_err(err)
}
pub(crate) fn source(c: &Connection, id: &str) -> Result<String> {
    if let Some(index) = installed(c) {
        let binding = index.routing.binding(id)?.ok_or_else(Error::forbidden)?;
        return serde_json::to_string(&binding.source).map_err(err);
    }
    c.query_row(
        "SELECT source_json FROM provider_message_endpoints WHERE route_id=?1",
        [id],
        |r| r.get(0),
    )
    .map_err(err)
}
pub(crate) fn created(c: &Connection, cid: &str) -> Result<i64> {
    Ok(crate::membership::journal::room(c, cid)?.created)
}

/// Reconstruct the offline evidence without publishing it into a live owner.
/// The journal fold checks installation, body authentication and valid order.
pub(crate) fn verify_backup(c: &Connection, vault: &crate::protected_sdp::Vault) -> Result<()> {
    let originals = Originals::default();
    originals.routing.physical.bootstrap(c)?;
    originals.routing.bootstrap(c, vault, &originals)
}
