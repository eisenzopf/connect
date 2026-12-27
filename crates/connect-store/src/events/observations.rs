//! Ephemeral route observations. Only a trusted adapter can obtain a source
//! handle; neither request bodies nor provider/model payloads choose its scope.
use super::*;
use std::collections::VecDeque;
pub(crate) mod memory;
mod work;
use crate::AuthorityGuardSet;
use std::sync::Arc;
pub(crate) use work::Contracts;
const MAX_BYTES: usize = 2 * 1024 * 1024;
const MAX_ROUTES: usize = 128;
const TTL: i64 = 30;
/// Protected host restriction checked on publication and buffered reads. It
/// must not access Store/SQLite, wait for authority or perform IO: checks run
/// inside the current snapshot. Busy checks return authority-busy without
/// advancing a cursor; permanent closure returns forbidden. Never a grant.
pub trait SessionObservationActivity: Send + Sync {
    fn check(&self) -> Result<()>;
}
#[derive(Clone)]
pub struct SessionObservationSource {
    key: String,
    runtime: String,
}
impl std::fmt::Debug for SessionObservationSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SessionObservationSource(redacted)")
    }
}
#[derive(Clone)]
struct Route {
    credential: String,
    actor: String,
    cid: String,
    sid: String,
    pid: String,
    epoch: u64,
    connection: String,
    source: Option<std::sync::Weak<crate::NativeMediaOrigin>>,
    generation: u64,
    provider: String,
    correlation: String,
    audience: Vec<(String, u64)>,
    capabilities: ObservationCapabilities,
    memory: Option<memory::Memory>,
    activity: Option<Arc<dyn SessionObservationActivity>>,
    work: Option<crate::TaskObservationBinding>,
    requires_activity: Option<Arc<std::sync::atomic::AtomicBool>>,
}
/// A registered live source has no SQLite rows. The connection supplies the
/// installation binding used by the Rust directories. An imported private
/// floor, a standalone adapter or captured provider memory can still require
/// row-backed custody, so preserve its original snapshot across validation.
enum ObservationRead<'a> {
    Resident(&'a Connection),
    Historical(rusqlite::Transaction<'a>),
}
impl<'a> ObservationRead<'a> {
    fn begin<'r>(
        c: &'a mut Connection,
        routes: impl IntoIterator<Item = &'r Route>,
    ) -> Result<Self> {
        if crate::operations::application::installed(c).is_some() {
            let mut resident = true;
            for route in routes {
                if route.memory.is_some()
                    || route.work.is_some()
                    || !crate::transitions::private_execution::floor::mounted(c, &route.connection)?
                    || (route.source.is_none()
                        && crate::connection_control::preparation::get(c, &route.connection)?
                            .is_none())
                {
                    resident = false;
                    break;
                }
            }
            if resident {
                return Ok(Self::Resident(c));
            }
        }
        c.transaction_with_behavior(TransactionBehavior::Immediate)
            .map(Self::Historical)
            .map_err(|_| Error::storage())
    }

    fn finish(self) -> Result<()> {
        match self {
            Self::Resident(_) => Ok(()),
            Self::Historical(tx) => tx.commit().map_err(|_| Error::storage()),
        }
    }
}
impl std::ops::Deref for ObservationRead<'_> {
    type Target = Connection;
    fn deref(&self) -> &Connection {
        match self {
            Self::Resident(c) => c,
            Self::Historical(tx) => tx,
        }
    }
}

struct Stored {
    sequence: i64,
    source: String,
    event: String,
    digest: String,
    value: SessionObservation,
    bytes: usize,
}
#[derive(Default)]
pub(super) struct Buffer {
    routes: BTreeMap<String, Route>,
    entries: VecDeque<Stored>,
    sequence: i64,
    floor: i64,
    source_floors: BTreeMap<String, i64>,
    bytes: usize,
}
impl Buffer {
    #[cfg(test)]
    pub(super) fn occupancy(&self) -> (usize, usize) {
        (self.entries.len(), self.bytes)
    }
    fn expire(&mut self) {
        while self
            .entries
            .front()
            .is_some_and(|entry| entry.value.observed_at + TTL <= crate::now())
        {
            if let Some(entry) = self.entries.pop_front() {
                self.bytes -= entry.bytes;
                self.floor = self.floor.max(entry.sequence);
                if self.routes.contains_key(&entry.source) {
                    self.source_floors
                        .entry(entry.source.clone())
                        .and_modify(|floor| *floor = (*floor).max(entry.sequence))
                        .or_insert(entry.sequence);
                }
            }
        }
    }
    fn bound(&mut self) {
        while self.entries.len() > EVENT_QUEUE_LIMIT || self.bytes > MAX_BYTES {
            if let Some(entry) = self.entries.pop_front() {
                self.bytes -= entry.bytes;
                self.floor = self.floor.max(entry.sequence);
                if self.routes.contains_key(&entry.source) {
                    self.source_floors
                        .entry(entry.source.clone())
                        .and_modify(|floor| *floor = (*floor).max(entry.sequence))
                        .or_insert(entry.sequence);
                }
            }
        }
    }
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Token {
    purpose: String,
    identity: String,
    cid: String,
    sid: String,
    epoch: u64,
    runtime: String,
    sequence: i64,
    expires_at: i64,
}
/// An endpoint enrolled by the installed owner has no row in main: its
/// directory answers. Without an owner the row and its device still do.
fn endpoint_current(c: &Connection, endpoint: &str, identity: &str) -> Result<bool> {
    if let Some(owner) = crate::operations::application::installed(c) {
        let endpoint = owner.resources.endpoint(endpoint)?;
        return Ok(endpoint.is_some_and(|e| e.verified() && e.device.identity == identity));
    }
    c.query_row("SELECT EXISTS(SELECT 1 FROM endpoints e JOIN devices d ON d.id=e.device_id AND d.revoked=0 WHERE e.id=?1 AND e.verification_state='verified')",[endpoint],|r|r.get(0)).map_err(|_|Error::storage())
}
fn audience_identity(c: &Connection, cid: &str, pid: &str, epoch: u64) -> Result<Option<String>> {
    match crate::membership::journal::participant(c, cid, pid) {
        Ok(m) if m.membership_epoch == epoch => Ok(Some(m.identity_id)),
        Ok(_) => Ok(None),
        Err(error) if error.code == "forbidden" => Ok(None),
        Err(error) => Err(error),
    }
}
fn route_current(c: &Connection, route: &Route, store: &Store) -> Result<bool> {
    if !memory::current(store, c, route)? || !work::current(store, c, route)? {
        return Ok(false);
    }
    if let Some(activity) = &route.activity {
        match activity.check() {
            Ok(()) => (),
            Err(error) if error.code == "forbidden" => return Ok(false),
            Err(error) => return Err(error),
        }
    }
    if !crate::connection_control::private_consultation::observation_source_current(
        store,
        c,
        &route.connection,
    )? {
        return Ok(false);
    }
    if !crate::connection_control::private_consultation::observation_allowed(
        c,
        &route.connection,
        &route.audience,
    )? {
        return Ok(false);
    }
    // Refuses a missing, revoked or expired grant wherever it was issued.
    let actor = match actor_from_connection(c, &route.credential) {
        Ok(a) => a,
        Err(e) if matches!(e.code.as_str(), "unauthorized" | "forbidden") => return Ok(false),
        Err(e) => return Err(e),
    };
    if actor.identity_id != route.actor || !actor.permits("session.observation.publish") {
        return Ok(false);
    }
    match audience::require_original(
        c,
        &actor,
        &route.cid,
        connect_protocol::membership::ContentKind::Session,
        &route.sid,
    ) {
        Ok(()) => (),
        Err(e) if matches!(e.code.as_str(), "forbidden" | "unauthorized") => return Ok(false),
        Err(e) => return Err(e),
    }
    let session = crate::runtime_membership::adapters::live(c, &route.sid)?;
    if !matches!(
        session.session.state.as_str(),
        "accepted" | "ready" | "active"
    ) || crate::runtime_membership::adapters::present(c, &route.sid, &route.pid, route.epoch)?
        .is_none()
    {
        return Err(Error::forbidden());
    }
    let endpoint = if let Some(original) = &route.source {
        let Some(origin) = original.upgrade() else {
            return Ok(false);
        };
        let held = match crate::peer_authority::held_connection(c, &route.sid, &route.connection) {
            Ok(Some(held)) => held,
            Ok(None) => return Ok(false),
            Err(error) if error.code == "forbidden" => return Ok(false),
            Err(error) => return Err(error),
        };
        if !std::ptr::eq(held.origin(), origin.as_ref())
            || origin.generation() != route.generation
            || origin.participant_id() != route.pid
            || origin.membership_epoch() != route.epoch
            || origin.conversation_id() != route.cid
            || audience_identity(c, &route.cid, &route.pid, route.epoch)?.as_deref()
                != Some(held.identity()?)
        {
            return Ok(false);
        }
        Some((held.endpoint().to_owned(), held.identity()?.to_owned()))
    } else if let Some(prepared) =
        crate::connection_control::preparation::get(c, &route.connection)?
    {
        let p = &prepared.value;
        if p.conversation_id != route.cid
            || p.session_id != route.sid
            || p.participant_id != route.pid
            || p.membership_epoch != route.epoch
            || crate::transitions::native_command::observation_generation(
                c,
                &route.connection,
                store.runtime_epoch(),
            )? != Some(route.generation)
            || audience_identity(c, &route.cid, &route.pid, route.epoch)?.as_deref()
                != Some(prepared.owner.as_str())
        {
            return Ok(false);
        }
        Some((prepared.endpoint.clone(), prepared.owner.clone()))
    } else {
        // The separate Store issuer can still own a non-Session adapter.
        // It never supplies a fallback for a withdrawn resident origin.
        crate::authority_facts::row(c,"SELECT v.endpoint_id,p.identity_id FROM current_native_connections v JOIN participants p ON p.participant_id=v.participant_id AND p.membership_epoch=v.membership_epoch AND p.active=1 JOIN identities i ON i.id=p.identity_id AND i.revoked=0 JOIN conversations room ON room.id=p.conversation_id AND room.closed=0 WHERE v.id=?1 AND v.session_id=?2 AND v.participant_id=?3 AND v.membership_epoch=?4 AND v.generation=?5 AND v.observed_runtime_id=?6 AND v.state IN ('ready','active','held')",params![route.connection,route.sid,route.pid,route.epoch,route.generation,store.runtime_epoch()],|r|Ok((r.get(0)?,r.get(1)?)))?
    };
    let valid = match endpoint {
        Some((endpoint, identity)) => endpoint_current(c, &endpoint, &identity)?,
        None => false,
    };
    if !valid || crate::session_media::fenced(c, &route.cid)? {
        return Ok(false);
    }
    for (pid, epoch) in &route.audience {
        let identity = audience_identity(c, &route.cid, pid, *epoch)?;
        // Removed recipients stop receiving; they do not prevent safe delivery to
        // remaining originals. A narrowed publisher ceiling does stop publishing.
        if let Some(identity) = identity {
            if !actor.permits_recipient(&identity) {
                return Ok(false);
            }
        }
    }
    Ok(true)
}
fn reader(
    c: &Connection,
    actor: &Actor,
    route: &Route,
    cid: &str,
    sid: &str,
    epoch: u64,
) -> Result<bool> {
    if route.cid != cid || route.sid != sid {
        return Ok(false);
    }
    let own = audience::member(c, &actor.identity_id, cid, true)?;
    if !route
        .audience
        .iter()
        .any(|(pid, e)| pid == &own.participant_id && *e == epoch)
    {
        return Ok(false);
    }
    let identity = audience_identity(c, cid, &route.pid, route.epoch)?;
    Ok(identity.is_some_and(|identity| actor.permits_recipient(&identity)))
}
fn validate(cap: &ObservationCapabilities, data: &ObservationDraft) -> Result<()> {
    let ids: Vec<&str> = match data {
        ObservationDraft::Agent { observation } => {
            observation.validate()?;
            if !observation.content.supported_by(cap) {
                return Err(Error::new(
                    "unsupported-capability",
                    "Agent observation is not declared by this provider source",
                ));
            }
            vec![]
        }
        ObservationDraft::Transcript {
            text,
            turn_id,
            fragment_id,
            ..
        } => {
            if !cap.transcript {
                return Err(Error::new(
                    "unsupported-capability",
                    "Provider source does not report transcripts",
                ));
            }
            if text.is_empty() {
                return Err(invalid());
            }
            turn_id
                .iter()
                .chain(fragment_id)
                .map(String::as_str)
                .collect()
        }
        ObservationDraft::Speech { turn_id, .. } => {
            if !cap.speech {
                return Err(Error::new(
                    "unsupported-capability",
                    "Provider source does not report speech activity",
                ));
            }
            turn_id.iter().map(String::as_str).collect()
        }
        ObservationDraft::ActionRequest {
            action,
            provider_tool_call_id,
            arguments,
            turn_id,
        } => {
            if !cap.actions.contains(action) || !arguments.is_object() {
                return Err(Error::new(
                    "unsupported-capability",
                    "Action is not declared by this provider source",
                ));
            }
            let mut ids = vec![action.as_str(), provider_tool_call_id.as_str()];
            ids.extend(turn_id.iter().map(String::as_str));
            ids
        }
    };
    for id in ids {
        connect_protocol::transitions::id(id)?;
    }
    if serde_json::to_vec(data)
        .map_err(|_| Error::storage())?
        .len()
        > if matches!(data, ObservationDraft::Agent { .. }) {
            MAX_AGENT_DRAFT_BYTES
        } else {
            16 * 1024
        }
    {
        return Err(Error::new(
            "capacity-exceeded",
            "Observation exceeds encoded byte budget",
        ));
    }
    Ok(())
}
impl Store {
    /// Backend-only registration after an adapter has verified its actual media
    /// route. Audience comes from the admitted route policy, never provider text.
    pub fn bind_session_observation_source(
        &self,
        credential: &str,
        connection: &str,
        provider: &str,
        correlation: &str,
        participants: &[String],
        capabilities: ObservationCapabilities,
    ) -> Result<SessionObservationSource> {
        self.bind_observation_source_inner(
            credential,
            connection,
            provider,
            correlation,
            participants,
            capabilities,
            None,
            None,
            None,
        )
    }
    fn bind_observation_source_inner(
        &self,
        credential: &str,
        connection: &str,
        provider: &str,
        correlation: &str,
        participants: &[String],
        capabilities: ObservationCapabilities,
        memory: Option<memory::Memory>,
        activity: Option<Arc<dyn SessionObservationActivity>>,
        work: Option<crate::TaskObservationBinding>,
    ) -> Result<SessionObservationSource> {
        for id in [connection, provider, correlation] {
            connect_protocol::transitions::id(id)?;
        }
        if participants.is_empty()
            || participants.len() > 100
            || capabilities.actions.len() > 16
            || serde_json::to_vec(&capabilities)
                .map_err(|_| Error::storage())?
                .len()
                > 2048
        {
            return Err(invalid());
        }
        for action in &capabilities.actions {
            connect_protocol::transitions::id(action)?;
        }
        let mut actions = capabilities.actions.clone();
        actions.sort();
        actions.dedup();
        if actions.len() != capabilities.actions.len() {
            return Err(invalid());
        }
        let mut c = self.connection()?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        let actor = actor_from_connection(&tx, credential)?;
        actor.require("session.observation.publish")?;
        actor.require("session_get")?;
        let origin = match crate::authority_facts::active_owner(&tx) {
            Some(owner) => {
                crate::authority_facts::used_process_state();
                owner.session_offers.observation_origin(connection)?
            }
            None => None,
        };
        let (cid, sid, pid, epoch, generation, owner): (String, String, String, u64, u64, String) =
            if let Some(source) = &origin {
                let held =
                    crate::peer_authority::held_connection(&tx, source.session_id(), connection)?
                        .ok_or_else(Error::forbidden)?;
                if !std::ptr::eq(source.as_ref(), held.origin()) {
                    return Err(Error::forbidden());
                }
                (
                    source.conversation_id().into(),
                    source.session_id().into(),
                    source.participant_id().into(),
                    source.membership_epoch(),
                    source.generation(),
                    held.identity()?.into(),
                )
            } else if let Some(prepared) =
                crate::connection_control::preparation::get(&tx, connection)?
            {
                let p = &prepared.value;
                let generation = crate::transitions::native_command::observation_generation(
                    &tx,
                    connection,
                    self.runtime_epoch(),
                )?
                .ok_or_else(Error::forbidden)?;
                (
                    p.conversation_id.clone(),
                    p.session_id.clone(),
                    p.participant_id.clone(),
                    p.membership_epoch,
                    generation,
                    prepared.owner.clone(),
                )
            } else {
                tx.query_row("SELECT s.conversation_id,v.session_id,v.participant_id,v.membership_epoch,v.generation,v.identity_id FROM current_native_connections v JOIN participants s ON s.participant_id=v.participant_id WHERE v.id=?1",[connection],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?))).optional().map_err(|_|Error::storage())?.ok_or_else(Error::forbidden)?
            };
        if owner != actor.identity_id {
            actor.require("session.observation.publish.any")?;
        }
        if !actor.permits_recipient(&owner) {
            return Err(Error::forbidden());
        }
        let mut selected = vec![];
        for participant in participants {
            connect_protocol::transitions::id(participant)?;
            let member = crate::membership::journal::participant(&tx, &cid, participant)?;
            let identity = member.identity_id;
            if !actor.permits_recipient(&identity)
                || !audience::original_to_identity(
                    &tx,
                    &identity,
                    &cid,
                    connect_protocol::membership::ContentKind::Session,
                    &sid,
                )?
            {
                return Err(Error::forbidden());
            }
            selected.push((participant.clone(), member.membership_epoch));
        }
        selected.sort();
        if !crate::connection_control::private_consultation::observation_allowed(
            &tx, connection, &selected,
        )? {
            return Err(Error::forbidden());
        }
        if selected.windows(2).any(|v| v[0] == v[1]) || !selected.contains(&(pid.clone(), epoch)) {
            return Err(invalid());
        }
        let mut route = Route {
            credential: credential.into(),
            actor: actor.identity_id.clone(),
            cid,
            sid,
            pid,
            epoch,
            connection: connection.into(),
            source: origin.as_ref().map(Arc::downgrade),
            generation,
            provider: provider.into(),
            correlation: correlation.into(),
            audience: selected,
            capabilities,
            memory,
            activity,
            work,
            requires_activity: None,
        };
        if !route_current(&tx, &route, self)? {
            return Err(Error::forbidden());
        }
        work::check_correlation(&tx, &route)?;
        let mut buffer = self
            .events
            .observations
            .lock()
            .map_err(|_| Error::storage())?;
        buffer.expire();
        let mut stale = vec![];
        for (id, old) in &buffer.routes {
            if !route_current(&tx, old, self)? {
                stale.push(id.clone());
            }
        }
        for id in stale {
            buffer.routes.remove(&id);
            buffer.source_floors.remove(&id);
        }
        for (key, old) in &buffer.routes {
            if old.connection == route.connection
                && old.generation == route.generation
                && old.provider == route.provider
                && old.correlation == route.correlation
            {
                if old.work.as_ref().map(|w| w.descriptor())
                    != route.work.as_ref().map(|w| w.descriptor())
                    || old.audience != route.audience
                    || old.capabilities != route.capabilities
                    || old.credential != route.credential
                    || old.memory.as_ref().map(|m| m.identity())
                        != route.memory.as_ref().map(|m| m.identity())
                    || !match (&old.activity, &route.activity) {
                        (None, None) => true,
                        (Some(old), Some(new)) => Arc::ptr_eq(old, new),
                        _ => false,
                    }
                {
                    return Err(Error::new(
                        "conflict",
                        "Observation route policy changed under its source correlation",
                    ));
                }
                return Ok(SessionObservationSource {
                    key: key.clone(),
                    runtime: self.link_epoch.clone(),
                });
            }
        }
        if buffer.routes.len() >= MAX_ROUTES {
            return Err(Error::new(
                "capacity-exceeded",
                "Observation source capacity exceeded",
            ));
        }
        let key = uuid::Uuid::new_v4().to_string();
        current(&tx, &actor)?;
        // Publish restrictions only after the authority snapshot commits,
        // under the same route lock. A refused registration leaves no pin.
        tx.commit().map_err(|_| Error::storage())?;
        route.requires_activity = work::contract(self, &route)?;
        buffer.routes.insert(key.clone(), route);
        Ok(SessionObservationSource {
            key,
            runtime: self.link_epoch.clone(),
        })
    }
    /// No scheduling, authorization grant or action execution occurs here.
    pub fn publish_session_observation(
        &self,
        source: &SessionObservationSource,
        event: &str,
        data: ObservationDraft,
    ) -> Result<String> {
        self.publish_observation_inner(source, event, data, None)
    }
    fn publish_observation_inner(
        &self,
        source: &SessionObservationSource,
        event: &str,
        data: ObservationDraft,
        interval: Option<&Arc<AuthorityGuardSet>>,
    ) -> Result<String> {
        connect_protocol::transitions::id(event)?;
        let held = self.observation_publication_authority(source, interval)?;
        if source.runtime != self.link_epoch {
            return Err(Error::forbidden());
        }
        let mut c = self.connection()?;
        let mut buffer = self
            .events
            .observations
            .lock()
            .map_err(|_| Error::storage())?;
        let route = buffer
            .routes
            .get(&source.key)
            .cloned()
            .ok_or_else(Error::forbidden)?;
        let tx = ObservationRead::begin(&mut c, [&route])?;
        let owner = crate::authority_facts::active_owner(&tx);
        let sources = owner
            .as_ref()
            .map(|o| o.memberships.event_read())
            .transpose()?;
        buffer.expire();
        if !self.authority_covers(&held, &memory::scopes(self, &tx, &route)?)
            || !route_current(&tx, &route, self)?
        {
            return Err(Error::forbidden());
        }
        validate(&route.capabilities, &data)?;
        let digest = hex::encode(Sha256::digest(
            serde_json::to_vec(&data).map_err(|_| Error::storage())?,
        ));
        if let Some(old) = buffer
            .entries
            .iter()
            .find(|entry| entry.source == source.key && entry.event == event)
        {
            if old.digest != digest {
                return Err(Error::new(
                    "conflict",
                    "Provider event ID was reused with changed observation",
                ));
            }
            if let Some(sources) = sources {
                sources.verify()?;
            }
            tx.finish()?;
            return Ok(old.value.observation_id.clone());
        }
        if buffer.sequence == i64::MAX {
            return Err(Error::new(
                "capacity-exceeded",
                "Observation cursor exhausted",
            ));
        }
        if !route_current(&tx, &route, self)? {
            return Err(Error::forbidden());
        }
        let sequence = buffer.sequence + 1;
        let id = format!("obs_{}", uuid::Uuid::new_v4());
        let value = SessionObservation {
            work: route.work.as_ref().map(|w| w.descriptor().clone()),
            observation_id: id.clone(),
            conversation_id: route.cid,
            session_id: route.sid,
            participant_id: route.pid,
            membership_epoch: route.epoch,
            connection_id: route.connection,
            generation: route.generation,
            source: EventSource {
                kind: route.provider,
                correlation_id: route.correlation,
            },
            observed_at: crate::now(),
            data,
        };
        let bytes = serde_json::to_vec(&value)
            .map_err(|_| Error::storage())?
            .len();
        // Publish no buffer/cursor mutation if the validating snapshot fails.
        if let Some(sources) = sources {
            sources.verify()?;
        }
        tx.finish()?;
        buffer.sequence = sequence;
        buffer.bytes += bytes;
        buffer.entries.push_back(Stored {
            sequence,
            source: source.key.clone(),
            event: event.into(),
            digest,
            value,
            bytes,
        });
        buffer.bound();
        Ok(id)
    }
    pub fn session_observations(
        &self,
        credential: &str,
        cid: &str,
        sid: &str,
        query: ObservationQuery,
    ) -> Result<ObservationPage> {
        self.session_observations_held(credential, cid, sid, query, None)
    }
    pub(crate) fn session_observations_held(
        &self,
        credential: &str,
        cid: &str,
        sid: &str,
        query: ObservationQuery,
        interval: Option<&Arc<AuthorityGuardSet>>,
    ) -> Result<ObservationPage> {
        connect_protocol::transitions::id(sid)?;
        if query.wait_ms > 30_000 {
            return Err(invalid());
        }
        // Discover once, releasing the connection and buffer before any
        // wait. A caller's existing interval must never reenter admission.
        let held = if let Some(held) = interval {
            held.clone()
        } else {
            let wait = crate::AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT);
            let scopes = {
                let c = self.connection()?;
                self.observation_page_scopes(&c, credential, cid, sid)?
            };
            self.acquire_authority(&scopes, &wait)?
        };
        let mut c = self.connection()?;
        let mut buffer = self
            .events
            .observations
            .lock()
            .map_err(|_| Error::storage())?;
        let tx = ObservationRead::begin(
            &mut c,
            buffer
                .routes
                .values()
                .filter(|r| r.cid == cid && r.sid == sid),
        )?;
        let owner = crate::authority_facts::active_owner(&tx);
        let sources = owner
            .as_ref()
            .map(|o| o.memberships.event_read())
            .transpose()?;
        let actor = actor_from_connection(&tx, credential)?;
        let epoch = authorize(&tx, &actor, cid, "session.observation")?;
        actor.require("session_get")?;
        audience::require_original(
            &tx,
            &actor,
            cid,
            connect_protocol::membership::ContentKind::Session,
            sid,
        )?;
        // Check the exact sources about to be returned, under the same
        // buffer lock. A route installed since discovery cannot extend the
        // reader's original grant, even if that route is now visible.
        let mut selected = memory::reader_scopes(&tx, &actor, cid)?;
        let mut routes = vec![];
        let mut allowed = std::collections::HashSet::new();
        for (key, route) in &buffer.routes {
            if reader(&tx, &actor, route, cid, sid, epoch)? && route_current(&tx, route, self)? {
                memory::extend_route_scopes(self, &tx, route, &mut selected)?;
                allowed.insert(key.clone());
                routes.push(ObservationRoute {
                    work: route.work.as_ref().map(|w| w.descriptor().clone()),
                    correlation_id: route.correlation.clone(),
                    participant_id: route.pid.clone(),
                    connection_id: route.connection.clone(),
                    generation: route.generation,
                    source: route.provider.clone(),
                    capabilities: route.capabilities.clone(),
                });
            }
        }
        if !self.authority_covers(&held, &crate::AuthorityScope::merged(&selected)?) {
            return Err(if interval.is_some() {
                Error::forbidden()
            } else {
                crate::events::admission::changed()
            });
        }
        let size = limit(self, query.limit)?.min(EVENT_QUEUE_LIMIT);
        buffer.expire();
        let tokens = cursor::EventKey::new(&tx);
        let mut gap = false;
        let mut after = if let Some(value) = query.after {
            let token: Token = tokens.open(&value)?;
            if token.purpose != "observations"
                || token.identity != actor.identity_id
                || token.cid != cid
                || token.sid != sid
                || token.epoch != epoch
            {
                return Err(Error::forbidden());
            }
            if token.sequence < 0 {
                return Err(invalid());
            }
            gap = token.runtime != self.link_epoch
                || token.expires_at <= crate::now()
                || token.sequence > buffer.sequence;
            if gap {
                buffer.floor
            } else {
                token.sequence
            }
        } else {
            buffer.floor
        };
        let visible_floor = allowed
            .iter()
            .filter_map(|source| buffer.source_floors.get(source))
            .copied()
            .max()
            .unwrap_or(0);
        if after < visible_floor {
            gap = true;
            after = buffer.floor;
        }
        let mut bytes = serde_json::to_vec(&routes)
            .map_err(|_| Error::storage())?
            .len();
        let mut observations = vec![];
        let mut through = after;
        let mut more = false;
        for entry in buffer.entries.iter().filter(|entry| entry.sequence > after) {
            if !allowed.contains(&entry.source) {
                through = entry.sequence;
                continue;
            }
            if observations.len() == size
                || bytes + entry.bytes > connect_protocol::MAX_PAGE_BYTES - 8192
            {
                more = true;
                break;
            }
            bytes += entry.bytes;
            through = entry.sequence;
            observations.push(entry.value.clone());
        }
        if !more {
            through = buffer.sequence;
        }
        let expires_at = actor.expires_at.min(crate::now() + TTL);
        let token = tokens.seal(&Token {
            purpose: "observations".into(),
            identity: actor.identity_id.clone(),
            cid: cid.into(),
            sid: sid.into(),
            epoch,
            runtime: self.link_epoch.clone(),
            sequence: through,
            expires_at,
        })?;
        let result = ObservationPage {
            conversation_id: cid.into(),
            session_id: sid.into(),
            observations,
            routes,
            cursor: token,
            expires_at,
            has_more: more,
            resync_required: gap,
        };
        if serde_json::to_vec(&result)
            .map_err(|_| Error::storage())?
            .len()
            > connect_protocol::MAX_PAGE_BYTES
        {
            return Err(Error::new(
                "capacity-exceeded",
                "Observation page exceeds encoded byte budget",
            ));
        }
        current(&tx, &actor)?;
        if let Some(sources) = sources {
            sources.verify()?;
        }
        tx.finish()?;
        Ok(result)
    }
}

#[cfg(feature = "memory-diagnostics")]
impl Buffer {
    pub(super) fn memory_numbers(&self) -> [usize; 5] {
        [
            self.entries.len(),
            self.entries.capacity(),
            self.routes.len(),
            self.source_floors.len(),
            self.bytes,
        ]
    }
    pub(super) fn memory_value(
        [entries, capacity, routes, floors, bytes]: [usize; 5],
    ) -> serde_json::Value {
        serde_json::json!({"entries":entries,"entry_slot_capacity":capacity,"routes":routes,
            "source_floor_entries":floors,"charged_serialized_bytes":bytes,"maximum_charged_bytes":MAX_BYTES,
            "maximum_routes":MAX_ROUTES,"heap_capacity_bytes":null,"mutates_cache":false})
    }
}
