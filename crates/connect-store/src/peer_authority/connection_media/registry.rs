//! A weak secondary index into live Session attempts. Never retains a
//! credential, physical activation, or SQL reader. Publishing the phase and
//! withdrawing the old roster stamp share one Session-local critical section.
use super::{lease_rule, *};
use crate::runtime_membership::{Generation, Withdrawals};
use std::{
    collections::HashMap,
    hash::{BuildHasher, RandomState},
    sync::Mutex,
};

mod role;
pub(super) use role::RoleRoster;
mod appearance;
use appearance::Route;

// Latest committed substitution for an open private pair. No grant, key,
// credential bytes, origin or lease survives physical retirement here.
struct PrivateMove {
    capture: Arc<serde_json::Value>,
    revision: u64,
    retired: bool,
}

pub(super) struct PrivateSlot {
    pub(super) capture: Arc<serde_json::Value>,
    pub(super) revision: u64,
    pub(super) live: Option<Arc<NativeMediaOrigin>>,
}

struct Session {
    private_moves: HashMap<String, PrivateMove>,
    vacancy: Weak<role::Vacancy>,
    conversation: String,
    members: HashMap<String, Route>,
    generation: Generation,
}
impl Session {
    fn new(conversation: &str) -> Self {
        Self {
            conversation: conversation.into(),
            members: HashMap::new(),
            private_moves: HashMap::new(),
            generation: Generation::default(),
            vacancy: Weak::new(),
        }
    }
}
type Lane = Mutex<HashMap<String, Session>>;
type Successors = Mutex<HashMap<String, Weak<NativeMediaOrigin>>>;
/// The signed facts of a connection prepared for a handoff. They hold no
/// grant, credential or lifetime; they only name who may know about it.
#[derive(Clone)]
pub(crate) struct HiddenPreparation {
    pub session: String,
    pub participant: String,
    pub epoch: u64,
    pub runtime: String,
}

mod announced;

pub(crate) struct Registry {
    hash: RandomState,
    lanes: [Lane; 64],
    // Only Session-owned routes enter these lanes. Store preparation
    // lifetimes and private telephone reservations have distinct owners.
    occupied: std::sync::atomic::AtomicUsize,
    // Unscoped private-content lookups know only the published connection.
    // Never hold one of these locks while entering a Session lane.
    successors: [Successors; 64],
    // A trusted observation adapter has only a public Connection ID.
    // Resolve it without scanning unrelated Sessions or assuming global
    // uniqueness. The scoped lookup rechecks physical custody afterwards.
    observations: [Mutex<HashMap<String, Vec<Weak<NativeMediaOrigin>>>>; 64],
    // Kept from the admitted offer until this installation closes. Neither
    // a missing readiness nor the end of a connection makes it public.
    hidden: [Mutex<HashMap<String, Vec<HiddenPreparation>>>; 64],
    announced: announced::Announcements,
}
impl Default for Registry {
    fn default() -> Self {
        Self {
            hash: RandomState::new(),
            lanes: std::array::from_fn(|_| Lane::default()),
            occupied: std::sync::atomic::AtomicUsize::new(0),
            successors: std::array::from_fn(|_| Successors::default()),
            observations: std::array::from_fn(|_| Mutex::default()),
            hidden: std::array::from_fn(|_| Mutex::default()),
            announced: Default::default(),
        }
    }
}
impl Registry {
    pub(crate) fn occupied(&self) -> usize {
        self.occupied.load(std::sync::atomic::Ordering::Acquire)
    }

    fn lane(&self, sid: &str) -> &Lane {
        &self.lanes[self.hash.hash_one(sid) as usize % self.lanes.len()]
    }

    fn successors(&self, id: &str) -> &Successors {
        &self.successors[self.hash.hash_one(id) as usize % self.successors.len()]
    }

    fn observations(&self, id: &str) -> &Mutex<HashMap<String, Vec<Weak<NativeMediaOrigin>>>> {
        &self.observations[self.hash.hash_one(id) as usize % self.observations.len()]
    }

    pub(crate) fn observation_origin(&self, id: &str) -> Result<Option<Arc<NativeMediaOrigin>>> {
        let names = self.observations(id).lock().map_err(|_| Error::storage())?;
        match names.get(id).map(Vec::as_slice) {
            None => Ok(None),
            Some([one]) => one.upgrade().map(Some).ok_or_else(Error::forbidden),
            Some(_) => Err(Error::forbidden()),
        }
    }

    fn hidden(&self, id: &str) -> &Mutex<HashMap<String, Vec<HiddenPreparation>>> {
        &self.hidden[self.hash.hash_one(id) as usize % self.hidden.len()]
    }

    /// Before the lease of an admitted offer exists. A later generation of
    /// the same name in the same Session replaces only its own mark.
    pub(super) fn hide(&self, id: &str, mark: HiddenPreparation) -> Result<()> {
        let mut names = self.hidden(id).lock().map_err(|_| Error::storage())?;
        let marks = names.entry(id.to_owned()).or_default();
        marks.retain(|old| old.session != mark.session);
        marks.push(mark);
        Ok(())
    }

    /// A name hidden in two Sessions cannot say which one was asked for.
    pub(super) fn hidden_preparation(&self, id: &str) -> Result<Option<HiddenPreparation>> {
        let names = self.hidden(id).lock().map_err(|_| Error::storage())?;
        match names.get(id).map(Vec::as_slice) {
            None => Ok(None),
            Some([one]) => Ok(Some(one.clone())),
            Some(_) => Err(Error::forbidden()),
        }
    }

    /// A published name whose owner is gone without a retirement.
    #[cfg(test)]
    pub(crate) fn orphan_for_test(&self, id: &str) {
        self.observations(id)
            .lock()
            .unwrap()
            .entry(id.to_owned())
            .or_default()
            .push(Weak::new());
    }

    pub(crate) fn successor_session(&self, id: &str) -> Result<Option<String>> {
        self.successors(id)
            .lock()
            .map_err(|_| Error::storage())?
            .get(id)
            .map(|origin| {
                origin
                    .upgrade()
                    .map(|o| o.session_id().to_owned())
                    .ok_or_else(Error::forbidden)
            })
            .transpose()
    }

    /// The published connection whose slot names `id`, as itself or as a
    /// device it replaced.
    pub(super) fn occupant(&self, session: &str, id: &str) -> Result<Option<String>> {
        let lane = self.lane(session).lock().map_err(|_| Error::storage())?;
        let mut found = lane
            .get(session)
            .into_iter()
            .flat_map(|s| s.members.iter())
            .filter(|(_, member)| {
                member.origin.upgrade().is_some_and(|origin| {
                    super::held_slot(&origin).is_some_and(|slot| slot.iter().any(|old| old == id))
                })
            })
            .map(|(now, _)| now.clone());
        let now = found.next();
        if found.next().is_some() {
            return Err(Error::forbidden());
        }
        Ok(now)
    }

    pub(super) fn installed(&self, session: &str) -> Result<Vec<String>> {
        let lane = self.lane(session).lock().map_err(|_| Error::storage())?;
        Ok(lane
            .get(session)
            .into_iter()
            .flat_map(|s| s.members.iter())
            .filter(|(_, member)| {
                member
                    .origin
                    .upgrade()
                    .is_some_and(|origin| origin.session_offer_live() == Some(true))
            })
            .map(|(id, _)| id.clone())
            .collect())
    }

    #[cfg(feature = "test-support")]
    pub(crate) fn for_video_withdrawal(
        &self,
        sid: &str,
        id: &str,
    ) -> Result<Option<Arc<NativeMediaOrigin>>> {
        self.lookup(sid, id)
    }
    /// A signed device of this Session has this name now.
    pub(crate) fn registered(&self, sid: &str, id: &str) -> Result<bool> {
        let lane = self.lane(sid).lock().map_err(|_| Error::storage())?;
        Ok(lane
            .get(sid)
            .and_then(|s| s.members.get(id))
            .is_some_and(|member| member.origin.strong_count() > 0))
    }
    pub(in crate::peer_authority) fn lookup(
        &self,
        sid: &str,
        id: &str,
    ) -> Result<Option<Arc<NativeMediaOrigin>>> {
        let lane = self.lane(sid).lock().map_err(|_| Error::storage())?;
        let Some(member) = lane.get(sid).and_then(|s| s.members.get(id)) else {
            return Ok(None);
        };
        member
            .origin
            .upgrade()
            .map(Some)
            .ok_or_else(Error::forbidden)
    }

    /// Act on the origin registered now. No renewal can replace it meanwhile.
    pub(super) fn with_current<T>(
        &self,
        sid: &str,
        id: &str,
        act: impl FnOnce(&Arc<NativeMediaOrigin>) -> Result<T>,
    ) -> Result<T> {
        let lane = self.lane(sid).lock().map_err(|_| Error::storage())?;
        let origin = lane
            .get(sid)
            .and_then(|s| s.members.get(id))
            .and_then(|member| member.origin.upgrade())
            .ok_or_else(Error::forbidden)?;
        let result = act(&origin);
        // Its last owner may retire it, which needs this lane.
        drop(lane);
        drop(origin);
        result
    }

    /// A missing weak origin is not a retirement. Only remove() of the
    /// exact published lease can release the physical part of this slot.
    pub(super) fn private_slot(&self, sid: &str, record: &str) -> Result<Option<PrivateSlot>> {
        let lane = self.lane(sid).lock().map_err(|_| Error::storage())?;
        let Some(session) = lane.get(sid) else {
            return Ok(None);
        };
        let Some(slot) = session.private_moves.get(record) else {
            return Ok(None);
        };
        let id = slot.capture["target"]["connection_id"]
            .as_str()
            .ok_or_else(Error::storage)?;
        let live = if slot.retired {
            if session.members.contains_key(id) {
                return Err(Error::forbidden());
            }
            None
        } else {
            let now = session
                .members
                .get(id)
                .and_then(|entry| entry.origin.upgrade())
                .ok_or_else(|| {
                    Error::new(
                        "not-ready",
                        "Private successor retirement has not been observed",
                    )
                })?;
            Some(now)
        };
        Ok(Some(PrivateSlot {
            capture: slot.capture.clone(),
            revision: slot.revision,
            live,
        }))
    }

    // The journal owns the return once its application commits. A terminal
    // Session or withdrawal discards all remaining private lineage at once.
    pub(crate) fn release_private_moves(&self, sid: &str, returned: Option<&str>) {
        let mut lane = self.lane(sid).lock().unwrap_or_else(|p| p.into_inner());
        let Some(session) = lane.get_mut(sid) else {
            return;
        };
        if let Some(record) = returned {
            session.private_moves.remove(record);
        } else {
            session.private_moves.clear();
        }
        if session.private_moves.is_empty()
            && session.members.is_empty()
            && session.vacancy.strong_count() == 0
        {
            lane.remove(sid);
        }
    }

    /// Close the authority of one exact private leg. It stays registered
    /// until its adapter has observed the physical end.
    pub(crate) fn withdraw_private(
        &self,
        sid: &str,
        id: &str,
        port: &str,
        parent: &str,
    ) -> Result<()> {
        let Some(origin) = self.lookup(sid, id)? else {
            return Ok(());
        };
        if origin.runtime_connection_id() != port {
            return Ok(());
        }
        origin.withdraw_private(parent)
    }

    pub(super) fn publish(
        &self,
        origin: &Arc<NativeMediaOrigin>,
        private: Option<(u64, serde_json::Value)>,
        set: impl FnOnce() -> Result<()>,
    ) -> Result<()> {
        let id = origin.connection_id();
        let sid = origin.session_id();
        let mut old = Withdrawals::default();
        let mut lane = self.lane(sid).lock().map_err(|_| Error::storage())?;
        if lane
            .get(sid)
            .is_some_and(|session| session.conversation != origin.conversation_id())
        {
            return Err(Error::new(
                "conflict",
                "Session already owns this public connection",
            ));
        }
        let held = lane.get(sid).is_some_and(|s| s.members.contains_key(id));
        let signer = origin.lease_signer().ok_or_else(Error::forbidden)?;
        lease_rule::bind(held, signer, crate::now())?;
        // The caller has consumed the signed activation receipt. Install
        // only the next generation of this exact pair, before notifying
        // anybody or allowing either lease to be removed.
        let private = if let Some((revision, capture)) = private {
            let record = capture["consultation_record_id"]
                .as_str()
                .ok_or_else(Error::forbidden)?;
            if let Some(last) = lane.get(sid).and_then(|s| s.private_moves.get(record)) {
                if revision <= last.revision
                    || capture["predecessor"] != last.capture["target"]
                    || capture["original_primary_connection_id"]
                        != last.capture["original_primary_connection_id"]
                    || capture["original_selection_sha256"]
                        != last.capture["original_selection_sha256"]
                {
                    return Err(Error::forbidden());
                }
            } else if capture["predecessor"]["connection_id"]
                != capture["original_primary_connection_id"]
            {
                return Err(Error::forbidden());
            }
            Some((
                record.to_owned(),
                PrivateMove {
                    capture: Arc::new(capture),
                    revision,
                    retired: false,
                },
            ))
        } else {
            None
        };
        if let Some(current) = lane.get_mut(sid) {
            // A failed activation also withdraws the old observation.
            // A fresh read may then establish its own vacancy interval.
            current.vacancy = Weak::new();
            old.invalidate(&std::mem::take(&mut current.generation));
        }
        let mut successors = if matches!(&origin.attempt, NativeMediaAdmission::Runtime(_)) {
            let index = self.successors(id).lock().map_err(|_| Error::storage())?;
            if index.contains_key(id) {
                return Err(Error::forbidden());
            }
            Some(index)
        } else {
            None
        };
        let mut observations = self.observations(id).lock().map_err(|_| Error::storage())?;
        set()?;
        observations
            .entry(id.to_owned())
            .or_default()
            .push(Arc::downgrade(origin));
        if let Some(index) = successors.as_mut() {
            index.insert(id.to_owned(), Arc::downgrade(origin));
        }
        let session = lane
            .entry(sid.to_owned())
            .or_insert_with(|| Session::new(origin.conversation_id()));
        if let Some((record, slot)) = private {
            session.private_moves.insert(record, slot);
        }
        let route = session.route(origin);
        session.members.insert(id.to_owned(), route);
        self.occupied
            .fetch_add(1, std::sync::atomic::Ordering::Release);
        Ok(())
    }

    pub(super) fn remove(&self, origin: &Arc<NativeMediaOrigin>, end: impl FnOnce()) {
        let sid = origin.session_id();
        let mut old = Withdrawals::default();
        let mut lane = self.lane(sid).lock().unwrap_or_else(|p| p.into_inner());
        let Some(session) = lane.get_mut(sid) else {
            end();
            return;
        };
        let name = origin.connection_id();
        let removed = session.members.get(name).is_some_and(|item| {
            let now = item.origin.upgrade();
            // A moved device is retired by the signer installed at its end,
            // an original offer by the lease that admitted it.
            let weak = Arc::downgrade(origin);
            let exact = item.lease.ptr_eq(&weak)
                || item.origin.ptr_eq(&weak)
                || now
                    .as_ref()
                    .is_some_and(|now| now.same_session_lease(origin));
            let signer = now.and_then(|now| now.lease_signer());
            lease_rule::end(true, exact, signer, crate::now())
        });
        if removed {
            old.invalidate(&std::mem::take(&mut session.generation));
            let route = session.members.remove(name);
            self.occupied
                .fetch_sub(1, std::sync::atomic::Ordering::Release);
            if let NativeMediaAdmission::Runtime(runtime) = &origin.attempt {
                if let Some(slot) = runtime
                    .private
                    .as_ref()
                    .and_then(|p| session.private_moves.get_mut(p.consultation()))
                {
                    let target = &slot.capture["target"];
                    // A late release of the predecessor must not retire
                    // the now-current device, even for the same participant.
                    if target["connection_id"] == name
                        && target["runtime_connection_id"] == origin.runtime_connection_id()
                        && target["generation"] == origin.generation()
                        && target["participant_id"] == origin.participant_id()
                        && target["membership_epoch"] == origin.membership_epoch()
                    {
                        slot.retired = true;
                    }
                }
                self.successors(name)
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .remove(name);
            }
            {
                let mut names = self
                    .observations(name)
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                if let Some(origins) = names.get_mut(name) {
                    origins.retain(|o| route.as_ref().is_none_or(|r| !o.ptr_eq(&r.origin)));
                    if origins.is_empty() {
                        names.remove(name);
                    }
                }
            }
            if session.members.is_empty() && session.private_moves.is_empty() {
                lane.remove(sid);
            }
        }
        end();
        drop(lane);
        drop(old);
        // No legacy Connection mutation will wake the lifecycle worker.
        // The Session-local withdrawal is final before any listener runs.
        if removed {
            if let Some(owner) = origin.owner.upgrade() {
                owner.store_changed(&[crate::StoreChange::SessionInput(sid.into())], false, &[]);
            }
        }
    }

    /// Include pending appearances. A missing live-flow report does not
    /// establish the absence of a physical attempt.
    pub(crate) fn vacant(&self, sid: &str) -> Result<bool> {
        let lane = self.lane(sid).lock().map_err(|_| Error::storage())?;
        Ok(lane.get(sid).is_none_or(|s| s.members.is_empty()))
    }

    pub(crate) fn attached(&self, sid: &str, member: Option<(&str, u64)>) -> Result<bool> {
        crate::authority_facts::used_process_state();
        let guard = self.lane(sid).lock().map_err(|_| Error::storage())?;
        let Some(session) = guard.get(sid) else {
            return Ok(false);
        };
        // Only a published physical lifetime counts. Dormant but connected
        // ports preserve presence without manufacturing a first-flow fact.
        for entry in session.members.values() {
            let origin = entry.origin.upgrade().ok_or_else(Error::storage)?;
            if member.is_none_or(|m| m == (origin.participant_id(), origin.membership_epoch()))
                && (member.is_none() || entry.appearance.joined())
                && origin.current_session_attachment()?
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn snapshot(
        &self,
        cid: &str,
        sid: &str,
    ) -> Result<Option<(Vec<Arc<NativeMediaOrigin>>, Generation)>> {
        let guard = self.lane(sid).lock().map_err(|_| Error::storage())?;
        let Some(session) = guard.get(sid) else {
            return Ok(None);
        };
        if session.conversation != cid {
            return Err(Error::forbidden());
        }
        let members = session
            .members
            .values()
            .map(|live| live.origin.upgrade().ok_or_else(Error::forbidden))
            .collect::<Result<Vec<_>>>()?;
        Ok(Some((members, session.generation.clone())))
    }
}

impl Store {
    /// Who in this Session has a published, live connection now, with the
    /// event of the next publication or end there. A reader of this learns
    /// participant IDs of a Session it already takes part in and nothing of
    /// their connections. No SQL, no network, and no lock is kept.
    pub fn session_sources(&self, cid: &str, sid: &str) -> Result<crate::SessionSources> {
        let owner = self.require_runtime_owner()?;
        let (origins, stamp) = owner
            .session_offers
            .snapshot(cid, sid)?
            .ok_or_else(Error::forbidden)?;
        let participants = origins
            .iter()
            .filter(|origin| {
                origin.session_offer_live() == Some(true)
                    && check_original_runtime(origin, &owner).is_ok()
            })
            .map(|origin| origin.participant_id().to_owned())
            .collect();
        Ok(crate::SessionSources::new(participants, stamp))
    }

    pub(crate) fn session_roster(
        &self,
        cid: &str,
        sid: &str,
    ) -> Result<(Vec<Arc<NativeMediaOrigin>>, Generation)> {
        self.session_roster_where(cid, sid, |_| true)
    }

    pub(super) fn session_roster_where(
        &self,
        cid: &str,
        sid: &str,
        include: impl Fn(&NativeMediaOrigin) -> bool,
    ) -> Result<(Vec<Arc<NativeMediaOrigin>>, Generation)> {
        let owner = self.require_runtime_owner()?;
        let (mut origins, stamp) = owner
            .session_offers
            .snapshot(cid, sid)?
            .ok_or_else(Error::forbidden)?;
        origins.retain(|origin| include(origin));
        if origins.is_empty() {
            return Err(Error::forbidden());
        }
        for origin in &origins {
            check_original_runtime(origin, &owner)?;
            if origin.session_offer_live() != Some(true) {
                return Err(Error::forbidden());
            }
        }
        if !stamp.current() {
            return Err(Error::new("authority-busy", "Session roster changed"));
        }
        Ok((origins, stamp))
    }

    pub(crate) fn session_origins(
        &self,
        cid: &str,
        sid: &str,
    ) -> Result<Vec<Arc<NativeMediaOrigin>>> {
        self.session_origins_for(cid, sid, |origin, owner| {
            origin.session_offer_live() == Some(true)
                && check_original_runtime(origin, owner).is_ok()
        })
    }

    /// What the Session owner knows now about the streams of one published
    /// connection. The caller decides whether its reader may see that parent.
    /// No answer is an empty list: a gone owner is not evidence of an end.
    pub(crate) fn session_streams(
        &self,
        parent: &mut connect_protocol::events::ConnectionState,
    ) -> Result<Vec<connect_protocol::events::StreamState>> {
        let owner = self.require_runtime_owner()?;
        let origin = match owner
            .session_offers
            .lookup(&parent.session_id, &parent.connection_id)
        {
            Ok(Some(origin)) => origin,
            Ok(None) => return Ok(Vec::new()),
            Err(error) if error.code == "forbidden" => return Ok(Vec::new()),
            Err(error) => return Err(error),
        };
        if check_original_runtime(&origin, &owner).is_err() {
            return Ok(Vec::new());
        }
        origin.published_streams(parent)
    }

    /// A direct signal listener may survive a change to its media grants.
    /// The caller still needs current named permission under the actual
    /// identity intervals before observing or delivering the signal.
    pub(in crate::peer_authority) fn session_signal_origins(
        &self,
        cid: &str,
        sid: &str,
    ) -> Result<Vec<Arc<NativeMediaOrigin>>> {
        self.session_origins_for(cid, sid, |origin, owner| {
            if matches!(origin.attempt, NativeMediaAdmission::Session(_)) {
                origin.session_offer_custody() == Some(true)
                    && check_installation(origin, owner).is_ok()
            } else {
                origin.session_offer_live() == Some(true)
                    && check_original_runtime(origin, owner).is_ok()
            }
        })
    }

    fn session_origins_for(
        &self,
        cid: &str,
        sid: &str,
        current: impl Fn(&NativeMediaOrigin, &Arc<InstallationOwnership>) -> bool,
    ) -> Result<Vec<Arc<NativeMediaOrigin>>> {
        let owner = self.require_runtime_owner()?;
        let Some((mut origins, stamp)) = owner.session_offers.snapshot(cid, sid)? else {
            return Ok(Vec::new());
        };
        origins.retain(|origin| current(origin, &owner));
        if !stamp.current() {
            return Err(Error::new("authority-busy", "Session roster changed"));
        }
        Ok(origins)
    }
}

impl Registry {
    /// Preserve the existing appearance. Credential rotation cannot
    /// manufacture a join, a leave, or another connection generation.
    pub(super) fn rotate_credentials(
        &self,
        pairs: &[(Arc<NativeMediaOrigin>, Arc<NativeMediaOrigin>, u64)],
    ) -> Result<()> {
        // Lock only affected shards, in a common order. Preflight every
        // original before switching any of a physical peer's connections.
        let index = |origin: &NativeMediaOrigin| {
            self.hash.hash_one(origin.session_id()) as usize % self.lanes.len()
        };
        let keys: std::collections::BTreeSet<_> =
            pairs.iter().map(|(old, _, _)| index(old)).collect();
        let mut invalidated = Withdrawals::default();
        let mut locked = std::collections::BTreeMap::new();
        for i in keys {
            locked.insert(i, self.lanes[i].lock().map_err(|_| Error::storage())?);
        }
        let mut bindings = Vec::with_capacity(pairs.len());
        for (old, next, revision) in pairs {
            let held = locked[&index(old)]
                .get(old.session_id())
                .and_then(|s| s.members.get(old.connection_id()))
                .is_some_and(|r| r.origin.ptr_eq(&Arc::downgrade(old)));
            let signer = next.lease_signer().ok_or_else(Error::forbidden)?;
            lease_rule::refresh(held, old.credential_epoch(), signer, crate::now())?;
            bindings.push(old.bind_session_credential(next, *revision)?);
        }
        for ((old, next, _), publish) in pairs.iter().zip(bindings) {
            let session = locked
                .get_mut(&index(old))
                .and_then(|lane| lane.get_mut(old.session_id()))
                .expect("locked Session");
            publish();
            let (exact, next) = (Arc::downgrade(old), Arc::downgrade(next));
            let id = old.connection_id();
            let mut names = self
                .observations(id)
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            for seen in names.get_mut(id).into_iter().flatten() {
                if seen.ptr_eq(&exact) {
                    *seen = next.clone();
                }
            }
            drop(names);
            let mut moves = self
                .successors(id)
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if let Some(moved) = moves.get_mut(id).filter(|moved| moved.ptr_eq(&exact)) {
                *moved = next.clone();
            }
            drop(moves);
            session
                .members
                .get_mut(id)
                .expect("locked connection")
                .origin = next;
            invalidated.invalidate(&std::mem::take(&mut session.generation));
        }
        drop(locked);
        drop(invalidated);
        for (old, _, _) in pairs {
            old.credential_changed();
        }
        Ok(())
    }
}

/// The registry's own answers. Its callers check the connection first, so a
/// test through them cannot tell which of the two refused.
#[cfg(test)]
impl crate::Store {
    pub(crate) fn bind_connection_for_test(&self, origin: &Arc<NativeMediaOrigin>) -> Result<()> {
        let owner = self.require_runtime_owner()?;
        owner.session_offers.publish(origin, None, || Ok(()))
    }
    pub(crate) fn end_connection_for_test(&self, origin: &Arc<NativeMediaOrigin>) {
        let owner = self.require_runtime_owner().unwrap();
        owner.session_offers.remove(origin, || {});
    }
    pub(crate) fn refresh_connection_for_test(
        &self,
        old: &Arc<NativeMediaOrigin>,
        next: &Arc<NativeMediaOrigin>,
        revision: u64,
    ) -> Result<()> {
        let owner = self.require_runtime_owner()?;
        owner
            .session_offers
            .rotate_credentials(&[(old.clone(), next.clone(), revision)])
    }
}
