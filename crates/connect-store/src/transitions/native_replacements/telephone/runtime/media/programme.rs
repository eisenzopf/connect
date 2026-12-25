//! Dormant programme authority for the exact original SIP successor.
use super::*;
use crate::{
    media_authorization::established::{Key, Route},
    peer_authority::EstablishedSipPeer,
    sip_established::PhoneFacts,
    AuthorityWait, EstablishedRtpFormat, InstallationOwnership, NativeMediaOrigin,
    PeerConnectionProjection,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    time::Instant,
};

/// Supplied by the trusted runtime that owns the exact Core publication.
/// This observation must be atomic and must never consult a control worker.
pub trait TelephoneProgrammeCut: Send + Sync {
    fn committed(&self) -> bool;
}

/// Exact directed audio edges selected by the original prepared Core cut.
pub struct TelephoneProgrammePeer<'a> {
    pub origin: &'a Arc<NativeMediaOrigin>,
    pub native_receives: bool,
    pub telephone_receives: bool,
    pub native_audio: BTreeSet<EstablishedRtpFormat>,
}

struct PeerRequest {
    origin: Arc<NativeMediaOrigin>,
    native_receive: bool,
    telephone_receive: bool,
    native_audio: BTreeSet<EstablishedRtpFormat>,
}

struct PeerProgramme {
    native_receive: bool,
    telephone_receive: bool,
    selected: Vec<EstablishedSipPeer>,
}

struct Facts {
    expires: i64,
    may_publish: bool,
    role: String,
    member: connect_protocol::membership::MemberView,
    peer: Option<PeerProgramme>,
    keys: BTreeSet<Key>,
}

impl Facts {
    fn covers(&self, actual: &Self) -> bool {
        self.expires <= actual.expires
            && self.may_publish == actual.may_publish
            && self.role == actual.role
            && self.member == actual.member
            && actual.keys.is_subset(&self.keys)
            && match (&self.peer, &actual.peer) {
                (None, None) => true,
                (Some(old), Some(new)) => {
                    old.native_receive == new.native_receive
                        && old.telephone_receive == new.telephone_receive
                        && old.selected.len() == new.selected.len()
                        && old
                            .selected
                            .iter()
                            .zip(&new.selected)
                            .all(|(a, b)| a.covers(b))
                }
                _ => false,
            }
    }
}

#[derive(Clone)]
struct Slot {
    facts: Arc<Facts>,
    route: Arc<Route>,
}

impl Slot {
    fn check(&self) -> Result<()> {
        if self.route.epoch.current() {
            Ok(())
        } else if self.route.epoch.is_terminal() {
            Err(Error::forbidden())
        } else {
            Err(Error::new(
                "authority-busy",
                "SIP programme authority is committing a state change",
            ))
        }
    }
}

struct PeerSlot {
    origin: Arc<NativeMediaOrigin>,
    slot: Slot,
}

/// Cold exact routes, already authoritatively prepared before the physical cut.
/// A successful durable journal projection can replace them with normal routes.
pub struct TelephoneProgrammePreparation {
    attempt: Arc<TelephoneReplacementCommitAttempt>,
    cut: Arc<dyn TelephoneProgrammeCut>,
    unary: Slot,
    peers: BTreeMap<String, PeerSlot>,
}

impl TelephoneProgrammePreparation {
    pub(crate) fn matches_attempt(&self, attempt: &Arc<TelephoneReplacementCommitAttempt>) -> bool {
        Arc::ptr_eq(&self.attempt, attempt)
    }

    pub fn attempt_binding(&self) -> (&str, &str, &str) {
        self.attempt.attempt_binding()
    }

    pub fn snapshot(&self) -> &TelephoneConnectionSnapshot {
        self.attempt.snapshot()
    }

    /// A cold check while the original still owns its egress. No lease escapes.
    pub fn ready_for_cut(&self) -> bool {
        !self.cut.committed()
            && self.unary.check().is_ok()
            && self.peers.values().all(|peer| peer.slot.check().is_ok())
    }

    /// Journal recovery must distinguish an authority refresh from a definitive
    /// refusal of the exact physically committed route. Only control reads it.
    pub(super) fn observe_committed_route(&self) -> Result<TelephoneProgrammeLease> {
        if !self.cut.committed() {
            return Err(Error::forbidden());
        }
        let lease = TelephoneProgrammeLease {
            slot: self.unary.clone(),
            cut: self.cut.clone(),
        };
        lease.require_control_current()?;
        Ok(lease)
    }

    pub(super) fn preflight_journal_route(&self, _store: &Store) -> Result<()> {
        self.observe_committed_route().map(|_| ())
    }

    /// Admit only the bound generation. A newly registered peer must stage
    /// its own route even when it reuses the same visible connection IDs.
    pub fn admit(&self, peer: Option<&Arc<NativeMediaOrigin>>) -> Result<TelephoneProgrammeLease> {
        if !self.cut.committed() {
            return Err(Error::forbidden());
        }
        let lease = self.staged(peer)?;
        lease.require_control_current()?;
        Ok(lease)
    }

    /// Exact control-time lease for caching the real selected Port owner.
    /// Its public packet epoch still refuses until the original Core cut.
    pub fn staged(&self, peer: Option<&Arc<NativeMediaOrigin>>) -> Result<TelephoneProgrammeLease> {
        let slot = match peer {
            Some(peer) => {
                &self
                    .peers
                    .get(peer.runtime_connection_id())
                    .filter(|slot| Arc::ptr_eq(&slot.origin, peer))
                    .ok_or_else(Error::forbidden)?
                    .slot
            }
            None => &self.unary,
        };
        slot.check()?;
        Ok(TelephoneProgrammeLease {
            slot: slot.clone(),
            cut: self.cut.clone(),
        })
    }
}

#[derive(Clone)]
pub struct TelephoneProgrammeLease {
    slot: Slot,
    cut: Arc<dyn TelephoneProgrammeCut>,
}

impl TelephoneProgrammeLease {
    pub fn current(&self) -> bool {
        self.cut.committed() && self.slot.route.epoch.current()
    }

    pub(super) fn require_control_current(&self) -> Result<()> {
        if !self.cut.committed() {
            return Err(Error::forbidden());
        }
        self.slot.check()
    }

    pub fn expires_at(&self) -> i64 {
        self.slot.facts.expires
    }

    pub fn may_publish(&self) -> bool {
        self.current() && self.slot.facts.may_publish
    }

    pub fn native_target(&self) -> Option<&PeerConnectionProjection> {
        self.slot
            .facts
            .peer
            .as_ref()?
            .selected
            .first()
            .map(|peer| &peer.view)
    }

    pub fn permits_native_receive(&self) -> bool {
        self.current()
            && self
                .slot
                .facts
                .peer
                .as_ref()
                .is_some_and(|peer| peer.native_receive)
    }

    pub fn permits_telephone_receive(&self) -> bool {
        self.current()
            && self
                .slot
                .facts
                .peer
                .as_ref()
                .is_some_and(|peer| peer.telephone_receive)
    }

    /// Captured directions for the control-side selected Port assembly.
    /// Values still grant no packets before the original Core publication.
    pub fn staged_permissions(&self) -> (bool, bool, bool) {
        let peer = self.slot.facts.peer.as_ref();
        (
            self.slot.facts.may_publish,
            peer.is_some_and(|peer| peer.native_receive),
            peer.is_some_and(|peer| peer.telephone_receive),
        )
    }

    pub fn packet_epoch(&self) -> TelephoneProgrammeEpoch {
        TelephoneProgrammeEpoch {
            route: self.slot.route.clone(),
            cut: self.cut.clone(),
        }
    }
}

#[derive(Clone)]
pub struct TelephoneProgrammeEpoch {
    route: Arc<Route>,
    cut: Arc<dyn TelephoneProgrammeCut>,
}

impl TelephoneProgrammeEpoch {
    pub fn current(&self) -> bool {
        self.cut.committed() && self.route.epoch.current()
    }
}

impl Store {
    /// Stage snapshots from the original submitted attempt and exact current
    /// scene. This is a cold operation and supplies no authority to republish.
    pub fn stage_telephone_programme(
        self: &Arc<Self>,
        attempt: &Arc<TelephoneReplacementCommitAttempt>,
        peers: &[TelephoneProgrammePeer<'_>],
        wait: &AuthorityWait,
        cut: Arc<dyn TelephoneProgrammeCut>,
    ) -> Result<Arc<TelephoneProgrammePreparation>> {
        if cut.committed() {
            return Err(Error::forbidden());
        }
        let c = self.telephone_read_sql(Some(wait))?;
        let scene = self.current_programme_scene(&c, attempt)?;
        let snapshot = attempt.snapshot();
        let candidate = &snapshot.runtime_connection_id;

        let mut directions = BTreeMap::new();
        for requested in peers {
            let peer = requested.origin;
            if !attempt
                .sources
                .iter()
                .any(|origin| Arc::ptr_eq(origin, peer))
                || peer.connection_id() == snapshot.source_connection_id
                || directions.contains_key(peer.runtime_connection_id())
            {
                return Err(Error::forbidden());
            }
            let id = peer.runtime_connection_id();
            if requested.native_audio.is_empty()
                || (!requested.native_receives && !requested.telephone_receives)
                || (requested.native_receives && !scene.permits_pair(id, candidate))
                || (requested.telephone_receives && !scene.permits_pair(candidate, id))
            {
                return Err(Error::forbidden());
            }
            directions.insert(
                id.to_owned(),
                PeerRequest {
                    origin: peer.clone(),
                    native_receive: requested.native_receives,
                    telephone_receive: requested.telephone_receives,
                    native_audio: requested.native_audio.clone(),
                },
            );
        }
        let owner = self.require_runtime_owner()?;
        let unary = self.prepare_programme_slot(&c, &owner, &scene, attempt, None, cut.clone())?;
        let peers = directions
            .into_iter()
            .map(|(id, request)| {
                let origin = request.origin.clone();
                let slot = self.prepare_programme_slot(
                    &c,
                    &owner,
                    &scene,
                    attempt,
                    Some(request),
                    cut.clone(),
                )?;
                Ok((id, PeerSlot { origin, slot }))
            })
            .collect::<Result<_>>()?;
        drop(scene);
        drop(c);
        wait.check()?;
        let result = Arc::new(TelephoneProgrammePreparation {
            attempt: attempt.clone(),
            cut,
            unary,
            peers,
        });
        if !result.ready_for_cut() {
            return Err(Error::forbidden());
        }
        Ok(result)
    }

    fn current_programme_scene(
        &self,
        c: &Connection,
        attempt: &TelephoneReplacementCommitAttempt,
    ) -> Result<TelephoneReplacementSceneRead> {
        self.require_unpublished_telephone_commit_attempt(c, attempt)?;
        let required = self.telephone_replacement_phase_scopes(
            c,
            &attempt.resources,
            &attempt.sources,
            false,
        )?;
        let held = self.try_acquire_authority(&required)?;
        let scene = self.telephone_scene_read_in(
            c,
            attempt.resources.clone(),
            &attempt.sources,
            held,
            attempt.original_until,
        )?;
        let (_, descriptor, _) =
            self.telephone_commit_preparation_facts(c, &scene, Some(attempt))?;
        if descriptor != attempt.descriptor {
            return Err(Error::forbidden());
        }
        Ok(scene)
    }

    fn prepare_programme_slot(
        &self,
        c: &Connection,
        owner: &Arc<InstallationOwnership>,
        scene: &TelephoneReplacementSceneRead,
        attempt: &Arc<TelephoneReplacementCommitAttempt>,
        peer: Option<PeerRequest>,
        cut: Arc<dyn TelephoneProgrammeCut>,
    ) -> Result<Slot> {
        let facts =
            Arc::new(self.programme_facts(c, owner, attempt, peer.as_ref(), Some(scene))?);
        let mut required = lifetime::scopes(c, attempt.snapshot())?;
        for native in facts.peer.iter().flat_map(|peer| &peer.selected) {
            required.extend(native.scopes.iter().cloned());
        }
        if !scene.current()
            || !self.authority_covers(scene.media().preparation_interval(), &required)
        {
            return Err(Error::forbidden());
        }

        let expiry =
            chrono::DateTime::from_timestamp(facts.expires, 0).ok_or_else(Error::forbidden)?;
        let remaining = (expiry - chrono::Utc::now())
            .to_std()
            .map_err(|_| Error::forbidden())?;
        let until = Instant::now()
            .checked_add(remaining)
            .ok_or_else(Error::forbidden)?;
        let registry = self.media_authorization_registry();
        let epoch = registry.established_epoch(until, owner.media_retirement_flag())?;
        let attempt = Arc::downgrade(attempt);
        let captured = facts.clone();
        let route = Route::new(epoch, move |store, c, owner| {
            let attempt = attempt.upgrade().ok_or_else(Error::forbidden)?;
            if cut.committed() {
                store.require_committed_programme(c, &attempt)?;
            } else {
                // The final Core turn still owns a fresh complete scene.
                // Commit hooks never reacquire its SQL or file Readers.
                store.require_unpublished_telephone_commit_attempt(c, &attempt)?;
            }
            let current = store.programme_facts(c, owner, &attempt, peer.as_ref(), None)?;
            if captured.covers(&current) {
                Ok(())
            } else {
                Err(Error::forbidden())
            }
        });
        registry.established.insert(facts.keys.clone(), &route)?;
        Ok(Slot { facts, route })
    }

    fn require_committed_programme(
        &self,
        c: &Connection,
        attempt: &TelephoneReplacementCommitAttempt,
    ) -> Result<()> {
        let p = &attempt.resources.attempt.origin.submitted.attempt.prepared;
        let s = attempt.snapshot();
        local_owner(self, &p.owner, &p.runtime)?;
        let expected = crate::provisioning::canonical_json(&s.expected_movement)?;
        let exact: bool = c.query_row(
            "SELECT EXISTS(SELECT 1 FROM telephone_replacement_commits t
             JOIN native_replacements n ON n.operation_record_id=t.operation_record_id
             JOIN current_native_operations o ON o.record_id=t.operation_record_id
             JOIN native_replacement_steps step ON step.operation_record_id=t.operation_record_id
                AND step.phase='commit' AND step.attempt_id=t.attempt_id AND step.effect_id=t.effect_id
             JOIN current_native_effects e ON e.id=t.effect_id AND e.operation_record_id=o.record_id
             WHERE t.operation_record_id=?1 AND t.runtime_epoch=?2 AND n.runtime_epoch=?2
                AND t.attempt_id=?3 AND t.effect_id=?4 AND t.descriptor_json=?5
                AND n.reservation_id=?6 AND n.plan_digest=?7 AND n.candidate_connection_id=?8
                AND n.candidate_runtime_id=?9 AND n.generation=?10 AND step.started=1
                AND o.tombstoned=0 AND o.cancel_requested=0 AND o.ledger_version=1
                AND o.state IN ('preparing','committing','unknown','completed')
                AND e.provider='native-replacement-commit' AND e.attempt=1 AND e.submission_generation=1
                AND e.provider_ref IS NULL AND e.correlation_key=e.id AND e.idempotency_mode='none'
                AND e.observation_json=?17
                AND ((t.observation_json IS NULL AND step.observation_json IS NULL
                       AND (e.state='submitting' OR (e.state='unknown' AND o.state='unknown')))
                  OR (t.observation_json=step.observation_json AND e.state='confirmed'))
                AND (NOT EXISTS(SELECT 1 FROM current_native_connections installed WHERE installed.id=?8)
                  OR EXISTS(SELECT 1 FROM telephone_connection_lifetimes life
                    JOIN current_native_connections installed ON installed.id=life.connection_id
                    JOIN current_native_offers offer ON offer.connection_id=installed.id
                    WHERE life.operation_record_id=t.operation_record_id AND life.connection_id=?8
                    AND life.runtime_epoch=?2 AND life.generation=?10 AND life.retired=0
                    AND installed.session_id=?11 AND installed.participant_id=?12
                    AND installed.membership_epoch=?13 AND installed.identity_id=?14
                    AND installed.endpoint_id=?15 AND installed.generation=?10
                    AND installed.state IN ('ready','active') AND installed.observed_runtime_id=?2
                    AND installed.readiness_json IS NOT NULL
                    AND offer.runtime_connection_id=?9 AND offer.credential_id=?16))
                AND NOT EXISTS(SELECT 1 FROM telephone_connection_lifetimes retired
                   WHERE retired.operation_record_id=t.operation_record_id AND retired.retired=1))",
            params![p.record, p.runtime, attempt.attempt, attempt.effect, attempt.descriptor,
                p.reservation, p.hash, s.connection_id, s.runtime_connection_id, s.generation,
                s.session_id, s.participant_id, s.membership_epoch, s.identity_id, s.endpoint_id,
                s.route_credential_id, expected],
            |r| r.get(0),
        ).map_err(|_| Error::storage())?;
        if !exact {
            return Err(Error::forbidden());
        }
        Ok(())
    }

    fn programme_facts(
        &self,
        c: &Connection,
        owner: &Arc<InstallationOwnership>,
        attempt: &TelephoneReplacementCommitAttempt,
        request: Option<&PeerRequest>,
        scene: Option<&TelephoneReplacementSceneRead>,
    ) -> Result<Facts> {
        let snapshot = attempt.snapshot();
        let route = self.telephone_route_projection(
            c,
            &snapshot.route(),
            i64::MAX,
            lifetime::ProjectionPurpose::Media,
        )?;
        if route.role != snapshot.role {
            return Err(Error::forbidden());
        }
        let actor = &route.actor;
        let member = &route.member;
        let mut expires = route.expires;
        let may_publish = route.role != "observer";
        let (record, _, _) = attempt.attempt_binding();
        let mut keys = PhoneFacts::capture_keys(
            c,
            record,
            &snapshot.connection_id,
            &snapshot.conversation_id,
            &snapshot.session_id,
            &snapshot.participant_id,
            &snapshot.identity_id,
            &snapshot.endpoint_id,
            &snapshot.device_id,
            &snapshot.media.codec,
            &[actor],
        )?;
        keys.remove(&Key::new("sip-record", record, None));
        keys.insert(Key::new("sip-programme", record, None));
        let peer = request
            .map(|request| {
                let origin = &request.origin;
                let (view, _, _) = self.telephone_programme_native_facts(c, origin)?;
                self.require_sip_native_pair_context(
                    c,
                    &snapshot.connection_id,
                    origin,
                    view.private_consultation.as_deref(),
                )?;
                let mut selected = Vec::with_capacity(request.native_audio.len());
                for format in &request.native_audio {
                    let exact = self.established_sip_peer(c, origin, owner, format)?;
                    if !actor.permits_recipient(&exact.view.session.actor.identity_id)
                        || !exact.actor.permits_recipient(&member.identity_id)
                        || (request.native_receive && (!may_publish || !exact.may_subscribe))
                        || (request.telephone_receive && !actor.permits("stream.subscribe"))
                    {
                        return Err(Error::forbidden());
                    }
                    keys.extend(exact.keys.iter().cloned());
                    expires = expires.min(exact.expires_at);
                    selected.push(exact);
                }
                let candidate = &snapshot.runtime_connection_id;
                let id = origin.runtime_connection_id();
                if scene.is_some_and(|scene| {
                    (request.native_receive && !scene.permits_pair(id, candidate))
                        || (request.telephone_receive && !scene.permits_pair(candidate, id))
                }) {
                    return Err(Error::forbidden());
                }
                Ok(PeerProgramme {
                    native_receive: request.native_receive,
                    telephone_receive: request.telephone_receive,
                    selected,
                })
            })
            .transpose()?;
        Ok(Facts {
            expires,
            may_publish,
            role: route.role,
            member: route.member,
            peer,
            keys,
        })
    }
}
