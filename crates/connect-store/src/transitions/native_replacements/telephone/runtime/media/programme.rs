//! Dormant programme authority for the exact original SIP successor.
use super::*;
use crate::{
    media_authorization::{Epoch, Handle, Lease, Prepared, SnapshotFacts},
    AuthorityScope, AuthorityWait, NativeMediaOrigin, PeerConnectionProjection,
};
use std::{collections::BTreeMap, time::Instant};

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
}

struct PeerProgramme {
    target: PeerConnectionProjection,
    native_receive: bool,
    telephone_receive: bool,
}

struct Facts {
    owner: Arc<crate::InstallationOwnership>,
    expires: i64,
    may_publish: bool,
    peer: Option<PeerProgramme>,
}

impl SnapshotFacts for Facts {
    fn current(&self) -> bool {
        self.owner.current() && crate::now() < self.expires
    }
}

struct PeerSlot {
    origin: Arc<NativeMediaOrigin>,
    handle: Handle<Facts>,
}

/// Cold exact routes, already authoritatively prepared before the physical cut.
/// A successful durable journal projection can replace them with normal routes.
pub struct TelephoneProgrammePreparation {
    attempt: Arc<TelephoneReplacementCommitAttempt>,
    cut: Arc<dyn TelephoneProgrammeCut>,
    unary: Handle<Facts>,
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
            && self.unary.admit().is_ok()
            && self.peers.values().all(|peer| peer.handle.admit().is_ok())
    }

    /// Journal recovery must distinguish an authority refresh from a definitive
    /// refusal of the exact physically committed route. Only control reads it.
    pub(super) fn observe_committed_route(&self) -> Result<TelephoneProgrammeLease> {
        if !self.cut.committed() {
            return Err(Error::forbidden());
        }
        let lease = TelephoneProgrammeLease {
            lease: self.unary.observe()?,
            cut: self.cut.clone(),
        };
        lease.require_control_current()?;
        Ok(lease)
    }

    pub(super) fn preflight_journal_route(&self, store: &Store) -> Result<()> {
        match self.observe_committed_route() {
            Ok(_) => Ok(()),
            Err(error) if error.code == "authority-busy" => {
                // An unrelated live writer can prevent the registry from caching
                // a denial. Resolve this original under its own scopes on control.
                // A healthy read cannot replace an unpublished packet grant.
                store.read_programme_slot(&self.attempt, None, self.cut.as_ref())?;
                Err(error)
            }
            Err(error) => Err(error),
        }
    }

    /// Admit only the bound generation. A newly registered peer must stage
    /// its own route even when it reuses the same visible connection IDs.
    pub fn admit(&self, peer: Option<&Arc<NativeMediaOrigin>>) -> Result<TelephoneProgrammeLease> {
        if !self.cut.committed() {
            return Err(Error::forbidden());
        }
        let handle = match peer {
            Some(peer) => {
                &self
                    .peers
                    .get(peer.runtime_connection_id())
                    .filter(|slot| Arc::ptr_eq(&slot.origin, peer))
                    .ok_or_else(Error::forbidden)?
                    .handle
            }
            None => &self.unary,
        };
        let lease = TelephoneProgrammeLease {
            lease: handle.admit()?,
            cut: self.cut.clone(),
        };
        if !lease.current() {
            return Err(Error::forbidden());
        }
        Ok(lease)
    }
}

pub struct TelephoneProgrammeLease {
    lease: Lease<Facts>,
    cut: Arc<dyn TelephoneProgrammeCut>,
}

impl TelephoneProgrammeLease {
    pub fn current(&self) -> bool {
        self.cut.committed() && self.lease.current()
    }

    pub(super) fn require_control_current(&self) -> Result<()> {
        if !self.cut.committed() {
            return Err(Error::forbidden());
        }
        if !self.lease.current() {
            return Err(Error::new("authority-busy", "SIP programme authorization is being refreshed"));
        }
        Ok(())
    }

    pub fn expires_at(&self) -> i64 {
        self.lease.facts().expires
    }

    pub fn may_publish(&self) -> bool {
        self.current() && self.lease.facts().may_publish
    }

    pub fn native_target(&self) -> Option<&PeerConnectionProjection> {
        self.lease.facts().peer.as_ref().map(|peer| &peer.target)
    }

    pub fn permits_native_receive(&self) -> bool {
        self.current()
            && self
                .lease
                .facts()
                .peer
                .as_ref()
                .is_some_and(|peer| peer.native_receive)
    }

    pub fn permits_telephone_receive(&self) -> bool {
        self.current()
            && self
                .lease
                .facts()
                .peer
                .as_ref()
                .is_some_and(|peer| peer.telephone_receive)
    }

    pub fn packet_epoch(&self) -> TelephoneProgrammeEpoch {
        TelephoneProgrammeEpoch {
            epoch: self.lease.packet_epoch(),
            cut: self.cut.clone(),
        }
    }
}

#[derive(Clone)]
pub struct TelephoneProgrammeEpoch {
    epoch: Epoch,
    cut: Arc<dyn TelephoneProgrammeCut>,
}

impl TelephoneProgrammeEpoch {
    pub fn current(&self) -> bool {
        self.cut.committed() && self.epoch.current()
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
            if (!requested.native_receives && !requested.telephone_receives)
                || (requested.native_receives && !scene.permits_pair(id, candidate))
                || (requested.telephone_receives && !scene.permits_pair(candidate, id))
            {
                return Err(Error::forbidden());
            }
            directions.insert(
                id.to_owned(),
                (
                    peer.clone(),
                    requested.native_receives,
                    requested.telephone_receives,
                ),
            );
        }
        drop(scene);
        drop(c);
        let unary = self.prepare_programme_slot(attempt, None, cut.clone())?;
        let peers = directions
            .into_iter()
            .map(|(id, (origin, native_receive, telephone_receive))| {
                let handle = self.prepare_programme_slot(
                    attempt,
                    Some((origin.clone(), native_receive, telephone_receive)),
                    cut.clone(),
                )?;
                Ok((id, PeerSlot { origin, handle }))
            })
            .collect::<Result<_>>()?;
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
        self: &Arc<Self>,
        attempt: &Arc<TelephoneReplacementCommitAttempt>,
        peer: Option<(Arc<NativeMediaOrigin>, bool, bool)>,
        cut: Arc<dyn TelephoneProgrammeCut>,
    ) -> Result<Handle<Facts>> {
        let c = self.try_connection()?;
        let snapshot = attempt.snapshot();
        let scopes = self.programme_scopes(
            &c,
            snapshot,
            peer.as_ref().map(|(origin, _, _)| origin.as_ref()),
        )?;
        drop(c);
        let store = Arc::downgrade(self);
        let attempt = Arc::downgrade(attempt);
        let registry = self.media_authorization_registry();
        let handle = registry.try_register_with_hints(&scopes, move || {
            let store = store.upgrade().ok_or_else(Error::forbidden)?;
            let attempt = attempt.upgrade().ok_or_else(Error::forbidden)?;
            store.read_programme_slot(&attempt, peer.as_ref(), cut.as_ref())
        })?;
        registry.try_prepare_current(&handle)?;
        Ok(handle)
    }

    fn programme_scopes(
        &self,
        c: &Connection,
        snapshot: &TelephoneConnectionSnapshot,
        peer: Option<&NativeMediaOrigin>,
    ) -> Result<Vec<AuthorityScope>> {
        let mut required = lifetime::scopes(c, snapshot)?;
        if let Some(peer) = peer {
            required.extend(self.telephone_programme_native_facts(c, peer)?.1);
        }
        AuthorityScope::merged(&required)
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
             JOIN operations o ON o.record_id=t.operation_record_id
             JOIN native_replacement_steps step ON step.operation_record_id=t.operation_record_id
                AND step.phase='commit' AND step.attempt_id=t.attempt_id AND step.effect_id=t.effect_id
             JOIN operation_effects e ON e.id=t.effect_id AND e.operation_record_id=o.record_id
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
                AND (NOT EXISTS(SELECT 1 FROM connections installed WHERE installed.id=?8)
                  OR EXISTS(SELECT 1 FROM telephone_connection_lifetimes life
                    JOIN connections installed ON installed.id=life.connection_id
                    JOIN connection_offers offer ON offer.connection_id=installed.id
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

    fn read_programme_slot(
        &self,
        attempt: &TelephoneReplacementCommitAttempt,
        peer: Option<&(Arc<NativeMediaOrigin>, bool, bool)>,
        cut: &dyn TelephoneProgrammeCut,
    ) -> Result<Prepared<Facts>> {
        let c = self.try_connection()?;
        let snapshot = attempt.snapshot();
        let native_origin = peer.map(|(origin, _, _)| origin.as_ref());
        let held =
            self.try_acquire_authority(&self.programme_scopes(&c, snapshot, native_origin)?)?;
        if !self.authority_covers(&held, &self.programme_scopes(&c, snapshot, native_origin)?) {
            return Err(Error::forbidden());
        }
        let scene = if cut.committed() {
            self.require_committed_programme(&c, attempt)?;
            None
        } else {
            Some(self.current_programme_scene(&c, attempt)?)
        };
        let route = self.telephone_route_projection(
            &c,
            snapshot,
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
        let peer = peer
            .map(|(origin, native_receive, telephone_receive)| {
                let (target, _, native_expiry) =
                    self.telephone_programme_native_facts(&c, origin)?;
                self.require_sip_native_pair_context(
                    &c,
                    &snapshot.connection_id,
                    origin,
                    target.private_consultation.as_deref(),
                )?;
                let native_actor = self.native_media_route_actor(&c, origin)?;
                if !actor.permits_recipient(&target.session.actor.identity_id)
                    || !native_actor.permits_recipient(&member.identity_id)
                {
                    return Err(Error::forbidden());
                }
                let candidate = &snapshot.runtime_connection_id;
                let id = origin.runtime_connection_id();
                if (*native_receive
                    && (!may_publish
                        || !native_actor.permits("stream.subscribe")
                        || scene
                            .as_ref()
                            .is_some_and(|scene| !scene.permits_pair(id, candidate))))
                    || (*telephone_receive
                        && (!actor.permits("stream.subscribe")
                            || scene
                                .as_ref()
                                .is_some_and(|scene| !scene.permits_pair(candidate, id))))
                {
                    return Err(Error::forbidden());
                }
                expires = expires.min(native_expiry);
                Ok(PeerProgramme {
                    target,
                    native_receive: *native_receive,
                    telephone_receive: *telephone_receive,
                })
            })
            .transpose()?;
        let owner = self.require_runtime_owner()?;
        let remaining = u64::try_from(expires.saturating_sub(crate::now()))
            .map(std::time::Duration::from_secs)
            .map_err(|_| Error::forbidden())?;
        let until = Instant::now()
            .checked_add(remaining)
            .ok_or_else(Error::forbidden)?;
        Prepared::new(
            Arc::new(Facts {
                owner,
                expires,
                may_publish,
                peer,
            }),
            held,
            until,
        )
    }
}
