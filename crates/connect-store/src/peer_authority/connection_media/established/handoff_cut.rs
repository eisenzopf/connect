//! Installed post-handoff routes, staged by the exact original Started attempt.
//! Only the host's actual Core publication exposes these routes to packets.
use super::*;
use crate::runtime_membership::topology::{self, attempts};
use std::sync::Weak;

pub(crate) struct HandoffSeal {
    owner: Weak<InstallationOwnership>,
    record: String,
    attempt: String,
    effect: String,
    digest: String,
    plan_json: String,
    selection_json: String,
    request: connect_protocol::transitions::TransitionRequest,
    plan: serde_json::Value,
    selection: serde_json::Value,
}

struct Issued {
    binding: Arc<attempts::Binding>,
    parent: attempts::control::Parent,
    observed: bool,
    settled: bool,
}

fn issued(c: &Connection, runtime: &str, record: &str) -> Result<Option<Issued>> {
    use connect_protocol::transitions::OperationState;
    let Some(parent) = attempts::control::parent(c, record)? else {
        return Ok(None);
    };
    let (binding, started, observed) =
        attempts::physical(c, record)?.ok_or_else(Error::forbidden)?;
    if !started
        || binding.runtime != runtime
        || parent.progress.command != "session.handoff"
        || !matches!(
            parent.progress.state,
            OperationState::Accepted
                | OperationState::Preparing
                | OperationState::Unknown
                | OperationState::Completed
        )
    {
        return Err(Error::forbidden());
    }
    Ok(Some(Issued {
        binding,
        parent,
        observed: observed.is_some(),
        settled: topology::settled(c, record)?.is_some(),
    }))
}

impl HandoffSeal {
    pub(super) fn settled(
        store: &Store,
        c: &Connection,
        origin: &NativeMediaOrigin,
        owner: &Arc<InstallationOwnership>,
    ) -> Result<Option<Arc<Self>>> {
        let Some(current) = handoff_lifetime::current(store, c, origin)? else {
            return Ok(None);
        };
        let saved: Option<(String, String, String, String, String, String, String)> = if let Some(
            found,
        ) =
            issued(c, store.runtime_epoch(), &current.record)?
        {
            if !found.observed || !found.settled {
                return Err(Error::forbidden());
            }
            let b = found.binding;
            Some((
                b.attempt.clone(),
                b.effect.clone(),
                b.hash.clone(),
                b.plan.clone(),
                b.selection.clone(),
                found.parent.progress.operation,
                found.parent.admission.intent.clone(),
            ))
        } else {
            c
            .query_row(
                "SELECT n.attempt_id,n.effect_id,n.plan_digest,n.plan_json,n.selection_json,
                        o.operation_id,o.intent_json
                 FROM issued_native_handoffs n JOIN handoff_operations o ON o.record_id=n.operation_record_id
                 JOIN handoff_effects e ON e.id=n.effect_id AND e.operation_record_id=o.record_id
                 WHERE n.operation_record_id=?1 AND n.runtime_epoch=?2 AND n.started=1
                   AND n.applied_json IS NOT NULL AND connect_topology_at_v1(o.record_id) IS NOT NULL
                   AND e.provider='native-handoff' AND e.state='confirmed'
                   AND e.correlation_key=o.record_id AND e.idempotency_mode='none'
                   AND e.attempt=1 AND e.submission_generation=1",
                params![current.record, store.runtime_epoch()],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?, row.get(5)?, row.get(6)?)),
            )
            .optional()
            .map_err(|_| Error::storage())?
        };
        let (attempt, effect, digest, plan_json, selection_json, operation, request) =
            saved.ok_or_else(Error::forbidden)?;
        let mut request: serde_json::Value =
            serde_json::from_str(&request).map_err(|_| Error::storage())?;
        request["operation_id"] = serde_json::json!(operation);
        Ok(Some(Arc::new(Self {
            owner: Arc::downgrade(owner),
            record: current.record,
            attempt,
            effect,
            digest,
            plan: serde_json::from_str(&plan_json).map_err(|_| Error::storage())?,
            selection: serde_json::from_str(&selection_json).map_err(|_| Error::storage())?,
            plan_json,
            selection_json,
            request: serde_json::from_value(request).map_err(|_| Error::storage())?,
        })))
    }

    pub(super) fn require_successor_role(
        &self,
        c: &Connection,
        origin: &NativeMediaOrigin,
    ) -> Result<()> {
        use connect_protocol::transitions::{OutgoingDisposition, TransitionIntent};
        let TransitionIntent::Handoff {
            source_participant,
            target_participant,
            outgoing,
            ..
        } = &self.request.intent
        else {
            return Err(Error::storage());
        };
        let actor = subscription_actor(c, origin)?;
        if origin.participant_id() == target_participant {
            actor.require("session.handoff")?;
        } else if origin.participant_id() == source_participant {
            if *outgoing != OutgoingDisposition::Observe {
                return Err(Error::forbidden());
            }
            actor.require("session.observation")?;
        }
        Ok(())
    }

    pub(super) fn public_projection(view: &PeerConnectionProjection) -> PeerConnectionProjection {
        let mut public = view.clone();
        public.private_consultation = None;
        public.handoff_preparation = false;
        public.publication_suspended = false;
        public
    }

    pub(crate) fn capture(
        store: &Store,
        record: &str,
        attempt: &str,
        effect: &str,
        digest: &str,
        plan: &str,
        selection: &str,
        request: connect_protocol::transitions::TransitionRequest,
    ) -> Result<Self> {
        Ok(Self {
            owner: Arc::downgrade(&store.require_runtime_owner()?),
            record: record.into(),
            attempt: attempt.into(),
            effect: effect.into(),
            digest: digest.into(),
            plan_json: plan.into(),
            selection_json: selection.into(),
            request,
            plan: serde_json::from_str(plan).map_err(|_| Error::storage())?,
            selection: serde_json::from_str(selection).map_err(|_| Error::storage())?,
        })
    }

    pub(super) fn physical(
        &self,
        store: &Store,
        c: &Connection,
        origin: &NativeMediaOrigin,
        owner: &Arc<InstallationOwnership>,
    ) -> Result<(
        PeerConnectionProjection,
        Vec<AuthorityScope>,
        i64,
        handoff_lifetime::Current,
    )> {
        self.require_origin_owner(origin, owner)?;
        let settled = self.settled_for_original(store, c)?;
        self.physical_in_original(store, c, origin, settled)
    }

    fn require_origin_owner(
        &self,
        origin: &NativeMediaOrigin,
        owner: &Arc<InstallationOwnership>,
    ) -> Result<()> {
        if !self
            .owner
            .upgrade()
            .is_some_and(|same| Arc::ptr_eq(&same, owner))
        {
            return Err(Error::forbidden());
        }
        check_original_runtime(origin, owner)
    }

    fn settled_for_original(&self, store: &Store, c: &Connection) -> Result<bool> {
        if let Some(found) = issued(c, store.runtime_epoch(), &self.record)? {
            let b = found.binding;
            if b.attempt != self.attempt
                || b.effect != self.effect
                || b.hash != self.digest
                || b.plan != self.plan_json
                || b.selection != self.selection_json
            {
                return Err(Error::forbidden());
            }
            return Ok(found.settled);
        }
        let settled: Option<bool> = c
            .query_row(
                "SELECT connect_topology_at_v1(o.record_id) IS NOT NULL FROM issued_native_handoffs n
             JOIN handoff_operations o ON o.record_id=n.operation_record_id
             JOIN handoff_effects e ON e.id=n.effect_id AND e.operation_record_id=o.record_id
             WHERE n.operation_record_id=?1 AND n.attempt_id=?2 AND n.effect_id=?3
               AND n.plan_digest=?4 AND n.plan_json=?5 AND n.selection_json=?6
               AND n.runtime_epoch=?7 AND n.started=1
               AND n.operation_state IN ('preparing','unknown','completed')
               AND e.provider='native-handoff' AND e.correlation_key=n.operation_record_id
               AND e.idempotency_mode='none' AND e.attempt=1 AND e.submission_generation=1
               AND e.state IN ('submitting','unknown','confirmed')",
                params![
                    self.record,
                    self.attempt,
                    self.effect,
                    self.digest,
                    self.plan_json,
                    self.selection_json,
                    store.runtime_epoch()
                ],
                |row| row.get(0),
            )
            .optional()
            .map_err(|_| Error::storage())?;
        settled.ok_or_else(Error::forbidden)
    }

    fn physical_in_original(
        &self,
        store: &Store,
        c: &Connection,
        origin: &NativeMediaOrigin,
        settled: bool,
    ) -> Result<(
        PeerConnectionProjection,
        Vec<AuthorityScope>,
        i64,
        handoff_lifetime::Current,
    )> {
        let life = handoff_lifetime::validate_physical(
            store,
            c,
            origin,
            &self.record,
            &self.request,
            &self.plan,
            &self.selection,
            &self.plan["handoff"]["incoming_role"],
            settled,
            handoff_lifetime::Use::InstalledProgramme,
        )?;
        let (view, mut scopes, expiry) = returns::handoff_facts(store, c, origin)?;
        let mut view = Self::public_projection(&view);
        // The exact typed cut, not a fresh generic admission, replaces this
        // operation's preparation/private audience with its selected public one.
        if let Some(role) = &life.role {
            view.session_lifetime = view.session_lifetime.given(role);
            view.presence_role.clone_from(role);
        }
        scopes.extend(life.scopes.iter().cloned());
        Ok((view, scopes, expiry.min(life.expires_at), life))
    }

    pub(super) fn checked_route(
        &self,
        store: &Store,
        c: &Connection,
        target: &NativeMediaOrigin,
        source: Option<&NativeMediaOrigin>,
        owner: &Arc<InstallationOwnership>,
    ) -> Result<CheckedFacts> {
        let (facts, _) = self.route(store, c, target, source, owner)?;
        if source.is_none() && facts.target.presence_role == "observer" {
            return Err(Error::forbidden());
        }
        Ok(facts)
    }

    /// The device side of an audio route to a phone. A former agent who stays
    /// as an observer has no route of their own to publish on, but may listen.
    /// `phone` names the call, and whether it is the one that listens, where
    /// this handoff itself must hold that direction of the pair.
    pub(super) fn checked_phone_peer(
        &self,
        store: &Store,
        c: &Connection,
        native: &NativeMediaOrigin,
        phone: Option<(&str, bool)>,
        owner: &Arc<InstallationOwnership>,
    ) -> Result<CheckedFacts> {
        let (mut facts, life) = self.route(store, c, native, None, owner)?;
        // A later handoff that leaves this device out ends its phone route too.
        // That handoff seats the phone again, but no longer names this device.
        attach_audience_keys(native, native, &mut facts.keys);
        let retained = self.plan["handoff"]["retained"]
            .as_str()
            .ok_or_else(Error::storage)?;
        if attempts::occupancy::superseded(
            c,
            store.runtime_epoch(),
            native.session_id(),
            &self.record,
            retained,
        )? {
            return Err(Error::forbidden());
        }
        let native = native.connection_id();
        if phone.is_some_and(|(phone, receives)| {
            !life.pairs.contains(&if receives {
                (phone.into(), native.into())
            } else {
                (native.into(), phone.into())
            })
        }) {
            return Err(Error::forbidden());
        }
        Ok(facts)
    }

    fn route(
        &self,
        store: &Store,
        c: &Connection,
        target: &NativeMediaOrigin,
        source: Option<&NativeMediaOrigin>,
        owner: &Arc<InstallationOwnership>,
    ) -> Result<(CheckedFacts, handoff_lifetime::Current)> {
        let (target_view, mut scopes, mut expires_at, life) =
            self.physical(store, c, target, owner)?;
        for port in std::iter::once(target).chain(source) {
            if attempts::occupancy::superseded(
                c,
                store.runtime_epoch(),
                port.session_id(),
                &self.record,
                port.runtime_connection_id(),
            )? {
                return Err(Error::forbidden());
            }
        }
        let target_actor = subscription_actor(c, target)?;
        let may_subscribe = target_actor.permits("stream.subscribe");
        let source_view = if let Some(source) = source {
            if !may_subscribe
                || !life
                    .pairs
                    .contains(&(target.connection_id().into(), source.connection_id().into()))
            {
                return Err(Error::forbidden());
            }
            let (view, source_scopes, expiry, source_life) =
                self.physical(store, c, source, owner)?;
            if source_life.record != life.record
                || !target_actor.permits_recipient(&view.session.actor.identity_id)
                || !subscription_actor(c, source)?
                    .permits_recipient(&target_view.session.actor.identity_id)
            {
                return Err(Error::forbidden());
            }
            scopes.extend(source_scopes);
            expires_at = expires_at.min(expiry);
            Some(view)
        } else {
            None
        };
        let mut keys = BTreeSet::new();
        attach_keys(c, target, &target_view, &mut keys)?;
        if let Some((source, view)) = source.zip(source_view.as_ref()) {
            attach_keys(c, source, view, &mut keys)?;
            attach_audience_keys(target, source, &mut keys);
        }
        // The immutable cut record is retained for the runtime. Settling or
        // cancelling its receipt cannot revoke an already published route;
        // live identity/credential/member/format changes still revoke exactly,
        // and so does a later handoff.
        let facts = CheckedFacts {
            captured: Capture {
                target: Rights::capture(&target_view)?,
                source: source_view.as_ref().map(Rights::capture).transpose()?,
                may_subscribe,
                expires_at,
            },
            target: target_view,
            source: source_view,
            scopes: AuthorityScope::merged(&scopes)?,
            keys,
            may_subscribe,
        };
        Ok((facts, life))
    }
}

mod session_owner;
pub(crate) use session_owner::OwnerSealFacts;
mod route_projection;
use route_projection::HandoffRouteProjection;

impl Store {
    /// The held original Started scene authorizes staging only. Service must
    /// keep every result invisible until this original Core handoff publishes.
    pub fn stage_native_handoff_rtp_cut(
        &self,
        attempt: &crate::NativeHandoffAdmission,
        read: &crate::NativeHandoffRead,
        requests: Vec<NativeEstablishedRouteRequest>,
    ) -> Result<Vec<NativeEstablishedReplacementPermit>> {
        let project = attempt.has_prepared_writer_scopes()
            && requests.iter().all(|request| {
                request
                    .footprint
                    .target
                    .iter()
                    .chain(request.footprint.source.iter().flatten())
                    .all(|format| format.medium == "audio")
            });
        self.stage_handoff_routes(attempt, read, requests, project)
    }

    /// Original per-edge SQL used only as an explicit matched comparison.
    #[cfg(any(test, feature = "test-support"))]
    pub fn stage_native_handoff_rtp_cut_unoptimized_for_test(
        &self,
        attempt: &crate::NativeHandoffAdmission,
        read: &crate::NativeHandoffRead,
        requests: Vec<NativeEstablishedRouteRequest>,
    ) -> Result<Vec<NativeEstablishedReplacementPermit>> {
        self.stage_handoff_routes(attempt, read, requests, false)
    }

    fn stage_handoff_routes(
        &self,
        attempt: &crate::NativeHandoffAdmission,
        read: &crate::NativeHandoffRead,
        requests: Vec<NativeEstablishedRouteRequest>,
        use_projection: bool,
    ) -> Result<Vec<NativeEstablishedReplacementPermit>> {
        if !read.current()
            || read.context().operation_record_id != attempt.record_id()
            || requests.len() > crate::media_authorization::MAX_PUBLICATIONS
        {
            return Err(Error::forbidden());
        }
        if let Some(reservation) = attempt.session_owner_reservation() {
            if !reservation.current() {
                return Err(Error::forbidden());
            }
            let handoff = Arc::new(attempt.owner_installed_seal(self)?);
            let facts = reservation.owner().seal_facts();
            return self.install_handoff_routes(
                read,
                requests,
                &handoff,
                |target, source, held| {
                    let decide = || facts.checked_route(&handoff, target, source, &held.owner);
                    #[cfg(feature = "test-support")]
                    return crate::native_handoff_pilot_for_test::scope(
                        "pilot_selected_route_decision",
                        decide,
                    );
                    #[cfg(not(feature = "test-support"))]
                    decide()
                },
            );
        }
        // The exact cut Writer is already held. Use one committed control
        // snapshot for the original and every staged route. Do not wait here.
        let mut reader = self.snapshot_reader.take_for_handoff_cut(None)?;
        // Bind the cut reader to this installation's Rust projections: the
        // seal and route projection read Session membership through them.
        let owner = self.require_runtime_owner()?;
        let _facts = crate::authority_facts::Interval::begin(&reader, Some(&owner));
        let c = reader.transaction().map_err(|_| Error::storage())?;
        let handoff = Arc::new(attempt.installed_seal(self, &c)?);
        let projection = if use_projection {
            Some(HandoffRouteProjection::capture(
                self, &c, &handoff, &requests,
            )?)
        } else {
            None
        };
        let permits =
            self.install_handoff_routes(read, requests, &handoff, |target, source, held| {
                match &projection {
                    Some(projection) => {
                        let decide = || projection.checked_route(target, source, &held.owner);
                        #[cfg(feature = "test-support")]
                        let result = crate::native_handoff_pilot_for_test::scope(
                            "pilot_selected_route_decision",
                            decide,
                        );
                        #[cfg(not(feature = "test-support"))]
                        let result = decide();
                        result
                    }
                    None => handoff.checked_route(self, &c, target, source, &held.owner),
                }
            })?;
        c.commit().map_err(|_| Error::storage())?;
        let lane = if use_projection {
            "sqlite_projected_routes"
        } else {
            "sqlite_legacy_routes"
        };
        tracing::debug!(target: "connect_store::native_handoff_planner", record=attempt.record_id(), lane,
            routes=permits.len() as u64, "SQLite handoff route selection completed");
        Ok(permits)
    }

    fn install_handoff_routes(
        &self,
        read: &crate::NativeHandoffRead,
        requests: Vec<NativeEstablishedRouteRequest>,
        handoff: &Arc<HandoffSeal>,
        mut route_facts: impl FnMut(
            &NativeMediaOrigin,
            Option<&NativeMediaOrigin>,
            &NativeMediaRead,
        ) -> Result<CheckedFacts>,
    ) -> Result<Vec<NativeEstablishedReplacementPermit>> {
        let mut seen = BTreeSet::new();
        let permits = requests
            .into_iter()
            .map(|request| {
                let target = request.target.as_ref();
                let source = request.source.as_deref();
                let held = read
                    .media(
                        target.connection_id(),
                        source.map(NativeMediaOrigin::connection_id),
                    )
                    .ok_or_else(Error::forbidden)?;
                if !held.current()
                    || !seen.insert((
                        target.connection_id().to_owned(),
                        source.map(|s| s.connection_id().to_owned()),
                        request.footprint.clone(),
                    ))
                {
                    return Err(Error::forbidden());
                }
                let facts = route_facts(target, source, held)?;
                if !self.authority_covers(held.interval(), &facts.scopes)
                    || facts.target.runtime_connection_id != held.target().runtime_connection_id
                    || facts.source.as_ref().map(|v| &v.runtime_connection_id)
                        != held.source().map(|v| &v.runtime_connection_id)
                {
                    return Err(Error::forbidden());
                }
                let seal = Seal {
                    captured: facts.captured,
                    target: target.clone(),
                    source: source.cloned(),
                    keys: facts.keys,
                    replacement: None,
                    private: None,
                    private_replacement: None,
                    private_return: None,
                    handoff: Some(handoff.clone()),
                }
                .selected(&request.footprint)?;
                let expires_at = seal.captured.expires_at;
                let route = self.build_established_route(seal.clone(), &held.owner)?;
                Ok(NativeEstablishedReplacementPermit {
                    route,
                    seal,
                    target: facts.target,
                    source: facts.source,
                    expires_at,
                    may_subscribe: facts.may_subscribe,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        if !read.current() {
            return Err(Error::forbidden());
        }
        Ok(permits)
    }
}
