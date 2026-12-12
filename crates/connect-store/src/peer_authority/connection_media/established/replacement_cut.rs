//! Seal candidate routes at the original physical-cut admission. The later
//! Ready writer settles history only. Service owns Core's one release boundary.
use super::*;
use crate::sip_established::SipCutSeal;
use std::collections::BTreeMap;

/// One selected physical route involving the exact replacement candidate.
pub struct NativeEstablishedRouteRequest {
    pub target: Arc<NativeMediaOrigin>,
    pub source: Option<Arc<NativeMediaOrigin>>,
    pub footprint: EstablishedRtpFootprint,
}

/// A Store route sealed for Service's private Core cut staging. The binding
/// must stay private until the Core publication that owns this exact cut.
pub struct NativeEstablishedReplacementPermit {
    pub(super) route: Arc<Route>,
    pub(super) seal: Arc<Seal>,
    pub(super) target: PeerConnectionProjection,
    pub(super) source: Option<PeerConnectionProjection>,
    pub(super) expires_at: i64,
    pub(super) may_subscribe: bool,
}
impl NativeEstablishedReplacementPermit {
    pub fn facts(&self) -> NativeEstablishedMediaFacts<'_> {
        NativeEstablishedMediaFacts {
            target: &self.target,
            source: self.source.as_ref(),
            expires_at: self.expires_at,
            may_subscribe: self.may_subscribe,
        }
    }
    pub fn into_binding<T: Send + Sync + 'static>(self, payload: T) -> NativeEstablishedMedia<T> {
        NativeEstablishedMedia::new(self.route, self.seal, payload, self.expires_at)
    }
}

type PairId = (String, Option<String>);
type CutRoute = (
    Arc<Seal>,
    PeerConnectionProjection,
    Option<PeerConnectionProjection>,
    bool,
);

pub(super) struct ReplacementRoute {
    pub(super) activation: Arc<NativeReplacementActivation>,
    pub(super) inherited: Option<InheritedHandoff>,
}

pub(super) struct InheritedHandoff {
    predecessor: String,
    handoff: Arc<handoff_cut::HandoffSeal>,
}

pub(crate) struct CutRoutes {
    activation: Arc<NativeReplacementActivation>,
    owner: std::sync::Weak<InstallationOwnership>,
    routes: BTreeMap<PairId, CutRoute>,
    deferred: BTreeSet<PairId>,
    sip: Vec<SipCutSeal>,
}
impl CutRoutes {
    pub(crate) fn is_empty(&self) -> bool {
        self.routes.is_empty()
    }

    pub(crate) fn capture(
        store: &Store,
        c: &Connection,
        held: &Arc<AuthorityGuardSet>,
        activation: Arc<NativeReplacementActivation>,
        scene: &crate::NativeReplacementSceneRead,
        sources: &[Arc<NativeMediaOrigin>],
        sip: &[crate::SipCutRequest],
    ) -> Result<Self> {
        let mut routes = BTreeMap::new();
        let mut deferred = BTreeSet::new();
        let candidate = activation.origin();
        let owner = &scene
            .existing(candidate.runtime_connection_id(), None)
            .ok_or_else(Error::forbidden)?
            .owner;
        let preparation = scene.media().source();
        let context = preparation.context();
        let inherited = match preparation.selection().source() {
            crate::NativeReplacementSourceOrigin::Native(old)
                if Some(old.connection_id())
                    == activation.original.request().connection_id.as_deref()
                    && old.connection_id() == context.source_connection_id
                    && old.runtime_connection_id() == context.source_runtime_connection_id
                    && old.generation() == context.source_generation =>
            {
                handoff_cut::HandoffSeal::settled(store, c, old, owner)?.map(|handoff| {
                    InheritedHandoff {
                        predecessor: old.connection_id().to_owned(),
                        handoff,
                    }
                })
            }
            crate::NativeReplacementSourceOrigin::Native(_) => return Err(Error::forbidden()),
            crate::NativeReplacementSourceOrigin::Telephone(_) => None,
        };
        let replacement = Arc::new(ReplacementRoute {
            activation: activation.clone(),
            inherited,
        });
        if owns_rtp_transport(&activation.target().endpoint_transport) {
            let old = &scene
                .media()
                .source()
                .context()
                .source_runtime_connection_id;
            let others = sources
                .iter()
                .filter(|source| source.runtime_connection_id() != old);
            for (target, source) in std::iter::once((candidate, None)).chain(
                others.flat_map(|other| [(candidate, Some(other)), (other, Some(candidate))]),
            ) {
                let key = (
                    target.runtime_connection_id().to_owned(),
                    source.map(|origin| origin.runtime_connection_id().to_owned()),
                );
                let Some(read) = scene.existing(&key.0, key.1.as_deref()) else {
                    continue;
                };
                if !owns_rtp_transport(&read.target().endpoint_transport)
                    || read
                        .source()
                        .is_some_and(|source| !owns_rtp_transport(&source.endpoint_transport))
                    || (source.is_some() && !read.permits_subscriptions())
                {
                    continue;
                }
                if source.is_some() {
                    let peer = if Arc::ptr_eq(target, candidate) {
                        read.source()
                    } else {
                        Some(read.target())
                    };
                    if peer.is_none_or(|view| {
                        if replacement.inherited.is_some() {
                            Rights::capture(&handoff_cut::HandoffSeal::public_projection(view))
                                .is_err()
                        } else {
                            Rights::capture(view).is_err()
                        }
                    }) {
                        continue;
                    }
                }
                let facts = match check_route(
                    store,
                    c,
                    &activation,
                    replacement.inherited.as_ref(),
                    target,
                    source.map(Arc::as_ref),
                    owner,
                ) {
                    Ok(facts) => facts,
                    // The earlier scene Read may include sources absent from
                    // the exact Core route selection. Keep their denial local.
                    Err(error)
                        if source.is_some()
                            && matches!(error.code.as_str(), "forbidden" | "unauthorized") =>
                    {
                        continue
                    }
                    Err(error)
                        if source.is_some()
                            && matches!(
                                error.code.as_str(),
                                "authority-busy"
                                    | "handoff-pending"
                                    | "not-ready"
                                    | "reconciliation-required"
                            ) =>
                    {
                        deferred.insert(key);
                        continue;
                    }
                    Err(error) => return Err(error),
                };
                let CheckedFacts {
                    captured,
                    target: view,
                    source: source_view,
                    scopes,
                    keys,
                    may_subscribe,
                } = facts;
                if !store.authority_covers(held, &scopes) {
                    return Err(Error::forbidden());
                }
                let seal = Arc::new(Seal {
                    captured,
                    target: target.as_ref().clone(),
                    source: source.map(|origin| origin.as_ref().clone()),
                    keys,
                    replacement: Some(replacement.clone()),
                    private: None,
                    private_replacement: None,
                    private_return: None,
                    handoff: None,
                });
                routes.insert(key, (seal, view, source_view, may_subscribe));
            }
        }
        let sip = sip
            .iter()
            .map(|request| SipCutSeal::capture(store, c, owner, held, activation.clone(), request))
            .collect::<Result<Vec<_>>>()?;
        Ok(Self {
            activation,
            owner: Arc::downgrade(owner),
            routes,
            deferred,
            sip,
        })
    }

    pub(crate) fn supports_sip_source(&self, runtime: &str) -> bool {
        self.sip
            .iter()
            .any(|seal| seal.request().phone.runtime_connection_id() == runtime)
    }

    pub(crate) fn permits_sip_pair(&self, target: &str, source: &str) -> bool {
        self.sip.iter().any(|seal| seal.permits(target, source))
    }

    pub(crate) fn stage_sip(
        &self,
        store: &Store,
        activation: &Arc<NativeReplacementActivation>,
        request: &crate::SipCutRequest,
    ) -> Result<crate::SipCutPermit> {
        self.sip
            .iter()
            .find(|seal| seal.matches(request, activation))
            .ok_or_else(Error::forbidden)?
            .stage(store)
    }

    pub(crate) fn stage(
        &self,
        store: &Store,
        activation: &Arc<NativeReplacementActivation>,
        requests: Vec<NativeEstablishedRouteRequest>,
    ) -> Result<Vec<NativeEstablishedReplacementPermit>> {
        if !Arc::ptr_eq(&self.activation, activation)
            || requests.len() > crate::media_authorization::MAX_PUBLICATIONS
        {
            return Err(Error::forbidden());
        }
        let owner = self
            .owner
            .upgrade()
            .filter(|owner| owner.current())
            .ok_or_else(Error::forbidden)?;
        let mut pairs = BTreeSet::new();
        requests
            .into_iter()
            .map(|request| {
                let key = (
                    request.target.runtime_connection_id().to_owned(),
                    request
                        .source
                        .as_ref()
                        .map(|source| source.runtime_connection_id().to_owned()),
                );
                let (seal, target, source, may_subscribe) =
                    self.routes.get(&key).ok_or_else(|| {
                        if self.deferred.contains(&key) {
                            Error::new(
                                "authority-busy",
                                "Selected replacement route authority is not current",
                            )
                        } else {
                            Error::forbidden()
                        }
                    })?;
                if !pairs.insert((key, request.footprint.clone()))
                    || !seal.names(&request.target, request.source.as_deref())
                {
                    return Err(Error::forbidden());
                }
                let seal = seal.selected(&request.footprint)?;
                let route = store.build_established_route(seal.clone(), &owner)?;
                Ok(NativeEstablishedReplacementPermit {
                    route,
                    expires_at: seal.captured.expires_at,
                    seal,
                    target: target.clone(),
                    source: source.clone(),
                    may_subscribe: *may_subscribe,
                })
            })
            .collect()
    }
}

pub(super) fn check_route(
    store: &Store,
    c: &Connection,
    activation: &NativeReplacementActivation,
    inherited: Option<&InheritedHandoff>,
    target: &NativeMediaOrigin,
    source: Option<&NativeMediaOrigin>,
    owner: &Arc<InstallationOwnership>,
) -> Result<CheckedFacts> {
    let candidate = activation.origin();
    let materialized: bool = crate::authority_facts::one(
        c,
        "SELECT EXISTS(SELECT 1 FROM connections WHERE id=?1)",
        rusqlite::params![candidate.connection_id()],
        |row| row.get(0),
    )?;
    if materialized {
        if let Some(inherited) = inherited {
            return inherited
                .handoff
                .checked_route(store, c, target, source, owner);
        }
        return Capture::checked(store, c, target, source, owner);
    }
    let canonical = |origin: &NativeMediaOrigin| {
        if Arc::ptr_eq(&origin.metadata, &candidate.metadata) {
            if let Some(inherited) = inherited {
                inherited.handoff.require_successor_role(c, origin)?;
            }
            pending_candidate(store, c, activation, owner)
        } else if let Some(inherited) = inherited {
            let (view, scopes, expiry, _) = inherited.handoff.physical(store, c, origin, owner)?;
            Ok((view, scopes, expiry))
        } else {
            ordinary_origin(store, c, origin)?;
            facts_for_with_runtime(store, c, origin, ReadPurpose::Media, Some(owner))
        }
    };
    let (target_view, mut scopes, mut expires_at) = canonical(target)?;
    if inherited.is_some() && source.is_none() && target_view.presence_role == "observer" {
        return Err(Error::forbidden());
    }
    let may_subscribe = subscription_permission(c, target)?;
    let source_view = if let Some(source) = source {
        if !may_subscribe
            || target.conversation_id() != source.conversation_id()
            || target.session_id() != source.session_id()
        {
            return Err(Error::forbidden());
        }
        let (view, source_scopes, until) = canonical(source)?;
        if let Some(inherited) = inherited {
            inherited.require_pair(store, c, candidate, target, source, owner)?;
            require_pair_recipient_ceilings(
                &subscription_actor(c, target)?,
                &subscription_actor(c, source)?,
                &target_view,
                &view,
            )?;
        } else {
            require_current_pair(store, c, target, source, &target_view, &view)?;
        }
        scopes.extend(source_scopes);
        expires_at = expires_at.min(until);
        Some(view)
    } else {
        None
    };
    let mut keys = BTreeSet::new();
    attach_keys(c, target, &target_view, &mut keys)?;
    if let Some((source, view)) = source.zip(source_view.as_ref()) {
        attach_keys(c, source, view, &mut keys)?;
    }
    Ok(CheckedFacts {
        captured: Capture {
            target: Rights::capture(&target_view)?,
            source: source_view.as_ref().map(Rights::capture).transpose()?,
            may_subscribe,
            expires_at,
        },
        target: target_view,
        source: source_view,
        scopes,
        keys,
        may_subscribe,
    })
}

impl InheritedHandoff {
    fn require_pair(
        &self,
        store: &Store,
        c: &Connection,
        candidate: &NativeMediaOrigin,
        target: &NativeMediaOrigin,
        source: &NativeMediaOrigin,
        owner: &Arc<InstallationOwnership>,
    ) -> Result<()> {
        let (retained, old_pair) = if Arc::ptr_eq(&target.metadata, &candidate.metadata) {
            (
                source,
                (self.predecessor.clone(), source.connection_id().to_owned()),
            )
        } else if Arc::ptr_eq(&source.metadata, &candidate.metadata) {
            (
                target,
                (target.connection_id().to_owned(), self.predecessor.clone()),
            )
        } else {
            return Err(Error::forbidden());
        };
        let (_, _, _, current) = self.handoff.physical(store, c, retained, owner)?;
        if !current.pairs.contains(&old_pair) {
            return Err(Error::forbidden());
        }
        Ok(())
    }
}

pub(super) fn pending_candidate(
    store: &Store,
    c: &Connection,
    activation: &NativeReplacementActivation,
    owner: &Arc<InstallationOwnership>,
) -> Result<(PeerConnectionProjection, Vec<AuthorityScope>, i64)> {
    let origin = activation.origin();
    check_original_runtime(origin, owner)?;
    let NativeMediaAdmission::Replacement {
        record,
        attempt,
        effect,
        runtime,
        connection,
        core,
        generation,
    } = &origin.attempt
    else {
        return Err(Error::forbidden());
    };
    // Exact durable Started owner or its original captured observation. Once
    // Core selects this generation, the temporary reservation clock cannot
    // stop it while the same operation's status or Ready recording is delayed.
    // A commit held in memory is read from its lock-free view, never a lock.
    let pending: bool = if let Some(step) = store.replacement_setup.commit_view(record) {
        !step.unknown
            && step.attempt == *attempt
            && step.effect == *effect
            && (step.observation.is_none()
                || step.movement().is_some_and(|(_, moved)| moved == *generation))
            && c.query_row(
                "SELECT EXISTS(SELECT 1 FROM native_replacements n JOIN operations o ON o.record_id=n.operation_record_id
                 WHERE n.operation_record_id=?1 AND n.runtime_epoch=?2 AND n.candidate_connection_id=?3
                   AND n.candidate_runtime_id=?4 AND o.state IN ('preparing','unknown','committing'))",
                params![record, runtime, connection, core],
                |row| row.get(0),
            ).map_err(|_| Error::storage())?
    } else {
        c.query_row(
        "SELECT EXISTS(SELECT 1 FROM native_replacements n JOIN operations o ON o.record_id=n.operation_record_id
         JOIN native_replacement_steps s ON s.operation_record_id=o.record_id AND s.phase='commit'
         JOIN operation_effects e ON e.id=s.effect_id AND e.operation_record_id=o.record_id
         WHERE n.operation_record_id=?1 AND n.runtime_epoch=?2 AND n.candidate_connection_id=?3
           AND n.candidate_runtime_id=?4 AND s.attempt_id=?5 AND s.effect_id=?6 AND s.started=1
           AND e.provider='native-replacement-commit' AND o.state IN ('preparing','unknown','committing')
           AND ((s.observation_json IS NULL AND e.state='submitting')
                OR (json_extract(s.observation_json,'$.movement.generation')=?7 AND e.state='confirmed')))",
        params![record, runtime, connection, core, attempt, effect, generation],
        |row| row.get(0),
    ).map_err(|_| Error::storage())?
    };
    if !pending || runtime != store.runtime_epoch() {
        return Err(Error::forbidden());
    }
    let (meta, key, mut scopes, expires_at) = checked(store, c, &origin.binding)?;
    if key.public_key != origin.public_key {
        return Err(Error::forbidden());
    }
    meta.actor.require("connection.offer")?;
    let recipients = crate::connection_control::intent_resources(c, &meta.actor, &origin.intent)?;
    if recipients
        .iter()
        .any(|id| !meta.actor.permits_recipient(id))
    {
        return Err(Error::forbidden());
    }
    let member =
        crate::audience::member(c, &meta.actor.identity_id, origin.conversation_id(), true)?;
    let session = crate::session_control::view(c, origin.conversation_id(), origin.session_id())?;
    if member.participant_id != origin.participant_id()
        || member.membership_epoch != origin.membership_epoch()
        || !matches!(session.state.as_str(), "accepted" | "ready" | "active")
    {
        return Err(Error::forbidden());
    }
    let fields: Option<(String, String, String, String)> = crate::authority_facts::row(
        c,
        "SELECT e.address,e.capabilities_json,cap.capabilities_json,sp.role
         FROM endpoints e JOIN session_participants sp ON sp.session_id=?1
          AND sp.participant_id=?2 AND sp.membership_epoch=?3 AND sp.state='present'
         JOIN session_presence_capabilities cap ON cap.session_id=sp.session_id
          AND cap.participant_id=sp.participant_id AND cap.membership_epoch=sp.membership_epoch
         WHERE e.id=?4 AND e.device_id=?5 AND e.identity_id=?6
          AND e.verification_state='verified' AND e.transport=?7",
        params![
            origin.session_id(),
            origin.participant_id(),
            origin.membership_epoch(),
            origin.endpoint_id,
            origin.binding.device.id,
            meta.actor.identity_id,
            activation.target().endpoint_transport.as_str()
        ],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
    )?;
    let (address, endpoint_capabilities, accepted, role) = fields.ok_or_else(Error::forbidden)?;
    let mut view = activation.target().clone();
    view.session.actor = member;
    view.session.session = session;
    view.endpoint_address = address;
    view.endpoint_capabilities =
        serde_json::from_str(&endpoint_capabilities).map_err(|_| Error::storage())?;
    view.accepted_capabilities = serde_json::from_str(&accepted).map_err(|_| Error::storage())?;
    view.presence_role = role;
    view.offer = origin.intent.offer.clone();
    view.connection.state = "ready".into();
    view.connection.revision = 1;
    view.publication_suspended = false;
    scopes.extend(crate::authority_admission::conversation_scopes(
        c,
        origin.conversation_id(),
        AuthorityMode::Read,
    )?);
    scopes.push(AuthorityScope::connection(
        origin.connection_id(),
        AuthorityMode::Read,
    )?);
    Ok((view, scopes, expires_at.min(origin.expires_at)))
}
