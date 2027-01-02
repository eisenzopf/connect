//! Installed private duplex audio tied to the actual Core audience cut.
use super::*;
use crate::canonical_media::consultation::{AudienceInvocation, AudienceRead};
use connect_store::{NativeConsultationRead, NativePrivateConsultationSeal, NativeReturnRead};
use rvoip_core::staged_streams::{audience::AudioAudiencePlan, PrivateAudioPublication};

mod credential_refresh;
mod movement;
mod registry;
pub(in crate::canonical_media) use movement::PrivateMove;
mod sip;

type Pair = (ConnectionId, Option<ConnectionId>);
pub(in crate::canonical_media) type Restoration = Arc<ArcSwapOption<Exit>>;
pub(in crate::canonical_media) type Groups = registry::Registry<PrivateGroup>;

#[derive(Clone)]
enum Physical {
    Signed(Arc<credential_refresh::SignedMember>),
    InitialSip(Weak<crate::initial_telephone::policy::Leg>),
    EstablishedSip(Weak<crate::telephone_replacement::media::Policy>),
    /// A phone that the running Session moved a call to.
    InstalledSip(Weak<owner_telephone::line::Line>),
}

#[derive(Clone)]
struct Member {
    physical: Physical,
    retired: Arc<AtomicBool>,
}

impl Member {
    fn new(connection: &Arc<Connection>) -> Self {
        Self {
            physical: Physical::Signed(Arc::new(credential_refresh::SignedMember::new(connection))),
            retired: connection.private_audio_retired.clone(),
        }
    }

    fn native(&self) -> Option<Arc<Connection>> {
        match &self.physical {
            Physical::Signed(connection) => connection.selected(),
            _ => None,
        }
    }

    fn registered(&self, policy: &Policy, id: &ConnectionId) -> bool {
        match &self.physical {
            Physical::Signed(connection) => connection.registered(policy, id),
            Physical::InitialSip(leg) => policy
                .initial_target(id)
                .ok()
                .flatten()
                .is_some_and(|live| leg.ptr_eq(&Arc::downgrade(&live))),
            Physical::EstablishedSip(leg) => policy
                .telephone_target(id)
                .ok()
                .flatten()
                .is_some_and(|live| leg.ptr_eq(&Arc::downgrade(&live))),
            Physical::InstalledSip(line) => matches!(
                policy.staged_targets.active(id),
                Ok(Some(owner_targets::Active::Telephone(live)))
                    if line.ptr_eq(&Arc::downgrade(&live))
            ),
        }
    }

    fn validate(
        &self,
        policy: &Policy,
        scope: &MediaScope<'_>,
        transport: Transport,
    ) -> ControlResult<()> {
        match &self.physical {
            Physical::Signed(connection) => {
                let connection = connection.selected().ok_or(StreamControlError::Authority)?;
                policy.scope(scope, connection.as_ref())
            }
            Physical::InitialSip(leg) if transport == Transport::Sip && leg.strong_count() > 0 => {
                Ok(())
            }
            Physical::EstablishedSip(leg)
                if transport == Transport::Sip && leg.strong_count() > 0 =>
            {
                Ok(())
            }
            Physical::InstalledSip(line) if transport == Transport::Sip => line
                .upgrade()
                .filter(|line| line.published_present())
                .map(drop)
                .ok_or(StreamControlError::Authority),
            _ => Err(StreamControlError::Authority),
        }
    }
}

#[derive(Clone)]
enum PrivateRoute {
    Signed(Route),
    Sip(sip::Route),
    Credentials(Arc<Vec<PrivateRoute>>),
}

impl PrivateRoute {
    #[cfg(feature = "test-support")]
    fn epoch_observation_for_test(&self) -> serde_json::Value {
        match self {
            Self::Signed(route) => serde_json::json!({
                "kind": "native",
                "store_current": route.lease.epoch.store.current(),
                "store_terminal": route.authority.is_terminal(),
                "lease_current": route.lease.epoch.current(),
                "lease_expires_at": route.lease.expires_at.timestamp(),
                "port_retired": route.selection.is_retired(),
                "live": route.lease.epoch.live(),
                "visible": route.lease.epoch.visible(),
            }),
            Self::Sip(route) => route.packet.epoch_observation_for_test(),
            Self::Credentials(routes) => serde_json::json!({
                "kind": "credential-alternatives",
                "routes": routes.iter().map(Self::epoch_observation_for_test).collect::<Vec<_>>(),
            }),
        }
    }

    fn ready(&self) -> bool {
        match self {
            Self::Signed(route) => {
                route.authority.selected_binding().is_ok() && !route.selection.is_retired()
            }
            Self::Sip(route) => route.packet.ready(),
            Self::Credentials(routes) => routes.iter().any(Self::ready),
        }
    }

    fn retire(&self) {
        match self {
            Self::Signed(route) => route.authority.retire(),
            Self::Sip(route) => route.packet.retire(),
            Self::Credentials(routes) => routes.iter().for_each(Self::retire),
        }
    }

    fn port_retired(&self) -> bool {
        match self {
            Self::Signed(route) => route.selection.is_retired(),
            Self::Sip(route) => route.packet.port_retired(),
            Self::Credentials(routes) => routes.iter().all(Self::port_retired),
        }
    }

    fn is_terminal(&self) -> bool {
        match self {
            Self::Signed(route) => route.authority.is_terminal(),
            Self::Sip(route) => route.packet.is_terminal(),
            Self::Credentials(routes) => routes.iter().all(Self::is_terminal),
        }
    }
}

pub(in crate::canonical_media) struct Exit {
    signal: PeerCutPublication,
    retained: BTreeSet<ConnectionId>,
}

impl Exit {
    pub(in crate::canonical_media) fn published(&self) -> bool {
        self.signal.is_published()
    }
}

pub(in crate::canonical_media) struct PrivateGroup {
    record: String,
    primary: ConnectionId,
    members: BTreeMap<ConnectionId, Member>,
    cut: Arc<CutVisibility>,
    restoration: Restoration,
    routes: Published<BTreeMap<Pair, PrivateRoute>>,
    previous: std::sync::OnceLock<Arc<BTreeMap<Pair, PrivateRoute>>>,
    seal: Arc<NativePrivateConsultationSeal>,
    successor: bool,
    alive: Arc<AtomicBool>,
}

impl registry::Registration for PrivateGroup {
    fn record(&self) -> &str {
        &self.record
    }
    fn members(&self) -> impl Iterator<Item = &ConnectionId> {
        self.members.keys()
    }
    fn staged(&self) -> bool {
        self.cut.staged.load(Ordering::Acquire)
    }
    fn selected(&self) -> bool {
        PrivateGroup::selected(self)
    }
}

impl PrivateGroup {
    fn restored(&self) -> bool {
        self.restoration
            .load()
            .as_ref()
            .is_some_and(|exit| exit.published())
    }

    fn excludes_after_exit(&self, id: &ConnectionId) -> bool {
        self.restoration
            .load()
            .as_ref()
            .is_some_and(|exit| exit.published() && !exit.retained.contains(id))
    }

    fn retire(&self) {
        self.alive.store(false, Ordering::Release);
        if let Ok(routes) = self.routes.snapshot() {
            for route in routes.values() {
                route.retire();
            }
        }
        if let Some(previous) = self.previous.get() {
            for route in previous.values() {
                route.retire();
            }
        }
    }

    fn selected(&self) -> bool {
        self.cut.publication.is_published() && !self.restored()
    }

    fn admit(
        &self,
        scope: &MediaScope<'_>,
        source: Option<&MediaSource>,
        transport: Transport,
        binding: &ReadyMediaBinding,
    ) -> ControlResult<Arc<dyn MediaAuthorityLease + Sync>> {
        let routes = self.routes.snapshot().map_err(denied)?;
        let route = routes
            .iter()
            .find_map(|((receiver, publisher), route)| {
                (receiver == scope.connection
                    && publisher.as_ref() == source.map(|source| &source.connection))
                .then_some(route)
            })
            .ok_or(StreamControlError::Authority)?;
        credential_refresh::admit(route, scope, source, transport, binding)
    }
}

enum Stage {
    Start {
        policy: crate::back_reference::BackRef<Policy>,
    },
    Exit {
        policy: crate::back_reference::BackRef<Policy>,
        exit: Arc<Exit>,
    },
}

struct Staged {
    group: Arc<PrivateGroup>,
    stage: Stage,
    /// The Store closed the call's audience for the start of a consultation
    /// before Core got this stage. It stays closed unless Core certainly
    /// published nothing.
    closed: Option<connect_store::PublicAudienceClosed>,
}

impl PrivateAudioPublication for Staged {
    fn publication(&self) -> PeerCutPublication {
        match &self.stage {
            Stage::Start { .. } => self.group.cut.publication.clone(),
            Stage::Exit { exit, .. } => exit.signal.clone(),
        }
    }

    fn current(&self) -> bool {
        match &self.stage {
            Stage::Start { .. } => self
                .group
                .routes
                .snapshot()
                .is_ok_and(|routes| routes.values().all(PrivateRoute::ready)),
            // Returning from a stopped private pair remains safe if the
            // original return owns the actual scene. Its use is rechecked by Core.
            Stage::Exit { .. } => {
                self.group.cut.publication.is_published() && !self.group.restored()
            }
        }
    }
}

impl Drop for Staged {
    fn drop(&mut self) {
        match &self.stage {
            Stage::Start { policy } if !self.group.cut.publication.is_published() => {
                self.group.cut.staged.store(false, Ordering::Release);
                // Core's own bit says that it published nothing, so the call
                // is as it was and its people may hear each other again.
                if let Some(closed) = &self.closed {
                    closed.nothing_published();
                }
                if let Some(policy) = policy.upgrade() {
                    policy.remove_private_group(&self.group);
                }
            }
            Stage::Exit { policy, exit } if exit.published() => {
                // Publish rejection for excluded physical incarnations before
                // removing both aliases of the private route. In-flight
                // packet readers holding the old group see the same Core bit.
                for (id, member) in &self.group.members {
                    if !exit.retained.contains(id) {
                        member.retired.store(true, Ordering::Release);
                    }
                }
                self.group.retire();
                if let Some(policy) = policy.upgrade() {
                    policy.remove_private_group(&self.group);
                }
            }
            Stage::Exit { exit, .. } => {
                self.group.restoration.rcu(|current| {
                    current
                        .as_ref()
                        .filter(|value| !Arc::ptr_eq(value, exit))
                        .cloned()
                });
            }
            Stage::Start { .. } => {}
        }
    }
}

pub(in crate::canonical_media) struct Reselection {
    next: Staged,
    previous: Staged,
}

impl PrivateAudioPublication for Reselection {
    fn publication(&self) -> PeerCutPublication {
        self.next.publication()
    }

    fn current(&self) -> bool {
        self.next.current() && self.previous.current()
    }
}

struct Restored {
    cut: NativeQuicCut,
    previous: Staged,
}

impl PrivateAudioPublication for Restored {
    fn publication(&self) -> PeerCutPublication {
        self.cut.publication()
    }

    fn current(&self) -> bool {
        self.cut.is_current() && self.previous.current()
    }
}

impl Policy {
    fn remove_private_group(&self, group: &Arc<PrivateGroup>) {
        self.private_rtp.remove(group);
    }

    pub(in crate::canonical_media) fn needs_restored_rtp(
        &self,
        held: &(dyn Any + Send + Sync),
    ) -> ControlResult<bool> {
        let Some(invocation) = held.downcast_ref::<AudienceInvocation>() else {
            return Ok(false);
        };
        let AudienceRead::Return(read) = &invocation.read else {
            return Ok(false);
        };
        Ok(self
            .private_group(read.consultation_record_id())?
            .is_some_and(|group| group.successor))
    }

    pub(in crate::canonical_media) fn stage_restored_rtp(
        &self,
        plan: &AudioAudiencePlan,
        edges: &[SelectedRtpEdge],
        publishers: &[SelectedRtpPort],
        held: &(dyn Any + Send + Sync),
    ) -> ControlResult<Option<Box<dyn PrivateAudioPublication>>> {
        let Some(invocation) = held.downcast_ref::<AudienceInvocation>() else {
            return Ok(None);
        };
        let AudienceRead::Return(read) = &invocation.read else {
            return Ok(None);
        };
        if !std::ptr::eq(self, Arc::as_ptr(&invocation.policy))
            || !invocation.plan.same_intent(plan)
            || !read.current()
            || invocation.cancel.is_cancelled()
        {
            return Err(StreamControlError::Authority);
        }
        let Some(group) = self.private_group(read.consultation_record_id())? else {
            return Ok(None);
        };
        if !group.successor {
            return self.stage_private_rtp(plan, edges, held);
        }
        let Some(current_primary) = group.members.get(&group.primary).and_then(Member::native)
        else {
            // A return can still close a private group whose original primary
            // has already departed. There is no successor Port to grant.
            return self.stage_private_rtp(plan, edges, held);
        };
        let signal = PeerCutPublication::default();
        let cut = self
            .stage_remapped_public_audio(
                &group,
                &current_primary,
                read,
                edges,
                publishers,
                signal.clone(),
            )
            .map_err(packet_authority_error)?;
        let retained = BTreeSet::from([group.primary.clone()]);
        let previous = invocation
            .policy
            .stage_private_exit(group, retained, signal)?;
        Ok(Some(Box::new(Restored { cut, previous })))
    }

    fn stage_remapped_public_audio(
        &self,
        group: &PrivateGroup,
        primary: &Arc<Connection>,
        read: &NativeReturnRead,
        edges: &[SelectedRtpEdge],
        publishers: &[SelectedRtpPort],
        publication: PeerCutPublication,
    ) -> connect_protocol::Result<NativeQuicCut> {
        let mut cut = NativeQuicCut {
            visibility: Arc::new(CutVisibility {
                publication,
                staged: AtomicBool::new(true),
            }),
            routes: Vec::new(),
            sip: Vec::new(),
        };
        let mut selections = Vec::new();
        for publisher in publishers
            .iter()
            .filter(|port| port.connection == group.primary)
        {
            selections.push((
                primary.clone(),
                None,
                RtpRouteSelection::Publish(vec![publisher.clone()]),
            ));
        }
        for edge in edges {
            let target = &edge.target.connection;
            let source = &edge.source.connection;
            if (target != &group.primary && source != &group.primary)
                || (target != &group.primary && group.members.contains_key(target))
                || (source != &group.primary && group.members.contains_key(source))
            {
                continue;
            }
            let target_entry = self.entry(target).map_err(established_preparation_error)?;
            let source_entry = self.entry(source).map_err(established_preparation_error)?;
            selections.push((
                target_entry,
                Some(source_entry),
                RtpRouteSelection::Receive(vec![edge.clone()]),
            ));
        }
        let has_publisher = selections
            .iter()
            .any(|(_, _, selection)| matches!(selection, RtpRouteSelection::Publish(_)));
        if !has_publisher {
            let retired = group
                .routes
                .snapshot()
                .is_ok_and(|routes| routes.values().all(PrivateRoute::port_retired));
            return if selections.is_empty() && retired {
                Ok(cut)
            } else {
                Err(connect_protocol::Error::forbidden())
            };
        }
        let requests = selections
            .iter()
            .map(|(target, source, selection)| {
                Ok(NativeEstablishedRouteRequest {
                    target: target.origin.clone(),
                    source: source.as_ref().map(|entry| entry.origin.clone()),
                    footprint: selection.footprint()?,
                })
            })
            .collect::<connect_protocol::Result<_>>()?;
        let permits = self.store.stage_native_private_return_rtp(read, requests)?;
        for ((target, source, selection), permit) in selections.into_iter().zip(permits) {
            let state = target
                .established_quic
                .as_ref()
                .ok_or_else(connect_protocol::Error::forbidden)?;
            let source = source
                .as_ref()
                .map(|entry| {
                    entry
                        .established_quic
                        .as_ref()
                        .map(|state| (entry.as_ref(), state))
                        .ok_or_else(connect_protocol::Error::forbidden)
                })
                .transpose()?;
            let ports = selection
                .ports(false)
                .into_iter()
                .map(|port| port.binding.transport_id.clone())
                .collect::<BTreeSet<_>>();
            let payload = state.prepare(&target, source, &permit.facts(), selection)?;
            let route = state.bind(
                permit.into_binding(payload),
                source.map(|(_, state)| state),
                Some(cut.visibility.clone()),
            )?;
            let source = source
                .map(|(entry, _)| ConnectionId::from_string(entry.origin.runtime_connection_id()));
            cut.routes.push(StagedRoute {
                target: Arc::downgrade(&target).into(),
                source: source.clone(),
                ports: ports.clone(),
                route: route.clone(),
            });
            for port in ports {
                if !state.publish_selected(source.as_ref(), &port, &route)? {
                    return Err(connect_protocol::Error::forbidden());
                }
            }
        }
        let state = primary
            .established_quic
            .as_ref()
            .ok_or_else(connect_protocol::Error::forbidden)?;
        if state.is_ordinary() {
            return Err(connect_protocol::Error::forbidden());
        }
        state.replacement_cut.store(Some(cut.visibility.clone()));
        Ok(cut)
    }

    pub(in crate::canonical_media) fn stage_private_rtp(
        &self,
        plan: &AudioAudiencePlan,
        edges: &[SelectedRtpEdge],
        held: &(dyn Any + Send + Sync),
    ) -> ControlResult<Option<Box<dyn PrivateAudioPublication>>> {
        let Some(invocation) = held.downcast_ref::<AudienceInvocation>() else {
            return Ok(None);
        };
        if !std::ptr::eq(self, Arc::as_ptr(&invocation.policy))
            || !invocation.plan.same_intent(plan)
            || !invocation.read.current()
            || invocation.cancel.is_cancelled()
        {
            return Err(StreamControlError::Authority);
        }
        let stage = match &invocation.read {
            AudienceRead::Consult(read, seal) => {
                self.stage_private_start(invocation, edges, read, seal)?
            }
            AudienceRead::Return(read) => {
                match invocation
                    .policy
                    .stage_private_restore(read.consultation_record_id())?
                {
                    Some(stage) => stage,
                    None => return Ok(None),
                }
            }
            AudienceRead::Handoff(_) => return Ok(None),
        };
        Ok(Some(Box::new(stage)))
    }

    fn stage_private_start(
        &self,
        invocation: &AudienceInvocation,
        edges: &[SelectedRtpEdge],
        read: &NativeConsultationRead,
        seal: &Arc<NativePrivateConsultationSeal>,
    ) -> ControlResult<Staged> {
        if edges.len() != 2 {
            return Err(StreamControlError::Authority);
        }
        let cut = Arc::new(CutVisibility {
            publication: PeerCutPublication::default(),
            staged: AtomicBool::new(true),
        });
        let restoration = Arc::new(ArcSwapOption::empty());
        let alive = Arc::new(AtomicBool::new(true));
        let refused = |route: &'static str, error: connect_protocol::Error| {
            tracing::debug!(target: "connect_service::canonical_consultation",
                original = %read.origin().record_id(), route, reason = %error.code,
                "Private route preparation refused before publication");
            packet_authority_error(error)
        };
        let (routes, members, primary) = if edges.iter().any(|edge| {
            edge.target.transport == Transport::Sip || edge.source.transport == Transport::Sip
        }) {
            sip::stage_mixed_routes(self, read, seal, edges, &alive, &cut, &restoration)?
        } else {
            let mut routes = BTreeMap::new();
            let mut members = BTreeMap::new();
            let mut primary = None;
            for edge in edges {
                let target = self.entry(&edge.target.connection)?;
                let source = self.entry(&edge.source.connection)?;
                if target.has_ordinary_established_rtp() {
                    if primary.replace(edge.target.connection.clone()).is_some() {
                        return Err(StreamControlError::Authority);
                    }
                }
                if members
                    .insert(edge.target.connection.clone(), Member::new(&target))
                    .is_some()
                    || edge.target.connection == edge.source.connection
                {
                    return Err(StreamControlError::Authority);
                }
                let route = build_private_route(
                    &self.store,
                    Some(read),
                    seal,
                    &target,
                    Some(&source),
                    RtpRouteSelection::Receive(vec![edge.clone()]),
                    &alive,
                    &cut,
                    &restoration,
                )
                .map_err(|error| refused("receive", error))?;
                routes.insert(
                    (
                        edge.target.connection.clone(),
                        Some(edge.source.connection.clone()),
                    ),
                    PrivateRoute::Signed(route),
                );
                let unary = build_private_route(
                    &self.store,
                    Some(read),
                    seal,
                    &source,
                    None,
                    RtpRouteSelection::Publish(vec![edge.source.clone()]),
                    &alive,
                    &cut,
                    &restoration,
                )
                .map_err(|error| refused("publish", error))?;
                routes.insert(
                    (edge.source.connection.clone(), None),
                    PrivateRoute::Signed(unary),
                );
            }
            let primary = primary.ok_or(StreamControlError::Authority)?;
            if edges
                .iter()
                .any(|edge| !members.contains_key(&edge.source.connection))
                || routes.len() != 4
            {
                return Err(StreamControlError::Authority);
            }
            (routes, members, primary)
        };
        let group = PrivateGroup {
            record: seal.record_id().into(),
            primary,
            members,
            cut,
            restoration,
            routes: Published::new(routes),
            previous: std::sync::OnceLock::new(),
            seal: seal.clone(),
            successor: false,
            alive,
        };
        // Fail closed, in this order: the Store closes the call to everybody
        // but the consulted person before Core gets anything to publish. If
        // that is refused, nothing is staged and Core publishes nothing. If
        // anything fails after it, the call stays closed unless Core's own
        // bit says that nothing was published (`Drop for Staged`).
        let closed = seal
            .close_public_audience()
            .map_err(|error| refused("close", error))?;
        let staged = invocation.policy.register_private_group(group, None, || {
            !invocation.cancel.is_cancelled() && read.current()
        });
        match staged {
            Ok(mut staged) => {
                staged.closed = Some(closed);
                Ok(staged)
            }
            Err(error) => {
                // Core never saw a stage.
                closed.nothing_published();
                Err(error)
            }
        }
    }

    fn register_private_group(
        self: &Arc<Self>,
        group: PrivateGroup,
        predecessor: Option<&Arc<PrivateGroup>>,
        current: impl Fn() -> bool,
    ) -> ControlResult<Staged> {
        let group = Arc::new(group);
        self.private_rtp.register(&group, predecessor, current)?;
        Ok(Staged {
            group,
            stage: Stage::Start {
                policy: Arc::downgrade(self).into(),
            },
            closed: None,
        })
    }

    pub(crate) fn stage_private_device_replacement(
        self: &Arc<Self>,
        parent: &str,
        candidate: &Arc<Connection>,
        entries: &BTreeMap<ConnectionId, Arc<Connection>>,
        edges: &[SelectedRtpEdge],
        attempt: &NativeReplacementCommitAttempt,
        read: &NativeReplacementSceneRead,
    ) -> connect_protocol::Result<Option<Box<dyn PrivateAudioPublication>>> {
        let previous = self
            .private_group(parent)
            .map_err(established_preparation_error)?;
        let Some(previous) = previous else {
            return Ok(None);
        };
        let scene = read.media().source().context();
        let old = ConnectionId::from_string(scene.source_runtime_connection_id.clone());
        let retained = ConnectionId::from_string(scene.retained_runtime_connection_id.clone());
        let successor =
            ConnectionId::from_string(candidate.origin.runtime_connection_id().to_owned());
        if previous.primary != old
            || !previous.members.contains_key(&retained)
            || previous.members.contains_key(&successor)
        {
            return Err(connect_protocol::Error::forbidden());
        }
        let retained_entry = entries
            .get(&retained)
            .ok_or_else(connect_protocol::Error::forbidden)?;
        if !previous
            .members
            .get(&retained)
            .and_then(Member::native)
            .is_some_and(|original| Arc::ptr_eq(&original, retained_entry))
        {
            return Err(connect_protocol::Error::forbidden());
        }
        let members = BTreeMap::from([
            (successor.clone(), Member::new(candidate)),
            (retained.clone(), Member::new(retained_entry)),
        ]);
        let mut selected = BTreeMap::new();
        for edge in edges {
            if edge.target.binding.negotiated.requested.medium != Medium::Audio
                || edge.source.binding.negotiated.requested.medium != Medium::Audio
                || !members.contains_key(&edge.target.connection)
                || !members.contains_key(&edge.source.connection)
                || edge.target.connection == edge.source.connection
            {
                continue;
            }
            let pair = (
                edge.target.connection.clone(),
                Some(edge.source.connection.clone()),
            );
            if selected
                .insert(pair, RtpRouteSelection::Receive(vec![edge.clone()]))
                .is_some()
                || selected
                    .insert(
                        (edge.source.connection.clone(), None),
                        RtpRouteSelection::Publish(vec![edge.source.clone()]),
                    )
                    .is_some()
            {
                return Err(connect_protocol::Error::forbidden());
            }
        }
        if selected.len() != 4 {
            return Err(connect_protocol::Error::forbidden());
        }
        let connection = |id: &ConnectionId| {
            if id == &successor {
                candidate
            } else {
                retained_entry
            }
        };
        let requests = selected
            .iter()
            .map(|((target, source), selection)| {
                Ok(NativeEstablishedRouteRequest {
                    target: connection(target).origin.clone(),
                    source: source
                        .as_ref()
                        .map(|source| connection(source).origin.clone()),
                    footprint: selection.footprint()?,
                })
            })
            .collect::<connect_protocol::Result<Vec<_>>>()?;
        let permits = self.store.stage_native_private_replacement_rtp(
            attempt,
            read,
            previous.seal.clone(),
            requests,
        )?;
        let cut = Arc::new(CutVisibility {
            publication: PeerCutPublication::default(),
            staged: AtomicBool::new(true),
        });
        let restoration = Arc::new(ArcSwapOption::empty());
        let alive = Arc::new(AtomicBool::new(true));
        let mut routes = BTreeMap::new();
        for (((target, source), selection), permit) in selected.into_iter().zip(permits) {
            let payload = private_payload(
                connection(&target),
                source.as_ref().map(|id| connection(id).as_ref()),
                selection,
                &permit.facts(),
            )?;
            let route = private_route(permit.into_binding(payload), &alive, &cut, &restoration)?;
            routes.insert((target, source), PrivateRoute::Signed(route));
        }
        let previous_exit = self
            .stage_private_exit(
                previous.clone(),
                BTreeSet::from([retained]),
                cut.publication.clone(),
            )
            .map_err(established_preparation_error)?;
        let next = self
            .register_private_group(
                PrivateGroup {
                    record: parent.into(),
                    primary: successor,
                    members,
                    cut,
                    restoration,
                    routes: Published::new(routes),
                    previous: std::sync::OnceLock::new(),
                    seal: previous.seal.clone(),
                    successor: true,
                    alive,
                },
                Some(&previous),
                || read.current(),
            )
            .map_err(established_preparation_error)?;
        Ok(Some(Box::new(Reselection {
            next,
            previous: previous_exit,
        })))
    }

    pub(crate) fn promote_active_private_routes(
        &self,
        record: &str,
    ) -> connect_protocol::Result<()> {
        let groups = self.private_rtp.snapshot();
        let Some(group) = groups.for_record(record).find(|group| group.selected()) else {
            return Ok(());
        };
        if group.successor || group.previous.get().is_some() {
            return Ok(());
        }
        let old = group
            .routes
            .snapshot()
            .map_err(|_| connect_protocol::Error::storage())?;
        let mut routes = BTreeMap::new();
        for ((target, source), route) in old.iter() {
            let renewed = match route {
                PrivateRoute::Signed(route) => {
                    let target = self.entry(target).map_err(established_preparation_error)?;
                    let source = source
                        .as_ref()
                        .map(|source| self.entry(source))
                        .transpose()
                        .map_err(established_preparation_error)?;
                    PrivateRoute::Signed(build_private_route(
                        &self.store,
                        None,
                        &group.seal,
                        &target,
                        source.as_deref(),
                        route.selection.as_ref().clone(),
                        &group.alive,
                        &group.cut,
                        &group.restoration,
                    )?)
                }
                PrivateRoute::Sip(route) => {
                    PrivateRoute::Sip(route.renew(&self.store, &group.seal)?)
                }
                PrivateRoute::Credentials(_) => route.clone(),
            };
            routes.insert((target.clone(), source.clone()), renewed);
        }
        if !group.selected() || !group.alive.load(Ordering::Acquire) {
            return Ok(());
        }
        let mut publication = group
            .routes
            .try_lock()
            .map_err(metadata_contention)
            .map_err(established_preparation_error)?;
        // The physical Ports and selected rights are unchanged. Preserve
        // original queued packet epochs through their existing horizon.
        if group.previous.set(old).is_ok() {
            *publication = routes;
        }
        Ok(())
    }

    /// This connection is entering or holds a private consultation. A
    /// returned or cancelled one no longer counts.
    pub(in crate::canonical_media) fn in_private_audio(&self, id: &ConnectionId) -> bool {
        use registry::Registration;
        self.private_rtp.snapshot().get(id).is_some_and(|groups| {
            groups
                .iter()
                .any(|group| group.staged() && !group.restored())
        })
    }

    /// Register a real private group that never reached its Core cut. Its
    /// detached seal and empty routes cannot admit a packet.
    #[cfg(feature = "test-support")]
    pub(in crate::canonical_media) fn consult_for_test(
        self: &Arc<Self>,
        pair: [&Arc<Connection>; 2],
    ) -> ControlResult<Box<dyn Any + Send>> {
        let id = |c: &Connection| ConnectionId::from_string(c.origin.runtime_connection_id());
        let staged = self.register_private_group(
            PrivateGroup {
                record: "private-for-test".into(),
                primary: id(pair[0]),
                members: pair.map(|c| (id(c), Member::new(c))).into(),
                cut: Arc::new(CutVisibility {
                    publication: PeerCutPublication::default(),
                    staged: AtomicBool::new(true),
                }),
                restoration: Arc::new(ArcSwapOption::empty()),
                routes: Published::new(BTreeMap::new()),
                previous: std::sync::OnceLock::new(),
                seal: Arc::new(NativePrivateConsultationSeal::detached_for_test(
                    "private-for-test",
                )),
                successor: false,
                alive: Arc::new(AtomicBool::new(true)),
            },
            None,
            || true,
        )?;
        Ok(Box::new(staged))
    }

    pub(crate) fn published_private_replacement(&self, id: &ConnectionId) -> Option<bool> {
        let groups = self.private_rtp.snapshot();
        let group = groups
            .get(id)?
            .iter()
            .find(|group| group.successor && group.selected() && &group.primary == id)?;
        Some(
            group.alive.load(Ordering::Acquire)
                && group
                    .routes
                    .snapshot()
                    .is_ok_and(|routes| routes.values().all(|route| !route.is_terminal())),
        )
    }

    fn private_group(&self, record: &str) -> ControlResult<Option<Arc<PrivateGroup>>> {
        Ok(self
            .private_rtp
            .snapshot()
            .for_record(record)
            .find(|group| group.selected())
            .cloned())
    }

    fn stage_private_restore(self: &Arc<Self>, record: &str) -> ControlResult<Option<Staged>> {
        let Some(group) = self.private_group(record)? else {
            return Ok(None);
        };
        let retained = BTreeSet::from([group.primary.clone()]);
        self.stage_private_exit(group, retained, PeerCutPublication::default())
            .map(Some)
    }

    pub(crate) fn stage_private_handoff_exit(
        self: &Arc<Self>,
        invocation: &crate::canonical_media::handoff::HandoffInvocation,
    ) -> ControlResult<Option<Box<dyn PrivateAudioPublication>>> {
        let context = invocation.read.context();
        let Some(record) = context.consultation_record_id.as_deref() else {
            return Ok(None);
        };
        let Some(group) = self.private_group(record)? else {
            return Ok(None);
        };
        let request = invocation.plan.media().request();
        if !Arc::ptr_eq(self, &invocation.policy)
            || !invocation.read.current()
            || invocation.cancel.is_cancelled()
            || request.operation_id != context.operation_record_id
            || Some(self.entry(&request.old)?.origin.connection_id())
                != context.source_connection_id.as_deref()
            || Some(self.entry(&request.admitted)?.origin.connection_id())
                != context.target_connection_id.as_deref()
            || self.scene_connection_id(&request.retained)? != context.retained_connection_id
        {
            return Err(StreamControlError::Authority);
        }
        // The authenticated final scene can select a separately prepared
        // successor. None of the former private-only connections inherit a
        // new public role by membership or participant ID alone.
        let mut retained = BTreeSet::from([request.admitted.clone(), request.retained.clone()]);
        if matches!(
            request.old_disposition,
            rvoip_core::staged_streams::handoff::OldHandoffDisposition::Observer
        ) {
            retained.insert(request.old.clone());
        }
        Ok(Some(Box::new(self.stage_private_exit(
            group,
            retained,
            PeerCutPublication::default(),
        )?)))
    }

    fn stage_private_exit(
        self: &Arc<Self>,
        group: Arc<PrivateGroup>,
        retained: BTreeSet<ConnectionId>,
        signal: PeerCutPublication,
    ) -> ControlResult<Staged> {
        let exit = Arc::new(Exit { signal, retained });
        let original = group
            .restoration
            .compare_and_swap(&None::<Arc<Exit>>, Some(exit.clone()));
        if original.is_some() {
            return Err(StreamControlError::MetadataBusy);
        }
        Ok(Staged {
            group,
            stage: Stage::Exit {
                policy: Arc::downgrade(self).into(),
                exit,
            },
            closed: None,
        })
    }

    pub(in crate::canonical_media) fn remove_initial_rtp_member(
        &self,
        id: &ConnectionId,
        leg: &Arc<crate::initial_telephone::policy::Leg>,
    ) {
        self.remove_private_groups(id, |member| {
            matches!(member, Physical::InitialSip(owner) if owner.ptr_eq(&Arc::downgrade(leg)))
        });
    }

    pub(in crate::canonical_media) fn remove_replacement_rtp_member(
        &self,
        id: &ConnectionId,
        target: &Arc<crate::telephone_replacement::media::Policy>,
    ) {
        self.remove_private_groups(id, |member| {
            matches!(member, Physical::EstablishedSip(owner) if owner.ptr_eq(&Arc::downgrade(target)))
        });
    }

    pub(in crate::canonical_media) fn remove_private_rtp_member(&self, id: &ConnectionId) {
        self.remove_private_groups(id, |_| true);
    }

    /// Stop the private audio of a port whose consultation is ending, before
    /// its connection is closed. A packet already being handled sees this too.
    pub(crate) fn close_private_audio(&self, id: &ConnectionId) {
        if let Some(groups) = self.private_rtp.snapshot().get(id) {
            for member in groups.iter().filter_map(|group| group.members.get(id)) {
                member.retired.store(true, Ordering::Release);
            }
        }
        self.remove_private_groups(id, |_| true);
    }

    fn remove_private_groups(&self, id: &ConnectionId, matches: impl Fn(&Physical) -> bool) {
        let groups = self.private_rtp.snapshot();
        if let Some(removed) = groups.get(id) {
            for group in removed {
                if !group
                    .members
                    .get(id)
                    .is_some_and(|member| matches(&member.physical))
                {
                    continue;
                }
                group.retire();
                // A remaining physical incarnation retains its private exclusion
                // and may still take the authorized Return.
                if !group
                    .members
                    .iter()
                    .any(|(id, member)| member.registered(self, id))
                {
                    self.private_rtp.remove(group);
                }
            }
        }
    }

    #[cfg(feature = "test-support")]
    pub(crate) fn private_audio_routes_for_test(
        &self,
        connection: &str,
    ) -> connect_protocol::Result<serde_json::Value> {
        let entries = self
            .entries
            .snapshot()
            .map_err(|_| connect_protocol::Error::storage())?;
        let mut matching = entries
            .public(connection)
            .filter(|entry| entry.origin.connection_id() == connection);
        let entry = matching
            .next()
            .ok_or_else(connect_protocol::Error::forbidden)?;
        if matching.next().is_some() {
            return Err(connect_protocol::Error::new(
                "conflict",
                "Ambiguous diagnostic incarnation",
            ));
        }
        let id = ConnectionId::from_string(entry.origin.runtime_connection_id());
        let groups = self.private_rtp.snapshot();
        let observations = groups
            .get(&id)
            .into_iter()
            .flatten()
            .map(|group| {
                let current = group.routes.snapshot().map_err(|_| connect_protocol::Error::storage())?;
                let observe = |routes: &BTreeMap<Pair, PrivateRoute>| {
                    routes.iter().map(|((target, source), route)| serde_json::json!({
                        "target": target.as_str(),
                        "source": source.as_ref().map(ConnectionId::as_str),
                        "epoch": route.epoch_observation_for_test(),
                    })).collect::<Vec<_>>()
                };
                Ok(serde_json::json!({
                    "record": group.record,
                    "selected": group.selected(),
                    "alive": group.alive.load(Ordering::Acquire),
                    "members_registered": group.members.iter().all(|(id, member)| member.registered(self, id)),
                    "routes": observe(current.as_ref()),
                    "previous": group.previous.get().map(|routes| observe(routes)),
                }))
            })
            .collect::<connect_protocol::Result<Vec<_>>>()?;
        Ok(serde_json::json!({
            "observed_at_ms":chrono::Utc::now().timestamp_millis(),
            "runtime_connection":id.as_str(),
            "groups":observations,
        }))
    }

    /// From the moment Core's switch of a private consultation is visible,
    /// no packet of any medium passes between somebody inside that private
    /// group and anybody outside it. It reads Core's own publication bit, so
    /// it holds in the same step as the switch and does not depend on the
    /// record of the switch being saved. Two people who are both outside,
    /// and the two inside, are answered by the routes below. A group that
    /// Core did not publish, or whose call is restored, refuses nothing.
    pub(crate) fn outside_private_group(
        &self,
        scope: &MediaScope<'_>,
    ) -> Option<StreamControlError> {
        let MediaPurpose::Receive { source } = &scope.purpose else {
            return None;
        };
        self.apart(scope.connection, &source.connection)
            .then_some(StreamControlError::Authority)
    }

    /// Whether a visible switch keeps these two connections apart.
    pub(crate) fn apart(&self, one: &ConnectionId, other: &ConnectionId) -> bool {
        self.private_rtp.snapshot().apart(one, other)
    }

    /// The same answer for the policy's other packet questions: a picture on
    /// its bridge or warm route, a data message, a queued packet and a packet
    /// of a stream that Core published later. Only delivery is refused. What
    /// an inside member publishes reaches nobody outside, because every
    /// delivery of it is asked here.
    pub(crate) fn inside_or_outside(&self, scope: &MediaScope<'_>) -> ControlResult<()> {
        self.outside_private_group(scope).map_or(Ok(()), Err)
    }

    pub(crate) fn current_private_rtp_packet(
        &self,
        scope: &MediaScope<'_>,
        transport: Transport,
        binding: &ReadyMediaBinding,
    ) -> Option<ControlResult<Arc<dyn MediaAuthorityLease + Sync>>> {
        if binding.negotiated.requested.medium != Medium::Audio {
            return None;
        }
        let source = match scope.purpose {
            MediaPurpose::Publish => None,
            MediaPurpose::Receive { source } => Some(source),
            MediaPurpose::Control => return None,
        };
        let groups = self.private_rtp.snapshot();
        let entries = match self.entries.snapshot().map_err(denied) {
            Ok(entries) => entries,
            Err(error) => return Some(Err(error)),
        };
        let excluded = |id: &ConnectionId| {
            groups
                .get(id)
                .is_some_and(|choices| choices.iter().any(|group| group.excludes_after_exit(id)))
                || entries
                    .get(id)
                    .is_some_and(|entry| entry.private_audio_retired.load(Ordering::Acquire))
        };
        if excluded(scope.connection) || source.is_some_and(|source| excluded(&source.connection)) {
            return Some(Err(StreamControlError::Authority));
        }
        let selected = |id: &ConnectionId| {
            groups
                .get(id)
                .and_then(|choices| choices.iter().rev().find(|group| group.selected()))
        };
        if let Some(group) = selected(scope.connection) {
            let current = group
                .members
                .get(scope.connection)
                .ok_or(StreamControlError::Authority)
                .and_then(|member| member.validate(self, scope, transport));
            return Some(current.and_then(|()| group.admit(scope, source, transport, binding)));
        }
        source
            .and_then(|source| selected(&source.connection))
            .map(|_| Err(StreamControlError::Authority))
    }
}

fn build_private_route(
    store: &Store,
    read: Option<&NativeConsultationRead>,
    seal: &Arc<NativePrivateConsultationSeal>,
    target: &Connection,
    source: Option<&Connection>,
    selection: RtpRouteSelection,
    alive: &Arc<AtomicBool>,
    cut: &Arc<CutVisibility>,
    restoration: &Restoration,
) -> connect_protocol::Result<Route> {
    let footprint = selection.footprint()?;
    let install =
        |facts: &NativeEstablishedMediaFacts<'_>| private_payload(target, source, selection, facts);
    let source_origin = source.map(|source| source.origin.as_ref());
    let authority = match read {
        Some(read) => store.stage_native_private_audio(
            &target.origin,
            source_origin,
            read,
            seal,
            &footprint,
            install,
        ),
        None => store.install_confirmed_native_private_audio(
            &target.origin,
            source_origin,
            seal,
            &footprint,
            install,
        ),
    }?;
    private_route(authority, alive, cut, restoration)
}

fn private_payload(
    target: &Connection,
    source: Option<&Connection>,
    selection: RtpRouteSelection,
    facts: &NativeEstablishedMediaFacts<'_>,
) -> connect_protocol::Result<PacketBinding> {
    let owner = physical_owner(
        target,
        facts.target(),
        source.is_some(),
        &selection.ports(false),
        true,
    )?;
    if let Some(source) = source {
        physical_owner(
            source,
            facts
                .source()
                .ok_or_else(connect_protocol::Error::forbidden)?,
            false,
            &selection.ports(true),
            true,
        )?;
    }
    Ok(PacketBinding {
        owner: Arc::new(owner),
        source: source.map(|source| source.origin.clone()),
        may_publish: !facts.target().publication_suspended,
        selection: Arc::new(selection),
    })
}

fn private_route(
    authority: NativeEstablishedMedia<PacketBinding>,
    alive: &Arc<AtomicBool>,
    cut: &Arc<CutVisibility>,
    restoration: &Restoration,
) -> connect_protocol::Result<Route> {
    let expires_at = chrono::DateTime::from_timestamp(authority.expires_at(), 0)
        .ok_or_else(connect_protocol::Error::forbidden)?;
    let facts = authority.selected_binding()?;
    let selection = facts.selection.clone();
    let lease = Arc::new(Lease {
        owner: facts.owner.clone(),
        epoch: Arc::new(Epoch {
            store: authority.packet_epoch(),
            target: alive.clone(),
            source: None,
            cut: Some(cut.clone()),
            restore: Some(restoration.clone()),
            successor: SuccessorFence::default(),
            credential: Default::default(),
        }),
        expires_at,
    });
    Ok(Arc::new(InstalledRoute {
        authority: Arc::new(authority),
        lease,
        selection,
    }))
}
