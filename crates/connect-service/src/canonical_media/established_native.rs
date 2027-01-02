//! Installed RTP packet authority for signed media endpoints. The control side constructs the
//! owner and source projection once. Packets only load the published route.
use super::*;
pub(crate) mod credential_rtp;
mod handoff;
pub(super) mod projection;
#[cfg(feature = "test-support")]
mod registration_fixture;
mod successor_fence;
use successor_fence::SuccessorFence;
pub(super) mod private_rtp;
use arc_swap::ArcSwapOption;
use connect_protocol::provisioning::EndpointTransport;
use connect_store::{
    EstablishedRtpFootprint, EstablishedRtpFormat, NativeEstablishedMedia,
    NativeEstablishedMediaFacts, NativeEstablishedRouteRequest, NativeMediaSnapshotEpoch,
    NativeReplacementCommitAttempt, NativeReplacementSceneRead,
};
use rvoip_core::{
    ids::StreamId,
    orchestrator::participant_control::PeerCutPublication,
    staged_streams::{PacketEpoch, SelectedRtpEdge, SelectedRtpPort, StagedRtpAuthority},
    stream_lifecycle::ReadyMediaBinding,
};
use std::sync::atomic::{AtomicBool, Ordering};

pub(super) struct NativeQuicBindings {
    ordinary: AtomicBool,
    pub(super) post_cut_video: bool,
    /// The cameras that a signed unmute opened on such a device. A route ends
    /// with every change of the role, and only an opened camera gets it back.
    opened: Arc<std::sync::Mutex<std::collections::BTreeSet<StreamId>>>,
    alive: Arc<AtomicBool>,
    routes: Published<Routes>,
    replacement_cut: ArcSwapOption<CutVisibility>,
}

struct InstalledRoute {
    authority: Arc<NativeEstablishedMedia<PacketBinding>>,
    lease: Arc<Lease>,
    selection: Arc<RtpRouteSelection>,
}

type Route = Arc<InstalledRoute>;

pub(crate) struct PublishedReceiverVideo {
    edge: SelectedRtpEdge,
    epoch: Arc<Epoch>,
    expires_at: chrono::DateTime<chrono::Utc>,
}

impl PublishedReceiverVideo {
    pub(crate) fn binding(&self) -> &ReadyMediaBinding {
        &self.edge.target.binding
    }

    pub(crate) fn current(&self) -> bool {
        self.epoch.current() && !self.edge.source.is_retired() && !self.edge.target.is_retired()
    }

    pub(crate) fn expires_at(&self) -> chrono::DateTime<chrono::Utc> {
        self.expires_at
    }
}

pub(crate) struct NativeQuicCutPlan {
    candidate: Arc<Connection>,
    pairs: Vec<QuicCutRoute>,
}

struct QuicCutRoute {
    target: Arc<Connection>,
    source: Option<Arc<Connection>>,
}

#[derive(Clone)]
enum RtpRouteSelection {
    Publish(Vec<SelectedRtpPort>),
    Receive(Vec<SelectedRtpEdge>),
}
impl RtpRouteSelection {
    fn footprint(&self) -> connect_protocol::Result<EstablishedRtpFootprint> {
        let format = |port: &SelectedRtpPort| {
            EstablishedRtpFormat::new(
                kind(port.binding.negotiated.requested.medium),
                codec_name(&port.binding.negotiated.format),
            )
        };
        match self {
            Self::Publish(ports) => Ok(EstablishedRtpFootprint {
                target: ports
                    .iter()
                    .map(format)
                    .collect::<connect_protocol::Result<_>>()?,
                source: None,
            }),
            Self::Receive(edges) if !edges.is_empty() => Ok(EstablishedRtpFootprint {
                target: edges
                    .iter()
                    .map(|edge| format(&edge.target))
                    .collect::<connect_protocol::Result<_>>()?,
                source: Some(
                    edges
                        .iter()
                        .map(|edge| format(&edge.source))
                        .collect::<connect_protocol::Result<_>>()?,
                ),
            }),
            Self::Receive(_) => Err(connect_protocol::Error::forbidden()),
        }
    }

    fn is_retired(&self) -> bool {
        match self {
            Self::Publish(ports) => {
                !ports.is_empty() && ports.iter().all(SelectedRtpPort::is_retired)
            }
            Self::Receive(edges) => edges
                .iter()
                .all(|edge| edge.source.is_retired() || edge.target.is_retired()),
        }
    }

    fn ports(&self, receiving_source: bool) -> Vec<&SelectedRtpPort> {
        match self {
            Self::Publish(ports) => ports.iter().collect(),
            Self::Receive(edges) => edges
                .iter()
                .map(|edge| {
                    if receiving_source {
                        &edge.source
                    } else {
                        &edge.target
                    }
                })
                .collect(),
        }
    }

    fn target_port(&self) -> Option<&SelectedRtpPort> {
        match self {
            Self::Publish(ports) => ports.first(),
            Self::Receive(edges) => edges.first().map(|edge| &edge.target),
        }
    }

    fn same_port(&self, other: &Self) -> bool {
        let same = |a: &SelectedRtpPort, b: &SelectedRtpPort| {
            a.connection == b.connection && a.matches(b.transport, &b.binding)
        };
        match (self, other) {
            (Self::Publish(a), Self::Publish(b)) => {
                a.len() == b.len() && a.iter().zip(b).all(|(a, b)| same(a, b))
            }
            (Self::Receive(a), Self::Receive(b)) => {
                a.len() == b.len()
                    && a.iter()
                        .zip(b)
                        .all(|(a, b)| same(&a.target, &b.target) && same(&a.source, &b.source))
            }
            _ => false,
        }
    }

    fn matches(
        &self,
        transport: Transport,
        binding: &ReadyMediaBinding,
        source: Option<&MediaSource>,
    ) -> bool {
        match (self, source) {
            (Self::Publish(ports), None) => {
                ports.iter().any(|port| port.matches(transport, binding))
            }
            (Self::Receive(edges), Some(source)) => edges.iter().any(|edge| {
                edge.target.matches(transport, binding) && edge.source.matches_source(source)
            }),
            _ => false,
        }
    }
}

// Control stages registrations next to the old physical ids. Core still owns
// actual access and queued generation checks on every selected Port/ticket.
pub(crate) struct StagedOrdinaryRtp {
    target: Arc<Connection>,
    inserted: Vec<(Option<ConnectionId>, StreamId, Route)>,
    committed: bool,
}
impl StagedRtpAuthority for StagedOrdinaryRtp {
    fn commit(&mut self) {
        self.committed = true;
        if let Some(state) = &self.target.established_quic {
            for (_, camera, _) in self.inserted.iter().filter(|(source, ..)| source.is_none()) {
                state.open(camera);
            }
        }
    }
}
impl Drop for StagedOrdinaryRtp {
    fn drop(&mut self) {
        if self.committed {
            return;
        }
        if let Some(state) = &self.target.established_quic {
            for (source, port, route) in &self.inserted {
                route.lease.epoch.successor.retire();
                state.discard_selected(source.as_ref(), port, route);
            }
        }
    }
}

struct CutVisibility {
    publication: PeerCutPublication,
    staged: AtomicBool,
}

/// Owns all privately staged bindings for one exact Core final turn. A
/// definite unpublished return discards the attempt's leases; a physical
/// publication transfers visibility to the installed packet routes.
pub(crate) struct NativeQuicCut {
    visibility: Arc<CutVisibility>,
    routes: Vec<StagedRoute>,
    sip: Vec<super::sip_installed::StagedSipRoute>,
}

struct StagedRoute {
    target: crate::back_reference::BackRef<Connection>,
    source: Option<ConnectionId>,
    ports: BTreeSet<StreamId>,
    route: Route,
}

impl NativeQuicCut {
    pub(crate) fn publication(&self) -> PeerCutPublication {
        self.visibility.publication.clone()
    }

    pub(crate) fn is_current(&self) -> bool {
        self.routes.iter().all(|entry| {
            entry.route.lease.epoch.live() && entry.route.authority.selected_binding().is_ok()
        }) && self
            .sip
            .iter()
            .all(super::sip_installed::StagedSipRoute::ready)
    }

    pub(crate) fn stage_sip(&mut self, route: super::sip_installed::StagedSipRoute) {
        self.sip.push(route);
    }
}

impl Drop for NativeQuicCut {
    fn drop(&mut self) {
        if !self.visibility.publication.is_published() {
            self.visibility.staged.store(false, Ordering::Release);
            for staged in &self.routes {
                staged.route.lease.epoch.successor.retire();
                if let Some(entry) = staged.target.upgrade() {
                    if let Some(binding) = &entry.established_quic {
                        if staged.ports.is_empty() {
                            binding.discard_cut_owner(&staged.route);
                        }
                        for port in &staged.ports {
                            binding.discard_selected(staged.source.as_ref(), port, &staged.route);
                        }
                    }
                }
            }
        }
    }
}

impl NativeQuicCutPlan {
    fn select<'a>(
        candidate: Arc<Connection>,
        entries: &BTreeMap<ConnectionId, Arc<Connection>>,
        routes: impl IntoIterator<Item = (&'a ConnectionId, &'a ConnectionId)>,
    ) -> connect_protocol::Result<Self> {
        let id = ConnectionId::from_string(candidate.origin.runtime_connection_id());
        let resolve = |connection: &ConnectionId| {
            if connection == &id {
                Some(&candidate)
            } else {
                entries.get(connection).filter(|entry| {
                    entry
                        .established_quic
                        .as_ref()
                        .is_some_and(|route| route.is_ordinary())
                })
            }
        };
        let mut pairs = vec![QuicCutRoute {
            target: candidate.clone(),
            source: None,
        }];
        for (target, source) in routes {
            if target != &id && source != &id {
                continue;
            }
            let (Some(target), Some(source)) = (resolve(target), resolve(source)) else {
                // WebRTC and SIP still use their own physical packet policy.
                continue;
            };
            pairs.push(QuicCutRoute {
                target: target.clone(),
                source: Some(source.clone()),
            });
        }
        if pairs.len() > super::native_snapshots::MAX_ROUTE_SNAPSHOTS {
            return Err(connect_protocol::Error::new(
                "capacity-exceeded",
                "Native QUIC cut route capacity exceeded",
            ));
        }
        Ok(Self { candidate, pairs })
    }

    pub(super) fn stage_replacement(
        store: &Store,
        candidate: Arc<Connection>,
        entries: &BTreeMap<ConnectionId, Arc<Connection>>,
        edges: &[SelectedRtpEdge],
        publishers: Vec<SelectedRtpPort>,
        attempt: &NativeReplacementCommitAttempt,
        read: &NativeReplacementSceneRead,
    ) -> connect_protocol::Result<Option<NativeQuicCut>> {
        if candidate.established_quic.is_none() || !read.supports_native_quic_established_cut() {
            return Ok(None);
        }
        let mut selected = BTreeMap::<(ConnectionId, ConnectionId), Vec<SelectedRtpEdge>>::new();
        for edge in edges {
            selected
                .entry((
                    edge.target.connection.clone(),
                    edge.source.connection.clone(),
                ))
                .or_default()
                .push(edge.clone());
        }
        let plan = Self::select(
            candidate,
            entries,
            selected.keys().map(|(target, source)| (target, source)),
        )?;
        let mut selections = Vec::new();
        for pair in &plan.pairs {
            if let Some(source) = &pair.source {
                let key = (
                    ConnectionId::from_string(pair.target.origin.runtime_connection_id()),
                    ConnectionId::from_string(source.origin.runtime_connection_id()),
                );
                let mut groups = BTreeMap::<EstablishedRtpFootprint, Vec<SelectedRtpEdge>>::new();
                for edge in selected
                    .remove(&key)
                    .ok_or_else(connect_protocol::Error::forbidden)?
                {
                    let footprint = RtpRouteSelection::Receive(vec![edge.clone()]).footprint()?;
                    groups.entry(footprint).or_default().push(edge);
                }
                selections.extend(groups.into_iter().map(|(footprint, edges)| {
                    (pair, footprint, RtpRouteSelection::Receive(edges))
                }));
            } else {
                // The replacement operation retains exact active ownership
                // for receipt settlement, even on a receive-only endpoint.
                selections.push((
                    pair,
                    EstablishedRtpFootprint::default(),
                    RtpRouteSelection::Publish(Vec::new()),
                ));
                let mut groups = BTreeMap::<EstablishedRtpFootprint, Vec<SelectedRtpPort>>::new();
                for publisher in &publishers {
                    let footprint =
                        RtpRouteSelection::Publish(vec![publisher.clone()]).footprint()?;
                    groups.entry(footprint).or_default().push(publisher.clone());
                }
                selections.extend(groups.into_iter().map(|(footprint, ports)| {
                    (pair, footprint, RtpRouteSelection::Publish(ports))
                }));
            }
        }
        let requests = selections
            .iter()
            .map(|(pair, footprint, _)| NativeEstablishedRouteRequest {
                target: pair.target.origin.clone(),
                source: pair.source.as_ref().map(|source| source.origin.clone()),
                footprint: footprint.clone(),
            })
            .collect();
        let permits = store.stage_native_quic_replacement_cut(attempt, read, requests)?;
        if permits.len() != selections.len() {
            return Err(connect_protocol::Error::storage());
        }
        let mut cut = NativeQuicCut {
            visibility: Arc::new(CutVisibility {
                publication: PeerCutPublication::default(),
                staged: AtomicBool::new(true),
            }),
            routes: Vec::with_capacity(permits.len()),
            sip: Vec::new(),
        };
        for ((pair, _, selection), permit) in selections.into_iter().zip(permits) {
            let target = pair
                .target
                .established_quic
                .as_ref()
                .ok_or_else(connect_protocol::Error::forbidden)?;
            let source = pair
                .source
                .as_deref()
                .map(|entry| {
                    entry
                        .established_quic
                        .as_ref()
                        .map(|state| (entry, state))
                        .ok_or_else(connect_protocol::Error::forbidden)
                })
                .transpose()?;
            let payload = target.prepare(&pair.target, source, &permit.facts(), selection)?;
            let routes = target.bind_selected(
                permit.into_binding(payload),
                source.map(|(_, state)| state),
                Some(cut.visibility.clone()),
            )?;
            let source = source
                .map(|(entry, _)| ConnectionId::from_string(entry.origin.runtime_connection_id()));
            for route in routes {
                let ports = route
                    .selection
                    .ports(false)
                    .into_iter()
                    .map(|port| port.binding.transport_id.clone())
                    .collect::<BTreeSet<_>>();
                cut.routes.push(StagedRoute {
                    target: Arc::downgrade(&pair.target).into(),
                    source: source.clone(),
                    ports: ports.clone(),
                    route: route.clone(),
                });
                if ports.is_empty() {
                    target.publish_cut_owner(route)?;
                } else {
                    for port in ports {
                        if !target.publish_selected(source.as_ref(), &port, &route)? {
                            return Err(connect_protocol::Error::forbidden());
                        }
                    }
                }
            }
        }
        let candidate = plan
            .candidate
            .established_quic
            .as_ref()
            .ok_or_else(connect_protocol::Error::forbidden)?;
        if candidate.is_ordinary() {
            return Err(connect_protocol::Error::forbidden());
        }
        candidate
            .replacement_cut
            .store(Some(cut.visibility.clone()));
        Ok(Some(cut))
    }
}

#[derive(Clone, Default)]
struct Routes {
    cut_owner: Option<Route>,
    selected_publish: BTreeMap<StreamId, Vec<Route>>,
    selected_receive: BTreeMap<ConnectionId, BTreeMap<StreamId, Vec<Route>>>,
}

impl Routes {
    fn selected(&self, source: Option<&ConnectionId>, port: &StreamId) -> &[Route] {
        match source {
            None => self.selected_publish.get(port),
            Some(source) => self
                .selected_receive
                .get(source)
                .and_then(|routes| routes.get(port)),
        }
        .map_or(&[], Vec::as_slice)
    }

    fn selected_mut(
        &mut self,
        source: Option<&ConnectionId>,
    ) -> Option<&mut BTreeMap<StreamId, Vec<Route>>> {
        match source {
            None => Some(&mut self.selected_publish),
            Some(source) => self.selected_receive.get_mut(source),
        }
    }

    fn prune_selected(&mut self) {
        let prune = |ports: &mut BTreeMap<StreamId, Vec<Route>>| {
            ports.retain(|_, routes| {
                routes.retain(|route| {
                    if route.selection.is_retired() {
                        route.lease.epoch.successor.retire();
                    }
                    !route.authority.is_terminal() && route.lease.epoch.live()
                });
                !routes.is_empty()
            });
        };
        prune(&mut self.selected_publish);
        self.selected_receive.retain(|_, ports| {
            prune(ports);
            !ports.is_empty()
        });
    }
}

struct PacketBinding {
    owner: Arc<MediaOwner>,
    source: Option<Arc<NativeMediaOrigin>>,
    may_publish: bool,
    selection: Arc<RtpRouteSelection>,
}
impl PacketBinding {
    fn matches(
        &self,
        transport: Transport,
        binding: &ReadyMediaBinding,
        source: Option<&MediaSource>,
    ) -> bool {
        let right_owner = match (&self.source, source) {
            (Some(origin), Some(source)) => {
                source.conversation.as_str() == origin.conversation_id()
                    && source.session.as_str() == origin.session_id()
                    && source.connection.as_str() == origin.runtime_connection_id()
                    && source.participant.as_str() == origin.participant_id()
                    && source.membership_epoch == origin.membership_epoch()
                    && source.connection_generation == origin.generation()
            }
            (None, None) => self.may_publish,
            _ => false,
        };
        right_owner && self.selection.matches(transport, binding, source)
    }
}

struct Epoch {
    store: NativeMediaSnapshotEpoch,
    target: Arc<AtomicBool>,
    source: Option<Arc<AtomicBool>>,
    cut: Option<Arc<CutVisibility>>,
    restore: Option<Arc<ArcSwapOption<private_rtp::Exit>>>,
    pub(super) credential: super::credential_refresh::CredentialFences,
    successor: SuccessorFence,
}

impl PacketEpoch for Epoch {
    fn current(&self) -> bool {
        self.live() && self.visible() && self.store.current()
    }
    fn paused(&self) -> bool {
        self.live() && self.visible() && !self.store.is_terminal()
    }
}

impl Epoch {
    fn live(&self) -> bool {
        self.successor.current()
            && self.target.load(Ordering::Acquire)
            && self
                .source
                .as_ref()
                .is_none_or(|a| a.load(Ordering::Acquire))
            && self
                .cut
                .as_ref()
                .is_none_or(|cut| cut.staged.load(Ordering::Acquire))
            && self.restore.as_ref().is_none_or(|signal| {
                signal
                    .load()
                    .as_ref()
                    .is_none_or(|release| !release.published())
            })
    }

    fn visible(&self) -> bool {
        self.credential.current()
            && self
                .cut
                .as_ref()
                .is_none_or(|cut| cut.publication.is_published())
    }
}

struct Lease {
    owner: Arc<MediaOwner>,
    epoch: Arc<Epoch>,
    expires_at: chrono::DateTime<chrono::Utc>,
}

impl MediaAuthorityLease for Lease {
    fn authority(&self) -> &MediaOwner {
        &self.owner
    }

    fn expires_at(&self) -> Option<chrono::DateTime<chrono::Utc>> {
        Some(self.expires_at)
    }

    fn packet_epoch(&self) -> Option<Arc<dyn PacketEpoch>> {
        Some(self.epoch.clone())
    }
}

pub(super) fn core_rtp_metadata_error(
    error: rvoip_core::orchestrator::participant_control::ParticipantControlError,
) -> StreamControlError {
    match error {
        rvoip_core::orchestrator::participant_control::ParticipantControlError::Media(error) => {
            error
        }
        _ => StreamControlError::Authority,
    }
}

pub(super) fn established_preparation_error(error: StreamControlError) -> connect_protocol::Error {
    match error {
        StreamControlError::NotReady | StreamControlError::MetadataBusy => {
            connect_protocol::Error::new("authority-busy", "Native QUIC binding is not ready")
        }
        _ => connect_protocol::Error::forbidden(),
    }
}

fn supports_installed_transport(transport: &EndpointTransport) -> bool {
    crate::canonical_runtime::core_transport(transport).is_ok()
}

fn established_view(view: &PeerConnectionProjection) -> bool {
    supports_installed_transport(&view.endpoint_transport)
        && view.private_consultation.is_none()
        && !view.handoff_preparation
        && matches!(view.connection.state.as_str(), "ready" | "active")
}

fn physical_owner(
    entry: &Connection,
    view: &PeerConnectionProjection,
    receive: bool,
    ports: &[&SelectedRtpPort],
    private: bool,
) -> connect_protocol::Result<MediaOwner> {
    if !established_view(view)
        && !(private
            && supports_installed_transport(&view.endpoint_transport)
            && view.private_consultation.is_some()
            && !view.handoff_preparation
            && matches!(view.connection.state.as_str(), "ready" | "active"))
    {
        return Err(connect_protocol::Error::forbidden());
    }
    let physical = crate::canonical_runtime::core_transport(&view.endpoint_transport)?;
    let configured = entry.profile.engine_capabilities();
    let mut remote = EndpointMediaCapabilities {
        send: Vec::new(),
        receive: Vec::new(),
        max_streams: configured.max_streams,
        renegotiation: configured.renegotiation,
    };
    for port in ports {
        if port.transport != physical
            || port.connection.as_str() != entry.origin.runtime_connection_id()
            || port.binding.connection_generation != entry.origin.generation()
            || port.is_retired()
        {
            return Err(connect_protocol::Error::forbidden());
        }
        let stream = &port.binding.negotiated;
        let medium = stream.requested.medium;
        let add = |capabilities: &mut Vec<MediaCapability>| {
            if let Some(capability) = capabilities.iter_mut().find(|c| c.medium == medium) {
                if !capability.formats.contains(&stream.format) {
                    capability.formats.push(stream.format.clone());
                }
            } else {
                capabilities.push(MediaCapability {
                    medium,
                    formats: vec![stream.format.clone()],
                });
            }
        };
        use rvoip_core::stream_lifecycle::StreamDirection;
        if matches!(
            stream.requested.direction,
            StreamDirection::Receive | StreamDirection::Both
        ) {
            add(&mut remote.send);
        }
        if matches!(
            stream.requested.direction,
            StreamDirection::Send | StreamDirection::Both
        ) {
            add(&mut remote.receive);
        }
    }
    let owner = entry
        .owner_with_remote(view, &entry.principal, receive, Some(&remote))
        .map_err(established_preparation_error)?;
    entry
        .activation()
        .map_err(established_preparation_error)?
        .ok_or_else(|| established_preparation_error(StreamControlError::NotReady))?
        .current(owner)
        .map_err(established_preparation_error)
}

impl NativeQuicBindings {
    pub(super) fn for_view(view: &PeerConnectionProjection, ordinary: bool) -> Option<Self> {
        supports_installed_transport(&view.endpoint_transport).then(|| {
            Self::new(ordinary && view.private_consultation.is_none() && !view.handoff_preparation)
        })
    }

    pub(super) fn for_post_cut_video(view: &PeerConnectionProjection) -> Option<Self> {
        if !matches!(
            view.endpoint_transport,
            EndpointTransport::Quic | EndpointTransport::Webtransport
        ) || !established_view(view)
        {
            return None;
        }
        Some(Self {
            post_cut_video: true,
            ..Self::new(false)
        })
    }

    fn accepts_selection(&self, medium: Medium) -> bool {
        self.is_ordinary() || (self.post_cut_video && medium == Medium::Video)
    }

    fn new(ordinary: bool) -> Self {
        Self {
            ordinary: AtomicBool::new(ordinary),
            post_cut_video: false,
            opened: Default::default(),
            alive: Arc::new(AtomicBool::new(true)),
            routes: Default::default(),
            replacement_cut: ArcSwapOption::empty(),
        }
    }

    pub(super) fn credential_successor(&self) -> Self {
        // Service publishes this successor only alongside its privately
        // staged selected routes and the exact Core credential witness.
        Self {
            post_cut_video: self.post_cut_video,
            opened: self.opened.clone(),
            ..Self::new(self.is_ordinary())
        }
    }

    fn open(&self, camera: &StreamId) {
        if self.post_cut_video {
            let mut opened = self.opened.lock().unwrap_or_else(|p| p.into_inner());
            opened.insert(camera.clone());
        }
    }

    fn opened(&self, camera: &StreamId) -> bool {
        let opened = self.opened.lock().unwrap_or_else(|p| p.into_inner());
        opened.contains(camera)
    }

    pub(super) fn is_ordinary(&self) -> bool {
        self.ordinary.load(Ordering::Acquire)
            || self
                .replacement_cut
                .load()
                .as_ref()
                .is_some_and(|cut| cut.publication.is_published())
    }

    pub(super) fn has_published_cut(&self) -> bool {
        self.replacement_cut
            .load()
            .as_ref()
            .is_some_and(|cut| cut.publication.is_published())
    }

    pub(super) fn retains_published_cut(&self) -> bool {
        self.has_published_cut()
            && self.alive.load(Ordering::Acquire)
            && self.routes.snapshot().is_ok_and(|routes| {
                routes
                    .cut_owner
                    .as_ref()
                    .is_some_and(|route| !route.authority.is_terminal())
            })
    }

    pub(super) fn published_receiver_video(
        &self,
        target: &rvoip_core::staged_streams::direct_subscriptions::PublicVideoWarmTarget,
        source: &MediaSource,
    ) -> Result<PublishedReceiverVideo, &'static str> {
        let cut = self
            .replacement_cut
            .load_full()
            .ok_or("candidate-cut-visibility")?;
        if !cut.publication.is_published() {
            return Err("core-cut-not-published");
        }
        let routes = self
            .routes
            .snapshot()
            .map_err(|_| "selected-routes-snapshot")?;
        let mut refusal = "selected-source-target-route";
        let mut matches = routes
            .selected(Some(&source.connection), &target.transport_id)
            .iter()
            .filter_map(|route| {
                if !route
                    .lease
                    .epoch
                    .cut
                    .as_ref()
                    .is_some_and(|owner| Arc::ptr_eq(owner, &cut))
                {
                    refusal = "selected-route-original-cut";
                    return None;
                }
                let RtpRouteSelection::Receive(edges) = route.selection.as_ref() else {
                    refusal = "selected-route-receive";
                    return None;
                };
                let Some(edge) = edges.iter().find(|edge| {
                    let b = &edge.target.binding;
                    edge.target.transport == Transport::WebRtc
                        && edge.source.matches_source(source)
                        && b.negotiated.requested.medium == Medium::Video
                        && b.negotiated.requested.logical_id == target.logical_id
                        && b.transport_id == target.transport_id
                        && b.generation == target.stream_generation
                        && b.connection_generation == target.connection_generation
                }) else {
                    refusal = "selected-edge-binding";
                    return None;
                };
                let candidate = PublishedReceiverVideo {
                    edge: edge.clone(),
                    epoch: route.lease.epoch.clone(),
                    expires_at: route.lease.expires_at,
                };
                if candidate.current() {
                    Some(candidate)
                } else {
                    refusal = if !candidate.epoch.live() {
                        "selected-edge-lifetime"
                    } else if !candidate.epoch.visible() {
                        "selected-edge-visibility"
                    } else if !candidate.epoch.store.current() {
                        "selected-edge-store-epoch"
                    } else {
                        "selected-edge-port-retired"
                    };
                    None
                }
            });
        match (matches.next(), matches.next()) {
            (Some(exact), None) => Ok(exact),
            (Some(_), Some(_)) => Err("ambiguous-selected-edge"),
            _ => Err(refusal),
        }
    }

    pub(super) fn finish_replacement(&self) {
        if self.is_ordinary() {
            self.ordinary.store(true, Ordering::Release);
        }
    }

    pub(super) fn retire(&self) {
        self.alive.store(false, Ordering::Release);
        if let Ok(routes) = self.routes.snapshot() {
            if let Some(route) = routes.cut_owner.as_ref() {
                route.lease.epoch.successor.retire();
            }
        }
    }

    fn prepare(
        &self,
        target: &Connection,
        source: Option<(&Connection, &NativeQuicBindings)>,
        read: &NativeEstablishedMediaFacts<'_>,
        selection: RtpRouteSelection,
    ) -> connect_protocol::Result<PacketBinding> {
        if !self.alive.load(Ordering::Acquire)
            || (source.is_some() && !read.permits_subscriptions())
        {
            return Err(connect_protocol::Error::forbidden());
        }
        let owner = physical_owner(
            target,
            read.target(),
            source.is_some(),
            &selection.ports(false),
            false,
        )?;
        let source = source
            .map(|(source, state)| -> connect_protocol::Result<_> {
                let view = read
                    .source()
                    .ok_or_else(connect_protocol::Error::forbidden)?;
                physical_owner(source, view, false, &selection.ports(true), false)?;
                if !state.alive.load(Ordering::Acquire) {
                    return Err(connect_protocol::Error::forbidden());
                }
                Ok(source.origin.clone())
            })
            .transpose()?;
        Ok(PacketBinding {
            owner: Arc::new(owner),
            source,
            may_publish: !read.target().publication_suspended,
            selection: Arc::new(selection),
        })
    }

    fn install_selected(
        &self,
        store: &Store,
        target: &Connection,
        source: Option<(&Connection, &NativeQuicBindings)>,
        read: Option<&NativeMediaRead>,
        selection: RtpRouteSelection,
    ) -> connect_protocol::Result<Option<(Option<ConnectionId>, StreamId, Route)>> {
        let target_port = selection
            .target_port()
            .ok_or_else(connect_protocol::Error::forbidden)?;
        if target_port.connection.as_str() != target.origin.runtime_connection_id()
            || target_port.binding.connection_generation != target.origin.generation()
        {
            return Err(connect_protocol::Error::forbidden());
        }
        let port = target_port.binding.transport_id.clone();
        let key = source
            .map(|(source, _)| ConnectionId::from_string(source.origin.runtime_connection_id()));
        let already = |route: &Route| {
            route.lease.epoch.live()
                && !route.authority.is_terminal()
                && route.selection.same_port(&selection)
                && same_source_lifetime(
                    route.lease.epoch.source.as_ref(),
                    source.map(|(_, state)| &state.alive),
                )
        };
        let dirs = self
            .routes
            .snapshot()
            .map_err(|_| connect_protocol::Error::storage())?;
        if dirs.selected(key.as_ref(), &port).iter().any(already) {
            return Ok(None);
        }
        let footprint = selection.footprint()?;
        let source_origin = source.map(|(source, _)| source.origin.as_ref());
        let prepare = |facts: &NativeEstablishedMediaFacts<'_>| {
            self.prepare(target, source, facts, selection.clone())
        };
        let authority = match read {
            Some(read) => store.try_install_native_selected_rtp_with_read(
                &target.origin,
                source_origin,
                read,
                &footprint,
                prepare,
            ),
            None => store.try_install_native_selected_rtp(
                &target.origin,
                source_origin,
                &footprint,
                prepare,
            ),
        }?;
        let route = self.bind(authority, source.map(|(_, state)| state), None)?;
        self.publish_selected(key.as_ref(), &port, &route)
            .map(|inserted| inserted.then_some((key, port, route)))
    }

    fn publish_selected(
        &self,
        key: Option<&ConnectionId>,
        port: &StreamId,
        route: &Route,
    ) -> connect_protocol::Result<bool> {
        let mut dirs = self.routes.try_lock().map_err(|error| match error {
            std::sync::TryLockError::WouldBlock => {
                established_preparation_error(StreamControlError::MetadataBusy)
            }
            std::sync::TryLockError::Poisoned(_) => connect_protocol::Error::storage(),
        })?;
        if !self.alive.load(Ordering::Acquire) {
            return Err(connect_protocol::Error::forbidden());
        }
        dirs.prune_selected();
        let incumbents = dirs.selected(key, port).iter().filter(|prior| {
            !prior.authority.is_terminal()
                && prior.selection.same_port(&route.selection)
                && same_source_lifetime(
                    prior.lease.epoch.source.as_ref(),
                    route.lease.epoch.source.as_ref(),
                )
        });
        for prior in incumbents {
            // A retained physical Port can acquire a new audience at a Core
            // cut. Its old queued grants must share that cut boundary too.
            // Ordinary repeated installation remains idempotent.
            let Some(cut) = route.lease.epoch.cut.as_ref() else {
                return Ok(false);
            };
            if prior
                .lease
                .epoch
                .cut
                .as_ref()
                .is_some_and(|old| Arc::ptr_eq(old, cut))
            {
                return Ok(false);
            }
            prior.lease.epoch.successor.stage(cut)?;
        }
        if dirs.selected_receive.len() >= super::native_snapshots::MAX_ROUTE_SNAPSHOTS
            && key.is_some_and(|key| !dirs.selected_receive.contains_key(key))
        {
            return Err(connect_protocol::Error::new(
                "capacity-exceeded",
                "Selected RTP route capacity exceeded",
            ));
        }
        let map = match key {
            Some(key) => dirs.selected_receive.entry(key.clone()).or_default(),
            None => &mut dirs.selected_publish,
        };
        let bucket = map.entry(port.clone()).or_default();
        if bucket.len() >= 32 {
            return Err(connect_protocol::Error::new(
                "capacity-exceeded",
                "Selected RTP Port versions exceeded",
            ));
        }
        bucket.push(route.clone());
        Ok(true)
    }

    fn discard_selected(&self, source: Option<&ConnectionId>, port: &StreamId, route: &Route) {
        if let Ok(mut dirs) = self.routes.try_lock() {
            if let Some(routes) = dirs
                .selected_mut(source)
                .and_then(|ports| ports.get_mut(port))
            {
                routes.retain(|existing| !Arc::ptr_eq(existing, route));
            }
        }
    }

    fn publish_cut_owner(&self, binding: Route) -> connect_protocol::Result<()> {
        let mut routes = self.routes.try_lock().map_err(|error| match error {
            std::sync::TryLockError::WouldBlock => {
                established_preparation_error(StreamControlError::MetadataBusy)
            }
            std::sync::TryLockError::Poisoned(_) => connect_protocol::Error::storage(),
        })?;
        if !self.alive.load(Ordering::Acquire)
            || routes
                .cut_owner
                .as_ref()
                .is_some_and(|route| route.lease.epoch.live() && !route.authority.is_terminal())
        {
            return Err(connect_protocol::Error::forbidden());
        }
        routes.cut_owner = Some(binding);
        Ok(())
    }

    fn discard_cut_owner(&self, route: &Route) {
        if let Ok(mut routes) = self.routes.try_lock() {
            if routes
                .cut_owner
                .as_ref()
                .is_some_and(|current| Arc::ptr_eq(current, route))
            {
                routes.cut_owner = None;
            }
        }
    }

    fn bind(
        &self,
        authority: NativeEstablishedMedia<PacketBinding>,
        source: Option<&NativeQuicBindings>,
        cut: Option<Arc<CutVisibility>>,
    ) -> connect_protocol::Result<Route> {
        let mut routes = self.bind_selected(authority, source, cut)?;
        if routes.len() != 1 {
            return Err(connect_protocol::Error::forbidden());
        }
        Ok(routes.pop().expect("one selected physical Port"))
    }

    fn bind_selected(
        &self,
        authority: NativeEstablishedMedia<PacketBinding>,
        source: Option<&NativeQuicBindings>,
        cut: Option<Arc<CutVisibility>>,
    ) -> connect_protocol::Result<Vec<Route>> {
        let expires_at = chrono::DateTime::from_timestamp(authority.expires_at(), 0)
            .ok_or_else(connect_protocol::Error::forbidden)?;
        let packet = authority.selected_binding()?;
        let owner = packet.owner.clone();
        let selections = match packet.selection.as_ref() {
            RtpRouteSelection::Publish(ports) if ports.is_empty() => {
                vec![RtpRouteSelection::Publish(Vec::new())]
            }
            RtpRouteSelection::Publish(ports) => ports
                .iter()
                .map(|p| RtpRouteSelection::Publish(vec![p.clone()]))
                .collect(),
            RtpRouteSelection::Receive(edges) => edges
                .iter()
                .map(|e| RtpRouteSelection::Receive(vec![e.clone()]))
                .collect(),
        };
        let authority = Arc::new(authority);
        Ok(selections
            .into_iter()
            .map(|selection| {
                let epoch = Arc::new(Epoch {
                    store: authority.packet_epoch(),
                    target: self.alive.clone(),
                    source: source.map(|source| source.alive.clone()),
                    cut: cut.clone(),
                    restore: None,
                    credential: Default::default(),
                    successor: SuccessorFence::default(),
                });
                Arc::new(InstalledRoute {
                    authority: authority.clone(),
                    lease: Arc::new(Lease {
                        owner: owner.clone(),
                        epoch,
                        expires_at,
                    }),
                    selection: Arc::new(selection),
                })
            })
            .collect())
    }

    fn admit(
        &self,
        scope: &MediaScope<'_>,
        source: Option<&MediaSource>,
        source_origin: Option<&Arc<NativeMediaOrigin>>,
        transport: Transport,
        binding: &ReadyMediaBinding,
    ) -> ControlResult<Arc<dyn MediaAuthorityLease + Sync>> {
        let routes = self.routes.snapshot().map_err(denied)?;
        let names_route = |route: &InstalledRoute, packet: &PacketBinding| {
            let exact_source = match (&packet.source, source_origin) {
                (Some(captured), Some(current)) => Arc::ptr_eq(captured, current),
                (None, None) => true,
                _ => false,
            };
            exact_source
                && route.selection.matches(transport, binding, source)
                && packet.matches(transport, binding, source)
        };
        let mut paused = None;
        for route in routes.selected(
            source.map(|source| &source.connection),
            &binding.transport_id,
        ) {
            if !route.lease.epoch.live() || !route.lease.epoch.visible() {
                continue;
            }
            if let Ok(packet) = route.authority.admit() {
                if names_route(route, packet) {
                    return Ok(route.lease.clone());
                }
            } else if let Some(packet) = route.authority.paused_binding() {
                if names_route(route, packet) {
                    paused.get_or_insert_with(|| route.lease.epoch.clone());
                }
            }
        }
        // A change of the Session is being saved. The packet may wait for it,
        // within its own age; a route that ended refuses it for good.
        Err(match paused {
            Some(right) => scope.paused_by(right),
            None => StreamControlError::NotReady,
        })
    }
}

fn same_source_lifetime(left: Option<&Arc<AtomicBool>>, right: Option<&Arc<AtomicBool>>) -> bool {
    match (left, right) {
        (Some(left), Some(right)) => Arc::ptr_eq(left, right),
        (None, None) => true,
        _ => false,
    }
}

struct StagedRtpSet(Vec<Box<dyn StagedRtpAuthority>>);

impl StagedRtpAuthority for StagedRtpSet {
    fn commit(&mut self) {
        for registration in &mut self.0 {
            registration.commit();
        }
    }
}

pub(super) fn stage_command_rtp(
    policy: &Policy,
    connection: &Arc<Connection>,
    target_read: &NativeMediaRead,
    sources: &BTreeMap<ConnectionId, super::sources::StreamSource>,
    publishers: &[SelectedRtpPort],
    edges: &[SelectedRtpEdge],
) -> ControlResult<Option<Box<dyn StagedRtpAuthority>>> {
    let original = connection.origin.runtime_connection_id();
    let mut incoming = Vec::new();
    let mut staged = StagedRtpSet(Vec::new());
    let mut outgoing = BTreeMap::<ConnectionId, Vec<SelectedRtpEdge>>::new();
    for edge in edges {
        if edge.target.connection.as_str() == original {
            match sources.get(&edge.source.connection) {
                Some(super::sources::StreamSource::Native(source, read)) => {
                    incoming.push((source.clone(), Some(read.clone()), edge.clone()));
                }
                Some(super::sources::StreamSource::Moved(phone, _)) => {
                    // The move's own permission already covers this exact edge.
                    // Any other port has none, so it cannot be selected.
                    if !phone.live() || !phone.carries(edge) {
                        return Err(StreamControlError::Authority);
                    }
                }
                Some(phone) => {
                    staged.0.extend(super::sip_installed::stage_sip_selected(
                        policy,
                        connection,
                        target_read,
                        edge,
                        Some(phone),
                    )?);
                }
                None => return Err(StreamControlError::Authority),
            }
        } else if edge.source.connection.as_str() == original {
            if let Some(super::sources::StreamSource::Moved(phone, _)) =
                sources.get(&edge.target.connection)
            {
                if !phone.live() || !phone.carries(edge) {
                    return Err(StreamControlError::Authority);
                }
                continue;
            }
            outgoing
                .entry(edge.target.connection.clone())
                .or_default()
                .push(edge.clone());
        } else {
            return Err(StreamControlError::Authority);
        }
    }
    staged.0.extend(
        connection
            .stage_selected_rtp(&policy.store, Some(target_read), publishers, incoming)
            .map_err(packet_authority_error)?
            .map(|registration| Box::new(registration) as Box<dyn StagedRtpAuthority>),
    );
    for (target, edges) in outgoing {
        let receiver = match policy.entry(&target) {
            Ok(entry) => entry,
            Err(_) if policy.legacy_packet_source(&target)? => {
                for edge in edges {
                    staged.0.extend(super::sip_installed::stage_sip_selected(
                        policy,
                        connection,
                        target_read,
                        &edge,
                        None,
                    )?);
                }
                continue;
            }
            Err(error) => return Err(error),
        };
        // The initiating connection cannot lend the other endpoint a signed
        // receive grant. Capture that exact pair independently while Core
        // still exposes the incumbent Port, before any route quiesces.
        let routes = edges
            .into_iter()
            .map(|edge| (connection.clone(), None, edge));
        staged.0.extend(
            receiver
                .stage_selected_rtp(&policy.store, None, &[], routes)
                .map_err(packet_authority_error)?
                .map(|registration| Box::new(registration) as Box<dyn StagedRtpAuthority>),
        );
    }
    Ok((!staged.0.is_empty()).then(|| Box::new(staged) as Box<dyn StagedRtpAuthority>))
}

impl Connection {
    pub(crate) fn stage_selected_rtp(
        self: &Arc<Self>,
        store: &Store,
        held_target: Option<&NativeMediaRead>,
        publishers: &[SelectedRtpPort],
        sources: impl IntoIterator<
            Item = (
                Arc<Connection>,
                Option<Arc<NativeMediaRead>>,
                SelectedRtpEdge,
            ),
        >,
    ) -> connect_protocol::Result<Option<StagedOrdinaryRtp>> {
        let Some(target) = self
            .established_quic
            .as_ref()
            .filter(|s| s.is_ordinary() || s.post_cut_video)
        else {
            return Ok(None);
        };
        let mut staged = StagedOrdinaryRtp {
            target: self.clone(),
            inserted: Vec::new(),
            committed: false,
        };
        for publisher in publishers {
            if !target.accepts_selection(publisher.binding.negotiated.requested.medium) {
                continue;
            }
            let selection = RtpRouteSelection::Publish(vec![publisher.clone()]);
            staged.inserted.extend(target.install_selected(
                store,
                self,
                None,
                held_target,
                selection,
            )?);
        }
        for (source, read, edge) in sources {
            let medium = edge.target.binding.negotiated.requested.medium;
            if !target.accepts_selection(medium) {
                continue;
            }
            let Some(state) = source
                .established_quic
                .as_ref()
                .filter(|s| s.accepts_selection(medium))
            else {
                continue;
            };
            if edge.source.binding.negotiated.requested.medium != medium
                || edge.source.connection.as_str() != source.origin.runtime_connection_id()
                || edge.source.binding.connection_generation != source.origin.generation()
            {
                return Err(connect_protocol::Error::forbidden());
            }
            staged.inserted.extend(target.install_selected(
                store,
                self,
                Some((&source, state)),
                read.as_deref(),
                RtpRouteSelection::Receive(vec![edge]),
            )?);
        }
        Ok(Some(staged))
    }

    pub(crate) fn install_selected_rtp_publishers(
        self: &Arc<Self>,
        store: &Store,
        publishers: &[SelectedRtpPort],
    ) -> connect_protocol::Result<bool> {
        if let Some(mut staged) = self.stage_selected_rtp(store, None, publishers, [])? {
            staged.commit();
            Ok(true)
        } else {
            Ok(false)
        }
    }

    pub(super) fn stages_control_rtp(&self) -> bool {
        self.established_quic
            .as_ref()
            .is_some_and(|s| s.is_ordinary() || s.post_cut_video)
    }

    /// This device can be the partner of a phone with installed routes: it was
    /// admitted as an ordinary device, or somebody moved to it. The Store
    /// still decides about each pair.
    pub(super) fn may_pair_with_installed_sip(&self) -> bool {
        self.has_ordinary_established_rtp() || self.origin.runtime_successor_current() == Some(true)
    }

    /// This device took over a call with its voice alone. Its camera came
    /// along closed, and no packet of it has a route yet.
    pub(super) fn moved_with_voice_alone(&self) -> bool {
        self.established_quic
            .as_ref()
            .is_some_and(|s| s.post_cut_video)
    }

    /// Give the cameras that this device opened after its move their routes
    /// again. One that waits for its first signed unmute stays without.
    pub(super) fn renew_opened_cameras(
        self: &Arc<Self>,
        store: &Store,
        publishers: &[SelectedRtpPort],
    ) -> connect_protocol::Result<()> {
        let Some(routes) = self.established_quic.as_ref().filter(|s| s.post_cut_video) else {
            return Ok(());
        };
        let opened: Vec<_> = publishers
            .iter()
            .filter(|port| routes.opened(&port.binding.transport_id))
            .cloned()
            .collect();
        self.install_selected_rtp_publishers(store, &opened)
            .map(drop)
    }

    pub(crate) fn has_ordinary_established_rtp(&self) -> bool {
        self.established_quic
            .as_ref()
            .is_some_and(|s| s.is_ordinary())
    }

    pub(crate) fn install_established_unary(
        self: &Arc<Self>,
        store: &Store,
        controller: &rvoip_core::staged_streams::StreamController,
    ) -> connect_protocol::Result<bool> {
        if !self.has_ordinary_established_rtp() {
            return Ok(false);
        }
        let publishers = controller
            .try_selected_rtp_publishers()
            .map_err(established_preparation_error)?;
        self.install_selected_rtp_publishers(store, &publishers)
    }
}

impl Policy {
    fn legacy_packet_source(&self, source: &ConnectionId) -> ControlResult<bool> {
        Ok(self.initial_target(source)?.is_some()
            || self.telephone_target(source)?.is_some()
            || self
                .replacement_target(source)?
                .is_some_and(|target| !target.packet_publication_is_ordinary()))
    }

    fn published_replacement_quic_entry(
        &self,
        id: &ConnectionId,
    ) -> ControlResult<Option<Arc<Connection>>> {
        let replacements = self.replacement_targets.snapshot().map_err(denied)?;
        let Some(target) = replacements
            .get(id)
            .and_then(crate::back_reference::BackRef::upgrade)
        else {
            return Ok(None);
        };
        Ok(target
            .public_continuation
            .get()
            .map(|continuation| &continuation.entry)
            .filter(|entry| {
                entry
                    .established_quic
                    .as_ref()
                    .is_some_and(NativeQuicBindings::is_ordinary)
            })
            .cloned())
    }

    /// `None` means a different transport or preparation lane. A missing or
    /// revoked established binding is authoritative for this packet attempt.
    pub(super) fn current_native_quic_packet(
        &self,
        scope: &MediaScope<'_>,
        transport: Transport,
        binding: &ReadyMediaBinding,
        camera_owner: Option<&Arc<Connection>>,
    ) -> Option<ControlResult<Arc<dyn MediaAuthorityLease + Sync>>> {
        let source = match scope.purpose {
            MediaPurpose::Publish => None,
            MediaPurpose::Receive { source } => Some(source),
            MediaPurpose::Control => return None,
        };
        let pending = match self.credential_rtp.snapshot().map_err(denied) {
            Ok(pending) => pending,
            Err(error) => return Some(Err(error)),
        };
        // The pending publication is removed only after new entries are
        // visible. Sampling it first cannot combine old entries with a
        // completed rotation's now-empty publication map.
        let entries = match self.entries.snapshot().map_err(denied) {
            Ok(entries) => entries,
            Err(error) => return Some(Err(error)),
        };
        let provisional;
        let selected;
        let target = match (pending.get(scope.connection), entries.get(scope.connection)) {
            (Some(owner), _) => {
                selected = match owner.selected() {
                    Ok(entry) => entry,
                    Err(error) => return Some(Err(error)),
                };
                &selected
            }
            (None, Some(target)) => target,
            (None, None) => {
                provisional = match self.published_replacement_quic_entry(scope.connection) {
                    Ok(provisional) => provisional,
                    Err(error) => return Some(Err(error)),
                };
                provisional.as_ref()?
            }
        };
        let medium = binding.negotiated.requested.medium;
        let established = target.established_quic.as_ref()?;
        // Such an entry keeps only a camera here. Audio that its programme does
        // not decide belongs to the ordinary route.
        let audio_route = medium == Medium::Audio && camera_owner.is_none();
        if established.post_cut_video && audio_route {
            return None;
        }
        if camera_owner.is_some_and(|owner| !Arc::ptr_eq(owner, target))
            || (established.post_cut_video && camera_owner.is_none())
        {
            return Some(Err(StreamControlError::Authority));
        }
        if !established.accepts_selection(medium) {
            return None;
        }
        let source_origin = if let Some(source) = source {
            let provisional;
            let selected;
            let source_entry = match (
                pending.get(&source.connection),
                entries.get(&source.connection),
            ) {
                (Some(owner), _) => {
                    selected = match owner.selected() {
                        Ok(entry) => entry,
                        Err(error) => return Some(Err(error)),
                    };
                    &selected
                }
                (None, Some(entry)) => entry,
                (None, None) => {
                    provisional = match self.published_replacement_quic_entry(&source.connection) {
                        Ok(provisional) => provisional,
                        Err(error) => return Some(Err(error)),
                    };
                    let Some(entry) = provisional.as_ref() else {
                        return match self.legacy_packet_source(&source.connection) {
                            Ok(true) => None,
                            Ok(false) => Some(Err(StreamControlError::Authority)),
                            Err(error) => Some(Err(error)),
                        };
                    };
                    entry
                }
            };
            let sender = source_entry.established_quic.as_ref()?;
            if sender.post_cut_video && audio_route {
                return None;
            }
            if sender.post_cut_video && camera_owner.is_none()
                || camera_owner.is_some() && !(sender.post_cut_video || established.post_cut_video)
            {
                return Some(Err(StreamControlError::Authority));
            }
            if !sender.accepts_selection(medium) {
                return None;
            }
            Some(source_entry.origin.clone())
        } else {
            None
        };
        let admitted = self
            .scope(scope, target)
            .and_then(|()| {
                established.admit(scope, source, source_origin.as_ref(), transport, binding)
            });
        Some(admitted.and_then(|lease| {
            if self.owner_fences(target, source_origin.as_deref()) {
                Err(StreamControlError::Authority)
            } else {
                Ok(lease)
            }
        }))
    }

    /// RT-6 step 5 dual check: the Store admitted this packet; the owner's
    /// current route table may still fence its sender or receiver. Only
    /// attachments the owner knows can be fenced.
    fn owner_fences(&self, target: &super::Connection, source: Option<&NativeMediaOrigin>) -> bool {
        let Some(view) = target.owner_view.get() else {
            return false;
        };
        let table = view.current();
        let target_id = target.origin.runtime_connection_id();
        let fenced = match source {
            None => table.fences_send(target_id),
            Some(source) => {
                table.fences_receive(target_id) || table.fences_send(source.runtime_connection_id())
            }
        };
        if fenced {
            if let Some(owner) = self
                .session_owner
                .get()
                .and_then(crate::back_reference::BackRef::upgrade)
            {
                owner.agreement.record_fence(target_id, table.version);
            }
        }
        fenced
    }
}
