//! Installed Native QUIC packet authority. The control side constructs the
//! owner and source projection once. Packets only load the published route.
use super::*;
use arc_swap::ArcSwapOption;
use connect_protocol::provisioning::EndpointTransport;
use connect_store::{
    NativeEstablishedMedia, NativeEstablishedMediaFacts, NativeEstablishedRouteRequest,
    NativeMediaSnapshotEpoch, NativeReplacementCommitAttempt, NativeReplacementSceneRead,
};
use rvoip_core::{
    ids::StreamId, orchestrator::participant_control::PeerCutPublication,
    staged_streams::PacketEpoch,
};
use std::sync::atomic::{AtomicBool, Ordering};

pub(super) struct NativeQuicBindings {
    ordinary: AtomicBool,
    credential_successor: bool,
    alive: Arc<AtomicBool>,
    routes: Published<Routes>,
    replacement_cut: ArcSwapOption<CutVisibility>,
}

struct InstalledRoute {
    authority: NativeEstablishedMedia<PacketBinding>,
    lease: Arc<Lease>,
}

type Route = Arc<InstalledRoute>;

pub(crate) struct NativeQuicCutPlan {
    candidate: Arc<Connection>,
    pairs: Vec<QuicCutRoute>,
}

struct QuicCutRoute {
    target: Arc<Connection>,
    source: Option<Arc<Connection>>,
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
}

struct StagedRoute {
    target: Weak<Connection>,
    source: Option<ConnectionId>,
    route: Route,
}

impl NativeQuicCut {
    pub(crate) fn publication(&self) -> PeerCutPublication {
        self.visibility.publication.clone()
    }

    pub(crate) fn is_current(&self) -> bool {
        self.routes
            .iter()
            .all(|entry| entry.route.lease.epoch.live() && entry.route.lease.epoch.store.current())
    }
}

impl Drop for NativeQuicCut {
    fn drop(&mut self) {
        if !self.visibility.publication.is_published() {
            self.visibility.staged.store(false, Ordering::Release);
            for staged in &self.routes {
                staged.route.authority.retire();
                if let Some(entry) = staged.target.upgrade() {
                    if let Some(binding) = &entry.established_quic {
                        binding.discard_staged(staged.source.as_ref(), &staged.route);
                    }
                }
            }
        }
    }
}

impl NativeQuicCutPlan {
    pub(crate) fn prepare(
        policy: &Policy,
        candidate: Arc<Connection>,
        routes: &BTreeSet<(ConnectionId, Option<ConnectionId>)>,
    ) -> connect_protocol::Result<Option<Self>> {
        if candidate.established_quic.is_none() {
            return Ok(None);
        }
        let entries = policy
            .entries
            .snapshot()
            .map_err(|_| connect_protocol::Error::storage())?;
        let id = ConnectionId::from_string(candidate.origin.runtime_connection_id());
        if !entries
            .get(&id)
            .is_some_and(|entry| Arc::ptr_eq(entry, &candidate))
        {
            return Err(connect_protocol::Error::forbidden());
        }
        Self::select(
            candidate,
            &entries,
            routes
                .iter()
                .filter_map(|(target, source)| Some((target, source.as_ref()?))),
        )
        .map(Some)
    }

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
        edges: &BTreeSet<(ConnectionId, ConnectionId)>,
        attempt: &NativeReplacementCommitAttempt,
        read: &NativeReplacementSceneRead,
    ) -> connect_protocol::Result<Option<NativeQuicCut>> {
        if candidate.established_quic.is_none() || !read.supports_native_quic_established_cut() {
            return Ok(None);
        }
        let plan = Self::select(
            candidate,
            entries,
            edges.iter().map(|(target, source)| (target, source)),
        )?;
        let requests = plan
            .pairs
            .iter()
            .map(|pair| NativeEstablishedRouteRequest {
                target: pair.target.origin.clone(),
                source: pair.source.as_ref().map(|source| source.origin.clone()),
            })
            .collect();
        let permits = store.stage_native_quic_replacement_cut(attempt, read, requests)?;
        if permits.len() != plan.pairs.len() {
            return Err(connect_protocol::Error::storage());
        }
        let mut cut = NativeQuicCut {
            visibility: Arc::new(CutVisibility {
                publication: PeerCutPublication::default(),
                staged: AtomicBool::new(true),
            }),
            routes: Vec::with_capacity(permits.len()),
        };
        for (pair, permit) in plan.pairs.into_iter().zip(permits) {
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
            let payload = target.prepare(&pair.target, source, &permit.facts())?;
            let route = target.bind(
                permit.into_binding(payload),
                source.map(|(_, state)| state),
                Some(cut.visibility.clone()),
            )?;
            let source = source
                .map(|(entry, _)| ConnectionId::from_string(entry.origin.runtime_connection_id()));
            cut.routes.push(StagedRoute {
                target: Arc::downgrade(&pair.target),
                source: source.clone(),
                route: route.clone(),
            });
            target.publish_route(source, route, true)?;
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

    pub(super) fn prepare_credential_routes(&self, store: &Store) -> connect_protocol::Result<()> {
        for pair in &self.pairs {
            let target = pair
                .target
                .established_quic
                .as_ref()
                .ok_or_else(connect_protocol::Error::forbidden)?;
            let source = pair
                .source
                .as_ref()
                .map(|entry| {
                    entry
                        .established_quic
                        .as_ref()
                        .map(|source| (entry.as_ref(), source))
                        .ok_or_else(connect_protocol::Error::forbidden)
                })
                .transpose()?;
            target.install(store, &pair.target, source, None)?;
        }
        Ok(())
    }

    pub(super) fn finish(&self) {
        if let Some(candidate) = &self.candidate.established_quic {
            candidate.ordinary.store(true, Ordering::Release);
        }
    }
}

#[derive(Clone, Default)]
struct Routes {
    publish: Option<Route>,
    receive: BTreeMap<ConnectionId, Route>,
}

impl Routes {
    fn get(&self, source: Option<&ConnectionId>) -> Option<&Route> {
        match source {
            Some(source) => self.receive.get(source),
            None => self.publish.as_ref(),
        }
    }
}

struct PacketBinding {
    owner: Arc<MediaOwner>,
    source: Option<BoundSource>,
    may_publish: bool,
}

struct BoundSource {
    origin: Arc<NativeMediaOrigin>,
    streams: BTreeSet<StreamId>,
}

impl BoundSource {
    fn matches(&self, source: &MediaSource) -> bool {
        source.conversation.as_str() == self.origin.conversation_id()
            && source.session.as_str() == self.origin.session_id()
            && source.connection.as_str() == self.origin.runtime_connection_id()
            && source.participant.as_str() == self.origin.participant_id()
            && source.membership_epoch == self.origin.membership_epoch()
            && source.connection_generation == self.origin.generation()
            && self.streams.contains(&source.logical_id)
    }
}

struct Epoch {
    store: NativeMediaSnapshotEpoch,
    target: Arc<AtomicBool>,
    source: Option<Arc<AtomicBool>>,
    cut: Option<Arc<CutVisibility>>,
}

impl PacketEpoch for Epoch {
    fn current(&self) -> bool {
        self.live() && self.visible() && self.store.current()
    }
}

impl Epoch {
    fn live(&self) -> bool {
        self.target.load(Ordering::Acquire)
            && self
                .source
                .as_ref()
                .is_none_or(|a| a.load(Ordering::Acquire))
            && self
                .cut
                .as_ref()
                .is_none_or(|cut| cut.staged.load(Ordering::Acquire))
    }

    fn visible(&self) -> bool {
        self.cut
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

fn established_preparation_error(error: StreamControlError) -> connect_protocol::Error {
    match error {
        StreamControlError::NotReady | StreamControlError::MetadataBusy => {
            connect_protocol::Error::new("authority-busy", "Native QUIC binding is not ready")
        }
        _ => connect_protocol::Error::forbidden(),
    }
}

fn established_view(view: &PeerConnectionProjection) -> bool {
    view.endpoint_transport == EndpointTransport::Quic
        && view.private_consultation.is_none()
        && !view.handoff_preparation
        && matches!(view.connection.state.as_str(), "ready" | "active")
}

fn physical_owner(
    entry: &Connection,
    view: &PeerConnectionProjection,
    receive: bool,
) -> connect_protocol::Result<MediaOwner> {
    if !established_view(view) {
        return Err(connect_protocol::Error::forbidden());
    }
    let owner = entry
        .owner(view, &entry.principal, receive)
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
        (view.endpoint_transport == EndpointTransport::Quic
            && view.private_consultation.is_none()
            && !view.handoff_preparation)
            .then(|| Self::new(ordinary, false))
    }

    fn new(ordinary: bool, credential_successor: bool) -> Self {
        Self {
            ordinary: AtomicBool::new(ordinary),
            credential_successor,
            alive: Arc::new(AtomicBool::new(true)),
            routes: Default::default(),
            replacement_cut: ArcSwapOption::empty(),
        }
    }

    pub(super) fn credential_successor(&self) -> Self {
        // The credential operation still advances its own binding and Store
        // transaction together. It must not opt into an empty installed map.
        Self::new(false, true)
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
                    .publish
                    .as_ref()
                    .is_some_and(|route| !route.authority.is_terminal())
            })
    }

    pub(super) fn finish_replacement(&self) {
        if self.is_ordinary() {
            self.ordinary.store(true, Ordering::Release);
        }
    }

    pub(super) fn awaiting_credential_routes(&self) -> bool {
        self.credential_successor && !self.is_ordinary()
    }

    pub(super) fn retire(&self) {
        self.alive.store(false, Ordering::Release);
        if let Ok(routes) = self.routes.snapshot() {
            for route in routes.publish.iter().chain(routes.receive.values()) {
                route.authority.retire();
            }
        }
    }

    fn prepare(
        &self,
        target: &Connection,
        source: Option<(&Connection, &NativeQuicBindings)>,
        read: &NativeEstablishedMediaFacts<'_>,
    ) -> connect_protocol::Result<PacketBinding> {
        if !self.alive.load(Ordering::Acquire)
            || (source.is_some() && !read.permits_subscriptions())
        {
            return Err(connect_protocol::Error::forbidden());
        }
        let owner = physical_owner(target, read.target(), source.is_some())?;
        let source = source
            .map(|(source, state)| -> connect_protocol::Result<_> {
                let view = read
                    .source()
                    .ok_or_else(connect_protocol::Error::forbidden)?;
                physical_owner(source, view, false)?;
                if !state.alive.load(Ordering::Acquire) {
                    return Err(connect_protocol::Error::forbidden());
                }
                let streams = source
                    .plan
                    .selected()
                    .iter()
                    .filter_map(|stream| {
                        (!view.publication_suspended
                            && allows(view, stream.requested.medium, &stream.format))
                        .then(|| stream.requested.logical_id.clone())
                    })
                    .collect();
                Ok(BoundSource {
                    origin: source.origin.clone(),
                    streams,
                })
            })
            .transpose()?;
        Ok(PacketBinding {
            owner: Arc::new(owner),
            source,
            may_publish: !read.target().publication_suspended,
        })
    }

    pub(super) fn install(
        &self,
        store: &Store,
        target: &Connection,
        source: Option<(&Connection, &NativeQuicBindings)>,
        held: Option<&NativeMediaRead>,
    ) -> connect_protocol::Result<()> {
        let key = source
            .map(|(source, _)| ConnectionId::from_string(source.origin.runtime_connection_id()));
        if self
            .routes
            .snapshot()
            .map_err(|_| connect_protocol::Error::storage())?
            .get(key.as_ref())
            .is_some_and(|route| route.lease.epoch.current())
        {
            return Ok(());
        }
        let source_origin = source.map(|(source, _)| source.origin.as_ref());
        let prepare = |facts: &NativeEstablishedMediaFacts<'_>| self.prepare(target, source, facts);
        let authority = match held {
            Some(held) => store.try_install_native_established_media_with_read(
                &target.origin,
                source_origin,
                held,
                prepare,
            ),
            None => {
                store.try_install_native_established_media(&target.origin, source_origin, prepare)
            }
        }?;
        let binding = self.bind(authority, source.map(|(_, state)| state), None)?;
        self.publish_route(key, binding, false)
    }

    fn publish_route(
        &self,
        key: Option<ConnectionId>,
        binding: Route,
        staged: bool,
    ) -> connect_protocol::Result<()> {
        let mut routes = self.routes.try_lock().map_err(|error| match error {
            std::sync::TryLockError::WouldBlock => {
                established_preparation_error(StreamControlError::MetadataBusy)
            }
            std::sync::TryLockError::Poisoned(_) => connect_protocol::Error::storage(),
        })?;
        if !self.alive.load(Ordering::Acquire) {
            binding.authority.retire();
            return Err(connect_protocol::Error::forbidden());
        }
        if routes.get(key.as_ref()).is_some_and(|route| {
            route.lease.epoch.current()
                || (!route.lease.epoch.visible() && route.lease.epoch.live())
        }) {
            binding.authority.retire();
            return if staged {
                Err(connect_protocol::Error::forbidden())
            } else {
                Ok(())
            };
        }
        let now = chrono::Utc::now();
        routes
            .receive
            .retain(|_, route| route.lease.epoch.live() && now < route.lease.expires_at);
        if key.is_some()
            && routes.get(key.as_ref()).is_none()
            && routes.receive.len() >= super::native_snapshots::MAX_ROUTE_SNAPSHOTS
        {
            binding.authority.retire();
            return Err(connect_protocol::Error::new(
                "capacity-exceeded",
                "Native QUIC route capacity exceeded",
            ));
        }
        if let Some(replaced) = match key {
            Some(source) => routes.receive.insert(source, binding),
            None => routes.publish.replace(binding),
        } {
            replaced.authority.retire();
        }
        Ok(())
    }

    fn discard_staged(&self, source: Option<&ConnectionId>, route: &Route) {
        // Best effort off-media cleanup after the epoch was already fenced.
        // A concurrent control owner may have replaced this exact pointer.
        if let Ok(mut routes) = self.routes.try_lock() {
            if routes
                .get(source)
                .is_some_and(|current| Arc::ptr_eq(current, route))
            {
                match source {
                    Some(source) => {
                        routes.receive.remove(source);
                    }
                    None => {
                        routes.publish.take();
                    }
                }
            }
        }
    }

    fn bind(
        &self,
        authority: NativeEstablishedMedia<PacketBinding>,
        source: Option<&NativeQuicBindings>,
        cut: Option<Arc<CutVisibility>>,
    ) -> connect_protocol::Result<Route> {
        let expires_at = chrono::DateTime::from_timestamp(authority.expires_at(), 0)
            .ok_or_else(connect_protocol::Error::forbidden)?;
        let epoch = Arc::new(Epoch {
            store: authority.packet_epoch(),
            target: self.alive.clone(),
            source: source.map(|source| source.alive.clone()),
            cut,
        });
        let lease = Arc::new(Lease {
            owner: authority.admit()?.owner.clone(),
            epoch,
            expires_at,
        });
        Ok(Arc::new(InstalledRoute { authority, lease }))
    }

    fn admit(
        &self,
        source: Option<&MediaSource>,
    ) -> ControlResult<Arc<dyn MediaAuthorityLease + Sync>> {
        let routes = self.routes.snapshot().map_err(denied)?;
        let route = routes
            .get(source.map(|source| &source.connection))
            .ok_or(StreamControlError::NotReady)?;
        if !route.lease.epoch.live() || !route.lease.epoch.visible() {
            return Err(StreamControlError::Authority);
        }
        let binding = route.authority.admit().map_err(|error| {
            if error.code == "authority-busy" {
                StreamControlError::NotReady
            } else {
                StreamControlError::Authority
            }
        })?;
        match (source, &binding.source) {
            (Some(source), Some(binding)) if binding.matches(source) => (),
            (None, None) if binding.may_publish => (),
            (None, None) => return Err(StreamControlError::NotReady),
            _ => return Err(StreamControlError::Authority),
        }
        Ok(route.lease.clone())
    }
}

impl Connection {
    pub(crate) fn install_established_unary(
        &self,
        store: &Store,
    ) -> connect_protocol::Result<bool> {
        let Some(target) = self
            .established_quic
            .as_ref()
            .filter(|state| state.is_ordinary())
        else {
            return Ok(false);
        };
        target.install(store, self, None, None)?;
        Ok(true)
    }

    pub(super) fn install_established_receive(
        &self,
        store: &Store,
        source: &Connection,
    ) -> connect_protocol::Result<bool> {
        self.install_established_receive_with_read(store, source, None)
    }

    pub(super) fn install_established_receive_with_read(
        &self,
        store: &Store,
        source: &Connection,
        held: Option<&NativeMediaRead>,
    ) -> connect_protocol::Result<bool> {
        let Some(target) = self
            .established_quic
            .as_ref()
            .filter(|state| state.is_ordinary())
        else {
            return Ok(false);
        };
        let Some(source_state) = source
            .established_quic
            .as_ref()
            .filter(|state| state.is_ordinary())
        else {
            return Ok(false);
        };
        target.install(store, self, Some((source, source_state)), held)?;
        Ok(true)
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
        let Some(target) = replacements.get(id).and_then(Weak::upgrade) else {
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
    ) -> Option<ControlResult<Arc<dyn MediaAuthorityLease + Sync>>> {
        let source = match scope.purpose {
            MediaPurpose::Publish => None,
            MediaPurpose::Receive { source } => Some(source),
            MediaPurpose::Control => return None,
        };
        let entries = match self.entries.snapshot().map_err(denied) {
            Ok(entries) => entries,
            Err(error) => return Some(Err(error)),
        };
        let provisional;
        let target = match entries.get(scope.connection) {
            Some(target) => target,
            None => {
                provisional = match self.published_replacement_quic_entry(scope.connection) {
                    Ok(provisional) => provisional,
                    Err(error) => return Some(Err(error)),
                };
                provisional.as_ref()?
            }
        };
        let established = target
            .established_quic
            .as_ref()
            .filter(|route| route.is_ordinary())?;
        if let Some(source) = source {
            let provisional;
            let source_entry = match entries.get(&source.connection) {
                Some(entry) => entry,
                None => {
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
            source_entry
                .established_quic
                .as_ref()
                .filter(|route| route.is_ordinary())?;
        }
        Some(
            self.scope(scope, target)
                .and_then(|()| established.admit(source)),
        )
    }
}
