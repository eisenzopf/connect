//! Installed Native QUIC packet authority. The control side constructs the
//! owner and source projection once. Packets only load the published route.
use super::*;
use connect_protocol::provisioning::EndpointTransport;
use connect_store::{
    NativeEstablishedMedia, NativeEstablishedMediaFacts, NativeMediaSnapshotEpoch,
};
use rvoip_core::{ids::StreamId, staged_streams::PacketEpoch};
use std::sync::atomic::{AtomicBool, Ordering};

pub(super) struct NativeQuicBindings {
    ordinary: AtomicBool,
    credential_successor: bool,
    alive: Arc<AtomicBool>,
    routes: Published<Routes>,
}

struct InstalledRoute {
    authority: NativeEstablishedMedia<PacketBinding>,
    epoch: Arc<Epoch>,
    expires_at: chrono::DateTime<chrono::Utc>,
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
        let eligible = |entry: &Connection| {
            entry.established_quic.as_ref().is_some_and(|binding| {
                entry.origin.runtime_connection_id() == id.as_str() || binding.is_ordinary()
            })
        };
        let mut pairs = Vec::with_capacity(routes.len().saturating_add(1));
        pairs.push(QuicCutRoute {
            target: candidate.clone(),
            source: None,
        });
        for (target, source) in routes {
            let Some(source) = source else {
                continue;
            };
            if target != &id && source != &id {
                continue;
            }
            let Some(target) = entries.get(target).filter(|entry| eligible(entry)) else {
                continue;
            };
            let Some(source) = entries.get(source).filter(|entry| eligible(entry)) else {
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
        Ok(Some(Self { candidate, pairs }))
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
}

impl PacketEpoch for Epoch {
    fn current(&self) -> bool {
        self.live() && self.store.current()
    }
}

impl Epoch {
    fn live(&self) -> bool {
        self.target.load(Ordering::Acquire)
            && self
                .source
                .as_ref()
                .is_none_or(|a| a.load(Ordering::Acquire))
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
        }
    }

    pub(super) fn credential_successor(&self) -> Self {
        // The credential operation still advances its own binding and Store
        // transaction together. It must not opt into an empty installed map.
        Self::new(false, true)
    }

    pub(super) fn is_ordinary(&self) -> bool {
        self.ordinary.load(Ordering::Acquire)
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
            .map(|(source, state)| {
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
            .is_some_and(|route| route.epoch.current())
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
        let binding = self.bind(authority, source.map(|(_, state)| state))?;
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
        if routes
            .get(key.as_ref())
            .is_some_and(|route| route.epoch.current())
        {
            binding.authority.retire();
            return Ok(());
        }
        let now = chrono::Utc::now();
        routes
            .receive
            .retain(|_, route| route.epoch.live() && now < route.expires_at);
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

    fn bind(
        &self,
        authority: NativeEstablishedMedia<PacketBinding>,
        source: Option<&NativeQuicBindings>,
    ) -> connect_protocol::Result<Route> {
        let expires_at = chrono::DateTime::from_timestamp(authority.expires_at(), 0)
            .ok_or_else(connect_protocol::Error::forbidden)?;
        let epoch = Arc::new(Epoch {
            store: authority.packet_epoch(),
            target: self.alive.clone(),
            source: source.map(|source| source.alive.clone()),
        });
        Ok(Arc::new(InstalledRoute {
            authority,
            epoch,
            expires_at,
        }))
    }

    fn admit(&self, source: Option<&MediaSource>) -> ControlResult<Box<dyn MediaAuthorityLease>> {
        let routes = self.routes.snapshot().map_err(denied)?;
        let route = routes
            .get(source.map(|source| &source.connection))
            .ok_or(StreamControlError::NotReady)?;
        if !route.epoch.live() {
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
        Ok(Box::new(Lease {
            owner: binding.owner.clone(),
            epoch: route.epoch.clone(),
            expires_at: route.expires_at,
        }))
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

    /// `None` means a different transport or preparation lane. A missing or
    /// revoked established binding is authoritative for this packet attempt.
    pub(super) fn current_native_quic_packet(
        &self,
        scope: &MediaScope<'_>,
    ) -> Option<ControlResult<Box<dyn MediaAuthorityLease>>> {
        let source = match scope.purpose {
            MediaPurpose::Publish => None,
            MediaPurpose::Receive { source } => Some(source),
            MediaPurpose::Control => return None,
        };
        let entries = match self.entries.snapshot().map_err(denied) {
            Ok(entries) => entries,
            Err(error) => return Some(Err(error)),
        };
        let target = entries.get(scope.connection)?;
        let established = target
            .established_quic
            .as_ref()
            .filter(|route| route.is_ordinary())?;
        if let Some(source) = source {
            let Some(source_entry) = entries.get(&source.connection) else {
                return match self.legacy_packet_source(&source.connection) {
                    Ok(true) => None,
                    Ok(false) => Some(Err(StreamControlError::Authority)),
                    Err(error) => Some(Err(error)),
                };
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
