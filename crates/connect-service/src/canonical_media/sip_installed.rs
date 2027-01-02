//! Exact SIP Audio ports with one retained, revocable packet lease per route.
use super::*;
use connect_store::{EstablishedRtpFormat, SipEstablishedMedia, SipEstablishedPacketEpoch};
use rvoip_core::{
    orchestrator::participant_control::PeerCutPublication,
    relationships::Membership,
    staged_streams::{PacketEpoch, SelectedRtpEdge, SelectedRtpPort},
    stream_lifecycle::{MediaFormat, ReadyMediaBinding},
    Transport,
};
use std::sync::atomic::{AtomicBool, Ordering};
use tokio_util::sync::CancellationToken;
mod credential_refresh;
mod handoff;
mod retained;
pub(super) use handoff::HandoffPath;
pub(crate) use handoff::PhoneCall;
pub(super) use retained::{Retained, RetainedProgramme, Successor};

type Admit = ControlResult<Arc<dyn MediaAuthorityLease + Sync>>;
type Route = Arc<Installed>;

#[derive(Clone)]
pub(crate) struct Sides {
    pub(super) target: MediaOwner,
    pub(super) source: Option<MediaOwner>,
    pub(super) phone_role: String,
    pub(super) source_may_publish: bool,
}
pub(super) struct Installed {
    permit: SipEstablishedMedia<Sides>,
    target: SelectedRtpPort,
    source: Option<SelectedRtpPort>,
    source_member: Option<Membership>,
    lease: Arc<Lease>,
    native: Option<crate::back_reference::BackRef<Connection>>,
}
struct Lease {
    owner: MediaOwner,
    principal: AuthenticatedPrincipal,
    expires: chrono::DateTime<chrono::Utc>,
    epoch: Arc<Epoch>,
}
struct Epoch {
    authority: SipEstablishedPacketEpoch,
    // Retained only for an authenticated SIP publisher. A packet lease
    // can never exercise the underlying leg's control permission.
    publisher_control: bool,
    source_may_publish: bool,
    target_port: SelectedRtpPort,
    source_port: Option<SelectedRtpPort>,
    stop: CancellationToken,
    cut: Option<Visibility>,
    credential: super::credential_refresh::CredentialFences,
}

#[derive(Clone)]
pub(super) enum Visibility {
    Managed(PeerCutPublication),
    Control(Arc<AtomicBool>),
    Credential(Arc<dyn PacketEpoch>),
    Private {
        start: PeerCutPublication,
        alive: Arc<AtomicBool>,
        exit: super::established_native::private_rtp::Restoration,
    },
}

impl Visibility {
    fn published(&self) -> bool {
        match self {
            Self::Managed(publication) => publication.is_published(),
            Self::Control(publication) => publication.load(Ordering::Acquire),
            Self::Credential(epoch) => epoch.current(),
            Self::Private { start, alive, exit } => {
                start.is_published()
                    && alive.load(Ordering::Acquire)
                    && !exit.load().as_ref().is_some_and(|exit| exit.published())
            }
        }
    }
}

impl Epoch {
    fn installed(&self) -> bool {
        !self.stop.is_cancelled()
            && !self.target_port.is_retired()
            && self
                .source_port
                .as_ref()
                .is_none_or(|source| !source.is_retired())
    }
    fn ready(&self) -> bool {
        self.installed() && self.authority.current()
    }
    fn visible(&self) -> bool {
        self.cut.as_ref().is_none_or(Visibility::published) && self.credential.current()
    }
    fn selected(&self) -> bool {
        self.ready() && self.visible()
    }
}

impl PacketEpoch for Epoch {
    fn current(&self) -> bool {
        self.source_may_publish && self.selected()
    }
    fn paused(&self) -> bool {
        self.source_may_publish
            && self.installed()
            && self.visible()
            && !self.authority.is_terminal()
    }
}

impl MediaAuthorityLease for Lease {
    fn authority(&self) -> &MediaOwner {
        &self.owner
    }
    fn expires_at(&self) -> Option<chrono::DateTime<chrono::Utc>> {
        Some(self.expires)
    }
    fn packet_epoch(&self) -> Option<Arc<dyn PacketEpoch>> {
        Some(self.epoch.clone())
    }
}

#[derive(Clone, Default)]
struct Paths {
    publish: Vec<Route>,
    into_sip: BTreeMap<ConnectionId, Vec<Route>>,
    out_of_sip: BTreeMap<ConnectionId, Vec<Route>>,
}

#[derive(Default)]
pub(crate) struct PacketRoutes {
    paths: Published<Paths>,
    private_retired: Arc<AtomicBool>,
}

#[derive(Clone)]
pub(crate) struct CutOwner {
    pub(crate) owner: MediaOwner,
    pub(crate) principal: AuthenticatedPrincipal,
    epoch: Arc<Epoch>,
}

impl CutOwner {
    pub(crate) fn is_current(&self) -> bool {
        self.epoch.selected()
    }

    pub(super) fn stop(&self) -> CancellationToken {
        self.epoch.stop.clone()
    }

    pub(crate) fn names(&self, connection: &ConnectionId, bindings: &[ReadyMediaBinding]) -> bool {
        self.owner.connection.connection() == connection
            && self.epoch.target_port.connection == *connection
            && bindings
                .iter()
                .all(|binding| self.epoch.target_port.matches(Transport::Sip, binding))
    }
}

pub(crate) struct StagedSipRoute {
    route: Arc<Installed>,
    publication: Visibility,
}

enum CutLeg {
    Initial(Arc<crate::initial_telephone::policy::Leg>),
    Established(Arc<crate::telephone_replacement::media::Policy>),
}

pub(crate) struct SipCutPath {
    leg: CutLeg,
    pub(crate) owner: CutOwner,
    pub(crate) request: connect_store::SipCutRequest,
    edge: SelectedRtpEdge,
}

impl CutLeg {
    fn routes(&self) -> connect_protocol::Result<&PacketRoutes> {
        match self {
            Self::Initial(leg) => Ok(leg.installed_routes()),
            Self::Established(leg) => leg.installed_routes().map_err(packet_prepare_error),
        }
    }
}

impl SipCutPath {
    pub(crate) fn stage(
        &self,
        candidate: &Arc<Connection>,
        store: &Store,
        attempt: &connect_store::NativeReplacementCommitAttempt,
        scene: &connect_store::NativeReplacementSceneRead,
        publication: PeerCutPublication,
    ) -> connect_protocol::Result<StagedSipRoute> {
        let routes = self.leg.routes()?;
        let permit = store.stage_native_replacement_sip_cut(attempt, scene, &self.request)?;
        routes.stage(
            Requested::pair(candidate, &self.edge),
            &self.owner,
            permit,
            Visibility::Managed(publication),
        )
    }
}

impl StagedSipRoute {
    pub(crate) fn ready(&self) -> bool {
        self.route.lease.epoch.ready()
    }
}

impl Drop for StagedSipRoute {
    fn drop(&mut self) {
        if !self.publication.published() {
            self.route.permit.retire();
        }
    }
}

impl rvoip_core::staged_streams::StagedRtpAuthority for StagedSipRoute {
    fn commit(&mut self) {
        if let Visibility::Control(publication) = &self.publication {
            publication.store(true, Ordering::Release);
        }
    }
}

struct PeerFacts<'a> {
    projection: &'a PeerConnectionProjection,
    may_subscribe: bool,
}

pub(crate) struct Requested<'a> {
    pub(crate) native: Option<&'a Arc<Connection>>,
    pub(crate) direction: Direction,
    pub(crate) target: &'a SelectedRtpPort,
    pub(crate) source: Option<&'a SelectedRtpPort>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Direction {
    Publish,
    IntoSip,
    OutOfSip,
}

impl Direction {
    // Move the leg's existing grant out of its packet view. A paired
    // native receiver cannot contribute authority for the SIP publisher.
    fn packet_owner(self, mut owner: MediaOwner) -> (MediaOwner, bool) {
        let control = std::mem::take(&mut owner.may_control);
        (owner, self == Self::Publish && control)
    }
}

#[test]
fn retained_sip_publisher_control_never_grants_packet_control_or_uses_a_receiver_grant() {
    use rvoip_core::ids::{ConversationId, SessionId};
    let mut phone = crate::canonical_media::test_owner::owner(
        "line",
        &ConversationId::from_string("room"),
        &SessionId::from_string("call"),
        &ConnectionId::from_string("phone"),
    );
    let (packet, granted) = Direction::Publish.packet_owner(phone.clone());
    assert!(granted && !packet.may_control);
    for direction in [Direction::OutOfSip, Direction::IntoSip] {
        let (packet, granted) = direction.packet_owner(phone.clone());
        assert!(!granted && !packet.may_control);
    }
    phone.may_control = false;
    for direction in [Direction::Publish, Direction::IntoSip] {
        let (packet, granted) = direction.packet_owner(phone.clone());
        assert!(!granted && !packet.may_control);
    }
}

impl<'a> Requested<'a> {
    pub(crate) fn publish(port: &'a SelectedRtpPort) -> Self {
        Self {
            native: None,
            direction: Direction::Publish,
            target: port,
            source: None,
        }
    }

    pub(crate) fn pair(native: &'a Arc<Connection>, edge: &'a SelectedRtpEdge) -> Self {
        Self {
            native: Some(native),
            direction: if edge.target.transport == Transport::Sip {
                Direction::IntoSip
            } else {
                Direction::OutOfSip
            },
            target: &edge.target,
            source: Some(&edge.source),
        }
    }

    pub(crate) fn cut_request(
        &self,
        phone: connect_store::SipCutPeer,
    ) -> connect_protocol::Result<connect_store::SipCutRequest> {
        let native = match self.direction {
            Direction::IntoSip => self.source.ok_or_else(connect_protocol::Error::forbidden)?,
            Direction::OutOfSip => self.target,
            Direction::Publish => return Err(connect_protocol::Error::forbidden()),
        };
        Ok(connect_store::SipCutRequest {
            phone,
            native_audio: audio(native)?,
        })
    }

    fn key(&self) -> Option<&ConnectionId> {
        match self.direction {
            Direction::Publish => None,
            Direction::IntoSip => self.source.map(|port| &port.connection),
            Direction::OutOfSip => Some(&self.target.connection),
        }
    }

    pub(super) fn compose(
        &self,
        mut phone: MediaOwner,
        role: &str,
        read: Option<PeerFacts<'_>>,
    ) -> connect_protocol::Result<Sides> {
        let sip_port = if self.direction == Direction::OutOfSip {
            self.source.ok_or_else(connect_protocol::Error::forbidden)?
        } else {
            self.target
        };
        if sip_port.transport != Transport::Sip
            || phone.connection.connection() != &sip_port.connection
            || phone.connection.generation() != sip_port.binding.connection_generation
        {
            return Err(connect_protocol::Error::forbidden());
        }
        if self.direction != Direction::Publish {
            phone.may_control = false;
        }
        match (self.direction, self.native, read) {
            (Direction::Publish, None, None) => Ok(Sides {
                target: phone,
                source: None,
                phone_role: role.into(),
                source_may_publish: connect_protocol::session_control::role_permits_rtp_source(
                    role,
                ),
            }),
            (direction, Some(entry), Some(read)) => {
                let (port, receiving) = if direction == Direction::OutOfSip {
                    if !read.may_subscribe {
                        return Err(connect_protocol::Error::forbidden());
                    }
                    (self.target, true)
                } else {
                    (
                        self.source.ok_or_else(connect_protocol::Error::forbidden)?,
                        false,
                    )
                };
                if port.connection.as_str() != entry.origin.runtime_connection_id()
                    || port.binding.connection_generation != entry.origin.generation()
                {
                    return Err(connect_protocol::Error::forbidden());
                }
                let native = entry
                    .owner(read.projection, &entry.principal, receiving)
                    .and_then(|owner| {
                        entry
                            .activation()?
                            .ok_or(StreamControlError::NotReady)?
                            .current(owner)
                    })
                    .map_err(packet_prepare_error)?;
                if receiving {
                    Ok(Sides {
                        target: native,
                        source: Some(phone),
                        phone_role: role.into(),
                        source_may_publish:
                            connect_protocol::session_control::role_permits_rtp_source(role),
                    })
                } else {
                    phone.may_route_source = true;
                    if !phone.send_media.contains(&Medium::Audio) {
                        return Err(connect_protocol::Error::forbidden());
                    }
                    Ok(Sides {
                        target: phone,
                        source: Some(native),
                        phone_role: role.into(),
                        source_may_publish:
                            connect_protocol::session_control::role_permits_rtp_source(
                                &read.projection.presence_role,
                            ),
                    })
                }
            }
            _ => Err(connect_protocol::Error::forbidden()),
        }
    }
}

pub(crate) fn audio(port: &SelectedRtpPort) -> connect_protocol::Result<EstablishedRtpFormat> {
    let negotiated = &port.binding.negotiated;
    if negotiated.requested.medium != Medium::Audio {
        return Err(connect_protocol::Error::forbidden());
    }
    let MediaFormat::Encoded { name, .. } = &negotiated.format else {
        return Err(connect_protocol::Error::forbidden());
    };
    EstablishedRtpFormat::new("audio", name)
}

impl PacketRoutes {
    pub(crate) fn private_audio_is_retired(&self) -> bool {
        self.private_retired.load(Ordering::Acquire)
    }

    pub(super) fn private_audio_retirement(&self) -> Arc<AtomicBool> {
        self.private_retired.clone()
    }

    pub(crate) fn current_cut_owner(&self) -> ControlResult<CutOwner> {
        let paths = self.paths.snapshot().map_err(denied)?;
        let route = paths
            .publish
            .iter()
            .find(|route| route.lease.epoch.selected())
            .ok_or(StreamControlError::NotReady)?;
        Ok(CutOwner {
            owner: route.lease.owner.clone(),
            principal: route.lease.principal.clone(),
            epoch: route.lease.epoch.clone(),
        })
    }

    fn stage(
        &self,
        requested: Requested<'_>,
        owner: &CutOwner,
        permit: connect_store::SipCutPermit,
        publication: Visibility,
    ) -> connect_protocol::Result<StagedSipRoute> {
        self.stage_with(requested, owner, permit, publication, false)
    }

    /// The same device may already hear this phone. Its present route keeps
    /// running until the switch, so that a handoff never interrupts it.
    fn stage_beside(
        &self,
        requested: Requested<'_>,
        owner: &CutOwner,
        permit: connect_store::SipCutPermit,
        publication: Visibility,
    ) -> connect_protocol::Result<StagedSipRoute> {
        self.stage_with(requested, owner, permit, publication, true)
    }

    fn stage_with(
        &self,
        requested: Requested<'_>,
        owner: &CutOwner,
        permit: connect_store::SipCutPermit,
        publication: Visibility,
        beside: bool,
    ) -> connect_protocol::Result<StagedSipRoute> {
        let member = permit.phone_member();
        if !owner.is_current()
            || owner.owner.member.participant().as_str() != member.participant_id
            || owner.owner.member.identity().as_str() != member.identity_id
            || owner.owner.member.epoch() != member.membership_epoch
            || (requested.direction == Direction::IntoSip && !permit.phone_may_receive())
        {
            return Err(connect_protocol::Error::forbidden());
        }
        let payload = requested.compose(
            owner.owner.clone(),
            permit.phone_role(),
            Some(PeerFacts {
                projection: permit.native(),
                may_subscribe: permit.native_may_receive(),
            }),
        )?;
        let route = self.bind(
            requested,
            owner.epoch.stop.clone(),
            &owner.principal,
            permit.into_binding(payload),
            Some(publication.clone()),
            beside,
        )?;
        Ok(StagedSipRoute { route, publication })
    }

    pub(crate) fn install(
        &self,
        request: Requested<'_>,
        stop: CancellationToken,
        sip_principal: &AuthenticatedPrincipal,
        authorize: impl FnOnce(
            Option<(&Arc<NativeMediaOrigin>, &EstablishedRtpFormat)>,
            &mut dyn FnMut(
                MediaOwner,
                &str,
                Option<&NativeMediaRead>,
            ) -> connect_protocol::Result<Sides>,
        ) -> connect_protocol::Result<SipEstablishedMedia<Sides>>,
    ) -> connect_protocol::Result<()> {
        let key = request.key();
        let current = self
            .paths
            .snapshot()
            .map_err(|_| connect_protocol::Error::storage())?;
        if current
            .routes(request.direction, key)
            .iter()
            .any(|route| route.matches_request(&request))
        {
            return Ok(());
        }
        let target_format = audio(request.target)?;
        let source_format = request.source.map(audio).transpose()?;
        let selected = match request.direction {
            Direction::Publish => None,
            Direction::IntoSip => source_format.as_ref(),
            Direction::OutOfSip => Some(&target_format),
        };
        let native_origin = request.native.map(|native| &native.origin);
        let mut compose = |phone: MediaOwner, role: &str, read: Option<&NativeMediaRead>| {
            request.compose(
                phone,
                role,
                read.map(|read| PeerFacts {
                    projection: read.target(),
                    may_subscribe: read.permits_subscriptions(),
                }),
            )
        };
        let permit = authorize(native_origin.zip(selected), &mut compose)?;
        self.bind(request, stop, sip_principal, permit, None, false)
            .map(|_| ())
    }

    fn bind(
        &self,
        request: Requested<'_>,
        stop: CancellationToken,
        sip_principal: &AuthenticatedPrincipal,
        permit: SipEstablishedMedia<Sides>,
        cut: Option<Visibility>,
        beside: bool,
    ) -> connect_protocol::Result<Arc<Installed>> {
        let key = request.key();
        let installed = Installed::from_permit(&request, stop, sip_principal, permit, cut)?;
        let mut paths = self.paths.try_lock().map_err(|error| match error {
            std::sync::TryLockError::WouldBlock => {
                packet_prepare_error(StreamControlError::NotReady)
            }
            std::sync::TryLockError::Poisoned(_) => connect_protocol::Error::storage(),
        })?;
        paths.prune();
        if paths.publish.len()
            + paths.into_sip.values().map(Vec::len).sum::<usize>()
            + paths.out_of_sip.values().map(Vec::len).sum::<usize>()
            >= 1024
        {
            return Err(connect_protocol::Error::new(
                "capacity-exceeded",
                "Installed SIP route capacity exhausted",
            ));
        }
        let routes = paths.routes_mut(request.direction, key);
        if let Some(existing) = routes.iter().find(|route| {
            route.matches_request(&request) && !(beside && route.lease.epoch.selected())
        }) {
            return if installed.lease.epoch.cut.is_some() {
                Err(connect_protocol::Error::forbidden())
            } else {
                Ok(existing.clone())
            };
        }
        routes.push(installed.clone());
        Ok(installed)
    }

    pub(crate) fn admit(
        &self,
        direction: Direction,
        scope: &MediaScope<'_>,
        transport: Transport,
        binding: &ReadyMediaBinding,
    ) -> Admit {
        let (key, source) = match (direction, &scope.purpose) {
            (Direction::Publish, MediaPurpose::Publish) => (None, None),
            (Direction::IntoSip, MediaPurpose::Receive { source }) => {
                (Some(&source.connection), Some(*source))
            }
            (Direction::OutOfSip, MediaPurpose::Receive { source }) => {
                (Some(scope.connection), Some(*source))
            }
            _ => return Err(StreamControlError::Authority),
        };
        let paths = self.paths.snapshot().map_err(denied)?;
        let mut refusal = StreamControlError::Authority;
        for route in paths.routes(direction, key) {
            match route.admit(scope, source, transport, binding) {
                Ok(lease) => return Ok(lease),
                Err(StreamControlError::MetadataBusy) => refusal = StreamControlError::MetadataBusy,
                Err(_) => {}
            }
        }
        Err(refusal)
    }

    pub(crate) fn current_publish_role(&self) -> Option<String> {
        self.current_publish_lease().map(|(role, _)| role)
    }
    pub(crate) fn current_publish_lease(&self) -> Option<(String, i64)> {
        self.paths
            .snapshot()
            .ok()?
            .publish
            .iter()
            .find_map(|route| {
                route
                    .lease
                    .epoch
                    .selected()
                    .then(|| {
                        route.permit.admit().ok().map(|facts| {
                            (facts.phone_role.clone(), route.lease.expires.timestamp())
                        })
                    })
                    .flatten()
            })
    }

    /// When the first lease that is still running ends (Unix seconds).
    pub(crate) fn next_expiry(&self) -> Option<i64> {
        let now = chrono::Utc::now();
        let paths = self.paths.snapshot().ok()?;
        paths
            .publish
            .iter()
            .chain(paths.into_sip.values().flatten())
            .chain(paths.out_of_sip.values().flatten())
            .map(|route| route.lease.expires)
            .filter(|expires| *expires > now)
            .min()
            .map(|expires| expires.timestamp())
    }
    pub(crate) fn needs_refresh(&self) -> bool {
        let Ok(paths) = self.paths.snapshot() else {
            return false;
        };
        paths
            .publish
            .iter()
            .chain(paths.into_sip.values().flatten())
            .chain(paths.out_of_sip.values().flatten())
            .any(|route| {
                route.permit.is_terminal()
                    && !route.target.is_retired()
                    && route
                        .source
                        .as_ref()
                        .is_none_or(|source| !source.is_retired())
            })
    }
}

impl Installed {
    pub(super) fn from_permit(
        request: &Requested<'_>,
        stop: CancellationToken,
        sip_principal: &AuthenticatedPrincipal,
        permit: SipEstablishedMedia<Sides>,
        cut: Option<Visibility>,
    ) -> connect_protocol::Result<Arc<Self>> {
        let expires = chrono::DateTime::from_timestamp(permit.expires_at(), 0)
            .ok_or_else(connect_protocol::Error::forbidden)?;
        let sides = permit.admit()?;
        let (packet, publisher_control) = request.direction.packet_owner(sides.target.clone());
        let lease = Arc::new(Lease {
            owner: packet,
            principal: if request.direction == Direction::OutOfSip {
                request
                    .native
                    .ok_or_else(connect_protocol::Error::forbidden)?
                    .principal
                    .clone()
            } else {
                sip_principal.clone()
            },
            expires,
            epoch: Arc::new(Epoch {
                authority: permit.packet_epoch(),
                publisher_control,
                source_may_publish: sides.source_may_publish,
                target_port: request.target.clone(),
                source_port: request.source.cloned(),
                stop,
                cut,
                credential: Default::default(),
            }),
        });
        Ok(Arc::new(Self {
            source_member: sides.source.as_ref().map(|source| source.member.clone()),
            permit,
            target: request.target.clone(),
            source: request.source.cloned(),
            lease,
            native: request.native.map(Arc::downgrade).map(Into::into),
        }))
    }

    pub(super) fn ready(&self) -> bool {
        self.lease.epoch.ready()
    }

    #[cfg(feature = "test-support")]
    pub(super) fn epoch_observation_for_test(&self) -> serde_json::Value {
        serde_json::json!({
            "kind": "sip",
            "store_current": self.lease.epoch.authority.current(),
            "store_terminal": self.permit.is_terminal(),
            "lease_current": self.lease.epoch.current(),
            "lease_expires_at": self.lease.expires.timestamp(),
            "port_retired": self.port_retired(),
            "stop_cancelled": self.lease.epoch.stop.is_cancelled(),
            "cut_current": self.lease.epoch.cut.as_ref().is_none_or(Visibility::published),
            "credential_current": self.lease.epoch.credential.current(),
        })
    }

    pub(super) fn retire(&self) {
        self.permit.retire();
    }

    pub(super) fn port_retired(&self) -> bool {
        self.target.is_retired()
            || self
                .source
                .as_ref()
                .is_some_and(SelectedRtpPort::is_retired)
    }

    pub(super) fn is_terminal(&self) -> bool {
        self.permit.is_terminal()
    }

    pub(super) fn admit(
        &self,
        scope: &MediaScope<'_>,
        source: Option<&MediaSource>,
        transport: Transport,
        binding: &ReadyMediaBinding,
    ) -> Admit {
        if !self.names(scope, source, transport, binding) {
            Err(StreamControlError::Authority)
        } else if self.lease.epoch.current() {
            Ok(self.lease.clone())
        } else if self.lease.epoch.paused() {
            // A change of the Session is being saved. The packet may wait for
            // it, within its own age.
            Err(scope.paused_by(self.lease.epoch.clone()))
        } else {
            Err(StreamControlError::Authority)
        }
    }

    fn names(
        &self,
        scope: &MediaScope<'_>,
        source: Option<&MediaSource>,
        transport: Transport,
        binding: &ReadyMediaBinding,
    ) -> bool {
        let owner = &self.lease.owner;
        owner.connection.connection() == scope.connection
            && owner.member.conversation() == scope.conversation
            && owner.presence.session() == scope.session
            && rvoip_core::staged_streams::reliable_data::same_credential(
                &self.lease.principal,
                scope.principal,
            )
            && self.target.matches(transport, binding)
            && match (self.source.as_ref(), self.source_member.as_ref(), source) {
                (None, None, None) => true,
                (Some(port), Some(member), Some(source)) => {
                    port.matches_source(source)
                        && source.conversation == *member.conversation()
                        && source.session == *self.lease.owner.presence.session()
                        && source.participant == *member.participant()
                        && source.membership_epoch == member.epoch()
                }
                _ => false,
            }
    }

    fn matches_request(&self, request: &Requested<'_>) -> bool {
        (match (&self.native, request.native) {
            (None, None) => true,
            (Some(old), Some(next)) => old.is(next),
            _ => false,
        }) && !self.permit.is_terminal()
            && self
                .target
                .matches(request.target.transport, &request.target.binding)
            && match (self.source.as_ref(), request.source) {
                (None, None) => true,
                (Some(actual), Some(request)) => {
                    actual.matches(request.transport, &request.binding)
                }
                _ => false,
            }
    }
}

impl Paths {
    fn prune(&mut self) {
        let retain = |routes: &mut Vec<Route>| {
            routes.retain(|route| {
                !route.permit.is_terminal()
                    && !route.target.is_retired()
                    && !route
                        .source
                        .as_ref()
                        .is_some_and(SelectedRtpPort::is_retired)
            });
            !routes.is_empty()
        };
        retain(&mut self.publish);
        self.into_sip.retain(|_, routes| retain(routes));
        self.out_of_sip.retain(|_, routes| retain(routes));
    }

    fn routes(&self, direction: Direction, key: Option<&ConnectionId>) -> &[Route] {
        match direction {
            Direction::Publish => &self.publish,
            Direction::IntoSip => key
                .and_then(|id| self.into_sip.get(id))
                .map_or(&[], Vec::as_slice),
            Direction::OutOfSip => key
                .and_then(|id| self.out_of_sip.get(id))
                .map_or(&[], Vec::as_slice),
        }
    }

    fn routes_mut(&mut self, direction: Direction, key: Option<&ConnectionId>) -> &mut Vec<Route> {
        match direction {
            Direction::Publish => &mut self.publish,
            Direction::IntoSip => self
                .into_sip
                .entry(key.expect("checked SIP input").clone())
                .or_default(),
            Direction::OutOfSip => self
                .out_of_sip
                .entry(key.expect("checked SIP output").clone())
                .or_default(),
        }
    }
}

impl Policy {
    fn sip_cut_leg(
        &self,
        phone: &ConnectionId,
    ) -> ControlResult<(CutLeg, CutOwner, connect_store::SipCutPeer)> {
        Ok(if let Some(leg) = self.initial_target(phone)? {
            if !leg.uses_installed_rtp() {
                return Err(StreamControlError::Authority);
            }
            let owner = leg.installed_routes().current_cut_owner()?;
            let origin = connect_store::SipCutPeer::Initial(leg.origin()?);
            (CutLeg::Initial(leg), owner, origin)
        } else {
            let leg = self
                .telephone_target(phone)?
                .ok_or(StreamControlError::Authority)?;
            if !leg.uses_installed_rtp() {
                return Err(StreamControlError::Authority);
            }
            let owner = leg.installed_routes()?.current_cut_owner()?;
            let origin = connect_store::SipCutPeer::Established(
                leg.established_origin()
                    .ok_or(StreamControlError::Authority)?,
            );
            (CutLeg::Established(leg), owner, origin)
        })
    }

    pub(crate) fn sip_paths_for_native_cut(
        &self,
        candidate: &Arc<Connection>,
        edges: &[SelectedRtpEdge],
    ) -> ControlResult<Vec<SipCutPath>> {
        let id = candidate.origin.runtime_connection_id();
        let mut paths = Vec::new();
        for edge in edges {
            let phone = match (&edge.target, &edge.source) {
                (target, source)
                    if target.transport == Transport::Sip && source.connection.as_str() == id =>
                {
                    &target.connection
                }
                (target, source)
                    if source.transport == Transport::Sip && target.connection.as_str() == id =>
                {
                    &source.connection
                }
                _ => continue,
            };
            let (leg, owner, origin) = self.sip_cut_leg(phone)?;
            let request = Requested::pair(candidate, edge)
                .cut_request(origin)
                .map_err(packet_authority_error)?;
            paths.push(SipCutPath {
                leg,
                owner,
                request,
                edge: edge.clone(),
            });
        }
        Ok(paths)
    }

    pub(super) fn current_sip_rtp_packet(
        &self,
        scope: &MediaScope<'_>,
        transport: Transport,
        binding: &ReadyMediaBinding,
    ) -> Option<Admit> {
        let (id, direction) = match (transport, &scope.purpose) {
            (Transport::Sip, MediaPurpose::Publish) => (scope.connection, Direction::Publish),
            (Transport::Sip, MediaPurpose::Receive { .. }) => {
                (scope.connection, Direction::IntoSip)
            }
            (_, MediaPurpose::Receive { source }) => (&source.connection, Direction::OutOfSip),
            _ => return None,
        };
        match self.initial_target(id) {
            Ok(Some(leg)) if leg.installed_routes().private_audio_is_retired() => {
                return Some(Err(StreamControlError::Authority));
            }
            Ok(Some(leg)) if leg.uses_installed_rtp() => {
                return Some(leg.installed_rtp(direction, scope, transport, binding))
            }
            Ok(_) => {}
            Err(error) => return Some(Err(error)),
        }
        match self.telephone_target(id) {
            Ok(Some(leg)) => {
                if let Some(programme) = leg.selected_programme_packet(scope, transport, binding) {
                    return Some(programme);
                }
                if leg.uses_installed_rtp() {
                    return Some(leg.installed_routes().and_then(|routes| {
                        if routes.private_audio_is_retired() {
                            return Err(StreamControlError::Authority);
                        }
                        leg.installed_rtp(direction, scope, transport, binding)
                    }));
                }
                None
            }
            Ok(None) => None,
            Err(error) => Some(Err(error)),
        }
    }
}

pub(crate) fn packet_prepare_error(error: StreamControlError) -> connect_protocol::Error {
    match error {
        StreamControlError::NotReady | StreamControlError::MetadataBusy => {
            connect_protocol::Error::new("authority-busy", "Installed SIP RTP binding is not ready")
        }
        _ => connect_protocol::Error::forbidden(),
    }
}

/// Pre-register a real SIP input/output edge picked by the existing signed
/// Core change. That same control guard decides when the exact new Port is
/// selected; refusal only discards this unpublished registration.
pub(super) fn stage_sip_selected(
    policy: &Policy,
    native: &Arc<Connection>,
    original: &NativeMediaRead,
    edge: &SelectedRtpEdge,
    source: Option<&super::sources::StreamSource>,
) -> ControlResult<Option<Box<dyn rvoip_core::staged_streams::StagedRtpAuthority>>> {
    use super::sources::StreamSource;
    let id = native.origin.runtime_connection_id();
    let phone = match (&edge.target, &edge.source) {
        (target, source)
            if target.transport == Transport::Sip && source.connection.as_str() == id =>
        {
            &target.connection
        }
        (target, source)
            if source.transport == Transport::Sip && target.connection.as_str() == id =>
        {
            &source.connection
        }
        _ => return Ok(None),
    };
    let (leg, read) = match source {
        Some(StreamSource::Initial(leg, read)) if leg.connection() == *phone => {
            (CutLeg::Initial(leg.clone()), read.native())
        }
        Some(StreamSource::Telephone(leg, read)) if leg.connection()? == *phone => {
            (CutLeg::Established(leg.clone()), read.native())
        }
        Some(_) => return Err(StreamControlError::Authority),
        None => {
            let leg = if let Some(initial) = policy.initial_target(phone)? {
                CutLeg::Initial(initial)
            } else {
                CutLeg::Established(
                    policy
                        .telephone_target(phone)?
                        .ok_or(StreamControlError::Authority)?,
                )
            };
            (leg, original)
        }
    };
    let (paths, origin) = match &leg {
        CutLeg::Initial(leg) if leg.uses_installed_rtp() => (
            leg.installed_routes(),
            connect_store::SipCutPeer::Initial(leg.origin()?),
        ),
        CutLeg::Established(leg) if leg.uses_installed_rtp() => (
            leg.installed_routes()?,
            connect_store::SipCutPeer::Established(
                leg.established_origin()
                    .ok_or(StreamControlError::Authority)?,
            ),
        ),
        _ => return Ok(None),
    };
    let request = Requested::pair(native, edge);
    let published = paths.paths.snapshot().map_err(denied)?;
    if published
        .routes(request.direction, request.key())
        .iter()
        .any(|route| route.matches_request(&request) && route.lease.epoch.selected())
    {
        return Ok(None);
    }
    let owner = paths.current_cut_owner()?;
    let store_request = request
        .cut_request(origin)
        .map_err(packet_authority_error)?;
    let permit = policy
        .store
        .try_stage_native_stream_sip_pair(&native.origin, &store_request, read)
        .map_err(packet_authority_error)?;
    let staged = paths
        .stage(
            request,
            &owner,
            permit,
            Visibility::Control(Arc::new(AtomicBool::new(false))),
        )
        .map_err(packet_authority_error)?;
    Ok(Some(Box::new(staged)))
}
