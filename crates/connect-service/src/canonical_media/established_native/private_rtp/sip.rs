//! Install both directions of one SIP/signed-native private audio scene.
use super::*;
use crate::canonical_media::sip_installed::{
    audio, Direction, Installed, Requested, Sides, Visibility,
};
use connect_store::{SipAudienceRead, SipCutPeer, SipPrivateRequest};
use tokio_util::sync::CancellationToken;

type Routes = BTreeMap<Pair, PrivateRoute>;
type Members = BTreeMap<ConnectionId, Member>;

struct Phone {
    origin: SipCutPeer,
    principal: AuthenticatedPrincipal,
    owner: MediaOwner,
    stop: CancellationToken,
    member: Member,
}

impl Phone {
    fn selected(
        policy: &Policy,
        port: &SelectedRtpPort,
        read: &NativeConsultationRead,
    ) -> ControlResult<Self> {
        if let Some(leg) = policy.initial_target(&port.connection)? {
            let origin = leg.origin()?;
            let read = read
                .sip(origin.connection_id())
                .ok_or(StreamControlError::Authority)?;
            let SipAudienceRead::Initial(observed) = read.as_ref() else {
                return Err(StreamControlError::Authority);
            };
            return Ok(Self {
                origin: SipCutPeer::Initial(origin),
                principal: leg.target.principal.clone(),
                owner: leg.owner(observed)?,
                stop: leg.cancel.clone(),
                member: Member {
                    physical: Physical::InitialSip(Arc::downgrade(&leg)),
                    retired: leg.installed_routes().private_audio_retirement(),
                },
            });
        }
        if let Some((line, party)) = policy.moved_line(&port.connection)? {
            let read = read
                .sip(line.public())
                .ok_or(StreamControlError::Authority)?;
            let SipAudienceRead::Installed(observed) = read.as_ref() else {
                return Err(StreamControlError::Authority);
            };
            return Ok(Self {
                origin: SipCutPeer::Installed(observed.origin().clone()),
                principal: party.principal().clone(),
                owner: party.owner(),
                stop: line.ended(),
                member: Member {
                    physical: Physical::InstalledSip(Arc::downgrade(&line)),
                    retired: Arc::default(),
                },
            });
        }
        let leg = policy
            .telephone_target(&port.connection)?
            .ok_or(StreamControlError::Authority)?;
        let origin = leg
            .established_origin()
            .ok_or(StreamControlError::NotReady)?;
        let read = read
            .sip(&origin.snapshot().connection_id)
            .ok_or(StreamControlError::Authority)?;
        let SipAudienceRead::Established(observed) = read.as_ref() else {
            return Err(StreamControlError::Authority);
        };
        let installed = leg.installed_routes()?;
        Ok(Self {
            origin: SipCutPeer::Established(origin),
            principal: leg.principal()?,
            owner: leg.established_owner(observed)?,
            stop: installed.current_cut_owner()?.stop(),
            member: Member {
                physical: Physical::EstablishedSip(Arc::downgrade(&leg)),
                retired: installed.private_audio_retirement(),
            },
        })
    }
}

#[derive(Clone)]
struct Selected {
    phone: Arc<Phone>,
    native: Arc<Connection>,
    direction: Direction,
    target: SelectedRtpPort,
    source: Option<SelectedRtpPort>,
    visibility: Visibility,
    request: SipPrivateRequest,
}

#[derive(Clone)]
pub(super) struct Route {
    selected: Arc<Selected>,
    pub(super) packet: Arc<Installed>,
}

impl Selected {
    fn bind(
        &self,
        permit: connect_store::SipCutPermit,
    ) -> connect_protocol::Result<Arc<Installed>> {
        let mut phone = self.phone.owner.clone();
        let member = permit.phone_member();
        if phone.member.identity().as_str() != member.identity_id
            || phone.member.participant().as_str() != member.participant_id
            || phone.member.epoch() != member.membership_epoch
            || self.phone.stop.is_cancelled()
            || self.phone.member.retired.load(Ordering::Acquire)
            || !permit.phone_may_receive()
        {
            return Err(connect_protocol::Error::forbidden());
        }
        phone.may_control = false;
        let requested = Requested {
            native: (self.direction != Direction::Publish).then_some(&self.native),
            direction: self.direction,
            target: &self.target,
            source: self.source.as_ref(),
        };
        let (target, source) = match self.direction {
            Direction::Publish => (phone, None),
            Direction::IntoSip => {
                let source = self
                    .source
                    .as_ref()
                    .ok_or_else(connect_protocol::Error::forbidden)?;
                let native = physical_owner(&self.native, permit.native(), false, &[source], true)?;
                phone.may_route_source = true;
                (phone, Some(native))
            }
            Direction::OutOfSip => {
                if !permit.native_may_receive() {
                    return Err(connect_protocol::Error::forbidden());
                }
                let native =
                    physical_owner(&self.native, permit.native(), true, &[&self.target], true)?;
                (native, Some(phone))
            }
        };
        let source_role = match self.direction {
            Direction::IntoSip => &permit.native().presence_role,
            Direction::Publish | Direction::OutOfSip => permit.phone_role(),
        };
        let payload = Sides {
            target,
            source,
            phone_role: permit.phone_role().into(),
            source_may_publish: connect_protocol::session_control::role_permits_rtp_source(
                source_role,
            ),
        };
        Installed::from_permit(
            &requested,
            self.phone.stop.clone(),
            &self.phone.principal,
            permit.into_binding(payload),
            Some(self.visibility.clone()),
        )
    }
}

impl Route {
    pub(super) fn for_credential_refresh(
        &self,
        store: &Store,
        plan: &connect_store::NativeCredentialRefreshPlan,
        attempt: &connect_store::NativeCredentialRefreshAttempt,
        proof: &connect_store::PeerAuthorityGuard,
        private: &Arc<NativePrivateConsultationSeal>,
        origins: &[Arc<NativeMediaOrigin>],
        choices: &BTreeMap<ConnectionId, Arc<Connection>>,
    ) -> connect_protocol::Result<Option<Self>> {
        let mut selected = self.selected.as_ref().clone();
        if let Some(native) = choices.get(&ConnectionId::from_string(
            selected.native.origin.runtime_connection_id(),
        )) {
            selected.native = native.clone();
            selected.request.native = native.origin.clone();
        }
        let selected = Arc::new(selected);
        let Some(permit) = store.stage_sip_private_credential_audio(
            plan,
            attempt,
            proof,
            &selected.request,
            private,
            origins,
        )?
        else {
            return Ok(None);
        };
        let packet = selected.bind(permit)?;
        Ok(Some(Self { selected, packet }))
    }

    pub(super) fn renew(
        &self,
        store: &Store,
        private: &Arc<NativePrivateConsultationSeal>,
    ) -> connect_protocol::Result<Self> {
        let permit = store.install_confirmed_sip_private_audio(&self.selected.request, private)?;
        Ok(Self {
            selected: self.selected.clone(),
            packet: self.selected.bind(permit)?,
        })
    }
}

pub(super) fn stage_mixed_routes(
    policy: &Policy,
    read: &NativeConsultationRead,
    seal: &Arc<NativePrivateConsultationSeal>,
    edges: &[SelectedRtpEdge],
    alive: &Arc<AtomicBool>,
    cut: &Arc<CutVisibility>,
    restoration: &Restoration,
) -> ControlResult<(Routes, Members, ConnectionId)> {
    let to_phone = edges
        .iter()
        .find(|edge| {
            edge.target.transport == Transport::Sip && edge.source.transport != Transport::Sip
        })
        .ok_or(StreamControlError::Authority)?;
    let from_phone = edges
        .iter()
        .find(|edge| {
            edge.source.transport == Transport::Sip && edge.target.transport != Transport::Sip
        })
        .ok_or(StreamControlError::Authority)?;
    if to_phone.target.connection != from_phone.source.connection
        || from_phone.target.connection != to_phone.source.connection
    {
        return Err(StreamControlError::Authority);
    }
    let phone = Arc::new(Phone::selected(policy, &to_phone.target, read)?);
    let native = policy.entry(&from_phone.target.connection)?;
    let primary = match read.origin().request().connection_id.as_deref() {
        Some(id) if id == native.origin.connection_id() => to_phone.source.connection.clone(),
        Some(id) if id == phone.origin.connection_id() => to_phone.target.connection.clone(),
        _ => return Err(StreamControlError::Authority),
    };
    if phone.origin.runtime_connection_id() != to_phone.target.connection.as_str()
        || !seal.selected_pair(
            phone.origin.connection_id(),
            Some(native.origin.connection_id()),
        )
        || [
            to_phone.target.binding.connection_generation,
            from_phone.source.binding.connection_generation,
        ]
        .into_iter()
        .any(|generation| generation != phone.origin.generation())
    {
        return Err(StreamControlError::Authority);
    }
    let members = BTreeMap::from([
        (to_phone.target.connection.clone(), phone.member.clone()),
        (to_phone.source.connection.clone(), Member::new(&native)),
    ]);
    let visibility = Visibility::Private {
        start: cut.publication.clone(),
        alive: alive.clone(),
        exit: restoration.clone(),
    };
    let mut routes = BTreeMap::new();
    for (direction, sip, native_port, target, source) in [
        (
            Direction::Publish,
            &from_phone.source,
            &from_phone.target,
            &from_phone.source,
            None,
        ),
        (
            Direction::IntoSip,
            &to_phone.target,
            &to_phone.source,
            &to_phone.target,
            Some(&to_phone.source),
        ),
        (
            Direction::OutOfSip,
            &from_phone.source,
            &from_phone.target,
            &from_phone.target,
            Some(&from_phone.source),
        ),
    ] {
        let request = SipPrivateRequest {
            phone: phone.origin.clone(),
            native: native.origin.clone(),
            phone_audio: audio(sip).map_err(packet_authority_error)?,
            native_audio: audio(native_port).map_err(packet_authority_error)?,
        };
        let selected = Arc::new(Selected {
            phone: phone.clone(),
            native: native.clone(),
            direction,
            target: target.clone(),
            source: source.cloned(),
            visibility: visibility.clone(),
            request,
        });
        let permit = policy
            .store
            .stage_sip_private_audio(&selected.request, seal, read)
            .map_err(packet_authority_error)?;
        let packet = selected.bind(permit).map_err(packet_authority_error)?;
        routes.insert(
            (
                target.connection.clone(),
                source.map(|port| port.connection.clone()),
            ),
            PrivateRoute::Sip(Route { selected, packet }),
        );
    }
    let native_route = build_private_route(
        &policy.store,
        Some(read),
        seal,
        &native,
        None,
        RtpRouteSelection::Publish(vec![to_phone.source.clone()]),
        alive,
        cut,
        restoration,
    )
    .map_err(packet_authority_error)?;
    routes.insert(
        (to_phone.source.connection.clone(), None),
        PrivateRoute::Signed(native_route),
    );
    Ok((routes, members, primary))
}
