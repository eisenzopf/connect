//! Exact signed peer used alongside a SIP route. A phone grant cannot supply
//! the signed peer's identity, lifetime, codec or audience permission.
use super::*;

pub(crate) struct EstablishedSipPeer {
    pub(crate) view: PeerConnectionProjection,
    pub(crate) scopes: Vec<AuthorityScope>,
    pub(crate) keys: BTreeSet<Key>,
    pub(crate) may_subscribe: bool,
    pub(crate) expires_at: i64,
    pub(crate) actor: crate::Actor,
    audio_format: EstablishedRtpFormat,
}

impl EstablishedSipPeer {
    pub(crate) fn covers(&self, current: &Self) -> bool {
        self.view.runtime_connection_id == current.view.runtime_connection_id
            && self.view.connection.generation == current.view.connection.generation
            && self.view.presence_role == current.view.presence_role
            && self.view.session.actor == current.view.session.actor
            && self.view.endpoint_address == current.view.endpoint_address
            && self.view.endpoint_transport == current.view.endpoint_transport
            && self.view.offer == current.view.offer
            && (!self.may_subscribe || current.may_subscribe)
            && self.audio_format == current.audio_format
            && self.expires_at <= current.expires_at
            && current.keys.is_subset(&self.keys)
    }

    pub(crate) fn matches_read(&self, read: &NativeMediaRead) -> bool {
        let view = read.target();
        read.current()
            && self.view.runtime_connection_id == view.runtime_connection_id
            && self.view.connection.generation == view.connection.generation
            && self.view.presence_role == view.presence_role
            && self.view.session.actor == view.session.actor
            && self.view.endpoint_address == view.endpoint_address
            && self.view.endpoint_transport == view.endpoint_transport
            && self.view.offer == view.offer
            && self.may_subscribe == read.permits_subscriptions()
    }
}

impl Store {
    pub(crate) fn established_sip_peer(
        &self,
        c: &Connection,
        origin: &NativeMediaOrigin,
        owner: &Arc<InstallationOwnership>,
        format: &EstablishedRtpFormat,
    ) -> Result<EstablishedSipPeer> {
        self.established_sip_peer_at_cut(c, origin, owner, format, None)
    }

    pub(crate) fn established_sip_peer_at_cut(
        &self,
        c: &Connection,
        origin: &NativeMediaOrigin,
        owner: &Arc<InstallationOwnership>,
        format: &EstablishedRtpFormat,
        activation: Option<&NativeReplacementActivation>,
    ) -> Result<EstablishedSipPeer> {
        let (view, scopes, expires_at, may_subscribe) = if let Some(activation) = activation {
            let checked = replacement_cut::check_route(self, c, activation, origin, None, owner)?;
            (
                checked.target,
                checked.scopes,
                checked.captured.expires_at,
                checked.may_subscribe,
            )
        } else {
            ordinary_origin(self, c, origin)?;
            let (view, _, scopes, expires_at) =
                views_for_with_runtime(self, c, origin, None, ReadPurpose::Media, Some(owner))?;
            (
                view,
                scopes,
                expires_at,
                subscription_permission(c, origin)?,
            )
        };
        if !matches!(
            view.endpoint_transport,
            EndpointTransport::Quic | EndpointTransport::Webrtc | EndpointTransport::Webtransport
        ) || view.private_consultation.is_some()
            || view.handoff_preparation
            || view.publication_suspended
            || format.medium != "audio"
            || !session_media_formats(&view).contains(format)
        {
            return Err(Error::forbidden());
        }
        let mut keys = BTreeSet::new();
        attach_keys(c, origin, &view, &mut keys)?;
        let endpoint = origin.endpoint_id.as_str();
        let session = origin.session_id();
        let medium = format.medium.as_str();
        let codec = format.codec.as_str();
        keys.extend([
            Key::rtp("endpoint", endpoint, None, medium, None),
            Key::rtp("session", session, None, medium, None),
            Key::rtp("session", session, None, medium, Some(codec)),
            Key::rtp(
                "session-participant",
                session,
                Some(origin.participant_id()),
                medium,
                Some(codec),
            ),
        ]);
        Ok(EstablishedSipPeer {
            may_subscribe,
            actor: self.native_media_route_actor(c, origin)?,
            view,
            scopes,
            keys,
            expires_at,
            audio_format: format.clone(),
        })
    }
}
