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
            && self.view.session_lifetime == current.view.session_lifetime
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
            let checked =
                replacement_cut::check_route(self, c, activation, None, origin, None, owner)?;
            (
                checked.target,
                checked.scopes,
                checked.captured.expires_at,
                checked.may_subscribe,
            )
        } else if let Some(handoff) = handoff_cut::HandoffSeal::settled(self, c, origin, owner)? {
            // The caller has already matched this phone with this device.
            let checked = handoff.checked_phone_peer(self, c, origin, None, owner)?;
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
        if view.private_consultation.is_some() {
            return Err(Error::forbidden());
        }
        let mut keys = BTreeSet::new();
        attach_private_key(origin, &mut keys);
        self.sip_peer_from_facts(
            c,
            origin,
            format,
            view,
            scopes,
            expires_at,
            may_subscribe,
            keys,
        )
    }

    /// The device beside a phone that this exact handoff keeps.
    pub(crate) fn established_sip_peer_handed(
        &self,
        c: &Connection,
        origin: &NativeMediaOrigin,
        owner: &Arc<InstallationOwnership>,
        format: &EstablishedRtpFormat,
        handoff: &handoff_cut::HandoffSeal,
        phone: &str,
        phone_receives: bool,
    ) -> Result<EstablishedSipPeer> {
        let facts =
            handoff.checked_phone_peer(self, c, origin, Some((phone, phone_receives)), owner)?;
        self.sip_peer_from_facts(
            c,
            origin,
            format,
            facts.target,
            facts.scopes,
            facts.captured.expires_at,
            facts.may_subscribe,
            facts.keys,
        )
    }

    pub(crate) fn established_sip_peer_private(
        &self,
        c: &Connection,
        origin: &NativeMediaOrigin,
        owner: &Arc<InstallationOwnership>,
        format: &EstablishedRtpFormat,
        private: &NativePrivateConsultationSeal,
    ) -> Result<EstablishedSipPeer> {
        let facts = private.checked_route(self, c, origin, None, owner)?;
        self.sip_peer_from_facts(
            c,
            origin,
            format,
            facts.target,
            facts.scopes,
            facts.captured.expires_at,
            facts.may_subscribe,
            facts.keys,
        )
    }

    fn sip_peer_from_facts(
        &self,
        c: &Connection,
        origin: &NativeMediaOrigin,
        format: &EstablishedRtpFormat,
        view: PeerConnectionProjection,
        scopes: Vec<AuthorityScope>,
        expires_at: i64,
        may_subscribe: bool,
        mut keys: BTreeSet<Key>,
    ) -> Result<EstablishedSipPeer> {
        if !matches!(
            view.endpoint_transport,
            EndpointTransport::Quic | EndpointTransport::Webrtc | EndpointTransport::Webtransport
        ) || view.handoff_preparation
            || view.publication_suspended
            || format.medium != "audio"
            || !NegotiatedRtp::of(&view).uses(format, &view.session_lifetime)
        {
            return Err(Error::forbidden());
        }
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
        // Only the private RTP reservation may stage the successor before
        // Core switches signers. The ordinary route reader must continue
        // to reject projected credentials. A later recheck of this same
        // installed route must find its exact applied signer, never a peer
        // that happens to reuse the same connection ID.
        let actor = match (&origin.rtp_credential_projection, origin.session_active()) {
            (Some(projection), Some(active)) => {
                let current = current_owner(self, origin)?
                    .session_offers
                    .lookup(origin.session_id(), origin.connection_id())?
                    .ok_or_else(Error::forbidden)?;
                let previous = projection.predecessor();
                let staged = std::ptr::eq(current.as_ref(), previous);
                let applied = current
                    .session_active()
                    .is_some_and(|live| Arc::ptr_eq(live, active));
                if !projection.session_permit_current()
                    || !(staged || applied)
                    || !current.session_offer_current()
                    || !origin.same_session_lease(previous)
                    || previous.credential_epoch().checked_add(1) != Some(origin.credential_epoch())
                    || !origin.credential_matches()
                    || !active.current()
                    || active.actor().identity_id != view.session.actor.identity_id
                {
                    return Err(Error::forbidden());
                }
                active.actor().clone()
            }
            _ => self.native_media_route_actor(c, origin)?,
        };
        Ok(EstablishedSipPeer {
            may_subscribe,
            actor,
            view,
            scopes,
            keys,
            expires_at,
            audio_format: format.clone(),
        })
    }
}
