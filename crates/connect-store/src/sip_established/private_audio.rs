//! Install only an independently authorized phone in the exact private pair.
use super::*;
use crate::{
    connection_control::private_consultation::active, NativeConsultationRead,
    NativePrivateConsultationSeal, SipAudienceRead,
};

#[derive(Clone)]
pub struct SipPrivateRequest {
    pub phone: SipCutPeer,
    pub native: Arc<NativeMediaOrigin>,
    pub phone_audio: EstablishedRtpFormat,
    pub native_audio: EstablishedRtpFormat,
}

/// Current facts for one phone and native pair, read before the Core cut.
/// Selecting it inside that cut needs neither SQL nor the authority Writer.
pub(crate) struct PreparedSipPair {
    request: SipPrivateRequest,
    checked: Arc<Checked>,
}

impl PreparedSipPair {
    pub(crate) fn matches(&self, actual: &SipPrivateRequest) -> bool {
        self.request.phone.same_origin(&actual.phone)
            && crate::peer_authority::same_origin(&self.request.native, &actual.native)
            && self.request.phone_audio == actual.phone_audio
            && self.request.native_audio == actual.native_audio
    }
}

impl SipPrivateRequest {
    pub(crate) fn for_pair(
        phone: SipCutPeer,
        native: Arc<NativeMediaOrigin>,
        native_audio: EstablishedRtpFormat,
    ) -> Result<Self> {
        Ok(Self {
            phone_audio: phone.audio()?,
            phone,
            native,
            native_audio,
        })
    }

    fn capture(
        &self,
        store: &Store,
        c: &Connection,
        owner: &Arc<InstallationOwnership>,
        private: &NativePrivateConsultationSeal,
    ) -> Result<Checked> {
        if !private.selected_pair(
            self.phone.connection_id(),
            Some(self.native.connection_id()),
        ) {
            return Err(Error::forbidden());
        }
        let peer = store.established_sip_peer_private(
            c,
            &self.native,
            owner,
            &self.native_audio,
            private,
        )?;
        let phone = if let SipCutPeer::Initial(origin) = &self.phone {
            if origin.source().is_private_candidate() {
                if origin.source().parent.record_id() != private.record_id() {
                    return Err(Error::forbidden());
                }
                store.private_initial_sip_installed_facts(c, origin, &peer)?
            } else {
                self.phone.facts(store, c, Some(&peer))?
            }
        } else {
            self.phone.facts(store, c, Some(&peer))?
        };
        if !phone.may_receive
            || !peer.may_subscribe
            || phone.role == "observer"
            || self.phone_audio != self.phone.audio()?
        {
            return Err(Error::forbidden());
        }
        Ok(Checked {
            phone,
            peer: Some(peer),
        })
    }

    fn matches_held_phone(&self, expected: &PhoneFacts, actual: &SipAudienceRead) -> bool {
        let (same, role) = match (&self.phone, actual) {
            (SipCutPeer::Initial(origin), SipAudienceRead::Initial(actual)) => (
                std::ptr::eq(origin.as_ref(), actual.origin()),
                actual.role(),
            ),
            (SipCutPeer::Established(origin), SipAudienceRead::Established(actual)) => (
                std::ptr::eq(origin.as_ref(), actual.origin()),
                actual.role(),
            ),
            (SipCutPeer::Installed(origin), SipAudienceRead::Installed(actual)) => {
                (origin.same_line(actual.origin()), actual.role())
            }
            _ => return false,
        };
        same && role == expected.role && actual.member() == &expected.member && actual.may_receive()
    }
}

impl Store {
    /// While planning still owns the exact two-way private scene, stage the
    /// installed reciprocal SIP/native authorization. The host publishes it
    /// with the same Core cut that selects the two actual audio ports.
    pub fn stage_sip_private_audio(
        &self,
        request: &SipPrivateRequest,
        private: &Arc<NativePrivateConsultationSeal>,
        read: &NativeConsultationRead,
    ) -> Result<SipCutPermit> {
        let facts = read.prepared_sip_pair(private, request)?.checked.clone();
        self.require_held_sip_pair(request, private, read, &facts)?;
        let owner = private.installation_owner()?;
        self.publish_private_sip_cut(&owner, facts, request, private)
    }

    pub(crate) fn prepare_sip_private_audio(
        &self,
        c: &Connection,
        owner: &Arc<InstallationOwnership>,
        request: SipPrivateRequest,
        private: &Arc<NativePrivateConsultationSeal>,
        read: &NativeConsultationRead,
    ) -> Result<PreparedSipPair> {
        let checked = Arc::new(request.capture(self, c, owner, private)?);
        self.require_held_sip_pair(&request, private, read, &checked)?;
        Ok(PreparedSipPair { request, checked })
    }

    fn require_held_sip_pair(
        &self,
        request: &SipPrivateRequest,
        private: &NativePrivateConsultationSeal,
        read: &NativeConsultationRead,
        facts: &Checked,
    ) -> Result<()> {
        if !read.current() || read.origin().record_id() != private.record_id() {
            return Err(Error::forbidden());
        }
        let native = request.native.connection_id();
        let phone = request.phone.connection_id();
        let (phone_read, native_read) = read
            .sip_receive(native, phone)
            .ok_or_else(Error::forbidden)?;
        let (reverse_phone, reverse_native) =
            read.sip_send(phone, native).ok_or_else(Error::forbidden)?;
        if !std::ptr::eq(phone_read, reverse_phone) || !std::ptr::eq(native_read, reverse_native) {
            return Err(Error::forbidden());
        }
        if !request.matches_held_phone(&facts.phone, phone_read)
            || !facts.matches_native(Some(native_read))
            || !self.private_sip_interval_covers(native_read.interval(), facts)
        {
            return Err(Error::forbidden());
        }
        Ok(())
    }

    /// Renew only the unchanged physical pair after its real private media
    /// proof. Prepared and Started rows alone cannot grant the longer epoch.
    pub fn install_confirmed_sip_private_audio(
        &self,
        request: &SipPrivateRequest,
        private: &Arc<NativePrivateConsultationSeal>,
    ) -> Result<SipCutPermit> {
        let owner = private.installation_owner()?;
        let scopes = {
            let c = self.try_connection()?;
            let facts = request.capture(self, &c, &owner, private)?;
            let mut scopes = facts.phone.scopes;
            scopes.extend(facts.peer.ok_or_else(Error::forbidden)?.scopes);
            AuthorityScope::merged(&scopes)?
        };
        let held = self.try_acquire_authority(&scopes)?;
        let c = self.try_connection()?;
        if active::current_switched(self, &c, private.record_id())?.is_none() {
            return Err(Error::forbidden());
        }
        let facts = Arc::new(request.capture(self, &c, &owner, private)?);
        if !self.private_sip_interval_covers(&held, &facts) {
            return Err(Error::forbidden());
        }
        self.publish_private_sip_cut(&owner, facts, request, private)
    }

    fn private_sip_interval_covers(&self, held: &AuthorityGuardSet, checked: &Checked) -> bool {
        self.authority_covers(held, &checked.phone.scopes)
            && checked
                .peer
                .as_ref()
                .is_some_and(|peer| self.authority_covers(held, &peer.scopes))
    }

    fn publish_private_sip_cut(
        &self,
        owner: &Arc<InstallationOwnership>,
        checked: Arc<Checked>,
        request: &SipPrivateRequest,
        private: &Arc<NativePrivateConsultationSeal>,
    ) -> Result<SipCutPermit> {
        let request = request.clone();
        let private = private.clone();
        let binding =
            self.publish_sip_checked(owner, checked.clone(), (), move |store, c, owner| {
                request.capture(store, c, owner, &private)
            })?;
        Ok(SipCutPermit { binding, checked })
    }
}

impl Store {
    pub fn stage_sip_private_credential_audio(
        &self,
        plan: &crate::NativeCredentialRefreshPlan,
        attempt: &crate::NativeCredentialRefreshAttempt,
        proof: &crate::PeerAuthorityGuard,
        request: &SipPrivateRequest,
        private: &Arc<NativePrivateConsultationSeal>,
        origins: &[Arc<NativeMediaOrigin>],
    ) -> Result<Option<SipCutPermit>> {
        let owner = private.installation_owner()?;
        let c = self.try_connection()?;
        attempt.validate_rtp_preparation(self, &c, plan, proof)?;
        if let Some(target) = plan
            .targets()
            .iter()
            .find(|target| Arc::ptr_eq(target.next(), &request.native))
        {
            let mut original = request.clone();
            original.native = target.original().clone();
            let original = original.capture(self, &c, &owner, private)?;
            let actor =
                crate::identity::actor_from_connection(&c, &proof.metadata.actor.credential_id)?;
            if !actor.permits("connection.offer")
                || !actor.permits("stream.subscribe")
                || !actor.permits_recipient(&original.phone.member.identity_id)
            {
                // This private publication is defined as one reciprocal
                // scene. Losing a selected native side withholds its pair.
                return Ok(None);
            }
        }
        let private = private.for_credential_refresh(self, &c, &owner, plan, attempt, origins)?;
        let mut request = request.clone();
        request.native = Arc::new(attempt.rtp_origin(plan, &request.native)?);
        let facts = Arc::new(request.capture(self, &c, &owner, &private)?);
        if !proof.current() || !plan.current() {
            return Err(Error::forbidden());
        }
        self.publish_private_sip_cut(&owner, facts, &request, &private)
            .map(Some)
    }
}
