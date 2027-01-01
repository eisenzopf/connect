//! Signal and audience permission on a telephone that the running Session installed itself.
//! Its custody is the live line: the original pair of members, the route's
//! credential and the verified endpoint. Losing any one of them ends it. The
//! names below only select current rows and grant nothing on their own. This
//! origin can also identify the predecessor of a move back to a device, and
//! name the line as a party of an audience change. It never grants
//! publication or the right to dial.
use super::*;
use crate::transitions::native_replacements::{
    ProjectionPurpose, TelephoneProjection, TelephoneRoute,
};
use crate::{
    AuthorityMode, InstallationOwnership, RuntimeControllerMembership, RuntimeCredentialWitness,
    VerifiedEndpoint,
};

/// The published line, as its owner committed it.
pub struct InstalledTelephone {
    pub record_id: String,
    pub connection_id: String,
    pub runtime_connection_id: String,
    pub sip_call_id: String,
    pub conversation_id: String,
    pub session_id: String,
    pub participant_id: String,
    pub membership_epoch: u64,
    pub generation: u64,
    pub identity_id: String,
    pub route_credential_id: String,
    pub codec: String,
    /// The audience revision that Core had when the owner named the line.
    pub receiver_revision: u64,
}
pub struct InstalledTelephoneOrigin {
    facts: InstalledTelephone,
    owner: std::sync::Weak<InstallationOwnership>,
    membership: Arc<RuntimeControllerMembership>,
    credential: RuntimeCredentialWitness,
    endpoint: Arc<VerifiedEndpoint>,
}
/// The line's person during one audience change, under its complete interval.
pub struct InstalledAudienceRead {
    origin: Arc<InstalledTelephoneOrigin>,
    _interval: Arc<AuthorityGuardSet>,
    actor: Actor,
    member: MemberView,
    session: connect_protocol::session_control::SessionView,
    role: String,
    expires: i64,
}
pub struct InstalledSignalRead {
    origin: Arc<InstalledTelephoneOrigin>,
    direction: TelephoneSignalDirection,
    interval: Arc<AuthorityGuardSet>,
    actor: Actor,
    member: MemberView,
    expires: i64,
}
pub struct InstalledNativeSignalRead {
    phone: InstalledSignalRead,
    native: NativeSignalRead,
}
redacted!(
    InstalledTelephone,
    InstalledTelephoneOrigin,
    InstalledAudienceRead,
    InstalledSignalRead,
    InstalledNativeSignalRead
);

impl InstalledTelephoneOrigin {
    pub fn facts(&self) -> &InstalledTelephone {
        &self.facts
    }
    /// A veto only. The route and its member are still read afresh.
    pub fn current(&self) -> bool {
        self.owner.upgrade().is_some_and(|owner| owner.current())
            && self.membership.telephone_present()
            && self.credential.current()
            && !self.endpoint.withdrawn()
    }
    pub(crate) fn move_endpoint(&self) -> &VerifiedEndpoint {
        &self.endpoint
    }
    pub(crate) fn move_membership(&self) -> &RuntimeControllerMembership {
        &self.membership
    }
    /// A mounted move reads the independent outbound account from the
    /// installed directory. Never open a second authority interval for it.
    pub(crate) fn move_authority(
        &self,
        store: &Store,
        tenant: &str,
        identity: &str,
        retained: &str,
        retained_connection: &str,
    ) -> Result<&RuntimeCredentialWitness> {
        let f = &self.facts;
        if f.identity_id != identity
            || !self.membership.matches_telephone_move(
                &self.endpoint,
                f.generation,
                retained_connection,
            )
        {
            return Err(Error::forbidden());
        }
        self.live_account(store, tenant, retained)
    }
    /// The line may be a party of a consultation that `asker` starts. It gets
    /// no other permission from this, and the asker's own is checked elsewhere.
    pub(crate) fn consults_for(&self, store: &Store, tenant: &str, asker: &str) -> Result<()> {
        self.live_account(store, tenant, asker).map(drop)
    }
    /// The line is on the call now, and the account that carries it may still
    /// carry it between its own person and `other`.
    fn live_account(
        &self,
        store: &Store,
        tenant: &str,
        other: &str,
    ) -> Result<&RuntimeCredentialWitness> {
        let owner = store.require_runtime_owner()?;
        let f = &self.facts;
        let e = &self.endpoint;
        if self.owner.as_ptr() != Arc::as_ptr(&owner)
            || f.record_id.is_empty()
            || f.sip_call_id.is_empty()
            || f.runtime_connection_id.is_empty()
            || e.tenant != tenant
            || e.transport != connect_protocol::provisioning::EndpointTransport::Telephone
            || e.secret_ref.is_none()
            || !self.credential.current_in(store)
            || !store.endpoint_directory()?.current(e)
            || crate::runtime_membership::topology::withdrawn(
                &owner,
                &f.connection_id,
                f.generation,
            )?
        {
            return Err(Error::forbidden());
        }
        let mounted = owner.session_writer.get().ok_or_else(Error::forbidden)?;
        let (route, pin) = mounted
            .direct
            .session_caller(store, &f.route_credential_id)?;
        let actor = &route.actor;
        actor.require("sip_dial")?;
        actor.require("stream.subscribe")?;
        if route.tenant_id != tenant
            || actor.identity_id != e.route_owner
            || actor.credential_id != f.route_credential_id
            || !actor.permits_recipient(&f.identity_id)
            || !actor.permits_recipient(other)
            || !pin.current_in(store)
            || !self.current()
        {
            return Err(Error::forbidden());
        }
        Ok(&self.credential)
    }
    fn route(&self, purpose: ProjectionPurpose) -> Result<TelephoneRoute<'_>> {
        let (f, e) = (&self.facts, &self.endpoint);
        Ok(TelephoneRoute {
            conversation_id: &f.conversation_id,
            session_id: &f.session_id,
            participant_id: &f.participant_id,
            membership_epoch: f.membership_epoch,
            identity_id: &f.identity_id,
            endpoint_id: &e.id,
            device_id: &e.device,
            endpoint_address: &e.address,
            route_reference: e.secret_ref.as_deref().ok_or_else(Error::forbidden)?,
            route_owner_id: &e.route_owner,
            route_credential_id: &f.route_credential_id,
            codec: matches!(purpose, ProjectionPurpose::Media).then_some(f.codec.as_str()),
        })
    }
    pub(super) fn scopes(&self, c: &Connection) -> Result<Vec<AuthorityScope>> {
        // Scope discovery must also fail closed before any bootstrap fallback.
        crate::membership::journal::resident(c)?;
        let mut scopes = crate::authority_admission::conversation_scopes(
            c,
            &self.facts.conversation_id,
            AuthorityMode::Read,
        )?;
        for identity in [&self.endpoint.route_owner, &self.facts.identity_id] {
            scopes.push(AuthorityScope::identity(identity, AuthorityMode::Read)?);
        }
        AuthorityScope::merged(&scopes)
    }
    /// The live line under fresh current rights, for one audience change.
    fn audience(
        &self,
        store: &Store,
        c: &Connection,
        until: i64,
        purpose: ProjectionPurpose,
    ) -> Result<TelephoneProjection> {
        let owner = store.require_runtime_owner()?;
        let (f, e) = (&self.facts, &self.endpoint);
        if !std::ptr::eq(self.owner.as_ptr(), Arc::as_ptr(&owner))
            || !self.credential.current_in(store)
            || !store.endpoint_directory()?.current(e)
            || crate::runtime_membership::topology::withdrawn(
                &owner,
                &f.connection_id,
                f.generation,
            )?
        {
            return Err(Error::forbidden());
        }
        let projected =
            store.telephone_route_projection(c, &self.route(purpose)?, until, purpose)?;
        if !self.current() {
            return Err(Error::forbidden());
        }
        Ok(projected)
    }
    pub(crate) fn audience_facts(
        &self,
        store: &Store,
        c: &Connection,
        purpose: crate::connection_control::private_consultation::Purpose,
    ) -> Result<(Vec<AuthorityScope>, serde_json::Value, i64)> {
        let scopes = self.scopes(c)?;
        let purpose = if purpose.media() {
            ProjectionPurpose::Media
        } else {
            ProjectionPurpose::Signal
        };
        let p = self.audience(store, c, crate::now() + 5, purpose)?;
        let (f, e) = (&self.facts, &self.endpoint);
        let value = serde_json::json!({"source_kind":"installed-sip","record_id":f.record_id,"session_id":f.session_id,"connection_id":f.connection_id,"runtime_connection_id":f.runtime_connection_id,"sip_call_id":f.sip_call_id,"generation":f.generation,"participant_id":p.member.participant_id,"membership_epoch":p.member.membership_epoch,"identity_id":p.member.identity_id,"endpoint_id":e.id,"endpoint_revision":e.revision,"device_id":e.device,"route_credential_id":p.actor.credential_id,"route_owner_id":e.route_owner,"physical_expires_at":p.actor.expires_at});
        Ok((scopes, value, p.expires))
    }
    /// The same call on the same line. Its owner names it afresh each time.
    pub fn same_line(&self, other: &Self) -> bool {
        let (a, b) = (&self.facts, &other.facts);
        self.owner.ptr_eq(&other.owner)
            && Arc::ptr_eq(&self.membership, &other.membership)
            && Arc::ptr_eq(&self.endpoint, &other.endpoint)
            && a.record_id == b.record_id
            && a.connection_id == b.connection_id
            && a.runtime_connection_id == b.runtime_connection_id
            && a.sip_call_id == b.sip_call_id
            && a.session_id == b.session_id
            && a.conversation_id == b.conversation_id
            && a.participant_id == b.participant_id
            && a.membership_epoch == b.membership_epoch
            && a.generation == b.generation
            && a.identity_id == b.identity_id
            && a.route_credential_id == b.route_credential_id
            && a.codec == b.codec
    }
    /// What an installed packet route of a private pair stands on.
    pub(crate) fn established_facts(
        &self,
        store: &Store,
        c: &Connection,
        peer: Option<&crate::peer_authority::EstablishedSipPeer>,
    ) -> Result<crate::sip_established::PhoneFacts> {
        use crate::sip_established::PhoneFacts;
        let p = self.audience(store, c, i64::MAX, ProjectionPurpose::Media)?;
        let (f, e) = (&self.facts, &self.endpoint);
        if let Some(peer) = peer {
            let session = &peer.view.session;
            if session.session.id != f.session_id
                || session.session.conversation_id != f.conversation_id
                || !peer.actor.permits_recipient(&f.identity_id)
                || !p.actor.permits_recipient(&session.actor.identity_id)
            {
                return Err(Error::forbidden());
            }
        }
        Ok(PhoneFacts {
            role: p.role,
            grant: p.grant,
            member: p.member,
            expires_at: p.expires,
            may_receive: p.actor.permits("stream.subscribe"),
            keys: PhoneFacts::capture_keys(
                c,
                &f.record_id,
                &f.connection_id,
                &f.conversation_id,
                &f.session_id,
                &f.participant_id,
                &f.identity_id,
                &e.id,
                &e.device,
                &f.codec,
                &[&p.actor],
            )?,
            scopes: self.scopes(c)?,
        })
    }
    pub(crate) fn audience_read_in(
        self: &Arc<Self>,
        store: &Store,
        c: &Connection,
        interval: Arc<AuthorityGuardSet>,
        until: i64,
    ) -> Result<InstalledAudienceRead> {
        if !store.authority_covers(&interval, &self.scopes(c)?) {
            return Err(Error::forbidden());
        }
        let p = self.audience(store, c, until, ProjectionPurpose::Media)?;
        Ok(InstalledAudienceRead {
            origin: self.clone(),
            _interval: interval,
            actor: p.actor,
            member: p.member,
            session: p.session,
            role: p.role,
            expires: p.expires,
        })
    }
    pub(super) fn pair_scopes(
        &self,
        store: &Store,
        c: &Connection,
        native: &Arc<NativeMediaOrigin>,
    ) -> Result<Vec<AuthorityScope>> {
        if native.conversation_id() != self.facts.conversation_id
            || native.session_id() != self.facts.session_id
            || native.participant_id() == self.facts.participant_id
        {
            return Err(Error::forbidden());
        }
        let mut scopes = self.scopes(c)?;
        scopes.extend(store.native_signal_facts_at(c, native)?.1);
        AuthorityScope::merged(&scopes)
    }
    pub(super) fn read_in(
        self: &Arc<Self>,
        store: &Store,
        c: &Connection,
        direction: TelephoneSignalDirection,
        interval: Arc<AuthorityGuardSet>,
        until: i64,
    ) -> Result<InstalledSignalRead> {
        let owner = store.require_runtime_owner()?;
        if !std::ptr::eq(self.owner.as_ptr(), Arc::as_ptr(&owner))
            || !store.authority_covers(&interval, &self.scopes(c)?)
        {
            return Err(Error::forbidden());
        }
        let route = self.route(ProjectionPurpose::Signal)?;
        let projected =
            store.telephone_route_projection(c, &route, until, ProjectionPurpose::Signal)?;
        projected.actor.require(direction.permission())?;
        if !self.current() {
            return Err(Error::forbidden());
        }
        Ok(InstalledSignalRead {
            origin: self.clone(),
            direction,
            interval,
            actor: projected.actor,
            member: projected.member,
            expires: projected.expires,
        })
    }
    pub(super) fn pair_in(
        self: &Arc<Self>,
        store: &Store,
        c: &Connection,
        native: Arc<NativeMediaOrigin>,
        direction: TelephoneSignalDirection,
        interval: Arc<AuthorityGuardSet>,
        until: i64,
    ) -> Result<InstalledNativeSignalRead> {
        if !store.authority_covers(&interval, &self.pair_scopes(store, c, &native)?) {
            return Err(Error::forbidden());
        }
        let expiry = store.native_signal_facts_at(c, &native)?.2;
        let phone = self.read_in(store, c, direction, interval.clone(), until.min(expiry))?;
        let native_read = store.native_signal_read_in(c, &native, interval, phone.expires)?;
        let actor = store.native_signal_actor(c, &native)?;
        actor.require(direction.native_permission())?;
        let view = native_read.target();
        // The pair's own membership says who is on this line.
        let phone_id = &self.facts.connection_id;
        store.require_sip_native_signal(c, phone_id, &native, view, direction, true)?;
        if !phone.current()
            || !native_read.current()
            || view.publication_suspended
            || !view.session.session.media.iter().any(|m| m == "audio")
            || !view.endpoint_capabilities.iter().any(|m| m == "audio")
            || !actor.permits_recipient(&phone.member.identity_id)
            || !phone
                .actor
                .permits_recipient(&view.session.actor.identity_id)
        {
            return Err(Error::forbidden());
        }
        Ok(InstalledNativeSignalRead {
            phone,
            native: native_read,
        })
    }
}
impl InstalledAudienceRead {
    pub fn current(&self) -> bool {
        self.origin.current() && crate::now() < self.expires
    }
    pub fn origin(&self) -> &Arc<InstalledTelephoneOrigin> {
        &self.origin
    }
    pub fn member(&self) -> &MemberView {
        &self.member
    }
    pub fn route_actor(&self) -> &Actor {
        &self.actor
    }
    pub fn session(&self) -> &connect_protocol::session_control::SessionView {
        &self.session
    }
    pub fn role(&self) -> &str {
        &self.role
    }
    pub fn expires_at(&self) -> i64 {
        self.expires
    }
}
impl InstalledSignalRead {
    pub fn current(&self) -> bool {
        self.origin.current() && crate::now() < self.expires
    }
    pub fn origin(&self) -> &Arc<InstalledTelephoneOrigin> {
        &self.origin
    }
    pub fn direction(&self) -> TelephoneSignalDirection {
        self.direction
    }
    pub fn member(&self) -> &MemberView {
        &self.member
    }
    pub fn route_actor(&self) -> &Actor {
        &self.actor
    }
    pub fn expires_at(&self) -> i64 {
        self.expires
    }
    pub(super) fn snapshot(&self) -> serde_json::Value {
        let (f, e) = (&self.origin.facts, &self.origin.endpoint);
        serde_json::json!({"connection_id":f.connection_id,"runtime_connection_id":f.runtime_connection_id,"sip_call_id":f.sip_call_id,"participant_id":self.member.participant_id,"membership_epoch":self.member.membership_epoch,"generation":f.generation,"identity_id":self.member.identity_id,"endpoint_id":e.id,"device_id":e.device,"route_credential_id":self.actor.credential_id,"route_owner_id":e.route_owner})
    }
}
impl InstalledNativeSignalRead {
    pub fn current(&self) -> bool {
        self.phone.current() && self.native.current()
    }
    pub fn phone(&self) -> &InstalledSignalRead {
        &self.phone
    }
    pub fn native(&self) -> &NativeSignalRead {
        &self.native
    }
    pub fn expires_at(&self) -> i64 {
        self.phone.expires
    }
    pub(crate) fn interval(&self) -> &Arc<AuthorityGuardSet> {
        &self.phone.interval
    }
}
impl Store {
    /// Name a live line for signal reads. Nothing is stored, and every read
    /// proves the route, the member and the endpoint again.
    pub fn installed_telephone_origin(
        &self,
        facts: InstalledTelephone,
        membership: Arc<RuntimeControllerMembership>,
        credential: RuntimeCredentialWitness,
        endpoint: Arc<VerifiedEndpoint>,
    ) -> Result<Arc<InstalledTelephoneOrigin>> {
        let origin = InstalledTelephoneOrigin {
            facts,
            owner: Arc::downgrade(&self.require_runtime_owner()?),
            membership,
            credential,
            endpoint,
        };
        if origin.endpoint.identity != origin.facts.identity_id
            || !origin.credential.current_in(self)
            || !origin.current()
        {
            return Err(Error::forbidden());
        }
        Ok(Arc::new(origin))
    }
}
