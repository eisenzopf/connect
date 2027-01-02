//! Admission of a replacement from the two live media origins. A successful
//! switch need not leave a row for the new source in the old connection ledger.
use super::*;
use crate::VerifiedEndpoint;
use connect_protocol::provisioning::EndpointTransport;
use connect_protocol::transitions::{TransitionCommand, TransitionIntent};

#[derive(Clone)]
pub struct RuntimeController {
    pub source: MoveOrigin,
    pub retained: RetainedOrigin,
    pub target: Arc<VerifiedEndpoint>,
    pub candidate: Option<Arc<RuntimeCandidate>>,
    pub tenant: String,
    pub durable_keys: (i64, i64),
    pub initiator: String,
    pub retained_owner: String,
}

pub use crate::runtime_membership::RuntimeControllerMembership;

impl RuntimeController {
    fn check(
        &self,
        store: &Store,
        actor: &crate::Actor,
        command: &TransitionCommand,
        sources: &mut credential_witness::Sources,
    ) -> Result<(RuntimeControllerMembership, i64)> {
        actor.require("connection.replace")?;
        let TransitionIntent::Replace {
            endpoint_id,
            retained_connid,
            candidate_connid,
            video,
            ..
        } = &command.intent
        else {
            return Err(Error::forbidden());
        };
        command.clone().normalize()?;
        let source = &self.source;
        let retained = &self.retained;
        let target = &self.target;
        match (endpoint_id, candidate_connid, &self.candidate) {
            (Some(id), None, None) if id == &target.id => {}
            (None, Some(public), Some(offer)) if offer.matches(store, self, public) => {}
            _ => return Err(Error::forbidden()),
        }
        let mut until = actor.expires_at;
        match source {
            MoveOrigin::Device(device) => {
                device.require_runtime(store)?;
                if device.bound_endpoint() == target.id {
                    return Err(Error::forbidden());
                }
            }
            MoveOrigin::Installed(phone) => {
                if self.candidate.is_some()
                    || video.is_some()
                    || retained.device().is_none()
                    || !matches!(
                        target.transport,
                        EndpointTransport::Quic | EndpointTransport::Webtransport
                    )
                    || phone.move_endpoint().id == target.id
                {
                    return Err(Error::forbidden());
                }
                until = until.min(sources.installed_route(
                    store,
                    phone,
                    &self.tenant,
                    &actor.identity_id,
                    &self.retained_owner,
                    retained.connection_id(),
                )?);
            }
        }
        retained.require_runtime(store)?;
        for (session, conversation) in [
            (source.session_id(), source.conversation_id()),
            (retained.session_id(), retained.conversation_id()),
        ] {
            if session != command.session_id || conversation != command.conversation_id {
                return Err(Error::forbidden());
            }
        }
        if command.connection_id.as_deref() != Some(source.connection_id())
            || retained_connid != retained.connection_id()
            || source.connection_id() == retained.connection_id()
            || source.runtime_connection_id() == retained.runtime_connection_id()
            || source.participant_id() == retained.participant_id()
            || target.tenant != self.tenant
            || target.identity != actor.identity_id
            || !actor.permits_recipient(&self.initiator)
            || !actor.permits_recipient(&self.retained_owner)
            || !target.permits_move(actor)
            || !store.endpoint_directory()?.current(target)
        {
            return Err(Error::forbidden());
        }
        let membership = store
            .require_runtime_owner()?
            .memberships
            .controller(actor, self)?;
        Ok((membership, until))
    }

    fn peer(
        &self,
        store: &Store,
        meta: &CredentialMetadata,
        request: &PeerAuthorityRequest,
        sources: &mut credential_witness::Sources,
    ) -> Result<(Vec<AuthorityScope>, i64, Option<Generation>)> {
        let PeerCommand::Transition(command) = &request.command else {
            return Err(Error::forbidden());
        };
        if meta.durable_keys != Some(self.durable_keys) || meta.tenant_id != self.tenant {
            return Err(Error::forbidden());
        }
        let (membership, until) = self.check(store, &meta.actor, command, sources)?;
        Ok((self.scopes()?, until, Some(membership.generation)))
    }

    fn scopes(&self) -> Result<Vec<AuthorityScope>> {
        let mode = AuthorityMode::Read;
        let mut scopes = vec![
            AuthorityScope::identity(&self.target.identity, mode)?,
            AuthorityScope::conversation(self.source.conversation_id(), mode)?,
            AuthorityScope::identity(&self.initiator, mode)?,
            AuthorityScope::identity(&self.retained_owner, mode)?,
            AuthorityScope::connection(self.source.connection_id(), mode)?,
            AuthorityScope::connection(self.retained.connection_id(), mode)?,
        ];
        if let Some(phone) = self.source.installed() {
            scopes.push(AuthorityScope::identity(
                &phone.move_endpoint().route_owner,
                mode,
            )?);
        }
        if let Some(account) = self.target.route_account() {
            scopes.push(AuthorityScope::identity(account, mode)?);
        }
        if let Some(candidate) = &self.candidate {
            scopes.push(AuthorityScope::connection(
                candidate.origin().connection_id(),
                mode,
            )?);
        }
        Ok(scopes)
    }
}

#[derive(Clone, Copy)]
pub(in crate::peer_authority) enum Subject<'a> {
    Original(&'a RuntimeReplacement),
    Offer(&'a RuntimeOffer),
    SessionEnd(&'a RuntimeEndRecord),
    EndConflict(&'a RuntimeEndRecord),
    ControlConflict(&'a RuntimeOffer),
    Control(&'a std::sync::Arc<crate::NativeMediaOrigin>),
    Controller(&'a RuntimeController),
}

impl<'a> Subject<'a> {
    /// Capture names before taking the readers. A mounted operation must
    /// still prove the exact identities and generations under those readers.
    pub(in crate::peer_authority) fn receipt_scopes(
        self,
        command: &PeerCommand,
    ) -> Result<Option<Vec<AuthorityScope>>> {
        match (self, command) {
            (Self::Controller(pair), PeerCommand::Transition(_)) => pair.scopes().map(Some),
            (Self::Controller(_), _) => Err(Error::forbidden()),
            (Self::Control(origin), PeerCommand::NativeStream(_)) => {
                origin.control_scopes().map(Some)
            }
            (Self::Control(_), _) => Err(Error::forbidden()),
            (Self::Original(r), PeerCommand::NativeConnectionOffer(_)) => r
                .target
                .as_ref()
                .ok_or_else(Error::forbidden)?
                .scopes(r)
                .map(Some),
            (Self::Original(r), _) if r.target.is_some() => Err(Error::forbidden()),
            (Self::SessionEnd(r), PeerCommand::Operation(_) | PeerCommand::SessionControl(_)) => {
                r.scopes().map(Some)
            }
            (Self::Original(r), PeerCommand::Operation(claim)) if r.target.is_none() => {
                r.scopes(r.operation(claim)? != "operation.get").map(Some)
            }
            (Self::Original(r), PeerCommand::Transition(_)) if r.target.is_none() => {
                r.scopes(false).map(Some)
            }
            (Self::Offer(r), PeerCommand::Operation(claim)) if r.audience.is_some() => {
                r.scopes(claim).map(Some)
            }
            (Self::Offer(r), PeerCommand::NativeStream(_)) if r.audience.is_some() => {
                r.control_scopes().map(Some)
            }
            (Self::ControlConflict(r), PeerCommand::NativeStream(intent))
                if r.audience.is_some() =>
            {
                let mut scopes = r.scopes_in(AuthorityMode::Read)?;
                if r.command.name() != intent.command.name()
                    && r.command != RuntimeConnectionCommand::Offer
                {
                    let origin = r
                        .audience
                        .as_ref()
                        .and_then(|a| a.control_origin())
                        .ok_or_else(Error::forbidden)?;
                    scopes.extend(origin.control_scopes()?);
                }
                Ok(Some(scopes))
            }
            _ => Ok(None),
        }
    }
    pub(in crate::peer_authority) fn resident_grant(
        self,
        store: &Store,
        request: &PeerAuthorityRequest,
        meta: &CredentialMetadata,
        sources: &mut credential_witness::Sources,
    ) -> Result<(Vec<AuthorityScope>, i64, Option<Generation>)> {
        let command = &request.command;
        let generation = match (self, command) {
            (Self::Controller(pair), PeerCommand::Transition(_)) => {
                return pair.peer(store, meta, request, sources);
            }
            (Self::Control(origin), PeerCommand::NativeStream(_)) => {
                return origin.control_grant(store, meta, request);
            }
            (Self::Original(r), PeerCommand::NativeConnectionOffer(_)) => {
                return r
                    .target
                    .as_ref()
                    .ok_or_else(Error::forbidden)?
                    .check(store, None, meta, request, r, sources);
            }
            (Self::SessionEnd(r), _) => Some(r.authorize(store, meta, command)?),
            (Self::Original(r), PeerCommand::Operation(claim)) if r.target.is_none() => {
                r.check_operation(store, meta, claim)?
            }
            (Self::Original(r), PeerCommand::Transition(command)) if r.target.is_none() => {
                r.check_replay(store, meta, command)?
            }
            (Self::Offer(r), _) if r.audience.is_some() => {
                return r.peer(store, AudienceRead::Resident, meta, request);
            }
            (Self::ControlConflict(r), _) if r.audience.is_some() => {
                return r.conflict(store, AudienceRead::Resident, meta, request);
            }
            _ => return Err(Error::forbidden()),
        };
        Ok((Vec::new(), meta.actor.expires_at, generation))
    }

    pub(in crate::peer_authority) fn original(self) -> Option<&'a RuntimeReplacement> {
        match self {
            Self::Original(value) => Some(value),
            Self::SessionEnd(_)
            | Self::EndConflict(_)
            | Self::Controller(_)
            | Self::Offer(_)
            | Self::ControlConflict(_)
            | Self::Control(_) => None,
        }
    }
    pub(in crate::peer_authority) fn peer(
        self,
        store: &Store,
        c: &Connection,
        meta: &CredentialMetadata,
        req: &PeerAuthorityRequest,
        sources: &mut credential_witness::Sources,
    ) -> Result<(Vec<AuthorityScope>, i64, Option<Generation>)> {
        match self {
            Self::Original(original) => original.peer(store, c, meta, req, sources),
            Self::SessionEnd(original) => original.peer(store, meta, req),
            Self::EndConflict(original) => original.conflict(store, meta, req),
            Self::Offer(offer) => offer.peer(store, AudienceRead::Held(c), meta, req),
            Self::ControlConflict(offer) => offer.conflict(store, AudienceRead::Held(c), meta, req),
            Self::Control(origin) => origin.control_grant(store, meta, req),
            Self::Controller(controller) => controller.peer(store, meta, req, sources),
        }
    }
}

impl Store {
    /// An authenticated HTTP binding already has its own live credential
    /// witness. Check both media origins and the live Session generation.
    pub fn runtime_controller_membership(
        &self,
        actor: &crate::Actor,
        command: &TransitionCommand,
        controller: &RuntimeController,
    ) -> Result<RuntimeControllerMembership> {
        controller
            .check(
                self,
                actor,
                command,
                &mut credential_witness::Sources::default(),
            )
            .map(|(membership, _)| membership)
    }

    pub fn admit_runtime_controller_peer(
        &self,
        request: &PeerAuthorityRequest,
        wait: &AuthorityWait,
        controller: &RuntimeController,
    ) -> Result<PeerAuthorityGuard> {
        self.admit_peer_scoped(
            request,
            wait,
            PeerAdmissionMode::Read,
            Some(Subject::Controller(controller)),
        )
    }
}

impl PeerAuthorityGuard {
    /// The verified physical pair must survive an invocation through the
    /// direct Store interface as well as the canonical signed dispatcher.
    pub fn replacement_pair(&self) -> Option<&RuntimeController> {
        self.controller_pair.as_deref()
    }
    /// The signed controller cannot substitute another credential, command
    /// or operation after the peer policy checked the Session or original.
    pub fn controller_record(
        &self,
        credential: &str,
        command: &TransitionCommand,
    ) -> Result<Option<&str>> {
        if !matches!(&self.request.command, PeerCommand::Transition(bound) if bound == command)
            || self.request.credentials.last().map(String::as_str) != Some(credential)
            || self.runtime_controller_witness().is_none()
        {
            return Err(Error::forbidden());
        }
        Ok(self.replacement_record())
    }
}
