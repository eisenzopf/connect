//! Admission of a replacement from the two live media origins. A successful
//! switch need not leave a row for the new source in the old connection ledger.
use super::*;
use crate::VerifiedEndpoint;
use connect_protocol::transitions::{TransitionCommand, TransitionIntent};

pub struct RuntimeController {
    pub source: Arc<NativeMediaOrigin>,
    pub retained: Arc<NativeMediaOrigin>,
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
    ) -> Result<RuntimeControllerMembership> {
        actor.require("connection.replace")?;
        let TransitionIntent::Replace {
            endpoint_id,
            retained_connid,
            candidate_connid,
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
        for origin in [source, retained] {
            origin.require_runtime(store)?;
            if origin.session_id() != command.session_id
                || origin.conversation_id() != command.conversation_id
            {
                return Err(Error::forbidden());
            }
        }
        if command.connection_id.as_deref() != Some(source.connection_id())
            || retained_connid != retained.connection_id()
            || source.connection_id() == retained.connection_id()
            || source.runtime_connection_id() == retained.runtime_connection_id()
            || source.participant_id() == retained.participant_id()
            || source.bound_endpoint() == target.id
            || target.tenant != self.tenant
            || target.identity != actor.identity_id
            || !actor.permits_recipient(&self.initiator)
            || !actor.permits_recipient(&self.retained_owner)
            || !actor.permits_recipient(&target.route_owner)
            || !store.endpoint_directory()?.current(target)
        {
            return Err(Error::forbidden());
        }
        store
            .require_runtime_owner()?
            .memberships
            .controller(actor, self)
    }

    fn peer(
        &self,
        store: &Store,
        meta: &CredentialMetadata,
        request: &PeerAuthorityRequest,
    ) -> Result<(Vec<AuthorityScope>, i64, Option<Generation>)> {
        let PeerCommand::Transition(command) = &request.command else {
            return Err(Error::forbidden());
        };
        if meta.durable_keys != Some(self.durable_keys) || meta.tenant_id != self.tenant {
            return Err(Error::forbidden());
        }
        let generation = self.check(store, &meta.actor, command)?.generation;
        let mode = AuthorityMode::Read;
        let mut scopes = vec![
            AuthorityScope::conversation(self.source.conversation_id(), mode)?,
            AuthorityScope::identity(&self.initiator, mode)?,
            AuthorityScope::identity(&self.retained_owner, mode)?,
            AuthorityScope::identity(&self.target.route_owner, mode)?,
            AuthorityScope::connection(self.source.connection_id(), mode)?,
            AuthorityScope::connection(self.retained.connection_id(), mode)?,
        ];
        if let Some(candidate) = &self.candidate {
            scopes.push(AuthorityScope::connection(
                candidate.origin().connection_id(),
                mode,
            )?);
        }
        Ok((scopes, meta.actor.expires_at, Some(generation)))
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
            Self::SessionEnd(original) => original.peer(c, meta, req),
            Self::EndConflict(original) => original.conflict(c, meta, req),
            Self::Offer(offer) => offer.peer(store, c, meta, req),
            Self::ControlConflict(offer) => offer.conflict(store, c, meta, req),
            Self::Control(origin) => origin.control_grant(store, meta, req),
            Self::Controller(controller) => controller.peer(store, meta, req),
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
        controller.check(self, actor, command)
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
