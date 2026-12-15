use super::*;
use crate::{PeerAuthorityGuard, PeerOperationClaim};
use connect_protocol::{
    session_control::{Action, Request, Target},
    transitions::{id, OperationAction},
};

/// A grant stays with its command until the journal worker acknowledges
/// commit or rollback. The precommit check touches no database or lock.
#[derive(Clone)]
pub struct RuntimeSessionAdmission {
    pub actor: Actor,
    pub member: MemberView,
    pub expires_at: i64,
    directory: RuntimeSessionDirectory,
    gateway: Option<Arc<crate::session_gateways::runtime::Resolved>>,
    credential: RuntimeCredentialWitness,
    // Immutable issuance facts, separate from the public projection.
    codec: Option<Arc<(Request, Actor)>>,
    _fences: Arc<AuthorityGuardSet>,
}

impl Deref for RuntimeSessionAdmission {
    type Target = RuntimeSessionDirectory;
    fn deref(&self) -> &Self::Target {
        &self.directory
    }
}

impl RuntimeSessionAdmission {
    pub fn current(&self) -> bool {
        crate::now() < self.expires_at
            && self.credential.current()
            && self.directory.current()
            && self.gateway.as_ref().is_none_or(|g| g.current())
    }

    pub fn directory(&self) -> RuntimeSessionDirectory {
        self.directory.clone()
    }

    pub fn resolved_request(&self, request: &Request) -> Result<Request> {
        match &self.gateway {
            Some(g) if &g.raw == request => Ok(g.request.clone()),
            Some(_) => Err(Error::forbidden()),
            None => Ok(request.clone()),
        }
    }

    pub fn gateway_digest(&self) -> Option<String> {
        self.gateway.as_ref().map(|g| g.digest.clone())
    }

    pub(crate) fn codec_issuer(&self) -> Result<(&Request, &Actor, RuntimeCredentialWitness)> {
        let (request, actor) = self.codec.as_deref().ok_or_else(Error::forbidden)?;
        if !self.current() {
            return Err(Error::forbidden());
        }
        Ok((request, actor, self.credential.clone()))
    }

    pub(crate) fn bind(
        directory: RuntimeSessionDirectory,
        metadata: &CredentialMetadata,
        credential: RuntimeCredentialWitness,
        fences: Arc<AuthorityGuardSet>,
        gateway: Option<Arc<crate::session_gateways::runtime::Resolved>>,
        request: Option<&Request>,
        effective_scope: Option<crate::Scope>,
    ) -> Result<Self> {
        let member = directory.issuer(metadata)?.member.clone();
        let expires_at = metadata
            .actor
            .expires_at
            .min(credential.deadline())
            .min(gateway.as_ref().map_or(i64::MAX, |g| g.deadline()));
        let mut actor = metadata.actor.clone();
        if let Some(scope) = effective_scope {
            actor.scope = scope
        }
        actor.expires_at = expires_at;
        let codec = request
            .filter(|r| matches!(r.action, Action::Renegotiate { .. }))
            .map(|r| Arc::new((r.clone(), actor.clone())));
        let admission = Self {
            actor,
            member,
            expires_at,
            directory,
            gateway,
            credential,
            codec,
            _fences: fences,
        };
        if !admission.current() {
            return Err(Error::forbidden());
        }
        Ok(admission)
    }
}

impl RuntimeSessionDirectory {
    pub(crate) fn issuer(&self, meta: &CredentialMetadata) -> Result<&RuntimeSessionMember> {
        let own = self.resolve(&meta.actor.identity_id)?;
        if self.tenant != meta.tenant_id
            || own.member.identity_id != meta.actor.identity_id
            || meta.durable_keys != Some((self.tenant_k, own.principal_k))
        {
            return Err(Error::forbidden());
        }
        Ok(own)
    }

    /// The owner checks the exact live Session authority, invitation issue
    /// and original. This layer checks credential ceilings on named inputs.
    pub(crate) fn command(&self, meta: &CredentialMetadata, request: &Request) -> Result<()> {
        let mut normalized = request.clone();
        normalized.normalize()?;
        if request != &normalized || self.conversation != request.conversation_id {
            return Err(Error::forbidden());
        }
        let actor = &meta.actor;
        actor.require(request.action.required_scope())?;
        let own = &self.issuer(meta)?.member;
        if request
            .by_participant
            .as_ref()
            .is_some_and(|by| by != &own.participant_id)
        {
            return Err(Error::forbidden());
        }
        if self.closed
            && !matches!(
                request.action,
                Action::End { .. }
                    | Action::Leave { .. }
                    | Action::Cancel { .. }
                    | Action::Reject { .. }
            )
        {
            return Err(Error::new("conversation-closed", "Conversation is closed"));
        }
        match &request.action {
            Action::Invite { participants, .. } => {
                let mut invited = HashSet::new();
                for target in participants {
                    let Target::Member(name) = Target::parse(target)? else {
                        return Err(Error::new(
                            "unsupported-feature",
                            "Session target requires a registered gateway",
                        ));
                    };
                    let resolved = &self.resolve(&name)?.member;
                    if resolved.identity_id == actor.identity_id
                        || !actor.permits_recipient(&resolved.identity_id)
                        || !invited.insert(&resolved.participant_id)
                    {
                        return Err(Error::forbidden());
                    }
                }
            }
            Action::Role { participant_id, .. } | Action::Leave { participant_id } => {
                let target = &self.resolve(participant_id)?.member;
                if &target.participant_id != participant_id
                    || !actor.permits_recipient(&target.identity_id)
                {
                    return Err(Error::forbidden());
                }
            }
            _ => {}
        }
        Ok(())
    }

    pub(crate) fn delivery(&self, meta: &CredentialMetadata, identities: &[String]) -> Result<()> {
        self.issuer(meta)?;
        if identities.is_empty() || identities.len() > self.members.len().saturating_add(1) {
            return Err(Error::forbidden());
        }
        for identity in identities {
            if self.resolve(identity)?.member.identity_id != *identity
                || !meta.actor.permits_recipient(identity)
            {
                return Err(Error::forbidden());
            }
        }
        Ok(())
    }
}

pub(crate) fn require_get(claim: &PeerOperationClaim, cid: &str, sid: &str) -> Result<()> {
    let OperationAction::Get { operation_id } = &claim.action else {
        return Err(Error::forbidden());
    };
    id(operation_id)?;
    require_target_scope(claim, cid, sid)
}

fn require_target_scope(claim: &PeerOperationClaim, cid: &str, sid: &str) -> Result<()> {
    id(cid)?;
    id(sid)?;
    if claim.connection_id.is_some()
        || claim.conversation_id.as_deref().is_some_and(|v| v != cid)
        || claim.session_id.as_deref().is_some_and(|v| v != sid)
    {
        return Err(Error::forbidden());
    }
    Ok(())
}

enum HttpSession<'a> {
    Command(&'a Request),
    Target(&'static str),
}

impl Store {
    fn admit_session_http(
        &self,
        credential: &str,
        cid: &str,
        purpose: HttpSession<'_>,
    ) -> Result<RuntimeSessionAdmission> {
        let request = match purpose {
            HttpSession::Command(command) => Some(command),
            HttpSession::Target(_) => None,
        };
        let wait = AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT);
        let (directory, guard, gateway) = self.session_inputs(cid, request, &wait)?;
        let owner = self.require_runtime_owner()?;
        let db = self.try_connection_with_wait(&wait)?;
        let metadata = crate::authority_facts::steady(&db, |c| {
            crate::peer_credentials::credential_metadata(c, credential)
        })?;
        drop(db);
        match purpose {
            HttpSession::Command(command) => {
                directory.command(&metadata, gateway.as_ref().map_or(command, |g| &g.request))?;
            }
            HttpSession::Target(scope) => metadata.actor.require(scope)?,
        }
        let witness = crate::peer_authority::credential_witness::session_http(&owner, &metadata)?;
        wait.check()?;
        // Release admission readers before the physical join. Credential
        // and directory witnesses remain live through the final check.
        let guard = if request.is_some_and(|r| matches!(r.action, Action::End { .. })) {
            drop(guard);
            self.try_acquire_authority(&[])?
        } else {
            guard
        };
        RuntimeSessionAdmission::bind(directory, &metadata, witness, guard, gateway, request, None)
    }

    pub fn admit_runtime_session(
        &self,
        credential: &str,
        request: &Request,
        peer: Option<&PeerAuthorityGuard>,
    ) -> Result<RuntimeSessionAdmission> {
        if let Some(peer) = peer {
            return self.held_runtime_session(credential,peer,&request.conversation_id,&request.session_id,|command|
                matches!(command,crate::PeerCommand::SessionControl(held) if held==request));
        }
        self.admit_session_http(
            credential,
            &request.conversation_id,
            HttpSession::Command(request),
        )
    }

    /// This only establishes the admitted reader. The Session owner must
    /// match the receipt issuer, exact appearance and original command.
    pub fn runtime_session_get_member(
        &self,
        credential: &str,
        claim: &PeerOperationClaim,
        conversation: &str,
        session: &str,
        peer: Option<&PeerAuthorityGuard>,
    ) -> Result<RuntimeSessionAdmission> {
        require_get(claim, conversation, session)?;
        if let Some(peer) = peer {
            return self.held_runtime_session(
                credential,
                peer,
                conversation,
                session,
                |command| matches!(command,crate::PeerCommand::Operation(held) if held==claim),
            );
        }
        self.admit_session_http(
            credential,
            conversation,
            HttpSession::Target("operation.get"),
        )
    }

    /// Only a routed live codec aggregate can consume a signed cancellation
    /// under the exact authenticated invocation. The Session owner still
    /// checks current management and the original recipient set.
    pub fn runtime_codec_cancel_member(
        &self,
        credential: &str,
        claim: &PeerOperationClaim,
        conversation: &str,
        session: &str,
        peer: Option<&PeerAuthorityGuard>,
    ) -> Result<RuntimeSessionAdmission> {
        RuntimeSessionAdmission::require_codec_cancel(claim, conversation, session)?;
        if let Some(peer) = peer {
            return self.held_runtime_session(
                credential,
                peer,
                conversation,
                session,
                |command| matches!(command,crate::PeerCommand::Operation(held) if held==claim),
            );
        }
        self.admit_session_http(
            credential,
            conversation,
            HttpSession::Target("operation.cancel"),
        )
    }

    /// Admit lookup of a settled target only. Signed and HTTP decisions
    /// must both pass the same original grant before disclosing a conflict.
    pub fn admit_settled_session_decision(
        &self,
        credential: &str,
        claim: &PeerOperationClaim,
        conversation: &str,
        session: &str,
        peer: Option<&PeerAuthorityGuard>,
    ) -> Result<RuntimeSessionAdmission> {
        let (_, scope) = RuntimeSessionAdmission::decision_target(claim, conversation, session)?;
        if let Some(peer) = peer {
            let grant = self.held_runtime_session(
                credential,
                peer,
                conversation,
                session,
                |command| matches!(command,crate::PeerCommand::Operation(held) if held==claim),
            )?;
            grant.actor.require(scope)?;
            return Ok(grant);
        }
        self.admit_session_http(credential, conversation, HttpSession::Target(scope))
    }
}

impl RuntimeSessionAdmission {
    pub(crate) fn decision_target<'a>(
        claim: &'a PeerOperationClaim,
        cid: &str,
        sid: &str,
    ) -> Result<(&'a str, &'static str)> {
        let (operation, target, scope) = match &claim.action {
            OperationAction::Cancel {
                operation_id,
                target_operation_id,
                reason,
            } => {
                if reason
                    .as_ref()
                    .is_some_and(|s| s.len() > 512 || s.chars().any(char::is_control))
                {
                    return Err(Error::forbidden());
                }
                (operation_id, target_operation_id, "operation.cancel")
            }
            OperationAction::Reconcile {
                operation_id,
                target_operation_id,
                evidence_id,
                ..
            } => {
                id(evidence_id)?;
                (operation_id, target_operation_id, "operation.reconcile")
            }
            OperationAction::Get { .. } => return Err(Error::forbidden()),
        };
        id(operation)?;
        id(target)?;
        if operation == target {
            return Err(Error::forbidden());
        }
        require_target_scope(claim, cid, sid)?;
        Ok((target, scope))
    }

    pub(crate) fn require_codec_cancel(
        claim: &PeerOperationClaim,
        cid: &str,
        sid: &str,
    ) -> Result<()> {
        let OperationAction::Cancel {
            operation_id,
            target_operation_id,
            reason,
        } = &claim.action
        else {
            return Err(Error::forbidden());
        };
        id(operation_id)?;
        id(target_operation_id)?;
        if operation_id == target_operation_id
            || reason
                .as_ref()
                .is_some_and(|s| s.len() > 512 || s.chars().any(char::is_control))
        {
            return Err(Error::forbidden());
        }
        require_target_scope(claim, cid, sid)
    }
}
