use super::*;
use crate::{PeerAuthorityGuard, PeerOperationClaim};
use connect_protocol::{
    session_control::{Action, Request, Target},
    transitions::{id, OperationAction},
};

/// The Store intervals of one command, shared by every copy of its grant.
/// A command that must wait for another change gives them up first: that
/// change may need them to be recorded. The witnesses of the grant stay, and
/// the owner checks them again after the wait and before the commit.
#[derive(Clone)]
pub struct RuntimeSessionIntervals(Arc<std::sync::Mutex<Option<Arc<AuthorityGuardSet>>>>);

impl RuntimeSessionIntervals {
    fn new(held: Arc<AuthorityGuardSet>) -> Self {
        Self(Arc::new(std::sync::Mutex::new(Some(held))))
    }
    pub fn give_up(&self) {
        // Taken under the lock, released after it.
        let held = self.0.lock().unwrap_or_else(|p| p.into_inner()).take();
        drop(held);
    }
    pub(crate) fn cover(&self, store: &Store, scopes: &[crate::AuthorityScope]) -> bool {
        self.0
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_ref()
            .is_some_and(|held| store.authority_covers(held, scopes))
    }
}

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
    // Populated only for the original shutdown selected by the routed adapter.
    shutdown: Option<crate::runtime_membership::Generation>,
    fences: RuntimeSessionIntervals,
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

    /// The generation binds physical issue only. A successful End retires
    /// that generation and must still disclose its receipt to a current caller.
    pub fn routed_shutdown(&self) -> bool {
        self.shutdown.is_some()
    }

    pub fn issue_current(&self) -> bool {
        self.current()
            && self
                .shutdown
                .as_ref()
                .is_none_or(|generation| generation.current())
    }

    pub fn directory(&self) -> RuntimeSessionDirectory {
        self.directory.clone()
    }

    pub fn intervals(&self) -> RuntimeSessionIntervals {
        self.fences.clone()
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
            shutdown: None,
            fences: RuntimeSessionIntervals::new(fences),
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

    /// Everything about the issuer that does not depend on whom the command
    /// names. It runs before any address in the command is looked up.
    pub(crate) fn issuer_command(
        &self,
        meta: &CredentialMetadata,
        request: &Request,
    ) -> Result<()> {
        if self.conversation != request.conversation_id {
            return Err(Error::forbidden());
        }
        meta.actor.require(request.action.required_scope())?;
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
        Ok(())
    }

    /// The owner checks the exact live Session authority, invitation issue
    /// and original. This layer checks credential ceilings on named inputs.
    pub(crate) fn command(&self, meta: &CredentialMetadata, request: &Request) -> Result<()> {
        self.issuer_command(meta, request)?;
        let actor = &meta.actor;
        match &request.action {
            Action::Invite { participants, .. } => {
                let mut invited = HashSet::new();
                let mut duplicate = false;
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
                    {
                        return Err(Error::forbidden());
                    }
                    duplicate |= !invited.insert(&resolved.participant_id);
                }
                // Every target is authorized first, so a repeated name never
                // hides a target this issuer may not reach.
                if duplicate {
                    return Err(Error::new(
                        "invalid-request",
                        "An invitation names one Participant more than once",
                    ));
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
        // The form of a resolved request can say who an address belongs to,
        // so it is judged last, for an issuer who may reach every target.
        let mut normalized = request.clone();
        normalized.normalize()?;
        if request != &normalized {
            return Err(Error::forbidden());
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
    /// The current grant and witness behind one credential ID.
    pub(crate) fn session_credential(
        &self,
        credential: &str,
        wait: &AuthorityWait,
    ) -> Result<(CredentialMetadata, RuntimeCredentialWitness)> {
        let owner = self.require_runtime_owner()?;
        let resident = owner
            .session_writer
            .get()
            .map(|binding| binding.direct.session_caller(self, credential))
            .transpose()?;
        if let Some(current) = resident {
            return Ok(current);
        }
        let db = self.try_connection_with_wait(wait)?;
        crate::authority_facts::steady(&db, |c| {
            let metadata = crate::peer_credentials::credential_metadata(c, credential)?;
            let witness =
                crate::peer_authority::credential_witness::session_http(&owner, &metadata)?;
            Ok((metadata, witness))
        })
    }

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
        let (directory, guard, gateway) = self.session_inputs(cid, request, credential, &wait)?;
        let (metadata, witness) = self.session_credential(credential, &wait)?;
        match purpose {
            HttpSession::Command(command) => {
                directory.command(&metadata, gateway.as_ref().map_or(command, |g| &g.request))?;
            }
            HttpSession::Target(scope) => metadata.actor.require(scope)?,
        }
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

    /// Trusted adapter ingress only. A normal client cannot claim a server
    /// shutdown by copying the reason, Session or operation ID.
    pub fn admit_routed_session(
        &self,
        credential: &str,
        request: &Request,
    ) -> Result<RuntimeSessionAdmission> {
        let mut proof = self.admit_runtime_session(credential, request, None)?;
        if matches!(request.action, Action::End { .. }) {
            proof.shutdown = self.require_runtime_owner()?.memberships.routed_shutdown(
                credential,
                request,
                &proof.tenant,
            )?;
        }
        Ok(proof)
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

    /// Return a fresh, authorized audience for a journaled close. The
    /// Conversation owner supplies the immutable receipt and issuer epoch.
    pub fn runtime_close_status(
        &self,
        credential: &str,
        claim: &PeerOperationClaim,
        original: &str,
        cid: &str,
        peer: Option<&PeerAuthorityGuard>,
        http: Option<&crate::RuntimeHttpCredential>,
    ) -> Result<(
        RuntimeSessionAdmission,
        connect_protocol::conversations::Conversation,
    )> {
        let proof =
            if let Some(peer) = peer {
                if http.is_some() {
                    return Err(Error::forbidden());
                }
                self.held_runtime_scope(credential, peer, cid, None,
                |command| matches!(command, crate::PeerCommand::Operation(held) if held == claim))?
            } else if let Some(grant) = http {
                let metadata = grant.current_metadata(self)?;
                if metadata.actor.credential_id != credential {
                    return Err(Error::forbidden());
                }
                metadata.actor.require("operation.get")?;
                let wait = AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT);
                let (directory, guard) = self.hold_runtime_directory(cid, &wait)?;
                wait.check()?;
                RuntimeSessionAdmission::bind(
                    directory,
                    metadata,
                    grant.witness(),
                    guard,
                    None,
                    None,
                    None,
                )?
            } else {
                self.admit_session_http(credential, cid, HttpSession::Target("operation.get"))?
            };
        proof.authorize_close_status(&proof.actor, claim, original)?;
        let close = self.session_media()?.conversation_close(cid)?;
        let view = proof.closed_conversation(close)?;
        if !proof.current() {
            return Err(Error::forbidden());
        }
        Ok((proof, view))
    }

    /// Reuse only this invocation's live HTTP authentication. The directory
    /// still owns the current issuer, participant and membership epoch.
    pub fn runtime_http_session_get(
        &self,
        admission: &crate::RuntimeHttpCredential,
        credential: &str,
        claim: &PeerOperationClaim,
        conversation: &str,
        session: &str,
    ) -> Result<RuntimeSessionAdmission> {
        require_get(claim, conversation, session)?;
        let metadata = admission.current_metadata(self)?;
        if metadata.actor.credential_id != credential {
            return Err(Error::forbidden());
        }
        metadata.actor.require("operation.get")?;
        let wait = AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT);
        let (directory, guard) = self.hold_runtime_directory(conversation, &wait)?;
        wait.check()?;
        RuntimeSessionAdmission::bind(
            directory,
            metadata,
            admission.witness(),
            guard,
            None,
            None,
            None,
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

#[test]
fn installed_http_get_includes_admission_and_rejects_a_revoked_witness_without_sql() {
    use connect_protocol::{conversations::CreateRequest, Limits, Operation, Outcome};
    use std::cell::Cell;
    thread_local! { static SQL: Cell<usize> = const { Cell::new(0) }; }
    let dir = tempfile::tempdir().unwrap();
    let store =
        Store::initialize_owned_for_test(&dir.path().join("authority.sqlite3"), Limits::default())
            .unwrap();
    let owner = store.create_identity("owner").unwrap().id;
    let peer = store.create_identity("peer").unwrap().id;
    let issue = || {
        store
            .issue(&owner, crate::Scope::operator(), crate::now() + 600)
            .unwrap()
    };
    let admin = issue();
    let reader = issue();
    let _writer = crate::artifacts::bind_test_writer(&store, &[&owner, &peer]);
    let command = Operation::Create {
        request_id: "room-open".into(),
        request: CreateRequest::persistent(vec![peer]),
    };
    let Outcome::Conversation(room) = store.execute(&admin.id, &command).unwrap() else {
        panic!()
    };
    let participant = room
        .participants
        .iter()
        .find(|p| p.identity_id == owner)
        .unwrap();
    let claim = PeerOperationClaim {
        action: OperationAction::Get {
            operation_id: "invite".into(),
        },
        conversation_id: Some(room.id.clone()),
        session_id: Some("session".into()),
        connection_id: None,
    };
    let actor = store.authenticate(&admin.token).unwrap();
    let directory = store.runtime_session_directory(&room.id).unwrap();
    let resident = store.authenticate(&reader.token).unwrap();
    let tenant = store.credential_metadata(&reader.id).unwrap().tenant_id;
    let mut wrong = resident.clone();
    wrong.identity_id = "foreign".into();
    store
        .connection()
        .unwrap()
        .trace(Some(|_| SQL.set(SQL.get() + 1)));
    SQL.set(0);
    let get = |token: &crate::RuntimeHttpCredential| {
        store.runtime_http_session_get(token, &reader.id, &claim, &room.id, "session")
    };
    for _ in 0..2 {
        {
            let c = store.connection().unwrap();
            assert_eq!(
                crate::transitions::authority::tenant(&c, &resident).unwrap(),
                tenant
            );
            assert!(crate::transitions::authority::tenant(&c, &wrong).is_err());
        }
        let (_, token) = store.admit_http_credential(&reader.token).unwrap();
        assert_eq!(
            get(&token.unwrap()).unwrap().member.participant_id,
            participant.participant_id
        );
        let by_id = store
            .runtime_session_get_member(&reader.id, &claim, &room.id, "session", None)
            .unwrap();
        assert!(by_id.current());
        assert_eq!(by_id.member.participant_id, participant.participant_id);
    }
    let (_, token) = store.admit_http_credential(&reader.token).unwrap();
    let held = token.unwrap();
    assert!(directory.current());
    assert_eq!(
        SQL.get(),
        0,
        "resident bearer, exact issuer and room checks must all be in memory"
    );
    let in_snapshot = |withdrawn| {
        let connection = store.connection().unwrap();
        crate::authority_facts::steady(&connection, |c| {
            // Establish a SQLite snapshot before looking up the grant.
            c.query_row("SELECT id FROM main.installation", [], |_| Ok(()))
                .unwrap();
            let before = SQL.get();
            let current = crate::transitions::authority::tenant(c, &resident);
            if withdrawn {
                assert!(current.is_err());
            } else {
                assert_eq!(current.unwrap(), tenant);
                assert_eq!(
                    crate::identity::actor_from_connection(c, &reader.id)?.identity_id,
                    owner
                );
                assert!(crate::transitions::authority::tenant(c, &wrong).is_err());
            }
            assert_eq!(SQL.get(), before, "snapshot authority must be resident");
            Ok(())
        })
        .unwrap();
    };
    in_snapshot(false);
    store.revoke(&actor, &reader.id).unwrap();
    in_snapshot(true);
    SQL.set(0);
    assert!(get(&held).is_err());
    assert!(
        crate::transitions::authority::tenant(&store.connection().unwrap(), &resident).is_err()
    );
    assert_eq!(
        SQL.get(),
        0,
        "loss of authority must invalidate a retained witness immediately"
    );
    let unknown = "0".repeat(64);
    for token in [&reader.token, &unknown] {
        assert!(matches!(store.admit_http_credential(token), Err(e) if e.code == "unauthorized"));
        assert!(matches!(store.authenticate_metadata(token), Err(e) if e.code == "unauthorized"));
        assert!(matches!(store.authenticate(token), Err(e) if e.code == "unauthorized"));
    }
    assert!(store.authenticate(&admin.token).is_ok());
    store.connection().unwrap().trace(None);
    assert_eq!(
        SQL.get(),
        0,
        "fresh denied and unrelated live grants must stay resident"
    );
}
