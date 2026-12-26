//! Signed runtime commands consume the same current Device/key checks as
//! every other peer grant. Authenticated metadata exposed for projections
//! cannot be edited into a different issuer, command or Session.
use super::*;
use crate::{RuntimeSessionAdmission, RuntimeSessionDirectory};
use connect_protocol::{
    session_control::{Action, Request, Target},
    transitions::OperationRecord,
};
use std::collections::HashSet;

pub(super) struct Signed {
    admission: RuntimeSessionAdmission,
    // An explicit end needs the original read only through signed
    // enrollment. Never retain it while joining the device workers.
    enrollment: std::sync::Mutex<Option<Arc<AuthorityGuardSet>>>,
    session: Option<String>,
}

impl Signed {
    pub(super) fn covers_enrollment(&self, store: &Store, scopes: &[AuthorityScope]) -> bool {
        self.admission.intervals().cover(store, scopes)
            || self.enrollment.lock().ok().is_some_and(|guard| {
                guard
                    .as_ref()
                    .is_some_and(|held| store.authority_covers(held, scopes))
            })
    }

    pub(super) fn current(&self) -> bool {
        self.admission.current()
    }
}

pub(super) struct Context<'a> {
    pub(super) directory: &'a RuntimeSessionDirectory,
    resolved: Option<&'a connect_protocol::session_control::Request>,
    status: Option<(&'a str, &'a OperationRecord)>,
    scope: std::cell::Cell<Option<crate::Scope>>,
}

impl Context<'_> {
    /// An invitation that names one member twice (by identity and by
    /// participant) with the repeats left out, or `None` when nobody repeats.
    ///
    /// Signed admission answers only whether the caller may invite each
    /// person, and every refusal here reaches the peer as `forbidden`. The
    /// original request stays sealed in the proof, so the Session owner still
    /// refuses the repeat as `invalid-request`, after its own authority check.
    fn each_person_once(&self, request: &Request) -> Option<Request> {
        let Action::Invite { participants, .. } = &request.action else {
            return None;
        };
        let mut people = HashSet::new();
        // Keep a name that does not resolve. The authority check refuses it.
        let distinct = participants
            .iter()
            .filter(|name| {
                let Ok(Target::Member(name)) = Target::parse(name) else {
                    return true;
                };
                self.directory
                    .resolve(&name)
                    .map_or(true, |found| people.insert(&found.member.participant_id))
            })
            .cloned()
            .collect::<Vec<_>>();
        if distinct.len() == participants.len() {
            return None;
        }
        let mut request = request.clone();
        if let Action::Invite { participants, .. } = &mut request.action {
            *participants = distinct;
        }
        Some(request)
    }

    pub(super) fn authorize(&self, meta: &CredentialMetadata, command: &PeerCommand) -> Result<()> {
        // A refreshed invocation may carry two credentials. Preserve the
        // ceiling of both for implicit audiences and manager-only decisions
        // made later by the Rust owner. Keep physical metadata unmodified.
        let mut scope = meta.actor.scope.clone();
        if let Some(prior) = self.scope.take() {
            fn intersect(right: &mut Vec<String>, left: Vec<String>) {
                if left.iter().any(|v| v == "*") {
                    return;
                }
                if right.iter().any(|v| v == "*") {
                    *right = left
                } else {
                    right.retain(|item| left.contains(item))
                }
            }
            let both_manage = prior
                .operations
                .iter()
                .any(|v| matches!(v.as_str(), "*" | "session.manage" | "admin"))
                && (meta.actor.permits("admin") || meta.actor.permits("session.manage"));
            intersect(&mut scope.operations, prior.operations);
            intersect(&mut scope.recipients, prior.recipients);
            if both_manage
                && !scope
                    .operations
                    .iter()
                    .any(|v| matches!(v.as_str(), "*" | "session.manage" | "admin"))
            {
                scope.operations.push("session.manage".into())
            }
        }
        self.scope.set(Some(scope));
        match (command, self.status) {
            (PeerCommand::Conversation(command), None) if command.candidate_cid.is_none() => {
                let connect_protocol::Operation::Close {
                    conversation_id, ..
                } = &command.operation
                else {
                    return Err(Error::forbidden());
                };
                if conversation_id != &self.directory.conversation {
                    return Err(Error::forbidden());
                }
                self.directory.authorize_close(meta, &command.operation)
            }
            (PeerCommand::SessionControl(request), None) => {
                let request = self.resolved.unwrap_or(request);
                match self.each_person_once(request) {
                    Some(distinct) => self.directory.command(meta, &distinct),
                    None => self.directory.command(meta, request),
                }
            }
            (
                PeerCommand::RuntimeSessionDelivery {
                    conversation_id,
                    identities,
                },
                None,
            ) if conversation_id == &self.directory.conversation => {
                self.directory.delivery(meta, identities)
            }
            (PeerCommand::Operation(claim), Some((identity, record))) => {
                self.directory.issuer(meta)?;
                if meta.actor.identity_id != identity
                    || record.conversation_id.as_ref() != Some(&self.directory.conversation)
                    || record.connection_id.is_some()
                {
                    return Err(Error::forbidden());
                }
                if record.command_type == "close" && record.session_id.is_none() {
                    return self.directory.authorize_close_status(
                        &meta.actor,
                        claim,
                        &record.operation_id,
                    );
                }
                if record.command_type == "session.codec-reconcile" {
                    if matches!(&claim.action,OperationAction::Cancel { target_operation_id, .. } if target_operation_id == &record.operation_id)
                    {
                        RuntimeSessionAdmission::require_codec_cancel(
                            claim,
                            &self.directory.conversation,
                            record.session_id.as_deref().ok_or_else(Error::forbidden)?,
                        )?;
                        meta.actor.require("operation.cancel")?;
                        return meta.actor.require("session.update");
                    }
                }
                if record.command_type != "session.codec-reconcile"
                    && record.state.terminal()
                    && !matches!(claim.action, OperationAction::Get { .. })
                {
                    let (target, scope) = RuntimeSessionAdmission::decision_target(
                        claim,
                        &self.directory.conversation,
                        record.session_id.as_deref().ok_or_else(Error::forbidden)?,
                    )?;
                    if target != record.operation_id {
                        return Err(Error::forbidden());
                    }
                    meta.actor.require(scope)?;
                    return meta.actor.require(&record.command_type);
                }
                if !matches!(&claim.action,OperationAction::Get{operation_id} if operation_id==&record.operation_id)
                {
                    return Err(Error::forbidden());
                }
                crate::session_admission::require_get(
                    claim,
                    &self.directory.conversation,
                    record.session_id.as_deref().ok_or_else(Error::forbidden)?,
                )?;
                meta.actor.require("operation.get")?;
                meta.actor
                    .require(if record.command_type == "session.codec-reconcile" {
                        "session.update"
                    } else {
                        &record.command_type
                    })
            }
            _ => Err(Error::forbidden()),
        }
    }
}

impl Store {
    /// Called only after the trusted dispatcher looked up the issuer's
    /// receipt in the Session runtime. A codec cancellation can only name
    /// that same aggregate. This never grants a general operation writer.
    pub fn admit_runtime_session_status(
        &self,
        request: &PeerAuthorityRequest,
        identity: &str,
        record: &OperationRecord,
        wait: &AuthorityWait,
    ) -> Result<PeerAuthorityGuard> {
        self.runtime_session_peer(request, wait, Some((identity, record)))
    }

    pub(super) fn runtime_session_peer(
        &self,
        request: &PeerAuthorityRequest,
        wait: &AuthorityWait,
        status: Option<(&str, &OperationRecord)>,
    ) -> Result<PeerAuthorityGuard> {
        let (conversation, session) = match (&request.command, status) {
            (
                PeerCommand::Conversation(PeerConversationCommand {
                    operation:
                        connect_protocol::Operation::Close {
                            conversation_id, ..
                        },
                    candidate_cid: None,
                }),
                None,
            ) => (conversation_id.as_str(), None),
            (PeerCommand::SessionControl(held), None) => {
                (held.conversation_id.as_str(), Some(held.session_id.clone()))
            }
            (
                PeerCommand::RuntimeSessionDelivery {
                    conversation_id, ..
                },
                None,
            ) => (conversation_id.as_str(), None),
            (PeerCommand::Operation(_), Some((_, record))) => (
                record
                    .conversation_id
                    .as_deref()
                    .ok_or_else(Error::forbidden)?,
                record.session_id.clone(),
            ),
            _ => return Err(Error::forbidden()),
        };
        let owner = self.require_runtime_owner()?;
        let command = match &request.command {
            PeerCommand::SessionControl(held) => Some(held),
            _ => None,
        };
        let closing = matches!(&request.command, PeerCommand::Conversation(_));
        let (directory, guard, gateway) = if closing {
            let (directory, guard) = self.hold_close_directory(conversation, wait)?;
            (directory, guard, None)
        } else {
            let credential = request.credentials.last().ok_or_else(Error::forbidden)?;
            self.session_inputs(conversation, command, credential, wait)?
        };
        let context = Context {
            scope: Default::default(),
            directory: &directory,
            status,
            resolved: gateway.as_ref().map(|g| &g.request),
        };
        let (metadata, key, expires_at, witness) =
            admission::session_credentials(self, wait, request, &context, &owner, &guard)?;
        wait.check()?;
        let scope = context.scope.take().ok_or_else(Error::forbidden)?;
        let (guard, enrollment) = if closing
            || command.is_some_and(|r| {
                matches!(
                    r.action,
                    connect_protocol::session_control::Action::End { .. }
                )
            }) {
            (self.try_acquire_authority(&[])?, Some(guard))
        } else {
            (guard, None)
        };
        // A Session command may have to give up its intervals to wait. The
        // retained envelope must not keep a second hold on them.
        let scopes = if command.is_some() {
            self.try_acquire_authority(&[])?
        } else {
            guard.clone()
        };
        let admission = RuntimeSessionAdmission::bind(
            directory,
            &metadata,
            witness,
            guard,
            gateway,
            command,
            Some(scope),
        )?;
        let native_member = (!closing).then(|| {
            (
                admission.member.participant_id.clone(),
                admission.member.membership_epoch,
            )
        });
        let expires_at = expires_at.min(admission.expires_at);
        let proof = PeerAuthorityGuard {
            controller_pair: None,
            session_admission: Some(Box::new(Signed {
                admission,
                session,
                enrollment: std::sync::Mutex::new(enrollment),
            })),
            offer_issuer: None,
            successor: None,
            credential_witness: None,
            membership: None,
            replacement_record: None,
            offer_access: None,
            native_member,
            _owner: owner,
            _scopes: scopes,
            metadata,
            key,
            expires_at,
            request: request.clone(),
            creation_id: None,
        };
        if !proof.current() {
            return Err(Error::forbidden());
        }
        Ok(proof)
    }

    /// Consume the already checked signed admission. No lookup or nested
    /// reader occurs while an authority mutation may be waiting.
    pub(crate) fn held_runtime_session(
        &self,
        credential: &str,
        proof: &PeerAuthorityGuard,
        cid: &str,
        sid: &str,
        matches: impl FnOnce(&PeerCommand) -> bool,
    ) -> Result<RuntimeSessionAdmission> {
        self.held_runtime_scope(credential, proof, cid, Some(sid), matches)
    }

    pub(crate) fn held_runtime_scope(
        &self,
        credential: &str,
        proof: &PeerAuthorityGuard,
        cid: &str,
        sid: Option<&str>,
        matches: impl FnOnce(&PeerCommand) -> bool,
    ) -> Result<RuntimeSessionAdmission> {
        let signed = proof
            .session_admission
            .as_ref()
            .ok_or_else(Error::forbidden)?;
        if !matches(&proof.request.command)
            || !Arc::ptr_eq(&self.require_runtime_owner()?, &proof._owner)
            || !proof.current()
            || proof.request.credentials.last().map(String::as_str) != Some(credential)
            || signed.admission.actor.credential_id != credential
            || signed.admission.conversation != cid
            || signed.session.as_deref() != sid
        {
            return Err(Error::forbidden());
        }
        drop(
            signed
                .enrollment
                .lock()
                .map_err(|_| Error::storage())?
                .take(),
        );
        let mut admission = signed.admission.clone();
        admission.expires_at = admission.expires_at.min(proof.expires_at());
        Ok(admission)
    }
}

impl Store {
    /// Move the signed writer out of the shared grant exactly once.
    /// Retained envelopes keep only the original negative liveness pins.
    pub(crate) fn take_close_enrollment(
        &self,
        proof: &PeerAuthorityGuard,
        credential: &str,
        operation: &connect_protocol::Operation,
    ) -> Result<(RuntimeSessionAdmission, Arc<AuthorityGuardSet>)> {
        self.require_peer_origin(proof, credential)?;
        let signed = proof
            .session_admission
            .as_ref()
            .ok_or_else(Error::forbidden)?;
        if !matches!(&proof.request.command,PeerCommand::Conversation(command) if
              &command.operation==operation && command.candidate_cid.is_none())
            || signed.session.is_some()
            || signed.admission.actor.credential_id != credential
        {
            return Err(Error::forbidden());
        }
        let mut admission = signed.admission.clone();
        admission.expires_at = admission.expires_at.min(proof.expires_at());
        let guard = signed
            .enrollment
            .lock()
            .map_err(|_| Error::storage())?
            .take()
            .ok_or_else(Error::forbidden)?;
        Ok((admission, guard))
    }
}
