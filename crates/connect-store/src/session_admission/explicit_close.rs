//! Pin the exact caller and roster while the Conversation owner takes the cut.
//! Release the authority writer before dispatching any child Session end.
use super::*;
use connect_protocol::{
    conversations::{Conversation, Participant},
    Operation,
};

impl Store {
    pub fn admit_conversation_close(
        &self,
        credential: &str,
        operation: &Operation,
        peer: Option<&crate::PeerAuthorityGuard>,
    ) -> Result<(
        RuntimeSessionAdmission,
        Conversation,
        Arc<AuthorityGuardSet>,
    )> {
        let Operation::Close {
            conversation_id: cid,
            options,
            request_id,
        } = operation
        else {
            return Err(Error::forbidden());
        };
        options.validate()?;
        connect_protocol::transitions::id(request_id)?;
        connect_protocol::transitions::id(cid)?;
        let wait = AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT);
        let view = |c: &rusqlite::Connection, actor: &Actor| {
            // Providers without Session release evidence must still block closure.
            crate::sessions::ensure_external_releases(c, cid)?;
            crate::conversation_control::view(c, actor, cid)
        };
        let (proof, view, cut) = if let Some(held) = peer {
            let (proof, cut) = self.take_close_enrollment(held, credential, operation)?;
            let db = self.try_connection_with_wait(&wait)?;
            let result = crate::authority_facts::steady(&db, |c| view(c, &proof.actor))?;
            (proof, result, cut)
        } else {
            let owner = self.require_runtime_owner()?;
            let (directory, cut) = self.hold_close_directory(cid, &wait)?;
            let db = self.try_connection_with_wait(&wait)?;
            let (metadata, witness, result) = crate::authority_facts::steady(&db, |c| {
                let metadata = crate::peer_credentials::credential_metadata(c, credential)?;
                directory.authorize_close(&metadata, operation)?;
                let witness =
                    crate::peer_authority::credential_witness::session_http(&owner, &metadata)?;
                let result = view(c, &metadata.actor)?;
                Ok((metadata, witness, result))
            })?;
            drop(db);
            let proof = RuntimeSessionAdmission::bind(
                directory,
                &metadata,
                witness,
                self.try_acquire_authority(&[])?,
                None,
                None,
                None,
            )?;
            (proof, result, cut)
        };
        if !proof.current()
            || proof.conversation != *cid
            || !self.authority_covers(&cut, &proof.scopes)
            || !self.authority_covers(
                &cut,
                &[AuthorityScope::conversation(cid, AuthorityMode::Write)?],
            )
        {
            return Err(Error::forbidden());
        }
        self.require_attached_providers(cid)?;
        wait.check()?;
        Ok((proof, view, cut))
    }
}

impl RuntimeSessionDirectory {
    /// The caller has checked the complete live audience. Rebuild the
    /// response from this pinned generation and the owner's committed close.
    /// A withdrawal after close updates both the roster and public revision.
    pub(super) fn closed_conversation(
        &self,
        close: Option<crate::RuntimeConversationClose>,
    ) -> Result<Conversation> {
        let Some(crate::RuntimeConversationClose::Closed {
            revision, event, ..
        }) = close
        else {
            return Err(Error::new(
                "unavailable",
                "Conversation close awaits release evidence",
            ));
        };
        if event.conversation_id != self.conversation {
            return Err(Error::forbidden());
        }
        if self.members.len() > 128 {
            return Err(Error::new(
                "capacity-exceeded",
                "Conversation participant bound exceeded",
            ));
        }
        let mut participants: Vec<_> = self
            .members
            .iter()
            .filter(|m| m.member.active)
            .map(|m| Participant {
                participant_id: m.member.participant_id.clone(),
                identity_id: m.member.identity_id.clone(),
                kind: m.member.kind.clone(),
                role: m.member.role.clone(),
                display_name: m.display_name.clone(),
            })
            .collect();
        participants.sort_unstable_by(|a, b| a.participant_id.cmp(&b.participant_id));
        Ok(Conversation {
            id: self.conversation.clone(),
            tenant_id: self.tenant.clone(),
            policy: self.policy,
            idle_close_secs: self.idle_close_secs,
            metadata: self.metadata.clone(),
            participants,
            opened_at: self.opened_at,
            revision: crate::session_media::closed_revision(self.revision, revision)?,
            closed: true,
            closed_at: Some(event.closed_at),
            reason_code: Some(event.reason_code),
            reason: Some(event.reason),
            receipt: None,
        })
    }

    pub(crate) fn authorize_close_status(
        &self,
        actor: &Actor,
        claim: &crate::PeerOperationClaim,
        original: &str,
    ) -> Result<()> {
        use connect_protocol::transitions::OperationAction;
        if !matches!(&claim.action, OperationAction::Get { operation_id } if operation_id == original)
            || claim.conversation_id.as_ref() != Some(&self.conversation)
            || claim.session_id.is_some()
            || claim.connection_id.is_some()
            || self
                .members
                .iter()
                .filter(|m| m.member.active)
                .any(|m| !actor.permits_recipient(&m.member.identity_id))
        {
            return Err(Error::forbidden());
        }
        actor.require("operation.get")?;
        actor.require("close")
    }

    pub(crate) fn authorize_close(
        &self,
        metadata: &CredentialMetadata,
        operation: &Operation,
    ) -> Result<()> {
        self.issuer(metadata)?;
        metadata.actor.require(operation.required_scope())?;
        if self.closed
            || self
                .members
                .iter()
                .any(|m| !metadata.actor.permits_recipient(&m.member.identity_id))
        {
            return Err(Error::forbidden());
        }
        Ok(())
    }
}
