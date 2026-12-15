//! Pin the exact caller and roster while the Conversation owner takes the cut.
//! Release the authority writer before dispatching any child Session end.
use super::*;
use connect_protocol::{conversations::Conversation, Operation};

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
        wait.check()?;
        Ok((proof, view, cut))
    }
}

impl RuntimeSessionDirectory {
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
