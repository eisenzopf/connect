use super::*;

impl Store {
    /// Original operation and external signer only. The Session owner's context
    /// decides membership, roles, selected endpoints and topology.
    pub fn owned_native_handoff_origin(
        &self,
        credential: &str,
        mut command: TransitionCommand,
        wait: &crate::AuthorityWait,
    ) -> Result<NativeHandoffOrigin> {
        command.normalize()?;
        if !matches!(
            &command.intent,
            TransitionIntent::Handoff {
                role_scope: RoleScope::Session,
                outgoing: OutgoingDisposition::Observe,
                ..
            }
        ) {
            return Err(Error::forbidden());
        }
        let owner = self.native_session_owner(&command.session_id)?;
        let mut reader = self.snapshot_reader.take(Some(wait))?;
        let identity = actor_from_connection(&reader, credential)?.identity_id;
        let held = self.try_acquire_authority(&[crate::AuthorityScope::identity(
            &identity,
            crate::AuthorityMode::Read,
        )?])?;
        let tx = reader.transaction().map_err(|_| Error::storage())?;
        let actor = actor_from_connection(&tx, credential)?;
        actor.require("session.handoff")?;
        if actor.identity_id != identity {
            return Err(Error::forbidden());
        }
        // This narrow pilot supports direct signers. Delegated issuer change
        // events need their own bound dependency before enabling that profile.
        let delegated: bool = tx
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM user_delegations WHERE credential_id=?1)",
                [credential],
                |r| r.get(0),
            )
            .map_err(|_| Error::storage())?;
        if delegated {
            return Err(Error::forbidden());
        }
        let tenant = authority::tenant(&tx, &actor)?;
        let row = rows::find(&tx, &tenant, &identity, &command.operation_id)?
            .ok_or_else(Error::forbidden)?;
        if row.record.command_type != "session.handoff"
            || !row.ledger
            || row.tombstoned
            || row.record.cancel_requested
            || !matches!(
                row.record.state,
                OperationState::Accepted | OperationState::Preparing
            )
        {
            return Err(Error::forbidden());
        }
        let request = command.with_expiry(row.record.expires_at.ok_or_else(Error::storage)?);
        if rows::request(&row)? != request || request.expires_at <= crate::now() {
            return Err(Error::forbidden());
        }
        let origin = NativeHandoffOrigin {
            tenant,
            owner: Arc::downgrade(&self.require_runtime_owner()?),
            runtime: self.runtime_epoch().to_owned(),
            record: row.record.record_id,
            credential: credential.to_owned(),
            digest: row.digest,
            policy_ref: reference(&request, "policy_ref", true)?.ok_or_else(invalid)?,
            consultation: reference(&request, "consultation_record_id", false)?,
            owner_actor: Some(actor),
            request,
        };
        owner.bind_origin(&origin)?;
        tx.commit().map_err(|_| Error::storage())?;
        drop(held);
        wait.check()?;
        Ok(origin)
    }

    pub fn owned_native_handoff_credential(
        &self,
        origin: &NativeHandoffOrigin,
        wait: &crate::AuthorityWait,
    ) -> Result<crate::CredentialMetadata> {
        let owner = self.native_session_owner(&origin.request.session_id)?;
        owner.context(origin)?;
        let actor = origin.owner_actor.as_ref().ok_or_else(Error::forbidden)?;
        let _guard = self.try_acquire_authority(&[crate::AuthorityScope::identity(
            &actor.identity_id,
            crate::AuthorityMode::Read,
        )?])?;
        let mut reader = self.snapshot_reader.take(Some(wait))?;
        let tx = reader.transaction().map_err(|_| Error::storage())?;
        let current = actor_from_connection(&tx, &origin.credential)?;
        current.require("session.handoff")?;
        if current.identity_id != actor.identity_id || !origin.owner_current(self)? {
            return Err(Error::forbidden());
        }
        let metadata = crate::peer_credentials::credential_metadata(&tx, &origin.credential)?;
        tx.commit().map_err(|_| Error::storage())?;
        Ok(metadata)
    }
}
