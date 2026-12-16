use super::*;

pub(super) const OWNER_ADMISSION: &str = "native-session-owner-admission";

impl Store {
    pub(in crate::transitions) fn session_owner_at_admission(
        &self,
        c: &Connection,
        actor: &Actor,
        request: &TransitionRequest,
    ) -> Result<Option<Arc<crate::NativeSessionOwner>>> {
        if !matches!(
            request.intent,
            TransitionIntent::Handoff {
                role_scope: RoleScope::Session,
                outgoing: OutgoingDisposition::Observe,
                ..
            }
        ) {
            return Ok(None);
        }
        let Some(owner) = self
            .media_authorization
            .session_owners
            .get(&request.session_id)?
        else {
            return Ok(None);
        };
        if !owner.matches_admission(actor, request) {
            return Ok(None);
        }
        let delegated = crate::user_delegation::parent(c, &actor.credential_id)?.is_some();
        Ok((!delegated).then_some(owner))
    }

    /// The first accepted original fixes the execution lane. A change in policy,
    /// rollout, or installation cannot move that original to another publisher.
    pub fn native_session_owner_for_command(
        &self,
        credential: &str,
        command: &TransitionCommand,
    ) -> Result<Option<Arc<crate::NativeSessionOwner>>> {
        self.native_session_owner_for_command_with_wait(
            credential,
            command,
            &crate::AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT).on_unlock(),
        )
    }

    pub fn native_session_owner_for_command_with_wait(
        &self,
        credential: &str,
        command: &TransitionCommand,
        wait: &crate::AuthorityWait,
    ) -> Result<Option<Arc<crate::NativeSessionOwner>>> {
        if !matches!(
            command.intent,
            TransitionIntent::Handoff {
                role_scope: RoleScope::Session,
                outgoing: OutgoingDisposition::Observe,
                ..
            }
        ) {
            return Ok(None);
        }
        let mut reader = OperationSql::snapshot(self, Some(wait))?;
        let tx = reader.transaction().map_err(|_| Error::storage())?;
        let actor = actor_from_connection(&tx, credential)?;
        actor.require("session.handoff")?;
        let tenant = authority::tenant(&tx, &actor)?;
        let enrolled: Option<(Option<String>, Option<String>)> = if let Some(id) =
            native_control::find(&tx, &tenant, &actor.identity_id, &command.operation_id)?
        {
            let row = rows::unlisted(&tx, &id)?;
            if row.record.command_type != "session.handoff"
                || row.record.session_id.as_ref() != Some(&command.session_id)
                || row.record.conversation_id.as_ref() != Some(&command.conversation_id)
            {
                return Err(Error::forbidden());
            }
            let base = native_control::admission(&tx, &id)?.ok_or_else(Error::storage)?;
            Some(match &base.model {
                None => (None, None),
                Some((hash, data)) => (Some(hash.clone()), Some(data.clone())),
            })
        } else {
            tx.query_row(
            "SELECT b.digest,b.data_json FROM operations o
             LEFT JOIN operation_observations b ON b.source=?1 AND b.source_event_id=o.record_id AND b.operation_record_id=o.record_id
             WHERE o.tenant_id=?2 AND o.owner_id=?3 AND o.operation_id=?4 AND o.command_type='session.handoff' AND o.session_id=?5 AND o.conversation_id=?6",
            params![OWNER_ADMISSION, tenant, actor.identity_id, command.operation_id, command.session_id,command.conversation_id], |r|Ok((r.get(0)?,r.get(1)?))
        ).optional().map_err(|_|Error::storage())?
        };
        match enrolled {
            Some((Some(hash), Some(data))) => {
                let id = handoff_model::incarnation(&hash, &data)
                    .ok_or_else(handoff_model::unsupported)?;
                self.media_authorization
                    .session_owners
                    .get(&command.session_id)?
                    .filter(|o| o.tenant() == tenant && o.incarnation() == id)
                    .map(Some)
                    .ok_or_else(|| {
                        Error::new(
                            "reconciliation-required",
                            "The original Session owner is no longer installed",
                        )
                    })
            }
            Some((None, None)) => Ok(None),
            Some(_) => Err(handoff_model::unsupported()),
            None => Err(Error::forbidden()),
        }
    }

    pub(in crate::transitions) fn journal_session_owner_admission(
        tx: &Connection,
        record: &str,
        identity: &str,
        incarnation: &str,
    ) -> Result<()> {
        let (hash, data) = digest(&handoff_model::admission(incarnation))?;
        tx.execute("INSERT INTO operation_observations(id,operation_record_id,source,source_event_id,digest,actor_id,data_json,observed_at)
                    VALUES(?1,?2,?3,?2,?4,?5,?6,?7)",params![format!("obs_{}",uuid::Uuid::new_v4()),record,OWNER_ADMISSION,hash,identity,data,crate::now()]).map_err(|_|Error::storage())?;
        Ok(())
    }

    /// Original operation and external signer only. The Session owner's context
    /// decides membership, roles, selected endpoints and topology.
    pub fn owned_native_handoff_origin(
        &self,
        credential: &str,
        command: TransitionCommand,
        wait: &crate::AuthorityWait,
    ) -> Result<NativeHandoffOrigin> {
        let owner = self
            .native_session_owner_for_command_with_wait(credential, &command, wait)?
            .ok_or_else(Error::forbidden)?;
        self.owned_native_handoff_origin_for_owner(credential, command, &owner, wait)
    }

    pub fn owned_native_handoff_origin_for_owner(
        &self,
        credential: &str,
        mut command: TransitionCommand,
        owner: &Arc<crate::NativeSessionOwner>,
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
        let mut reader = OperationSql::snapshot(self, Some(wait))?;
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
        // This native profile supports direct signers. Delegated issuer change
        // events need their own bound dependency before enabling that profile.
        let delegated = crate::user_delegation::parent(&tx, credential)?.is_some();
        if delegated {
            return Err(Error::forbidden());
        }
        let tenant = authority::tenant(&tx, &actor)?;
        let row = rows::find(&tx, &tenant, &identity, &command.operation_id)?
            .ok_or_else(Error::forbidden)?;
        row.require_handoff_model()?;
        let bound: bool = if let Some(base) = native_control::admission(&tx, &row.record.record_id)?
        {
            base.model.as_ref().is_some_and(|(hash, data)| {
                handoff_model::incarnation(hash, data) == Some(owner.incarnation())
            })
        } else {
            tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM operation_observations WHERE source=?1 AND source_event_id=?2 AND operation_record_id=?2 AND json_extract(data_json,'$.incarnation')=?3)",
            params![OWNER_ADMISSION,row.record.record_id,owner.incarnation()], |r|r.get(0)
        ).map_err(|_| Error::storage())?
        };
        if !bound
            || owner.tenant() != tenant
            || owner.session_id() != command.session_id
            || row.record.command_type != "session.handoff"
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
            movement: crate::runtime_membership::adapters::movement(
                &tx,
                &request.conversation_id,
                &request.session_id,
            )?,
            tenant,
            owner: Arc::downgrade(&self.require_runtime_owner()?),
            runtime: self.runtime_epoch().to_owned(),
            record: row.record.record_id,
            credential: credential.to_owned(),
            digest: row.digest,
            policy_ref: reference(&request, "policy_ref", true)?.ok_or_else(invalid)?,
            consultation: reference(&request, "consultation_record_id", false)?,
            owner_actor: Some(actor),
            session_incarnation: Some(owner.incarnation().to_owned()),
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
        let mut reader = OperationSql::snapshot(self, Some(wait))?;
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
