//! Handoff intention identity and current source metadata, never native IO authority.
use super::*;
mod attempt;
mod owned;
mod restart;
use std::sync::Weak;

#[derive(Clone)]
pub struct NativeHandoffOrigin {
    // Only the current active Session may prepare and publish this move.
    // Settlement and retirement have independent original-attempt custody.
    pub(crate) movement: crate::runtime_membership::Generation,
    pub(crate) owner_actor: Option<Actor>,
    pub(crate) session_incarnation: Option<String>,
    tenant: String,
    pub(crate) owner: Weak<crate::InstallationOwnership>,
    pub(crate) runtime: String,
    pub(crate) record: String,
    pub(crate) credential: String,
    pub(crate) digest: String,
    pub(crate) request: TransitionRequest,
    policy_ref: String,
    consultation: Option<String>,
}
impl std::fmt::Debug for NativeHandoffOrigin {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("NativeHandoffOrigin(redacted)")
    }
}
/// Current metadata only. In particular, a reference is not consent, a current
/// media reader, incoming decoded readiness, an engine plan or an attempt lease.
#[derive(Clone, PartialEq, Eq)]
pub struct NativeHandoffContext {
    pub operation_record_id: String,
    pub conversation_id: String,
    pub session_id: String,
    pub source_participant: String,
    pub target_participant: String,
    pub source_connection_id: Option<String>,
    pub target_connection_id: Option<String>,
    pub retained_connection_id: String,
    pub policy_ref: String,
    pub consultation_record_id: Option<String>,
    pub outgoing: OutgoingDisposition,
    pub role_scope: RoleScope,
}
impl std::fmt::Debug for NativeHandoffContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("NativeHandoffContext(redacted)")
    }
}
fn reference(request: &TransitionRequest, name: &str, required: bool) -> Result<Option<String>> {
    let Some(value) = request.payload_extensions.get(name) else {
        return if required {
            Err(Error::new(
                "invalid-request",
                "Native handoff requires a policy reference",
            ))
        } else {
            Ok(None)
        };
    };
    let value = value.as_str().ok_or_else(invalid)?;
    id(value)?;
    Ok(Some(value.to_owned()))
}
impl NativeHandoffOrigin {
    /// Authenticated tenant that owns the original journal operation.
    pub fn tenant(&self) -> &str {
        &self.tenant
    }

    pub(crate) fn owner_current(&self, store: &Store) -> Result<bool> {
        let owner = store.require_runtime_owner()?;
        Ok(self.runtime == store.runtime_epoch()
            && owner.current()
            && self
                .owner
                .upgrade()
                .is_some_and(|same| Arc::ptr_eq(&same, &owner)))
    }
    pub(crate) fn session_owner(
        &self,
        store: &Store,
    ) -> Result<Option<Arc<crate::NativeSessionOwner>>> {
        let Some(incarnation) = &self.session_incarnation else {
            return Ok(None);
        };
        store
            .media_authorization
            .session_owners
            .get(&self.request.session_id)?
            .filter(|owner| owner.tenant() == self.tenant && owner.incarnation() == incarnation)
            .map(Some)
            .ok_or_else(|| {
                Error::new(
                    "reconciliation-required",
                    "Original Session owner has retired",
                )
            })
    }
    pub fn record_id(&self) -> &str {
        &self.record
    }
    pub fn request(&self) -> &TransitionRequest {
        &self.request
    }
    pub(crate) fn context(&self, store: &Store, c: &Connection) -> Result<NativeHandoffContext> {
        context(store, c, self)
    }
    pub(crate) fn require(&self, store: &Store, c: &Connection) -> Result<Actor> {
        let owner = store.require_runtime_owner()?;
        if !self.movement.current()
            || self.runtime != store.runtime_epoch()
            || !owner.current()
            || !self
                .owner
                .upgrade()
                .is_some_and(|old| Arc::ptr_eq(&old, &owner))
        {
            return Err(Error::forbidden());
        }
        let actor = actor_from_connection(c, &self.credential)?;
        actor.require("session.handoff")?;
        let row = rows::by_record(c, &self.record)?;
        row.require_handoff_model()?;
        if row.digest != self.digest || rows::request(&row)? != self.request {
            return Err(Error::forbidden());
        }
        if row.native_handoff {
            let exact: bool = if let Some((b, _, _)) =
                crate::runtime_membership::topology::attempts::physical(c, &self.record)?
            {
                b.runtime == self.runtime
                    && b.credential == self.credential
                    && b.until > crate::now()
                    && row.worker.as_deref() == Some(b.attempt.as_str())
            } else {
                c.query_row("SELECT EXISTS(SELECT 1 FROM issued_native_handoffs n JOIN handoff_operations o ON o.record_id=n.operation_record_id WHERE n.operation_record_id=?1 AND n.runtime_epoch=?2 AND n.credential_id=?3 AND n.original_digest=?4 AND n.lease_owner=n.attempt_id AND n.lease_expires_at>?5)",params![self.record,self.runtime,self.credential,self.digest,crate::now()],|r|r.get(0)).map_err(|_|Error::storage())?
            };
            if !exact || row.record.state != OperationState::Preparing {
                return Err(Error::forbidden());
            }
        } else if row.record.state != OperationState::Accepted || row.worker.is_some() {
            return Err(Error::forbidden());
        }
        authority::execution(c, &actor, &row, store)?;
        Ok(actor)
    }
}
impl Store {
    // One committed snapshot discovers the immutable original's scope. Release it
    // before waiting for the grant, then read and revalidate in a fresh snapshot.
    fn read_native_handoff_metadata<T>(
        &self,
        credential: &str,
        operation_id: &str,
        wait: &crate::AuthorityWait,
        read: impl FnOnce(&Connection, String, rows::Saved) -> Result<T>,
    ) -> Result<T> {
        let original = |c: &Connection| {
            let actor = actor_from_connection(c, credential)?;
            actor.require("session.handoff")?;
            let tenant = authority::tenant(c, &actor)?;
            let row = rows::find(c, &tenant, &actor.identity_id, operation_id)?
                .ok_or_else(Error::forbidden)?;
            if !row.ledger || row.record.command_type != "session.handoff" {
                return Err(Error::forbidden());
            }
            authority::read(c, &actor, &row)?;
            Ok((tenant, row))
        };
        loop {
            let scopes = {
                let mut reader = OperationSql::snapshot(self, Some(wait))?;
                let tx = reader.transaction().map_err(|_| Error::storage())?;
                let (_, row) = original(&tx)?;
                let scopes = admission::owner_and_conversation_readers(&row)?;
                tx.commit().map_err(|_| Error::storage())?;
                scopes
            };
            let held = self.acquire_authority(&scopes, wait)?;
            let mut reader = OperationSql::snapshot(self, Some(wait))?;
            let tx = reader.transaction().map_err(|_| Error::storage())?;
            let (tenant, row) = original(&tx)?;
            if !self.authority_covers(&held, &admission::owner_and_conversation_readers(&row)?) {
                continue;
            }
            let value = read(&tx, tenant, row)?;
            tx.commit().map_err(|_| Error::storage())?;
            wait.check()?;
            return Ok(value);
        }
    }

    /// Record a definitive local refusal before any native attempt exists.
    /// This accepts no effect evidence and cannot settle prepared/unknown IO.
    /// The owner still needs a current named grant and the exact admitted intent;
    /// changed target policy need not remain executable to report its refusal.
    pub fn fail_native_handoff_preflight(
        &self,
        credential: &str,
        mut command: TransitionCommand,
        code: &str,
    ) -> Result<bool> {
        command.normalize()?;
        if !matches!(command.intent, TransitionIntent::Handoff { .. })
            || !matches!(
                code,
                "unsupported-media-profile"
                    | "preflight-timeout"
                    | "capacity-exceeded"
                    | "private-context-required"
                    | "invalid-request"
                    | "forbidden"
                    | "conflict"
                    | "telephone-agent-unsupported"
                    | "telephone-audience-unsupported"
            )
        {
            return Err(invalid());
        }
        self.require_runtime_owner()?;
        let held = self.transition_operation_authority(
            credential,
            &command.operation_id,
            &["session.handoff"],
            None,
        )?;
        let mut c = self.connection_with_authority(&held)?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        let actor = actor_from_connection(&tx, credential)?;
        actor.require("session.handoff")?;
        let row = rows::find(
            &tx,
            &authority::tenant(&tx, &actor)?,
            &actor.identity_id,
            &command.operation_id,
        )?
        .ok_or_else(Error::forbidden)?;
        authority::read(&tx, &actor, &row)?;
        admission::require_row(self, &held, &row)?;
        let request = command.with_expiry(row.record.expires_at.ok_or_else(Error::storage)?);
        if rows::request(&row)? != request {
            return Err(conflict());
        }
        row.require_handoff_model()?;
        if row.record.state != OperationState::Accepted
            || row.record.cancel_requested
            || row.worker.is_some()
            || row.native_handoff
            || !row.record.effects.is_empty()
        {
            return Ok(false);
        }
        if native_control::admission(&tx, &row.record.record_id)?.is_some() {
            let pending = native_control::settle(
                self,
                &tx,
                &row,
                Some(serde_json::json!({"code":code,"source":"native-handoff"})),
                None,
            )?;
            pending.commit(self, tx, || Ok(()))?;
            return Ok(true);
        }
        tx.execute(
            "UPDATE operations SET problem_json=?2 WHERE record_id=?1",
            params![
                row.record.record_id,
                serde_json::json!({"code":code,"source":"native-handoff"}).to_string()
            ],
        )
        .map_err(|_| Error::storage())?;
        rows::change(&tx, &row, OperationState::Failed, None, self)?;
        tx.commit().map_err(|_| Error::storage())?;
        Ok(true)
    }
    /// Issue an immutable weak source for an already accepted exact command.
    /// A fresh current same-owner key may acquire a new source before any
    /// execution custody exists; an old source never borrows that fresh grant.
    pub fn native_handoff_origin(
        &self,
        credential: &str,
        command: TransitionCommand,
    ) -> Result<NativeHandoffOrigin> {
        self.native_handoff_origin_with_wait(
            credential,
            command,
            &crate::AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT).on_unlock(),
        )
    }

    pub fn native_handoff_origin_with_wait(
        &self,
        credential: &str,
        mut command: TransitionCommand,
        wait: &crate::AuthorityWait,
    ) -> Result<NativeHandoffOrigin> {
        command.normalize()?;
        if !matches!(command.intent, TransitionIntent::Handoff { .. }) {
            return Err(Error::forbidden());
        }
        let operation_id = command.operation_id.clone();
        self.read_native_handoff_metadata(credential, &operation_id, wait, |c, tenant, row| {
            let request = command.with_expiry(row.record.expires_at.ok_or_else(Error::storage)?);
            if rows::request(&row)? != request {
                return Err(Error::forbidden());
            }
            if matches!(request.intent, TransitionIntent::Handoff { role_scope: RoleScope::Session,
                outgoing: OutgoingDisposition::Observe, .. }) {
                let owned=if let Some(a)=native_control::admission(c,&row.record.record_id)?{
                    a.model.is_some()
                }else{c.query_row(
                    "SELECT EXISTS(SELECT 1 FROM operation_observations WHERE source=?1 AND source_event_id=?2 AND operation_record_id=?2)",
                    params![owned::OWNER_ADMISSION,row.record.record_id], |r|r.get(0),
                ).map_err(|_| Error::storage())?};
                if owned { return Err(Error::new("conflict","Original handoff is assigned to its Rust Session owner")); }
            }
            let policy_ref = reference(&request, "policy_ref", true)?.ok_or_else(invalid)?;
            let consultation = reference(&request, "consultation_record_id", false)?;
            let owner = self.require_runtime_owner()?;
            let origin = NativeHandoffOrigin {
                movement: crate::runtime_membership::adapters::movement(
                    c, &request.conversation_id, &request.session_id,
                )?,
                owner_actor: None,
                session_incarnation: None,
                tenant,
                owner: Arc::downgrade(&owner),
                runtime: self.runtime_epoch().into(),
                record: row.record.record_id,
                credential: credential.into(),
                digest: row.digest,
                request,
                policy_ref,
                consultation,
            };
            if row.native_handoff {
                origin.require_reserved_attempt(row.worker.as_deref(), &row.record.effects)?;
            }
            origin.require(self, c)?;
            context(self, c, &origin)?;
            Ok(origin)
        })
    }

    /// Revalidate metadata under the original operation's bounded authority
    /// footprint. The returned value holds no owned reader or transaction.
    pub fn native_handoff_context(
        &self,
        origin: &NativeHandoffOrigin,
    ) -> Result<NativeHandoffContext> {
        self.native_handoff_context_with_wait(
            origin,
            &crate::AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT).on_unlock(),
        )
    }

    pub fn native_handoff_context_with_wait(
        &self,
        origin: &NativeHandoffOrigin,
        wait: &crate::AuthorityWait,
    ) -> Result<NativeHandoffContext> {
        if let Some(owner) = origin.session_owner(self)? {
            wait.check()?;
            return owner.context(origin);
        }
        self.read_native_handoff_metadata(
            &origin.credential,
            &origin.request.operation_id,
            wait,
            |c, _, _| {
                origin.require(self, c)?;
                context(self, c, origin)
            },
        )
    }

    /// Derive the Core control principal from this exact original's current grant.
    pub fn native_handoff_credential(
        &self,
        origin: &NativeHandoffOrigin,
        wait: &crate::AuthorityWait,
    ) -> Result<crate::CredentialMetadata> {
        if origin.session_incarnation.is_some() {
            return self.owned_native_handoff_credential(origin, wait);
        }
        self.read_native_handoff_metadata(
            &origin.credential,
            &origin.request.operation_id,
            wait,
            |c, _, _| {
                origin.require(self, c)?;
                crate::peer_credentials::credential_metadata(c, &origin.credential)
            },
        )
    }
}
fn context(
    store: &Store,
    c: &Connection,
    origin: &NativeHandoffOrigin,
) -> Result<NativeHandoffContext> {
    let TransitionIntent::Handoff {
        source_participant,
        target_participant,
        retained_connid,
        candidate_connid,
        outgoing,
        role_scope,
        ..
    } = &origin.request.intent
    else {
        return Err(Error::forbidden());
    };
    let mut source = origin.request.connection_id.clone();
    let mut target = candidate_connid.clone();
    if let Some(record) = &origin.consultation {
        let private = super::native_returns::target(c, store, record)?;
        if private.conversation != origin.request.conversation_id
            || private.session != origin.request.session_id
            || private.remote != *retained_connid
        {
            return Err(Error::forbidden());
        }
        let members = private.selection["private"]
            .as_array()
            .ok_or_else(Error::storage)?;
        if members.len() != 2 {
            return Err(Error::forbidden());
        }
        let select = |pid: &str| -> Result<&serde_json::Value> {
            let matches = members
                .iter()
                .filter(|p| p["participant_id"] == pid)
                .collect::<Vec<_>>();
            if matches.len() != 1 {
                return Err(Error::forbidden());
            }
            Ok(matches[0])
        };
        let original_source = select(source_participant)?;
        let original_target = select(target_participant)?;
        let selected_source = source.clone().unwrap_or(
            original_source["connection_id"]
                .as_str()
                .ok_or_else(Error::storage)?
                .into(),
        );
        let selected_target = target.clone().unwrap_or(
            original_target["connection_id"]
                .as_str()
                .ok_or_else(Error::storage)?
                .into(),
        );
        // Pin original incarnations and membership epochs even when the
        // caller omitted a physical Connection assertion. Old private context
        // cannot be inherited by readmission, replacement or another runtime.
        // An explicitly prepared replacement may be selected for the same
        // original member epoch. Its generation must have been frozen by this
        // handoff's admission; a historical private leg never supplies it.
        for (slot, selected) in [
            (original_source, selected_source.as_str()),
            (original_target, selected_target.as_str()),
            (&private.selection["remote"], retained_connid.as_str()),
        ] {
            crate::runtime_membership::adapters::require(
                c,
                &origin.request.session_id,
                slot["participant_id"].as_str().ok_or_else(Error::storage)?,
                slot["membership_epoch"]
                    .as_u64()
                    .ok_or_else(Error::storage)?,
            )?;
            let original = slot["connection_id"] == selected;
            // The caller of the consultation may be on a phone. No device row
            // describes that call. Its own recorded description must be current.
            if crate::peer_authority::is_phone(slot) {
                if !original || selected != retained_connid {
                    return Err(Error::forbidden());
                }
                if slot["source_kind"] == "installed-sip" {
                    return Err(crate::peer_authority::moved_telephone_stays());
                }
                store.sip_audience_snapshot_facts(
                    c,
                    slot,
                    &origin.request.conversation_id,
                    &origin.request.session_id,
                )?;
                continue;
            }
            let current = if let Some(live) =
                crate::peer_authority::held_connection(c, &origin.request.session_id, selected)?
            {
                let now = live.origin();
                let generation = if original {
                    if slot["runtime_connection_id"] != now.runtime_connection_id() {
                        return Err(Error::forbidden());
                    }
                    slot["generation"].as_u64()
                } else {
                    c.query_row(
                        "SELECT generation FROM handoff_connections
                         WHERE operation_record_id=?1 AND connection_id=?2",
                        params![origin.record, selected],
                        |r| r.get(0),
                    )
                    .optional()
                    .map_err(|_| Error::storage())?
                };
                generation == Some(now.generation())
                    && slot["participant_id"] == now.participant_id()
                    && slot["membership_epoch"] == now.membership_epoch()
            } else {
                c.query_row(
                "SELECT EXISTS(SELECT 1 FROM current_native_connections v
                 JOIN connect_current_participants_v161 p ON p.participant_id=v.participant_id AND p.membership_epoch=v.membership_epoch AND p.active=1

                 JOIN current_native_lifetimes l ON l.connection_id=v.id AND l.generation=v.generation AND l.runtime_epoch=v.observed_runtime_id AND l.retired=0
                 JOIN current_native_offers o ON o.connection_id=v.id
                 WHERE v.id=?1 AND v.session_id=?2 AND v.state IN ('ready','active')
                   AND v.participant_id=?4 AND v.membership_epoch=?5 AND v.observed_runtime_id=?6
                   AND ((?8=1 AND v.generation=?3 AND o.runtime_connection_id=?7)
                     OR (?8=0 AND EXISTS(SELECT 1 FROM handoff_connections a WHERE a.operation_record_id=?9 AND a.connection_id=v.id AND a.generation=v.generation))))",
                params![selected,origin.request.session_id,
                    slot["generation"].as_u64().ok_or_else(Error::storage)?,slot["participant_id"].as_str().ok_or_else(Error::storage)?,
                    slot["membership_epoch"].as_u64().ok_or_else(Error::storage)?,store.runtime_epoch(),slot["runtime_connection_id"].as_str().ok_or_else(Error::storage)?,original,origin.record],
                |r|r.get(0),
            ).map_err(|_|Error::storage())?
            };
            if !current {
                return Err(Error::forbidden());
            }
        }
        source = Some(selected_source);
        target = Some(selected_target);
    }
    Ok(NativeHandoffContext {
        operation_record_id: origin.record.clone(),
        conversation_id: origin.request.conversation_id.clone(),
        session_id: origin.request.session_id.clone(),
        source_participant: source_participant.clone(),
        target_participant: target_participant.clone(),
        source_connection_id: source,
        target_connection_id: target,
        retained_connection_id: retained_connid.clone(),
        policy_ref: origin.policy_ref.clone(),
        consultation_record_id: origin.consultation.clone(),
        outgoing: *outgoing,
        role_scope: *role_scope,
    })
}
