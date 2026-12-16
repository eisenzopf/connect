//! Retain a proven local business rejection without inventing a physical slot.
use super::*;
pub(super) enum Rejected {
    Stored(OperationRecord),
    Staged(String, Box<native_command::Admission>),
}
impl Store {
    pub(super) fn rejected_native_preparation_at(
        &self,
        c: &Connection,
        credential: &str,
        proof: &PeerAuthorityGuard,
        wire: &OfferIntent,
        hash: &str,
        json: &str,
    ) -> Result<Option<Rejected>> {
        let actor = actor_from_connection(c, credential)?;
        let preparation = connect_protocol::connection_control::PrepareRequest::new(
            wire.clone(),
            "rejection-only".into(),
        );
        let Some(saved) = crate::operations::receipts::receipt(
            c,
            &actor.identity_id,
            &preparation.preparation_id,
        )?
        else {
            return Ok(None);
        };
        let Err(problem) = &saved.result else {
            return Ok(None);
        };
        let connect_protocol::Operation::ConnectionPrepare { request } = &saved.operation else {
            return Err(Error::forbidden());
        };
        if request.intent != *wire {
            return Err(conflict());
        }
        self.require_peer_source(c, proof, credential)?;
        crate::operations::receipts::check_receipt_authority(c, &actor, &saved, None)?;
        crate::audience::require_original(
            c,
            &actor,
            &wire.conversation_id,
            connect_protocol::membership::ContentKind::Session,
            &wire.session_id,
        )?;
        // This is historical failure projection, never endpoint allocation or a
        // new media grant. A revoked old endpoint cannot convert failure to IO.
        let (pid, epoch) = saved.participant.as_ref().ok_or_else(Error::storage)?;
        let private = rows::find(
            c,
            &authority::tenant(c, &actor)?,
            &actor.identity_id,
            &preparation.preparation_id,
        )?
        .ok_or_else(Error::storage)?;
        if private.record.state != OperationState::Failed
            || private.record.session_id.as_deref() != Some(wire.session_id.as_str())
        {
            return Err(Error::storage());
        }
        capacity(c, self, 1)?;
        if !crate::conversations::capacity(c, 1, 0, self)? {
            return Err(Error::new(
                "capacity-exceeded",
                "Native rejection journal capacity exhausted",
            ));
        }
        let record = format!("opr_{}", uuid::Uuid::new_v4());
        let expires = (crate::now() + OFFER_TTL).min(proof.expires_at());
        if expires <= crate::now() {
            return Err(Error::forbidden());
        }
        if native_command::installed(c) {
            let base = native_command::Admission {
                tenant: private.tenant,
                issuer: actor.identity_id.clone(),
                operation: wire.operation_id.clone(),
                command: "connection.offer".into(),
                session: wire.session_id.clone(),
                conversation: wire.conversation_id.clone(),
                connection: wire.connection_id.clone(),
                participant: pid.clone(),
                epoch: *epoch,
                generation: 0,
                expected: wire.expected_revision,
                digest: hash.to_owned(),
                intent: json.to_owned(),
                credential: credential.to_owned(),
                key: proof.request.key_id.clone(),
                device: proof.key.device_id.clone(),
                runtime: self.runtime_epoch().into(),
                source_expires: proof.expires_at(),
                expires,
                resources: saved.resources.clone(),
                source: native_command::Source::Refused {
                    preparation: private.record.record_id,
                    problem: serde_json::to_value(problem).map_err(|_| Error::storage())?,
                },
            };
            return Ok(Some(Rejected::Staged(record, Box::new(base))));
        }
        crate::operations::namespace::insert!(
            c,
            "digest,command_type,conversation_id,session_id,expected_revision,intent_json,state,problem_json,created_at,updated_at,expires_at",
            "?5,'connection.offer',?6,?7,?8,?9,'failed',?10,?11,?11,?12",
            params![record,private.tenant,actor.identity_id,wire.operation_id,hash,wire.conversation_id,private.record.session_id,wire.expected_revision,json,serde_json::to_string(problem).map_err(|_|Error::storage())?,crate::now(),expires],
        )?;
        c.execute_cached(
            "INSERT INTO native_offer_rejections VALUES(?1,?2,?3,?4,?5,?6)",
            params![
                record,
                private.record.record_id,
                credential,
                proof.request.key_id,
                proof.key.device_id,
                proof.expires_at()
            ],
        )
        .map_err(|_| Error::storage())?;
        c.execute_cached("INSERT INTO operation_members(operation_record_id,participant_id,identity_id,membership_epoch) VALUES(?1,?2,?3,?4)", params![record,pid,actor.identity_id,epoch]).map_err(|_|Error::storage())?;
        let row = rows::by_record(c, &record)?;
        covered(self, proof, &row)?;
        rows::event(c, &record, "operation_updated", self)?;
        Ok(Some(Rejected::Stored(rows::view(
            c,
            &actor,
            rows::by_record(c, &record)?,
        )?)))
    }
}

impl Store {
    /// One native control entry point for local preparation and wire status.
    /// Existing wire/private receipts are read first; replay never selects a new
    /// endpoint or repeats a failed preparation. This performs no physical IO.
    pub fn prepare_native_offer_with_peer(
        &self,
        credential: &str,
        proof: &PeerAuthorityGuard,
        transport: Option<connect_protocol::provisioning::EndpointTransport>,
    ) -> Result<OperationRecord> {
        let wire = intent(proof)?;
        let preparation = connect_protocol::connection_control::PrepareRequest::new(
            wire.clone(),
            "lookup-only".into(),
        );
        let exists = {
            let c = self.connection()?;
            self.require_peer_source(&c, proof, credential)?;
            let actor = actor_from_connection(&c, credential)?;
            let tenant = authority::tenant(&c, &actor)?;
            rows::find(&c, &tenant, &actor.identity_id, &wire.operation_id)?.is_some()
                || rows::find(&c, &tenant, &actor.identity_id, &preparation.preparation_id)?
                    .is_some()
        };
        if exists {
            return self.accept_native_offer_with_peer(credential, proof);
        }
        // A control-only peer may inspect an existing immutable receipt. It
        // cannot create a new media slot or manufacture negotiated datagrams.
        let transport = transport.ok_or_else(|| {
            Error::new(
                "unsupported-media-profile",
                "This physical transport negotiated canonical control only",
            )
        })?;
        if wire.endpoint_transport()? != transport {
            return Err(Error::new(
                "unsupported-media-profile",
                "Offer substrate differs from the negotiated physical transport",
            ));
        }
        let endpoint = self.select_native_endpoint_with_peer(credential, proof, transport)?;
        let local = self.prepare_connection_with_peer(credential, wire.clone(), endpoint, proof);
        if let Err(problem) = local {
            // A storage/authority failure may leave no retained business receipt.
            // It is never converted into a fabricated terminal wire outcome.
            let saved = {
                let c = self.connection()?;
                self.require_peer_source(&c, proof, credential)?;
                let actor = actor_from_connection(&c, credential)?;
                crate::operations::receipts::receipt(
                    &c,
                    &actor.identity_id,
                    &preparation.preparation_id,
                )?
                .is_some()
            };
            if !saved {
                return Err(problem);
            }
        }
        self.accept_native_offer_with_peer(credential, proof)
    }
}

/// Trusted native planner failure before any attempt has been issued. This is
/// not deserializable and is not a wire operation or a cleanup observation.
#[derive(Clone, Copy)]
pub enum NativeOfferPreflightRefusal {
    UnsupportedProfile,
    InvalidParameters,
    Capacity,
}
impl NativeOfferPreflightRefusal {
    fn problem(self) -> Error {
        match self {
            Self::UnsupportedProfile => Error::new(
                "unsupported-media-profile",
                "Native media profile cannot satisfy this offer",
            ),
            Self::InvalidParameters => {
                Error::new("invalid-request", "Native media parameters are invalid")
            }
            Self::Capacity => Error::new(
                "capacity-exceeded",
                "Native media profile capacity exhausted",
            ),
        }
    }
}
/// Exact current control attribution prepared under the authenticated original
/// request. It retains no authority reader or runtime effect.
pub struct NativeOfferPreflightRefusalPlan {
    owner: std::sync::Weak<crate::InstallationOwnership>,
    request: crate::PeerAuthorityRequest,
    record: String,
    credential: String,
    expires_at: i64,
    reason: NativeOfferPreflightRefusal,
}

impl Store {
    fn preflight_refusal_row(
        &self,
        c: &Connection,
        credential: &str,
        proof: &PeerAuthorityGuard,
    ) -> Result<(Actor, rows::Saved)> {
        let wire = intent(proof)?;
        self.require_peer_source(c, proof, credential)?;
        let actor = actor_from_connection(c, credential)?;
        let row = rows::find(
            c,
            &authority::tenant(c, &actor)?,
            &actor.identity_id,
            &wire.operation_id,
        )?
        .ok_or_else(Error::forbidden)?;
        authority::read(c, &actor, &row)?;
        covered(self, proof, &row)?;
        if !row.native
            || digest(&serde_json::to_value(wire).map_err(|_| Error::storage())?)?.0 != row.digest
        {
            return Err(conflict());
        }
        let source:Option<(bool,String,String,String)>=c.query_row_cached("SELECT effect_started,credential_id,key_id,device_id FROM current_native_admissions WHERE operation_record_id=?1", [&row.record.record_id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).optional().map_err(|_|Error::storage())?;
        let (started, original, key, device) = source.ok_or_else(Error::forbidden)?;
        if started
            || original != credential
            || key != proof.request.key_id
            || device != proof.key.device_id
        {
            return Err(Error::forbidden());
        }
        Ok((actor, row))
    }

    /// A trusted planner refused the actual negotiated profile before any
    /// native effect started. Capture its identity under the original Read.
    /// The caller releases that Read before trying the later recording step.
    pub fn plan_native_offer_preflight_refusal(
        &self,
        credential: &str,
        proof: &PeerAuthorityGuard,
        reason: NativeOfferPreflightRefusal,
    ) -> Result<NativeOfferPreflightRefusalPlan> {
        let c = self.try_connection()?;
        let (_, row) = self.preflight_refusal_row(&c, credential, proof)?;
        if !matches!(
            row.record.state,
            OperationState::Accepted | OperationState::Failed
        ) || row.record.cancel_requested
        {
            return Err(Error::forbidden());
        }
        let expires_at = proof
            .expires_at()
            .min(row.record.expires_at.ok_or_else(Error::forbidden)?);
        if crate::now() >= expires_at {
            return Err(Error::forbidden());
        }
        Ok(NativeOfferPreflightRefusalPlan {
            owner: std::sync::Arc::downgrade(&self.require_runtime_owner()?),
            request: proof.request.clone(),
            record: row.record.record_id,
            credential: credential.to_owned(),
            expires_at,
            reason,
        })
    }

    /// Record only the original refusal using fresh scoped write custody.
    /// No attempt is created, no physical state is consulted, and the caller's
    /// original monotonic wait and signed expiry cannot be renewed.
    pub fn record_native_offer_preflight_refusal(
        &self,
        plan: &NativeOfferPreflightRefusalPlan,
        wait: &crate::AuthorityWait,
    ) -> Result<OperationRecord> {
        let owner = self.require_runtime_owner()?;
        if !plan
            .owner
            .upgrade()
            .is_some_and(|expected| std::sync::Arc::ptr_eq(&expected, &owner))
        {
            return Err(Error::forbidden());
        }
        let remaining = chrono::DateTime::from_timestamp(plan.expires_at, 0)
            .and_then(|expiry| (expiry - chrono::Utc::now()).to_std().ok())
            .ok_or_else(Error::forbidden)?;
        let wait = wait.bounded(remaining);
        let mut proof =
            self.admit_native_offer_preflight_refusal_authority(&plan.request, &wait)?;
        proof.limit_expiry(plan.expires_at)?;
        let credential = &plan.credential;
        let mut c = self.try_connection_with_wait(&wait)?;
        c.bind_available_mutation_authority(self, Self::peer_scopes(&proof))?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        wait.check()?;
        let (actor, row) = self.preflight_refusal_row(&tx, credential, &proof)?;
        if row.record.record_id != plan.record || row.record.cancel_requested {
            return Err(Error::forbidden());
        }
        let problem =
            serde_json::to_string(&plan.reason.problem()).map_err(|_| Error::storage())?;
        if row.record.state == OperationState::Failed {
            let saved: Option<String> = tx
                .query_row_cached(
                    "SELECT problem_json FROM current_native_operations WHERE record_id=?1",
                    [&row.record.record_id],
                    |r| r.get(0),
                )
                .map_err(|_| Error::storage())?;
            if saved.as_deref() != Some(problem.as_str()) {
                return Err(conflict());
            }
        } else {
            if row.record.state != OperationState::Accepted
                || row.record.expires_at.is_none_or(|v| v <= crate::now())
            {
                return Err(Error::forbidden());
            }
            self.prepared_connection_at(&tx, credential, &proof)?;
            if let Some(cmd) = native_command::get(&tx, &row.record.record_id)? {
                let change = native_command::Change::Finish {
                    state: OperationState::Failed,
                    effect: None,
                    result: None,
                    problem: Some(serde_json::from_str(&problem).map_err(|_| Error::storage())?),
                };
                return native_command::commit(
                    self,
                    tx,
                    &row.record.record_id,
                    change,
                    Some(native_command::Media::retired(&cmd, 0)),
                    None,
                    || {
                        wait.check()?;
                        native_command::authorize(&proof)
                    },
                );
            }
            tx.execute_cached(
                "UPDATE operations SET problem_json=?2 WHERE record_id=?1",
                params![row.record.record_id, problem],
            )
            .map_err(|_| Error::storage())?;
            rows::change(&tx, &row, OperationState::Failed, None, self)?;
            retire_dormant(&tx, &row, self)?;
        }
        let result = rows::view(&tx, &actor, rows::by_record(&tx, &row.record.record_id)?)?;
        self.require_peer_source(&tx, &proof, credential)?;
        wait.check()?;
        tx.commit().map_err(|_| Error::storage())?;
        Ok(result)
    }
}
