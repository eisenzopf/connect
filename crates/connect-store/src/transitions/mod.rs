//! Durable lifecycle only. Media preparation/commit belongs to the named coordinator.
mod actions;
mod initial_telephone;
mod telephone_signals;
pub use telephone_signals::{
    InstalledAudienceRead, InstalledTelephone, InstalledTelephoneOrigin, SipNativeSignalRead,
    SipSignalOrigin, SipSignalRead,
};
pub(crate) mod provider_sessions;
pub use initial_telephone::{
    InitialTelephoneAnswerCapture, InitialTelephoneAnswerRecorded, InitialTelephoneAttempt,
    InitialTelephoneMediaOrigin, InitialTelephoneMediaRead, InitialTelephoneNativeRead,
    InitialTelephoneNativeSignalRead, InitialTelephoneOrigin, InitialTelephoneParent,
    InitialTelephonePolicy, InitialTelephoneRead, InitialTelephoneReadyObservation,
    InitialTelephoneRuntimeObservation, InitialTelephoneSignalDirection,
    InitialTelephoneSignalRead, InitialTelephoneSignaling, InitialTelephoneSource,
    PrivateInitialTelephonePhase, PrivateInitialTelephoneRuntimeObservation,
};
pub(crate) mod consultation_owner;
pub(crate) mod consultation_source;
pub(crate) mod waiting_telephone;
pub use consultation_source::{
    NativeConsultationOrigin, NativeConsultationTarget, RuntimeConsultationJoin,
};
pub(crate) mod handoff_control;
pub(crate) mod handoff_model;
mod handoff_source;
mod handoff_status;
use crate::runtime_membership::topology::attempts::control as native_control;
pub(crate) use handoff_status::OperationSql;
pub(crate) mod native_command;
pub(crate) mod native_replacements;
pub(crate) use native_replacements::{
    joined_presence_until,
    preserves_joined_presence as native_replacement_preserves_joined_presence,
};
mod replacement_source;
pub use native_replacements::{
    NativeReplacementAllocated, NativeReplacementAllocationAttempt,
    NativeReplacementAllocationRead, NativeReplacementAllocationUncertain,
    NativeReplacementAudienceCapture, NativeReplacementCandidate,
    NativeReplacementCandidateRetirement, NativeReplacementCommitAdmission,
    NativeReplacementCommitAttempt, NativeReplacementCommitNotSubmitted,
    NativeReplacementCommitPreparation, NativeReplacementCommitUncertain,
    NativeReplacementCommitted, NativeReplacementMediaAttempt, NativeReplacementMediaCapture,
    NativeReplacementMediaOrigin, NativeReplacementMediaPhase, NativeReplacementMediaRead,
    NativeReplacementPreparationAttempt, NativeReplacementPreparationLease,
    NativeReplacementPrepared, NativeReplacementPublicVideoBridgeExpected,
    NativeReplacementPublicVideoBridgeGuard, NativeReplacementPublicVideoBridgeMetadata,
    NativeReplacementPublicVideoBridgeObservation, NativeReplacementPublicVideoBridgeStage,
    NativeReplacementPublicVideoClosedExpected, NativeReplacementPublicVideoClosedGuard,
    NativeReplacementPublicVideoClosedObservation, NativeReplacementPublicVideoExpected,
    NativeReplacementPublicVideoNativeBinding, NativeReplacementPublicVideoPublication,
    NativeReplacementPublicVideoReservation, NativeReplacementPublicVideoRuntimeGuard,
    NativeReplacementPublicVideoRuntimeMetadata, NativeReplacementPublicVideoRuntimeObservation,
    NativeReplacementPublicVideoStage, NativeReplacementSceneRead, NativeReplacementStartAttempt,
    NativeReplacementStartOrigin, NativeReplacementStartRead, NativeReplacementStartUncertain,
    NativeReplacementStarted, NativeReplacementUnpublishedRead, PublicVideoOperationSnapshot,
    ReplacementConfirmation, ReplacementPreparationRequest, TelephoneAudioResources,
    TelephoneConnectionRuntimeObservation, TelephoneConnectionSnapshot, TelephoneMediaOrigin,
    TelephoneMediaRead, TelephoneNativeMediaRead, TelephoneNativeSignalRead, TelephoneProgrammeCut,
    TelephoneProgrammeEpoch, TelephoneProgrammeLease, TelephoneProgrammePeer,
    TelephoneProgrammePreparation, TelephoneReplacementAllocated, TelephoneReplacementAttempt,
    TelephoneReplacementAudienceCapture, TelephoneReplacementCommitAttempt,
    TelephoneReplacementCommitPreparation, TelephoneReplacementCommitUncertain,
    TelephoneReplacementCommitted, TelephoneReplacementMediaOrigin, TelephoneReplacementMediaRead,
    TelephoneReplacementPhase, TelephoneReplacementPhaseAttempt, TelephoneReplacementPhaseCapture,
    TelephoneReplacementPolicy, TelephoneReplacementRead, TelephoneReplacementResourcesAttempt,
    TelephoneReplacementResourcesCapture, TelephoneReplacementSceneRead,
    TelephoneReplacementSubmitted, TelephoneReplacementUncertain, TelephoneReplacementWriteRead,
    TelephoneSignalDirection, TelephoneSignalRead,
};
pub use replacement_source::{NativeReplacementContext, NativeReplacementOrigin};
mod native_handoffs;
pub use handoff_source::{NativeHandoffContext, NativeHandoffOrigin};
pub use native_handoffs::{
    NativeHandoffAdmission, NativeHandoffApplied, NativeHandoffAttempt, NativeHandoffLease,
};
mod native_consultations;
mod native_offers;
pub(crate) mod private_execution;
pub(crate) use native_offers::replay_scopes as native_offer_replay_scopes;
mod native_returns;
pub(crate) use native_consultations::{settle_after_provider_closed, switched_result};
pub use native_consultations::{
    NativeConsultationApplied, NativeConsultationAttempt, NativeConsultationLease,
    NativeConsultationPreparation,
};
pub(crate) use native_returns::target as owner_consultation_target;
pub use native_returns::{
    ConsultationEndApplied, ConsultationEndAttempt, NativeConsultationReturnApplied,
    NativeConsultationReturnAttempt, NativeConsultationReturnLease, NativeConsultationReturnOrigin,
    NativeConsultationReturnPreparation,
};
mod native_recovery;
pub(crate) mod native_streams;
pub(crate) mod received_dtmf;
pub(crate) use native_offers::NativeOfferMediaBinding;
pub use native_offers::{
    NativeOfferLease, NativeOfferObservation, NativeOfferPreflightRefusal,
    NativeOfferPreflightRefusalPlan, NativeOfferRecoveryObservation, NativeOfferRuntimeObservation,
    NativeReadyObservation,
};
pub(crate) use native_streams::retained_scopes as retained_native_stream_scopes;
pub use native_streams::{
    NativeDataSubscriptionObservation, NativeDataSubscriptionScope, NativeDtmfBatch,
    NativeDtmfGatewayRead, NativeDtmfGatewayRecipient, NativeDtmfGatewayTarget, NativeDtmfRead,
    NativeDtmfRecipient, NativeDtmfTarget, NativeIceRestart, NativeStreamCommitted,
    NativeStreamLease, NativeStreamNoEffect,
};
pub use received_dtmf::{
    ReceivedDtmfBatch, ReceivedDtmfPreparation, ReceivedDtmfRead, ReceivedDtmfTarget,
};
mod peer;
pub(crate) use peer::{current_control_record, operation_source_scopes, peer_operation_scopes};
pub(crate) use rows::operation_notice;
mod admission;
pub(crate) mod intent_birth;
pub(crate) use admission::transition_admission_scopes;
mod cleanup;
pub use cleanup::CleanupSettlement;
pub(crate) mod authority;
mod effects;
pub(crate) mod rows;
#[cfg(test)]
mod tests;
pub(crate) mod workers;
use crate::{identity::actor_from_connection, Actor, Store};
use connect_protocol::{transitions::*, Error, Result};
use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};
use sha2::{Digest, Sha256};
use std::sync::Arc;

/// A protected worker handle, never a wire-selectable owner/generation.
#[derive(Clone)]
pub struct TransitionLease {
    record_id: String,
    worker: String,
    generation: u64,
    runtime: String,
    cleanup: bool,
    reservations: Vec<(String, String, u64)>,
}
impl std::fmt::Debug for TransitionLease {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("TransitionLease(redacted)")
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EvidenceSource {
    LocalState,
    ProviderStatus,
    OperatorAttestation,
}
impl EvidenceSource {
    fn as_str(self) -> &'static str {
        match self {
            Self::LocalState => "local-state",
            Self::ProviderStatus => "provider-status",
            Self::OperatorAttestation => "operator-attestation",
        }
    }
}
fn conflict() -> Error {
    Error::new(
        "conflict",
        "Operation intent, revision or execution reservation conflicts",
    )
}
fn invalid() -> Error {
    Error::new("invalid-request", "Invalid transition lifecycle action")
}
pub(crate) fn digest(value: &serde_json::Value) -> Result<(String, String)> {
    let json = crate::provisioning::canonical_json(value)?;
    Ok((hex::encode(Sha256::digest(json.as_bytes())), json))
}
fn capacity(c: &Connection, store: &Store, extra: u64) -> Result<()> {
    if !crate::tasks::budget::receipts(c, store.limits.operation_receipts, extra)? {
        return Err(Error::new(
            "capacity-exceeded",
            "Durable operation receipt capacity exceeded",
        ));
    }
    Ok(())
}
impl Store {
    /// Acceptance reserves resources and journals intent; it performs no provider or media call.
    pub fn admit_transition(
        &self,
        credential: &str,
        request: TransitionRequest,
    ) -> Result<OperationRecord> {
        if matches!(request.intent, TransitionIntent::Replace { .. }) {
            if let Some(route) = self.replacement_route()? {
                let mut command = TransitionCommand {
                    operation_id: request.operation_id,
                    conversation_id: request.conversation_id,
                    session_id: request.session_id,
                    connection_id: request.connection_id,
                    expected_revision: request.expected_revision,
                    intent: request.intent,
                    payload_extensions: request.payload_extensions,
                };
                command.normalize()?;
                return self.route_replacement(
                    route,
                    credential,
                    command,
                    Some(request.expires_at),
                    None,
                );
            }
        }
        self.admit_transition_inner(credential, request, None, None)
    }
    /// A canonical HTTP command selects a bounded server expiry only on first
    /// admission. Replay restores the original expiry and never extends it.
    pub fn admit_transition_command(
        &self,
        credential: &str,
        mut command: TransitionCommand,
    ) -> Result<OperationRecord> {
        command.normalize()?;
        if matches!(command.intent, TransitionIntent::Replace { .. }) {
            if let Some(route) = self.replacement_route()? {
                return self.route_replacement(route, credential, command, None, None);
            }
        }
        let authority =
            self.transition_admission_authority(credential, &command.clone().with_expiry(1), None)?;
        let expires_at = {
            let c = self.connection()?;
            let actor = actor_from_connection(&c, credential)?;
            match rows::find(
                &c,
                &authority::tenant(&c, &actor)?,
                &actor.identity_id,
                &command.operation_id,
            )? {
                Some(row) => row.record.expires_at.ok_or_else(conflict)?,
                None => crate::now() + MAX_OPERATION_TTL,
            }
        };
        self.admit_transition_inner(
            credential,
            command.with_expiry(expires_at),
            Some(&authority),
            None,
        )
    }
    /// Signed canonical admission retains exact intent and resource custody.
    /// Server expiry is selected only for a new operation, never renewed on retry.
    pub fn admit_transition_with_peer(
        &self,
        credential: &str,
        mut command: TransitionCommand,
        peer: &crate::PeerAuthorityGuard,
    ) -> Result<OperationRecord> {
        command.normalize()?;
        if matches!(command.intent, TransitionIntent::Replace { .. }) {
            if let Some(route) = self.replacement_route()? {
                return self.route_replacement(route, credential, command, None, Some(peer));
            }
        }
        let expires_at = {
            let c = self.connection()?;
            self.require_peer_transition(&c, peer, credential, &command)?;
            let actor = actor_from_connection(&c, credential)?;
            match rows::find(
                &c,
                &authority::tenant(&c, &actor)?,
                &actor.identity_id,
                &command.operation_id,
            )? {
                Some(row) => row.record.expires_at.ok_or_else(conflict)?,
                None => crate::now() + MAX_OPERATION_TTL,
            }
        };
        self.admit_transition_inner(
            credential,
            command.with_expiry(expires_at),
            Some(Self::peer_scopes(peer)),
            Some(peer),
        )
    }
    fn admit_transition_inner(
        &self,
        credential: &str,
        mut request: TransitionRequest,
        held: Option<&Arc<crate::AuthorityGuardSet>>,
        peer: Option<&crate::PeerAuthorityGuard>,
    ) -> Result<OperationRecord> {
        request.normalize()?;
        // A host may have been mounted between the initial route lookup and
        // this transaction. In that case only a fresh routed call can issue.
        let standalone_owner = if matches!(request.intent, TransitionIntent::Replace { .. }) {
            self.runtime_ownership.permit(&self.path)?
        } else {
            None
        };
        let _standalone = standalone_owner
            .as_ref()
            .map(|o| o.standalone_replacement())
            .transpose()?;
        let authority = self.transition_admission_authority(credential, &request, held)?;
        let mut c = self.connection()?;
        c.bind_available_mutation_authority(self, &authority)?;
        let replay_only = if !intent_birth::endpoint(&request) {
            false
        } else {
            let actor = actor_from_connection(&c, credential)?;
            match rows::find(
                &c,
                &authority::tenant(&c, &actor)?,
                &actor.identity_id,
                &request.operation_id,
            )? {
                Some(row) => intent_birth::accepted_replay(&c, &row, self)?,
                None => false,
            }
        };
        let tx = c
            .transaction_with_behavior(if replay_only {
                TransactionBehavior::Deferred
            } else {
                TransactionBehavior::Immediate
            })
            .map_err(|_| Error::storage())?;
        let actor = actor_from_connection(&tx, credential)?;
        if let Some(peer) = peer {
            self.require_peer_source(&tx, peer, credential)?;
        }
        actor.require(request.intent.required_scope())?;
        let tenant = authority::tenant(&tx, &actor)?;
        crate::operations::reject_control_id(&tx, &actor, &request.operation_id)?;
        let mut value = serde_json::to_value(&request).map_err(|_| invalid())?;
        value
            .as_object_mut()
            .ok_or_else(invalid)?
            .remove("operation_id");
        let (hash, intent) = digest(&value)?;
        if let Some(old) = rows::find(&tx, &tenant, &actor.identity_id, &request.operation_id)? {
            authority::read(&tx, &actor, &old)?;
            admission::require_row(self, &authority, &old)?;
            if old.digest != hash || old.record.command_type != request.intent.required_scope() {
                return Err(conflict());
            }
            if old.tombstoned {
                return Err(Error::new(
                    "gone",
                    "Operation result expired; this ID cannot execute again",
                ));
            }
            if native_control::admission(&tx, &old.record.record_id)?.is_some() {
                let mut saved = old;
                let change = handoff_control::recover(&tx, self, &mut saved, &authority)?;
                let result = rows::view(&tx, &actor, saved)?;
                let expires = actor
                    .expires_at
                    .min(actor_from_connection(&tx, credential)?.expires_at);
                if let Some(peer) = peer {
                    self.require_peer_source(&tx, peer, credential)?;
                }
                let approve = || handoff_control::current(expires, peer, None);
                if let Some(pending) = change {
                    pending.commit(self, tx, approve)?;
                } else {
                    approve()?;
                    tx.commit().map_err(|_| Error::storage())?;
                }
                return Ok(result);
            }
            if replay_only {
                if !intent_birth::accepted_replay(&tx, &old, self)? {
                    return Err(Error::new(
                        "authority-busy",
                        "Original operation now requires current mutation authority",
                    ));
                }
            } else {
                if intent_birth::endpoint(&rows::request(&old)?)
                    && !self.authority_covers(&authority, &admission::mutation_row_scopes(&old)?)
                {
                    return Err(Error::new(
                        "authority-busy",
                        "Original operation now requires current mutation authority",
                    ));
                }
                if !workers::mounted_history(&tx, &old)? {
                    workers::recover_one(&tx, &old, &self.transition_runtime, self, &authority)?;
                }
            }
            let result = rows::view(&tx, &actor, rows::by_record(&tx, &old.record.record_id)?)?;
            actor_from_connection(&tx, credential)?;
            if let Some(peer) = peer {
                self.require_peer_source(&tx, peer, credential)?;
            }
            if replay_only && !intent_birth::accepted_replay(&tx, &old, self)? {
                return Err(Error::new(
                    "authority-busy",
                    "Original replay crossed its current cutoff",
                ));
            }
            tx.commit().map_err(|_| Error::storage())?;
            return Ok(result);
        }
        if request.expires_at <= crate::now()
            || request.expires_at - crate::now() > MAX_OPERATION_TTL
        {
            return Err(invalid());
        }
        // Only fresh movement requires active engagement. Original replay
        // above and consultation admission keep their separate authority.
        let engagement = match &request.intent {
            // Pin the generation before checking the named participants and
            // devices. Only a caller with every right may learn that the
            // Session has not started yet.
            TransitionIntent::Handoff { .. } => {
                Some(crate::runtime_membership::adapters::handoff_admission(
                    &tx,
                    &request.conversation_id,
                    &request.session_id,
                ))
            }
            TransitionIntent::Replace { .. } => {
                Some(Ok(crate::runtime_membership::adapters::movement(
                    &tx,
                    &request.conversation_id,
                    &request.session_id,
                )?))
            }
            _ => None,
        };
        let sources = if peer.is_some() {
            authority::admission_for_participant(&tx, &actor, &request, self)?
        } else {
            authority::admission(&tx, &actor, &request, self)?
        };
        if !self.authority_covers(
            &authority,
            &admission::new_request_scopes(self, &tx, &actor, &request)?,
        ) {
            return Err(Error::new(
                if intent_birth::endpoint(&request) {
                    "authority-busy"
                } else {
                    "authority-unavailable"
                },
                "Operation admission authority changed",
            ));
        }
        let engagement = engagement.transpose()?;
        capacity(&tx, self, 2)?; // record plus a reserved terminal decision
                                 // A movement consumes receipt and journal slots, never message
                                 // storage. The installed owner already accounts for both budgets.
        let installed = crate::runtime_membership::topology::attempts::installed(&tx);
        let space = if installed {
            crate::tasks::budget::journal(&tx, self.limits.journal_events, 2)?
        } else {
            crate::conversations::capacity(&tx, 2, 0, self)?
        };
        if !space {
            return Err(Error::new(
                "capacity-exceeded",
                "Operation journal capacity exceeded",
            ));
        }
        let record = format!("opr_{}", uuid::Uuid::new_v4());
        // A pre-mount consultation or handoff can also claim physical
        // resources. Serialize just this branch with writer activation, as
        // for standalone replacement. An installed admission takes no lock.
        let owner = crate::authority_facts::active_owner(&tx);
        let _premount = match owner.as_ref() {
            Some(owner) if _standalone.is_none() && !installed => {
                let guard = owner.session_activation.try_lock().map_err(|e| match e {
                    std::sync::TryLockError::WouldBlock => {
                        Error::new("authority-busy", "Session writer activation is in progress")
                    }
                    std::sync::TryLockError::Poisoned(_) => Error::storage(),
                })?;
                if owner.session_writer.get().is_some() {
                    return Err(Error::new("authority-busy", "Session writer changed"));
                }
                Some(guard)
            }
            _ => None,
        };
        let resources = handoff_control::reservations(&tx, &tenant, &request)?;
        if matches!(
            request.intent,
            TransitionIntent::Handoff { .. }
                | TransitionIntent::Consult { .. }
                | TransitionIntent::ConsultReturn { .. }
        ) && installed
        {
            let pending = handoff_control::admit(
                self, &tx, &request, tenant, &actor, record, hash, intent, sources, resources,
            )?;
            let result = pending.result();
            let expires = actor
                .expires_at
                .min(actor_from_connection(&tx, credential)?.expires_at);
            if let Some(peer) = peer {
                self.require_peer_source(&tx, peer, credential)?;
            }
            fault("admit:before-commit", &request.operation_id);
            pending.commit(self, tx, || {
                handoff_control::current(expires, peer, engagement.as_ref())
            })?;
            fault("admit:after-commit", &request.operation_id);
            return Ok(result);
        }
        let birth =
            if intent_birth::eligible(&tx, &actor, &request, self)? {
                Some(self.authority_writer_boundary.replacement_intent_birth(
                    self, &tx, &authority, credential, &request, &record,
                )?)
            } else {
                None
            };
        crate::operations::namespace::insert!(
            tx,
            "digest,command_type,conversation_id,session_id,connection_id,expected_revision,intent_json,state,created_at,updated_at,expires_at,ledger_version",
            "?5,?6,?7,?8,?9,?10,?11,'accepted',?12,?12,?13,1",
            params![record,tenant,actor.identity_id,request.operation_id,hash,request.intent.required_scope(),request.conversation_id,request.session_id,request.connection_id,request.expected_revision,intent,crate::now(),request.expires_at],
        )?;
        authority::freeze(&tx, &record, &sources)?;
        if let Some(incarnation) = &sources.session_incarnation {
            Self::journal_session_owner_admission(&tx, &record, &actor.identity_id, incarnation)?;
        }
        let private_execution = native_returns::admitted(&tx, self, &actor, &request, &record)?;
        for (kind, id, generation) in resources {
            tx.execute("INSERT INTO operation_resources VALUES(?1,?2,?3,?4,?5) ON CONFLICT(tenant_id,resource_kind,resource_id) DO UPDATE SET operation_record_id=excluded.operation_record_id,fencing_generation=excluded.fencing_generation",params![record,tenant,kind,id,generation]).map_err(|_|Error::storage())?;
        }
        rows::event(&tx, &record, "operation_accepted", self)?;
        let expires = actor
            .expires_at
            .min(actor_from_connection(&tx, credential)?.expires_at);
        if let Some(peer) = peer {
            self.require_peer_source(&tx, peer, credential)?;
        }
        let saved = rows::by_record(&tx, &record)?;
        let result = rows::view(&tx, &actor, saved)?;
        if birth.is_some() && request.expires_at <= crate::now() {
            return Err(Error::forbidden());
        }
        drop(birth);
        fault("admit:before-commit", &request.operation_id);
        private_execution::commit_if(self, tx, private_execution, || {
            handoff_control::current(expires.min(request.expires_at), peer, engagement.as_ref())
        })?;
        fault("admit:after-commit", &request.operation_id);
        Ok(result)
    }
}
/// Same process/file handles share workers; a restored copy has a different file identity.
pub(crate) fn runtime(path: &std::path::Path, epoch: &str) -> Result<String> {
    let meta = std::fs::metadata(path).map_err(|_| Error::storage())?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        Ok(format!("{}:{}:{}", epoch, meta.dev(), meta.ino()))
    }
    #[cfg(not(unix))]
    {
        let _ = meta;
        Ok(format!("{}:{}", epoch, path.display()))
    }
}

fn fault(stage: &str, operation: &str) {
    #[cfg(any(test, feature = "test-support"))]
    if std::env::var("CONNECT_LEDGER_CRASH_STAGE").as_deref() == Ok(stage)
        && std::env::var("CONNECT_LEDGER_CRASH_OPERATION").as_deref() == Ok(operation)
    {
        std::process::exit(86)
    }
    let _ = (stage, operation);
}

pub(crate) fn reject_reserved_id(c: &Connection, actor: &Actor, id: &str) -> Result<()> {
    let tenant = authority::tenant(c, actor)?;
    if let Some(saved) = rows::find(c, &tenant, &actor.identity_id, id)? {
        authority::read(c, actor, &saved)?;
        return Err(Error::new(
            "conflict",
            "Logical operation ID is already reserved by a durable operation",
        ));
    }
    Ok(())
}

pub(crate) use rows::snapshot_source;

/// Same source policy for snapshots and event delivery, without opening another transaction.
pub(crate) fn snapshot_record(
    c: &Connection,
    actor: &Actor,
    record: &str,
) -> Result<OperationRecord> {
    rows::view(c, actor, rows::by_record(c, record)?)
}
