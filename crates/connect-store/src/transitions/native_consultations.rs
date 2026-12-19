//! Single-attempt audience custody and separately verified native human lifetime.
use super::*;
use crate::transitions::private_execution as execution;
use crate::{NativeConsultationRead, NativeConsultationSelection};
use std::sync::Weak;
mod preparation;
pub(crate) use preparation::settle_after_provider_closed;
pub use preparation::NativeConsultationPreparation;

pub struct NativeConsultationLease {
    selection: NativeConsultationSelection,
    attempt: String,
    effect: String,
    plan: String,
    selection_json: String,
    hash: String,
    expires_at: i64,
}
pub struct NativeConsultationAttempt {
    lease: NativeConsultationLease,
}
pub struct NativeConsultationApplied {
    owner: Weak<crate::InstallationOwnership>,
    runtime: String,
    record: String,
    attempt: String,
    effect: String,
    hash: String,
    observation: String,
    metadata: connect_protocol::native_audience::AudienceMetadata,
}
impl std::fmt::Debug for NativeConsultationLease {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("NativeConsultationLease(redacted)")
    }
}
impl std::fmt::Debug for NativeConsultationAttempt {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("NativeConsultationAttempt(redacted)")
    }
}
impl std::fmt::Debug for NativeConsultationApplied {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("NativeConsultationApplied(redacted)")
    }
}
impl NativeConsultationLease {
    /// Recording-only custody. It cannot authorize or repeat native IO.
    pub fn preparation(&self) -> NativeConsultationPreparation {
        preparation::capture(self)
    }
    pub fn expires_at(&self) -> i64 {
        self.expires_at
    }
    pub fn record_id(&self) -> &str {
        self.selection.origin.record_id()
    }
    pub fn plan(&self) -> Result<serde_json::Value> {
        serde_json::from_str(&self.plan).map_err(|_| Error::storage())
    }
}
impl NativeConsultationAttempt {
    pub fn expires_at(&self) -> i64 {
        self.lease.expires_at
    }
    pub fn record_id(&self) -> &str {
        self.lease.record_id()
    }
    pub fn plan(&self) -> Result<serde_json::Value> {
        self.lease.plan()
    }
    /// Trusted runtime boundary only after actual Core audience application
    /// returned this observation. It is not decoded consulting media readiness.
    pub fn applied(
        self,
        observation: serde_json::Value,
        metadata: connect_protocol::native_audience::AudienceMetadata,
    ) -> Result<NativeConsultationApplied> {
        let plan = self.lease.plan()?;
        let revisions = plan["expected_receiver_revisions"]
            .as_object()
            .ok_or_else(invalid)?;
        let observed = observation["receiver_revisions"]
            .as_object()
            .ok_or_else(invalid)?;
        if observation["operation_id"] != plan["operation_id"]
            || observation["audience_revision"].as_u64()
                != plan["audience_revision"]
                    .as_u64()
                    .and_then(|r| r.checked_add(1))
            || observation["restored"] != serde_json::json!(false)
            || !observation["departed_connections"]
                .as_array()
                .is_some_and(Vec::is_empty)
            || !observation["participant_handoff"].is_null()
            || !observation["participant_replacement"].is_null()
            || observed.len() != revisions.len()
            || revisions.iter().any(|(id, previous)| {
                observed.get(id).and_then(|r| r.as_u64())
                    != previous.as_u64().and_then(|r| r.checked_add(1))
            })
        {
            return Err(conflict());
        }
        connect_protocol::native_audience::validate(
            &metadata,
            observation["receiver_revisions"]
                .as_object()
                .ok_or_else(invalid)?,
        )?;
        let encoded = crate::provisioning::canonical_json(&observation)?;
        if encoded.len() > 32768 {
            return Err(invalid());
        }
        let origin = &self.lease.selection.origin;
        Ok(NativeConsultationApplied {
            owner: origin.owner.clone(),
            runtime: origin.runtime.clone(),
            record: origin.record.clone(),
            attempt: self.lease.attempt,
            effect: self.lease.effect,
            hash: self.lease.hash,
            observation: encoded,
            metadata,
        })
    }
}
fn bound(c: &Connection, store: &Store, lease: &NativeConsultationLease) -> Result<rows::Saved> {
    let origin = &lease.selection.origin;
    origin.require(store, c)?;
    let matches:bool=c.query_row("SELECT EXISTS(SELECT 1 FROM issued_native_consultations n JOIN private_execution_operations o ON o.record_id=n.operation_record_id JOIN issued_consultation_effects e ON e.id=n.effect_id AND e.operation_record_id=o.record_id WHERE n.operation_record_id=?1 AND n.attempt_id=?2 AND n.runtime_epoch=?3 AND n.credential_id=?4 AND n.effect_id=?5 AND n.plan_json=?6 AND n.selection_json=?7 AND n.plan_digest=?8 AND o.lease_owner=?2 AND o.lease_expires_at=?9)",params![origin.record,lease.attempt,origin.runtime,origin.credential,lease.effect,lease.plan,lease.selection_json,lease.hash,lease.expires_at],|r|r.get(0)).map_err(|_|Error::storage())?;
    if !matches || crate::now() >= lease.expires_at {
        return Err(Error::forbidden());
    }
    rows::by_record(c, &origin.record)
}
fn event(c: &Connection, row: &rows::Saved, store: &Store) -> Result<()> {
    if !crate::conversations::capacity(c, 1, 0, store)? {
        return Err(Error::new(
            "capacity-exceeded",
            "Durable operation journal capacity exceeded",
        ));
    }
    let (pid,epoch):(String,u64)=c.query_row("SELECT participant_id,membership_epoch FROM handoff_members WHERE operation_record_id=?1 AND identity_id=?2",params![row.record.record_id,row.owner],|r|Ok((r.get(0)?,r.get(1)?))).map_err(|_|Error::storage())?;
    let data = serde_json::json!({"source_kind":"session","source_id":row.record.session_id,"operation_id":row.record.operation_id,"state":row.record.state.as_str()});
    crate::journal_append::append(
        c,
        crate::journal_append::JournalRow {
            operation_record_id: Some(&row.record.record_id),
            resource_revision: Some(row.record.revision),
            data_json: Some(data.to_string()),
            recipient_participant_id: Some(&pid),
            recipient_epoch: Some(epoch),
            ..crate::journal_append::JournalRow::new(
                uuid::Uuid::new_v4().to_string(),
                &row.owner,
                row.record
                    .conversation_id
                    .as_deref()
                    .ok_or_else(Error::storage)?,
                "operation_updated",
            )
        },
    )
}
fn touch(c: &Connection, record: &str, store: &Store) -> Result<()> {
    if execution::publishing(c, record)? {
        return Ok(());
    }
    let changed=c.execute("UPDATE operations SET revision=revision+1,updated_at=?2 WHERE record_id=?1 AND revision<9007199254740990",params![record,crate::now()]).map_err(|_|Error::storage())?;
    if changed != 1 {
        return Err(conflict());
    }
    event(c, &rows::by_record(c, record)?, store)
}
pub(super) struct RecoveryDisposition {
    started: bool,
}
pub(super) fn recovery_disposition(
    c: &Connection,
    row: &rows::Saved,
    store: &Store,
) -> Result<Option<RecoveryDisposition>> {
    if row.record.state.terminal() || row.record.state == OperationState::Unknown {
        return Ok(None);
    }
    let (started,runtime):(bool,String)=c.query_row("SELECT started,runtime_epoch FROM issued_native_consultations WHERE operation_record_id=?1",[&row.record.record_id],|r|Ok((r.get(0)?,r.get(1)?))).map_err(|_|Error::storage())?;
    let expired = row.record.expires_at.is_none_or(|t| t <= crate::now());
    let stale = row.lease_until.is_none_or(|t| t <= crate::now())
        || (store.recover_foreign_runtime && runtime != store.runtime_epoch());
    if !expired && !stale {
        return Ok(None);
    }
    Ok(Some(RecoveryDisposition { started }))
}
pub(super) fn recover_one(c: &Connection, row: &rows::Saved, store: &Store) -> Result<bool> {
    let Some(disposition) = recovery_disposition(c, row, store)? else {
        return Ok(false);
    };
    execution::require_standalone(c)?;
    let started = disposition.started;
    if !crate::transitions::private_execution::owns(c, &row.record.record_id)? {
        c.execute("UPDATE operation_effects SET state=?2 WHERE operation_record_id=?1 AND state IN ('prepared','submitting')",params![row.record.record_id,if started {"unknown"}else{"cancelled"}]).map_err(|_|Error::storage())?;
    }
    let next = if started || rows::unsettled(c, &row.record.record_id)? {
        OperationState::Unknown
    } else {
        OperationState::Failed
    };
    c.execute(
        "UPDATE operations SET state=?2 WHERE record_id=?1",
        params![row.record.record_id, next.as_str()],
    )
    .map_err(|_| Error::storage())?;
    touch(c, &row.record.record_id, store)?;
    workers::invalidate(c, &row.record.record_id)?;
    Ok(true)
}
impl Store {
    /// Complete only after captured decoded media and exact private preparation.
    /// AI additionally requires independently captured fresh provider context;
    /// Participant/Endpoint labels cannot manufacture initialization readiness.
    pub fn complete_native_consultation(
        &self,
        receipt: &NativeConsultationApplied,
    ) -> Result<Option<OperationRecord>> {
        let owner = self.require_runtime_owner()?;
        if receipt.runtime != self.runtime_epoch()
            || !receipt
                .owner
                .upgrade()
                .is_some_and(|p| Arc::ptr_eq(&owner, &p))
            || !owner.current()
        {
            return Err(Error::forbidden());
        }
        // Completion shares authority scopes with live packet readers. Refuse
        // SQL contention in both derivation passes and the final transaction;
        // waiting here would turn a metadata retry into a media blackout. The
        // service retries this same captured receipt within its original budget.
        let held = self.stable_authority(
            &crate::AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT),
            || {
                let c = self.try_connection()?;
                let row = rows::by_record(&c, &receipt.record)?;
                let mut scopes = admission::row_scopes(&row)?;
                if row.record.state != OperationState::Completed {
                    scopes.extend(crate::authority_admission::conversation_scopes(
                        &c,
                        row.record
                            .conversation_id
                            .as_deref()
                            .ok_or_else(Error::storage)?,
                        crate::AuthorityMode::Write,
                    )?);
                }
                crate::AuthorityScope::merged(&scopes)
            },
        )?;
        let mut c = self.try_connection()?;
        c.bind_available_mutation_authority(self, &held)?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        let row = rows::by_record(&tx, &receipt.record)?;
        if row.tombstoned {
            return Err(Error::new("gone", "Operation progress has expired"));
        }
        admission::require_row(self, &held, &row)?;
        let data:Option<(String,String)>=tx.query_row(
            "SELECT n.selection_json,l.audience_json FROM issued_native_consultations n
             JOIN consultation_candidate_bindings l ON l.operation_record_id=n.operation_record_id
             JOIN private_execution_operations o ON o.record_id=n.operation_record_id
             JOIN issued_consultation_effects e ON e.id=n.effect_id AND e.state='confirmed'
             WHERE n.operation_record_id=?1 AND n.attempt_id=?2 AND n.effect_id=?3 AND n.plan_digest=?4
             AND n.runtime_epoch=?5 AND n.started=1 AND n.applied_json=?6 AND n.decoded_audio_observed=1 AND n.media_failure IS NULL
             AND l.runtime_epoch=n.runtime_epoch AND l.original_digest=o.digest
             AND l.primary_connection_id=o.connection_id
             AND (connect_topology_at_v1(o.record_id) IS NOT NULL OR
                  (l.candidate_kind='native' OR (l.candidate_kind='sip'
   AND json_array_length(n.selection_json,'$.private')=2
   AND EXISTS(SELECT 1 FROM json_each(n.selection_json,'$.private') selected
     JOIN issued_initial_telephone_operations child ON child.operation_record_id=json_extract(selected.value,'$.record_id')
     JOIN private_execution_operations call ON call.record_id=child.operation_record_id AND call.state='completed'
     JOIN issued_initial_telephone_answers a ON a.operation_record_id=child.operation_record_id
     JOIN issued_initial_telephone_private_acceptances own ON own.operation_record_id=child.operation_record_id
     JOIN issued_private_external_effects observed ON observed.id=child.effect_id AND observed.state='confirmed'
     WHERE json_extract(selected.value,'$.source_kind')='private-initial-sip'
     AND json_extract(selected.value,'$.consultation_record_id')=l.operation_record_id
     AND json_extract(selected.value,'$.connection_id')=l.connection_id
     AND json_extract(selected.value,'$.generation')=1
     AND child.parent_kind='consultation' AND child.parent_record_id=l.operation_record_id
     AND child.attempt_runtime=n.runtime_epoch AND child.signaling_started=1
     AND call.connection_id=l.connection_id
     AND json_extract(selected.value,'$.runtime_connection_id')=child.runtime_connection_id
     AND json_extract(selected.value,'$.sip_call_id')=child.sip_call_id
     AND own.consultation_record_id=l.operation_record_id AND own.endpoint_id=l.endpoint_id
     AND own.endpoint_revision=l.endpoint_revision
     AND json_extract(selected.value,'$.endpoint_id')=own.endpoint_id
     AND json_extract(selected.value,'$.endpoint_revision')=own.endpoint_revision
     AND json_extract(selected.value,'$.endpoint_credential_id')=own.endpoint_credential_id
     AND json_extract(selected.value,'$.participant_id')=own.participant_id
     AND json_extract(selected.value,'$.membership_epoch')=own.membership_epoch
     AND a.accepted=1 AND a.acceptance_kind='private-connection' AND a.acceptance_record_id=child.operation_record_id
     AND a.connected_at IS NOT NULL AND a.retired_at IS NULL
     AND json_extract(a.connected_json,'$.private_audio')=1
     AND json_extract(a.connected_json,'$.private_consultation_record_id')=l.operation_record_id
     AND json_extract(a.connected_json,'$.connection_id')=l.connection_id
     AND json_extract(a.connected_json,'$.runtime_connection_id')=child.runtime_connection_id
     AND json_extract(a.connected_json,'$.call_id')=child.sip_call_id
     AND json_extract(a.connected_json,'$.stream_revision')=2)
   AND EXISTS(SELECT 1 FROM json_each(n.selection_json,'$.private') selected
     WHERE json_extract(selected.value,'$.connection_id')=l.primary_connection_id
     AND json_extract(selected.value,'$.source_kind') IS NULL))))",
            params![receipt.record,receipt.attempt,receipt.effect,receipt.hash,receipt.runtime,receipt.observation],
            |r|Ok((r.get(0)?,r.get(1)?)),
        ).optional().map_err(|_|Error::storage())?;
        let (selection, audience) = data.ok_or_else(Error::forbidden)?;
        if row.record.state == OperationState::Completed {
            let established:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM confirmed_private_lifetimes WHERE operation_record_id=?1 AND runtime_epoch=?2 AND selection_json=?3 AND audience_json=?4)",params![receipt.record,receipt.runtime,selection,audience],|r|r.get(0)).map_err(|_|Error::storage())?;
            if !established {
                return Err(Error::forbidden());
            }
            tx.commit().map_err(|_| Error::storage())?;
            return Ok(Some(row.record));
        }
        let tx = connect_durable::MovementTransaction::new(tx);
        if !matches!(
            row.record.state,
            OperationState::Preparing | OperationState::Unknown
        ) {
            return Err(conflict());
        }
        let restored:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM issued_native_returns r JOIN issued_consultation_effects e ON e.id=r.effect_id AND e.state='confirmed' WHERE r.consultation_record_id=?1 AND r.applied_json IS NOT NULL)",[&receipt.record],|r|r.get(0)).map_err(|_|Error::storage())?;
        if restored {
            return Err(conflict());
        }
        let context = crate::connection_control::private_consultation::active::validate(
            self,
            &tx,
            &receipt.record,
            &selection,
            &audience,
        )?;
        let human:bool=tx.query_row("SELECT p.kind='human' AND i.kind='human' FROM current_native_connections v JOIN connect_current_participants_v161 p ON p.participant_id=v.participant_id JOIN identities i ON i.id=v.identity_id WHERE v.id=?1",[&context.candidate],|r|r.get(0)).map_err(|_|Error::storage())?;
        if !human
            && !crate::private_provider::ready(&tx, self, &receipt.record, &selection, &audience)?
        {
            return Ok(None);
        }
        let prepared:bool=tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM current_native_lifetimes life JOIN private_execution_operations o ON o.record_id=life.operation_record_id WHERE life.connection_id=?1 AND o.state='completed'
             AND json_extract(o.result_json,'$.private_consultation.profile')='connect-private-audio-v1'
             AND json_extract(o.result_json,'$.private_consultation.operation_record_id')=?2
             AND json_extract(o.result_json,'$.private_consultation.prepared_muted')=1)",
            params![context.candidate,receipt.record],|r|r.get(0),
        ).map_err(|_|Error::storage())?;
        let prepared_sip: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM issued_sip_consultation_reservations reserved
             JOIN issued_initial_telephone_operations child ON child.parent_record_id=reserved.operation_record_id AND child.parent_kind='consultation'
             JOIN private_execution_operations call ON call.record_id=child.operation_record_id AND call.connection_id=reserved.connection_id AND call.state='completed'
             JOIN issued_initial_telephone_answers a ON a.operation_record_id=child.operation_record_id
             JOIN issued_initial_telephone_private_acceptances own ON own.operation_record_id=child.operation_record_id
             JOIN issued_private_external_effects effect ON effect.id=child.effect_id AND effect.state='confirmed'
             WHERE reserved.connection_id=?1 AND reserved.operation_record_id=?2 AND reserved.runtime_epoch=?3
             AND child.attempt_runtime=?3 AND child.signaling_started=1
             AND a.accepted=1 AND a.acceptance_kind='private-connection' AND a.acceptance_record_id=child.operation_record_id
             AND own.consultation_record_id=?2 AND a.connected_at IS NOT NULL AND a.retired_at IS NULL
             AND json_extract(a.connected_json,'$.private_audio')=1
             AND json_extract(a.connected_json,'$.private_consultation_record_id')=?2
             AND json_extract(a.connected_json,'$.runtime_connection_id')=child.runtime_connection_id
             AND json_extract(a.connected_json,'$.call_id')=child.sip_call_id
             AND json_extract(a.connected_json,'$.stream_revision')=2)",
            params![context.candidate,receipt.record,receipt.runtime], |r|r.get(0),
        ).map_err(|_|Error::storage())?;
        if !prepared && !prepared_sip {
            return Err(Error::forbidden());
        }
        let base_revision = super::consultation_source::effective_revision(&tx, &row)?;
        let session_revision = base_revision
            .checked_add(1)
            .filter(|n| *n < 9_007_199_254_740_991)
            .ok_or_else(conflict)?;
        let mut retained = vec![context.primary, context.remote];
        retained.sort();
        let completion = TransitionCompletion {
            retained_connection_ids: retained,
            admitted_connection_ids: vec![context.candidate],
            retired_connection_ids: vec![],
            session_revision,
            conversation_revision: None,
        };
        let pending = self.stage_confirmed_topology(
            &tx,
            &row.record,
            &row.owner,
            base_revision,
            None,
            Some((
                &row.digest,
                serde_json::to_value(completion).map_err(|_| Error::storage())?,
            )),
        )?;
        let result = pending.result(row.record, &row.owner, &row.digest)?;
        pending.commit(tx, || {})?;
        Ok(Some(result))
    }
    /// Actual sealed-handle failure after audience application preserves known
    /// effect confirmation and fences the unfinished engagement as unknown.
    pub fn record_native_consultation_interrupted(
        &self,
        receipt: &NativeConsultationApplied,
        reason: &str,
    ) -> Result<()> {
        if !matches!(
            reason,
            "timeout"
                | "cancelled"
                | "primary-ended"
                | "remote-ended"
                | "consultant-ended"
                | "already-restored"
                | "native-confirmation-lost"
        ) {
            return Err(invalid());
        }
        let owner = self.require_runtime_owner()?;
        if receipt.runtime != self.runtime_epoch()
            || !receipt
                .owner
                .upgrade()
                .is_some_and(|p| Arc::ptr_eq(&owner, &p))
            || !owner.current()
        {
            return Err(Error::forbidden());
        }
        let held = self.stable_authority(
            &crate::AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT),
            || {
                let c = self.connection()?;
                admission::mutation_row_scopes(&rows::by_record(&c, &receipt.record)?)
            },
        )?;
        let mut c = self.connection_with_authority(&held)?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        let row = rows::by_record(&tx, &receipt.record)?;
        admission::require_row(self, &held, &row)?;
        if row.tombstoned {
            return Err(Error::new("gone", "Operation progress has expired"));
        }
        let mut pending = None;
        let existing:Option<Option<String>>=tx.query_row("SELECT media_failure FROM issued_native_consultations WHERE operation_record_id=?1 AND attempt_id=?2 AND effect_id=?3 AND plan_digest=?4 AND runtime_epoch=?5 AND started=1 AND applied_json=?6",params![receipt.record,receipt.attempt,receipt.effect,receipt.hash,receipt.runtime,receipt.observation],|r|r.get(0)).optional().map_err(|_|Error::storage())?;
        let existing = existing.ok_or_else(Error::forbidden)?;
        if let Some(existing) = existing {
            if existing != reason {
                return Err(conflict());
            }
        } else {
            if !matches!(
                row.record.state,
                OperationState::Preparing | OperationState::Unknown
            ) {
                return Err(conflict());
            }
            pending = execution::stage(
                self,
                &tx,
                &receipt.record,
                execution::Change::Failure(reason.into()),
            )?;
            if pending.is_none() {
                tx.execute("UPDATE native_consultation_attempts SET media_failure=?2 WHERE operation_record_id=?1",params![receipt.record,reason]).map_err(|_|Error::storage())?;
            }
            if pending.is_none() {
                tx.execute("UPDATE operations SET state='unknown',problem_json=COALESCE(problem_json,?2) WHERE record_id=?1",params![receipt.record,serde_json::json!({"code":"native-consultation-interrupted","reason":reason}).to_string()]).map_err(|_|Error::storage())?;
            }
            touch(&tx, &receipt.record, self)?;
        }
        if !owner.current() {
            return Err(Error::forbidden());
        }
        execution::commit(self, tx, pending)
    }
    /// Trusted runtime calls only after the actual sealed Core consultation
    /// handle reports decoded candidate audio. This is historical progress,
    /// not provider readiness or permission to complete/execute a transition.
    pub fn record_native_consultation_decoded(
        &self,
        receipt: &NativeConsultationApplied,
    ) -> Result<()> {
        let owner = self.require_runtime_owner()?;
        if receipt.runtime != self.runtime_epoch()
            || !receipt
                .owner
                .upgrade()
                .is_some_and(|p| Arc::ptr_eq(&owner, &p))
            || !owner.current()
        {
            return Err(Error::forbidden());
        }
        let held = self.stable_authority(
            &crate::AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT),
            || {
                let c = self.connection()?;
                admission::mutation_row_scopes(&rows::by_record(&c, &receipt.record)?)
            },
        )?;
        let mut c = self.connection_with_authority(&held)?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        let row = rows::by_record(&tx, &receipt.record)?;
        if row.tombstoned {
            return Err(Error::new("gone", "Operation progress has expired"));
        }
        admission::require_row(self, &held, &row)?;
        let mut pending = None;
        let existing:Option<bool>=tx.query_row("SELECT decoded_audio_observed FROM issued_native_consultations WHERE operation_record_id=?1 AND attempt_id=?2 AND effect_id=?3 AND plan_digest=?4 AND runtime_epoch=?5 AND started=1 AND applied_json=?6",params![receipt.record,receipt.attempt,receipt.effect,receipt.hash,receipt.runtime,receipt.observation],|r|r.get(0)).optional().map_err(|_|Error::storage())?;
        let existing = existing.ok_or_else(Error::forbidden)?;
        if !existing {
            pending = execution::stage(self, &tx, &receipt.record, execution::Change::Decoded)?;
            if pending.is_none() {
                tx.execute("UPDATE native_consultation_attempts SET decoded_audio_observed=1 WHERE operation_record_id=?1",[&receipt.record]).map_err(|_|Error::storage())?;
            }
            touch(&tx, &receipt.record, self)?;
        }
        if !owner.current() {
            return Err(Error::forbidden());
        }
        execution::commit(self, tx, pending)
    }
    /// Drop planning readers before acquiring metadata writer authority. Plan
    /// and selected incarnations are durable before any execution permit exists.
    pub fn prepare_native_consultation(
        &self,
        read: NativeConsultationRead,
        plan: serde_json::Value,
    ) -> Result<Option<NativeConsultationLease>> {
        let original_until = read.expires_at();
        let selection = read.into_selection()?;
        selection.validate_plan(&plan)?;
        let (hash, encoded) = digest(&plan)?;
        let selected = crate::provisioning::canonical_json(&selection.snapshot())?;
        if encoded.len() > 32768 || selected.len() > 32768 {
            return Err(invalid());
        }
        let held = self.stable_authority(
            &crate::AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT),
            || {
                let c = self.connection()?;
                selection.scopes(self, &c, true)
            },
        )?;
        let mut c = self.connection_with_authority(&held)?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        if !self.authority_covers(&held, &selection.scopes(self, &tx, true)?) {
            return Err(Error::forbidden());
        }
        let origin = &selection.origin;
        let row = rows::by_record(&tx, &origin.record)?;
        crate::private_provider::require_for_native(&tx, self, &origin.record, &selected)?;
        if crate::now() >= original_until {
            return Err(Error::forbidden());
        }
        if let Some((attempt,effect,old_plan,old_selection,old_hash,started,runtime,credential,expires))=tx.query_row("SELECT n.attempt_id,n.effect_id,n.plan_json,n.selection_json,n.plan_digest,n.started,n.runtime_epoch,n.credential_id,o.lease_expires_at FROM issued_native_consultations n JOIN private_execution_operations o ON o.record_id=n.operation_record_id WHERE n.operation_record_id=?1",[&origin.record],|r|Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?,r.get::<_,String>(2)?,r.get::<_,String>(3)?,r.get::<_,String>(4)?,r.get::<_,bool>(5)?,r.get::<_,String>(6)?,r.get::<_,String>(7)?,r.get::<_,i64>(8)?))).optional().map_err(|_|Error::storage())? {
            if old_plan!=encoded || old_selection!=selected || old_hash!=hash || credential!=origin.credential{return Err(conflict());}
            if runtime!=self.runtime_epoch() || started || row.record.state!=OperationState::Preparing || expires<=crate::now(){return Ok(None);}
            tx.commit().map_err(|_|Error::storage())?;
            return Ok(Some(NativeConsultationLease{selection,attempt,effect,plan:encoded,selection_json:selected,hash,expires_at:expires}));
        }
        if !(row.record.state == OperationState::Accepted
            || (row.record.state == OperationState::Preparing
                && row.native_provider
                && row.worker.is_none()))
            || !row.record.effects.is_empty()
            || row.generation >= 9_007_199_254_740_990
        {
            return Err(conflict());
        }
        let attempt = format!("nca_{}", uuid::Uuid::new_v4());
        let effect = format!("nce_{}", uuid::Uuid::new_v4());
        let expires = (crate::now() + 60).min(origin.request.expires_at);
        let pending = execution::stage(
            self,
            &tx,
            &origin.record,
            execution::Change::Prepare {
                plan: execution::Plan {
                    worker: self.transition_runtime.clone(),
                    until: expires,
                    attempt: attempt.clone(),
                    effect: effect.clone(),
                    plan: encoded.clone(),
                    selection: selected.clone(),
                    digest: hash.clone(),
                },
                credential: origin.credential.clone(),
                runtime: self.runtime_epoch().into(),
                expires: origin.request.expires_at,
            },
        )?;
        if pending.is_none() {
            tx.execute("UPDATE operations SET state='preparing',lease_owner=?2,lease_expires_at=?3,worker_generation=worker_generation+1,worker_runtime=?4,worker_cleanup=0 WHERE record_id=?1",params![origin.record,attempt,expires,self.transition_runtime]).map_err(|_|Error::storage())?;
            tx.execute("INSERT INTO operation_effects(id,operation_record_id,provider,correlation_key,idempotency_mode,state) VALUES(?1,?2,'native-consultation',?2,'none','prepared')",params![effect,origin.record]).map_err(|_|Error::storage())?;
        }
        if pending.is_none() {
            tx.execute("INSERT INTO native_consultation_attempts(operation_record_id,attempt_id,runtime_epoch,credential_id,effect_id,source_expires_at,selection_json,plan_json,plan_digest) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9)",params![origin.record,attempt,self.runtime_epoch(),origin.credential,effect,origin.request.expires_at,selected,encoded,hash]).map_err(|_|Error::storage())?;
        }
        touch(&tx, &origin.record, self)?;
        execution::commit_if(self, tx, execution::limit(pending, expires), || {
            if crate::now() >= original_until {
                return Err(Error::forbidden());
            }
            Ok(())
        })?;
        Ok(Some(NativeConsultationLease {
            selection,
            attempt,
            effect,
            plan: encoded,
            selection_json: selected,
            hash,
            expires_at: expires,
        }))
    }
    /// Seal the same durable Started execution and original physical private
    /// pair before completing the Core audience cut. A later recording retry
    /// never runs this admission and cannot start another audience effect.
    pub fn seal_native_private_consultation(
        &self,
        attempt: &NativeConsultationAttempt,
        read: &NativeConsultationRead,
    ) -> Result<Arc<crate::NativePrivateConsultationSeal>> {
        let lease = &attempt.lease;
        if !read.current()
            || read.origin().record_id() != lease.record_id()
            || read.selection().snapshot() != lease.selection.snapshot()
        {
            return Err(Error::forbidden());
        }
        // Prepare the complete original route capture on a committed snapshot
        // before calling Core. Its synchronous publication callback never needs
        // the command connection or a second snapshot reader.
        let mut reader = self.snapshot_reader.take_for_handoff_cut(None)?;
        // Bind the cut reader to this installation's Rust projections, as
        // the handoff cut does: the Session audience check reads them.
        let owner = self.require_runtime_owner()?;
        let _facts = crate::authority_facts::Interval::begin(&reader, Some(&owner));
        let c = reader.transaction().map_err(|_| Error::storage())?;
        let row = bound(&c, self, lease)?;
        if row.record.state != OperationState::Preparing {
            return Err(Error::forbidden());
        }
        let prepared = crate::NativePrivateConsultationSeal::capture(
            self,
            &c,
            &owner,
            lease.record_id(),
            &lease.attempt,
            &lease.effect,
            &lease.hash,
            &lease.selection_json,
            lease.expires_at,
            read,
        )?;
        c.commit().map_err(|_| Error::storage())?;
        prepared.bind(read)
    }

    pub fn native_consultation_attempt_read(
        &self,
        lease: &NativeConsultationLease,
    ) -> Result<NativeConsultationRead> {
        let phase = |name: &str, mut error: Error| {
            error.message = format!("Consultation {name}: {}", error.message);
            error
        };
        {
            let c = self.try_connection()?;
            bound(&c, self, lease).map_err(|e| phase("bound source", e))?;
        }
        let mut read = lease
            .selection
            .read(self)
            .map_err(|e| phase("selection", e))?;
        read.limit(lease.expires_at)
            .map_err(|e| phase("read limit", e))?;
        Ok(read)
    }
    /// A fresh complete selection remains held through the bounded Core call.
    /// SQL permits exactly one transition from prepared to possibly submitted.
    pub fn begin_native_consultation(
        &self,
        lease: NativeConsultationLease,
        mut read: NativeConsultationRead,
    ) -> Result<(NativeConsultationAttempt, NativeConsultationRead)> {
        read.limit(lease.expires_at)?;
        if !read.current()
            || read.selection().snapshot() != lease.selection.snapshot()
            || read.origin().record_id() != lease.record_id()
            || read.origin().credential != lease.selection.origin.credential
        {
            return Err(Error::forbidden());
        }
        let cutoff = read.expires_at().min(lease.expires_at);
        let selection = read.into_selection()?;
        // started removes the old publication suspension. Drain the original
        // packet readers before committing that real authority state change.
        let remaining = std::time::Duration::from_secs((cutoff - crate::now()).max(0) as u64);
        let held = self.stable_authority(
            &crate::AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT).bounded(remaining),
            || {
                let c = self.connection()?;
                selection.scopes(self, &c, true)
            },
        )?;
        let mut c = self.connection_with_authority(&held)?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        let row = bound(&tx, self, &lease)?;
        if !self.authority_covers(&held, &selection.scopes(self, &tx, true)?) {
            return Err(Error::forbidden());
        }
        lease.selection.validate_revisions(&tx, &lease.plan()?)?;
        crate::private_provider::require_for_native(
            &tx,
            self,
            lease.record_id(),
            &lease.selection_json,
        )?;
        if row.record.state != OperationState::Preparing {
            return Err(conflict());
        }
        let pending = execution::stage(self, &tx, lease.record_id(), execution::Change::Begin)?;
        let changed = if pending.is_some() {
            1
        } else {
            tx.execute("UPDATE native_consultation_attempts SET started=1 WHERE operation_record_id=?1 AND started=0",[lease.record_id()]).map_err(|_|Error::storage())?
        };
        if changed != 1 {
            return Err(Error::new(
                "reconciliation-required",
                "Native consultation already attempted",
            ));
        }
        let changed = if pending.is_some() {
            1
        } else {
            tx.execute("UPDATE operation_effects SET state='submitting',attempt=1,submission_generation=1 WHERE id=?1 AND state='prepared' AND attempt=0",[&lease.effect]).map_err(|_|Error::storage())?
        };
        if changed != 1 {
            return Err(conflict());
        }
        touch(&tx, lease.record_id(), self)?;
        // Derive the post-change view in this same transaction. The Writer is
        // retained only through Core's prepared audience cut, then released
        // before decoded-media waiting or historical recording.
        let mut read = selection.read_with_authority(self, &tx, held.clone())?;
        read.limit(cutoff)?;
        if !read.current() {
            return Err(Error::forbidden());
        }
        execution::commit(
            self,
            tx,
            execution::limit(pending, read.expires_at().min(lease.expires_at)),
        )?;
        Ok((NativeConsultationAttempt { lease }, read))
    }
    /// An engine error after attempt admission is uncertainty, never permission
    /// to call Core again. The caller drops its bounded IO readers first.
    pub fn native_consultation_uncertain(&self, attempt: NativeConsultationAttempt) -> Result<()> {
        let lease = attempt.lease;
        let owner = self.require_runtime_owner()?;
        let origin = &lease.selection.origin;
        if origin.runtime != self.runtime_epoch()
            || !origin
                .owner
                .upgrade()
                .is_some_and(|p| Arc::ptr_eq(&owner, &p))
            || !owner.current()
        {
            return Err(Error::forbidden());
        }
        let held = self.stable_authority(
            &crate::AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT),
            || {
                let c = self.connection()?;
                admission::mutation_row_scopes(&rows::by_record(&c, &origin.record)?)
            },
        )?;
        let mut c = self.connection_with_authority(&held)?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        let row = rows::by_record(&tx, &origin.record)?;
        admission::require_row(self, &held, &row)?;
        let exact:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM issued_native_consultations WHERE operation_record_id=?1 AND attempt_id=?2 AND effect_id=?3 AND runtime_epoch=?4 AND plan_digest=?5 AND started=1)",params![origin.record,lease.attempt,lease.effect,origin.runtime,lease.hash],|r|r.get(0)).map_err(|_|Error::storage())?;
        if !exact
            || !matches!(
                row.record.state,
                OperationState::Preparing | OperationState::Unknown
            )
        {
            return Err(Error::forbidden());
        }
        if row.record.state == OperationState::Unknown {
            return Ok(());
        }
        if let Some(pending) =
            execution::stage(self, &tx, &origin.record, execution::Change::Uncertain)?
        {
            return execution::commit(self, tx, Some(pending));
        }
        tx.execute(
            "UPDATE operation_effects SET state='unknown' WHERE id=?1 AND state='submitting'",
            [&lease.effect],
        )
        .map_err(|_| Error::storage())?;
        if row.record.state != OperationState::Unknown {
            tx.execute(
                "UPDATE operations SET state='unknown' WHERE record_id=?1",
                [&origin.record],
            )
            .map_err(|_| Error::storage())?;
            touch(&tx, &origin.record, self)?;
        }
        tx.commit().map_err(|_| Error::storage())
    }
    /// Recording-only historical custody after actual native application. No
    /// original grant, reader, selected native origin or command is retained.
    pub fn record_native_consultation_applied(
        &self,
        receipt: &NativeConsultationApplied,
    ) -> Result<OperationRecord> {
        let owner = self.require_runtime_owner()?;
        if receipt.runtime != self.runtime_epoch()
            || !receipt
                .owner
                .upgrade()
                .is_some_and(|p| Arc::ptr_eq(&owner, &p))
            || !owner.current()
        {
            return Err(Error::forbidden());
        }
        let held = self.stable_authority(
            &crate::AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT),
            || {
                let c = self.connection()?;
                let row = rows::by_record(&c, &receipt.record)?;
                admission::mutation_row_scopes(&row)
            },
        )?;
        let mut c = self.connection_with_authority(&held)?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        let row = rows::by_record(&tx, &receipt.record)?;
        admission::require_row(self, &held, &row)?;
        let mut pending = None;
        let existing:Option<Option<String>>=tx.query_row("SELECT applied_json FROM issued_native_consultations WHERE operation_record_id=?1 AND attempt_id=?2 AND effect_id=?3 AND plan_digest=?4 AND runtime_epoch=?5 AND started=1",params![receipt.record,receipt.attempt,receipt.effect,receipt.hash,receipt.runtime],|r|r.get(0)).optional().map_err(|_|Error::storage())?;
        let existing = existing.ok_or_else(Error::forbidden)?;
        if let Some(existing) = existing {
            if existing != receipt.observation {
                return Err(conflict());
            }
        } else {
            if !matches!(
                row.record.state,
                OperationState::Preparing | OperationState::Unknown
            ) {
                return Err(conflict());
            }
            pending = execution::observed(
                self,
                &tx,
                &receipt.record,
                &receipt.observation,
                &receipt.metadata,
            )?;
            if pending.is_none() {
                tx.execute("UPDATE native_consultation_attempts SET applied_json=?2 WHERE operation_record_id=?1",params![receipt.record,receipt.observation]).map_err(|_|Error::storage())?;
                let changed=tx.execute("UPDATE operation_effects SET state='confirmed' WHERE id=?1 AND state IN ('submitting','unknown')",[&receipt.effect]).map_err(|_|Error::storage())?;
                if changed != 1 {
                    return Err(conflict());
                }
                let (plan,selected):(String,String)=tx.query_row("SELECT plan_json,selection_json FROM issued_native_consultations WHERE operation_record_id=?1",[&receipt.record],|r|Ok((r.get(0)?,r.get(1)?))).map_err(|_|Error::storage())?;
                let plan: serde_json::Value =
                    serde_json::from_str(&plan).map_err(|_| Error::storage())?;
                let selected: serde_json::Value =
                    serde_json::from_str(&selected).map_err(|_| Error::storage())?;
                let observed: serde_json::Value =
                    serde_json::from_str(&receipt.observation).map_err(|_| Error::storage())?;
                for binding in std::iter::once(&selected["remote"])
                    .chain(
                        selected["private"]
                            .as_array()
                            .ok_or_else(Error::storage)?
                            .iter(),
                    )
                    .chain(
                        selected["outside"]
                            .as_array()
                            .ok_or_else(Error::storage)?
                            .iter(),
                    )
                {
                    let id = binding["connection_id"]
                        .as_str()
                        .ok_or_else(Error::storage)?;
                    let runtime = binding["runtime_connection_id"]
                        .as_str()
                        .ok_or_else(Error::storage)?;
                    let generation = binding["generation"].as_u64().ok_or_else(Error::storage)?;
                    let previous = plan["expected_receiver_revisions"][runtime]
                        .as_u64()
                        .ok_or_else(Error::storage)?;
                    let revision = observed["receiver_revisions"][runtime]
                        .as_u64()
                        .ok_or_else(Error::storage)?;
                    if binding.get("source_kind").is_some() {
                        if self.record_sip_audience_revision(
                            &tx,
                            binding,
                            &receipt.runtime,
                            previous,
                            revision,
                        )? {
                            crate::native_stream_projection::audience(
                                &tx,
                                id,
                                generation,
                                previous,
                                revision,
                                receipt.metadata.get(runtime).ok_or_else(invalid)?,
                            )?;
                        }
                        continue;
                    }
                    // Historical metadata never revives a retired/replaced generation
                    // or rewrites a later native observation.
                    let changed=tx.execute("UPDATE connections SET readiness_json=json_set(readiness_json,'$.stream_revision',?4) WHERE id=?1 AND generation=?2 AND observed_runtime_id=?3 AND state IN ('ready','active') AND connect_observed_stream_v1(id,generation,observed_runtime_id,json_extract(readiness_json,'$.stream_revision'))=?5 AND EXISTS(SELECT 1 FROM current_native_lifetimes l WHERE l.connection_id=connections.id AND l.generation=connections.generation AND l.runtime_epoch=?3 AND l.retired=0)",params![id,generation,receipt.runtime,revision,previous]).map_err(|_|Error::storage())?;
                    if changed == 1 {
                        crate::native_stream_projection::audience(
                            &tx,
                            id,
                            generation,
                            previous,
                            revision,
                            receipt.metadata.get(runtime).ok_or_else(invalid)?,
                        )?;
                    }
                }
                if let Some(sips) = selected.get("outside_sip") {
                    for binding in sips.as_array().ok_or_else(Error::storage)? {
                        let runtime_id = binding["runtime_connection_id"]
                            .as_str()
                            .ok_or_else(Error::storage)?;
                        let previous = plan["expected_receiver_revisions"][runtime_id]
                            .as_u64()
                            .ok_or_else(Error::storage)?;
                        let revision = observed["receiver_revisions"][runtime_id]
                            .as_u64()
                            .ok_or_else(Error::storage)?;
                        if self.record_sip_audience_revision(
                            &tx,
                            binding,
                            &receipt.runtime,
                            previous,
                            revision,
                        )? {
                            let connection = binding["connection_id"]
                                .as_str()
                                .ok_or_else(Error::storage)?;
                            let generation =
                                binding["generation"].as_u64().ok_or_else(Error::storage)?;
                            crate::native_stream_projection::audience(
                                &tx,
                                connection,
                                generation,
                                previous,
                                revision,
                                receipt.metadata.get(runtime_id).ok_or_else(invalid)?,
                            )?;
                        }
                    }
                }
            }
            touch(&tx, &receipt.record, self)?;
        }
        if !owner.current() {
            return Err(Error::forbidden());
        }
        let result = rows::by_record(&tx, &receipt.record)?.record;
        execution::commit(self, tx, pending)?;
        Ok(result)
    }
}
