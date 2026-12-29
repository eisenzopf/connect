//! Single-attempt audience custody and separately verified native human lifetime.
use super::*;
use crate::transitions::private_execution as execution;
use crate::{NativeConsultationRead, NativeConsultationSelection};
use execution::consultation::{completion, issued, Issued};
use std::sync::Weak;
mod preparation;
pub(super) use preparation::preflight_stopped;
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
    reporter: Arc<crate::runtime_membership::topology::attempts::reporter::Reporter>,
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
    _reporter: Arc<crate::runtime_membership::topology::attempts::reporter::Reporter>,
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
    pub(crate) fn proof(&self) -> execution::NotApplied<'_> {
        let origin = &self.lease.selection.origin;
        execution::NotApplied {
            owner: &origin.owner,
            runtime: &origin.runtime,
            record: &origin.record,
            attempt: &self.lease.attempt,
            effect: &self.lease.effect,
            digest: &self.lease.hash,
        }
    }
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
            _reporter: self.reporter,
        })
    }
}
impl NativeConsultationApplied {
    fn issued(&self, c: &Connection, applied: bool) -> Result<Issued> {
        issued(c, &self.record)?
            .filter(|i| {
                i.started
                    && i.matches(&self.attempt, &self.effect, &self.hash, &self.runtime)
                    && (!applied || i.applied.as_deref() == Some(&self.observation))
            })
            .ok_or_else(Error::forbidden)
    }
}

fn bound(c: &Connection, store: &Store, lease: &NativeConsultationLease) -> Result<rows::Saved> {
    let origin = &lease.selection.origin;
    origin.require(store, c)?;
    let row = rows::by_record(c, &origin.record)?;
    let a = issued(c, &origin.record)?.ok_or_else(Error::forbidden)?;
    if !a.matches(&lease.attempt, &lease.effect, &lease.hash, &origin.runtime)
        || a.credential != origin.credential
        || a.plan.plan != lease.plan
        || a.plan.selection != lease.selection_json
        || row.worker.as_ref() != Some(&lease.attempt)
        || row.lease_until != Some(lease.expires_at)
        || crate::now() >= lease.expires_at
    {
        return Err(Error::forbidden());
    }
    Ok(row)
}
/// The device to be switched in is the one that was prepared for exactly this
/// consultation, and its writer confirmed that it was muted. Behind it is a
/// person, or an assistant that has its private context.
fn require_prepared_candidate(
    c: &Connection,
    store: &Store,
    row: &rows::Saved,
    selection: &str,
) -> Result<()> {
    let record = &row.record.record_id;
    let session = row.record.session_id.as_deref();
    let session = session.ok_or_else(Error::storage)?;
    let (candidate, audience, sip) =
        execution::consultation::ready_candidate(c, record, selection)?;
    let (human, ai) = crate::connection_control::private_consultation::active::candidate_kind(
        c, store, record, &candidate,
    )?;
    if !human && !ai {
        return Err(Error::new(
            "unsupported-consultant",
            "Only a person or an assistant can be consulted in private",
        ));
    }
    if !human && !crate::private_provider::ready(c, store, record, selection, &audience)? {
        return Err(Error::new(
            "not-ready",
            "The assistant has no private context yet",
        ));
    }
    if sip {
        return Ok(());
    }
    // A Session lifetime becomes Ready only after the writer confirms its
    // private mute. A command-owned offer has its own evidence.
    if let Some(live) = crate::peer_authority::held_connection(c, session, &candidate)? {
        return if live.private_parent()? == Some(record.as_str()) {
            Ok(())
        } else {
            Err(Error::forbidden())
        };
    }
    let media = super::native_command::capture(c, &candidate)?.ok_or_else(Error::forbidden)?;
    let command = super::native_command::get(c, &media.parent)?.ok_or_else(Error::forbidden)?;
    let offered = matches!(
        command.base.source,
        super::native_command::Source::Offer { .. }
    );
    let muted = command.record.result.as_ref().is_some_and(|value| {
        let private = &value["private_consultation"];
        private["profile"] == "connect-private-audio-v1"
            && private["operation_record_id"] == *record
            && private["prepared_muted"] == true
    });
    if command.record.state != OperationState::Completed
        || command.retired
        || !offered
        || command.base.connection != candidate
        || command.base.session != session
        || command.base.runtime != store.runtime_epoch()
        || media.runtime.as_deref() != Some(store.runtime_epoch())
        || command.base.generation != media.generation
        || !muted
    {
        return Err(Error::forbidden());
    }
    Ok(())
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
    if row.record.state.terminal()
        || row.record.state == OperationState::Unknown
        || crate::runtime_membership::topology::attempts::reporter::awaited(
            c,
            &row.record.record_id,
        )?
        || super::private_execution::provider_ending(c, store, &row.record.record_id)?
    {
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
    crate::operations::update_operation(
        c,
        crate::operations::Prior::state(row.record.state),
        "UPDATE operations SET state=?2 WHERE record_id=?1",
        params![row.record.record_id, next.as_str()],
    )?;
    touch(c, &row.record.record_id, store)?;
    workers::invalidate(c, &row.record.record_id)?;
    Ok(true)
}
/// The result of a consultation whose switch is in the journal and whose
/// completion never got there. The Session's own revision did not change.
pub(crate) fn switched_result(
    c: &Connection,
    row: &rows::Saved,
) -> Result<Option<serde_json::Value>> {
    let record = &row.record;
    if record.command_type != "session.consult"
        || !execution::physical(c, &record.record_id)?.is_some_and(|p| p.switched)
    {
        return Ok(None);
    }
    let issued = issued(c, &record.record_id)?.ok_or_else(Error::storage)?;
    let binding = completion(c, row, &issued)?;
    let revision = super::consultation_source::effective_revision(c, row)?;
    completed(
        record,
        &issued.plan.selection,
        binding.candidate,
        revision,
        true,
    )
    .map(Some)
}

/// Whether a check of people says that they are all still there. `forbidden`
/// says that somebody is gone, and so does `unauthorized`, the answer for a
/// credential that was revoked or has expired. Any other refusal says nothing
/// about them and goes back to the caller.
fn still_there<T>(checked: Result<T>) -> Result<bool> {
    match checked {
        Ok(_) => Ok(true),
        Err(e) if matches!(e.code.as_str(), "forbidden" | "unauthorized") => Ok(false),
        Err(e) => Err(e),
    }
}

/// Who is in the consultation, as its result names them.
fn completed(
    record: &OperationRecord,
    selection: &str,
    candidate: String,
    session_revision: u64,
    with_remote: bool,
) -> Result<serde_json::Value> {
    let mut retained = vec![record.connection_id.clone().ok_or_else(Error::storage)?];
    if with_remote {
        let selected: serde_json::Value =
            serde_json::from_str(selection).map_err(|_| Error::storage())?;
        let remote = selected["remote"]["connection_id"].as_str();
        retained.push(remote.ok_or_else(Error::storage)?.into());
    }
    retained.sort();
    serde_json::to_value(TransitionCompletion {
        retained_connection_ids: retained,
        admitted_connection_ids: vec![candidate],
        retired_connection_ids: vec![],
        session_revision,
        conversation_revision: None,
    })
    .map_err(|_| Error::storage())
}
impl Store {
    /// A consultation is complete once its media switch is recorded. The begin
    /// checked who and what is switched in, and Core switched exactly that, so
    /// nothing that happened to the people since then can refuse this.
    pub fn complete_native_consultation(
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
        let issued = receipt.issued(&tx, true)?;
        let binding = completion(&tx, &row, &issued)?;
        let selection = &issued.plan.selection;
        let audience = &binding.audience;
        if row.record.state == OperationState::Completed {
            // Completed in its own time, or already settled from its switch.
            if crate::runtime_membership::topology::settled(&tx, &receipt.record)?.is_none()
                && row.record.result.is_none()
            {
                return Err(Error::forbidden());
            }
            tx.commit().map_err(|_| Error::storage())?;
            return Ok(row.record);
        }
        let tx = connect_durable::MovementTransaction::new(tx);
        if !matches!(
            row.record.state,
            OperationState::Preparing | OperationState::Unknown
        ) {
            return Err(conflict());
        }
        // An issued observation belongs to the exact started plan. A
        // terminal unknown remains evidence-only, including a late report.
        if row.record.state == OperationState::Unknown
            && super::native_control::finished_unknown(&tx, &receipt.record)?
        {
            return Err(Error::new(
                "conflict",
                "The operation already finished as unknown",
            ));
        }
        super::native_control::applied_consultation(
            row.record.cancel_requested,
            row.record.record_id == receipt.record
                && row.record.command_type == "session.consult"
                && issued.matches(
                    &receipt.attempt,
                    &receipt.effect,
                    &receipt.hash,
                    &receipt.runtime,
                ),
            issued.started && issued.applied.is_some(),
        )?;
        // The customer may leave, or lose access, after the switch. The result
        // then doesn't retain them. If one of the pair is gone, the server gives
        // the call back, which is recorded on its own.
        use crate::connection_control::private_consultation::active;
        // A phone roster that is just changing refuses too, and says nothing
        // about the customer. Such a refusal goes back, and the caller completes
        // the consultation from its recorded switch, with the customer.
        let current = still_there::<active::Established>;
        let record = &receipt.record;
        let departed = !current(active::validate(self, &tx, record, selection, audience))?
            && current(active::validate_pair(
                self, &tx, record, selection, audience,
            ))?;
        let base_revision = super::consultation_source::effective_revision(&tx, &row)?;
        let session_revision = base_revision
            .checked_add(1)
            .filter(|n| *n < 9_007_199_254_740_991)
            .ok_or_else(conflict)?;
        let result = completed(
            &row.record,
            selection,
            binding.candidate,
            session_revision,
            !departed,
        )?;
        let pending = self.stage_confirmed_topology(
            &tx,
            &row.record,
            &row.owner,
            base_revision,
            None,
            Some((&row.digest, result)),
        )?;
        let result = pending.result(row.record, &row.owner, &row.digest)?;
        pending.commit(tx, || {})?;
        Ok(result)
    }
    /// The ordinary completion was refused for good. The switch is recorded all
    /// the same, so the consultation is completed from that record. The Session
    /// keeps its revision.
    pub fn settle_switched_consultation(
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
                let c = self.try_connection()?;
                admission::mutation_row_scopes(&rows::by_record(&c, &receipt.record)?)
            },
        )?;
        let mut c = self.connection_with_authority(&held)?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        let mut row = rows::by_record(&tx, &receipt.record)?;
        admission::require_row(self, &held, &row)?;
        receipt.issued(&tx, true)?;
        if row.record.state.terminal() {
            return Ok(row.record);
        }
        if !super::native_control::completing(&tx, &receipt.record)? {
            return Err(conflict());
        }
        let pending = super::native_control::settle(self, &tx, &row, None, None)?;
        pending.apply_to(&mut row)?;
        pending.commit(self, tx, || Ok(()))?;
        Ok(row.record)
    }
    /// The talk ended, or lost its audio, after its recorded switch. That and
    /// its reason are recorded beside the consultation, which stays completed.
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
        let existing = receipt.issued(&tx, true)?.failure;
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
                return Err(Error::storage());
            }
        }
        if !owner.current() {
            return Err(Error::forbidden());
        }
        execution::commit(self, tx, pending)
    }
    /// Trusted runtime calls only after the actual sealed Core consultation
    /// handle reports decoded candidate audio. It changes nobody's operation. A
    /// handoff out of this consultation needs it.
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
        let existing = receipt.issued(&tx, true)?.decoded;
        if !existing {
            pending = execution::stage(self, &tx, &receipt.record, execution::Change::Decoded)?;
            if pending.is_none() {
                return Err(Error::storage());
            }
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
        if let Some(a) = issued(&tx, &origin.record)? {
            let p = &a.plan;
            if p.plan != encoded
                || p.selection != selected
                || p.digest != hash
                || a.credential != origin.credential
            {
                return Err(conflict());
            }
            if a.runtime != self.runtime_epoch()
                || a.started
                || row.record.state != OperationState::Preparing
                || row.worker.as_ref() != Some(&p.attempt)
                || row.lease_until != Some(p.until)
                || p.until <= crate::now()
            {
                return Ok(None);
            }
            tx.commit().map_err(|_| Error::storage())?;
            return Ok(Some(NativeConsultationLease {
                selection,
                attempt: p.attempt.clone(),
                effect: p.effect.clone(),
                plan: encoded,
                selection_json: selected,
                hash,
                expires_at: p.until,
            }));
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
            return Err(Error::storage());
        }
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
        require_prepared_candidate(&tx, self, &row, &lease.selection_json)?;
        if row.record.state != OperationState::Preparing {
            return Err(conflict());
        }
        let pending = execution::stage(self, &tx, lease.record_id(), execution::Change::Begin)?;
        if pending.is_none() {
            return Err(Error::storage());
        }
        // Derive the post-change view in this same transaction. The Writer is
        // retained only through Core's prepared audience cut, then released
        // before decoded-media waiting or historical recording.
        let mut read = selection.read_with_authority(self, &tx, held.clone())?;
        read.limit(cutoff)?;
        if !read.current() {
            return Err(Error::forbidden());
        }
        let reporter = crate::runtime_membership::topology::attempts::reporter::take(
            &self.require_runtime_owner()?,
            lease.record_id(),
        )?;
        let handed_out = execution::hand_out(&tx, lease.record_id())?;
        execution::commit(
            self,
            tx,
            execution::limit(pending, read.expires_at().min(lease.expires_at)),
        )?;
        handed_out.done()?;
        Ok((NativeConsultationAttempt { lease, reporter }, read))
    }
    /// A fresh read, with its Writer, for the SAME begun attempt, which the
    /// media engine has not entered. The caller let the first one go to wait
    /// for a lock of the engine, so that nobody waits behind it meanwhile.
    /// The Writer is only tried: a refusal leaves the audio readers asked for
    /// while the caller waits in its scope. Everything is checked again under
    /// it: the requester, the attempt (begun once, not applied, not
    /// cancelled, its lease running), the receiver revisions of the plan and
    /// the people's rights. Nothing is written. Its existence alone is never
    /// permission to ask the engine twice.
    pub fn try_native_consultation_started_read(
        &self,
        attempt: &NativeConsultationAttempt,
    ) -> Result<NativeConsultationRead> {
        let lease = &attempt.lease;
        let selection = &lease.selection;
        let scopes = {
            let c = self.try_connection()?;
            bound(&c, self, lease)?;
            selection.scopes(self, &c, true)?
        };
        let held = self.try_scoped_writer(&scopes)?;
        // The database too is only tried. The caller is a task of the
        // server, which must not stand still behind another statement while
        // it holds the Writer: a refusal lets the Writer go and names the
        // release to wait for.
        let mut c = self.try_connection()?;
        c.bind_available_mutation_authority(self, &held)?;
        let tx = c.transaction().map_err(|_| Error::storage())?;
        let row = bound(&tx, self, lease)?;
        if !self.authority_covers(&held, &selection.scopes(self, &tx, true)?) {
            return Err(Error::forbidden());
        }
        let origin = &selection.origin;
        let begun_once = issued(&tx, &origin.record)?.is_some_and(|a| {
            a.started
                && a.applied.is_none()
                && a.failure.is_none()
                && a.matches(&lease.attempt, &lease.effect, &lease.hash, &origin.runtime)
        });
        if !begun_once
            || row.record.state != OperationState::Preparing
            || row.record.cancel_requested
        {
            return Err(Error::forbidden());
        }
        selection.validate_revisions(&tx, &lease.plan()?)?;
        let mut read = selection.read_with_authority(self, &tx, held)?;
        read.limit(lease.expires_at)?;
        if !read.current() {
            return Err(Error::forbidden());
        }
        tx.commit().map_err(|_| Error::storage())?;
        Ok(read)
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
        let exact = issued(&tx, &origin.record)?.is_some_and(|a| {
            a.started && a.matches(&lease.attempt, &lease.effect, &lease.hash, &origin.runtime)
        });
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
        Err(Error::storage())
    }
    /// The media engine was never entered for this attempt, or refused it before
    /// its first effect. Everybody is heard as before, and the consultant's leg
    /// is over.
    pub fn record_native_consultation_not_applied(
        &self,
        attempt: &NativeConsultationAttempt,
    ) -> Result<()> {
        self.record_private_switch_not_applied(attempt.proof())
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
        let existing = receipt.issued(&tx, false)?.applied;
        if let Some(existing) = existing.as_deref() {
            if existing != &receipt.observation {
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
                return Err(Error::storage());
            }
        }
        if !owner.current() {
            return Err(Error::forbidden());
        }
        let result = rows::by_record(&tx, &receipt.record)?.record;
        execution::commit(self, tx, pending)?;
        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A phone roster that is just changing, a busy Store and a storage fault
    /// say nothing about who is there. `forbidden` and `unauthorized` do.
    #[test]
    fn only_forbidden_and_unauthorized_say_that_somebody_is_gone() {
        assert_eq!(still_there(Ok(())), Ok(true));
        assert_eq!(still_there::<()>(Err(Error::forbidden())), Ok(false));
        assert_eq!(still_there::<()>(Err(Error::unauthorized())), Ok(false));
        for other in [
            Error::new("authority-unavailable", "SIP audience source set changed"),
            Error::new("authority-busy", "busy"),
            Error::new("storage-unavailable", "storage"),
            Error::storage(),
            conflict(),
        ] {
            assert_eq!(still_there::<()>(Err(other.clone())), Err(other));
        }
    }
}
