//! Exactly one native restoration attempt; captured results only authorize recording.
use super::*;
use crate::transitions::private_execution as execution;
use crate::{NativeReturnRead, NativeReturnSelection};
/// Only Deferred is a definite pre-reservation admission miss. After any
/// transaction DML/storage error the caller must retain ordinary uncertainty;
/// it may not replay planning/prepare as if nothing happened.
#[derive(Debug)]
pub enum NativeConsultationReturnPreparation {
    Deferred(Error),
    Reserved(NativeConsultationReturnLease),
    NoWork,
}
pub struct NativeConsultationReturnLease {
    selection: NativeReturnSelection,
    attempt: String,
    effect: String,
    plan: String,
    selection_json: String,
    hash: String,
    expires_at: i64,
}
pub struct NativeConsultationReturnAttempt {
    lease: Arc<NativeConsultationReturnLease>,
    reporter: Arc<crate::runtime_membership::topology::attempts::reporter::Reporter>,
}
pub struct NativeConsultationReturnApplied {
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
impl std::fmt::Debug for NativeConsultationReturnLease {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("NativeConsultationReturnLease(redacted)")
    }
}
impl std::fmt::Debug for NativeConsultationReturnAttempt {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("NativeConsultationReturnAttempt(redacted)")
    }
}
impl std::fmt::Debug for NativeConsultationReturnApplied {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("NativeConsultationReturnApplied(redacted)")
    }
}
impl NativeConsultationReturnApplied {
    /// Only a started attempt from this exact reservation can accept a
    /// physical receipt. An applied observation carries the confirmed
    /// effect, even while completion waits for candidate retirement.
    fn issued(&self, c: &Connection) -> Result<Option<execution::IssuedReturn>> {
        let Some(a) = execution::issued_return(c, &self.record)? else {
            return Ok(None);
        };
        if !a.started || !a.matches(&self.attempt, &self.effect, &self.hash, &self.runtime) {
            return Err(Error::forbidden());
        }
        Ok(Some(a))
    }

    pub fn record_id(&self) -> &str {
        &self.record
    }
}
impl NativeConsultationReturnLease {
    fn proof(&self) -> execution::NotApplied<'_> {
        let origin = &self.selection.origin;
        execution::NotApplied {
            owner: &origin.owner,
            runtime: &origin.runtime,
            record: &origin.record,
            attempt: &self.attempt,
            effect: &self.effect,
            digest: &self.hash,
        }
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
impl NativeConsultationReturnAttempt {
    pub(crate) fn proof(&self) -> execution::NotApplied<'_> {
        self.lease.proof()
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
    ) -> Result<NativeConsultationReturnApplied> {
        let plan = self.lease.plan()?;
        let encoded = restored(&plan, &observation, &metadata)?;
        let origin = &self.lease.selection.origin;
        Ok(NativeConsultationReturnApplied {
            owner: origin.owner.clone(),
            runtime: origin.runtime.clone(),
            record: origin.record.clone(),
            attempt: self.lease.attempt.clone(),
            effect: self.lease.effect.clone(),
            hash: self.lease.hash.clone(),
            observation: encoded,
            metadata,
            _reporter: self.reporter,
        })
    }
}
/// Core's own report that exactly this plan restored the audience, ready to be
/// recorded.
pub(super) fn restored(
    plan: &serde_json::Value,
    observation: &serde_json::Value,
    metadata: &connect_protocol::native_audience::AudienceMetadata,
) -> Result<String> {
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
        || observation["restored"] != serde_json::json!(true)
        || observation["departed_connections"] != plan["known_departed_connections"]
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
        metadata,
        observation["receiver_revisions"]
            .as_object()
            .ok_or_else(invalid)?,
    )?;
    let encoded = crate::provisioning::canonical_json(&observation)?;
    if encoded.len() > 32768 {
        return Err(invalid());
    }
    Ok(encoded)
}
fn bound(
    c: &Connection,
    store: &Store,
    lease: &NativeConsultationReturnLease,
) -> Result<(rows::Saved, bool)> {
    let origin = &lease.selection.origin;
    let (_, row, issued) = origin.require_issued(store, c)?;
    let started = match issued {
        Some(a) => (a.matches(&lease.attempt, &lease.effect, &lease.hash, &origin.runtime)
            && a.plan.as_ref().is_some_and(|p|
                p.plan == lease.plan && p.selection == lease.selection_json && p.until == lease.expires_at)
            && row.worker.as_ref() == Some(&lease.attempt)
            && row.lease_until == Some(lease.expires_at)).then_some(a.started),
        None => c.query_row(
            "SELECT n.started FROM issued_native_returns n
             JOIN private_execution_operations o ON o.record_id=n.operation_record_id
             JOIN issued_consultation_effects e ON e.id=n.effect_id AND e.operation_record_id=o.record_id
             WHERE n.operation_record_id=?1 AND n.attempt_id=?2 AND n.runtime_epoch=?3 AND n.credential_id=?4
             AND n.effect_id=?5 AND n.plan_json=?6 AND n.selection_json=?7 AND n.plan_digest=?8
             AND o.lease_owner=?2 AND o.lease_expires_at=?9",
            params![origin.record,lease.attempt,origin.runtime,origin.command()?.0,lease.effect,lease.plan,lease.selection_json,lease.hash,lease.expires_at],
            |r|r.get(0),
        ).optional().map_err(|_|Error::storage())?,
    };
    if crate::now() >= lease.expires_at {
        return Err(Error::forbidden());
    }
    Ok((row, started.ok_or_else(Error::forbidden)?))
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
pub(super) fn touch(c: &Connection, record: &str, store: &Store) -> Result<()> {
    if execution::publishing(c, record)? {
        return Ok(());
    }
    let changed=c.execute("UPDATE operations SET revision=revision+1,updated_at=?2 WHERE record_id=?1 AND revision<9007199254740990",params![record,crate::now()]).map_err(|_|Error::storage())?;
    if changed != 1 {
        return Err(conflict());
    }
    event(c, &rows::by_record(c, record)?, store)
}
fn return_begin_refused(stage: &'static str, error: &Error) {
    tracing::debug!(target: "connect_store::native_return::admission", stage, code=%error.code,
        "Original native return begin deferred before effect");
}
impl Store {
    /// The locks for recording what restored the call.
    pub(crate) fn restoration_scopes(
        &self,
        c: &Connection,
        origin: &NativeConsultationReturnOrigin,
    ) -> Result<Vec<crate::AuthorityScope>> {
        if origin.server() {
            self.consultation_end_scopes(c, origin.consultation_record_id())
        } else {
            self.native_return_mutation_scopes(c, origin.record_id(), false)
        }
    }
    /// Exact SQL footprint for one original return. Identity policy facts keep
    /// Read; only affected Conversation metadata and enrolled dependents gain
    /// Write. This is never a reusable permission to restore media.
    pub(crate) fn native_return_mutation_scopes(
        &self,
        c: &Connection,
        record: &str,
        include_parent: bool,
    ) -> Result<Vec<crate::AuthorityScope>> {
        let row = rows::by_record(c, record)?;
        if !row.native_return || row.record.command_type != "session.consult.return" {
            return Err(Error::forbidden());
        }
        let cid = row
            .record
            .conversation_id
            .as_deref()
            .ok_or_else(Error::forbidden)?;
        let issued = execution::issued_return(c, record)?;
        let parent = match &issued {
            Some(a) => a.target.source.clone(),
            None => c.query_row(
                "SELECT consultation_record_id FROM issued_native_returns WHERE operation_record_id=?1",
                [record], |r| r.get::<_,String>(0),
            ).map_err(|_| Error::storage())?,
        };
        let original = rows::by_record(c, &parent)?;
        if original.record.conversation_id.as_deref() != Some(cid) {
            return Err(Error::forbidden());
        }
        let mut scopes = vec![
            crate::AuthorityScope::identity(&row.owner, crate::AuthorityMode::Read)?,
            crate::AuthorityScope::conversation(cid, crate::AuthorityMode::Write)?,
        ];
        // The signed return and its signed Session parent publish through
        // journal appends. Neither updates an operations row or fires its
        // enrollment trigger. Keep the extra scopes for imported originals.
        if issued.is_some() && (!include_parent || native_control::admission(c, &parent)?.is_some())
        {
            return crate::AuthorityScope::merged(&scopes);
        }
        // The persistent operations trigger also guards an enrollment subject
        // conditionally dependent on either operation actually changed here.
        for subject in crate::authority_facts::all(c, "SELECT /*rows of operation ?1 ?2*/ e.identity_id FROM client_enrollments e JOIN private_execution_operations o ON o.tenant_id=e.tenant_id AND o.owner_id=e.issuer_identity_id AND o.operation_id=e.complete_operation_id WHERE o.record_id=?1 OR (?3 AND o.record_id=?2)", params![record, parent, include_parent], |r| {
                r.get::<_, String>(0)
            })?
        {
            scopes.push(crate::AuthorityScope::identity(
                &subject,
                crate::AuthorityMode::Write,
            )?);
        }
        crate::AuthorityScope::merged(&scopes)
    }
    /// A live receiver can keep publishing readers. If the control owner
    /// allows a drain, give up SQL before reserving writer admission. This
    /// excludes new readers while the original readers finish. Never wait
    /// on SQL under that reservation. The caller rechecks the full footprint
    /// in its transaction before it can stage any effect.
    pub(super) fn return_writer_authority<'a>(
        &'a self,
        c: crate::installation_ownership::ConnectionGuard<'a>,
        scopes: &[crate::AuthorityScope],
        drain: impl FnOnce() -> Option<crate::AuthorityWait>,
    ) -> Result<(
        Arc<crate::AuthorityGuardSet>,
        crate::installation_ownership::ConnectionGuard<'a>,
    )> {
        match self.try_acquire_authority(scopes) {
            Ok(held) => Ok((held, c)),
            Err(error) if error.code == "authority-busy" => {
                drop(c);
                let Some(wait) = drain() else {
                    return Err(error);
                };
                tracing::debug!(target: "connect_store::native_return::admission",
                    stage="return-drain", "Waiting for current return readers outside SQL");
                let held = self.acquire_authority(scopes, &wait)?;
                wait.check()?;
                Ok((held, self.try_connection()?))
            }
            Err(error) => Err(error),
        }
    }

    fn native_return_recording_sql<'a>(
        &'a self,
        record: &str,
    ) -> Result<(
        Arc<crate::AuthorityGuardSet>,
        crate::installation_ownership::ConnectionGuard<'a>,
    )> {
        let wait = crate::AuthorityWait::new(std::time::Duration::from_millis(5));
        // Historical recording owns no IO reader: wait for SQL first, then
        // announce/try exact Writes immediately. Never park a Writer on SQL.
        let c = self.try_connection_with_wait(&wait)?;
        let scopes = self.native_return_mutation_scopes(&c, record, false)?;
        let (held, c) = self.return_writer_authority(c, &scopes, || {
            Some(crate::AuthorityWait::new(
                crate::authority_fences::DEFAULT_WAIT,
            ))
        })?;
        // Both recording callers recheck the complete footprint inside their
        // transaction before staging the single historical observation.
        c.bind_available_mutation_authority(self, &held)?;
        Ok((held, c))
    }
}
impl Store {
    /// Drop planning readers before acquiring metadata writer authority. Plan
    /// and selected incarnations are durable before any execution permit exists.
    pub fn prepare_native_consultation_return(
        &self,
        read: NativeReturnRead,
        plan: serde_json::Value,
    ) -> Result<Option<NativeConsultationReturnLease>> {
        match self.prepare_native_return_admission(read, plan, None)? {
            NativeConsultationReturnPreparation::Deferred(error) => Err(error),
            NativeConsultationReturnPreparation::Reserved(lease) => Ok(Some(lease)),
            NativeConsultationReturnPreparation::NoWork => Ok(None),
        }
    }
    /// Consume all planning Reads before bounded primary SQL admission. Only
    /// immediate authority admission is allowed under that SQL mutex.
    pub fn prepare_native_consultation_return_with_wait(
        &self,
        mut read: NativeReturnRead,
        plan: serde_json::Value,
        original_until: i64,
        wait: &crate::AuthorityWait,
    ) -> Result<NativeConsultationReturnPreparation> {
        read.limit(original_until)?;
        let until = read.expires_at();
        let wait = wait.bounded(std::time::Duration::from_secs(
            until.saturating_sub(crate::now()).max(0) as u64,
        ));
        self.prepare_native_return_admission(read, plan, Some(&wait))
    }
    fn prepare_native_return_admission(
        &self,
        read: NativeReturnRead,
        plan: serde_json::Value,
        control_wait: Option<&crate::AuthorityWait>,
    ) -> Result<NativeConsultationReturnPreparation> {
        let original_until = read.expires_at();
        let drain = read.drain_readers;
        let selection = read.into_selection()?;
        let (hash, encoded) = digest(&plan)?;
        let selected = crate::provisioning::canonical_json(&selection.snapshot())?;
        if encoded.len() > 32768 || selected.len() > 32768 {
            return Err(invalid());
        }
        // Never exclude current private packet readers while waiting for SQL.
        // Couple only immediate admissions, then validate every current fact
        // again in the transaction. The service retries fresh planning reads;
        // no reservation or physical execution has happened on refusal.
        let c = match match control_wait {
            Some(wait) => self.try_connection_with_wait(wait),
            None => self.try_connection(),
        } {
            Ok(connection) => connection,
            Err(error) if error.code == "authority-busy" => {
                return_begin_refused("prepare-sql", &error);
                return Ok(NativeConsultationReturnPreparation::Deferred(error));
            }
            Err(error) => return Err(error),
        };
        let needed = selection.scopes(self, &c, true)?;
        if let Some(wait) = control_wait {
            wait.check()?;
        }
        let (held, mut c) = match self
            .return_writer_authority(c, &needed, || control_wait.filter(|_| drain).cloned())
        {
            Ok(guards) => guards,
            Err(error) if error.code == "authority-busy" => {
                return_begin_refused("prepare-writer", &error);
                return Ok(NativeConsultationReturnPreparation::Deferred(error));
            }
            Err(error) => return Err(error),
        };
        c.bind_available_mutation_authority(self, &held)?;
        let tx = match c.transaction_with_behavior(TransactionBehavior::Immediate) {
            Ok(tx) => tx,
            Err(error)
                if matches!(
                    error.sqlite_error_code(),
                    Some(rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked)
                ) =>
            {
                let error = Error::new(
                    "authority-busy",
                    "Native return reservation metadata is busy",
                );
                return_begin_refused("prepare-begin-immediate", &error);
                return Ok(NativeConsultationReturnPreparation::Deferred(error));
            }
            Err(_) => return Err(Error::storage()),
        };
        if !self.authority_covers(&held, &selection.scopes(self, &tx, true)?) {
            return Err(Error::forbidden());
        }
        selection.validate_plan(self, &tx, &plan)?;
        let origin = &selection.origin;
        origin.command()?;
        let row = rows::by_record(&tx, &origin.record)?;
        // An existing reservation can outlive this control admission. Reuse
        // must obey the same original cutoff as creating the reservation.
        let check_admission = || -> Result<()> {
            if let Some(wait) = control_wait {
                wait.check()?;
            }
            if crate::now() >= original_until {
                return Err(Error::forbidden());
            }
            Ok(())
        };
        let existing = match execution::issued_return(&tx, &origin.record)? {
            Some(a) => a.plan.map(|p| (p.attempt.clone(), p.effect.clone(), p.plan.clone(),
                p.selection.clone(), p.digest.clone(), a.started, a.runtime, a.credential, p.until)),
            None => tx.query_row(
                "SELECT n.attempt_id,n.effect_id,n.plan_json,n.selection_json,n.plan_digest,n.started,n.runtime_epoch,n.credential_id,o.lease_expires_at
                 FROM issued_native_returns n JOIN private_execution_operations o ON o.record_id=n.operation_record_id
                 WHERE n.operation_record_id=?1 AND n.attempt_id IS NOT NULL",
                [&origin.record],
                |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?,r.get(6)?,r.get(7)?,r.get(8)?)),
            ).optional().map_err(|_| Error::storage())?,
        };
        if let Some((
            attempt,
            effect,
            old_plan,
            old_selection,
            old_hash,
            started,
            runtime,
            credential,
            expires,
        )) = existing
        {
            if old_plan != encoded
                || old_selection != selected
                || old_hash != hash
                || credential != origin.command()?.0
            {
                return Err(conflict());
            }
            if runtime != self.runtime_epoch()
                || started
                || row.record.state != OperationState::Preparing
                || row.worker.as_ref() != Some(&attempt)
                || row.lease_until != Some(expires)
                || expires <= crate::now()
            {
                return Ok(NativeConsultationReturnPreparation::NoWork);
            }
            check_admission()?;
            tx.commit().map_err(|_| Error::storage())?;
            return Ok(NativeConsultationReturnPreparation::Reserved(
                NativeConsultationReturnLease {
                    selection,
                    attempt,
                    effect,
                    plan: encoded,
                    selection_json: selected,
                    hash,
                    expires_at: expires,
                },
            ));
        }
        if row.record.state != OperationState::Accepted
            || !row.record.effects.is_empty()
            || row.generation >= 9_007_199_254_740_990
        {
            return Err(conflict());
        }
        check_admission()?;
        let attempt = format!("nra_{}", uuid::Uuid::new_v4());
        let effect = format!("nre_{}", uuid::Uuid::new_v4());
        let expires = (crate::now() + 60).min(origin.request.expires_at);
        let pending = execution::stage(
            self,
            &tx,
            &origin.record,
            execution::Change::Restore(execution::Plan {
                worker: self.transition_runtime.clone(),
                until: expires,
                attempt: attempt.clone(),
                effect: effect.clone(),
                plan: encoded.clone(),
                selection: selected.clone(),
                digest: hash.clone(),
            }),
        )?;
        if pending.is_none() {
            return Err(Error::storage());
        }
        execution::commit(
            self,
            tx,
            execution::limit(pending, original_until.min(expires)),
        )?;
        Ok(NativeConsultationReturnPreparation::Reserved(
            NativeConsultationReturnLease {
                selection,
                attempt,
                effect,
                plan: encoded,
                selection_json: selected,
                hash,
                expires_at: expires,
            },
        ))
    }
    pub fn native_consultation_return_attempt_read(
        &self,
        lease: &NativeConsultationReturnLease,
    ) -> Result<NativeReturnRead> {
        self.native_consultation_return_attempt_read_before(lease, i64::MAX)
    }
    /// Fresh current authority for this exact original reservation only. A
    /// pre-begin retry may narrow, never renew, its first actual read cutoff.
    pub fn native_consultation_return_attempt_read_before(
        &self,
        lease: &NativeConsultationReturnLease,
        original_until: i64,
    ) -> Result<NativeReturnRead> {
        {
            let c = self.try_connection()?;
            bound(&c, self, lease)?;
        }
        let mut read = lease.selection.read(self)?;
        read.limit(lease.expires_at.min(original_until))?;
        Ok(read)
    }
    /// Owned control admission for the same reserved return. No SQL guard spans
    /// file admission; original_until decreases even on later refusal.
    pub fn native_consultation_return_attempt_read_with_wait(
        &self,
        lease: &NativeConsultationReturnLease,
        original_until: &mut i64,
        wait: &crate::AuthorityWait,
    ) -> Result<NativeReturnRead> {
        *original_until = (*original_until).min(lease.expires_at);
        lease
            .selection
            .read_with_wait(self, original_until, wait, |c| {
                bound(c, self, lease).map(|_| ())
            })
    }
    /// A fresh complete selection remains held through the bounded Core call.
    /// SQL permits exactly one transition from prepared to possibly submitted.
    pub fn begin_native_consultation_return(
        &self,
        lease: NativeConsultationReturnLease,
        read: NativeReturnRead,
    ) -> Result<(NativeConsultationReturnAttempt, NativeReturnRead)> {
        self.try_begin_native_consultation_return_before(Arc::new(lease), read, i64::MAX)?
            .ok_or_else(|| Error::new("authority-busy", "Native return begin admission is busy"))
    }
    /// None means definite pre-effect admission failure only. The caller retains
    /// the SAME Arc lease and may obtain a fresh current read, never re-prepare
    /// or repeat a possibly started mutation. Every other error is terminal.
    pub fn try_begin_native_consultation_return_before(
        &self,
        lease: Arc<NativeConsultationReturnLease>,
        read: NativeReturnRead,
        original_until: i64,
    ) -> Result<Option<(NativeConsultationReturnAttempt, NativeReturnRead)>> {
        self.begin_native_consultation_return_admission(lease, read, original_until, None)
    }
    /// Wait for primary SQL before obtaining any mutation authority, then use
    /// only immediate file admission under SQL. No Writer ever parks on SQL.
    pub fn try_begin_native_consultation_return_with_wait(
        &self,
        lease: Arc<NativeConsultationReturnLease>,
        read: NativeReturnRead,
        original_until: i64,
        wait: &crate::AuthorityWait,
    ) -> Result<Option<(NativeConsultationReturnAttempt, NativeReturnRead)>> {
        self.begin_native_consultation_return_admission(lease, read, original_until, Some(wait))
    }
    fn begin_native_consultation_return_admission(
        &self,
        lease: Arc<NativeConsultationReturnLease>,
        mut read: NativeReturnRead,
        original_until: i64,
        control_wait: Option<&crate::AuthorityWait>,
    ) -> Result<Option<(NativeConsultationReturnAttempt, NativeReturnRead)>> {
        read.limit(lease.expires_at.min(original_until))?;
        if !read.current()
            || read.selection().snapshot() != lease.selection.snapshot()
            || read.origin().record_id() != lease.record_id()
            || read.origin().command()?.0 != lease.selection.origin.command()?.0
        {
            return Err(Error::forbidden());
        }
        let drain = read.drain_readers;
        let (selection, routing, until) = read.into_mutation_selection(self)?;
        let (held, mut c) = if let Some(wait) = control_wait {
            let wait = wait.bounded(std::time::Duration::from_secs(
                until.saturating_sub(crate::now()).max(0) as u64,
            ));
            // No Read/Write survives into this wait: into_mutation_selection
            // consumed the original current read above.
            let c = self.try_connection_with_wait(&wait).map_err(|error| {
                return_begin_refused("control-begin-sql", &error);
                error
            })?;
            wait.check()?;
            let (held, c) =
                match self.return_writer_authority(c, &routing, || drain.then(|| wait.clone())) {
                    Ok(guards) => guards,
                    Err(error) if error.code == "authority-busy" => {
                        return_begin_refused("control-begin-writer", &error);
                        return Ok(None);
                    }
                    Err(error) => return Err(error),
                };
            wait.check()?;
            (held, c)
        } else {
            let wait = crate::AuthorityWait::new(std::time::Duration::from_millis(5));
            let held = match self.acquire_authority(&routing, &wait) {
                Ok(held) => held,
                Err(error) if error.code == "authority-busy" => {
                    return_begin_refused("file-admission", &error);
                    return Ok(None);
                }
                Err(error) => return Err(error),
            };
            let c = match self.try_connection() {
                Ok(c) => c,
                Err(error) if error.code == "authority-busy" => {
                    return_begin_refused("primary-sql", &error);
                    return Ok(None);
                }
                Err(error) => return Err(error),
            };
            (held, c)
        };
        if !self.authority_covers(&held, &selection.scopes(self, &c, true)?) {
            return Err(Error::new(
                "authority-busy",
                "Native return mutation scope changed",
            ));
        }
        c.bind_available_mutation_authority(self, &held)?;
        let tx = match c.transaction_with_behavior(TransactionBehavior::Immediate) {
            Ok(tx) => tx,
            Err(error)
                if matches!(
                    error.sqlite_error_code(),
                    Some(rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked)
                ) =>
            {
                return_begin_refused(
                    "begin-immediate",
                    &Error::new("authority-busy", "Native return begin metadata is busy"),
                );
                return Ok(None);
            }
            Err(_) => return Err(Error::storage()),
        };
        if !self.authority_covers(&held, &selection.scopes(self, &tx, true)?) {
            return Err(Error::forbidden());
        }
        // Construct the exact held control view BEFORE marking the original
        // effect started. No post-reservation fresh Read can lose custody.
        let read = self.native_return_read_in(&tx, selection, held, until)?;
        let (row, started) = bound(&tx, self, &lease)?;
        // The same lease can be read for reconciliation. Only its first
        // Begin may advance the ledger or authorize a physical restoration.
        if started {
            return Err(Error::new(
                "reconciliation-required",
                "The original native return attempt was already issued",
            ));
        }
        lease.selection.validate_plan(self, &tx, &lease.plan()?)?;
        if row.record.state != OperationState::Preparing {
            return Err(conflict());
        }
        // Last effect-free boundary: cancellation during fresh validation must
        // not mark the original reservation started. After DML, retain custody.
        if let Some(wait) = control_wait {
            wait.check()?;
        }
        let pending = execution::stage(self, &tx, lease.record_id(), execution::Change::Begin)?;
        if pending.is_none() {
            return Err(Error::storage());
        }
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
        Ok(Some((
            NativeConsultationReturnAttempt { lease, reporter },
            read,
        )))
    }
    /// An engine error after attempt admission is uncertainty, never permission
    /// to call Core again. The caller drops its bounded IO readers first.
    pub fn native_consultation_return_uncertain(
        &self,
        attempt: &NativeConsultationReturnAttempt,
    ) -> Result<()> {
        let lease = &attempt.lease;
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
        let (held, mut c) = self.native_return_recording_sql(&origin.record)?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        let row = rows::by_record(&tx, &origin.record)?;
        if !self.authority_covers(
            &held,
            &self.native_return_mutation_scopes(&tx, &row.record.record_id, false)?,
        ) {
            return Err(Error::forbidden());
        }
        admission::require_row(self, &held, &row)?;
        let exact = match execution::issued_return(&tx, &origin.record)? {
            Some(a) => a.started && a.matches(&lease.attempt, &lease.effect, &lease.hash, &origin.runtime),
            None => tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM issued_native_returns WHERE operation_record_id=?1 AND attempt_id=?2
                 AND effect_id=?3 AND runtime_epoch=?4 AND plan_digest=?5 AND started=1)",
                params![origin.record,lease.attempt,lease.effect,origin.runtime,lease.hash],
                |r|r.get(0),
            ).map_err(|_|Error::storage())?,
        };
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
    /// The media engine was never entered for this return, or refused it before
    /// its first effect. The consultation stays private and connected, and
    /// another return may follow.
    pub fn record_native_consultation_return_not_applied(
        &self,
        attempt: &NativeConsultationReturnAttempt,
    ) -> Result<()> {
        self.record_private_switch_not_applied(attempt.proof())
    }
    /// The begin of this return gave no attempt back, so nobody could enter the
    /// media engine for it. The consultation stays private and connected.
    pub fn settle_unentered_native_consultation_return(
        &self,
        lease: &NativeConsultationReturnLease,
    ) -> Result<bool> {
        self.settle_private_switch_never_entered(lease.proof())
    }
    /// Recording-only historical custody after actual native application. No
    /// original grant, reader, selected native origin or command is retained.
    pub fn record_native_consultation_return_applied(
        &self,
        receipt: &NativeConsultationReturnApplied,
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
        let (held, mut c) = self.native_return_recording_sql(&receipt.record)?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        let row = rows::by_record(&tx, &receipt.record)?;
        if !self.authority_covers(
            &held,
            &self.native_return_mutation_scopes(&tx, &row.record.record_id, false)?,
        ) {
            return Err(Error::forbidden());
        }
        admission::require_row(self, &held, &row)?;
        let mut pending = None;
        let mut returned = None;
        let existing = match receipt.issued(&tx)? {
            Some(a) => {
                returned = Some(a.target);
                a.applied
            },
            None => tx.query_row(
                "SELECT applied_json FROM issued_native_returns WHERE operation_record_id=?1 AND attempt_id=?2
                 AND effect_id=?3 AND plan_digest=?4 AND runtime_epoch=?5 AND started=1",
                params![receipt.record,receipt.attempt,receipt.effect,receipt.hash,receipt.runtime],
                |r|r.get::<_,Option<String>>(0),
            ).optional().map_err(|_|Error::storage())?.ok_or_else(Error::forbidden)?.map(Arc::new),
        };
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
        if let (Some(target), Some(sid)) = (returned, result.session_id.as_deref()) {
            // The receipt is committed. A repeated receipt withdraws again,
            // which changes nothing once the leg is retired.
            if let Err(error) = execution::candidate::withdraw(&owner, &target.source) {
                tracing::error!(code = %error.code, "Returned private leg was not withdrawn");
            }
            owner
                .session_offers
                .release_private_moves(sid, Some(&target.source));
        }
        Ok(result)
    }
}

impl Store {
    /// Completion waits for captured retirement of the original typed candidate. It does not
    /// infer a continuing remote call from successful audience restoration.
    pub fn complete_native_consultation_return(
        &self,
        receipt: &NativeConsultationReturnApplied,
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
        let wait = crate::AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT);
        let c = self.try_connection_with_wait(&wait)?;
        let completion_scopes = |c: &Connection| -> Result<Vec<crate::AuthorityScope>> {
            let row = rows::by_record(&c, &receipt.record)?;
            let mut scopes = admission::row_scopes(&row)?;
            if row.record.state != OperationState::Completed {
                scopes.extend(crate::authority_admission::conversation_scopes(
                    &c,
                    row.record
                        .conversation_id
                        .as_deref()
                        .ok_or_else(Error::storage)?,
                    crate::AuthorityMode::Read,
                )?);
                scopes.extend(self.native_return_mutation_scopes(&c, &receipt.record, true)?);
                let context: serde_json::Value = match receipt.issued(c)? {
                    Some(a) => serde_json::from_str(&a.target.context),
                    None => {
                        let json = c.query_row(
                            "SELECT context_selection_json FROM issued_native_returns WHERE operation_record_id=?1",
                            [&receipt.record], |r| r.get::<_,String>(0),
                        ).map_err(|_|Error::storage())?;
                        serde_json::from_str(&json)
                    }
                }.map_err(|_|Error::storage())?;
                for port in context["private"]
                    .as_array()
                    .ok_or_else(Error::storage)?
                    .iter()
                    .chain(std::iter::once(&context["remote"]))
                {
                    if port.get("source_kind").is_some() {
                        scopes.extend(Store::sip_completion_scopes(port)?);
                    }
                }
            }
            crate::AuthorityScope::merged(&scopes)
        };
        let scopes = completion_scopes(&c)?;
        let (held, mut c) = self.return_writer_authority(c, &scopes, || {
            Some(crate::AuthorityWait::new(
                crate::authority_fences::DEFAULT_WAIT,
            ))
        })?;
        c.bind_available_mutation_authority(self, &held)?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        let tx = connect_durable::MovementTransaction::new(tx);
        // Preserve the complete post-admission footprint check, including
        // current membership and typed SIP completion dependencies.
        if !self.authority_covers(&held, &completion_scopes(&tx)?) {
            return Err(Error::forbidden());
        }
        let row = rows::by_record(&tx, &receipt.record)?;
        admission::require_row(self, &held, &row)?;
        if row.tombstoned {
            return Err(Error::new("gone", "Operation progress has expired"));
        }
        let (parent, context, candidate) = match receipt.issued(&tx)? {
            Some(a) => {
                if a.applied.as_deref() != Some(&receipt.observation) {
                    return Err(Error::forbidden());
                }
                (a.target.source.clone(), a.target.context.clone(), a.candidate)
            }
            None => tx.query_row(
                "SELECT r.consultation_record_id,r.context_selection_json,l.connection_id FROM issued_native_returns r
                 JOIN consultation_candidate_bindings l ON l.operation_record_id=r.consultation_record_id
                 JOIN issued_consultation_effects e ON e.id=r.effect_id AND e.state='confirmed'
                 WHERE r.operation_record_id=?1 AND r.attempt_id=?2 AND r.effect_id=?3 AND r.plan_digest=?4
                 AND r.runtime_epoch=?5 AND r.started=1 AND r.applied_json=?6",
                params![receipt.record,receipt.attempt,receipt.effect,receipt.hash,receipt.runtime,receipt.observation],
                |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?)),
            ).optional().map_err(|_|Error::storage())?.ok_or_else(Error::forbidden)?,
        };
        if row.record.state == OperationState::Completed {
            return Ok(Some(row.record));
        }
        if !self.authority_covers(
            &held,
            &self.native_return_mutation_scopes(&tx, &receipt.record, true)?,
        ) {
            return Err(Error::forbidden());
        }
        if !matches!(
            row.record.state,
            OperationState::Preparing | OperationState::Unknown
        ) {
            return Err(conflict());
        }
        let context: serde_json::Value =
            serde_json::from_str(&context).map_err(|_| Error::storage())?;
        let original_candidate = context["private"]
            .as_array()
            .ok_or_else(Error::storage)?
            .iter()
            .find(|p| p["connection_id"] == candidate)
            .ok_or_else(Error::storage)?;
        let generation = original_candidate["generation"]
            .as_u64()
            .ok_or_else(Error::storage)?;
        let retired = if original_candidate.get("source_kind").is_some() {
            Store::recorded_sip_departure(&tx, original_candidate, &receipt.runtime)?
        } else if let Some(released) =
            execution::candidate::released(&owner, &parent, &receipt.runtime, original_candidate)?
        {
            released
        } else if let Some(media) = native_command::capture(&tx, &candidate)? {
            // A retirement publishes generation N+1. The offer retains N
            // and its original physical runtime. Require both records, not
            // just the absence of a live route.
            let cmd = native_command::get(&tx, &media.parent)?.ok_or_else(Error::forbidden)?;
            let base = &cmd.base;
            if base.connection != candidate
                || base.runtime != receipt.runtime
                || base.generation != generation
                || original_candidate["participant_id"] != base.participant
                || original_candidate["membership_epoch"] != base.epoch
                || !matches!(&base.source, native_command::Source::Offer { core, .. }
                    if original_candidate["runtime_connection_id"].as_str() == Some(core.as_str()))
            {
                return Err(Error::forbidden());
            }
            cmd.retired
                && media.state == "retired"
                && generation.checked_add(1) == Some(media.generation)
        } else if crate::operations::application::history::installed(&tx)?
            .is_some_and(|names| !names.prior_connection(&candidate))
        {
            false
        } else {
            tx.query_row("SELECT EXISTS(SELECT 1 FROM current_native_lifetimes l JOIN current_native_connections v ON v.id=l.connection_id WHERE l.connection_id=?1 AND l.generation=?2 AND l.runtime_epoch=?3 AND l.retired=1 AND v.state IN ('retired','failed'))",params![candidate,generation,receipt.runtime],|r|r.get(0)).map_err(|_|Error::storage())?
        };
        if !retired {
            return Ok(None);
        }
        let request = rows::request(&row)?;
        let mut current_actors = vec![];
        let mut currently_authorized = true;
        let mut retained = Vec::<String>::new();
        let mut retired = vec![candidate.clone()];
        for port in context["private"]
            .as_array()
            .ok_or_else(Error::storage)?
            .iter()
            .chain(std::iter::once(&context["remote"]))
        {
            let id = port["connection_id"].as_str().ok_or_else(Error::storage)?;
            if id == candidate {
                continue;
            }
            if port.get("source_kind").is_some() {
                if Store::recorded_sip_live(&tx, port, &receipt.runtime)? {
                    retained.push(id.into());
                    match self.sip_completion_actors(
                        &tx,
                        port,
                        &request.conversation_id,
                        &request.session_id,
                        &held,
                    )? {
                        Some(actors) => current_actors.push((
                            port["identity_id"]
                                .as_str()
                                .ok_or_else(Error::storage)?
                                .to_owned(),
                            actors,
                        )),
                        None => currently_authorized = false,
                    }
                } else if Store::recorded_sip_departure(&tx, port, &receipt.runtime)? {
                    retired.push(id.into());
                } else {
                    // Uncertainty or a missing grant is never proof of End.
                    return Ok(None);
                }
                continue;
            }
            let held = crate::peer_authority::held_port_live(
                &tx,
                &request.session_id,
                id,
                port["runtime_connection_id"]
                    .as_str()
                    .ok_or_else(Error::storage)?,
                port["generation"].as_u64().ok_or_else(Error::storage)?,
                (
                    port["participant_id"].as_str().ok_or_else(Error::storage)?,
                    port["membership_epoch"]
                        .as_u64()
                        .ok_or_else(Error::storage)?,
                ),
            )?;
            let mut mounted = true;
            let live: bool = if let Some(live) = held {
                live
            } else if let Some(state) =
                native_command::captured_port(&tx, &request, &receipt.runtime, port)?
            {
                matches!(state, native_command::CapturedPort::Live)
            } else {
                mounted = false;
                tx.query_row("SELECT EXISTS(SELECT 1 FROM current_native_connections v JOIN current_native_offers m ON m.connection_id=v.id JOIN current_native_lifetimes l ON l.connection_id=v.id AND l.generation=v.generation AND l.runtime_epoch=v.observed_runtime_id AND l.retired=0 WHERE v.id=?1 AND v.generation=?2 AND v.participant_id=?3 AND v.membership_epoch=?4 AND v.observed_runtime_id=?5 AND m.runtime_connection_id=?6 AND v.state IN ('ready','active'))",params![id,port["generation"].as_u64().ok_or_else(Error::storage)?,port["participant_id"].as_str().ok_or_else(Error::storage)?,port["membership_epoch"].as_u64().ok_or_else(Error::storage)?,receipt.runtime,port["runtime_connection_id"].as_str().ok_or_else(Error::storage)?],|r|r.get(0)).map_err(|_|Error::storage())?
            };
            if live {
                // A successful refresh may have retired the captured signer. Check
                // the same live port under its current signer; never fall back to
                // the previous signer when that owner no longer authorizes it.
                let signer;
                let credential = if mounted {
                    match self.current_return_signer(&tx, &request, port, held.is_some()) {
                        Ok((_, current, expiry)) if expiry > crate::now() => {
                            signer = current;
                            signer.as_str()
                        }
                        Err(e) if !matches!(e.code.as_str(), "forbidden" | "unauthorized") => {
                            return Err(e)
                        }
                        _ => {
                            currently_authorized = false;
                            retained.push(id.into());
                            continue;
                        }
                    }
                } else {
                    port["credential_id"].as_str().ok_or_else(Error::storage)?
                };
                let actor = crate::identity::actor_from_connection(&tx, credential);
                let endpoint = port["endpoint_id"].as_str().ok_or_else(Error::storage)?;
                let device = port["device_id"].as_str().ok_or_else(Error::storage)?;
                let key_current = if let Some(ep) = crate::operations::application::installed(&tx)
                    .map(|o| o.resources.endpoint(endpoint))
                    .transpose()?
                    .flatten()
                {
                    let key = crate::peer_credentials::peer_signing_key(
                        &tx,
                        credential,
                        &ep.device.tenant,
                        port["key_id"].as_str().ok_or_else(Error::storage)?,
                        port["key_algorithm"].as_str().ok_or_else(Error::storage)?,
                    );
                    match key {
                        Ok(key) => {
                            ep.verified()
                                && ep.device.spec.id == device
                                && key.device_id == device
                                && key.identity_id == ep.device.identity
                                && actor
                                    .as_ref()
                                    .is_ok_and(|a| a.identity_id == key.identity_id)
                                && port["public_key_sha256"].as_str()
                                    == Some(
                                        hex::encode(<sha2::Sha256 as sha2::Digest>::digest(
                                            &key.public_key,
                                        ))
                                        .as_str(),
                                    )
                        }
                        Err(e) if matches!(e.code.as_str(), "forbidden" | "unauthorized") => false,
                        Err(e) => return Err(e),
                    }
                } else {
                    tx.query_row("SELECT EXISTS(SELECT 1 FROM issued_signing_bindings binding JOIN peer_signing_keys k ON k.key_id=binding.key_id JOIN devices d ON d.id=k.device_id AND d.revoked=0 JOIN endpoints ep ON ep.device_id=d.id AND ep.identity_id=k.identity_id AND ep.verification_state='verified' WHERE binding.credential_id=?1 AND k.key_id=?2 AND k.revoked=0 AND k.not_before<=?3 AND k.expires_at>?3 AND ep.id=?4 AND d.id=?5)",params![credential,port["key_id"].as_str().ok_or_else(Error::storage)?,crate::now(),port["endpoint_id"].as_str().ok_or_else(Error::storage)?,port["device_id"].as_str().ok_or_else(Error::storage)?],|r|r.get(0)).map_err(|_|Error::storage())?
                };
                match actor {
                    Ok(actor)
                        if key_current
                            && actor.permits("connection.offer")
                            && actor.permits("stream.subscribe") =>
                    {
                        current_actors.push((actor.identity_id.clone(), vec![actor]))
                    }
                    _ => currently_authorized = false,
                }
                retained.push(id.into());
            } else {
                retired.push(id.into());
            }
        }
        retained.sort();
        retired.sort();
        let continuing = retained.len() == 2
            && currently_authorized
            && current_actors.len() == 2
            && current_actors.iter().all(|(_, actors)| {
                current_actors.iter().all(|(identity, _)| {
                    actors.iter().all(|actor| actor.permits_recipient(identity))
                })
            });
        let revision = request
            .expected_revision
            .checked_add(1)
            .filter(|r| *r < 9_007_199_254_740_991)
            .ok_or_else(conflict)?;
        let result = serde_json::json!({"consultation_record_id":parent,"retained_connection_ids":retained,"admitted_connection_ids":[],"retired_connection_ids":retired,"session_revision":revision,"conversation_revision":null,"remote_continuing":continuing});
        let pending = self.stage_confirmed_topology(
            &tx,
            &row.record,
            &row.owner,
            request.expected_revision,
            None,
            Some((&row.digest, result)),
        )?;
        // A pending parent, when present, closes in the same ordered
        // append as the return. No earlier engagement can be revived.
        if !owner.current() {
            return Err(Error::forbidden());
        }
        let result = pending.result(row.record, &row.owner, &row.digest)?;
        pending.commit(tx, || {})?;
        Ok(Some(result))
    }
}
