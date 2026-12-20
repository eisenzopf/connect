//! Trusted runtime observations; these are not deserializable wire commands.
use super::*;
#[derive(Clone, PartialEq, Eq)]
pub struct NativeReadyObservation {
    pub private_consultation: Option<String>,
    pub handoff_preparation: bool,
    pub conversation_id: String,
    pub session_id: String,
    pub runtime_connection_id: String,
    pub participant_id: String,
    pub membership_epoch: u64,
    pub endpoint_id: String,
    pub device_id: String,
    pub generation: u64,
    pub stream_revision: u64,
    pub participant_revision: u64,
    pub streams: Vec<String>,
}
#[derive(Clone, PartialEq, Eq)]
pub enum NativeOfferObservation {
    Ready(NativeReadyObservation),
    Retired {
        runtime_connection_id: String,
        generation: u64,
    },
}
/// The service implementation must derive this from its actual sealed native
/// activation and managed admission, or the authoritative adapter's absence.
/// Keep engine custody/fences through this call; never enter Store from here.
/// No network parser can construct an implementation or a native attempt lease.
pub trait NativeOfferRuntimeObservation: Send + Sync {
    fn observe(&self) -> Result<NativeOfferObservation>;
    /// Required for a Ready observation. Retired observations have no bindings.
    fn bindings(&self) -> Result<Vec<connect_protocol::native_streams::CodecBinding>> {
        Err(Error::forbidden())
    }
}
fn bound(c: &Connection, lease: &NativeOfferLease) -> Result<rows::Saved> {
    let row = rows::by_record(c, &lease.record)?;
    if let Some(cmd) = native_command::get(c, &lease.record)? {
        if cmd.base.connection != lease.connection
            || cmd.base.operation != lease.operation
            || cmd.base.expires != lease.expires_at
            || cmd.base.source_expires != lease.source_expires_at
            || cmd.base.generation != lease.generation
            || !matches!(&cmd.base.source,native_command::Source::Offer{core,..} if core==&lease.core_connection)
            || cmd.dispatch.as_ref().is_none_or(|d| {
                d.runtime != lease.runtime || d.attempt != lease.attempt || d.effect != lease.effect
            })
        {
            return Err(Error::forbidden());
        }
        return Ok(row);
    }
    let matches:bool=c.query_row_cached("SELECT EXISTS(SELECT 1 FROM current_native_admissions n JOIN current_native_offers mapping ON mapping.connection_id=?2 WHERE n.operation_record_id=?1 AND n.attempt_id=?3 AND n.attempt_runtime=?4 AND n.effect_id=?5 AND n.generation=?6 AND mapping.runtime_connection_id=?7)", params![lease.record,lease.connection,lease.attempt,lease.runtime,lease.effect,lease.generation,lease.core_connection],|r|r.get(0)).map_err(|_|Error::storage())?;
    if !matches || row.record.connection_id.as_deref() != Some(lease.connection.as_str()) {
        return Err(Error::forbidden());
    }
    Ok(row)
}
fn fact(
    c: &Connection,
    store: &Store,
    row: &rows::Saved,
    kind: &str,
) -> Result<connect_protocol::events::ConnectionState> {
    let value=c.query_row_cached("SELECT n.id,n.session_id,n.participant_id,n.membership_epoch,n.endpoint_id,e.device_id,n.generation,n.revision,n.state,n.replaces,json_set(n.readiness_json,'$.stream_revision',connect_observed_stream_v1(n.id,n.generation,n.observed_runtime_id,json_extract(n.readiness_json,'$.stream_revision'))),n.observed_runtime_id FROM current_native_connections n JOIN endpoints e ON e.id=n.endpoint_id WHERE n.id=?1", [&row.record.connection_id],|r|Ok(connect_protocol::events::ConnectionState{connection_id:r.get(0)?,session_id:r.get(1)?,participant_id:r.get(2)?,membership_epoch:r.get(3)?,endpoint_id:r.get(4)?,device_id:r.get(5)?,generation:r.get(6)?,revision:r.get(7)?,state:r.get(8)?,replaces:r.get(9)?,stream_revision:crate::events::stream_revision(r.get(8)?,r.get(10)?,r.get(11)?)?})).map_err(|_|Error::storage())?;
    let resources: String = c
        .query_row_cached(
            "SELECT resources_json FROM current_native_admissions WHERE operation_record_id=?1",
            [&row.record.record_id],
            |r| r.get(0),
        )
        .map_err(|_| Error::storage())?;
    let recipients: Vec<String> = serde_json::from_str(&resources).map_err(|_| Error::storage())?;
    if !crate::conversations::capacity(c, recipients.len() as u64, 0, store)? {
        return Err(Error::new(
            "capacity-exceeded",
            "Native lifecycle journal capacity exhausted",
        ));
    }
    let mut rows = Vec::new();
    for recipient in &recipients {
        let mut data = serde_json::json!({"source_kind":"session","source_id":value.session_id,"session_id":value.session_id,"connection_id":value.connection_id,"participant_id":value.participant_id,"identity_id":row.owner,"connection":value});
        if *recipient == row.owner {
            data["operation_id"] = serde_json::json!(row.record.operation_id)
        }
        rows.push(crate::journal_append::JournalRow { operation_record_id: Some(&row.record.record_id), resource_revision: Some(value.revision), data_json: Some(data.to_string()), source_json: Some(serde_json::json!({"kind":"connect-native-runtime","correlation_id":value.connection_id}).to_string()), ..crate::journal_append::JournalRow::new(format!("evt_{}",uuid::Uuid::new_v4().simple()), recipient, row.record.conversation_id.as_deref().ok_or_else(Error::storage)?, kind) });
    }
    crate::journal_append::append_all(c, &rows)?;
    Ok(value)
}
impl Store {
    /// As `complete_native_offer_with_peer`; a busy refusal also leaves the
    /// exact contended release in `wake`, armed and rechecked.
    pub fn complete_native_offer_with_peer_recovering(
        &self,
        credential: &str,
        lease: &NativeOfferLease,
        proof: &PeerAuthorityGuard,
        observation: &dyn NativeOfferRuntimeObservation,
        wake: &mut crate::NativeRecoveryWait,
    ) -> Result<OperationRecord> {
        wake.recording(|| {
            self.complete_native_offer_with_peer(credential, lease, proof, observation)
        })
    }
    pub fn complete_native_offer_with_peer(
        &self,
        credential: &str,
        lease: &NativeOfferLease,
        proof: &PeerAuthorityGuard,
        observation: &dyn NativeOfferRuntimeObservation,
    ) -> Result<OperationRecord> {
        self.validate_native_offer_attempt(credential, lease, proof)?;
        if !self.authority_covers(
            Self::peer_scopes(proof),
            &crate::peer_authority::native_offer_activation_scopes(intent(proof)?)?,
        ) {
            return Err(Error::forbidden());
        }
        let observed = observation.observe()?;
        let NativeOfferObservation::Ready(ready) = &observed else {
            return Err(Error::forbidden());
        };
        if ready.runtime_connection_id != lease.core_connection
            || ready.generation != lease.generation
            || ready.stream_revision == 0
            || ready.streams.is_empty()
            || ready.streams.len() > 32
            || ready.participant_revision == 0
        {
            return Err(Error::forbidden());
        }
        let mut unique = std::collections::BTreeSet::new();
        for id in &ready.streams {
            connect_protocol::transitions::id(id)?;
            if !unique.insert(id) {
                return Err(Error::forbidden());
            }
        }
        let mut c = self.connection()?;
        c.bind_available_mutation_authority(self, Self::peer_scopes(proof))?;
        let tx = self.recording_immediate_transaction(&mut c)?;
        self.require_peer_source(&tx, proof, credential)?;
        let row = bound(&tx, lease)?;
        let actor = actor_from_connection(&tx, credential)?;
        authority::read(&tx, &actor, &row)?;
        covered(self, proof, &row)?;
        if row.record.state != OperationState::Preparing
            || row.record.cancel_requested
            || crate::now() >= lease.expires_at
        {
            return Err(Error::forbidden());
        }
        let projection = self.prepared_connection_at(&tx, credential, proof)?.view;
        let binding = &projection.connection;
        if ready.handoff_preparation != projection.handoff_preparation
            || ready.private_consultation != projection.private_consultation
            || ready.conversation_id != binding.conversation_id
            || ready.session_id != binding.session_id
            || ready.participant_id != binding.participant_id
            || ready.membership_epoch != binding.membership_epoch
            || ready.endpoint_id != binding.endpoint_id
            || ready.device_id != projection.device_id
        {
            return Err(Error::forbidden());
        }
        let offered = projection.offer["streams_offered"]
            .as_array()
            .ok_or_else(Error::storage)?;
        if ready.streams.iter().any(|id| {
            !offered
                .iter()
                .any(|s| s["id"].as_str() == Some(id.as_str()))
        }) {
            return Err(Error::forbidden());
        }
        let bindings = observation.bindings()?;
        crate::native_stream_projection::validate(&bindings, ready.generation)?;
        let ids: std::collections::BTreeSet<_> =
            bindings.iter().map(|b| b.stream_id.as_str()).collect();
        if ids != ready.streams.iter().map(String::as_str).collect()
            || bindings.iter().any(|b| {
                !offered
                    .iter()
                    .any(|v| v["id"] == b.stream_id && v["kind"] == b.medium)
            })
        {
            return Err(Error::forbidden());
        }
        let mut details = serde_json::json!({"streams":ready.streams,"stream_revision":ready.stream_revision,"participant_revision":ready.participant_revision});
        if ready.handoff_preparation {
            details["handoff_preparation"] = serde_json::json!({"profile":"connect-handoff-preparation-v1","prepared_muted":true});
        }
        if let Some(record) = &ready.private_consultation {
            details["private_consultation"] = serde_json::json!({"operation_record_id":record,"profile":"connect-private-audio-v1","prepared_muted":true});
        }
        let mut readiness = details.clone();
        crate::native_stream_projection::replace(
            &mut readiness,
            ready.generation,
            None,
            ready.stream_revision,
            &bindings,
        )?;
        if let Some(cmd) = native_command::get(&tx, &lease.record)? {
            if binding.generation != lease.generation || binding.state != "preparing" {
                return Err(Error::forbidden());
            }
            let media =
                native_command::Media::ready(&cmd, binding.revision, details.clone(), readiness);
            let step = native_command::Change::Finish {
                state: OperationState::Completed,
                effect: Some(lease.effect.clone()),
                problem: None,
                result: Some(details),
            };
            return native_command::commit(
                self,
                tx,
                &lease.record,
                step,
                Some(media),
                None,
                || {
                    if observation.observe()? != observed
                        || observation.bindings()? != bindings
                        || crate::now() >= lease.expires_at
                    {
                        return Err(Error::forbidden());
                    }
                    native_command::authorize(proof)
                },
            );
        }
        crate::native_stream_projection::save(
            &tx,
            &lease.connection,
            ready.generation,
            ready.stream_revision,
            &readiness,
        )?;
        let now = crate::now();
        let details = details.to_string();
        let permit = self
            .authority_writer_boundary
            .native_offer_ready_ledger(self, &tx, proof, lease, &details, now)?;
        let changed=tx.execute_cached("UPDATE connections SET state='ready',revision=revision+1,observed_runtime_id=?2,observed_at=?3,readiness_json=?4 WHERE id=?1 AND state='preparing' AND generation=?5 AND observed_runtime_id IS NULL", params![lease.connection,self.runtime_epoch(),now,details,lease.generation]).map_err(|_|Error::storage())?;
        if changed != 1 {
            return Err(Error::forbidden());
        }
        tx.execute_cached(
            "UPDATE operation_effects SET state='confirmed' WHERE id=?1",
            [&lease.effect],
        )
        .map_err(|_| Error::storage())?;
        // Release pending reservations and replace them with active cleanup room
        // before inserting the completed fact and ready audience fanout.
        tx.execute_cached("UPDATE operations SET state='completed',revision=revision+1,updated_at=?2,result_json=?3 WHERE record_id=?1", params![lease.record,now,details]).map_err(|_|Error::storage())?;
        tx.execute_cached("INSERT INTO native_connection_lifetimes(operation_record_id,connection_id,runtime_epoch,generation) VALUES(?1,?2,?3,?4)", params![lease.record,lease.connection,self.runtime_epoch(),lease.generation]).map_err(|_|Error::storage())?;
        rows::event(&tx, &lease.record, "operation_updated", self)?;
        fact(&tx, self, &row, "connection_ready")?;
        if observation.observe()? != observed || observation.bindings()? != bindings {
            return Err(Error::forbidden());
        }
        self.require_peer_source(&tx, proof, credential)?;
        workers::invalidate(&tx, &lease.record)?;
        drop(permit);
        let result = rows::view(&tx, &actor, rows::by_record(&tx, &lease.record)?)?;
        tx.commit().map_err(|_| Error::storage())?;
        Ok(result)
    }
    /// Actual local adapter cleanup can settle an attempted exchange after the
    /// request/credential is gone. The installation owner and exact attempt bind
    /// it; a wire cancellation or an operator assertion cannot call this path.
    pub fn settle_native_offer_cleanup(
        &self,
        lease: &NativeOfferLease,
        observation: &dyn NativeOfferRuntimeObservation,
    ) -> Result<()> {
        if lease.runtime != self.runtime_epoch() {
            return Err(Error::forbidden());
        }
        self.settle_native_offer_cleanup_at(lease, observation)
    }
    /// One immediate metadata settlement attempt for an owned runtime custodian.
    /// No command SQL or file-authority wait can outlive the runtime's drain.
    /// Refusal retains the same opaque lease for the next metadata-only attempt.
    pub fn try_settle_native_offer_cleanup(
        &self,
        lease: &NativeOfferLease,
        observation: &dyn NativeOfferRuntimeObservation,
    ) -> Result<()> {
        if lease.runtime != self.runtime_epoch() {
            return Err(Error::forbidden());
        }
        self.settle_native_offer_cleanup_with(lease, observation, true, None)
    }
    /// Bounded metadata-only custody while ordinary snapshot readers overlap.
    /// The same wait covers SQL and authority admission; SQLite stays immediate.
    /// As `settle_native_offer_cleanup_with_wait`; a busy refusal also leaves
    /// the exact contended release in `wake`, armed and rechecked.
    pub fn settle_native_offer_cleanup_recovering(
        &self,
        lease: &NativeOfferLease,
        observation: &dyn NativeOfferRuntimeObservation,
        wait: &crate::AuthorityWait,
        wake: &mut crate::NativeRecoveryWait,
    ) -> Result<()> {
        wake.recording(|| self.settle_native_offer_cleanup_with_wait(lease, observation, wait))
    }
    pub fn settle_native_offer_cleanup_with_wait(
        &self,
        lease: &NativeOfferLease,
        observation: &dyn NativeOfferRuntimeObservation,
        wait: &crate::AuthorityWait,
    ) -> Result<()> {
        if lease.runtime != self.runtime_epoch() {
            return Err(Error::forbidden());
        }
        wait.check()?;
        self.settle_native_offer_cleanup_with(lease, observation, true, Some(wait))
    }
    pub(super) fn settle_native_offer_cleanup_at(
        &self,
        lease: &NativeOfferLease,
        observation: &dyn NativeOfferRuntimeObservation,
    ) -> Result<()> {
        self.settle_native_offer_cleanup_with(lease, observation, false, None)
    }
    fn settle_native_offer_cleanup_with(
        &self,
        lease: &NativeOfferLease,
        observation: &dyn NativeOfferRuntimeObservation,
        immediate: bool,
        wait: Option<&crate::AuthorityWait>,
    ) -> Result<()> {
        let connection = || {
            if let Some(wait) = wait {
                self.try_connection_with_wait(wait)
            } else if immediate {
                self.try_connection()
            } else {
                self.connection()
            }
        };
        let owner = self.require_runtime_owner()?;
        let expected = NativeOfferObservation::Retired {
            runtime_connection_id: lease.core_connection.clone(),
            generation: lease.generation,
        };
        if observation.observe()? != expected {
            return Err(Error::forbidden());
        }
        // The original cleanup completed before the replacement could acquire
        // fresh custody. Its immutable claim outlives the public mapping CAS;
        // repeated old cleanup must not read or modify the successor slot.
        {
            let c = if let Some(wait) = wait {
                self.try_connection_with_wait(wait)?
            } else {
                self.try_connection()?
            };
            if super::super::native_replacements::candidate::retired_original(
                &c,
                &lease.record,
                &lease.core_connection,
                lease.generation,
                &lease.attempt,
                &lease.effect,
                &lease.runtime,
            )? {
                if observation.observe()? != expected || !owner.current() {
                    return Err(Error::forbidden());
                }
                return Ok(());
            }
        }
        let issued = {
            let c = connection()?;
            native_command::get(&c, &lease.record)?.is_some()
        };
        if !issued
            && self.try_settle_native_offer_cleanup_scoped(
                lease,
                observation,
                &expected,
                &owner,
                immediate,
                wait,
            )?
        {
            return Ok(());
        }
        let scopes = {
            let c = connection()?;
            admission::mutation_row_scopes(&bound(&c, lease)?)?
        };
        let held = if let Some(wait) = wait {
            self.acquire_authority(&scopes, wait)?
        } else if immediate {
            self.try_acquire_authority(&scopes)?
        } else {
            self.acquire_authority(
                &scopes,
                &crate::AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT),
            )?
        };
        let mut c = connection()?;
        c.bind_available_mutation_authority(self, &held)?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        let row = bound(&tx, lease)?;
        admission::require_row(self, &held, &row)?;
        if let Some(cmd) = native_command::get(&tx, &lease.record)? {
            if cmd.retired {
                if !owner.current() || observation.observe()? != expected {
                    return Err(Error::forbidden());
                }
                return Ok(());
            }
            let prior = native_command::capture(&tx, &lease.connection)?;
            if prior.as_ref().is_some_and(|p| {
                p.parent != lease.record
                    || p.generation != lease.generation
                    || p.runtime.as_ref() != Some(&lease.runtime)
            }) {
                return Err(Error::forbidden());
            }
            let projection =
                native_command::Media::retired(&cmd, prior.as_ref().map_or(0, |m| m.revision));
            let step = if row.record.state == OperationState::Completed {
                native_command::Change::Retire {
                    effect: lease.effect.clone(),
                }
            } else {
                native_command::Change::Finish {
                    state: if row.record.cancel_requested {
                        OperationState::Cancelled
                    } else {
                        OperationState::Failed
                    },
                    effect: Some(lease.effect.clone()),
                    result: None,
                    problem: (!row.record.cancel_requested
                        && lease.runtime != self.runtime_epoch())
                    .then(|| serde_json::json!({"code":"interrupted"})),
                }
            };
            native_command::commit(
                self,
                tx,
                &lease.record,
                step,
                Some(projection),
                None,
                || {
                    if let Some(wait) = wait {
                        wait.check()?;
                    }
                    if observation.observe()? != expected || !owner.current() {
                        return Err(Error::forbidden());
                    }
                    Ok(())
                },
            )?;
            return Ok(());
        }
        let retired: bool = tx
            .query_row_cached(
                "SELECT state='retired' FROM current_native_connections WHERE id=?1",
                [&lease.connection],
                |r| r.get(0),
            )
            .map_err(|_| Error::storage())?;
        if !row.record.state.terminal() {
            tx.execute_cached("UPDATE operation_effects SET state='failed' WHERE id=?1 AND state IN ('submitting','unknown')", [&lease.effect]).map_err(|_|Error::storage())?;
            let mut current = row;
            if current.record.state == OperationState::Ready {
                rows::change(&tx, &current, OperationState::Interrupted, None, self)?;
                current = rows::by_record(&tx, &lease.record)?
            }
            if current.record.cancel_requested {
                rows::change(&tx, &current, OperationState::Cancelled, None, self)?;
            } else if lease.runtime != self.runtime_epoch() {
                // Only the exclusive successor can issue a foreign-epoch
                // cleanup. The exact adapter absence is rechecked at commit.
                rows::interrupted_offer(&tx, &current, self)?;
            } else {
                rows::change(&tx, &current, OperationState::Failed, None, self)?;
            }
        }
        tx.execute_cached(
            "UPDATE native_connection_lifetimes SET retired=1 WHERE operation_record_id=?1",
            [&lease.record],
        )
        .map_err(|_| Error::storage())?;
        if !retired {
            // Absence of this old Core route cannot retire a live successor.
            // Session end/leave fences the original by one generation before
            // physical cleanup: only that recorded terminal, unobserved slot
            // may finish retirement here. Exclusive successor-owner recovery also
            // settles its prior epoch's interrupted original; the exact old
            // mapping and absence observation remain required. No branch
            // grants new execution authority.
            let (cid,sid,pid,epoch):(String,String,String,u64)=tx.query_row("SELECT p.conversation_id,n.session_id,n.participant_id,n.membership_epoch FROM current_native_connections n JOIN participants p ON p.participant_id=n.participant_id WHERE n.id=?1",[&lease.connection],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).map_err(|_|Error::forbidden())?;
            let departed =
                crate::runtime_membership::adapters::departed(&tx, &cid, &sid, &pid, epoch)?;
            let changed=tx.execute_cached("UPDATE connections SET state='retired',generation=generation+1,revision=revision+1,observed_runtime_id=NULL,observed_at=NULL,readiness_json=NULL WHERE id=?1 AND ((generation=?2 AND (observed_runtime_id IS NULL OR observed_runtime_id=?3)) OR (observed_runtime_id IS NULL AND readiness_json IS NULL AND ((state='retiring' AND (generation=?2+1 OR (?3!=?4 AND generation>?2)) AND ?5) OR (state='interrupted' AND ?3!=?4 AND generation>?2))))", params![lease.connection,lease.generation,lease.runtime,self.runtime_epoch(),departed]).map_err(|_|Error::storage())?;
            if changed != 1 {
                return Err(Error::forbidden());
            }
            let row = rows::by_record(&tx, &lease.record)?;
            fact(&tx, self, &row, "connection_retired")?;
        }
        let settled = rows::by_record(&tx, &lease.record)?;
        if let (Some(cid), Some(sid)) =
            (&settled.record.conversation_id, &settled.record.session_id)
        {
            crate::session_participant_lifecycle::reconcile(&tx, self, cid, sid, None)?;
        }
        if observation.observe()? != expected || !owner.current() {
            return Err(Error::forbidden());
        }
        if let Some(wait) = wait {
            wait.check()?;
        }
        workers::invalidate(&tx, &lease.record)?;
        tx.commit().map_err(|_| Error::storage())?;
        Ok(())
    }
}

impl NativeOfferLease {
    pub(crate) fn scoped_original_retire_facts(
        &self,
        store: &Store,
        c: &Connection,
    ) -> Result<crate::authority_writer_boundary::phase_ledger::scoped::WitnessFacts> {
        use crate::authority_writer_boundary::phase_ledger::scoped::WitnessFacts;
        let owner = store.require_runtime_owner()?;
        if self.runtime != store.runtime_epoch() || !owner.current() {
            return Err(Error::forbidden());
        }
        self.media_binding().historical(c, store)?;
        // Private/handoff cleanup retains the established broad footprint.
        // Narrow retirement is proved only for an ordinary public source;
        // inherited private floors also exclude a formerly public primary.
        let public_offer: bool = c
            .query_row_cached("SELECT json_type(offer_json,'$.private_consultation') IS NULL AND json_type(offer_json,'$.handoff_preparation') IS NULL FROM current_native_offers WHERE connection_id=?1", [&self.connection],
                |r| r.get(0))
            .map_err(|_| Error::storage())?;
        if !public_offer
            || crate::connection_control::private_consultation::replacement_lineage::floor(
                c,
                &self.connection,
            )?
            .is_some()
        {
            return Err(Error::forbidden());
        }
        let row = bound(c, self)?;
        if row.record.state != OperationState::Completed
            || row.record.cancel_requested
            || row.tombstoned
        {
            return Err(Error::forbidden());
        }
        let exact:bool=c.query_row_cached("SELECT EXISTS(SELECT 1 FROM current_native_lifetimes life JOIN current_native_connections v ON v.id=life.connection_id WHERE life.operation_record_id=?1 AND life.connection_id=?2 AND life.runtime_epoch=?3 AND life.generation=?4 AND ((life.retired=0 AND v.generation=life.generation AND v.observed_runtime_id=life.runtime_epoch AND v.state IN ('ready','active','held')) OR (life.retired=1 AND v.generation=life.generation+1 AND v.state='retired' AND v.observed_runtime_id IS NULL AND v.observed_at IS NULL AND v.readiness_json IS NULL)))", params![self.record,self.connection,self.runtime,self.generation],|r|r.get(0)).map_err(|_|Error::storage())?;
        if !exact {
            return Err(Error::forbidden());
        }
        let cid = row
            .record
            .conversation_id
            .as_deref()
            .ok_or_else(Error::forbidden)?;
        let mut required =
            crate::authority_admission::conversation_scopes(c, cid, crate::AuthorityMode::Read)?;
        required.extend([
            crate::AuthorityScope::identity(&row.owner, crate::AuthorityMode::Read)?,
            crate::AuthorityScope::connection(&self.connection, crate::AuthorityMode::Write)?,
            crate::AuthorityScope::record(&self.record, crate::AuthorityMode::Write)?,
        ]);
        Ok(WitnessFacts {
            record: self.record.clone(),
            runtime: self.runtime.clone(),
            source: self.connection.clone(),
            candidate: None,
            required: crate::AuthorityScope::merged(&required)?,
            until: None,
            attempt: Some(self.attempt.clone()),
            effect: Some(self.effect.clone()),
            expected: Some(crate::provisioning::canonical_json(
                &serde_json::json!({"runtime_connection_id":self.core_connection,"generation":self.generation}),
            )?),
            reservation: None,
            digest: None,
        })
    }
}

impl Store {
    fn try_settle_native_offer_cleanup_scoped(
        &self,
        lease: &NativeOfferLease,
        observation: &dyn NativeOfferRuntimeObservation,
        expected: &NativeOfferObservation,
        owner: &Arc<crate::InstallationOwnership>,
        immediate: bool,
        wait: Option<&crate::AuthorityWait>,
    ) -> Result<bool> {
        use crate::authority_writer_boundary::phase_ledger::scoped::{self, Witness};
        let facts = {
            let c = if let Some(wait) = wait {
                self.try_connection_with_wait(wait)?
            } else {
                self.try_connection()?
            };
            match lease.scoped_original_retire_facts(self, &c) {
                Ok(facts) => facts,
                Err(error)
                    if matches!(
                        error.code.as_str(),
                        "forbidden" | "unauthorized" | "conflict" | "not-ready"
                    ) =>
                {
                    return Ok(false);
                }
                Err(error) => return Err(error),
            }
        };
        let held = if let Some(wait) = wait {
            self.acquire_authority(&facts.required, wait)?
        } else if immediate {
            self.try_acquire_authority(&facts.required)?
        } else {
            self.acquire_authority(
                &facts.required,
                &crate::AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT),
            )?
        };
        // Never park an acquired mutation proof behind primary SQL. A miss is
        // pre-DML Busy and all original guards leave with this invocation.
        let mut c = self.try_connection()?;
        c.bind_available_mutation_authority(self, &held)?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        let fresh = match lease.scoped_original_retire_facts(self, &tx) {
            Ok(facts) => facts,
            Err(error)
                if matches!(
                    error.code.as_str(),
                    "forbidden" | "unauthorized" | "conflict" | "not-ready"
                ) =>
            {
                return Ok(false);
            }
            Err(error) => return Err(error),
        };
        if !self.authority_covers(&held, &fresh.required) {
            return Ok(false);
        }
        let plan = scoped::retire_plan(self, &tx, Witness::OriginalRetire(lease))?;
        let permit = self
            .authority_writer_boundary
            .native_scoped_mutation_ledger(self, &tx, &held, plan)?;
        tx.execute_cached("UPDATE native_connection_lifetimes SET retired=1 WHERE operation_record_id=?1 AND retired=0", [&lease.record]).map_err(|_|Error::storage())?;
        let retired: bool = tx
            .query_row_cached(
                "SELECT state='retired' FROM current_native_connections WHERE id=?1",
                [&lease.connection],
                |r| r.get(0),
            )
            .map_err(|_| Error::storage())?;
        if !retired {
            let changed=tx.execute_cached("UPDATE connections SET state='retired',generation=generation+1,revision=revision+1,observed_runtime_id=NULL,observed_at=NULL,readiness_json=NULL WHERE id=?1 AND generation=?2 AND observed_runtime_id=?3 AND state IN ('ready','active','held')", params![lease.connection,lease.generation,lease.runtime]).map_err(|_|Error::storage())?;
            if changed != 1 {
                return Err(Error::forbidden());
            }
        }
        let row = bound(&tx, lease)?;
        let cid = row
            .record
            .conversation_id
            .as_deref()
            .ok_or_else(Error::forbidden)?;
        let sid = row
            .record
            .session_id
            .as_deref()
            .ok_or_else(Error::forbidden)?;
        if !crate::session_participant_lifecycle::reconcile_is_unchanged(&tx, self, sid)? {
            // This function returns only AFTER transaction/SQL/proof drops.
            // The outer method then derives a fresh genuine broad Writer for
            // the SAME absence receipt; no physical effect is repeated.
            return Ok(false);
        }
        if !retired {
            fact(&tx, self, &row, "connection_retired")?;
        }
        crate::session_participant_lifecycle::reconcile(&tx, self, cid, sid, None)?;
        if observation.observe()? != *expected || !owner.current() {
            return Err(Error::forbidden());
        }
        if let Some(wait) = wait {
            wait.check()?;
        }
        workers::invalidate(&tx, &lease.record)?;
        drop(permit);
        tx.commit().map_err(|_| Error::storage())?;
        Ok(true)
    }
}
