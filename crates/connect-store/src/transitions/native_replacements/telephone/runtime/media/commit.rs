//! Once-only telephone movement custody. Captures grant no future IO.
use super::continuation::{TelephoneReplacementAudienceCapture, TelephoneReplacementSceneRead};
use super::*;
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TelephoneConnectionSnapshot {
    pub connection_id: String,
    pub runtime_connection_id: String,
    pub conversation_id: String,
    pub session_id: String,
    pub participant_id: String,
    pub membership_epoch: u64,
    pub identity_id: String,
    pub endpoint_id: String,
    pub device_id: String,
    pub generation: u64,
    pub source_connection_id: String,
    pub source_generation: u64,
    pub route_credential_id: String,
    pub route_owner_id: String,
    pub route_reference: String,
    pub destination: String,
    pub endpoint_address: String,
    pub role: String,
    pub media: TelephoneAudioResources,
    pub expected_movement: serde_json::Value,
    pub recipients: Vec<String>,
}
mod prepared;
pub use prepared::TelephoneReplacementCommitPreparation;

pub struct TelephoneReplacementCommitAttempt {
    pub(super) resources: Arc<TelephoneReplacementResourcesCapture>,
    pub(super) attempt: String,
    pub(super) effect: String,
    pub(super) descriptor: String,
    pub(super) original_until: i64,
    pub(super) sources: Vec<Arc<crate::NativeMediaOrigin>>,
    original_scene: String,
    pub(super) snapshot: TelephoneConnectionSnapshot,
}
pub struct TelephoneReplacementCommitted {
    pub(super) attempt: Arc<TelephoneReplacementCommitAttempt>,
    pub(super) observation: String,
    pub(super) audience: TelephoneReplacementAudienceCapture,
}
pub struct TelephoneReplacementCommitUncertain {
    attempt: Arc<TelephoneReplacementCommitAttempt>,
}
redacted!(
    TelephoneConnectionSnapshot,
    TelephoneReplacementCommitAttempt,
    TelephoneReplacementCommitted,
    TelephoneReplacementCommitUncertain
);
impl TelephoneReplacementCommitAttempt {
    pub fn snapshot(&self) -> &TelephoneConnectionSnapshot {
        &self.snapshot
    }

    pub fn committed(
        self: &Arc<Self>,
        mut movement: serde_json::Value,
        stream: &str,
        stream_revision: u64,
        audience: TelephoneReplacementAudienceCapture,
    ) -> Result<TelephoneReplacementCommitted> {
        let p = &self.resources.attempt.origin.submitted.attempt.prepared;
        crate::transitions::native_replacements::protect_confirmation(
            p,
            &self.snapshot.expected_movement,
            &mut movement,
        )?;
        if movement != self.snapshot.expected_movement
            || stream != self.snapshot.media.stream_id
            || audience.record != p.record
            || audience.runtime != p.runtime
            || audience.phase != "commit"
            || audience
                .values
                .get(&self.snapshot.runtime_connection_id)
                .map(|v| v.3)
                != Some(stream_revision)
        {
            return Err(conflict());
        }
        let observation = crate::provisioning::canonical_json(
            &serde_json::json!({"movement":movement,"readiness":{"streams":[stream],"stream_revision":stream_revision,"participant_revision":movement["participant_revision"]}}),
        )?;
        Ok(TelephoneReplacementCommitted {
            attempt: self.clone(),
            observation,
            audience,
        })
    }
    pub fn uncertain(self: &Arc<Self>) -> TelephoneReplacementCommitUncertain {
        TelephoneReplacementCommitUncertain {
            attempt: self.clone(),
        }
    }
}
impl Store {
    pub fn begin_telephone_replacement_commit(
        &self,
        read: TelephoneReplacementSceneRead,
    ) -> Result<(
        Arc<TelephoneReplacementCommitAttempt>,
        TelephoneReplacementSceneRead,
    )> {
        self.begin_telephone_commit_admission(read, None, None)?
            .ok_or_else(|| Error::new("authority-busy", "Telephone commit admission is busy"))
    }
    pub fn try_begin_telephone_replacement_commit_with_wait(
        &self,
        read: TelephoneReplacementSceneRead,
        wait: &crate::AuthorityWait,
    ) -> Result<
        Option<(
            Arc<TelephoneReplacementCommitAttempt>,
            TelephoneReplacementSceneRead,
        )>,
    > {
        let wait = wait.bounded(std::time::Duration::from_secs(
            (read.expires_at()).saturating_sub(crate::now()).max(0) as u64,
        ));
        self.begin_telephone_commit_admission(read, Some(&wait), None)
    }
    /// Begin only the once-chosen prepared telephone movement; never originate IO.
    pub fn try_begin_prepared_telephone_replacement_commit_with_wait(
        &self,
        preparation: &TelephoneReplacementCommitPreparation,
        read: TelephoneReplacementSceneRead,
        wait: &crate::AuthorityWait,
    ) -> Result<
        Option<(
            Arc<TelephoneReplacementCommitAttempt>,
            TelephoneReplacementSceneRead,
        )>,
    > {
        preparation.require_read(&read)?;
        self.begin_telephone_commit_admission(read, Some(wait), Some(preparation))
    }
    fn begin_telephone_commit_admission(
        &self,
        read: TelephoneReplacementSceneRead,
        control_wait: Option<&crate::AuthorityWait>,
        preparation: Option<&TelephoneReplacementCommitPreparation>,
    ) -> Result<
        Option<(
            Arc<TelephoneReplacementCommitAttempt>,
            TelephoneReplacementSceneRead,
        )>,
    > {
        if !read.current() || !self.authority_covers(&read.media.interval, &[]) {
            return Err(Error::forbidden());
        }
        let initial_scopes = read.media.interval.read_scopes();
        let resources = read.resources.clone();
        let sources = read.sources.clone();
        let until = read.expires_at();
        drop(read);
        let a = &resources.attempt.origin.submitted.attempt;
        let p = &a.prepared;
        if control_wait.is_none() {
            let c = self.try_connection()?;
            let exists: bool = c.query_row("SELECT EXISTS(SELECT 1 FROM native_replacement_steps WHERE operation_record_id=?1 AND phase='commit')", [&p.record], |row| row.get(0)).map_err(|_| Error::storage())?;
            if exists {
                return Err(Error::new(
                    "reconciliation-required",
                    "Telephone movement was already attempted",
                ));
            }
        }
        let scopes = |c: &Connection| {
            let mut scopes =
                self.telephone_replacement_phase_scopes(c, &resources, &sources, false)?;
            scopes.push(crate::AuthorityScope::record(
                &p.record,
                crate::AuthorityMode::Write,
            )?);
            crate::AuthorityScope::merged(&scopes)
        };
        let Some((held, mut c)) =
            self.telephone_record_admission(&p.record, initial_scopes, control_wait)?
        else {
            return Ok(None);
        };
        let Some(tx) = control_admission::begin_transaction(&mut c, control_wait.is_some())? else {
            return Ok(None);
        };
        if !self.authority_covers(&held, &scopes(&tx)?) {
            return Err(Error::forbidden());
        }
        // The original Record serializes the once-only effect. Connection and
        // Conversation permissions stay under shared custody during this write.
        let read =
            self.telephone_scene_read_in(&tx, resources.clone(), &sources, held.clone(), until)?;
        let (snapshot, descriptor, expected) =
            self.telephone_commit_preparation_facts(&tx, &read, None)?;
        let prepared = match preparation {
            Some(value) => {
                value.require_snapshot(&read, &descriptor)?;
                None
            }
            None => Some(TelephoneReplacementCommitPreparation::new(
                &read,
                snapshot.clone(),
                descriptor.clone(),
            )?),
        };
        let preparation = match preparation {
            Some(value) => value,
            None => prepared.as_ref().ok_or_else(Error::forbidden)?,
        };
        let attempt = preparation.attempt.clone();
        let effect = preparation.effect.clone();
        if let Some(wait) = control_wait {
            wait.check()?;
            if !read.current() {
                return Err(Error::forbidden());
            }
        }
        use crate::authority_writer_boundary::phase_ledger::{Key, Stage};
        let recorded_at = crate::now();
        let ledger = self
            .authority_writer_boundary
            .telephone_programme_begin_ledger(
                self,
                &tx,
                &held,
                Key {
                    record: p.record.clone(),
                    runtime: p.runtime.clone(),
                    phase: "telephone-programme-begin",
                    stage: Stage::Begin,
                    attempt: attempt.clone(),
                    effect: effect.clone(),
                    expected: expected.clone(),
                    reservation: p.reservation.clone(),
                    digest: p.hash.clone(),
                },
                &descriptor,
                recorded_at,
            )?;
        tx.execute("INSERT INTO operation_effects(id,operation_record_id,provider,correlation_key,idempotency_mode,state,observation_json) VALUES(?1,?2,'native-replacement-commit',?1,'none','prepared',?3)",params![effect,p.record,expected]).map_err(|_|Error::storage())?;
        tx.execute("INSERT INTO native_replacement_steps(operation_record_id,phase,attempt_id,effect_id) VALUES(?1,'commit',?2,?3)",params![p.record,attempt,effect]).map_err(|_|Error::storage())?;
        tx.execute("UPDATE native_replacement_steps SET started=1 WHERE operation_record_id=?1 AND phase='commit'",[&p.record]).map_err(|_|Error::storage())?;
        tx.execute("UPDATE operation_effects SET state='submitting',attempt=1,submission_generation=1 WHERE id=?1",[&effect]).map_err(|_|Error::storage())?;
        tx.execute("INSERT INTO telephone_replacement_commits(operation_record_id,runtime_epoch,attempt_id,effect_id,descriptor_json) VALUES(?1,?2,?3,?4,?5)",params![p.record,p.runtime,attempt,effect,descriptor]).map_err(|_|Error::storage())?;
        native_handoffs::touch_at(&tx, &p.record, self, recorded_at)?;
        if !read.current() {
            return Err(Error::forbidden());
        }
        drop(ledger);
        tx.commit().map_err(|_| Error::storage())?;
        drop(c);
        Ok(Some((
            Arc::new(TelephoneReplacementCommitAttempt {
                resources: resources.clone(),
                attempt,
                effect,
                descriptor,
                original_until: preparation.original_until.min(read.expires_at()),
                sources: preparation.sources.clone(),
                original_scene: preparation.original_scene.clone(),
                snapshot,
            }),
            read,
        )))
    }
    pub fn record_telephone_replacement_committed(
        &self,
        capture: &TelephoneReplacementCommitted,
    ) -> Result<OperationRecord> {
        self.record_telephone_commit(
            &capture.attempt,
            Some((&capture.observation, &capture.audience)),
            None,
        )
    }
    pub fn record_telephone_replacement_commit_uncertain(
        &self,
        capture: &TelephoneReplacementCommitUncertain,
    ) -> Result<OperationRecord> {
        self.record_telephone_commit(&capture.attempt, None, None)
    }
    fn record_telephone_commit(
        &self,
        a: &TelephoneReplacementCommitAttempt,
        observation: Option<(&str, &TelephoneReplacementAudienceCapture)>,
        programme: Option<(
            &TelephoneReplacementCommitted,
            &super::TelephoneProgrammePreparation,
        )>,
    ) -> Result<OperationRecord> {
        let p = &a.resources.attempt.origin.submitted.attempt.prepared;
        local_owner(self, &p.owner, &p.runtime)?;
        let derive = |c: &Connection| -> Result<Vec<crate::AuthorityScope>> {
            if programme.is_some() {
                return programme_observation_scopes(c, a);
            }
            let row = rows::by_record(c, &p.record)?;
            let mut scopes = admission::mutation_row_scopes(&row)?;
            if observation.is_some() {
                scopes.extend(crate::authority_admission::conversation_scopes(
                    c,
                    &a.snapshot.conversation_id,
                    crate::AuthorityMode::Write,
                )?);
            }
            crate::AuthorityScope::merged(&scopes)
        };
        let scopes = {
            let wait = crate::AuthorityWait::new(std::time::Duration::from_millis(5));
            let c = self.try_connection_with_wait(&wait)?;
            derive(&c)?
        };
        let held = self.try_acquire_authority(&scopes)?;
        let mut c = self.try_connection()?;
        if !self.authority_covers(&held, &derive(&c)?) {
            return Err(Error::forbidden());
        }
        c.bind_available_mutation_authority(self, &held)?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        let row = rows::by_record(&tx, &p.record)?;
        if !self.authority_covers(&held, &derive(&tx)?) {
            return Err(Error::forbidden());
        }
        admission::require_row(self, &held, &row)?;
        let saved:Option<(Option<String>,Option<String>,String)>=tx.query_row("SELECT t.observation_json,t.audience_json,e.state FROM telephone_replacement_commits t JOIN native_replacement_steps s ON s.operation_record_id=t.operation_record_id AND s.phase='commit' AND s.attempt_id=t.attempt_id AND s.effect_id=t.effect_id AND s.started=1 JOIN current_native_effects e ON e.id=t.effect_id WHERE t.operation_record_id=?1 AND t.runtime_epoch=?2 AND t.attempt_id=?3 AND t.effect_id=?4 AND t.descriptor_json=?5",params![p.record,p.runtime,a.attempt,a.effect,a.descriptor],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional().map_err(|_|Error::storage())?;
        let (old, audience, state) = saved.ok_or_else(Error::forbidden)?;
        let recorded_at = crate::now();
        let mut ledger = None;
        if let Some((value, capture)) = observation {
            let raw = crate::provisioning::canonical_json(&serde_json::json!(capture.values))?;
            if let Some(old) = old {
                if old == value && audience.as_deref() == Some(&raw) && state == "confirmed" {
                    return Ok(row.record);
                }
                return Err(conflict());
            }
            if !matches!(state.as_str(), "submitting" | "unknown") {
                return Err(conflict());
            }
            if let Some((original, programme)) = programme {
                ledger = Some(
                    self.authority_writer_boundary
                        .telephone_programme_observation_ledger(
                            self,
                            &tx,
                            &held,
                            original,
                            programme,
                            recorded_at,
                        )?,
                );
            }
            tx.execute("UPDATE telephone_replacement_commits SET observation_json=?2,audience_json=?3 WHERE operation_record_id=?1",params![p.record,value,raw]).map_err(|_|Error::storage())?;
            tx.execute("UPDATE native_replacement_steps SET observation_json=?2 WHERE operation_record_id=?1 AND phase='commit'",params![p.record,value]).map_err(|_|Error::storage())?;
            tx.execute(
                "UPDATE operation_effects SET state='confirmed' WHERE id=?1",
                [&a.effect],
            )
            .map_err(|_| Error::storage())?;
            for (connection, generation, before, after) in capture.values.values() {
                tx.execute("UPDATE connections SET readiness_json=json_set(readiness_json,'$.stream_revision',?4) WHERE id=?1 AND generation=?2 AND observed_runtime_id=?3 AND state IN ('ready','active') AND connect_observed_stream_v1(id,generation,observed_runtime_id,json_extract(readiness_json,'$.stream_revision'))=?5 AND EXISTS(SELECT 1 FROM current_native_lifetimes l WHERE l.connection_id=connections.id AND l.generation=connections.generation AND l.runtime_epoch=?3 AND l.retired=0)",params![connection,generation,p.runtime,after,before]).map_err(|_|Error::storage())?;
            }
        } else {
            if old.is_some() {
                return Err(conflict());
            }
            if state == "unknown" {
                return Ok(row.record);
            }
            if state != "submitting" {
                return Err(conflict());
            }
            tx.execute(
                "UPDATE operation_effects SET state='unknown' WHERE id=?1",
                [&a.effect],
            )
            .map_err(|_| Error::storage())?;
            crate::operations::update_operation(
                &tx,
                crate::operations::Prior::state(OperationState::Preparing),
                "UPDATE operations SET state='unknown' WHERE record_id=?1 AND state='preparing'",
                [&p.record],
            )?;
            workers::invalidate(&tx, &p.record)?;
        }
        native_handoffs::touch_at(&tx, &p.record, self, recorded_at)?;
        let record = rows::by_record(&tx, &p.record)?.record;
        drop(ledger);
        tx.commit().map_err(|_| Error::storage())?;
        Ok(record)
    }
}

pub(super) fn programme_observation_scopes(
    c: &Connection,
    attempt: &TelephoneReplacementCommitAttempt,
) -> Result<Vec<crate::AuthorityScope>> {
    let (record, _, _) = attempt.attempt_binding();
    let row = rows::by_record(c, record)?;
    let mut scopes = admission::row_scopes(&row)?;
    scopes.extend(super::lifetime::scopes(c, attempt.snapshot())?);
    scopes.push(crate::AuthorityScope::record(
        record,
        crate::AuthorityMode::Write,
    )?);
    crate::AuthorityScope::merged(&scopes)
}

impl TelephoneReplacementCommitted {
    pub(crate) fn programme_observation_facts(
        &self,
        store: &Store,
        c: &Connection,
        programme: &super::TelephoneProgrammePreparation,
    ) -> Result<(
        crate::authority_writer_boundary::phase_ledger::Key,
        Vec<crate::AuthorityScope>,
        String,
        Vec<(String, u64, u64, u64)>,
    )> {
        use crate::authority_writer_boundary::phase_ledger::{Key, Stage};
        if !programme.matches_attempt(&self.attempt) {
            return Err(Error::forbidden());
        }
        let live = programme.observe_committed_route()?;
        let a = &self.attempt;
        let p = &a.resources.attempt.origin.submitted.attempt.prepared;
        local_owner(store, &p.owner, &p.runtime)?;
        let required = programme_observation_scopes(c, a)?;
        let exact: bool = c.query_row(
            "SELECT EXISTS(SELECT 1 FROM telephone_replacement_commits t
             JOIN native_replacements n ON n.operation_record_id=t.operation_record_id
             JOIN native_replacement_steps s ON s.operation_record_id=t.operation_record_id
             AND s.phase='commit' AND s.attempt_id=t.attempt_id AND s.effect_id=t.effect_id
             JOIN current_native_effects e ON e.id=t.effect_id AND e.operation_record_id=t.operation_record_id
             JOIN current_native_operations o ON o.record_id=t.operation_record_id
             WHERE t.operation_record_id=?1 AND t.runtime_epoch=?2 AND n.runtime_epoch=?2
             AND t.attempt_id=?3 AND t.effect_id=?4 AND t.descriptor_json=?5
             AND t.observation_json IS NULL AND s.started=1 AND s.observation_json IS NULL
             AND e.state IN ('submitting','unknown') AND e.attempt=1 AND e.submission_generation=1
             AND o.state IN ('preparing','committing','unknown') AND o.ledger_version=1
             AND o.tombstoned=0 AND o.cancel_requested=0)",
            params![p.record, p.runtime, a.attempt, a.effect, a.descriptor],
            |row| row.get(0),
        ).map_err(|_| Error::storage())?;
        if !exact {
            return Err(Error::forbidden());
        }
        live.require_control_current()?;
        let audience =
            crate::provisioning::canonical_json(&serde_json::json!(self.audience.values))?;
        let revisions = self.audience.values.values().cloned().collect();
        Ok((
            Key {
                record: p.record.clone(),
                runtime: p.runtime.clone(),
                phase: "telephone-programme-observed",
                stage: Stage::Confirm,
                attempt: a.attempt.clone(),
                effect: a.effect.clone(),
                expected: self.observation.clone(),
                reservation: p.reservation.clone(),
                digest: p.hash.clone(),
            },
            required,
            audience,
            revisions,
        ))
    }
}

impl Store {
    /// The former participant has already been replaced by the exact Core
    /// publication. Settle the stored observation under the original record
    /// fence without invalidating the admitted successor's packet scopes.
    pub fn record_telephone_programme_committed(
        &self,
        original: &TelephoneReplacementCommitted,
        programme: &super::TelephoneProgrammePreparation,
    ) -> Result<OperationRecord> {
        if !programme.matches_attempt(&original.attempt) {
            return Err(Error::forbidden());
        }
        // Observe a definitive resolver refusal before claiming the original
        // record. Repeating empty writer intervals can suppress that refusal.
        // The transaction still checks its own fresh exact cut and route lease.
        programme.preflight_journal_route(self)?;
        self.record_telephone_commit(
            &original.attempt,
            Some((&original.observation, &original.audience)),
            Some((original, programme)),
        )
    }
}
