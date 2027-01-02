//! The owned engine job consumes its attempt only after the actual Core call
//! returns success. Retrying this receipt records that same outcome, never IO.
use super::*;
mod data_control;
mod queued;
pub use data_control::{NativeDataSubscriptionObservation, NativeDataSubscriptionScope};

pub struct NativeStreamCommitted {
    lease: NativeStreamLease,
    outcome: CommittedOutcome,
}
/// Historical proof from the owned host that no native effect was submitted.
/// It retains no grant and permits retrying only the same metadata recording.
pub struct NativeStreamNoEffect {
    lease: NativeStreamLease,
    problem: Error,
}
impl NativeStreamLease {
    pub fn without_effect(self, problem: Error) -> NativeStreamNoEffect {
        NativeStreamNoEffect {
            lease: self,
            problem,
        }
    }
}
enum CommittedOutcome {
    Streams {
        revision: u64,
        resources_changed: bool,
        projection: Option<Vec<connect_protocol::native_streams::CodecBinding>>,
        unchanged_av: Option<std::sync::Arc<dyn NativeDataSubscriptionObservation>>,
    },
    Codecs {
        revision: u64,
        resources_changed: bool,
        bindings: Vec<connect_protocol::native_streams::CodecBinding>,
    },
    Gates {
        revision: u64,
        streams: Vec<connect_protocol::native_gates::GateStream>,
    },
    Quality {
        interval_ms: u64,
    },
    Ice {
        generation: u64,
    },
    Advertisement {
        payload: serde_json::Value,
    },
    Ended,
    Queued {
        message_id: String,
    },
}
impl std::fmt::Debug for NativeStreamCommitted {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("NativeStreamCommitted(redacted)")
    }
}
impl NativeStreamLease {
    /// Trusted host boundary after this original attempt's live ICE generation
    /// was observed on the same physical peer under current authorization.
    /// The retained answer alone can never justify this receipt.
    pub fn ice_committed(self, generation: u64) -> Result<NativeStreamCommitted> {
        let ice = self.ice_restart.as_ref().ok_or_else(conflict)?;
        if self.command != Command::Update
            || generation != ice.expected_generation() + 1
            || generation > connect_protocol::webrtc_ice_restart::MAX_ICE_GENERATION
            || ice.previous_local_answer().is_none()
            || ice.answer().is_none()
        {
            return Err(conflict());
        }
        Ok(NativeStreamCommitted {
            lease: self,
            outcome: CommittedOutcome::Ice { generation },
        })
    }
    /// Trusted host boundary after the actual native runtime control returned.
    /// Captured states are historical; retry records them without running Core.
    pub fn gates_committed(
        self,
        revision: u64,
        streams: Vec<connect_protocol::native_gates::GateStream>,
    ) -> Result<NativeStreamCommitted> {
        let payload = self.gate_payload.as_ref().ok_or_else(conflict)?;
        connect_protocol::native_gates::validate_observation(payload, &streams)?;
        if self.command != Command::Update
            || self.quality_interval_ms.is_some()
            || revision != self.expected_revision.saturating_add(1)
            || revision > 9_007_199_254_740_991
            || streams
                .iter()
                .any(|s| s.binding.connection_generation != self.generation)
        {
            return Err(conflict());
        }
        Ok(NativeStreamCommitted {
            lease: self,
            outcome: CommittedOutcome::Gates { revision, streams },
        })
    }
    /// Trusted host boundary after the actual native declaration returned.
    /// This records future-negotiation metadata, never a media mutation.
    /// Descriptor replacement and operation completion commit atomically below.
    pub fn advertisement_received(self) -> Result<NativeStreamCommitted> {
        if self.command != Command::Advertise {
            return Err(conflict());
        }
        let payload = self.capability_payload.clone().ok_or_else(conflict)?;
        connect_protocol::native_capabilities::validate_payload(&payload)?;
        Ok(NativeStreamCommitted {
            lease: self,
            outcome: CommittedOutcome::Advertisement { payload },
        })
    }
    /// Trusted host boundary after the actual native configuration returned.
    /// The interval is bound to this attempt's immutable original intent.
    pub fn quality_configured(self, interval_ms: u64) -> Result<NativeStreamCommitted> {
        if self.command != Command::Update || self.quality_interval_ms != Some(interval_ms) {
            return Err(conflict());
        }
        Ok(NativeStreamCommitted {
            lease: self,
            outcome: CommittedOutcome::Quality { interval_ms },
        })
    }
    /// Trusted host boundary after the actual native codec call returned.
    /// These are its captured binding observations, not current publication grants.
    pub fn codecs_committed(
        self,
        revision: u64,
        bindings: Vec<connect_protocol::native_streams::CodecBinding>,
    ) -> Result<NativeStreamCommitted> {
        connect_protocol::native_streams::validate_codec_bindings(&bindings)?;
        if self.command != Command::Update
            || self.ice_restart.is_some()
            || self.quality_interval_ms.is_some()
            || self.gate_payload.is_some()
            || revision != self.expected_revision.saturating_add(1)
            || revision > 9_007_199_254_740_991
            || bindings
                .iter()
                .any(|b| b.connection_generation != self.generation)
        {
            return Err(conflict());
        }
        Ok(NativeStreamCommitted {
            lease: self,
            outcome: CommittedOutcome::Codecs {
                revision,
                bindings,
                resources_changed: true,
            },
        })
    }
    /// Trusted host boundary: call only with the actual returned native engine
    /// outcome, never an observed controller revision, wire field or inference.
    /// Consuming the lease leaves only a durable-recording receipt in custody.
    pub fn committed(
        self,
        revision: u64,
        resources_changed: bool,
        projection: Option<Vec<connect_protocol::native_streams::CodecBinding>>,
    ) -> Result<NativeStreamCommitted> {
        if !matches!(
            self.command,
            Command::Subscribe | Command::Unsubscribe | Command::Reconcile
        ) || revision < self.expected_revision
            || revision > self.expected_revision.saturating_add(1)
            || revision > 9_007_199_254_740_991
            || (resources_changed && revision != self.expected_revision + 1)
        {
            return Err(conflict());
        }
        if let Some(bindings) = &projection {
            crate::native_stream_projection::validate(bindings, self.generation)?;
            connect_protocol::native_streams::validate_stream_bindings(bindings)?;
        }
        Ok(NativeStreamCommitted {
            lease: self,
            outcome: CommittedOutcome::Streams {
                revision,
                resources_changed,
                projection,
                unchanged_av: None,
            },
        })
    }
    /// Trusted host boundary: call only after the actual native publication
    /// returned queue-admission success. This is neither a physical writer
    /// outcome nor remote delivery. Consuming the lease prevents another call.
    pub fn queued(self) -> Result<NativeStreamCommitted> {
        if self.command != Command::Data {
            return Err(conflict());
        }
        let message_id = self.data_message.clone().ok_or_else(conflict)?;
        Ok(NativeStreamCommitted {
            lease: self,
            outcome: CommittedOutcome::Queued { message_id },
        })
    }
    /// Trusted host boundary: Core termination returned successfully and the
    /// original native adapter confirms that exact generation is absent.
    /// Neither a request field nor absence after an uncertain call proves this.
    pub fn ended(
        self,
        source: &dyn crate::NativeOfferRuntimeObservation,
    ) -> Result<NativeStreamCommitted> {
        if self.command != Command::End
            || source.observe()?
                != (crate::NativeOfferObservation::Retired {
                    runtime_connection_id: self.core_connection.clone(),
                    generation: self.generation,
                })
        {
            return Err(conflict());
        }
        Ok(NativeStreamCommitted {
            lease: self,
            outcome: CommittedOutcome::Ended,
        })
    }
}
pub(super) fn exact(
    c: &Connection,
    store: &Store,
    lease: &NativeStreamLease,
) -> Result<rows::Saved> {
    if lease.runtime != store.runtime_epoch() {
        return Err(Error::forbidden());
    }
    if let Some(issued) = native_command::get(c, &lease.record)? {
        let a = &issued.base;
        let dispatch = issued.dispatch.as_ref().ok_or_else(Error::forbidden)?;
        if dispatch.runtime != lease.runtime
            || dispatch.attempt != lease.attempt
            || dispatch.effect != lease.effect
            || a.connection != lease.connection
            || a.generation != lease.generation
            || a.expected != lease.requested_revision
            || a.command != lease.command.name()
            || a.data().map(|d| d.message.as_str()) != lease.data_message.as_deref()
            || a.data()
                .is_some_and(|d| d.revision != lease.expected_revision)
            || a.expires != lease.expires_at
            || !matches!(&a.source,native_command::Source::Stream{parent,core,..} if parent==&lease.parent && core==&lease.core_connection)
        {
            return Err(Error::forbidden());
        }
        return rows::by_record(c, &lease.record);
    }
    let matches: bool = c.query_row("SELECT EXISTS(SELECT 1 FROM current_native_stream_ops n JOIN current_native_operations o ON o.record_id=n.operation_record_id JOIN current_native_effects e ON e.id=n.effect_id AND e.operation_record_id=o.record_id JOIN current_native_offers mapping ON mapping.connection_id=o.connection_id WHERE n.operation_record_id=?1 AND n.parent_record_id=?2 AND n.attempt_id=?3 AND n.effect_id=?4 AND n.attempt_runtime=?5 AND n.generation=?6 AND o.connection_id=?7 AND o.expected_revision IS ?8 AND o.expires_at=?9 AND mapping.runtime_connection_id=?10 AND e.provider='native-stream' AND e.submission_generation=1 AND o.command_type=?11)",params![lease.record,lease.parent,lease.attempt,lease.effect,lease.runtime,lease.generation,lease.connection,lease.requested_revision,lease.expires_at,lease.core_connection,lease.command.name()],|r|r.get(0)).map_err(|_|Error::storage())?;
    if !matches {
        return Err(Error::forbidden());
    }
    rows::by_record(c, &lease.record)
}
impl Store {
    /// Captured outcomes are historical metadata, not another initiating grant.
    /// Derive the immutable original row footprint under short SQL, release SQL,
    /// then try its writer without waiting beneath a caller's retained readers.
    /// The caller rederives the footprint inside its bound SQL transaction.
    fn native_stream_outcome_authority(
        &self,
        lease: &NativeStreamLease,
        wait: Option<&crate::AuthorityWait>,
        mut wake: Option<&mut crate::NativeRecoveryWait>,
    ) -> Result<std::sync::Arc<crate::AuthorityGuardSet>> {
        let scopes = {
            let c = match (wait, wake.as_deref_mut()) {
                (Some(wait), _) => self.try_connection_with_wait(wait),
                (_, Some(wake)) => wake.signal_sql(self),
                _ => self.try_connection(),
            }?;
            let row = exact(&c, self, lease)?;
            admission::mutation_row_scopes(&row)?
        };
        match (wait, wake) {
            (Some(wait), _) => self.acquire_authority(&scopes, wait),
            (_, Some(wake)) => wake.signal_authority(self, &scopes),
            _ => self.try_acquire_authority(&scopes),
        }
    }
    fn require_native_stream_outcome_authority(
        &self,
        authority: &crate::AuthorityGuardSet,
        row: &rows::Saved,
    ) -> Result<()> {
        if !self.authority_covers(authority, &admission::mutation_row_scopes(row)?) {
            return Err(Error::new(
                "authority-busy",
                "Native stream outcome footprint changed",
            ));
        }
        Ok(())
    }
    /// The effect may have committed. This retains its original identity and
    /// keeps the control reserved; it makes no claim about historical media.
    pub fn native_stream_attempt_uncertain(
        &self,
        lease: &NativeStreamLease,
    ) -> Result<OperationRecord> {
        if lease.ice_restart.is_some() {
            return ice::settle(self, lease, None, true, None);
        }
        let owner = self.require_runtime_owner()?;
        let authority = self.native_stream_outcome_authority(lease, None, None)?;
        let mut c = self.try_connection()?;
        c.bind_available_mutation_authority(self, &authority)?;
        let tx = self.recording_immediate_transaction(&mut c)?;
        let row = exact(&tx, self, lease)?;
        self.require_native_stream_outcome_authority(&authority, &row)?;
        if !row.record.state.terminal() && row.record.state != OperationState::Unknown {
            if row.record.state != OperationState::Preparing {
                return Err(conflict());
            }
            if native_command::get(&tx, &lease.record)?.is_some() {
                return native_command::commit(
                    self,
                    tx,
                    &lease.record,
                    native_command::Change::Finish {
                        state: OperationState::Unknown,
                        effect: Some(lease.effect.clone()),
                        result: None,
                        problem: None,
                    },
                    None,
                    None,
                    || Ok(()),
                );
            }
            tx.execute(
                "UPDATE operation_effects SET state='unknown' WHERE id=?1 AND state='submitting'",
                [&lease.effect],
            )
            .map_err(|_| Error::storage())?;
            rows::change(&tx, &row, OperationState::Unknown, None, self)?;
            workers::invalidate(&tx, &lease.record)?;
        }
        if !owner.current() {
            return Err(Error::forbidden());
        }
        let result = rows::by_record(&tx, &lease.record)?.record;
        tx.commit().map_err(|_| Error::storage())?;
        Ok(result)
    }
    /// Record an actual captured success even after its source expired or a
    /// cancellation raced the engine commit. This grants no new media rights.
    /// A retired slot stays retired; the operation records historical success.
    pub fn complete_native_stream(
        &self,
        receipt: &NativeStreamCommitted,
    ) -> Result<OperationRecord> {
        if let CommittedOutcome::Ice { generation } = &receipt.outcome {
            return ice::settle(self, &receipt.lease, Some(*generation), false, None);
        }
        if let Some(record) = self.complete_data_control_native_stream(receipt)? {
            return Ok(record);
        }
        if let Some(record) = self.complete_queued_native_stream(receipt, None)? {
            return Ok(record);
        }
        self.complete_native_stream_with(receipt, None)
    }

    /// Settle an observed physical end from its original owned control worker
    /// after the initiating authority readers leave. The bounded wait admits the
    /// original metadata writer and never initiates another end or media effect.
    pub fn complete_native_end_with_wait(
        &self,
        receipt: &NativeStreamCommitted,
        wait: &crate::AuthorityWait,
    ) -> Result<OperationRecord> {
        if !matches!(&receipt.outcome, CommittedOutcome::Ended) {
            return Err(conflict());
        }
        self.complete_native_stream_with(receipt, Some(wait))
    }

    /// Drain current readers for one captured AV selection on its control
    /// worker. The caller has released the command readers. No new selection
    /// or media authority can be obtained from this historical receipt.
    pub fn complete_native_av_selection_with_wait(
        &self,
        receipt: &NativeStreamCommitted,
        wait: &crate::AuthorityWait,
    ) -> Result<OperationRecord> {
        if !matches!(
            receipt.lease.command,
            Command::Subscribe | Command::Unsubscribe
        ) || !matches!(
            receipt.outcome,
            CommittedOutcome::Streams {
                resources_changed: false,
                ..
            }
        ) {
            return Err(conflict());
        }
        self.complete_native_stream_with(receipt, Some(wait))
    }

    /// Settle the original Data queue receipt on its control worker.
    /// This only records an observed enqueue and never publishes Data.
    pub fn complete_native_queued_with_wait(
        &self,
        receipt: &NativeStreamCommitted,
        wait: &crate::AuthorityWait,
    ) -> Result<OperationRecord> {
        if !matches!(&receipt.outcome, CommittedOutcome::Queued { .. }) {
            return Err(conflict());
        }
        if let Some(record) = self.complete_queued_native_stream(receipt, Some(wait))? {
            return Ok(record);
        }
        self.complete_native_stream_with(receipt, Some(wait))
    }

    fn complete_native_stream_with(
        &self,
        receipt: &NativeStreamCommitted,
        wait: Option<&crate::AuthorityWait>,
    ) -> Result<OperationRecord> {
        let lease = &receipt.lease;
        let owner = self.require_runtime_owner()?;
        let authority = self.native_stream_outcome_authority(lease, wait, None)?;
        // Release an admitted writer immediately if SQL is busy. Holding the
        // writer while waiting for SQL would also hold up the other receivers.
        let mut c = self.try_connection()?;
        if let Some(wait) = wait {
            wait.check()?;
        }
        c.bind_available_mutation_authority(self, &authority)?;
        let tx = self.recording_immediate_transaction(&mut c)?;
        let row = exact(&tx, self, lease)?;
        self.require_native_stream_outcome_authority(&authority, &row)?;
        let mut result = match &receipt.outcome {
            CommittedOutcome::Gates { revision, streams } => {
                serde_json::json!({"connection_id":lease.connection,"connection_generation":lease.generation,"stream_revision":revision,"resources_changed":false,"action":lease.gate_payload.as_ref().ok_or_else(conflict)?["action"],"gate_streams":streams})
            }
            CommittedOutcome::Codecs {
                revision,
                bindings,
                resources_changed,
            } => {
                serde_json::json!({"connection_id":lease.connection,"stream_revision":revision,"resources_changed":resources_changed,"codec_bindings":bindings})
            }
            CommittedOutcome::Streams {
                revision,
                resources_changed,
                projection,
                ..
            } => {
                let observed = connect_protocol::native_streams::SelectionObservation {
                    connection_id: lease.connection.clone(),
                    command_type: lease.command,
                    connection_generation: lease.generation,
                    expected_revision: lease.expected_revision,
                    stream_revision: *revision,
                    resources_changed: *resources_changed,
                    stream_bindings: projection.clone(),
                };
                observed.validate()?;
                serde_json::to_value(observed).map_err(|_| Error::storage())?
            }
            CommittedOutcome::Quality { interval_ms } => {
                serde_json::json!({"connection_id":lease.connection,"connection_generation":lease.generation,"stream_revision":lease.expected_revision,"resources_changed":false,"quality_interval_ms":interval_ms})
            }
            CommittedOutcome::Ice { .. } => return Err(conflict()),
            CommittedOutcome::Advertisement { payload } => {
                serde_json::json!({"connection_id":lease.connection,"connection_generation":lease.generation,"stream_revision":lease.expected_revision,"resources_changed":false,"by_participant":payload["by_participant"],"capabilities":payload["capabilities"],"trigger":payload["trigger"],"advertisement_record_id":lease.record})
            }
            CommittedOutcome::Ended => {
                serde_json::json!({"connection_id":lease.connection,"ended":true})
            }
            CommittedOutcome::Queued { message_id } => {
                serde_json::json!({"connection_id":lease.connection,"message_id":message_id,"core_queue_admission":true})
            }
        };
        if lease.command == Command::Reconcile {
            let intent: Intent =
                serde_json::from_str(row.intent.as_deref().ok_or_else(Error::storage)?)
                    .map_err(|_| Error::storage())?;
            result["subscription_record_id"] = intent.payload["subscription_record_id"].clone();
            result["server_reconciliation"] = serde_json::json!(true);
        }
        if row.record.state == OperationState::Completed {
            if row.record.result.as_ref() != Some(&result) {
                return Err(conflict());
            }
        } else {
            if !matches!(
                row.record.state,
                OperationState::Preparing | OperationState::Unknown
            ) {
                return Err(conflict());
            }
            if native_command::get(&tx, &lease.record)?.is_some() {
                let projection = issued_projection(&tx, receipt, &result)?;
                return native_command::commit(
                    self,
                    tx,
                    &lease.record,
                    native_command::Change::Finish {
                        state: OperationState::Completed,
                        effect: Some(lease.effect.clone()),
                        result: Some(result),
                        problem: None,
                    },
                    projection,
                    None,
                    || {
                        if let Some(w) = wait {
                            w.check()?;
                        }
                        Ok(())
                    },
                );
            }
            let changed=tx.execute("UPDATE operation_effects SET state='confirmed' WHERE id=?1 AND state IN ('submitting','unknown')",[&lease.effect]).map_err(|_|Error::storage())?;
            if changed != 1 {
                return Err(conflict());
            }
            // Only advance the matching live original generation. Historical
            // completion after actual retirement must never revive the slot.
            let live:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM current_native_connections c JOIN current_native_lifetimes l ON l.connection_id=c.id WHERE c.id=?1 AND c.generation=?2 AND c.observed_runtime_id=?3 AND c.state IN ('ready','active') AND l.operation_record_id=?4 AND l.retired=0 AND l.runtime_epoch=?3 AND l.generation=c.generation)",params![lease.connection,lease.generation,lease.runtime,lease.parent],|r|r.get(0)).map_err(|_|Error::storage())?;
            if let CommittedOutcome::Streams { revision, .. }
            | CommittedOutcome::Codecs { revision, .. }
            | CommittedOutcome::Gates { revision, .. } = &receipt.outcome
            {
                if live {
                    let changed=tx.execute("UPDATE connections SET readiness_json=json_set(readiness_json,'$.stream_revision',?2) WHERE id=?1 AND connect_observed_stream_v1(id,generation,observed_runtime_id,json_extract(readiness_json,'$.stream_revision'))=?3",params![lease.connection,revision,lease.expected_revision]).map_err(|_|Error::storage())?;
                    if changed != 1 {
                        return Err(conflict());
                    }
                    if let CommittedOutcome::Codecs { bindings, .. } = &receipt.outcome {
                        tx.execute("UPDATE connections SET readiness_json=json_set(readiness_json,'$.codec_bindings',json(?2)) WHERE id=?1",params![lease.connection,serde_json::to_string(bindings).map_err(|_|Error::storage())?]).map_err(|_|Error::storage())?;
                    }
                    if let CommittedOutcome::Gates { .. } = &receipt.outcome {
                        // This is the latest bounded partial observation, not
                        // an unbounded history or a current media grant.
                        tx.execute("UPDATE connections SET readiness_json=json_set(readiness_json,'$.last_gate',json(?2)) WHERE id=?1", params![lease.connection, serde_json::to_string(&result).map_err(|_| Error::storage())?]).map_err(|_| Error::storage())?;
                    }
                }
            }
            if live {
                match &receipt.outcome {
                    CommittedOutcome::Streams {
                        revision,
                        projection,
                        ..
                    } => crate::native_stream_projection::complete(
                        &tx,
                        &lease.connection,
                        lease.generation,
                        lease.expected_revision,
                        *revision,
                        projection.as_deref(),
                    )?,
                    CommittedOutcome::Codecs {
                        revision, bindings, ..
                    } => crate::native_stream_projection::complete(
                        &tx,
                        &lease.connection,
                        lease.generation,
                        lease.expected_revision,
                        *revision,
                        Some(bindings),
                    )?,
                    CommittedOutcome::Gates { revision, streams } => {
                        crate::native_stream_projection::gates(
                            &tx,
                            &lease.connection,
                            lease.generation,
                            lease.expected_revision,
                            *revision,
                            streams,
                        )?
                    }
                    _ => {}
                }
            }
            if let CommittedOutcome::Quality { interval_ms } = &receipt.outcome {
                if live {
                    let changed = tx.execute("UPDATE connections SET readiness_json=json_set(readiness_json,'$.quality_interval_ms',?2) WHERE id=?1 AND connect_observed_stream_v1(id,generation,observed_runtime_id,json_extract(readiness_json,'$.stream_revision'))=?3", params![lease.connection, interval_ms, lease.expected_revision]).map_err(|_|Error::storage())?;
                    if changed != 1 {
                        return Err(conflict());
                    }
                }
            }
            if let CommittedOutcome::Advertisement { payload } = &receipt.outcome {
                if live {
                    let descriptor = serde_json::json!({"by_participant":payload["by_participant"],"capabilities":payload["capabilities"],"trigger":payload["trigger"],"operation_record_id":lease.record});
                    let changed=tx.execute("UPDATE connections SET readiness_json=json_set(readiness_json,'$.advertised_capabilities',json(?2)) WHERE id=?1 AND connect_observed_stream_v1(id,generation,observed_runtime_id,json_extract(readiness_json,'$.stream_revision'))=?3",params![lease.connection,serde_json::to_string(&descriptor).map_err(|_|Error::storage())?,lease.expected_revision]).map_err(|_|Error::storage())?;
                    if changed != 1 {
                        return Err(conflict());
                    }
                }
            }
            let mut row = row;
            if row.record.state == OperationState::Preparing {
                rows::change(&tx, &row, OperationState::Committing, None, self)?;
                row = rows::by_record(&tx, &lease.record)?;
            }
            rows::change(&tx, &row, OperationState::Completed, Some(result), self)?;
            close(&tx, &row)?;
            workers::invalidate(&tx, &lease.record)?;
        }
        if !owner.current() {
            return Err(Error::forbidden());
        }
        let result = rows::by_record(&tx, &lease.record)?.record;
        tx.commit().map_err(|_| Error::storage())?;
        Ok(result)
    }
}

impl Store {
    /// Trusted owned-job boundary: no effect was definitively submitted. This
    /// includes preflight refusal and atomic local cadence/declaration refusal.
    /// Possible IO or an interrupted call must retain uncertainty instead.
    pub fn fail_native_stream_without_effect(
        &self,
        lease: NativeStreamLease,
        problem: Error,
    ) -> Result<OperationRecord> {
        self.record_native_stream_without_effect(&lease.without_effect(problem))
    }
    pub fn record_native_stream_without_effect(
        &self,
        receipt: &NativeStreamNoEffect,
    ) -> Result<OperationRecord> {
        self.record_native_stream_without_effect_waiting(
            receipt,
            &mut crate::NativeRecoveryWait::default(),
        )
    }

    pub fn record_native_stream_without_effect_waiting(
        &self,
        receipt: &NativeStreamNoEffect,
        wake: &mut crate::NativeRecoveryWait,
    ) -> Result<OperationRecord> {
        self.record_without_effect(receipt, None, wake)
    }

    /// Record a refused Data message on its control worker, after the command
    /// readers have left. Like a queue receipt it waits a bounded time for the
    /// other readers: media readers hold the same locks for as long as they
    /// run, so an attempt that does not wait may never find them free.
    pub fn record_native_data_without_effect_with_wait(
        &self,
        receipt: &NativeStreamNoEffect,
        wait: &crate::AuthorityWait,
    ) -> Result<OperationRecord> {
        if receipt.lease.command != Command::Data {
            return Err(conflict());
        }
        self.record_without_effect(
            receipt,
            Some(wait),
            &mut crate::NativeRecoveryWait::default(),
        )
    }

    fn record_without_effect(
        &self,
        receipt: &NativeStreamNoEffect,
        wait: Option<&crate::AuthorityWait>,
        wake: &mut crate::NativeRecoveryWait,
    ) -> Result<OperationRecord> {
        let lease = &receipt.lease;
        if lease.ice_restart.is_some() {
            return ice::settle(self, lease, None, false, None);
        }
        let problem = &receipt.problem;
        let owner = self.require_runtime_owner()?;
        let authority = self.native_stream_outcome_authority(lease, wait, Some(wake))?;
        let mut c = wake.signal_sql(self)?;
        if let Some(wait) = wait {
            wait.check()?;
        }
        c.bind_available_mutation_authority(self, &authority)?;
        let tx = self.recording_immediate_transaction(&mut c)?;
        let row = exact(&tx, self, lease)?;
        self.require_native_stream_outcome_authority(&authority, &row)?;
        if lease.command == Command::Dtmf {
            let frozen: bool = tx
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM native_dtmf_sources WHERE operation_record_id=?1)",
                    [&lease.record],
                    |r| r.get(0),
                )
                .map_err(|_| Error::storage())?;
            if frozen {
                return Err(conflict());
            }
        }
        if row.record.state == OperationState::Failed
            && row.record.problem.as_ref()
                == Some(&serde_json::to_value(problem).map_err(|_| Error::storage())?)
        {
            if !owner.current() {
                return Err(Error::forbidden());
            }
            return Ok(row.record);
        }
        if !matches!(
            row.record.state,
            OperationState::Preparing | OperationState::Unknown
        ) {
            return Err(conflict());
        }
        if native_command::get(&tx, &lease.record)?.is_some() {
            return native_command::commit(
                self,
                tx,
                &lease.record,
                native_command::Change::Finish {
                    state: OperationState::Failed,
                    effect: Some(lease.effect.clone()),
                    result: None,
                    problem: Some(serde_json::to_value(problem).map_err(|_| Error::storage())?),
                },
                None,
                None,
                || Ok(()),
            );
        }
        tx.execute("UPDATE operation_effects SET state='failed' WHERE id=?1 AND state IN ('submitting','unknown')",[&lease.effect]).map_err(|_|Error::storage())?;
        fail_before_effect(&tx, &row, problem, self)?;
        workers::invalidate(&tx, &lease.record)?;
        if !owner.current() {
            return Err(Error::forbidden());
        }
        let result = rows::by_record(&tx, &lease.record)?.record;
        tx.commit().map_err(|_| Error::storage())?;
        Ok(result)
    }
}

impl Store {
    /// Await queue space only for a captured original result. An accepted
    /// append is never resubmitted on a missing commit acknowledgement.
    async fn settle_ice_receipt(
        &self,
        lease: &NativeStreamLease,
        generation: Option<u64>,
        uncertain: bool,
    ) -> Result<OperationRecord> {
        if lease.ice_restart.is_none() {
            return Err(Error::forbidden());
        }
        let writer = witness::writer(self)?;
        let slot = writer
            .wait_for_queue_space()
            .await
            .map_err(|_| Error::storage())?;
        ice::settle(self, lease, generation, uncertain, Some(slot))
    }
    pub async fn settle_ice_success(
        &self,
        receipt: &NativeStreamCommitted,
    ) -> Result<OperationRecord> {
        let CommittedOutcome::Ice { generation } = &receipt.outcome else {
            return Err(Error::forbidden());
        };
        self.settle_ice_receipt(&receipt.lease, Some(*generation), false)
            .await
    }
    pub async fn settle_ice_refusal(
        &self,
        receipt: &NativeStreamNoEffect,
    ) -> Result<OperationRecord> {
        self.settle_ice_receipt(&receipt.lease, None, false).await
    }
    pub async fn settle_ice_uncertain(&self, lease: &NativeStreamLease) -> Result<OperationRecord> {
        self.settle_ice_receipt(lease, None, true).await
    }
}

/// Fold the effect into the exact live receiver, or record only its history
/// when it no longer owns a route. Never infer a successful media publication.
fn issued_projection(
    c: &Connection,
    receipt: &NativeStreamCommitted,
    result: &serde_json::Value,
) -> Result<Option<native_command::Media>> {
    let lease = &receipt.lease;
    if matches!(
        receipt.outcome,
        CommittedOutcome::Ended | CommittedOutcome::Queued { .. }
    ) {
        return Ok(None);
    }
    let Some(mut media) = native_command::capture(c, &lease.connection)? else {
        return Ok(None);
    };
    if media.parent != lease.parent
        || media.generation != lease.generation
        || media.runtime.as_ref() != Some(&lease.runtime)
        || !matches!(media.state.as_str(), "ready" | "active")
    {
        return Ok(None);
    }
    media.audience.clear();
    let ready = media.readiness.as_mut().ok_or_else(conflict)?;
    let base = ready["stream_revision"].as_u64().ok_or_else(conflict)?;
    let revision = crate::runtime_membership::topology::attempts::media::revision(
        c,
        &lease.connection,
        lease.generation,
        &lease.runtime,
        base,
    )?;
    if revision != lease.expected_revision {
        return Err(conflict());
    }
    let projected = crate::native_stream_projection::projected(c, &lease.connection)?;
    let previous = projected
        .as_ref()
        .filter(|(generation, version, available, _)| {
            *generation == lease.generation && *version == revision && *available
        })
        .map(|(_, _, _, raw)| {
            serde_json::from_str::<serde_json::Value>(raw).map_err(|_| Error::storage())
        })
        .transpose()?;
    ready["stream_revision"] = revision.into();
    media.snapshot = previous;
    match &receipt.outcome {
        CommittedOutcome::Streams {
            revision: next,
            projection,
            ..
        } => {
            ready["stream_revision"] = (*next).into();
            if let Some(bindings) = projection {
                let mut snapshot = media
                    .snapshot
                    .take()
                    .unwrap_or_else(|| serde_json::json!({}));
                crate::native_stream_projection::replace(
                    &mut snapshot,
                    lease.generation,
                    Some(revision),
                    *next,
                    bindings,
                )?;
                media.snapshot = Some(snapshot);
            } else {
                media.snapshot = None;
            }
        }
        CommittedOutcome::Codecs {
            revision: next,
            bindings,
            ..
        } => {
            ready["stream_revision"] = (*next).into();
            ready["codec_bindings"] =
                serde_json::to_value(bindings).map_err(|_| Error::storage())?;
            let mut snapshot = media
                .snapshot
                .take()
                .unwrap_or_else(|| serde_json::json!({}));
            crate::native_stream_projection::replace(
                &mut snapshot,
                lease.generation,
                Some(revision),
                *next,
                bindings,
            )?;
            media.snapshot = Some(snapshot);
        }
        CommittedOutcome::Gates {
            revision: next,
            streams,
        } => {
            ready["stream_revision"] = (*next).into();
            ready["last_gate"] = result.clone();
            if let Some(snapshot) = media.snapshot.as_mut() {
                crate::native_stream_projection::advance_gates(
                    snapshot,
                    lease.generation,
                    *next,
                    streams,
                )?;
            }
        }
        CommittedOutcome::Quality { interval_ms } => {
            ready["quality_interval_ms"] = (*interval_ms).into()
        }
        CommittedOutcome::Advertisement { payload } => {
            ready["advertised_capabilities"] = serde_json::json!({"by_participant":payload["by_participant"],"capabilities":payload["capabilities"],"trigger":payload["trigger"],"operation_record_id":lease.record});
        }
        _ => return Err(conflict()),
    }
    Ok(Some(media))
}
