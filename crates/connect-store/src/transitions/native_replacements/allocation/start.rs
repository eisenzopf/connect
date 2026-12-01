//! Once-only native media start and fresh provisional replacement resource reads.
//! A resource fact is not duplex readiness, endpoint confirmation or movement.
use super::*;
mod audience;
mod metadata;
pub use audience::NativeReplacementAudienceCapture;
mod commit;
pub(in crate::transitions::native_replacements) use commit::NativeReplacementNotSubmittedLineage;
mod phase;
mod projection;
mod receiver_epoch;
mod webrtc;
use crate::{AuthorityGuardSet, AuthorityScope, PeerConnectionProjection};
pub use commit::{
    NativeReplacementCommitAdmission, NativeReplacementCommitAttempt,
    NativeReplacementCommitNotSubmitted, NativeReplacementCommitPreparation,
    NativeReplacementCommitUncertain, NativeReplacementCommitted,
};
pub use phase::{
    NativeReplacementMediaAttempt, NativeReplacementMediaCapture, NativeReplacementMediaPhase,
};
pub use webrtc::NativeReplacementStartOrigin;

pub struct NativeReplacementStartRead {
    source: NativeReplacementPreparationRead,
    target: PeerConnectionProjection,
    descriptor: serde_json::Value,
}
impl NativeReplacementStartRead {
    pub fn current(&self) -> bool {
        self.source.current()
    }
    pub fn expires_at(&self) -> i64 {
        self.source.expires_at()
    }
    /// A fresh pre-begin read cannot renew the original physical control cap.
    pub fn limit(&mut self, expires_at: i64) -> Result<()> {
        self.source.limit(expires_at)
    }
    pub fn source(&self) -> &NativeReplacementPreparationRead {
        &self.source
    }
    pub fn target(&self) -> &PeerConnectionProjection {
        &self.target
    }
}
pub struct NativeReplacementStartAttempt {
    allocated: Arc<NativeReplacementAllocated>,
    request: crate::PeerAuthorityRequest,
    attempt: String,
    effect: String,
    target: String,
    expected: serde_json::Value,
}
/// Captured failure after possible local native resource IO. This grants no IO.
pub struct NativeReplacementStartUncertain {
    attempt: NativeReplacementStartAttempt,
}
pub struct NativeReplacementStarted {
    attempt: NativeReplacementStartAttempt,
    observation: String,
}
/// Immutable captured provenance only. Each resource use needs a fresh reader.
pub struct NativeReplacementMediaOrigin {
    started: Arc<NativeReplacementStarted>,
    metadata: metadata::Metadata,
}
pub struct NativeReplacementMediaRead {
    source: NativeReplacementPreparationRead,
    target: PeerConnectionProjection,
    pub(super) interval: Arc<AuthorityGuardSet>,
}
impl NativeReplacementMediaRead {
    pub(crate) fn preparation_interval(&self) -> &Arc<crate::AuthorityGuardSet> {
        &self.interval
    }
    pub fn current(&self) -> bool {
        self.source.current()
    }
    pub fn source(&self) -> &NativeReplacementPreparationRead {
        &self.source
    }
    pub fn target(&self) -> &PeerConnectionProjection {
        &self.target
    }
}
redacted!(
    NativeReplacementStartRead,
    NativeReplacementStartAttempt,
    NativeReplacementStartUncertain,
    NativeReplacementStarted,
    NativeReplacementMediaOrigin,
    NativeReplacementMediaRead
);
impl NativeReplacementStartAttempt {
    pub fn uncertain(self) -> NativeReplacementStartUncertain {
        NativeReplacementStartUncertain { attempt: self }
    }
    pub fn expected_resources(&self) -> &serde_json::Value {
        &self.expected
    }
    pub fn started(self, observation: serde_json::Value) -> Result<NativeReplacementStarted> {
        if observation != self.expected {
            return Err(conflict());
        }
        Ok(NativeReplacementStarted {
            observation: crate::provisioning::canonical_json(&observation)?,
            attempt: self,
        })
    }
}
fn allocated_current(
    store: &Store,
    c: &Connection,
    allocated: &NativeReplacementAllocated,
) -> Result<serde_json::Value> {
    allocated_current_with_packet_context(store, c, allocated, None)
}
fn allocated_current_with_packet_context(
    store: &Store,
    c: &Connection,
    allocated: &NativeReplacementAllocated,
    captured: Option<&crate::NativeReplacementContext>,
) -> Result<serde_json::Value> {
    let a = &allocated.attempt;
    let prepared = &a.prepared;
    let saved = current_prepared_with_packet_context(store, c, prepared, captured)?;
    require_confirmed_allocation(c, allocated)?;
    Ok(saved)
}
fn same_target(
    allocated: &NativeReplacementAllocated,
    descriptor: &serde_json::Value,
) -> Result<()> {
    let original: serde_json::Value =
        serde_json::from_str(&allocated.attempt.target).map_err(|_| Error::storage())?;
    let mut normalized = descriptor.clone();
    normalized["intent"]["offer"]["replacement_preparation"]["profile"] =
        serde_json::json!("connect-replacement-preparation-v1");
    if normalized != original {
        return Err(conflict());
    }
    Ok(())
}
fn projection(
    read: &NativeReplacementPreparationRead,
    member: connect_protocol::membership::MemberView,
    saved: &serde_json::Value,
    descriptor: &serde_json::Value,
) -> Result<PeerConnectionProjection> {
    let original = read.source();
    projection_from_facts(
        read.context(),
        original.session(),
        original.accepted_capabilities(),
        member,
        saved,
        descriptor,
    )
}
fn projection_from_facts(
    ctx: &crate::NativeReplacementContext,
    original_session: &crate::PeerSessionProjection,
    accepted: &serde_json::Value,
    member: connect_protocol::membership::MemberView,
    saved: &serde_json::Value,
    descriptor: &serde_json::Value,
) -> Result<PeerConnectionProjection> {
    let mut session = original_session.clone();
    session.actor = member;
    Ok(PeerConnectionProjection {
        session,
        connection: connect_protocol::connection_control::PreparedConnection {
            connection_id: saved["candidate_connection_id"]
                .as_str()
                .ok_or_else(invalid)?
                .into(),
            conversation_id: ctx.conversation_id.clone(),
            session_id: ctx.session_id.clone(),
            participant_id: ctx.participant_id.clone(),
            membership_epoch: ctx.membership_epoch,
            endpoint_id: ctx.target_endpoint_id.clone(),
            generation: saved["generation"].as_u64().ok_or_else(invalid)?,
            revision: 0,
            state: "preparing".into(),
        },
        runtime_connection_id: saved["candidate_runtime_id"]
            .as_str()
            .ok_or_else(invalid)?
            .into(),
        device_id: ctx.target_device_id.clone(),
        endpoint_address: ctx.target_address.clone(),
        endpoint_transport: ctx.target_transport.clone(),
        endpoint_capabilities: ctx
            .target_capabilities
            .iter()
            .filter(|v| matches!(v.as_str(), "audio" | "video" | "data"))
            .cloned()
            .collect(),
        accepted_capabilities: accepted.clone(),
        presence_role: ctx.role.clone(),
        offer: descriptor["intent"]["offer"].clone(),
        private_consultation: None,
        handoff_preparation: false,
        publication_suspended: true,
    })
}
impl Store {
    /// No effect. Safe to retry transient contention before a once-only start.
    pub fn native_replacement_start_read_with_peer(
        &self,
        allocated: &Arc<NativeReplacementAllocated>,
        credential: &str,
        proof: &PeerAuthorityGuard,
    ) -> Result<NativeReplacementStartRead> {
        let c = self.try_connection()?;
        self.native_replacement_start_read_in(&c, allocated, credential, proof)
    }
    /// Effect-free original planning read. Wait only for primary SQL admission;
    /// never retry a SQL statement, current-policy refusal or any start effect.
    pub fn native_replacement_start_read_with_peer_wait(
        &self,
        allocated: &Arc<NativeReplacementAllocated>,
        credential: &str,
        proof: &PeerAuthorityGuard,
        wait: &crate::AuthorityWait,
    ) -> Result<NativeReplacementStartRead> {
        if !proof.current() {
            return Err(Error::forbidden());
        }
        let wait = wait.bounded(std::time::Duration::from_secs(
            (proof.expires_at() - crate::now()).max(0) as u64,
        ));
        let c = self.try_connection_with_wait(&wait)?;
        let read = self.native_replacement_start_read_in(&c, allocated, credential, proof)?;
        wait.check()?;
        if !proof.current() || !read.current() {
            return Err(Error::forbidden());
        }
        Ok(read)
    }
    fn native_replacement_start_read_in(
        &self,
        c: &Connection,
        allocated: &Arc<NativeReplacementAllocated>,
        credential: &str,
        proof: &PeerAuthorityGuard,
    ) -> Result<NativeReplacementStartRead> {
        if !proof.current() {
            return Err(Error::forbidden());
        }
        let saved = allocated_current(self, c, allocated)?;
        let (member, descriptor) = target_facts_for_profile(
            self,
            c,
            &allocated.attempt.prepared,
            credential,
            proof,
            &saved,
            "connect-replacement-media-v1",
        )?;
        same_target(allocated, &descriptor)?;
        // Resolve both target and source using the SAME admitted SQL owner.
        let source = allocated.attempt.prepared.selection.read_with_connection(
            self,
            c,
            Store::peer_scopes(proof).clone(),
            proof.expires_at(),
        )?;
        let target = projection(&source, member, &saved, &descriptor)?;
        Ok(NativeReplacementStartRead {
            source,
            target,
            descriptor,
        })
    }
    pub fn begin_native_replacement_start_with_read(
        &self,
        allocated: Arc<NativeReplacementAllocated>,
        credential: &str,
        proof: &PeerAuthorityGuard,
        read: NativeReplacementStartRead,
    ) -> Result<(
        NativeReplacementStartAttempt,
        NativeReplacementStartRead,
        Arc<NativeReplacementStartOrigin>,
    )> {
        self.try_begin_native_replacement_start_with_read(allocated, credential, proof, read)?
            .ok_or_else(|| Error::new("authority-busy", "Current state is busy"))
    }
    /// None proves the primary SQL mutex was not acquired: no transaction,
    /// reservation or effect was entered. Only that typed result can repeat.
    /// Every error after SQL admission remains an original uncertain/refused
    /// outcome; callers must never infer retry safety from its string code.
    pub fn try_begin_native_replacement_start_with_read(
        &self,
        allocated: Arc<NativeReplacementAllocated>,
        credential: &str,
        proof: &PeerAuthorityGuard,
        read: NativeReplacementStartRead,
    ) -> Result<
        Option<(
            NativeReplacementStartAttempt,
            NativeReplacementStartRead,
            Arc<NativeReplacementStartOrigin>,
        )>,
    > {
        let prepared = &allocated.attempt.prepared;
        if !read.current() || read.source.selection().origin.record != prepared.record {
            return Err(Error::forbidden());
        }
        let mut c = match self.try_connection() {
            Ok(c) => c,
            Err(error) if error.code == "authority-busy" => return Ok(None),
            Err(error) => return Err(error),
        };
        c.bind_available_mutation_authority(self, Self::peer_scopes(proof))?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        let required = self.native_replacement_resource_begin_scopes(&tx, &prepared.record)?;
        if !self.authority_covers(Self::peer_scopes(proof), &required) {
            return Err(Error::forbidden());
        }
        let saved = allocated_current(self, &tx, &allocated)?;
        let (member, descriptor) = target_facts_for_profile(
            self,
            &tx,
            prepared,
            credential,
            proof,
            &saved,
            "connect-replacement-media-v1",
        )?;
        same_target(&allocated, &descriptor)?;
        if descriptor != read.descriptor
            || projection(&read.source, member, &saved, &descriptor)?.connection
                != read.target.connection
        {
            return Err(conflict());
        }
        let exists:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM native_replacement_steps WHERE operation_record_id=?1 AND phase='start')",[&prepared.record],|r|r.get(0)).map_err(|_|Error::storage())?;
        if exists {
            return Err(Error::new(
                "reconciliation-required",
                "Replacement media start was already attempted",
            ));
        }
        let attempt = format!("nrs_{}", uuid::Uuid::new_v4());
        let effect = format!("nre_{}", uuid::Uuid::new_v4());
        let target = crate::provisioning::canonical_json(&descriptor)?;
        let streams = descriptor["intent"]["offer"]["streams_offered"]
            .as_array()
            .ok_or_else(invalid)?
            .iter()
            .map(|v| v["id"].clone())
            .collect::<Vec<_>>();
        let expected = serde_json::json!({"candidate":saved["candidate_runtime_id"],"generation":saved["generation"],"stream_revision":2,"streams":streams,"resources_prepared":true,"prepared_muted":true,"media_ready":false});
        let (_, _, mutation) = self.native_replacement_bookkeeping_scopes(&tx, &prepared.record)?;
        let permit = if self.authority_covers(Self::peer_scopes(proof), &mutation) {
            None
        } else {
            Some(
                self.authority_writer_boundary
                    .native_resource_begin_ledger(
                        self,
                        &tx,
                        proof,
                        read.source(),
                        crate::authority_writer_boundary::phase_ledger::Key {
                            record: prepared.record.clone(),
                            phase: "start",
                            attempt: attempt.clone(),
                            effect: effect.clone(),
                            expected: target.clone(),
                            runtime: prepared.runtime.clone(),
                            reservation: prepared.reservation.clone(),
                            digest: prepared.hash.clone(),
                            stage: crate::authority_writer_boundary::phase_ledger::Stage::Begin,
                        },
                        &target,
                    )?,
            )
        };
        tx.execute("INSERT INTO operation_effects(id,operation_record_id,provider,correlation_key,idempotency_mode,state,observation_json) VALUES(?1,?2,'native-replacement-start',?1,'none','prepared',?3)",params![effect,prepared.record,target]).map_err(|_|Error::storage())?;
        tx.execute("INSERT INTO native_replacement_steps(operation_record_id,phase,attempt_id,effect_id) VALUES(?1,'start',?2,?3)",params![prepared.record,attempt,effect]).map_err(|_|Error::storage())?;
        tx.execute("UPDATE native_replacement_steps SET started=1 WHERE operation_record_id=?1 AND phase='start'",[&prepared.record]).map_err(|_|Error::storage())?;
        tx.execute("UPDATE operation_effects SET state='submitting',attempt=1,submission_generation=1 WHERE id=?1",[&effect]).map_err(|_|Error::storage())?;
        native_handoffs::touch(&tx, &prepared.record, self)?;
        if !read.current() || !proof.current() {
            return Err(Error::forbidden());
        }
        let attempt = NativeReplacementStartAttempt {
            allocated,
            request: proof.request.clone(),
            attempt,
            effect,
            target,
            expected,
        };
        // Any attribution/current-validation failure rolls back this begin too;
        // no committed once-only attempt is lost behind a second SQL admission.
        let origin = webrtc::start_origin(self, &tx, &attempt, &read)?;
        drop(permit);
        tx.commit().map_err(|_| Error::storage())?;
        Ok(Some((attempt, read, origin)))
    }
    pub fn record_native_replacement_started_with_peer(
        &self,
        captured: &NativeReplacementStarted,
        proof: &PeerAuthorityGuard,
    ) -> Result<OperationRecord> {
        self.record_replacement_start(
            &captured.attempt,
            Some(&captured.observation),
            Some(Self::peer_scopes(proof)),
        )
    }
    pub fn record_native_replacement_started(
        &self,
        captured: &NativeReplacementStarted,
    ) -> Result<OperationRecord> {
        self.record_replacement_start(&captured.attempt, Some(&captured.observation), None)
    }
    pub fn native_replacement_start_uncertain_with_peer(
        &self,
        uncertain: &NativeReplacementStartUncertain,
        proof: &PeerAuthorityGuard,
    ) -> Result<()> {
        self.record_replacement_start(&uncertain.attempt, None, Some(Self::peer_scopes(proof)))
            .map(|_| ())
    }
    pub fn native_replacement_start_uncertain(
        &self,
        uncertain: &NativeReplacementStartUncertain,
    ) -> Result<()> {
        self.record_replacement_start(&uncertain.attempt, None, None)
            .map(|_| ())
    }
    fn record_replacement_start(
        &self,
        attempt: &NativeReplacementStartAttempt,
        observation: Option<&str>,
        interval: Option<&Arc<AuthorityGuardSet>>,
    ) -> Result<OperationRecord> {
        let prepared = &attempt.allocated.attempt.prepared;
        local_owner(self, &prepared.owner, &prepared.runtime)?;
        if let Some(observation) = observation {
            let capture = PositiveResourceCapture {
                prepared,
                phase: "start",
                attempt: &attempt.attempt,
                effect: &attempt.effect,
                target: &attempt.target,
                observation,
            };
            if let Some(record) = self.try_record_positive_native_resource(capture, interval)? {
                return Ok(record);
            }
        }
        let held = self.stable_authority_with(
            interval,
            &crate::AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT),
            || {
                let c = self.try_connection()?;
                self.native_replacement_bookkeeping_scopes(&c, &prepared.record)
                    .map(|(_, _, scopes)| scopes)
            },
        )?;
        let mut c = self.try_connection()?;
        c.bind_available_mutation_authority(self, &held)?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        let row = rows::by_record(&tx, &prepared.record)?;
        admission::require_row(self, &held, &row)?;
        let (_, _, required) = self.native_replacement_bookkeeping_scopes(&tx, &prepared.record)?;
        if !self.authority_covers(&held, &required) {
            return Err(Error::forbidden());
        }
        let old:Option<Option<String>>=tx.query_row("SELECT s.observation_json FROM native_replacements n JOIN native_replacement_steps s ON s.operation_record_id=n.operation_record_id AND s.phase='start' JOIN operation_effects e ON e.id=s.effect_id WHERE n.operation_record_id=?1 AND n.runtime_epoch=?2 AND n.reservation_id=?3 AND n.plan_digest=?4 AND s.attempt_id=?5 AND s.effect_id=?6 AND s.started=1 AND e.observation_json=?7",params![prepared.record,prepared.runtime,prepared.reservation,prepared.hash,attempt.attempt,attempt.effect,attempt.target],|r|r.get(0)).optional().map_err(|_|Error::storage())?;
        let old = old.ok_or_else(Error::forbidden)?;
        if let Some(observation) = observation {
            if let Some(old) = old {
                if old != observation {
                    return Err(conflict());
                }
                return Ok(row.record);
            }
            if !matches!(
                row.record.state,
                OperationState::Preparing | OperationState::Unknown
            ) {
                return Err(conflict());
            }
            tx.execute("UPDATE native_replacement_steps SET observation_json=?2 WHERE operation_record_id=?1 AND phase='start'",params![prepared.record,observation]).map_err(|_|Error::storage())?;
            tx.execute("UPDATE operation_effects SET state='confirmed' WHERE id=?1 AND state IN ('submitting','unknown')",[&attempt.effect]).map_err(|_|Error::storage())?;
        } else {
            if old.is_some() {
                return Err(conflict());
            }
            let recorded: bool = tx
                .query_row(
                    "SELECT state='unknown' FROM operation_effects WHERE id=?1",
                    [&attempt.effect],
                    |r| r.get(0),
                )
                .map_err(|_| Error::storage())?;
            if recorded {
                return Ok(row.record);
            }
            tx.execute(
                "UPDATE operation_effects SET state='unknown' WHERE id=?1 AND state='submitting'",
                [&attempt.effect],
            )
            .map_err(|_| Error::storage())?;
            tx.execute(
                "UPDATE operations SET state='unknown' WHERE record_id=?1 AND state='preparing'",
                [&prepared.record],
            )
            .map_err(|_| Error::storage())?;
            workers::invalidate(&tx, &prepared.record)?;
        }
        native_handoffs::touch(&tx, &prepared.record, self)?;
        let result = rows::by_record(&tx, &prepared.record)?.record;
        tx.commit().map_err(|_| Error::storage())?;
        Ok(result)
    }
    pub fn native_replacement_media_origin(
        &self,
        started: Arc<NativeReplacementStarted>,
    ) -> Result<Arc<NativeReplacementMediaOrigin>> {
        let metadata = metadata::Metadata::new(&started);
        let origin = Arc::new(NativeReplacementMediaOrigin { started, metadata });
        let c = self.try_connection()?;
        media_facts(self, &c, &origin)?;
        drop(c);
        Ok(origin)
    }
    pub fn try_native_replacement_media_read(
        &self,
        origin: &NativeReplacementMediaOrigin,
    ) -> Result<NativeReplacementMediaRead> {
        self.replacement_media_read(origin, false)
    }

    /// Current eligibility for receiver-epoch metadata during this exact private
    /// preparation. No public Ready, ordinary origin, or media route is granted.
    /// The Service must additionally bind a genuine receiver StreamEpoch to the
    /// actual Core preroll/source/stream incarnation and original writer.
    pub fn try_native_replacement_receiver_epoch_read(
        &self,
        origin: &NativeReplacementMediaOrigin,
    ) -> Result<NativeReplacementMediaRead> {
        self.replacement_media_read(origin, true)
    }

    fn replacement_media_read(
        &self,
        origin: &NativeReplacementMediaOrigin,
        receiver_epoch: bool,
    ) -> Result<NativeReplacementMediaRead> {
        if matches!(
            origin
                .started
                .attempt
                .allocated
                .attempt
                .prepared
                .selection
                .source(),
            crate::NativeReplacementSourceOrigin::Native(_)
        ) {
            return metadata::media(self, origin, receiver_epoch);
        }
        // Decoder input/output must not race command/status SQL custody. Use
        // the same independently observed, version-sealed current admission as
        // ordinary packets, then build every source/retained/target fact under
        // that one complete interval without admitting another reader.
        let descriptor: serde_json::Value =
            serde_json::from_str(&origin.started.attempt.target).map_err(|_| Error::storage())?;
        self.try_current_packet_projection(
            |c| {
                let (member, saved, scopes, expires) = media_facts(self, c, origin)?;
                if receiver_epoch {
                    receiver_epoch::require_current(c, origin, &saved)?;
                }
                Ok(((member, saved), scopes, expires))
            },
            |c, (member, saved), held, expires| {
                let source = origin
                    .started
                    .attempt
                    .allocated
                    .attempt
                    .prepared
                    .selection
                    .read_with_connection(self, c, held.clone(), expires)?;
                let target = projection(&source, member.clone(), saved, &descriptor)?;
                Ok(NativeReplacementMediaRead {
                    source,
                    target,
                    interval: held,
                })
            },
        )
    }
}
pub(super) fn media_facts(
    store: &Store,
    c: &Connection,
    origin: &NativeReplacementMediaOrigin,
) -> Result<(
    connect_protocol::membership::MemberView,
    serde_json::Value,
    Vec<AuthorityScope>,
    i64,
)> {
    media_facts_with_packet_capture(store, c, origin, None)
}

// Private to this module. Some is supplied only inside an exact-version native
// packet capture callback; generic start/control callers retain their
// existing independent context and scope resolution with None.
fn media_facts_with_packet_capture(
    store: &Store,
    c: &Connection,
    origin: &NativeReplacementMediaOrigin,
    captured: Option<(&crate::NativeReplacementContext, &[AuthorityScope])>,
) -> Result<(
    connect_protocol::membership::MemberView,
    serde_json::Value,
    Vec<AuthorityScope>,
    i64,
)> {
    let start = &origin.started.attempt;
    let prepared = &start.allocated.attempt.prepared;
    let saved = allocated_current_with_packet_context(
        store,
        c,
        &start.allocated,
        captured.map(|(context, _)| context),
    )?;
    let exact:bool=c.query_row("SELECT EXISTS(SELECT 1 FROM native_replacement_steps s JOIN operation_effects e ON e.id=s.effect_id AND e.state='confirmed' WHERE s.operation_record_id=?1 AND s.phase='start' AND s.attempt_id=?2 AND s.effect_id=?3 AND s.started=1 AND s.observation_json=?4 AND e.observation_json=?5)",params![prepared.record,start.attempt,start.effect,origin.started.observation,start.target],|r|r.get(0)).map_err(|_|Error::storage())?;
    if !exact {
        return Err(Error::forbidden());
    }
    let (meta, key, mut scopes, expiry) = crate::peer_authority::checked(store, c, &start.request)?;
    let descriptor: serde_json::Value =
        serde_json::from_str(&start.target).map_err(|_| Error::storage())?;
    if descriptor["credential_id"] != meta.actor.credential_id
        || descriptor["key_id"] != start.request.key_id
        || descriptor["public_key"] != serde_json::json!(key.public_key)
        || descriptor["device_id"] != key.device_id
    {
        return Err(Error::forbidden());
    }
    let context = match captured {
        Some((context, _)) => context.clone(),
        None => prepared.selection.context(store, c)?,
    };
    let member =
        crate::audience::member(c, &meta.actor.identity_id, &context.conversation_id, true)?;
    if member.participant_id != context.participant_id
        || member.membership_epoch != context.membership_epoch
    {
        return Err(Error::forbidden());
    }
    scopes.extend(match captured {
        Some((_, scopes)) => scopes.to_vec(),
        None => prepared.selection.scopes(store, c, false)?,
    });
    Ok((member, saved, AuthorityScope::merged(&scopes)?, expiry))
}

impl Store {
    pub fn replay_native_replacement_start_with_peer(
        &self,
        captured: &NativeReplacementStarted,
        credential: &str,
        proof: &PeerAuthorityGuard,
    ) -> Result<OperationRecord> {
        let a = &captured.attempt;
        let p = &a.allocated.attempt.prepared;
        local_owner(self, &p.owner, &p.runtime)?;
        let c = self.try_connection()?;
        self.require_peer_source(&c, proof, credential)?;
        actor_from_connection(&c, credential)?.require("connection.offer")?;
        let PeerCommand::NativeConnectionOffer(intent) = &proof.request.command else {
            return Err(Error::forbidden());
        };
        let frozen: serde_json::Value =
            serde_json::from_str(&a.target).map_err(|_| Error::storage())?;
        if frozen["intent"] != serde_json::to_value(intent).map_err(|_| Error::storage())?
            || frozen["credential_id"] != credential
            || frozen["key_id"] != proof.key_id()
            || frozen["device_id"] != proof.key.device_id
            || frozen["public_key"] != serde_json::json!(proof.key.public_key)
        {
            return Err(conflict());
        }
        let row = rows::by_record(&c, &p.record)?;
        admission::require_row(self, Self::peer_scopes(proof), &row)?;
        let mut record = row.record;
        record.result = None;
        record.problem = None;
        record.effects.clear();
        Ok(record)
    }
    pub fn record_native_replacement_started_candidate_stopped(
        &self,
        captured: &NativeReplacementStarted,
        absent: &dyn super::super::super::native_offers::NativeOfferRuntimeObservation,
    ) -> Result<OperationRecord> {
        self.replacement_start_stopped(&captured.attempt, Some(&captured.observation), absent)
    }
    /// Only actual absence of this exact owned local native incarnation can
    /// settle uncertain resource preparation. No callback/provider IO is undone.
    pub fn record_native_replacement_uncertain_start_stopped(
        &self,
        uncertain: &NativeReplacementStartUncertain,
        absent: &dyn super::super::super::native_offers::NativeOfferRuntimeObservation,
    ) -> Result<OperationRecord> {
        self.replacement_start_stopped(&uncertain.attempt, None, absent)
    }
    fn replacement_start_stopped(
        &self,
        a: &NativeReplacementStartAttempt,
        observation: Option<&str>,
        absent: &dyn super::super::super::native_offers::NativeOfferRuntimeObservation,
    ) -> Result<OperationRecord> {
        let allocated = &a.allocated.attempt;
        let p = &allocated.prepared;
        local_owner(self, &p.owner, &p.runtime)?;
        let expected = absent.observe()?;
        let super::super::super::native_offers::NativeOfferObservation::Retired {
            runtime_connection_id,
            generation,
        } = &expected
        else {
            return Err(Error::forbidden());
        };
        if serde_json::json!(runtime_connection_id) != a.expected["candidate"]
            || serde_json::json!(generation) != a.expected["generation"]
        {
            return Err(Error::forbidden());
        }
        {
            let (held, mut c) = self.try_replacement_capture_projection(None, |c| {
                let row = rows::by_record(c, &p.record)?;
                let cid = row
                    .record
                    .conversation_id
                    .as_deref()
                    .ok_or_else(Error::forbidden)?;
                let mut scopes = crate::authority_admission::conversation_scopes(
                    c,
                    cid,
                    crate::AuthorityMode::Read,
                )?;
                scopes.extend([
                    AuthorityScope::identity(&row.owner, crate::AuthorityMode::Read)?,
                    AuthorityScope::record(&p.record, crate::AuthorityMode::Write)?,
                ]);
                AuthorityScope::merged(&scopes)
            })?;
            if let Some(result) =
                self.replacement_start_stopped_in(&mut c, &held, a, observation, true)?
            {
                return Ok(result);
            }
        }
        // The physical observation reads adapter state. Keep it outside
        // SQLite and the original authority wait.
        if absent.observe()? != expected {
            return Err(Error::forbidden());
        }
        let held = self.stable_authority(
            &crate::AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT),
            || {
                let c = self.connection()?;
                let row = rows::by_record(&c, &p.record)?;
                let mut scopes = admission::mutation_row_scopes(&row)?;
                scopes.extend(self.native_replacement_bookkeeping_scopes(&c, &p.record)?.2);
                AuthorityScope::merged(&scopes)
            },
        )?;
        let mut c = self.connection_with_authority(&held)?;
        self.replacement_start_stopped_in(&mut c, &held, a, observation, false)?
            .ok_or_else(Error::forbidden)
    }

    fn replacement_start_stopped_in(
        &self,
        c: &mut Connection,
        held: &Arc<AuthorityGuardSet>,
        a: &NativeReplacementStartAttempt,
        observation: Option<&str>,
        scoped: bool,
    ) -> Result<Option<OperationRecord>> {
        use crate::authority_writer_boundary::phase_ledger::{
            scoped::stopped_candidate::{outcome, Compensation, StoppedCandidate},
            Key, Stage,
        };
        let allocated = &a.allocated.attempt;
        let p = &allocated.prepared;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        let row = rows::by_record(&tx, &p.record)?;
        admission::require_row(self, held, &row)?;
        if !scoped {
            let (_, _, scopes) = self.native_replacement_bookkeeping_scopes(&tx, &p.record)?;
            if !self.authority_covers(held, &scopes) {
                return Err(Error::new(
                    "authority-busy",
                    "Replacement cleanup authority changed",
                ));
            }
        }
        let exact:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM native_replacements n JOIN native_replacement_steps s ON s.operation_record_id=n.operation_record_id AND s.phase='start' JOIN operation_effects e ON e.id=s.effect_id WHERE n.operation_record_id=?1 AND n.runtime_epoch=?2 AND n.reservation_id=?3 AND n.plan_digest=?4 AND s.attempt_id=?5 AND s.effect_id=?6 AND s.observation_json IS ?7 AND e.observation_json=?8 AND s.started=1 AND ((?7 IS NOT NULL AND e.state='confirmed') OR (?7 IS NULL AND e.state='unknown')))",params![p.record,p.runtime,p.reservation,p.hash,a.attempt,a.effect,observation,a.target],|r|r.get(0)).map_err(|_|Error::storage())?;
        if !exact || !commit::not_submitted::permits_candidate_cleanup(&tx, &p.record)? {
            return Err(Error::new(
                "reconciliation-required",
                "Replacement may have entered movement commit",
            ));
        }
        let cleanup = format!("nrc_{}", a.attempt);
        let already:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM operation_effects WHERE id=?1 AND operation_record_id=?2 AND compensates_effect_id=?3 AND state='confirmed')",params![cleanup,p.record,a.effect],|r|r.get(0)).map_err(|_|Error::storage())?;
        if already {
            return Ok(Some(row.record));
        }
        if !matches!(
            row.record.state,
            OperationState::Preparing | OperationState::Unknown
        ) {
            return Err(conflict());
        }
        if scoped {
            // A matching enrollment is an independent authority dependency of
            // the original operation even when its subject has no media route.
            let enrolled: bool = tx
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM client_enrollments e
                     JOIN operations o ON o.tenant_id=e.tenant_id
                      AND o.owner_id=e.issuer_identity_id AND o.operation_id=e.complete_operation_id
                     WHERE o.record_id=?1)",
                    [&p.record],
                    |row| row.get(0),
                )
                .map_err(|_| Error::storage())?;
            if enrolled {
                return Ok(None);
            }
        }
        let mut effects = [
            (
                format!("nrc_{}", p.attempt),
                &p.effect,
                "native-replacement-prepare",
            ),
            (
                format!("nrc_{}", allocated.attempt),
                &allocated.effect,
                "native-replacement-allocate",
            ),
            (cleanup, &a.effect, "native-replacement-start"),
        ]
        .into_iter()
        .map(|(id, original, provider)| Compensation {
            id,
            original: original.clone(),
            provider: provider.into(),
            mark_unknown: false,
        })
        .collect::<Vec<_>>();
        let steps = {
            let mut q=tx.prepare("SELECT s.attempt_id,s.effect_id,s.phase FROM native_replacement_media_steps s WHERE s.operation_record_id=?1 AND s.started=1").map_err(|_|Error::storage())?;
            let values = q
                .query_map([&p.record], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, String>(2)?,
                    ))
                })
                .map_err(|_| Error::storage())?
                .collect::<rusqlite::Result<Vec<_>>>()
                .map_err(|_| Error::storage())?;
            values
        };
        effects.extend(
            steps
                .into_iter()
                .map(|(attempt, original, phase)| Compensation {
                    id: format!("nrc_{attempt}"),
                    original,
                    provider: format!("native-replacement-{phase}"),
                    mark_unknown: true,
                }),
        );
        let recorded_at = crate::now();
        let permit = if scoped {
            Some(
                self.authority_writer_boundary
                    .native_candidate_stopped_ledger(
                        self,
                        &tx,
                        held,
                        StoppedCandidate {
                            key: Key {
                                record: p.record.clone(),
                                phase: "replacement-candidate-stopped",
                                stage: Stage::Confirm,
                                attempt: a.attempt.clone(),
                                effect: a.effect.clone(),
                                expected: a.target.clone(),
                                reservation: p.reservation.clone(),
                                digest: p.hash.clone(),
                                runtime: p.runtime.clone(),
                            },
                            effects: &effects,
                            recorded_at,
                        },
                    )?,
            )
        } else {
            None
        };
        for effect in effects {
            if effect.mark_unknown {
                tx.execute(
                    "UPDATE operation_effects SET state='unknown' WHERE id=?1 AND state='submitting'",
                    [&effect.original],
                )
                .map_err(|_| Error::storage())?;
            }
            tx.execute("INSERT INTO operation_effects(id,operation_record_id,provider,correlation_key,idempotency_mode,state,attempt,submission_generation,compensates_effect_id) VALUES(?1,?2,?3,?1,'none','confirmed',1,1,?4)",params![effect.id,p.record,effect.provider,effect.original]).map_err(|_|Error::storage())?;
        }
        let (state, problem) = outcome(row.record.cancel_requested);
        tx.execute(
            "UPDATE operations SET state=?2,problem_json=?3 WHERE record_id=?1",
            params![p.record, state, problem],
        )
        .map_err(|_| Error::storage())?;
        workers::invalidate(&tx, &p.record)?;
        if scoped {
            let sid = row
                .record
                .session_id
                .as_deref()
                .ok_or_else(Error::forbidden)?;
            if !crate::session_participant_lifecycle::reconcile_is_unchanged(&tx, self, sid)? {
                // The original departure/reconnect behavior still owns a real
                // Writer. Roll back this narrow attempt before deriving it.
                return Ok(None);
            }
        }
        native_handoffs::touch_at(&tx, &p.record, self, recorded_at)?;
        let result = rows::by_record(&tx, &p.record)?.record;
        drop(permit);
        tx.commit().map_err(|_| Error::storage())?;
        Ok(Some(result))
    }
}

/// Entire current native scene under one merged read, including the new target.
pub struct NativeReplacementSceneRead {
    pub(super) media: Arc<NativeReplacementMediaRead>,
    reads: std::collections::BTreeMap<(String, Option<String>), crate::NativeMediaRead>,
    audience_sources: std::collections::BTreeMap<String, audience::Origin>,
    telephone_pairs: std::collections::BTreeMap<String, (bool, bool)>,
}
impl NativeReplacementSceneRead {
    pub(crate) fn snapshot_interval(&self) -> &Arc<AuthorityGuardSet> {
        &self.media.interval
    }
    /// Earliest original predicate cutoff across the complete frozen scene.
    pub fn expires_at(&self) -> i64 {
        self.reads
            .values()
            .map(crate::NativeMediaRead::expires_at)
            .fold(self.media.source.expires_at(), i64::min)
    }
    pub fn media(&self) -> &Arc<NativeReplacementMediaRead> {
        &self.media
    }
    pub fn current(&self) -> bool {
        self.media.current() && self.reads.values().all(crate::NativeMediaRead::current)
    }
    pub fn has_current_source(&self, id: &str) -> bool {
        self.current()
            && (self.existing(id, None).is_some()
                || (id == self.media.source.context().source_runtime_connection_id
                    && self.media.source.source().telephone().is_some()))
    }
    pub fn permits_receive(&self, target: &str, source: &str) -> bool {
        if !self.current() {
            return false;
        }
        let phone = &self.media.source.context().source_runtime_connection_id;
        if self.media.source.source().telephone().is_some() {
            if source == phone {
                return self.telephone_pairs.get(target).is_some_and(|v| v.0);
            }
            if target == phone {
                return self.telephone_pairs.get(source).is_some_and(|v| v.1);
            }
        }
        self.existing(target, Some(source))
            .is_some_and(|r| r.permits_subscriptions())
    }
    pub fn existing(&self, target: &str, source: Option<&str>) -> Option<&crate::NativeMediaRead> {
        self.reads.get(&(target.into(), source.map(str::to_owned)))
    }
}
impl Store {
    pub fn try_native_replacement_scene_read(
        &self,
        origin: &NativeReplacementMediaOrigin,
        sources: &[Arc<crate::NativeMediaOrigin>],
    ) -> Result<NativeReplacementSceneRead> {
        self.native_replacement_scene_read_with_custody(origin, sources, None)
    }
    /// The live source-generation cut is a mutation. Release the complete
    /// provisional reader before acquiring its original full Write footprint,
    /// then rederive every scene fact under that exact writer before Core IO.
    pub fn try_native_replacement_scene_write(
        &self,
        origin: &NativeReplacementMediaOrigin,
        sources: &[Arc<crate::NativeMediaOrigin>],
    ) -> Result<NativeReplacementSceneRead> {
        let provisional = self.try_native_replacement_scene_read(origin, sources)?;
        let mut scopes = provisional.media.interval.mutation_scopes();
        scopes.push(AuthorityScope::record(
            &provisional.media.source.context().operation_record_id,
            crate::AuthorityMode::Write,
        )?);
        let scopes = AuthorityScope::merged(&scopes)?;
        let expiry = provisional.media.source.expires_at();
        drop(provisional);
        #[cfg(test)]
        commit::observe_commit_entry_probe("scene-derived");
        // Manager announces local snapshot invalidation before admission wait.
        // No provisional aliases or SQL guard survive to wait on themselves.
        let wait = crate::authority_admission::passive_projection_wait();
        let writer = self.acquire_authority(&scopes, &wait)?;
        self.native_replacement_scene_with_interval(origin, sources, None, Some((&writer, expiry)))
    }
    /// Full current scene for one exact original source packet. The source
    /// contributes only its live complete file custody and earlier expiry.
    /// Every target/operator/origin/pair/audience fact is rederived unchanged.
    pub fn try_native_replacement_scene_read_under(
        &self,
        origin: &NativeReplacementMediaOrigin,
        sources: &[Arc<crate::NativeMediaOrigin>],
        packet_source: &crate::NativeMediaOrigin,
        held_source: &crate::NativeMediaRead,
    ) -> Result<NativeReplacementSceneRead> {
        if !sources
            .iter()
            .any(|source| std::ptr::eq(source.as_ref(), packet_source))
        {
            return Err(Error::forbidden());
        }
        let interval = self.native_media_packet_custody(packet_source, held_source)?;
        let read = self.native_replacement_scene_read_with_custody(
            origin,
            sources,
            Some((&interval, held_source.expires_at(), packet_source)),
        )?;
        // Recheck the original owner after complete construction, including a
        // real policy-clock edge. No fresh capture may renew its earlier bound.
        self.native_media_packet_custody(packet_source, held_source)?;
        if !read.current() {
            return Err(Error::forbidden());
        }
        Ok(read)
    }
    fn native_replacement_scene_read_with_custody(
        &self,
        origin: &NativeReplacementMediaOrigin,
        sources: &[Arc<crate::NativeMediaOrigin>],
        custody: Option<(&Arc<AuthorityGuardSet>, i64, &crate::NativeMediaOrigin)>,
    ) -> Result<NativeReplacementSceneRead> {
        self.native_replacement_scene_with_interval(origin, sources, custody, None)
    }
    fn native_replacement_scene_with_interval(
        &self,
        origin: &NativeReplacementMediaOrigin,
        sources: &[Arc<crate::NativeMediaOrigin>],
        custody: Option<(&Arc<AuthorityGuardSet>, i64, &crate::NativeMediaOrigin)>,
        mutation: Option<(&Arc<AuthorityGuardSet>, i64)>,
    ) -> Result<NativeReplacementSceneRead> {
        if matches!(
            origin
                .started
                .attempt
                .allocated
                .attempt
                .prepared
                .selection
                .source(),
            crate::NativeReplacementSourceOrigin::Native(_)
        ) {
            return match mutation {
                Some(interval) => {
                    metadata::scene_with_interval(self, origin, sources, custody, Some(interval))
                }
                None => metadata::scene(self, origin, sources, custody),
            };
        }
        let prepared = &origin.started.attempt.allocated.attempt.prepared;
        // Continue on independent current SQL observers, even while command
        // status/watch owns its connection. Derive every scene scope before one
        // complete file admission, then seal the same observer through all
        // source/target/audience construction without a second reader.
        let descriptor: serde_json::Value =
            serde_json::from_str(&origin.started.attempt.target).map_err(|_| Error::storage())?;
        let derive = |c: &Connection| {
            prepared.selection.with_packet_capture_context(
                    self,
                    c,
                    |context, captured_scopes| {
                        if ![
                            context.source_runtime_connection_id.as_str(),
                            context.retained_runtime_connection_id.as_str(),
                        ]
                        .iter()
                        .all(|id| {
                            sources.iter().any(|s| s.runtime_connection_id() == *id)
                                || (*id == context.source_runtime_connection_id
                                    && matches!(
                                        prepared.selection.source(),
                                        crate::NativeReplacementSourceOrigin::Telephone(_)
                                    ))
                        }) {
                            return Err(Error::forbidden());
                        }
                        let (member, saved, mut scopes, expiry) = media_facts_with_packet_capture(
                            self,
                            c,
                            origin,
                            Some((context, captured_scopes)),
                        )?;
                        let (facts, scene_scopes, scene_expiry) = self
                            .native_scene_facts_in_packet_projection(
                                c,
                                sources,
                                &context.conversation_id,
                                &context.session_id,
                            )?;
                        scopes.extend(scene_scopes);
                        // current_prepared checked this exact original reservation
                        // in the SAME SQL capture. Its existing persisted expiry,
                        // not a new relative window, also bounds the returned IO.
                        let reservation_expiry: i64 = c.query_row(
                            "SELECT expires_at FROM native_replacements WHERE operation_record_id=?1 AND runtime_epoch=?2 AND reservation_id=?3",
                            params![prepared.record, prepared.runtime, prepared.reservation],
                            |row| row.get(0),
                        ).map_err(|_| Error::storage())?;
                        Ok((
                            (context.clone(), member, saved, facts),
                            AuthorityScope::merged(&scopes)?,
                            expiry.min(scene_expiry).min(reservation_expiry),
                        ))
                    },
                )
        };
        let finish = |c: &Connection,
                      (context, member, saved, facts): &(
            crate::NativeReplacementContext,
            connect_protocol::membership::MemberView,
            serde_json::Value,
            crate::peer_authority::SceneFacts,
        ),
                      held: Arc<AuthorityGuardSet>,
                      expiry| {
            let mut facts = facts.clone();
            let source = prepared
                .selection
                .read_with_connection(self, c, held.clone(), expiry)?;
            let target = projection(&source, member.clone(), saved, &descriptor)?;
            self.native_replacement_scene_pairs(
                c,
                sources,
                &mut facts,
                &context.source_runtime_connection_id,
                source.source().telephone(),
                &target,
                origin
                    .started
                    .attempt
                    .request
                    .credentials
                    .last()
                    .ok_or_else(Error::forbidden)?,
            )?;
            let mut audience_sources = audience::origins(c, sources, &target, &prepared.record)?;
            let mut telephone_pairs = std::collections::BTreeMap::new();
            if let Some(phone) = source.source().telephone() {
                audience::telephone_origin(c, phone, &mut audience_sources)?;
                for native in sources {
                    let actor = self.native_media_route_actor(c, native)?;
                    let view = &facts
                        .get(&(native.runtime_connection_id().into(), None))
                        .ok_or_else(Error::forbidden)?
                        .0;
                    let both = phone
                        .route_actor()
                        .permits_recipient(&view.session.actor.identity_id)
                        && actor.permits_recipient(&phone.member().identity_id);
                    telephone_pairs.insert(
                        native.runtime_connection_id().into(),
                        (
                            both && actor.permits("stream.subscribe"),
                            both && phone.route_actor().permits("stream.subscribe"),
                        ),
                    );
                }
                let actor = actor_from_connection(
                    c,
                    origin
                        .started
                        .attempt
                        .request
                        .credentials
                        .last()
                        .ok_or_else(Error::forbidden)?,
                )?;
                let both = phone.route_actor().permits_recipient(&actor.identity_id)
                    && actor.permits_recipient(&phone.member().identity_id);
                telephone_pairs.insert(
                    target.runtime_connection_id.clone(),
                    (
                        both && actor.permits("stream.subscribe"),
                        both && phone.route_actor().permits("stream.subscribe"),
                    ),
                );
            }
            let reads = self.native_scene_reads(facts, held.clone(), expiry)?;
            Ok(NativeReplacementSceneRead {
                media: Arc::new(NativeReplacementMediaRead {
                    source,
                    target,
                    interval: held,
                }),
                reads,
                audience_sources,
                telephone_pairs,
            })
        };
        match custody.map(|(held, expiry, _)| (held, expiry)).or(mutation) {
            Some((held, expiry)) => {
                self.try_current_packet_projection_under(derive, finish, held, expiry)
            }
            None => self.try_current_packet_projection(derive, finish),
        }
    }
}

#[cfg(test)]
impl Store {
    pub(crate) fn assert_packet_plan_context_equivalence_for_test(
        &self,
        origin: &NativeReplacementMediaOrigin,
    ) -> Result<()> {
        let prepared = &origin.started.attempt.allocated.attempt.prepared;
        self.try_current_packet_projection(
            |c| {
                prepared
                    .selection
                    .with_packet_capture_context(self, c, |context, scopes| {
                        let fresh = current_prepared(self, c, prepared)?;
                        let captured =
                            current_prepared_with_packet_context(self, c, prepared, Some(context))?;
                        assert_eq!(
                            captured, fresh,
                            "captured and independently resolved plans differ"
                        );
                        for changed in ["record", "generation", "device"] {
                            let mut other = context.clone();
                            match changed {
                                "record" => other.operation_record_id.push_str("-different"),
                                "generation" => other.source_generation += 1,
                                "device" => other.target_device_id.push_str("-different"),
                                _ => unreachable!(),
                            }
                            assert_eq!(
                                current_prepared_with_packet_context(
                                    self,
                                    c,
                                    prepared,
                                    Some(&other)
                                )
                                .unwrap_err()
                                .code,
                                "conflict",
                                "different original context was accepted: {changed}",
                            );
                        }
                        Ok(((), scopes.to_vec(), crate::now() + 5))
                    })
            },
            |_, _, _, _| Ok(()),
        )
    }
}
