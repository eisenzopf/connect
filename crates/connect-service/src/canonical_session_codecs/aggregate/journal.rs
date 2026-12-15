//! The aggregate admission shares the policy's INSERT. The original device
//! control records already hold their own attempts. Never issue a second
//! attempt to fill a missing batch result after a process loss.
use super::*;
use connect_durable::{session_journal::SUBJECT_CODEC, IdCodec, PrincipalKey, Reads, TenantKey};
type Stored<T> = connect_durable::Result<T>;
const INVALID: Storage = Storage::Invalid("codec reconciliation evidence");

impl Plan {
    pub(super) fn target(&self, operation: &str) -> Option<&Target> {
        self.targets
            .binary_search_by(|target| target.child.as_str().cmp(operation))
            .ok()
            .map(|i| &self.targets[i])
    }

    // A successful control can outlive its physical operation row. Seal the
    // actual completed record with this frozen child, including its parent
    // offer, generation, revision, selection, device owner and intent digest.
    // This is persisted in the same settlement, never in a second append.
    pub(super) fn applied(
        &self,
        ids: &IdCodec,
        target: &Target,
        record: &str,
    ) -> Result<Disposition> {
        if !target.changed
            || record == target.offer
            || ids.decode::<connect_durable::OpKey>(record).is_err()
        {
            return Err(Error::storage());
        }
        let scope = canonical(&(
            self.tenant,
            self.actor,
            self.subject,
            &self.owner,
            &self.policy,
            &self.conversation,
            &self.session,
            self.revision,
            self.created_ms,
            target,
            record,
        ))?;
        Ok(Disposition::Updated {
            record: record.into(),
            witness: hex::encode(ids.codec_witness(&scope)),
        })
    }

    fn verify_updates(&self, ids: &IdCodec, done: &Settlement) -> Stored<()> {
        let mut committed = BTreeSet::new();
        for (target, outcome) in self.targets.iter().zip(&done.outcomes) {
            if let Disposition::Updated { record, .. } = outcome {
                if !done.issued
                    || !committed.insert(record)
                    || self.applied(ids, target, record).map_err(|_| INVALID)? != *outcome
                {
                    return Err(INVALID);
                }
            }
        }
        Ok(())
    }

    fn fact(&self, phase: Phase, body: Vec<u8>, at: i64) -> Fact {
        Fact {
            tenant_k: self.tenant,
            actor_k: self.actor,
            subject_kind: SUBJECT_CODEC,
            subject_k: self.subject,
            // These private facts have no public Session event projection.
            conversation_k: None,
            session_k: None,
            revision: Some(self.revision as i64),
            occurred_ms: at,
            phase,
            body,
            deliveries: Vec::new(),
        }
    }

    pub(crate) fn admission(&self) -> Stored<Fact> {
        let reference = self.reference();
        let digest = Sha256::digest(canonical(self).map_err(|_| INVALID)?).into();
        let phase = Phase::Admission {
            mutation_id: reference.operation_id.clone(),
            digest,
        };
        Ok(self.fact(
            phase,
            canonical(&reference).map_err(|_| INVALID)?,
            self.created_ms,
        ))
    }

    pub(super) fn cancel_fact(&self, evidence: &Cancellation) -> Stored<Fact> {
        let phase = Phase::Immediate {
            mutation_id: evidence.operation.clone(),
            digest: evidence.digest,
        };
        Ok(self.fact(
            phase,
            canonical(evidence).map_err(|_| INVALID)?,
            evidence.at.checked_mul(1000).ok_or(INVALID)?,
        ))
    }

    pub(super) fn settlement(&self, seq: i64, done: &Settlement) -> Stored<Fact> {
        let phase = if done.outcomes.contains(&Disposition::Unknown) {
            Phase::Observation { original_seq: seq }
        } else {
            Phase::Final { original_seq: seq }
        };
        Ok(self.fact(
            phase,
            canonical(done).map_err(|_| INVALID)?,
            done.at.checked_mul(1000).ok_or(INVALID)?,
        ))
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct Saved {
    plan: Arc<Plan>,
    progress: Progress,
    decisions: Vec<Cancellation>,
    recovered: bool,
}

#[derive(Clone, Default, Debug, Eq, PartialEq)]
pub(crate) struct Snapshot(BTreeMap<i64, Saved>);

impl Snapshot {
    pub(crate) fn restore(
        &mut self,
        entry: &Entry,
        pending: Option<Plan>,
        ids: &IdCodec,
    ) -> Stored<()> {
        let f = &entry.fact;
        if let Some(plan) = pending {
            if plan.admission()? != *f || self.0.contains_key(&entry.seq) {
                return Err(INVALID);
            }
            self.0.insert(
                entry.seq,
                Saved {
                    plan: Arc::new(plan),
                    recovered: false,
                    progress: Progress::default(),
                    decisions: Vec::new(),
                },
            );
            return Ok(());
        }
        match &f.phase {
            Phase::Immediate { .. } => {
                let evidence: Cancellation =
                    serde_json::from_slice(&f.body).map_err(|_| INVALID)?;
                let saved = self.0.get_mut(&evidence.original_seq).ok_or(INVALID)?;
                if evidence.state == State::Preparing && saved.progress.settlement.is_none() {
                    saved.progress.issued = true;
                }
                let row = saved.progress.record(&saved.plan).map_err(|_| INVALID)?;
                if saved.plan.cancel_fact(&evidence)? != *f
                    || row.state != evidence.state
                    || id(&evidence.operation).is_err()
                    || evidence.operation == row.operation_id
                    || evidence.record(&saved.plan).is_err()
                {
                    return Err(INVALID);
                }
                saved.progress.cancelled |= matches!(row.state, State::Accepted | State::Preparing);
                saved.decisions.push(evidence);
            }
            Phase::Observation { original_seq } | Phase::Final { original_seq } => {
                let saved = self.0.get_mut(original_seq).ok_or(INVALID)?;
                let done: Settlement = serde_json::from_slice(&f.body).map_err(|_| INVALID)?;
                if saved.progress.settlement.is_some()
                    || saved.plan.settlement(*original_seq, &done)? != *f
                {
                    return Err(INVALID);
                }
                if saved.progress.issued && !done.issued {
                    return Err(INVALID);
                }
                saved.plan.verify_updates(ids, &done)?;
                let mut next = saved.progress.clone();
                next.issued = done.issued;
                next.settlement = Some(done);
                next.record(&saved.plan).map_err(|_| INVALID)?;
                saved.progress = next;
            }
            _ => return Err(INVALID),
        }
        Ok(())
    }

    /// Only an incomplete batch needs its original children. No cold path
    /// is reachable from a status request, a duplicate or a media packet.
    pub(crate) fn recover_children(&mut self, reader: &Reads<'_>, ids: &IdCodec) -> Stored<()> {
        use connect_durable::Status;
        for saved in self
            .0
            .values_mut()
            .filter(|s| s.progress.settlement.is_none())
        {
            let mut outcomes = Vec::with_capacity(saved.plan.targets.len());
            for target in &saved.plan.targets {
                let owner = PrincipalKey::new(TenantKey::new(target.keys.0), target.keys.1);
                let outcome = if !target.changed {
                    Disposition::Unchanged
                } else if let Some(row) = reader.operation(owner, target.child.as_bytes())? {
                    // Child IDs share the ordinary actor namespace. A
                    // different intent could already occupy this ID. It
                    // proves nothing about this frozen attempt and cannot
                    // block the recovery of other Sessions.
                    if row.command != connect_durable::Command::ConnectionUpdate
                        || hex::encode(row.digest) != target.control_digest
                    {
                        outcomes.push(Disposition::Unknown);
                        continue;
                    }
                    let source = row.source.as_deref().ok_or(INVALID)?;
                    if source.session_id != saved.plan.session
                        || source.conversation_id != saved.plan.conversation
                        || source.expected_revision != Some(target.revision)
                        || source.connection_id.as_ref() != Some(&target.connection)
                    {
                        return Err(INVALID);
                    }
                    saved.progress.issued |=
                        !matches!(row.status()?, Status::Accepted | Status::Interrupted);
                    match row.status()? {
                        Status::Succeeded => {
                            let observed: connect_protocol::native_streams::CodecObservation =
                                serde_json::from_slice(row.outcome.as_deref().ok_or(INVALID)?)
                                    .map_err(|_| INVALID)?;
                            if !target.verifies(&observed) {
                                return Err(INVALID);
                            }
                            saved
                                .plan
                                .applied(ids, target, &ids.encode(row.op))
                                .map_err(|_| INVALID)?
                        }
                        Status::Failed(_) | Status::Expired => Disposition::Refused,
                        Status::Cancelled => Disposition::Cancelled,
                        Status::Accepted | Status::Interrupted => Disposition::Unavailable,
                        Status::Unknown | Status::Committing => Disposition::Unknown,
                    }
                } else if saved.progress.cancelled {
                    Disposition::Cancelled
                } else {
                    Disposition::Unavailable
                };
                outcomes.push(outcome);
            }
            saved.recovered = true;
            saved.progress.settlement = Some(Settlement {
                issued: saved.progress.issued,
                at: chrono::Utc::now().timestamp(),
                outcomes,
            });
        }
        Ok(())
    }
}

impl Book {
    pub(crate) fn restore(snapshot: &Snapshot) -> Result<Self> {
        let mut book = Self {
            entries: RwLock::default(),
            jobs: Arc::new(Semaphore::new(16)),
            recovered: Mutex::new(Vec::new()),
            #[cfg(feature = "test-support")]
            probe: Default::default(),
        };
        for (&seq, row) in &snapshot.0 {
            if row.recovered {
                let done = row
                    .progress
                    .settlement
                    .as_ref()
                    .ok_or_else(Error::storage)?;
                book.recovered.get_mut().push(
                    row.plan
                        .settlement(seq, done)
                        .map_err(|_| Error::storage())?,
                );
            }
            book.install(row.plan.clone(), seq, row.progress.clone(), &row.decisions)?;
        }
        Ok(book)
    }

    /// The startup barrier is closed until every interrupted aggregate has
    /// its own immutable settlement. No later cancellation can overtake it.
    pub(crate) async fn finish_recovery(&self, db: &connect_durable::Durable) -> Result<()> {
        let mut pending = self.recovered.lock().await;
        while !pending.is_empty() {
            let count = pending
                .len()
                .min(connect_durable::session_journal::MAX_FACTS);
            let facts = pending[..count].to_vec();
            db.write_retained(move |tx| tx.append_session_facts(&facts))
                .await
                .map_err(|_| Error::storage())?;
            pending.drain(..count);
        }
        Ok(())
    }
}

impl Batch {
    pub(super) async fn settle(&self, runtime: &Runtime, outcomes: Vec<Disposition>) -> Result<()> {
        let _lock = self.boundary.lock().await;
        if self.unresolved.load(Ordering::Acquire) {
            return Err(Error::storage());
        }
        let done = Settlement {
            issued: self.progress.read().map_err(|_| Error::storage())?.issued,
            at: chrono::Utc::now().timestamp(),
            outcomes,
        };
        let mut next = self.progress.read().map_err(|_| Error::storage())?.clone();
        if next.settlement.is_some() {
            return Err(Error::storage());
        }
        self.plan
            .verify_updates(runtime.durable.ids(), &done)
            .map_err(|_| Error::storage())?;
        let fact = self
            .plan
            .settlement(self.seq, &done)
            .map_err(|_| Error::storage())?;
        next.settlement = Some(done);
        let row = next.record(&self.plan)?;
        #[cfg(feature = "test-support")]
        let rollback = runtime.codec_book.rollback(&self.plan);
        #[cfg(feature = "test-support")]
        let reject = rollback.is_some();
        let proposed = fact.clone();
        let committed = runtime
            .durable
            .write_retained(move |tx| {
                tx.append_session_facts(&[proposed])?;
                #[cfg(feature = "test-support")]
                if reject {
                    return Err(Storage::Busy);
                }
                Ok(())
            })
            .await;
        match committed {
            Ok(_) => {}
            Err(Storage::Busy) => {
                // A proven rollback permits one bounded retry of the same
                // recording only. No device operation is repeated.
                #[cfg(feature = "test-support")]
                if let Some(probe) = rollback {
                    probe.wait().await
                }
                runtime
                    .durable
                    .write_retained(move |tx| tx.append_session_facts(&[fact]))
                    .await
                    .map_err(|_| Error::storage())?;
            }
            Err(Storage::Storage | Storage::Closed) => {
                let original = row.operation_id.clone();
                let verified = runtime
                    .durable
                    .read(move |read| {
                        let saved = read.session_result(fact.tenant_k, fact.actor_k, &original)?;
                        Ok(saved.is_some_and(|entry| entry.fact == fact))
                    })
                    .await
                    .map_err(|_| Error::storage())?;
                if !verified.value {
                    return Err(Error::storage());
                }
            }
            Err(_) => return Err(Error::storage()),
        }
        *self.progress.write().map_err(|_| Error::storage())? = next;
        runtime.media.store.announce_runtime_operation(
            &self.plan.owner,
            &row.operation_id,
            &row.record_id,
            row.state.as_str(),
            row.revision,
            false,
        );
        Ok(())
    }
}

impl Route {
    pub(crate) async fn cancel(
        self,
        runtime: Arc<Runtime>,
        claim: PeerOperationClaim,
        proof: RuntimeSessionAdmission,
        membership: Arc<dyn Fn() -> bool + Send + Sync>,
    ) -> Result<OperationRecord> {
        // A transport disappearing after submission cannot strand a committed
        // decision behind a lost response.
        tokio::spawn(async move {
            let OperationAction::Cancel {
                operation_id,
                target_operation_id,
                ..
            } = &claim.action
            else {
                return Err(Error::forbidden());
            };
            if self.decision.is_some()
                || !proof.current()
                || self.batch.plan.owner != proof.actor.identity_id
                || *target_operation_id != self.batch.plan.reference().operation_id
                || operation_id == target_operation_id
            {
                return Err(Error::forbidden());
            }
            let digest = crate::session_runtime::replace::decisions::digest(&claim)?;
            let batch = &self.batch;
            let _boundary = batch.boundary.lock().await;
            if !proof.current() || !membership() {
                return Err(Error::forbidden());
            }
            if let Some(prior) = runtime.codec_book.route(&batch.plan.owner, operation_id)? {
                if !Arc::ptr_eq(&prior.batch, batch)
                    || !prior.decision.as_ref().is_some_and(|e| e.digest == digest)
                {
                    return Err(Error::new("conflict", "Cancellation intent differs"));
                }
                if !proof.current() || !membership() {
                    return Err(Error::forbidden());
                }
                return prior.record();
            }
            let state = self.record()?.state;
            let decision = Cancellation {
                original_seq: batch.seq,
                operation: operation_id.clone(),
                digest,
                state,
                at: chrono::Utc::now().timestamp(),
            };
            let receipt = decision.record(&batch.plan)?;
            let fact = batch
                .plan
                .cancel_fact(&decision)
                .map_err(|_| Error::storage())?;
            let held = proof.clone();
            let current = membership.clone();
            let proposed = fact.clone();
            let write = runtime
                .durable
                .write_retained(move |tx| {
                    tx.append_session_facts(&[proposed])?;
                    tx.guard_session_commit(move || held.current() && current())
                })
                .await;
            match write {
                Ok(_) => {}
                Err(Storage::Closed | Storage::Storage) => {
                    let id = operation_id.clone();
                    let saved = runtime
                        .durable
                        .read(move |read| {
                            let entry = read.session_original(fact.tenant_k, fact.actor_k, &id)?;
                            Ok(entry.is_some_and(|row| row.fact == fact))
                        })
                        .await;
                    match saved {
                        Ok(done) if done.value => {}
                        Ok(_) => return Err(Error::storage()),
                        Err(_) => {
                            batch.unresolved.store(true, Ordering::Release);
                            batch.stop.cancel();
                            return Err(Error::storage());
                        }
                    }
                }
                Err(Storage::Conflict(_)) => {
                    return Err(Error::new("conflict", "Cancellation identity exists"))
                }
                Err(Storage::Forbidden(_)) => return Err(Error::forbidden()),
                Err(_) => return Err(Error::storage()),
            }
            {
                let mut entries = runtime
                    .codec_book
                    .entries
                    .write()
                    .map_err(|_| Error::storage())?;
                let index = entries
                    .get_mut(&batch.plan.owner)
                    .ok_or_else(Error::storage)?;
                index.insert(
                    operation_id.clone(),
                    Route {
                        batch: batch.clone(),
                        decision: Some(Arc::new(decision)),
                    },
                );
                if matches!(state, State::Accepted | State::Preparing) {
                    batch
                        .progress
                        .write()
                        .map_err(|_| Error::storage())?
                        .cancelled = true;
                    batch.stop.cancel();
                }
            }
            if !proof.current() || !membership() {
                return Err(Error::forbidden());
            }
            Ok(receipt)
        })
        .await
        .map_err(|_| Error::storage())?
    }
}
