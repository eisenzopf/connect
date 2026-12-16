//! Capture once, before the Session decision. A reserved worker receives a
//! single commit signal. Dropping an uncommitted request releases its slot.
use super::*;
use connect_store::RuntimeCodecTarget;
use tokio::sync::oneshot;

pub(crate) struct Scheduled {
    pub(crate) plan: Arc<Plan>,
    ready: oneshot::Sender<Arc<Batch>>,
}

impl Batch {
    pub(in crate::canonical_session_codecs) fn interruption(&self) -> Option<Disposition> {
        if self.stop.is_cancelled() {
            Some(Disposition::Cancelled)
        } else if chrono::Utc::now().timestamp() >= self.plan.expires_at {
            Some(Disposition::Unavailable)
        } else {
            None
        }
    }

    pub(in crate::canonical_session_codecs) fn available(&self) -> bool {
        self.interruption().is_none()
    }

    pub(in crate::canonical_session_codecs) fn deadline(&self) -> tokio::time::Instant {
        let left = self
            .plan
            .expires_at
            .saturating_mul(1000)
            .saturating_sub(chrono::Utc::now().timestamp_millis());
        tokio::time::Instant::now() + std::time::Duration::from_millis(left.max(0) as u64)
    }
}

impl Target {
    fn capture(candidate: &RuntimeCodecTarget, plan: &NativeSessionCodecPlan) -> Result<Self> {
        let origin = candidate.origin();
        let (keys, revision) = candidate.frozen_scope();
        if plan.expected_revision() != revision
            || plan.scope().connection_generation != origin.generation()
        {
            return Err(Error::new(
                "conflict",
                "Codec target changed during planning",
            ));
        }
        let streams = canonical_media::reconciliation::selected_streams(plan.media())
            .map_err(|_| Error::forbidden())?;
        Ok(Self {
            child: candidate.operation().into(),
            connection: origin.connection_id().into(),
            generation: origin.generation(),
            offer: origin.offer_record_id().into(),
            revision,
            keys,
            selection: CodecSelection::capture(streams)?,
            control_digest: hex::encode(candidate.control_digest()?),
            changed: plan.changes_resources(),
        })
    }

    fn check_version(&self, generation: u64, revision: u64) -> Admission<()> {
        if self.generation != generation || self.revision != revision {
            return Err(Disposition::Superseded);
        }
        Ok(())
    }

    fn take(
        &self,
        jobs: &mut Admission<BTreeMap<String, RuntimeCodecTarget>>,
    ) -> Admission<RuntimeCodecTarget> {
        let job = jobs
            .as_mut()
            .map_err(|reason| reason.clone())?
            .remove(&self.connection)
            .ok_or(Disposition::Unavailable)?;
        if !job.current() {
            return Err(Disposition::Refused);
        }
        let (keys, revision) = job.frozen_scope();
        self.check_version(job.origin().generation(), revision)?;
        if self.child != job.operation()
            || self.keys != keys
            || self.offer != job.origin().offer_record_id()
            || hex::encode(job.control_digest().map_err(admission_failure)?) != self.control_digest
        {
            return Err(Disposition::Refused);
        }
        Ok(job)
    }
}

type Admission<T> = std::result::Result<T, Disposition>;

fn admission_failure(error: Error) -> Disposition {
    match error.code.as_str() {
        "forbidden" | "unauthorized" | "not-recipient" => Disposition::Refused,
        _ => Disposition::Unavailable,
    }
}

fn index_targets(
    targets: Result<Vec<RuntimeCodecTarget>>,
) -> Admission<BTreeMap<String, RuntimeCodecTarget>> {
    // A replacement generation changes the child ID. Only a current peer on
    // the same Connection can prove drift. A missing peer proves no such thing.
    let mut index = BTreeMap::new();
    for job in targets.map_err(admission_failure)? {
        if index
            .insert(job.origin().connection_id().to_owned(), job)
            .is_some()
        {
            return Err(Disposition::Unavailable);
        }
    }
    Ok(index)
}

impl Runtime {
    pub(crate) fn reserve_codec_jobs(
        self: &Arc<Self>,
        proof: Arc<RuntimeSessionAdmission>,
        request: &Request,
        session: i64,
        created_ms: i64,
    ) -> Result<Option<Scheduled>> {
        let mut candidates = self.media.store.runtime_codec_candidates(&proof)?;
        if candidates.is_empty() {
            return Ok(None);
        }
        let permit = self
            .codec_book
            .jobs
            .clone()
            .try_acquire_owned()
            .map_err(|_| Error::new("busy", "Codec reconciliation capacity exhausted"))?;
        let unavailable =
            || Error::new("unavailable", "Live codec coordinator has no current peer");
        let mut targets = Vec::with_capacity(candidates.len());
        let mut plans = Vec::with_capacity(candidates.len());
        candidates.sort_unstable_by(|a, b| a.operation().cmp(b.operation()));
        for job in candidates {
            let physical = self
                .codec_origins
                .get(job.origin().connection_id())
                .filter(|p| p.current())
                .ok_or_else(unavailable)?;
            let id = physical.request_scope(0).origin.media.connection.clone();
            let entry = self.media.entry(&id).map_err(|_| unavailable())?;
            if !Arc::ptr_eq(&entry.origin, job.origin()) {
                return Err(unavailable());
            }
            let adapter = self
                .connection_native_adapter(&id)
                .map_err(|_| unavailable())?;
            let plan = adapter
                .plan_native_session_codecs(&id, &physical, job.preferences())
                .map_err(|_| unavailable())?;
            targets.push(Target::capture(&job, &plan)?);
            plans.push(plan);
        }
        let plan = Arc::new(Plan {
            version: 1,
            tenant: proof.tenant_k,
            actor: proof.resolve(&proof.actor.identity_id)?.principal_k,
            subject: session,
            owner: proof.actor.identity_id.clone(),
            policy: request.operation_id.clone(),
            session: request.session_id.clone(),
            conversation: request.conversation_id.clone(),
            revision: request
                .expected_revision
                .and_then(|r| r.checked_add(1))
                .ok_or_else(Error::forbidden)?,
            created_ms,
            expires_at: proof.expires_at.min(created_ms / 1000 + 30),
            targets,
        });
        let (ready, wait) = oneshot::channel::<Arc<Batch>>();
        let runtime = self.clone();
        self.spawn_native_control(async move {
            let _permit = permit;
            let Ok(batch) = wait.await else { return };
            let targets = runtime.media.store.runtime_codec_targets(&proof);
            drop(proof);
            let mut jobs = index_targets(targets);
            let mut outcomes = vec![Disposition::Unavailable; plans.len()];
            let mut waits = Vec::new();
            let mut local = Vec::new();
            // Only peers in this live batch share a route activation turn.
            // The historical receipt retains no coordination resources.
            let activation = Arc::new(Mutex::new(()));
            for (i, plan) in plans.into_iter().enumerate() {
                let target = &batch.plan.targets[i];
                if !target.changed {
                    outcomes[i] = Disposition::Unchanged;
                    continue;
                }
                let job = match target.take(&mut jobs) {
                    Ok(job) => job,
                    Err(reason) => {
                        outcomes[i] = reason;
                        continue;
                    }
                };
                if local.is_empty() {
                    local.push((i, job, plan));
                    continue;
                }
                let Ok(extra) = runtime.codec_book.jobs.clone().try_acquire_owned() else {
                    local.push((i, job, plan));
                    continue;
                };
                let (send, recv) = oneshot::channel();
                let worker = runtime.clone();
                let group = batch.clone();
                let turns = activation.clone();
                let scheduled = runtime.spawn_native_control(async move {
                    let _permit = extra;
                    let result = dispatch(&worker, group, job, plan, turns).await;
                    let _ = send.send(result);
                });
                if scheduled.is_ok() {
                    waits.push((i, recv));
                }
            }
            for (i, job, plan) in local {
                outcomes[i] =
                    dispatch(&runtime, batch.clone(), job, plan, activation.clone()).await;
            }
            for (i, reply) in waits {
                outcomes[i] = reply.await.unwrap_or(Disposition::Unknown);
            }
            if let Err(error) = batch.settle(&runtime, outcomes).await {
                tracing::error!(code=%error.code, "Codec reconciliation settlement unresolved");
            }
        })?;
        Ok(Some(Scheduled { plan, ready }))
    }

    pub(crate) fn issue_codec_jobs(&self, scheduled: Scheduled, policy_seq: i64) -> Result<()> {
        let seq = policy_seq.checked_add(1).ok_or_else(Error::storage)?;
        let batch = self
            .codec_book
            .install(scheduled.plan, seq, Progress::default(), &[])?;
        scheduled.ready.send(batch).map_err(|_| Error::storage())
    }
}

async fn dispatch(
    runtime: &Arc<Runtime>,
    batch: Arc<Batch>,
    job: RuntimeCodecTarget,
    plan: NativeSessionCodecPlan,
    activation: Arc<Mutex<()>>,
) -> Disposition {
    if let Some(reason) = batch.interruption() {
        return reason;
    }
    if runtime.stop.is_cancelled() {
        return Disposition::Unavailable;
    }
    super::super::runtime::apply(runtime, job, plan, batch, activation)
        .await
        .unwrap_or_else(admission_failure)
}

#[test]
fn revoked_unavailable_and_missing_codec_targets_are_not_proof_of_supersession() {
    let plan = super::tests::plan();
    for (targets, expected) in [
        (Err(Error::forbidden()), Disposition::Refused),
        (Err(Error::unauthorized()), Disposition::Refused),
        (Err(Error::storage()), Disposition::Unavailable),
        (
            Err(Error::new("authority-busy", "busy")),
            Disposition::Unavailable,
        ),
        (Ok(vec![]), Disposition::Unavailable),
    ] {
        let mut jobs = index_targets(targets);
        for target in &plan.targets {
            assert_eq!(target.take(&mut jobs).err(), Some(expected.clone()));
        }
    }
    let target = &plan.targets[0];
    assert_eq!(target.check_version(1, 1), Ok(()));
    assert_eq!(target.check_version(2, 1), Err(Disposition::Superseded));
    assert_eq!(target.check_version(1, 2), Err(Disposition::Superseded));
}

#[cfg(test)]
mod custody;
