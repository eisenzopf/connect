//! Restore only the actual original Core audience handle under fresh return authority.
use crate::{
    canonical_consultation::{
        descriptor, outcome_record, retry_metadata, store_call, MovementWait, ReceiverRetirements,
    },
    canonical_media::consultation::{AudienceInvocation, AudienceRead},
    canonical_runtime::Runtime,
};
use connect_protocol::{transitions::TransitionCommand, Error, Result};
use connect_session_runtime::ConsultationReport as Report;
use rvoip_core::ids::SessionId;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        atomic::{AtomicI64, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio_util::sync::CancellationToken;

/// A replay may retry recording or retirement, never the physical restore.
/// Keep the original commit notification without retaining a media lease.
#[derive(Clone)]
pub(crate) struct AppliedReturn {
    receipt: Arc<connect_store::NativeConsultationReturnApplied>,
    retirement: Option<CancellationToken>,
}

struct Job {
    runtime: crate::back_reference::BackRef<Runtime>,
    record: String,
}
impl Drop for Job {
    fn drop(&mut self) {
        if let Some(runtime) = self.runtime.upgrade() {
            runtime
                .consultation_jobs
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .remove(&self.record);
        }
    }
}
impl Runtime {
    pub(crate) fn queue_consultation_return(
        self: &Arc<Self>,
        credential: String,
        command: TransitionCommand,
        record: String,
    ) {
        let Ok(mut queued) = self.consultation_jobs.lock() else {
            return;
        };
        if queued.len() >= self.media.store.limits().connections || !queued.insert(record.clone()) {
            return;
        }
        let Ok(mut work) = self.work.lock() else {
            queued.remove(&record);
            return;
        };
        let runtime = self.clone();
        let job = Job {
            runtime: Arc::downgrade(self).into(),
            record: record.clone(),
        };
        work.spawn(async move {let _job=job;if let Err(error)=runtime.apply_consultation_return(credential,command,record).await{tracing::debug!(target:"connect_service::canonical_consultation",code=%error.code,"Native return did not complete");}});
    }
    async fn begin_original_return(
        self: &Arc<Self>,
        lease: Arc<connect_store::NativeConsultationReturnLease>,
    ) -> Result<(
        connect_store::NativeConsultationReturnAttempt,
        connect_store::NativeReturnRead,
    )> {
        // One original metadata-admission window. Never renew it on a fresh
        // read or after a file/SQL deferral; the first successful read narrows it.
        let until = Arc::new(AtomicI64::new(
            lease.expires_at().min(chrono::Utc::now().timestamp() + 5),
        ));
        let cutoff = tokio::time::Instant::now() + Duration::from_secs(5);
        let admission_wait = connect_store::AuthorityWait::new(Duration::from_secs(5));
        let _cancel_admission = admission_wait.cancel_on_drop();
        let mut changes = MovementWait::new(&self.media.store);
        loop {
            changes.arm()?;
            if self.stop.is_cancelled() {
                return Err(Error::forbidden());
            }
            if tokio::time::Instant::now() >= cutoff
                || chrono::Utc::now().timestamp() >= until.load(Ordering::Acquire)
            {
                return Err(Error::new(
                    "authority-busy",
                    "Original native return begin admission ended",
                ));
            }
            let store = self.media.store.clone();
            let original = lease.clone();
            let original_until = until.clone();
            let stop = self.stop.clone();
            let wait = admission_wait.clone();
            let scope = changes.release_scope();
            // Actual blocking owner is retained and joined. No metadata SQL,
            // validation or five-ms file drain runs on the async media thread.
            let pending = self.owned_store_call(move || crate::canonical_consultation::in_scope(scope, || {
                if stop.is_cancelled() || tokio::time::Instant::now() >= cutoff {
                    return Err(Error::forbidden());
                }
                let mut captured_until = original_until.load(Ordering::Acquire);
                let resolved = store.native_consultation_return_attempt_read_with_wait(
                    &original, &mut captured_until, &wait);
                // A failed later admission may still have captured an earlier
                // original expiry. Preserve it across every pre-effect retry.
                original_until.fetch_min(captured_until, Ordering::AcqRel);
                let read = match resolved {
                    Ok(read) => read,
                    Err(error) if error.code == "authority-busy" => {
                        tracing::debug!(target: "connect_service::canonical_consultation", stage="return-current", code=%error.code,
                            "Original return current read deferred before begin");
                        return Ok(None);
                    }
                    Err(error) => return Err(error),
                };
                original_until.fetch_min(read.expires_at(), Ordering::AcqRel);
                if stop.is_cancelled() || tokio::time::Instant::now() >= cutoff {
                    return Err(Error::forbidden());
                }
                // Only Store's typed pre-DML None may loop. SQL/policy/commit
                // errors after entry return immediately, never replaying begin.
                store.try_begin_native_consultation_return_with_wait(
                    original, read.drain_readers_on_contention(), original_until.load(Ordering::Acquire), &wait)
            }));
            tokio::pin!(pending);
            let result = tokio::select! { biased;
                result = &mut pending => result,
                _ = self.stop.cancelled() => {
                    admission_wait.cancel();
                    pending.await
                }
                _ = tokio::time::sleep_until(cutoff) => {
                    admission_wait.cancel();
                    pending.await
                }
            }?;
            if let Some(started) = result {
                // Even if stop raced the joined result, retain this exact
                // attempt: the existing Core/capture path owns its uncertainty.
                return Ok(started);
            }
            tokio::select! { biased;
                _ = self.stop.cancelled() => return Err(Error::forbidden()),
                _ = tokio::time::sleep_until(cutoff) => return Err(Error::new("authority-busy", "Original native return begin admission ended")),
                _ = changes.changed(true) => {},
            }
        }
    }
    async fn apply_consultation_return(
        self: &Arc<Self>,
        credential: String,
        command: TransitionCommand,
        record: String,
    ) -> Result<()> {
        let saved = self
            .consultation_returns
            .lock()
            .map_err(|_| Error::storage())?
            .get(&record)
            .cloned();
        if let Some(receipt) = saved {
            return self
                .settle_consultation_return(receipt, ReturnCapture::Retained)
                .await;
        }
        let origin = retry_metadata(&self.media.store, &self.stop, || {
            let store = self.media.store.clone();
            let credential = credential.clone();
            let command = command.clone();
            store_call(move || store.native_consultation_return_origin(&credential, command))
        })
        .await.map_err(|error|{tracing::debug!(target:"connect_service::canonical_consultation",stage="return-origin",code=%error.code,"Native return refused");error})?;
        let (session, handle, start_receipt, original_receivers, retirements) = {
            let audiences = self
                .consultation_audiences
                .lock()
                .map_err(|_| Error::storage())?;
            let a = audiences
                .get(origin.consultation_record_id())
                .ok_or_else(Error::forbidden)?;
            (
                a.session.clone(),
                a.handle.clone(),
                a.receipt.clone(),
                a.original_receivers.clone(),
                a.retirements.clone(),
            )
        };
        if session != command.session_id
            || handle.audience().operation_id() != origin.consultation_record_id()
        {
            return Err(Error::forbidden());
        }
        tracing::debug!(target:"connect_service::canonical_consultation",stage="return-handle","Native return original handle matched");
        // A retained receipt only records a previous actual Core result. It cannot execute.
        retry_metadata(&self.media.store, &self.stop, || {
            let store = self.media.store.clone();
            let receipt = start_receipt.clone();
            store_call(move || store.record_native_consultation_applied(&receipt))
        })
        .await.map_err(|error|{tracing::debug!(target:"connect_service::canonical_consultation",stage="return-original-observation",code=%error.code,"Native return refused");error})?;
        let sid = SessionId::from_string(session);
        // A refused metadata reservation consumes its planning readers. Retry
        // with current sources and a fresh pure Core plan, never an old lease.
        // Attempt admission and the actual Core change remain outside this loop.
        let planning_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        let planning_until = Arc::new(AtomicI64::new(chrono::Utc::now().timestamp() + 5));
        let planning_wait = connect_store::AuthorityWait::new(Duration::from_secs(5));
        let _cancel_planning = planning_wait.cancel_on_drop();
        let mut changes = MovementWait::new(&self.media.store);
        let (lease, plan) = loop {
            changes.arm()?;
            if self.stop.is_cancelled()
                || tokio::time::Instant::now() >= planning_deadline
                || chrono::Utc::now().timestamp() >= planning_until.load(Ordering::Acquire)
            {
                return Err(Error::new(
                    "authority-busy",
                    "Original return planning admission ended",
                ));
            }
            let sources = self
                .media
                .scene_origins(&command.session_id)
                .map_err(|error|{tracing::debug!(target:"connect_service::canonical_consultation",stage="return-scene",?error,"Native return refused");Error::forbidden()})?;
            // Transport EOF can remove the receiver from this scene before
            // the original worker releases its Store lifetime. Wait outside
            // all readers, then re-plan and check every departure as usual.
            if let Some(retired) = pending_retirement(&retirements, &original_receivers, |id| {
                sources.iter().any(|s| s.runtime_connection_id() == id)
            }) {
                tracing::debug!(target:"connect_service::canonical_consultation",stage="return-retirement","Waiting for original receiver retirement");
                tokio::select! { biased;
                    _ = self.stop.cancelled() => return Err(Error::forbidden()),
                    _ = tokio::time::sleep_until(planning_deadline) =>
                        return Err(Error::new("authority-busy", "Original receiver retirement pending")),
                    _ = retired.cancelled() => continue,
                }
            }
            let sips = self
                .media
                .scene_sip_origins(&command.session_id)
                .map_err(|_| Error::forbidden())?;
            let store = self.media.store.clone();
            let read_origin = origin.clone();
            let read_sources = sources.clone();
            let read_sips = sips.clone();
            let captured_cap = planning_until.clone();
            let current_wait = planning_wait.clone();
            let stop = self.stop.clone();
            let resolved = changes
                .turn(joined_return_control(
                    self,
                    &planning_wait,
                    planning_deadline,
                    move || {
                        if stop.is_cancelled() {
                            return Err(Error::forbidden());
                        }
                        let mut cap = captured_cap.load(Ordering::Acquire);
                        let result = store.native_return_planning_read_with_wait(
                            &read_origin,
                            &read_sources,
                            &read_sips,
                            &mut cap,
                            &current_wait,
                        );
                        captured_cap.fetch_min(cap, Ordering::AcqRel);
                        result
                    },
                ))
                .await;
            let read = match resolved {
                Ok(read) => read,
                Err(error) if error.code == "authority-busy" => {
                    tracing::debug!(target:"connect_service::canonical_consultation", stage="return-read", code=%error.code,
                        "Original return planning admission deferred");
                    return_planning_pause(
                        &self.stop,
                        planning_deadline,
                        &planning_until,
                        &mut changes,
                    )
                    .await?;
                    continue;
                }
                Err(error) => return Err(error),
            };
            planning_until.fetch_min(read.expires_at(), Ordering::AcqRel);
            if self.stop.is_cancelled() || tokio::time::Instant::now() >= planning_deadline {
                return Err(Error::forbidden());
            }
            let revision = self
                .core
                .audio_audience_revision(&sid)
                .map_err(|error| {tracing::debug!(target:"connect_service::canonical_consultation",stage="return-revision",?error,"Native return planning refused");Error::forbidden()})?;
            let plan = self
                .core
                .plan_restore_staged_audio_audience(
                    &sid,
                    handle.audience(),
                    origin.record_id().into(),
                    revision,
                )
                .map_err(|error|{tracing::debug!(target:"connect_service::canonical_consultation",stage="return-plan",?error,"Native return refused");Error::forbidden()})?;
            tracing::debug!(target:"connect_service::canonical_consultation",stage="return-planned",current=read.current(),source_count=sources.len(),receiver_count=plan.expected_receiver_revisions().len(),"Native return planning snapshot");
            // EOF can remove a receiver from Core before its original Store
            // lifetime/registry retirement is observed. This is still pure
            // planning: release every reader and retry fresh metadata rather
            // than reserve a plan against different source incarnations.
            // Store's exact selection/revision checks remain mandatory below.
            let current = sources
                .iter()
                .map(|source| source.runtime_connection_id())
                .chain(sips.iter().map(|source| source.runtime_connection_id()))
                .collect::<BTreeSet<_>>();
            let planned = plan
                .expected_receiver_revisions()
                .keys()
                .map(|id| id.as_str())
                .collect::<BTreeSet<_>>();
            if current != planned {
                tracing::debug!(target:"connect_service::canonical_consultation",stage="return-scene-pending",code="authority-busy",source_count=current.len(),receiver_count=planned.len(),"Native return planning observations differ");
                drop(read);
                return_planning_pause(&self.stop, planning_deadline, &planning_until, &mut changes)
                    .await?;
                continue;
            }
            let mut intent = descriptor(&plan)?;
            intent["consultation_record_id"] = serde_json::json!(origin.consultation_record_id());
            intent["restore"] = serde_json::json!(true);
            intent["known_departed_connections"] = serde_json::json!(original_receivers
                .iter()
                .filter(|id| !plan
                    .expected_receiver_revisions()
                    .keys()
                    .any(|current| current.as_str() == id.as_str()))
                .collect::<Vec<_>>());
            let store = self.media.store.clone();
            let original_until = planning_until.load(Ordering::Acquire);
            let reserve_wait = planning_wait.clone();
            let stop = self.stop.clone();
            let reservation = changes
                .turn(joined_return_control(
                    self,
                    &planning_wait,
                    planning_deadline,
                    move || {
                        if stop.is_cancelled() || tokio::time::Instant::now() >= planning_deadline {
                            return Err(Error::forbidden());
                        }
                        store.prepare_native_consultation_return_with_wait(
                            read.drain_readers_on_contention(),
                            intent,
                            original_until,
                            &reserve_wait,
                        )
                    },
                ))
                .await
                .inspect_err(|error| {
                    // Restrict tracing to known categories. Refusals can contain
                    // details about the original audience and its credentials.
                    let reason = match error.message.as_str() {
                        "Native return stream revision changed" => "stream-revision",
                        "Native return departures differ from the original context" => "departures",
                        "Native return receiver and source sets differ" => "receivers",
                        _ => "reservation",
                    };
                    tracing::debug!(target:"connect_service::canonical_consultation",stage="return-reserve",code=%error.code, reason,
                        "Native return reservation refused");
                })?;
            match reservation {
                connect_store::NativeConsultationReturnPreparation::Deferred(error) => {
                    tracing::debug!(target:"connect_service::canonical_consultation",stage="return-prepare",code=%error.code,
                        "Original return reservation deferred before DML");
                    return_planning_pause(
                        &self.stop,
                        planning_deadline,
                        &planning_until,
                        &mut changes,
                    )
                    .await?;
                }
                connect_store::NativeConsultationReturnPreparation::NoWork => return Ok(()),
                // Even after a cancellation race this SAME durable reservation
                // leaves planning exactly once. Begin owns its current refusal.
                connect_store::NativeConsultationReturnPreparation::Reserved(lease) => {
                    break (lease, plan)
                }
            }
        };
        let (attempt, read) = self.begin_original_return(Arc::new(lease)).await?;
        tracing::debug!(target:"connect_service::canonical_consultation",stage="return-issued","Native restoration attempt issued");
        let remaining = (read.expires_at() - chrono::Utc::now().timestamp()).max(0) as u64;
        // Subscribe before the restore can make the private transport
        // retire. Its separate durable writer does not advance MovementWait.
        let retirement = candidate_retirement(&retirements, read.native_candidate_runtime_id());
        let invocation = AudienceInvocation {
            policy: self.media.clone(),
            plan: plan.clone(),
            read: AudienceRead::Return(Arc::new(read)),
            cancel: self.stop.child_token(),
        };
        let id = crate::canonical_consultation::live::original(origin.record_id())?;
        let (applied, unknown) = (Report::ReturnApplied(id.clone()), Report::ReturnUnknown(id));
        // A lock that Core found held for a moment refuses the switch and
        // changes nothing. That may not end the return: the same attempt is
        // tried again as soon as the lock is free, until its own deadline.
        let until = tokio::time::Instant::now() + Duration::from_secs(remaining);
        let mut busy = MovementWait::new(&self.media.store);
        let actual = loop {
            let armed = busy.arm();
            let attempt = busy
                .turn(self.core.change_staged_audio_audience_with_held(
                    &sid,
                    plan.clone(),
                    until,
                    invocation.cancel.clone(),
                    &invocation,
                ))
                .await;
            let refused = match attempt {
                Err(error) if crate::canonical_runtime::audience_switch_busy(&error) => error,
                done => break done,
            };
            if armed.is_err() {
                break Err(refused);
            }
            tracing::debug!(target: "connect_service::canonical_consultation",
                stage = "return-core", ?refused, "The media core was busy and nothing has changed");
            tokio::select! { biased;
                _ = invocation.cancel.cancelled() => break Err(refused),
                _ = tokio::time::sleep_until(until) => break Err(refused),
                _ = busy.changed(true) => {}
            }
        };
        let (outcome, handle) = match actual {
            Ok(result) => result,
            Err(error) => {
                tracing::debug!(target:"connect_service::canonical_consultation",stage="return-core",?error,"Actual native return did not complete");
                drop(invocation);
                self.tell_session(sid.as_str(), origin.consultation_record_id(), unknown);
                let attempt = Arc::new(attempt);
                settle_return_recording(MovementWait::new(&self.media.store), &self.stop, || {
                    let store = self.media.store.clone();
                    let attempt = attempt.clone();
                    self.owned_store_call(move || {
                        store.native_consultation_return_uncertain(&attempt)
                    })
                })
                .await?;
                return Err(Error::new(
                    "reconciliation-required",
                    "Native restoration attempt is uncertain",
                ));
            }
        };
        // Core has restored the call. A failed record cannot undo that.
        self.tell_session(sid.as_str(), origin.consultation_record_id(), applied);
        let observation = outcome_record(&outcome);
        let receipt = AppliedReturn {
            receipt: Arc::new(attempt.applied(
                observation,
                crate::canonical_runtime::capture_audience_metadata(handle.commit())?,
            )?),
            retirement,
        };
        self.consultation_returns
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(origin.record_id().into(), receipt.clone());
        let capture = if self.carry_audio_audience_commit(handle.commit(), &invocation) {
            ReturnCapture::Carried
        } else {
            ReturnCapture::ConfirmationLost
        };
        drop(invocation);
        #[cfg(feature = "test-support")]
        self.media
            .await_replacement_projection_for_test(
                &format!("private-return:{}", origin.request().operation_id),
                false,
                tokio::time::Instant::now() + Duration::from_secs(20),
                &self.stop,
            )
            .await?;
        self.settle_consultation_return(receipt, capture).await
    }
    async fn settle_consultation_return(
        &self,
        applied: AppliedReturn,
        capture: ReturnCapture,
    ) -> Result<()> {
        let AppliedReturn {
            receipt,
            mut retirement,
        } = applied;
        // A retained receipt may have been saved before its first recording
        // succeeded. Both paths record here, then retry only retirement.
        let recording = retry_metadata(&self.media.store, &self.stop, || {
            let store = self.media.store.clone();
            let receipt = receipt.clone();
            self.owned_store_call(move || store.record_native_consultation_return_applied(&receipt))
        });
        capture.record(recording, &self.stop).await.inspect_err(|error| {
            tracing::debug!(target:"connect_service::canonical_consultation",stage="return-capture",code=%error.code,"Native restoration recording stopped");
        })?;
        tracing::debug!(target:"connect_service::canonical_consultation",stage="return-recorded","Native restoration captured");
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        let mut events = MovementWait::new(&self.media.store);
        loop {
            events.arm()?;
            let store = self.media.store.clone();
            let proof = receipt.clone();
            let contention =
                match events
                    .turn(self.owned_store_call(move || {
                        store.complete_native_consultation_return(&proof)
                    }))
                    .await
                {
                    Ok(Some(_)) => return Ok(()),
                    Ok(None) => false,
                    // Same retained historical receipt, never another Core restore.
                    Err(error)
                        if matches!(
                            error.code.as_str(),
                            "authority-busy" | "storage-unavailable" | "capacity-exceeded"
                        ) =>
                    {
                        error.code != "capacity-exceeded"
                    }
                    Err(error) => return Err(error),
                };
            if tokio::time::Instant::now() >= deadline {
                return Err(Error::new(
                    "reconciliation-required",
                    "Native private retirement is not yet observed",
                ));
            }
            tokio::select! { biased;
                _ = self.stop.cancelled() => return Err(Error::forbidden()),
                _ = tokio::time::sleep_until(deadline) => return Err(Error::new(
                    "reconciliation-required", "Native private retirement is not yet observed")),
                _ = settlement_changed(&mut retirement, &mut events, contention) => {}
            }
        }
    }
}

fn candidate_retirement(
    retirements: &ReceiverRetirements,
    candidate: Option<&str>,
) -> Option<CancellationToken> {
    let id = candidate?;
    let (_, worker) = retirements.iter().find(|(port, _)| port == id)?;
    worker.upgrade()?.notice()
}

async fn settlement_changed(
    retirement: &mut Option<CancellationToken>,
    events: &mut MovementWait<'_>,
    contention: bool,
) {
    if let Some(commit) = retirement.as_ref() {
        // Only the original worker signals after a successful retirement
        // commit or its confirmed replay. Consume the hint once, then the
        // Store must still prove the exact released generation and command.
        tokio::select! { biased;
            _ = commit.cancelled() => *retirement = None,
            _ = events.changed(contention) => {}
        }
    } else {
        events.changed(contention).await;
    }
}

fn pending_retirement(
    retirements: &ReceiverRetirements,
    original_receivers: &BTreeSet<String>,
    present: impl Fn(&str) -> bool,
) -> Option<tokio_util::sync::CancellationToken> {
    retirements.iter().find_map(|(id, worker)| {
        if !original_receivers.contains(id) || present(id) {
            return None;
        }
        worker.upgrade()?.notice().filter(|n| !n.is_cancelled())
    })
}

enum ReturnCapture {
    Carried,
    ConfirmationLost,
    Retained,
}

impl ReturnCapture {
    async fn record<T>(
        self,
        recording: impl std::future::Future<Output = Result<T>>,
        stop: &tokio_util::sync::CancellationToken,
    ) -> Result<()> {
        // Preserve the actual Core outcome even if confirmation was lost.
        recording.await?;
        if matches!(self, Self::ConfirmationLost) {
            return Err(Error::new(
                "native-confirmation-lost",
                "Native return confirmation could not follow the actual audience commit",
            ));
        }
        if stop.is_cancelled() {
            return Err(Error::forbidden());
        }
        Ok(())
    }
}

// Both current planning and reservation keep one original wait/cancellation
// owner. Join the SAME callback on stop/expiry; never detach or discard a late
// Reserved result that already owns durable metadata custody.
async fn joined_return_control<T: Send + 'static>(
    runtime: &Runtime,
    wait: &connect_store::AuthorityWait,
    deadline: tokio::time::Instant,
    call: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    let pending = runtime.owned_store_call(call);
    tokio::pin!(pending);
    tokio::select! { biased;
        result = &mut pending => result,
        _ = runtime.stop.cancelled() => { wait.cancel(); pending.await },
        _ = tokio::time::sleep_until(deadline) => { wait.cancel(); pending.await },
    }
}
async fn return_planning_pause(
    stop: &tokio_util::sync::CancellationToken,
    deadline: tokio::time::Instant,
    until: &AtomicI64,
    changes: &mut MovementWait<'_>,
) -> Result<()> {
    if chrono::Utc::now().timestamp() >= until.load(Ordering::Acquire) {
        return Err(Error::new(
            "authority-busy",
            "Original return planning facts expired",
        ));
    }
    tokio::select! { biased;
        _ = stop.cancelled() => Err(Error::forbidden()),
        _ = tokio::time::sleep_until(deadline) => Err(Error::new("authority-busy", "Original return planning admission ended")),
        _ = changes.changed(true) => Ok(()),
    }
}

// Only historical metadata retries. The original worker owns the SAME attempt
// after all cut/IO aliases leave, and never invokes another physical restore.
pub(crate) async fn settle_return_recording<T, F, Fut>(
    mut changes: MovementWait<'_>,
    stop: &tokio_util::sync::CancellationToken,
    mut record: F,
) -> Result<T>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T>>,
{
    loop {
        if stop.is_cancelled() {
            return Err(Error::forbidden());
        }
        changes.arm()?;
        match changes.turn(record()).await {
            Err(error)
                if matches!(
                    error.code.as_str(),
                    "authority-busy" | "storage-unavailable" | "capacity-exceeded"
                ) =>
            {
                tokio::select! { biased;
                    _ = stop.cancelled() => return Err(error),
                    _ = changes.changed(error.code!="capacity-exceeded") => {},
                }
            }
            result => return result,
        }
    }
}
#[cfg(test)]
mod return_recording_tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    #[test]
    fn return_waits_for_only_the_absent_original_transport_to_commit() {
        use crate::canonical_media::PhysicalRetirement;
        let transport = Arc::new(PhysicalRetirement::default());
        let replaced = Arc::new(PhysicalRetirement::default());
        let peers = BTreeSet::from(["remote".to_owned(), "successor".to_owned()]);
        let notices: ReceiverRetirements = vec![
            ("former".into(), Arc::downgrade(&replaced).into()),
            ("remote".into(), Arc::downgrade(&transport).into()),
        ];
        assert!(pending_retirement(&notices, &peers, |id| id == "remote").is_none());
        let eof = tokio_util::sync::CancellationToken::new();
        transport.bind(&eof);
        eof.cancel();
        let pending = pending_retirement(&notices, &peers, |_| false).unwrap();
        replaced.committed();
        assert!(
            !pending.is_cancelled(),
            "EOF and another worker cannot settle this release"
        );
        transport.committed();
        assert!(
            pending.is_cancelled(),
            "a commit before await must be retained"
        );
        assert!(pending_retirement(&notices, &peers, |_| false).is_none());
        drop(transport);
        assert!(notices[1].1.upgrade().is_none());
    }

    #[tokio::test]
    async fn candidate_commit_wakes_fresh_and_retained_returns_without_a_store_change() {
        use crate::canonical_media::PhysicalRetirement;
        let candidate = Arc::new(PhysicalRetirement::default());
        let other = Arc::new(PhysicalRetirement::default());
        let notices: ReceiverRetirements = vec![
            ("other".into(), Arc::downgrade(&other).into()),
            ("private".into(), Arc::downgrade(&candidate).into()),
        ];
        assert!(candidate_retirement(&notices, None).is_none());
        assert!(candidate_retirement(&notices, Some("missing")).is_none());
        let mut fresh = candidate_retirement(&notices, Some("private"));
        let mut retained = fresh.clone();
        let eof = CancellationToken::new();
        candidate.bind(&eof);
        eof.cancel();
        other.committed();
        let mut events = MovementWait::Inject(false);
        {
            let waiting = settlement_changed(&mut fresh, &mut events, false);
            tokio::pin!(waiting);
            tokio::select! { biased;
                _ = &mut waiting => panic!("EOF or an unrelated commit woke settlement"),
                _ = std::future::ready(()) => {}
            }
            candidate.committed();
            tokio::select! { biased;
                _ = &mut waiting => {}
                _ = std::future::ready(()) => panic!("Original commit did not wake settlement"),
            }
        }
        assert!(fresh.is_none());
        drop(candidate);
        tokio::select! { biased;
            _ = settlement_changed(&mut retained, &mut events, false) => {}
            _ = std::future::ready(()) => panic!("Replay lost the original commit"),
        }
        assert!(retained.is_none());
        tokio::select! { biased;
            _ = settlement_changed(&mut retained, &mut events, false) => panic!("Repeated wake"),
            _ = std::future::ready(()) => {}
        }
    }

    #[tokio::test]
    async fn fresh_and_retained_returns_record_once_before_retirement() {
        use ReturnCapture::{Carried, ConfirmationLost, Retained};
        for (capture, stopped, expected) in [
            (Carried, false, None),
            (Retained, false, None),
            (ConfirmationLost, false, Some("native-confirmation-lost")),
            (Carried, true, Some("forbidden")),
            (ConfirmationLost, true, Some("native-confirmation-lost")),
        ] {
            let stop = tokio_util::sync::CancellationToken::new();
            let mut calls = 0;
            let recording = async {
                calls += 1;
                if stopped {
                    stop.cancel();
                }
                Ok(())
            };
            let result = capture.record(recording, &stop).await;
            assert_eq!(calls, 1);
            assert_eq!(result.as_ref().err().map(|e| e.code.as_str()), expected);
        }
    }

    #[tokio::test]
    async fn original_return_capture_stays_owned_through_temporary_recording_pressure() {
        struct Original(Arc<AtomicUsize>);
        impl Drop for Original {
            fn drop(&mut self) {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
        }
        let drops = Arc::new(AtomicUsize::new(0));
        let capture = Arc::new(Original(drops.clone()));
        let original = capture.clone();
        let calls = AtomicUsize::new(0);
        settle_return_recording(
            MovementWait::Inject(true),
            &tokio_util::sync::CancellationToken::new(),
            || {
                assert!(Arc::ptr_eq(&capture, &original));
                let n = calls.fetch_add(1, Ordering::SeqCst);
                std::future::ready(match n {
                    0 => Err(Error::new("authority-busy", "Original reader drains")),
                    1 => Err(Error::storage()),
                    2 => Err(Error::new("capacity-exceeded", "Original journal full")),
                    _ => Ok(()),
                })
            },
        )
        .await
        .unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 4);
        assert_eq!(drops.load(Ordering::SeqCst), 0);
        drop(original);
        drop(capture);
        assert_eq!(drops.load(Ordering::SeqCst), 1);
    }
    #[tokio::test]
    async fn return_recording_stops_on_runtime_stop_or_permanent_refusal() {
        for code in [
            "authority-busy",
            "storage-unavailable",
            "capacity-exceeded",
            "forbidden",
        ] {
            let stop = tokio_util::sync::CancellationToken::new();
            let calls = AtomicUsize::new(0);
            let result: Result<()> =
                settle_return_recording(MovementWait::Inject(true), &stop, || {
                    calls.fetch_add(1, Ordering::SeqCst);
                    stop.cancel();
                    std::future::ready(Err(Error::new(code, "Original outcome")))
                })
                .await;
            assert_eq!(result.unwrap_err().code, code);
            assert_eq!(calls.load(Ordering::SeqCst), 1);
        }
    }
}
