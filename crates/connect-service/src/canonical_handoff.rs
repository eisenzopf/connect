//! Owned native handoff: actual opaque Core plan, one attempt and captured facts.
mod managed_final;
use crate::{
    authentication::canonical_principal,
    canonical_consultation::{descriptor, retry_metadata, store_call},
    canonical_media::handoff::HandoffInvocation,
    canonical_runtime::Runtime,
};
use connect_protocol::{
    transitions::{OutgoingDisposition, TransitionCommand},
    Error, Result,
};
use rvoip_core::{
    ids::{ConnectionId, SessionId},
    orchestrator::participant_control::ParticipantControlError,
    participant::ParticipantRole,
    staged_streams::StreamControlError,
    staged_streams::{
        audience::AudioAudienceHandle,
        handoff::{AudioHandoffHandle, AudioHandoffRequest, OldHandoffDisposition},
    },
};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::Duration,
};
pub(crate) struct AppliedHandoff {
    result_capacity: crate::orchestration_owner::effects::HandoffReceipt,
    receipt: Arc<connect_store::NativeHandoffApplied>,
    handle: AudioHandoffHandle,
    session: String,
    audience_revision: u64,
    members: BTreeSet<ConnectionId>,
}
struct Job {
    runtime: std::sync::Weak<Runtime>,
    record: String,
}
impl Drop for Job {
    fn drop(&mut self) {
        if let Some(r) = self.runtime.upgrade() {
            r.consultation_jobs
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .remove(&self.record);
        }
    }
}
fn denied<T>(_: T) -> Error {
    Error::forbidden()
}
// Snapshot and publication guards never wait while a Store reader or cut Writer is held.
fn try_role_turn(role: &tokio::sync::Mutex<()>) -> Result<tokio::sync::MutexGuard<'_, ()>> {
    role.try_lock()
        .map_err(|_| Error::new("authority-busy", "Handoff Session role is in use"))
}

async fn snapshot_after_read<T>(
    role: &tokio::sync::Mutex<()>,
    read: impl std::future::Future<Output = Result<T>>,
) -> Result<(T, tokio::sync::MutexGuard<'_, ()>)> {
    let snapshot = read.await?;
    Ok((snapshot, try_role_turn(role)?))
}

fn plan_error(error: ParticipantControlError) -> Error {
    match error {
        ParticipantControlError::Media(StreamControlError::NotReady) => Error::new(
            "not-ready",
            "Incoming native audio is not ready for handoff",
        ),
        ParticipantControlError::Unsupported
        | ParticipantControlError::Media(StreamControlError::Unsupported) => Error::new(
            "unsupported-media-profile",
            "Native handoff is unavailable for this media profile",
        ),
        other => denied(other),
    }
}
fn role(value: &ParticipantRole) -> String {
    match value {
        ParticipantRole::Custom(s) => s.clone(),
        ParticipantRole::Observer => "observer".into(),
        other => format!("{other:?}").to_lowercase(),
    }
}
impl Runtime {
    pub(crate) fn queue_handoff(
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
            runtime: Arc::downgrade(self),
            record: record.clone(),
        };
        work.spawn(async move {
            let _job = job;
            let until=tokio::time::Instant::now()+Duration::from_secs(30);
            let outcome=loop {
                // A planning-only readiness miss owns no reader or role fence
                // while waiting. Recheck the original intent and independent
                // current physical grants before every bounded retry.
                let outcome=runtime.apply_handoff(credential.clone(),command.clone(),record.clone()).await;
                if outcome.as_ref().is_err_and(|e|e.code=="not-ready") && tokio::time::Instant::now()<until {
                    tokio::select! {biased; _=runtime.stop.cancelled()=>return, _=tokio::time::sleep(Duration::from_millis(100))=>{}}
                    continue;
                }
                break outcome;
            };
            if let Err(error) = outcome {
                if matches!(
                    error.code.as_str(),
                    "unsupported-media-profile"
                        | "capacity-exceeded"
                        | "private-context-required"
                        | "invalid-request"
                        | "forbidden"
                        | "conflict"
                ) {
                    let recorded = retry_metadata(&runtime.stop, || {
                        let store = runtime.media.store.clone();
                        let credential = credential.clone();
                        let command = command.clone();
                        let code = error.code.clone();
                        store_call(move || {
                            store.fail_native_handoff_preflight(&credential, command, &code)
                        })
                    })
                    .await;
                    if let Err(refusal) = recorded {
                        tracing::debug!(target:"connect_service::canonical_handoff",code=%refusal.code,"Native handoff preflight refusal recording deferred");
                    }
                }
                tracing::debug!(target:"connect_service::canonical_handoff",code=%error.code,"Native handoff did not complete");
            }
        });
    }
    // These upstream cold planning APIs take synchronous model/scene locks.
    // Run this entire read-only operation in the scoped blocking worker.
    fn read_handoff_plan(
        &self,
        credential: &str,
        origin: &connect_store::NativeHandoffOrigin,
        command: &TransitionCommand,
        record: &str,
        previous: Option<AudioAudienceHandle>,
    ) -> Result<(
        connect_store::NativeHandoffRead,
        rvoip_core::orchestrator::participant_control::ManagedAudioHandoffPlan,
        rvoip_core::AuthenticatedPrincipal,
    )> {
        let sid = SessionId::from_string(command.session_id.clone());
        let sources = self
            .media
            .scene_origins(&command.session_id)
            .map_err(denied)?;
        let store = &self.media.store;
        let read = store.try_native_handoff_read(origin, &sources)?;
        let actor = read.caller().actor.identity_id.clone();
        let ctx = read.context().clone();
        let source = sources
            .iter()
            .find(|s| Some(s.connection_id()) == ctx.source_connection_id.as_deref())
            .ok_or_else(Error::forbidden)?;
        let incoming = sources
            .iter()
            .find(|s| Some(s.connection_id()) == ctx.target_connection_id.as_deref())
            .ok_or_else(Error::forbidden)?;
        let remote = sources
            .iter()
            .find(|s| s.connection_id() == ctx.retained_connection_id)
            .ok_or_else(Error::forbidden)?;
        let desired = read
            .media(source.connection_id(), None)
            .ok_or_else(Error::forbidden)?
            .target()
            .presence_role
            .clone();
        let independent = read
            .media(incoming.connection_id(), None)
            .ok_or_else(Error::forbidden)?
            .target()
            .handoff_preparation;
        let selection = read.into_selection()?;
        if self.stop.is_cancelled() {
            return Err(Error::forbidden());
        }
        // Select only the actual committed audience containing this source.
        // Receiver pins include quarantined ports and are not membership.
        // Core rechecks the opaque handle's scene, group and incarnations;
        // this metadata never supplies authority or restores an old route.
        let previous = if previous.is_some() {
            previous
        } else {
            self.handoffs
                .lock()
                .map_err(|_| Error::storage())?
                .values()
                .filter(|a| {
                    a.session == command.session_id
                        && a.members.contains(&ConnectionId::from_string(
                            source.runtime_connection_id().to_owned(),
                        ))
                })
                .max_by_key(|a| a.audience_revision)
                .map(|a| a.handle.audience().clone())
        };
        let request = AudioHandoffRequest {
            operation_id: record.to_owned(),
            expected_revision: self.core.audio_audience_revision(&sid).map_err(denied)?,
            old: ConnectionId::from_string(source.runtime_connection_id().to_owned()),
            retained: ConnectionId::from_string(remote.runtime_connection_id().to_owned()),
            admitted: ConnectionId::from_string(incoming.runtime_connection_id().to_owned()),
            old_disposition: if ctx.outgoing == OutgoingDisposition::Observe {
                OldHandoffDisposition::Observer
            } else {
                OldHandoffDisposition::Leave
            },
        };
        let revision = self
            .core
            .try_participant_revision(&sid)
            .map_err(crate::canonical_runtime::participant_observation_error)?;
        let role = crate::canonical_runtime::participant_role(&desired);
        let plan = if independent {
            let preparation = self
                .media
                .entry(&request.admitted)
                .map_err(denied)?
                .preparation()
                .map_err(|_| Error::new("not-ready", "Incoming native preparation is not ready"))?;
            self.core.plan_staged_prepared_audio_handoff(
                &sid,
                revision,
                record.to_owned(),
                role,
                preparation.audience(),
                previous.as_ref(),
                request,
            )
        } else {
            let previous = previous.as_ref().ok_or_else(|| {
                Error::new(
                    "unsupported-media-profile",
                    "Native handoff requires its own target preparation",
                )
            })?;
            self.core.plan_staged_audio_handoff(
                &sid,
                revision,
                record.to_owned(),
                role,
                previous,
                request,
            )
        }
        .map_err(plan_error)?;
        // Re-read the same original selection after grant-free Core planning.
        // A changed role, preparation mode, actor or operation invalidates this plan.
        let principal =
            canonical_principal(&store.credential_metadata(credential)?).map_err(denied)?;
        let fresh = selection.read(store)?;
        let same_role = fresh
            .media(source.connection_id(), None)
            .is_some_and(|view| view.target().presence_role == desired);
        let same_mode = fresh
            .media(incoming.connection_id(), None)
            .is_some_and(|view| view.target().handoff_preparation == independent);
        if self.stop.is_cancelled()
            || fresh.context() != &ctx
            || !same_role
            || !same_mode
            || actor != principal.subject
            || fresh.caller().actor.identity_id != principal.subject
        {
            return Err(Error::forbidden());
        }
        Ok((fresh, plan, principal))
    }

    async fn apply_handoff(
        self: &Arc<Self>,
        credential: String,
        command: TransitionCommand,
        record: String,
    ) -> Result<()> {
        if let Some((capacity, attempt)) = self.control_owners.uncertain_handoff(&record) {
            return self.settle_uncertain_handoff(capacity, attempt).await;
        }
        let saved = self
            .handoffs
            .lock()
            .map_err(|_| Error::storage())?
            .get(&record)
            .map(|a| (a.receipt.clone(), a.result_capacity.clone()));
        if let Some((receipt, result_capacity)) = saved {
            return self.settle_handoff(receipt, result_capacity).await;
        }
        let (origin, context) = retry_metadata(&self.stop, || {
            let store = self.media.store.clone();
            let key = credential.clone();
            let c = command.clone();
            store_call(move || {
                let origin = store.native_handoff_origin(&key, c)?;
                let context = store.native_handoff_context(&origin)?;
                Ok((origin, context))
            })
        })
        .await?;
        let previous = if let Some(parent) = context.consultation_record_id.as_ref() {
            let audiences = self
                .consultation_audiences
                .lock()
                .map_err(|_| Error::storage())?;
            let a = audiences.get(parent).ok_or_else(Error::forbidden)?;
            if a.session != command.session_id || a.handle.audience().operation_id() != parent {
                return Err(Error::forbidden());
            }
            Some(a.handle.audience().clone())
        } else {
            None
        };
        let sid = SessionId::from_string(command.session_id.clone());
        let role_projection = self.role_scopes.session(&command.session_id)?;
        // A Session already changing roles may remain pending before preparation.
        // Hold no snapshot or database connection during that wait.
        tokio::select! { biased;
            _ = self.stop.cancelled() => return Err(Error::forbidden()),
            role = role_projection.lock() => drop(role),
        }
        let permit = self
            .control_owners
            .try_reserve_handoff(origin.tenant(), &context.conversation_id, &record)
            .map_err(|_| {
                Error::new(
                    "capacity-exceeded",
                    "Native handoff worker capacity exhausted before preparation",
                )
            })?;
        let (read, plan, principal) = retry_metadata(&self.stop, || async {
            let runtime = self.clone();
            let pin = permit.worker_pin();
            let credential = credential.clone();
            let origin = origin.clone();
            let command = command.clone();
            let record = record.clone();
            let previous = previous.clone();
            let ((read, plan, principal), _role) = snapshot_after_read(
                &role_projection,
                store_call(move || {
                    let _pin = pin;
                    runtime.read_handoff_plan(&credential, &origin, &command, &record, previous)
                }),
            )
            .await?;
            if self.stop.is_cancelled() || !read.current() {
                return Err(Error::forbidden());
            }
            let revision = self
                .core
                .try_participant_revision(&sid)
                .map_err(crate::canonical_runtime::participant_observation_error)?;
            if revision != plan.expected_participant_revision() {
                return Err(Error::new(
                    "authority-busy",
                    "Handoff model changed during planning",
                ));
            }
            Ok((read, plan, principal))
        })
        .await?;
        // Store validates the captured selection again under its own authority.
        // The native commit reacquires the Session scope and checks the Core revision.
        let mut intent = descriptor(plan.media().audience())?;
        let members = plan
            .media()
            .audience()
            .request()
            .private_connections
            .clone();
        let request = plan.media().request();
        intent["handoff"] = serde_json::json!({"outgoing":request.old.as_str(),"incoming":request.admitted.as_str(),"retained":request.retained.as_str(),"participant_revision":plan.expected_participant_revision(),"incoming_role":role(plan.incoming_role()),"disposition":if request.old_disposition==OldHandoffDisposition::Observer{"observe"}else{"leave"}});
        let store = self.media.store.clone();
        let pin = permit.worker_pin();
        let Some(lease) = store_call(move || {
            let _pin = pin;
            store.prepare_native_handoff(read, intent)
        }).await?
        else {
            return Ok(());
        };
        let until = self.managed_publication_cutoff(
            &record,
            tokio::time::Instant::now() + Duration::from_secs(5),
        )?;
        let pin = permit.worker_pin();
        let (physical, result_capacity) = permit.run(lease, until, |lease, until| {
            self.commit_prepared_handoff(&sid, principal, plan, lease, until, pin)
        }).await?;
        let (attempt, outcome, handle, observed_custody, cleanup) = match physical {
            managed_final::Outcome::Uncertain { attempt, error } => {
                let attempt = Arc::new(attempt);
                result_capacity.remember_unknown(attempt.clone())?;
                tracing::debug!(target:"connect_service::canonical_handoff",code=%error.code,"Same started Handoff attempt remains uncertain; no planning retry");
                return self.settle_uncertain_handoff(result_capacity, attempt).await;
            }
            managed_final::Outcome::Published {
                attempt,
                outcome,
                handle,
                observed,
                cleanup,
            } => (attempt, outcome, handle, observed, cleanup),
        };
        let p = outcome
            .media
            .participant_handoff
            .as_ref()
            .ok_or_else(Error::storage)?;
        let observed = serde_json::json!({"operation_id":outcome.media.operation_id,"audience_revision":outcome.media.audience_revision,"receiver_revisions":outcome.media.receiver_revisions.iter().map(|(id,r)|(id.as_str(),*r)).collect::<BTreeMap<_,_>>(),"restored":outcome.media.restored,"departed_connections":outcome.media.departed_connections.iter().map(|id|id.as_str()).collect::<Vec<_>>(),"participant_replacement":null,"participant_handoff":{"session":p.session.as_str(),"operation_id":p.operation_id,"correlation_id":p.correlation_id,"revision":p.revision,"outgoing":p.outgoing.as_str(),"outgoing_epoch":p.outgoing_epoch,"incoming":p.incoming.as_str(),"incoming_epoch":p.incoming_epoch,"outgoing_role":p.outgoing_role.as_ref().map(role),"incoming_role":role(&p.incoming_role),"retained":p.retained.as_str(),"admitted":p.admitted.as_str(),"retired":p.retired.iter().map(|id|id.as_str()).collect::<Vec<_>>()}});
        let receipt = Arc::new(attempt.applied(
            observed,
            crate::canonical_runtime::capture_audience_metadata(handle.audience().commit())?,
        )?);
        let mut carry_failed = cleanup.is_err();
        for id in handle.audience().commit().connections() {
            if !outcome.retiring.contains(id)
                && self
                    .observe_native_audio_audience_commit(id, handle.audience().commit())
                    .is_err()
            {
                carry_failed = true;
            }
        }
        self.handoffs.lock().map_err(|_| Error::storage())?.insert(
            record,
            AppliedHandoff {
                result_capacity: result_capacity.clone(),
                receipt: receipt.clone(),
                handle,
                session: command.session_id.clone(),
                audience_revision: outcome.media.audience_revision,
                members,
            },
        );
        observed_custody.recorded();
        #[cfg(feature = "test-support")]
        self.media.await_replacement_projection_for_test(
            &format!("handoff:{}", command.operation_id),
            false,
            tokio::time::Instant::now() + Duration::from_secs(25),
            &self.stop,
        ).await?;
        self.settle_handoff(receipt, result_capacity).await?;
        if carry_failed {
            return Err(Error::new(
                "native-confirmation-lost",
                "Handoff applied but native confirmation could not follow",
            ));
        }
        Ok(())
    }
    async fn settle_uncertain_handoff(
        &self,
        capacity: crate::orchestration_owner::effects::HandoffReceipt,
        attempt: Arc<connect_store::NativeHandoffAttempt>,
    ) -> Result<()> {
        capacity.settle(attempt.attempt_binding(), retry_metadata(&self.stop, || {
            let store = self.media.store.clone();
            let attempt = attempt.clone();
            store_call(move || store.record_native_handoff_uncertain(&attempt))
        })).await?;
        Err(Error::new("reconciliation-required", "Native handoff attempt is uncertain"))
    }

    async fn settle_handoff(
        &self,
        receipt: Arc<connect_store::NativeHandoffApplied>,
        result_capacity: crate::orchestration_owner::effects::HandoffReceipt,
    ) -> Result<()> {
        result_capacity.settle(receipt.attempt_binding(), self.settle_original_handoff(&receipt)).await
    }

    async fn settle_original_handoff(&self, receipt: &Arc<connect_store::NativeHandoffApplied>) -> Result<()> {
        retry_metadata(&self.stop, || {
            let store = self.media.store.clone();
            let r = receipt.clone();
            store_call(move || store.record_native_handoff_applied(&r))
        })
        .await?;
        let complete = retry_metadata(&self.stop, || {
            let store = self.media.store.clone();
            let r = receipt.clone();
            store_call(move || store.complete_native_handoff(&r))
        })
        .await?;
        if complete.is_none() {
            return Err(Error::new(
                "reconciliation-required",
                "Known handoff awaits current role projection",
            ));
        }
        let handle = self
            .handoffs
            .lock()
            .map_err(|_| Error::storage())?
            .get(receipt.record_id())
            .map(|a| a.handle.clone());
        if let Some(handle) = handle {
            let _cleanup = handle
                .finish_local_media_cleanup(tokio::time::Instant::now() + Duration::from_secs(3))
                .await;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(flavor = "current_thread")]
    async fn pending_store_read_leaves_role_free_and_busy_role_releases_snapshot() {
        let role = Arc::new(tokio::sync::Mutex::new(()));
        let writer = Arc::new(tokio::sync::Semaphore::new(1));
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (return_tx, return_rx) = std::sync::mpsc::channel();
        let selected_role = role.clone();
        let selected_writer = writer.clone();
        let planning = tokio::spawn(async move {
            let read = store_call(move || {
                let held = selected_writer.try_acquire_owned().unwrap();
                entered_tx.send(()).unwrap();
                return_rx.recv_timeout(Duration::from_secs(5)).unwrap();
                Ok(held)
            });
            snapshot_after_read(&selected_role, read).await.map(|_| ())
        });
        entered_rx.await.unwrap();
        let role_change = role
            .try_lock()
            .expect("waiting for Store must leave the Session role available");
        assert_eq!(writer.available_permits(), 0);
        return_tx.send(()).unwrap();
        let error = tokio::time::timeout(Duration::from_secs(2), planning)
            .await
            .expect("a Store snapshot must never wait for the Session role")
            .unwrap()
            .unwrap_err();
        assert_eq!(error.code, "authority-busy");
        assert_eq!(writer.available_permits(), 1);
        drop(role_change);
        assert!(try_role_turn(&role).is_ok());
    }
}
