//! Owned native handoff: actual opaque Core plan, one attempt and captured facts.
mod managed_final;
mod parties;
use crate::{
    authentication::canonical_principal,
    canonical_consultation::{descriptor, retry_metadata, store_call, MovementWait},
    canonical_media::handoff::HandoffInvocation,
    canonical_runtime::Runtime,
};
use connect_protocol::{
    transitions::{OperationAction, OperationState, OutgoingDisposition, TransitionCommand},
    Error, Result,
};
use rvoip_core::{
    ids::{ConnectionId, SessionId},
    orchestrator::participant_control::ParticipantControlError,
    participant::ParticipantRole,
    staged_streams::StreamControlError,
    staged_streams::{
        audience::AudioAudienceHandle,
        handoff::{
            AudioHandoffHandle, AudioHandoffRequest, HandoffAudioWait, OldHandoffDisposition,
        },
    },
};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::Duration,
};
pub(super) fn session_observe(command: &TransitionCommand) -> bool {
    use connect_protocol::transitions::{RoleScope, TransitionIntent};
    matches!(
        &command.intent,
        TransitionIntent::Handoff {
            role_scope: RoleScope::Session,
            outgoing: OutgoingDisposition::Observe,
            ..
        }
    )
}

#[cfg(feature = "test-support")]
fn historical_sql_handoff_control(command: &TransitionCommand) -> bool {
    session_observe(command)
        && std::env::var("CONNECT_NATIVE_SESSION_HANDOFF_COMPARISON").as_deref() == Ok("current")
}

pub(super) fn pilot_mark(_name: &'static str) {
    #[cfg(feature = "test-support")]
    connect_store::native_handoff_pilot_for_test::mark(_name);
}

pub(super) fn pilot_scope<T>(_name: &'static str, body: impl FnOnce() -> T) -> T {
    #[cfg(feature = "test-support")]
    {
        connect_store::native_handoff_pilot_for_test::scope(_name, body)
    }
    #[cfg(not(feature = "test-support"))]
    body()
}

async fn handoff_store_call<T: Send + 'static>(
    stage: &'static str,
    body: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    store_call(move || pilot_scope(stage, body)).await
}

pub(crate) struct AppliedHandoff {
    result_capacity: crate::orchestration_owner::effects::HandoffReceipt,
    receipt: Arc<connect_store::NativeHandoffApplied>,
    handle: AudioHandoffHandle,
    session: String,
    audience_revision: u64,
    members: BTreeSet<ConnectionId>,
}
struct Job {
    runtime: crate::back_reference::BackRef<Runtime>,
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
fn try_role_turn<S>(role: &tokio::sync::Mutex<S>) -> Result<tokio::sync::MutexGuard<'_, S>> {
    role.try_lock()
        .map_err(|_| Error::new("authority-busy", "Handoff Session role is in use"))
}

/// The Session's role turn as one handoff takes it. A turn that is taken
/// refuses at once and no Store event tells when it is free again, so the
/// handoff waits for the turn itself before it tries once more.
pub(super) struct RoleTurns {
    scope: Arc<crate::canonical_runtime::role_scopes::Scope>,
    refused: std::sync::atomic::AtomicBool,
}
impl RoleTurns {
    pub(super) fn new(scope: Arc<crate::canonical_runtime::role_scopes::Scope>) -> Self {
        Self {
            scope,
            refused: false.into(),
        }
    }
    pub(super) fn try_turn(&self) -> Result<crate::canonical_runtime::role_scopes::Turn<'_>> {
        try_role_turn(&self.scope).inspect_err(|_| {
            self.refused
                .store(true, std::sync::atomic::Ordering::Release)
        })
    }
    /// The wait between two tries. After a refused turn it is for that turn
    /// alone: Store events say nothing about it, and trying again on each of
    /// them only finds the turn still taken. The turn is given back at once,
    /// so it is never held over a Store call. Returns whether it waited for
    /// the turn. With no refused turn `other` is the whole wait.
    pub(super) async fn pause(
        &self,
        until: tokio::time::Instant,
        stops: [&tokio_util::sync::CancellationToken; 2],
        other: impl std::future::Future<Output = Result<()>>,
    ) -> Result<bool> {
        if !self
            .refused
            .swap(false, std::sync::atomic::Ordering::AcqRel)
        {
            return other.await.map(|()| false);
        }
        drop(other);
        tokio::select! { biased;
            _ = stops[0].cancelled() => Err(Error::forbidden()),
            _ = stops[1].cancelled() => Err(Error::forbidden()),
            _ = tokio::time::sleep_until(until) => Err(Error::forbidden()),
            _ = self.scope.lock() => Ok(true),
        }
    }
}

async fn snapshot_after_read<T, S>(
    role: &tokio::sync::Mutex<S>,
    read: impl std::future::Future<Output = Result<T>>,
) -> Result<(T, tokio::sync::MutexGuard<'_, S>)> {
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
        // A lock of the scene was in use while Core planned. Nothing was
        // changed and Core recorded the lock's release, so the plan is made
        // again once it is free. A scene that differs from what the plan
        // expected (Conflict) stays a refusal.
        ParticipantControlError::Media(
            StreamControlError::MetadataBusy | StreamControlError::Backpressure,
        ) => Error::new("authority-busy", "Handoff scene is in use"),
        other => {
            // The caller is told only "forbidden". Keep what Core said.
            tracing::debug!(target: "connect_service::canonical_handoff",
                error = ?other, "Core refused the handoff plan");
            denied(other)
        }
    }
}
fn role(value: &ParticipantRole) -> String {
    match value {
        ParticipantRole::Custom(s) => s.clone(),
        ParticipantRole::Observer => "observer".into(),
        other => format!("{other:?}").to_lowercase(),
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum HandoffStage {
    Recovery,
    Origin,
    Role,
    ColdPlan,
    Prepare,
    Publication,
    Settlement,
}
fn preflight_read<T>(record: &str, phase: &'static str, result: Result<T>) -> Result<T> {
    result.inspect_err(|error| {
        tracing::debug!(target: "connect_service::canonical_handoff", record, phase,
            code=%error.code, detail=%error.message, "Original preflight observation refused");
    })
}

// Only the normal return of the original managed worker can supply
// this proof. A cancelled waiter, another in-flight Store worker or a
// possibly issued Begin must leave the original in recovery.
fn take_unstarted_lease<T>(
    mut lease: Arc<T>,
    entered: bool,
    stopped: bool,
    error: &Error,
) -> Option<Arc<T>> {
    if !entered || stopped || error.code == "reconciliation-required" {
        return None;
    }
    Arc::get_mut(&mut lease)?;
    Some(lease)
}

fn preflight_timeout() -> Error {
    Error::new(
        "preflight-timeout",
        "Native handoff scheduling deadline elapsed before preparation could be confirmed",
    )
}
fn temporary_preflight(error: &Error) -> bool {
    matches!(
        error.code.as_str(),
        "authority-busy" | "storage-unavailable" | "not-ready"
    )
}

// Only read-only work may retry unconditionally. After attempting durable
// Prepare, re-read the exact original before repeating any preparation. Once
// publication or settlement starts, that operation's own custody owns recovery.
async fn supervise_preflight<T, Run, Attempt, Probe, Observation>(
    record: &str,
    until: tokio::time::Instant,
    stop: &tokio_util::sync::CancellationToken,
    mut events: MovementWait<'_>,
    mut run: Run,
    mut still_accepted: Probe,
) -> Result<T>
where
    Run: FnMut(HandoffAudioWait) -> Attempt,
    Attempt: std::future::Future<Output = std::result::Result<T, (HandoffStage, Error)>>,
    Probe: FnMut() -> Observation,
    Observation: std::future::Future<Output = Result<bool>>,
{
    let mut verify_prepare = false;
    loop {
        if stop.is_cancelled() {
            return Err(Error::new("cancelled", "Native handoff worker stopped"));
        }
        if tokio::time::Instant::now() >= until {
            return Err(preflight_timeout());
        }
        events.arm()?;
        let audio = HandoffAudioWait::default();
        let failure = if verify_prepare {
            match still_accepted().await {
                Ok(true) => {
                    verify_prepare = false;
                    continue;
                }
                Ok(false) => {
                    return Err(Error::new(
                        "reconciliation-required",
                        "Recover the existing handoff by its original operation ID",
                    ))
                }
                Err(error) if temporary_preflight(&error) => (HandoffStage::Recovery, error),
                Err(error) => return Err(error),
            }
        } else {
            match run(audio.clone()).await {
                Ok(result) => return Ok(result),
                Err((stage, error)) => {
                    tracing::debug!(target: "connect_service::canonical_handoff", record, ?stage,
                        code = %error.code, detail = %error.message, "Original handoff worker returned");
                    if !temporary_preflight(&error)
                        || matches!(
                            stage,
                            HandoffStage::Recovery
                                | HandoffStage::Publication
                                | HandoffStage::Settlement
                        )
                    {
                        return Err(error);
                    }
                    verify_prepare = stage == HandoffStage::Prepare;
                    (stage, error)
                }
            }
        };
        let (stage, error) = failure;
        tracing::debug!(target: "connect_service::canonical_handoff", record, ?stage,
            code = %error.code, detail = %error.message, "Retrying original native preflight");
        tokio::select! { biased;
            _ = stop.cancelled() => return Err(Error::new("cancelled", "Native handoff worker stopped")),
            _ = tokio::time::sleep_until(until) => return Err(preflight_timeout()),
            // A final guarded delivery can complete the incoming duplex
            // proof without a Store commit. Either event requires a fresh
            // original read. No reservation or publication is retried here.
            ready = audio.changed(), if stage == HandoffStage::ColdPlan && error.code == "not-ready" => ready.map_err(denied)?,
            _ = events.changed(error.code != "not-ready") => {}
        }
    }
}

impl Runtime {
    /// Look up one physical receipt while the caller holds a scoped planning read.
    pub(super) fn committed_handoff_handle(
        &self,
        session: &str,
        original: &str,
    ) -> Result<AudioHandoffHandle> {
        let handoffs = self.handoffs.try_lock().map_err(|error| match error {
            std::sync::TryLockError::WouldBlock => {
                Error::new("authority-busy", "Handoff receipt metadata is in use")
            }
            std::sync::TryLockError::Poisoned(_) => Error::storage(),
        })?;
        let saved = handoffs.get(original).ok_or_else(Error::forbidden)?;
        if saved.session != session
            || saved.receipt.record_id() != original
            || saved.handle.audience().operation_id() != original
        {
            return Err(Error::forbidden());
        }
        Ok(saved.handle.clone())
    }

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
            runtime: Arc::downgrade(self).into(),
            record: record.clone(),
        };
        work.spawn(async move {
            let _job = job;
            let until = tokio::time::Instant::now() + Duration::from_secs(30);
            let outcome = supervise_preflight(&record, until, &runtime.stop, MovementWait::new(&runtime.media.store), |audio| async {
                let mut stage = HandoffStage::Recovery;
                runtime.apply_handoff(credential.clone(), command.clone(), record.clone(), until, &mut stage, audio)
                    .await.map_err(|error| (stage, error))
            }, || {
                let store = runtime.media.store.clone();
                let key = credential.clone();
                let operation_id = command.operation_id.clone();
                let record = record.clone();
                handoff_store_call("preflight_recovery", move || {
                    let actual = store.execute_operation_action(&key, OperationAction::Get { operation_id })?;
                    Ok(actual.record_id == record && actual.state == OperationState::Accepted
                        && actual.effects.is_empty() && !actual.cancel_requested)
                })
            }).await;
            if let Err(error) = outcome {
                if matches!(
                    error.code.as_str(),
                    "unsupported-media-profile"
                        | "preflight-timeout"
                        | "capacity-exceeded"
                        | "private-context-required"
                        | "invalid-request"
                        | "forbidden"
                        | "conflict"
                        | "telephone-agent-unsupported"
                        | "telephone-audience-unsupported"
                ) {
                    let recorded = retry_metadata(&runtime.media.store, &runtime.stop, || {
                        let store = runtime.media.store.clone();
                        let credential = credential.clone();
                        let command = command.clone();
                        let code = error.code.clone();
                        handoff_store_call("preflight_refusal", move || {
                            store.fail_native_handoff_preflight(&credential, command, &code)
                        })
                    })
                    .await;
                    if let Err(refusal) = recorded {
                        tracing::warn!(target:"connect_service::canonical_handoff", %record, code=%refusal.code, detail=%refusal.message, "Preflight disposition unavailable; recover by original operation ID");
                    }
                }
                tracing::debug!(target:"connect_service::canonical_handoff", %record, code=%error.code, detail=%error.message, "Native handoff did not complete");
            }
        });
    }
    // These upstream cold planning APIs take synchronous model/scene locks.
    // Run this entire read-only operation in the scoped blocking worker.
    fn read_handoff_plan(
        &self,
        origin: &connect_store::NativeHandoffOrigin,
        command: &TransitionCommand,
        record: &str,
        previous: Option<AudioAudienceHandle>,
        session_owner: Option<&Arc<connect_store::NativeSessionOwner>>,
        wait: &connect_store::AuthorityWait,
    ) -> Result<(
        connect_store::NativeHandoffRead,
        rvoip_core::orchestrator::participant_control::ManagedAudioHandoffPlan,
        rvoip_core::AuthenticatedPrincipal,
    )> {
        let sid = SessionId::from_string(command.session_id.clone());
        let sources = if let Some(owner) = session_owner {
            let [a, b, c] = owner
                .runtime_connection_ids()
                .map(ConnectionId::from_string);
            let [Some(first), Some(second), Some(third)] = self
                .media
                .private_route_entries(&command.session_id, [&a, &b, &c])
                .map_err(denied)?
            else {
                return Err(Error::forbidden());
            };
            vec![
                first.origin.clone(),
                second.origin.clone(),
                third.origin.clone(),
            ]
        } else {
            self.media
                .scene_origins(&command.session_id)
                .map_err(denied)?
        };
        let phones = if session_owner.is_some() {
            Vec::new()
        } else {
            self.scene_phones(&command.session_id)?
        };
        let store = &self.media.store;
        let initial_read = || {
            if let Some(owner) = session_owner {
                return owner.planning_read(store, origin, &sources, wait);
            }
            store.native_handoff_planning_read(origin, &sources, &phones, wait)
        };
        let read = preflight_read(record, "initial-scene-read", initial_read())?;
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
        // Only the caller may be on a phone. The two agents are on devices.
        let remote = sources
            .iter()
            .map(|s| (s.connection_id(), s.runtime_connection_id()))
            .chain(
                phones
                    .iter()
                    .map(|p| (p.connection_id(), p.runtime_connection_id())),
            )
            .find_map(|(id, runtime)| (id == ctx.retained_connection_id).then_some(runtime))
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
            let last = self
                .handoffs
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
                .map(|a| {
                    (
                        a.receipt.record_id().to_owned(),
                        a.handle.audience().clone(),
                    )
                });
            // A private consultation that returned left no closed audience in
            // place of the one that this handoff had issued.
            match last {
                Some((handoff, audience))
                    if !store.native_handoff_audience_replaced(
                        &handoff,
                        &ctx.retained_connection_id,
                    )? =>
                {
                    Some(audience)
                }
                _ => None,
            }
        };
        let request = AudioHandoffRequest {
            operation_id: record.to_owned(),
            expected_revision: self.core.audio_audience_revision(&sid).map_err(denied)?,
            old: ConnectionId::from_string(source.runtime_connection_id().to_owned()),
            retained: ConnectionId::from_string(remote.to_owned()),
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
        let plan = preflight_read(
            record,
            "core-cold-plan",
            if independent {
                let preparation = self
                    .media
                    .entry(&request.admitted)
                    .map_err(denied)?
                    .preparation()
                    .map_err(|_| {
                        Error::new("not-ready", "Incoming native preparation is not ready")
                    })?;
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
            .map_err(plan_error),
        )?;
        // Successful Core planning has matched real duplex evidence to the
        // signed original and physical generation. A pre-warmed peer can
        // already have that evidence when its command first reaches ingress.
        pilot_mark("command_ready");
        tracing::debug!(target: "connect_service::canonical_handoff", record,
            phase = "candidate-duplex-confirmed", incoming = %incoming.runtime_connection_id(),
            "Matched decoded and delivered audio for the physical handoff candidate");
        if session_owner.is_some() {
            // The initial scoped readers have been released into an immutable
            // selection. A new current read below follows this observation.
            tracing::debug!(target: "connect_service::canonical_handoff",
                record, phase = "before-owned-handoff-reservation",
                "Prepared the original handoff plan for reservation");
        }
        // Re-read the same original selection after grant-free Core planning.
        // A changed role, preparation mode, actor or operation invalidates this plan.
        let credential = || {
            if session_owner.is_some() {
                return store.owned_native_handoff_credential(origin, wait);
            }
            store.native_handoff_credential(origin, wait)
        };
        let principal = canonical_principal(&preflight_read(record, "credential", credential())?)
            .map_err(denied)?;
        let refreshed_read = || {
            if let Some(owner) = session_owner {
                return owner.planning_read(store, origin, &sources, wait);
            }
            selection.planning_read(store, wait)
        };
        let fresh = preflight_read(record, "refreshed-scene-read", refreshed_read())?;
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
        until: tokio::time::Instant,
        stage: &mut HandoffStage,
        audio: HandoffAudioWait,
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
            return self.settle_handoff(receipt, result_capacity, None).await;
        }
        *stage = HandoffStage::Origin;
        let wait = connect_store::AuthorityWait::new(
            until.saturating_duration_since(tokio::time::Instant::now()),
        );
        let _cancel_planning = wait.cancel_on_drop();
        let (origin, context, session_owner) =
            retry_metadata(&self.media.store, &self.stop, || {
                let store = self.media.store.clone();
                let key = credential.clone();
                let wait = wait.clone();
                let c = command.clone();
                let record = record.clone();
                handoff_store_call("origin_context", move || {
                    if let Some(owner) =
                        store.native_session_owner_for_command_with_wait(&key, &c, &wait)?
                    {
                        let origin =
                            store.owned_native_handoff_origin_for_owner(&key, c, &owner, &wait)?;
                        let context = owner.context(&origin)?;
                        return Ok((origin, context, Some(owner)));
                    }
                    let origin = preflight_read(
                        &record,
                        "original-identity",
                        store.native_handoff_origin_with_wait(&key, c, &wait),
                    )?;
                    let context = preflight_read(
                        &record,
                        "original-context",
                        store.native_handoff_context_with_wait(&origin, &wait),
                    )?;
                    Ok((origin, context, None))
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
        *stage = HandoffStage::Role;
        let role_projection = self.role_scopes.session(&command.session_id)?;
        // A Session already changing roles may remain pending before preparation.
        // Hold no snapshot or database connection during that wait.
        tokio::select! { biased;
            _ = self.stop.cancelled() => return Err(Error::new("cancelled", "Native handoff worker stopped")),
            _ = tokio::time::sleep_until(until) => return Err(preflight_timeout()),
            role = role_projection.lock() => drop(role),
        }
        let permit = match &session_owner {
            Some(owner) => self.control_owners.try_reserve_session_handoff(
                origin.tenant(),
                &context.conversation_id,
                &command.session_id,
                owner.incarnation(),
                &record,
            ),
            None => self.control_owners.try_reserve_handoff(
                origin.tenant(),
                &context.conversation_id,
                &record,
            ),
        }
        .map_err(|_| {
            Error::new(
                "capacity-exceeded",
                "Native handoff worker capacity exhausted before preparation",
            )
        })?;
        *stage = HandoffStage::ColdPlan;
        let (read, plan, principal) = retry_metadata(&self.media.store, &self.stop, || async {
            let runtime = self.clone();
            let wait = wait.clone();
            let pin = permit.worker_pin();
            let audio = audio.clone();
            let origin = origin.clone();
            let command = command.clone();
            let operation = record.clone();
            let previous = previous.clone();
            let session_owner = session_owner.clone();
            let ((read, plan, principal), _role) = preflight_read(
                &record,
                "plan-and-role",
                snapshot_after_read(
                    &role_projection,
                    handoff_store_call("plan_scene", move || {
                        let _pin = pin;
                        audio.observe(|| {
                            runtime.read_handoff_plan(
                                &origin,
                                &command,
                                &operation,
                                previous,
                                session_owner.as_ref(),
                                &wait,
                            )
                        })
                    }),
                )
                .await,
            )?;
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
        // The plan moves into the switch. A phone has no confirmation of its
        // own, so its receiver is compared with the revision planned here.
        let kept_revision = plan
            .media()
            .audience()
            .expected_receiver_revisions()
            .get(&request.retained)
            .copied();
        let followed_pair = (
            request.old.as_str().to_owned(),
            request.admitted.as_str().to_owned(),
        );
        // Connections are projected under their principal's tenant.
        let followed_tenant = principal.tenant.clone();
        let parties = Arc::new(parties::Parties::capture(
            self,
            [&request.admitted, &request.old, &request.retained],
            read.keeps_phone(),
        )?);
        intent["handoff"] = serde_json::json!({"outgoing":request.old.as_str(),"incoming":request.admitted.as_str(),"retained":request.retained.as_str(),"participant_revision":plan.expected_participant_revision(),"incoming_role":role(plan.incoming_role()),"disposition":if request.old_disposition==OldHandoffDisposition::Observer{"observe"}else{"leave"}});
        let store = self.media.store.clone();
        *stage = HandoffStage::Prepare;
        if self.stop.is_cancelled() {
            return Err(Error::new("cancelled", "Native handoff worker stopped"));
        }
        if tokio::time::Instant::now() >= until {
            return Err(preflight_timeout());
        }
        let pin = permit.worker_pin();
        #[cfg(feature = "test-support")]
        let historical_control = historical_sql_handoff_control(&command);
        let Some(lease) = handoff_store_call("reserve_original", move || {
            let _pin = pin;
            if let Some(owner) = session_owner {
                let lease = store.prepare_owned_native_handoff(read, intent, &owner)?;
                if let Some(reserved) = &lease {
                    pilot_mark("rust_session_owner_reserved");
                    tracing::debug!(target: "connect_service::canonical_handoff",
                        record = reserved.record_id(), phase = "owned-handoff-reserved",
                        "Reserved the original handoff before physical Begin");
                }
                return Ok(lease);
            }
            #[cfg(feature = "test-support")]
            if historical_control {
                return store.prepare_native_handoff_unoptimized_for_test(read, intent);
            }
            store.prepare_native_handoff(read, intent)
        })
        .await?
        else {
            return Ok(());
        };
        // RT-7: the Session owner follows the reserved handoff and decides
        // before the durable Begin.
        let owner_shadow = self.follow_handoff_in_owner(
            followed_tenant.as_deref(),
            &command,
            &followed_pair,
            &record,
            context.consultation_record_id.as_deref(),
        );
        #[cfg(feature = "test-support")]
        if let (Some(consultation), Some(row)) = (
            context.consultation_record_id.as_deref(),
            owner_shadow
                .as_ref()
                .and_then(|shadow| shadow.linked_admission),
        ) {
            self.media
                .switch_faults
                .consultation_decided(consultation, row);
        }
        *stage = HandoffStage::Publication;
        let until = self.managed_publication_cutoff(
            &record,
            tokio::time::Instant::now() + Duration::from_secs(5),
        )?;
        let pin = permit.worker_pin();
        let lease = Arc::new(lease);
        let mut entered = false;
        // Kept until the record, or until this task ends for any other reason.
        // Whatever this task still reserves is released before it.
        let held_turn = std::sync::OnceLock::new();
        let execution = permit
            .run(lease.clone(), until, |lease, until| {
                entered = true;
                self.commit_prepared_handoff(
                    &sid,
                    principal,
                    plan,
                    lease,
                    until,
                    pin.clone(),
                    parties.clone(),
                    owner_shadow.clone(),
                    &held_turn,
                )
            })
            .await;
        let (physical, result_capacity) = match execution {
            Err(error) => {
                if lease.session_owner_reservation().is_some()
                    && !self.stop.is_cancelled()
                    && error.code != "reconciliation-required"
                {
                    self.settle_withdrawn_handoff(lease, &parties).await?;
                } else if context.consultation_record_id.is_none()
                    && lease.session_owner_reservation().is_none()
                {
                    // Errors after a possible dispatch are reconciliation-required.
                    // Once Begin is confirmed, the worker returns a typed Outcome.
                    // Store rechecks the precise, unlinked Reserve under its writer.
                    if let Some(original) =
                        take_unstarted_lease(lease, entered, self.stop.is_cancelled(), &error)
                    {
                        // Only retry the exact refusal. The switch is never reissued.
                        let refused = retry_metadata(&self.media.store, &self.stop, || {
                            let store = self.media.store.clone();
                            let original = original.clone();
                            let pin = pin.clone();
                            handoff_store_call("settle_unstarted", move || {
                                let _pin = pin;
                                store.refuse_unstarted_native_handoff(&original)
                            })
                        })
                        .await?;
                        if refused {
                            if let Some(shadow) = &owner_shadow {
                                shadow.settle(false);
                            }
                            tracing::debug!(target:"connect_service::canonical_handoff",
                                %record, code=%error.code, "Unstarted handoff recorded as failed");
                            // No Accepted preflight remains to disposition.
                            return Ok(());
                        }
                    }
                }
                return Err(error);
            }
            Ok(done) => done,
        };
        drop(pin);
        *stage = HandoffStage::Settlement;
        // Declared first, so dropped last: the revision this handoff holds is
        // given back before its Session is told to end.
        let half;
        let mut held_record = None;
        let (attempt, outcome, handle, observed_custody, cleanup) = match physical {
            managed_final::Outcome::NotApplied { attempt, error } => {
                if let Some(shadow) = &owner_shadow {
                    shadow.settle(false);
                }
                let attempt = Arc::new(attempt);
                tracing::debug!(target:"connect_service::canonical_handoff",code=%error.code,"Started Handoff attempt changed nothing");
                let recorded = self
                    .settle_not_applied_handoff(&result_capacity, attempt.clone())
                    .await;
                if let Err(refused) = recorded {
                    // Without that record nobody else learns the proof.
                    tracing::warn!(target:"connect_service::canonical_handoff",code=%refused.code,"Unchanged Handoff could not be recorded; it stays uncertain");
                    result_capacity.remember_unknown(attempt.clone())?;
                    return self
                        .settle_uncertain_handoff(result_capacity, attempt)
                        .await;
                }
                return Err(error);
            }
            managed_final::Outcome::Uncertain {
                attempt,
                error,
                half,
            } => {
                if let Some(shadow) = &owner_shadow {
                    shadow.settle_uncertain();
                }
                // If Core was entered, nobody can say who hears whom.
                drop(half);
                let attempt = Arc::new(attempt);
                result_capacity.remember_unknown(attempt.clone())?;
                tracing::debug!(target:"connect_service::canonical_handoff",code=%error.code,"Same started Handoff attempt remains uncertain; no planning retry");
                return self
                    .settle_uncertain_handoff(result_capacity, attempt)
                    .await;
            }
            managed_final::Outcome::Published {
                attempt,
                outcome,
                handle,
                observed,
                cleanup,
                half: published,
            } => {
                half = published;
                // The exact physical answer is in custody. Core's role and
                // writer have been released, but the Session has not seen it.
                #[cfg(feature = "test-support")]
                if let Some(consultation) = &context.consultation_record_id {
                    let _ = self
                        .media
                        .await_replacement_projection_for_test(
                            &format!("linked-handoff-report:{consultation}"),
                            false,
                            tokio::time::Instant::now() + Duration::from_secs(25),
                            &self.stop,
                        )
                        .await;
                }
                if let Some(shadow) = &owner_shadow {
                    if let Some(transfer) = outcome.media.participant_handoff.as_ref().filter(|t| {
                        t.session == sid
                            && t.admitted.as_str() == followed_pair.1
                            && (t.outgoing_role.is_some()
                                || t.retired.iter().any(|id| id.as_str() == followed_pair.0))
                    }) {
                        shadow.settle_observed(
                            true,
                            Some([
                                (
                                    transfer.outgoing.as_str(),
                                    transfer.outgoing_epoch,
                                    transfer.outgoing_role.as_ref().map(role),
                                ),
                                (
                                    transfer.incoming.as_str(),
                                    transfer.incoming_epoch,
                                    Some(role(&transfer.incoming_role)),
                                ),
                            ]),
                            parties.candidate(&followed_pair.1),
                        );
                    } else {
                        shadow.settle_observed(true, None, parties.candidate(&followed_pair.1));
                    }
                    held_record = Some(shadow.hold_for_record(&command.operation_id));
                }
                if let Some(consultation) = &context.consultation_record_id {
                    let id = crate::canonical_consultation::live::original(&record)?;
                    self.tell_session(
                        &command.session_id,
                        consultation,
                        connect_session_runtime::ConsultationReport::HandoffPublished(id),
                    );
                }
                (attempt, outcome, handle, observed, cleanup)
            }
        };
        tracing::debug!(
            target: "connect_service::canonical_handoff",
            record = record.as_str(),
            phase = "physical-published-pending-ledger",
            "Native handoff published; durable settlement follows"
        );
        #[cfg(feature = "test-support")]
        self.media.switch_faults.answered();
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
            if outcome.retiring.contains(id) {
                continue;
            }
            let commit = handle.audience().commit();
            carry_failed |= match self
                .media
                .observe_phone_handoff_commit(id, commit, kept_revision)
            {
                Ok(Some(())) => false,
                Ok(None) => self
                    .observe_native_audio_audience_commit(id, commit)
                    .is_err(),
                Err(_) => true,
            };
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
        self.media
            .await_replacement_projection_for_test(
                &format!("handoff:{}", command.operation_id),
                false,
                tokio::time::Instant::now() + Duration::from_secs(25),
                &self.stop,
            )
            .await?;
        self.settle_handoff(receipt, result_capacity, Some(&half))
            .await?;
        if let Some(held) = held_record {
            held.committed();
        }
        if carry_failed {
            return Err(Error::new(
                "native-confirmation-lost",
                "Handoff applied but native confirmation could not follow",
            ));
        }
        Ok(())
    }
    /// RT-7 first slice: the Session owner follows one Store-reserved
    /// handoff as a TransferResponsibility move. The Conversation default
    /// revision is not projected in this mode; the owner carries it only.
    fn follow_handoff_in_owner(
        &self,
        tenant: Option<&str>,
        command: &TransitionCommand,
        (outgoing, incoming): &(String, String),
        record: &str,
        link: Option<&str>,
    ) -> Option<Arc<crate::session_runtime::shadow_replace::ShadowReplace>> {
        use connect_protocol::transitions::{RoleScope, TransitionIntent};
        use connect_session_runtime::{Disposition, RoleScope as OwnerScope};
        let owner = self.session_owner.get()?;
        let TransitionIntent::Handoff {
            role_scope,
            outgoing: disposition,
            ..
        } = &command.intent
        else {
            return None;
        };
        let disposition = match disposition {
            OutgoingDisposition::Observe => Disposition::Observe,
            OutgoingDisposition::Leave => Disposition::Leave,
        };
        let scope = match role_scope {
            RoleScope::Session => OwnerScope::Session,
            RoleScope::Conversation => OwnerScope::Conversation {
                default_revision: 0,
            },
        };
        crate::session_runtime::shadow_replace::ShadowReplace::follow_transfer_with_consultation(
            owner,
            tenant,
            &command.session_id,
            record,
            outgoing,
            incoming,
            disposition,
            scope,
            link,
        )
    }
    /// End a reserved handoff whose switch can never be made.
    async fn settle_withdrawn_handoff(
        &self,
        lease: Arc<connect_store::NativeHandoffLease>,
        parties: &parties::Parties,
    ) -> Result<()> {
        // Subscribe before reading the journal. The exact custodian signals
        // only after a party's retirement commits. An early signal is
        // retained. No authority reader, physical permit or SQL unit is held.
        let completion = parties.pending_retirement(self);
        let settle = || {
            retry_metadata(&self.media.store, &self.stop, || {
                let store = self.media.store.clone();
                let lease = lease.clone();
                handoff_store_call("settle_withdrawn", move || {
                    store.refuse_withdrawn_native_handoff(&lease)
                })
            })
        };
        if settle().await? {
            return Ok(());
        }
        if let Some(completion) = completion {
            let remaining = lease
                .expires_at()
                .saturating_sub(chrono::Utc::now().timestamp())
                .max(0) as u64;
            tracing::debug!(target: "connect_service::canonical_handoff",
                record = lease.record_id(), phase = "awaiting-party-retirement",
                "Awaiting the disconnected party's durable disposition");
            tokio::select! {
                biased;
                _ = self.stop.cancelled() => return Ok(()),
                _ = completion.cancelled() => { settle().await?; }
                _ = tokio::time::sleep(Duration::from_secs(remaining)) => {}
            }
        }
        Ok(())
    }

    async fn settle_not_applied_handoff(
        &self,
        capacity: &crate::orchestration_owner::effects::HandoffReceipt,
        attempt: Arc<connect_store::NativeHandoffAttempt>,
    ) -> Result<()> {
        capacity
            .settle(
                attempt.attempt_binding(),
                self.keep_recording(attempt.attempt_binding().0, || {
                    let attempt = attempt.clone();
                    move |store| {
                        pilot_scope("settle_not_applied", || {
                            store.record_native_handoff_not_applied(&attempt)
                        })
                    }
                }),
            )
            .await
    }

    async fn settle_uncertain_handoff(
        &self,
        capacity: crate::orchestration_owner::effects::HandoffReceipt,
        attempt: Arc<connect_store::NativeHandoffAttempt>,
    ) -> Result<()> {
        capacity
            .settle(
                attempt.attempt_binding(),
                self.keep_recording(attempt.attempt_binding().0, || {
                    let attempt = attempt.clone();
                    move |store| {
                        pilot_scope("settle_uncertain", || {
                            store.record_native_handoff_uncertain(&attempt)
                        })
                    }
                }),
            )
            .await?;
        Err(Error::new(
            "reconciliation-required",
            "Native handoff attempt is uncertain",
        ))
    }

    async fn settle_handoff(
        &self,
        receipt: Arc<connect_store::NativeHandoffApplied>,
        result_capacity: crate::orchestration_owner::effects::HandoffReceipt,
        half: Option<&managed_final::HalfSwitched>,
    ) -> Result<()> {
        result_capacity
            .settle(
                receipt.attempt_binding(),
                self.settle_original_handoff(&receipt, half),
            )
            .await
    }

    async fn settle_original_handoff(
        &self,
        receipt: &Arc<connect_store::NativeHandoffApplied>,
        half: Option<&managed_final::HalfSwitched>,
    ) -> Result<()> {
        self.keep_recording(receipt.record_id(), || {
            let r = receipt.clone();
            move |store| pilot_scope("settle_applied", || store.record_native_handoff_applied(&r))
        })
        .await?;
        // Who hears whom is known now, also if completing it is refused.
        if let Some(half) = half {
            half.saved();
        }
        tracing::debug!(
            target: "connect_service::canonical_handoff",
            record = receipt.record_id(),
            phase = "applied-recorded-pending-completion",
            "Recorded the native switch before projecting its roles"
        );
        let complete = self
            .keep_recording(receipt.record_id(), || {
                let r = receipt.clone();
                move |store| pilot_scope("settle_completed", || store.complete_native_handoff(&r))
            })
            .await?;
        if complete.is_none() {
            return Err(Error::new(
                "reconciliation-required",
                "Known handoff awaits current role projection",
            ));
        }
        pilot_mark("durable_receipt");
        #[cfg(feature = "test-support")]
        if let (Some(pilot), Some(members), Some(record)) = (
            self.session_update_pilot.get(),
            receipt.published_handoff_members(),
            &complete,
        ) {
            if let (Some(cid), Some(sid), Some(revision)) = (
                record.conversation_id.as_deref(),
                record.session_id.as_deref(),
                record
                    .result
                    .as_ref()
                    .and_then(|r| r["session_revision"].as_u64()),
            ) {
                pilot.committed(cid, sid, revision, members);
            }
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

#[cfg(feature = "test-support")]
impl crate::Service {
    /// Retain the original admission witness only. A later connection with
    /// this public ID cannot supply the answer, even after peer teardown.
    pub fn handoff_admission_fence_for_test(
        &self,
        session: &str,
        participant: &str,
        connection: &str,
    ) -> Option<impl Fn() -> bool + Send + Sync + 'static> {
        let runtime = self.canonical_runtime.get()?;
        let scene = runtime.media.scene_entries(session).ok()?;
        let mut admissions = scene.values().filter(|entry| {
            entry.origin.connection_id() == connection
                && entry.origin.participant_id() == participant
        });
        let origin = admissions.next()?.origin.clone();
        if admissions.next().is_some() || origin.session_offer_custody() != Some(true) {
            return None;
        }
        Some(move || origin.session_offer_fenced())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn native_preflight_retries_busy_reads_and_confirms_original_before_repreparing() {
        use std::{cell::Cell, future::ready};
        let calls = Cell::new(0);
        let probes = Cell::new(0);
        let busy = || Error::new("authority-busy", "held original access");
        let result = supervise_preflight(
            "original",
            tokio::time::Instant::now() + Duration::from_secs(3),
            &tokio_util::sync::CancellationToken::new(),
            MovementWait::Inject(true),
            |_| {
                let turn = calls.get();
                calls.set(turn + 1);
                ready(match turn {
                    0 => Err((HandoffStage::ColdPlan, busy())),
                    1 => Err((HandoffStage::Prepare, busy())),
                    _ => {
                        assert_eq!(probes.get(), 2);
                        Ok("prepared")
                    }
                })
            },
            || {
                let turn = probes.get();
                probes.set(turn + 1);
                ready(if turn == 0 { Err(busy()) } else { Ok(true) })
            },
        )
        .await
        .unwrap();
        assert_eq!(result, "prepared");
        assert_eq!(calls.get(), 3);
    }

    /// Core plans with locks that it only tries. The audio event that wakes
    /// a waiting plan comes from the path that holds them, so the next plan
    /// can find one in use. That must not end the handoff.
    #[tokio::test]
    async fn a_plan_that_found_the_scene_in_use_is_made_again() {
        use rvoip_core::stream_lifecycle::MediaTransitionError;
        use std::{cell::Cell, future::ready};
        let in_use = [
            StreamControlError::MetadataBusy,
            StreamControlError::Backpressure,
        ];
        let refusals = in_use.len();
        let mut answers = in_use.into_iter();
        let calls = Cell::new(0);
        let result = supervise_preflight(
            "original",
            tokio::time::Instant::now() + Duration::from_secs(3),
            &tokio_util::sync::CancellationToken::new(),
            MovementWait::Inject(true),
            |_| {
                calls.set(calls.get() + 1);
                ready(match answers.next() {
                    Some(answer) => Err((
                        HandoffStage::ColdPlan,
                        plan_error(ParticipantControlError::Media(answer)),
                    )),
                    None => Ok("planned"),
                })
            },
            || ready(Ok(true)),
        )
        .await
        .unwrap();
        assert_eq!(result, "planned");
        assert_eq!(calls.get(), refusals + 1);
        // What Core denies stays denied, a scene that changed stays final,
        // and "not ready" still waits for audio.
        for refusal in [
            StreamControlError::Authority,
            StreamControlError::Model(MediaTransitionError::Conflict),
        ] {
            let denied = plan_error(ParticipantControlError::Media(refusal));
            assert_eq!(denied.code, "forbidden");
        }
        let waiting = plan_error(ParticipantControlError::Media(StreamControlError::NotReady));
        assert_eq!(waiting.code, "not-ready");
    }

    #[test]
    fn only_the_returned_original_worker_can_refuse_an_unsent_handoff() {
        let denied = Error::forbidden();
        let uncertain = Error::new("reconciliation-required", "Begin may have been issued");
        let lease = Arc::new(7);
        assert_eq!(
            take_unstarted_lease(lease.clone(), true, false, &denied),
            None
        );
        assert_eq!(
            take_unstarted_lease(Arc::new(7), false, false, &denied),
            None
        );
        assert_eq!(take_unstarted_lease(Arc::new(7), true, true, &denied), None);
        assert_eq!(
            take_unstarted_lease(Arc::new(7), true, false, &uncertain),
            None
        );
        assert_eq!(
            take_unstarted_lease(lease, true, false, &denied),
            Some(Arc::new(7))
        );
    }

    #[tokio::test]
    async fn native_preflight_never_reissues_prepared_or_possibly_published_work() {
        use std::{cell::Cell, future::ready};
        for stage in [
            HandoffStage::Prepare,
            HandoffStage::Publication,
            HandoffStage::Settlement,
        ] {
            let calls = Cell::new(0);
            let probes = Cell::new(0);
            let refusal = supervise_preflight(
                "same-record",
                tokio::time::Instant::now() + Duration::from_secs(2),
                &tokio_util::sync::CancellationToken::new(),
                MovementWait::Inject(true),
                |_| {
                    calls.set(calls.get() + 1);
                    ready(Err::<(), _>((stage, Error::storage())))
                },
                || {
                    probes.set(probes.get() + 1);
                    ready(Ok(false))
                },
            )
            .await
            .unwrap_err();
            assert_eq!(calls.get(), 1);
            if stage == HandoffStage::Prepare {
                assert_eq!(refusal.code, "reconciliation-required");
                assert_eq!(probes.get(), 1);
            } else {
                assert_eq!(refusal.code, "storage-unavailable");
                assert_eq!(probes.get(), 0);
            }
        }
    }

    #[tokio::test]
    async fn native_preflight_respects_one_cutoff_and_stops_on_shutdown() {
        use std::{cell::Cell, future::ready};
        let stop = tokio_util::sync::CancellationToken::new();
        for shutdown in [false, true] {
            if shutdown {
                stop.cancel();
            }
            let calls = Cell::new(0);
            let refusal = supervise_preflight(
                "original",
                tokio::time::Instant::now() + Duration::from_millis(75),
                &stop,
                MovementWait::Inject(false),
                |_| {
                    calls.set(calls.get() + 1);
                    ready(Err::<(), _>((
                        HandoffStage::ColdPlan,
                        Error::new("not-ready", "waiting for media"),
                    )))
                },
                || async { panic!("no Prepare issued") },
            )
            .await
            .unwrap_err();
            if shutdown {
                assert_eq!(refusal.code, "cancelled");
                assert_eq!(calls.get(), 0);
            } else {
                assert_eq!(refusal.code, "preflight-timeout");
                assert_eq!(calls.get(), 1);
            }
        }
    }

    #[tokio::test]
    async fn native_preflight_unrelated_not_ready_stays_parked_until_cancellation() {
        use std::{cell::Cell, future::ready};
        let stop = tokio_util::sync::CancellationToken::new();
        let calls = Cell::new(0);
        let pending = supervise_preflight(
            "original",
            tokio::time::Instant::now() + Duration::from_secs(3),
            &stop,
            MovementWait::Inject(false),
            |audio| {
                calls.set(calls.get() + 1);
                // No duplex refusal was recorded for this exact attempt.
                // An unrelated missing source must not make the worker spin.
                ready(audio.observe(|| {
                    Err::<(), _>((
                        HandoffStage::ColdPlan,
                        Error::new("not-ready", "missing source"),
                    ))
                }))
            },
            || async { panic!("no Prepare issued") },
        );
        tokio::pin!(pending);
        tokio::select! { biased;
            _ = &mut pending => panic!("missing source triggered a retry"),
            _ = std::future::ready(()) => {}
        }
        assert_eq!(calls.get(), 1);
        stop.cancel();
        assert_eq!(pending.await.unwrap_err().code, "cancelled");
        assert_eq!(calls.get(), 1);
    }

    /// A handoff is planned on a blocking worker inside its caller's turn.
    /// A Core lock that refuses the plan there is recorded for that turn, so
    /// the caller plans again when the lock is free and not at some later
    /// Store event.
    #[tokio::test]
    async fn a_core_lock_that_refuses_a_plan_on_its_worker_names_its_release() {
        use rvoip_core::staged_streams::metadata_release::{recording_async, ReleaseMutex};
        let lock = Arc::new(ReleaseMutex::new(()));
        let held = lock.lock().unwrap();
        let planned = lock.clone();
        let (busy, refused) = recording_async(async move {
            store_call(move || Ok(planned.try_lock().is_err()))
                .await
                .unwrap()
        })
        .await;
        assert!(busy);
        assert_eq!(
            refused.len(),
            1,
            "the refusal on the worker was not recorded"
        );
        let released = refused.released();
        tokio::pin!(released);
        tokio::select! { biased;
            _ = &mut released => panic!("told before the lock was released"),
            _ = tokio::task::yield_now() => {}
        }
        drop(held);
        tokio::time::timeout(Duration::from_secs(1), released)
            .await
            .expect("the release of the lock that refused the plan");
    }

    /// The Session's role turn is taken when the final switch wants it, and
    /// no Store event follows its release. The handoff goes on as soon as the
    /// turn is free: not on unrelated Store events before that, and not only
    /// at some later event or the deadline.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_handoff_refused_by_the_role_turn_waits_for_that_turn() {
        use crate::canonical_runtime::role_scopes::Occupied;
        use std::future::{pending, ready};
        let scope = Arc::new(tokio::sync::Mutex::new(Occupied::for_test()));
        let turns = RoleTurns::new(scope.clone());
        let (stop, cancel) = (
            tokio_util::sync::CancellationToken::new(),
            tokio_util::sync::CancellationToken::new(),
        );
        let until = tokio::time::Instant::now() + Duration::from_secs(5);
        // Nothing refused: the other wait decides, and a free turn ends
        // nothing.
        drop(turns.try_turn().unwrap());
        assert!(!turns
            .pause(until, [&stop, &cancel], ready(Ok(())))
            .await
            .unwrap());
        tokio::select! { biased;
            _ = turns.pause(until, [&stop, &cancel], pending()) => panic!("a free turn ended a wait"),
            _ = tokio::task::yield_now() => {}
        }
        let refuse = || {
            let held = scope.clone().try_lock_owned().unwrap();
            assert_eq!(turns.try_turn().err().unwrap().code, "authority-busy");
            held
        };
        // Refused: Store events do not end the wait while the turn is taken.
        let held = refuse();
        {
            let waiting = turns.pause(until, [&stop, &cancel], ready(Ok(())));
            tokio::pin!(waiting);
            for _ in 0..3 {
                tokio::select! { biased;
                    _ = &mut waiting => panic!("tried again while the turn is taken"),
                    _ = tokio::task::yield_now() => {}
                }
            }
            // No Store event comes. The release alone ends it, at once.
            let before = tokio::time::Instant::now();
            drop(held);
            assert!(waiting.await.unwrap());
            assert_eq!(tokio::time::Instant::now(), before, "waited for a timer");
        }
        // The waiter did not keep the turn.
        assert!(turns.try_turn().is_ok());
        // Cancel and the deadline end the wait too.
        let held = refuse();
        cancel.cancel();
        let ended = turns.pause(until, [&stop, &cancel], pending()).await;
        assert_eq!(ended.unwrap_err().code, "forbidden");
        let fresh = tokio_util::sync::CancellationToken::new();
        assert_eq!(turns.try_turn().err().unwrap().code, "authority-busy");
        let ended = turns.pause(until, [&stop, &fresh], pending()).await;
        assert_eq!(ended.unwrap_err().code, "forbidden");
        assert!(tokio::time::Instant::now() >= until);
        drop(held);
    }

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
