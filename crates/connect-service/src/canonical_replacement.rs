//! Owned managed replacement phases; retained tickets contain no domain reader.
mod allocation;
mod capture_recording;
mod cleanup;
pub(crate) mod continuation;
mod diagnostics;
pub(crate) mod discard;
mod media;
#[cfg(feature = "test-support")]
pub(crate) use media::probe_held_start_control_for_test;
pub(crate) use media::{held_start_control, pending_owner, Activation, TargetPolicy};
mod movement;
pub(crate) use movement::cold_metadata::{
    read as read_cold_planning, select_native_plan as select_cold_replacement_plan,
};
mod packet_cancellation;
mod preflight;
mod preparation;
mod projection;
mod public_video;
pub(crate) use public_video::{receipt_track_digest, wait_for_post_cut_picture_turn};
mod readiness;
mod start;
mod watch;
mod webrtc;
use crate::{
    authentication::StoreValidator,
    canonical_consultation::{retry_metadata, store_call},
    canonical_media::replacement::ReplacementPreparationInvocation,
    canonical_runtime::Runtime,
};
use connect_protocol::{
    transitions::{TransitionCommand, TransitionIntent},
    Error, Result,
};
use connect_store::{
    NativeReplacementOrigin, NativeReplacementPrepared, ReplacementConfirmation,
    ReplacementPreparationRequest,
};
use rvoip_core::{
    adapter::ConnectionAdapter,
    ids::{ConnectionId, DeviceId, EndpointId, ParticipantId, SessionId},
    orchestrator::participant_control::DeviceReplacementPreparation,
    participant_transitions::{EndpointConfirmationPolicy, ParticipantReplacementMutation},
};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};
use std::time::Duration;

pub(crate) struct PreparedReplacement {
    pub(crate) role_projection: Arc<crate::canonical_runtime::role_scopes::Scope>,
    pub handle: Arc<DeviceReplacementPreparation>,
    pub(crate) packet_cancellation: packet_cancellation::PreparedPacketCancellation,
    pub(crate) operator: rvoip_core::AuthenticatedPrincipal,
    pub receipt: Arc<NativeReplacementPrepared>,
    origin: NativeReplacementOrigin,
    pub(crate) plan: serde_json::Value,
    recorded: AtomicBool,
    wake: watch::Signals,
    pub(crate) deadline: tokio::time::Instant,
    pub(crate) telephone:
        std::sync::Mutex<Option<Arc<crate::telephone_replacement::allocation::Allocated>>>,
    allocated: std::sync::Mutex<Option<Arc<allocation::AllocatedReplacement>>>,
    original_cleanup_facts: discard::OriginalPreparationFacts,
    public_discard: Arc<tokio::sync::Mutex<discard::OwnedDiscard>>,
    public_video: Arc<public_video::Preparation>,
    failed_allocation:
        std::sync::OnceLock<Arc<connect_store::NativeReplacementAllocationUncertain>>,
    /// RT-6 step 4a: the Session owner following this replacement.
    pub(crate) owner_shadow:
        std::sync::OnceLock<Arc<crate::session_runtime::shadow_replace::ShadowReplace>>,
}
impl PreparedReplacement {
    pub(crate) fn operation_id(&self) -> &str {
        &self.origin.request().operation_id
    }
}
impl Drop for PreparedReplacement {
    fn drop(&mut self) {
        if let Some(shadow) = self.owner_shadow.get() {
            shadow.settle(self.handle.is_committed());
        }
        self.handle.cancel();
    }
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
fn text(value: &serde_json::Value, key: &str) -> Result<String> {
    value[key]
        .as_str()
        .map(str::to_owned)
        .ok_or_else(Error::storage)
}
fn number(value: &serde_json::Value, key: &str) -> Result<u64> {
    value[key].as_u64().ok_or_else(Error::storage)
}
fn intent(plan: &serde_json::Value) -> Result<ParticipantReplacementMutation> {
    let expected = &plan["expected_preparation"];
    let confirmation: ReplacementConfirmation =
        serde_json::from_value(plan["confirmation"].clone()).map_err(|_| Error::storage())?;
    Ok(ParticipantReplacementMutation {
        operation_id: text(expected, "operation_id")?,
        correlation_id: text(expected, "operation_id")?,
        expected_revision: number(expected, "participant_revision")?,
        participant: ParticipantId::from_string(text(expected, "participant")?),
        source: ConnectionId::from_string(text(expected, "source")?),
        retained: ConnectionId::from_string(text(expected, "retained")?),
        replacement: ConnectionId::from_string(text(expected, "candidate")?),
        endpoint: EndpointId::from_string(text(expected, "endpoint")?),
        device: DeviceId::from_string(text(expected, "device")?),
        confirmation: match confirmation {
            ReplacementConfirmation::MediaOnly => EndpointConfirmationPolicy::MediaOnly,
            ReplacementConfirmation::AnsweredDtmf { digits } => {
                EndpointConfirmationPolicy::AnsweredDtmf { digits }
            }
        },
    })
}
pub(crate) fn observed(
    handle: &DeviceReplacementPreparation,
    plan: &serde_json::Value,
) -> Result<serde_json::Value> {
    let ticket = handle.prepared_binding();
    let actual = ticket.intent();
    if handle.is_committed()
        || handle.cancellation().is_cancelled()
        || actual != &intent(plan)?
        || ticket.appearance().role()
            != &crate::canonical_runtime::participant_role(&text(plan, "source_role")?)
    {
        return Err(Error::forbidden());
    }
    Ok(
        serde_json::json!({"operation_id":actual.operation_id,"session":ticket.appearance().session().as_str(),"participant":actual.participant.as_str(),"membership_epoch":ticket.appearance().membership_epoch(),"source":actual.source.as_str(),"retained":actual.retained.as_str(),"candidate":ticket.binding().connection().as_str(),"endpoint":ticket.binding().endpoint().as_str(),"device":ticket.binding().device().as_str(),"generation":ticket.generation(),"participant_revision":actual.expected_revision}),
    )
}
impl Runtime {
    pub(crate) fn queue_replacement(
        self: &Arc<Self>,
        credential: String,
        command: TransitionCommand,
        record: String,
    ) {
        let Ok(mut jobs) = self.consultation_jobs.lock() else {
            return;
        };
        if jobs.len() >= self.media.store.limits().connections || !jobs.insert(record.clone()) {
            return;
        }
        let Ok(mut work) = self.work.lock() else {
            jobs.remove(&record);
            return;
        };
        self.reap_control_work(&mut work);
        let runtime = self.clone();
        let job = Job {
            runtime: Arc::downgrade(self).into(),
            record: record.clone(),
        };
        work.spawn(self.drive_admitted(async move {
            let _job=job;
            let result=preflight::run(crate::canonical_consultation::MovementWait::new(&runtime.media.store),&runtime.stop,
                || runtime.prepare_replacement(credential.clone(),command.clone(),record.clone()),
                || {
                    let store=runtime.media.store.clone();let key=credential.clone();
                    let command=command.clone();let record=record.clone();
                    store_call(move || store.native_replacement_preflight_unstarted(&key,command,&record))
                }).await;
            if let Err(error)=result {
                if matches!(error.code.as_str(),"unsupported-media-profile"|"invalid-request"|"forbidden"|"conflict") {
                    let _=retry_metadata(&runtime.media.store, &runtime.stop,||{let store=runtime.media.store.clone();let key=credential.clone();let command=command.clone();let code=error.code.clone();store_call(move||store.fail_native_replacement_preflight(&key,command,&code))}).await;
                }
                tracing::debug!(target:"connect_service::canonical_replacement",code=%error.code,"Native replacement preparation deferred or refused");
            }
            let saved=runtime.replacements.lock().ok().and_then(|m|m.get(&record).cloned());
            if let Some(saved)=saved {runtime.watch_replacement(record,saved).await;}
        }));
    }
    async fn prepare_replacement(
        self: &Arc<Self>,
        credential: String,
        command: TransitionCommand,
        record: String,
    ) -> Result<()> {
        let saved = {
            self.replacements
                .lock()
                .map_err(|_| Error::storage())?
                .get(&record)
                .cloned()
        };
        if let Some(saved) = saved {
            return self.record_replacement(&saved).await;
        }
        let origin = retry_metadata(&self.media.store, &self.stop, || {
            let store = self.media.store.clone();
            let key = credential.clone();
            let c = command.clone();
            store_call(move || store.native_replacement_origin(&key, c))
        })
        .await?;
        let ctx = retry_metadata(&self.media.store, &self.stop, || {
            let store = self.media.store.clone();
            let origin = origin.clone();
            store_call(move || store.native_replacement_context(&origin))
        })
        .await?;
        let telephone_route = match ctx.target_transport {
            connect_protocol::provisioning::EndpointTransport::Quic
            | connect_protocol::provisioning::EndpointTransport::Webtransport
            | connect_protocol::provisioning::EndpointTransport::Webrtc => None,
            connect_protocol::provisioning::EndpointTransport::Telephone => {
                let reference = ctx
                    .target_secret_ref
                    .as_deref()
                    .ok_or_else(Error::forbidden)?;
                Some(self.telephone_route(reference)?.1)
            }
            _ => {
                return Err(Error::new(
                    "unsupported-media-profile",
                    "Replacement transport is not configured",
                ));
            }
        };
        if ctx.candidate_connection_id.is_some() {
            let claim = Arc::new(
                retry_metadata(&self.media.store, &self.stop, || async {
                    let read = self.replacement_read(&origin)?;
                    let store = self.media.store.clone();
                    store_call(move || store.claim_native_replacement_candidate(read)).await
                })
                .await?,
            );
            let attempt = retry_metadata(&self.media.store, &self.stop, || {
                let store = self.media.store.clone();
                let claim = claim.clone();
                store_call(move || store.begin_native_candidate_retirement(&claim))
            })
            .await?;
            if let Some(attempt) = attempt {
                let attempt = Arc::new(attempt);
                let deadline = tokio::time::Instant::now()
                    + Duration::from_secs(
                        (claim.expires_at() - chrono::Utc::now().timestamp()).clamp(0, 30) as u64,
                    );
                let joined = self
                    .native_workers
                    .retire(
                        claim.connection_id(),
                        self.media.store.limits().connections.saturating_mul(2),
                        &self.stop,
                        deadline,
                    )
                    .await;
                let lane = match joined {
                    Ok(lane) => lane,
                    Err(error) => {
                        let _ = retry_metadata(&self.media.store, &self.stop, || {
                            let store = self.media.store.clone();
                            let attempt = attempt.clone();
                            store_call(move || {
                                store.native_candidate_retirement_uncertain(&attempt)
                            })
                        })
                        .await;
                        return Err(error);
                    }
                };
                retry_metadata(&self.media.store, &self.stop, || {
                    let store = self.media.store.clone();
                    let attempt = attempt.clone();
                    let claim = claim.clone();
                    let natives = self.media_adapters();
                    store_call(move || {
                        store.complete_native_candidate_retirement(
                            &attempt,
                            &crate::canonical_native::Absent {
                                natives,
                                id: ConnectionId::from_string(claim.runtime_connection_id()),
                                generation: claim.generation(),
                            },
                        )
                    })
                })
                .await?;
                lane.release()?;
            }
        }
        // The Core revision is an optimistic input, checked again by its
        // once-only preparation. No coordinator may span fresh Store admission.
        let role_projection = self.role_scopes.session(&command.session_id)?;
        let sid = SessionId::from_string(command.session_id.clone());
        let candidate = match &command.intent {
            TransitionIntent::Replace {
                candidate_connid, ..
            } => candidate_connid
                .clone()
                .unwrap_or_else(|| format!("replacement_{}", record)),
            _ => return Err(Error::forbidden()),
        };
        let native_request = ReplacementPreparationRequest {
            candidate_connection_id: candidate,
            participant_revision: retry_metadata(&self.media.store, &self.stop, || async {
                self.core
                    .try_participant_revision(&sid)
                    .map_err(crate::canonical_runtime::participant_observation_error)
            })
            .await?,
            timeout_seconds: 30,
            telephone_policy: None,
            confirmation: ReplacementConfirmation::MediaOnly,
        };
        let request = if let Some(route) = &telephone_route {
            route.policy.request(
                native_request.candidate_connection_id,
                native_request.participant_revision,
            )
        } else {
            native_request
        };
        let lease = retry_metadata(&self.media.store, &self.stop, || async {
            let read = self.replacement_read(&origin)?;
            let store = self.media.store.clone();
            let request = request.clone();
            store_call(move || store.prepare_native_replacement(read, request)).await
        })
        .await?;
        let Some(lease) = lease else {
            return Err(Error::new(
                "reconciliation-required",
                "Replacement preparation was already attempted",
            ));
        };
        let lease = Arc::new(lease);
        let plan = lease.plan()?;
        // The original reservation already exists. Keep that SAME lease in
        // this worker across temporary pre-begin refusal; never re-run whole
        // preparation or create another reservation/effect/Core ticket.
        let expires = lease.expires_at();
        let begin_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        let begin_until = Arc::new(std::sync::atomic::AtomicI64::new(expires));
        let begun = preflight::reserved(crate::canonical_consultation::MovementWait::new(&self.media.store),&self.stop, begin_deadline, || async {
            // A coordinator wait owns no source proof. Every refused iteration
            // drops coordinator/read aliases before the helper's bounded pause.
            let roles = tokio::select! {
                biased;
                _ = self.stop.cancelled() => return Err(Error::forbidden()),
                _ = tokio::time::sleep_until(begin_deadline) => return Err(Error::new("authority-busy", "Original replacement begin cutoff expired")),
                roles = role_projection.lock() => roles,
            };
            // These current SQL/credential lookups can wait on the primary
            // connection. Keep that wait off the async executor so packet and
            // original SQL owners can release their custody. The existing
            // control-poll registry retains the actual blocking handle.
            let runtime = self.clone();
            let resolution_lease = lease.clone();
            let credential = credential.clone();
            let plan = plan.clone();
            let telephone_route = telephone_route.clone();
            let begin_until_for_resolution = begin_until.clone();
            let resolution_wait = connect_store::AuthorityWait::new(
                begin_deadline.saturating_duration_since(tokio::time::Instant::now()),
            );
            let _cancel_resolution = resolution_wait.cancel_on_drop();
            let owned_wait = resolution_wait.clone();
            let resolution = self.owned_store_call(move || {
                let mut first_until = begin_until_for_resolution.load(Ordering::Acquire);
                let resolved_read = runtime.media.store.native_replacement_preparation_attempt_read_with_wait(
                    &resolution_lease,
                    &mut first_until,
                    &owned_wait,
                );
                // Capture the first resolved facts even if a subsequent file
                // or SQL admission fails before producing a full owned Read.
                begin_until_for_resolution.fetch_min(first_until, Ordering::AcqRel);
                let read = resolved_read?;
                // Capture even a Read whose later registry/credential resolution
                // refuses. Subsequent reads may only shorten this first cutoff.
                begin_until_for_resolution.fetch_min(read.expires_at(), Ordering::AcqRel);
                // Cold classification under this SAME actual original Read.
                // This consults current private floors/partners as well as the
                // frozen profile; no SQL is added to Core or packet callbacks.
                let public_video_required = runtime.media.store
                    .native_replacement_public_video_eligible(&read)?;
                let entries = runtime.media.replacement_preparation_entries(&read)?;
                let actor = runtime.media.store.revalidate(&credential).map_err(|error| {
                    tracing::debug!(target:"connect_service::canonical_replacement",stage="preparation-credential",code=%error.code,"Replacement preparation authority refused");
                    error
                })?;
                let principal = StoreValidator::canonical(runtime.media.store.clone())
                    .principal(actor)
                    .map_err(|_| {
                        tracing::debug!(target:"connect_service::canonical_replacement",stage="preparation-principal","Replacement preparation authority refused");
                        Error::forbidden()
                    })?;
                if principal.subject != read.caller().actor.identity_id {
                    tracing::debug!(target:"connect_service::canonical_replacement",stage="preparation-subject","Replacement preparation authority refused");
                    return Err(Error::forbidden());
                }
                let telephone_target = if let Some(route) = &telephone_route {
                    let old = runtime
                        .media
                        .replacement_source_owner_with_entries(&read, &entries)
                        .map_err(|_| Error::forbidden())?;
                    Some(Arc::new(crate::telephone_replacement::authority::target(
                        &runtime,
                        &read,
                        route,
                        &text(&plan["telephone_route"], "destination")?,
                        &old.member,
                    )?))
                } else {
                    None
                };
                Ok((read, entries, principal, telephone_target, public_video_required))
            });
            tokio::pin!(resolution);
            let resolved = tokio::select! { biased;
                _ = self.stop.cancelled() => None,
                _ = tokio::time::sleep_until(begin_deadline) => None,
                result = &mut resolution => Some(result),
            };
            let resolved = match resolved {
                Some(result) => result,
                None => {
                    resolution_wait.cancel();
                    // Join the SAME original blocking owner. Any late read is
                    // discarded here, never allowed to begin after this cutoff.
                    drop(resolution.await);
                    drop(roles);
                    return Err(if self.stop.is_cancelled() {
                        Error::forbidden()
                    } else {
                        Error::new("authority-busy", "Original replacement begin cutoff expired")
                    });
                }
            };
            let (read, entries, principal, telephone_target, public_video_required) = match resolved {
                Ok(value) => value,
                Err(error) => { drop(roles); return Err(error); }
            };
            // This new await permits shutdown while resolution is owned by
            // the blocking pool. Join it, then refuse before durable begin.
            if self.stop.is_cancelled() {
                drop(read);
                drop(roles);
                return Err(Error::forbidden());
            }
            if tokio::time::Instant::now() >= begin_deadline {
                drop(read);
                drop(roles);
                return Err(Error::new("authority-busy", "Original replacement begin cutoff expired"));
            }
            // Invocation-local scalar only: fresh current reads may shorten,
            // never renew the first actual Read's original absolute cutoff.
            let until = begin_until.fetch_min(read.expires_at(), Ordering::AcqRel)
                .min(read.expires_at());
            let store = self.media.store.clone();
            let lease = lease.clone();
            let result = store_call(move || store.begin_native_replacement_preparation_before(&lease, read, until)).await;
            match result {
                Ok((attempt, read)) => Ok((attempt, read, entries, principal, telephone_target, public_video_required, roles)),
                Err(error) => { drop(roles); Err(error) }
            }
        }).await;
        let (attempt, read, entries, principal, telephone_target, public_video_required, roles) =
            match begun {
                Ok(value) => value,
                Err(error) => {
                    self.abort_unstarted_replacement(lease, &error.code).await;
                    return Err(error);
                }
            };
        let deadline = watch::deadline(expires);
        let invocation = ReplacementPreparationInvocation {
            policy: self.media.clone(),
            read: Arc::new(read),
            entries,
            principal: principal.clone(),
            intent: intent(&plan)?,
            deadline,
            cancel: self.stop.child_token(),
            telephone: telephone_target,
        };
        #[cfg(feature = "test-support")]
        invocation.probe_registry_for_test(&command.operation_id);
        // Only this successful original begin may invoke Core, once. Core owns
        // only a capacity/binding ticket here;
        // all allocation/target IO phases remain independently default-denied.
        let actual = (|| {
            // Historical cleanup metadata comes from this SAME original held
            // preparation. It grants no later admission or media permission.
            let facts = discard::OriginalPreparationFacts::capture(&invocation)?;
            let public_video = public_video::Preparation::new(public_video_required);
            self.core
                .prepare_staged_device_replacement_with_held(
                    &sid,
                    principal.clone(),
                    invocation.intent.clone(),
                    deadline,
                    invocation.cancel.clone(),
                    &invocation,
                )
                .map(|handle| (handle, facts, public_video))
        })();
        drop(roles);
        drop(invocation);
        let (handle, original_cleanup_facts, public_video) = match actual {
            Ok(value) => value,
            Err(error) => {
                tracing::debug!(target:"connect_service::canonical_replacement",?error,"Actual managed Core preparation refused");
                let store = self.media.store.clone();
                store_call(move || store.native_replacement_preparation_uncertain(attempt)).await?;
                return Err(Error::new(
                    "reconciliation-required",
                    "Managed Core preparation is uncertain",
                ));
            }
        };
        let observation = match observed(&handle, &plan) {
            Ok(v) => v,
            Err(error) => {
                handle.cancel();
                let store = self.media.store.clone();
                store_call(move || store.native_replacement_preparation_uncertain(attempt)).await?;
                return Err(error);
            }
        };
        let receipt = Arc::new(attempt.prepared(observation)?);
        let saved = Arc::new(PreparedReplacement {
            role_projection: role_projection.clone(),
            packet_cancellation: packet_cancellation::PreparedPacketCancellation::new(
                handle.cancellation(),
            ),
            operator: principal,
            handle,
            receipt,
            origin,
            plan,
            recorded: AtomicBool::new(false),
            wake: Default::default(),
            deadline,
            telephone: std::sync::Mutex::new(None),
            allocated: std::sync::Mutex::new(None),
            failed_allocation: Default::default(),
            owner_shadow: Default::default(),
            original_cleanup_facts,
            public_discard: Arc::new(tokio::sync::Mutex::new(discard::OwnedDiscard::Empty)),
            public_video: Arc::new(public_video),
        });
        self.replacements
            .lock()
            .map_err(|_| Error::storage())?
            .insert(record, saved.clone());
        self.record_replacement(&saved).await?;
        if let Some(route) = telephone_route {
            let leg = self.allocate_telephone_replacement(&saved, route).await?;
            let runtime = self.clone();
            let pending = saved.clone();
            self.work.lock().map_err(|_| Error::storage())?.spawn(async move {
                if let Err(error) = runtime.submit_telephone_replacement(&pending, &leg).await {
                    tracing::debug!(target:"connect_service::telephone_replacement",code=%error.code,"Telephone replacement submission stopped");
                }
                // Answer/readiness/confirmation remain independently fenced;
                // submission itself can never commit a speaking route.
            });
        }
        Ok(())
    }
    async fn abort_unstarted_replacement(
        &self,
        lease: Arc<connect_store::NativeReplacementPreparationLease>,
        code: &str,
    ) {
        if !matches!(
            code,
            "forbidden" | "conflict" | "invalid-request" | "unsupported-media-profile"
        ) {
            return;
        }
        let _ = retry_metadata(&self.media.store, &self.stop, || {
            let store = self.media.store.clone();
            let lease = lease.clone();
            let code = code.to_owned();
            store_call(move || store.abort_native_replacement_preparation(&lease, &code))
        })
        .await;
    }
    fn replacement_read(
        &self,
        origin: &NativeReplacementOrigin,
    ) -> Result<connect_store::NativeReplacementPreparationRead> {
        let request = origin.request();
        let source_id = request
            .connection_id
            .as_deref()
            .ok_or_else(Error::forbidden)?;
        let retained_id = request.intent.retained();
        let sources = self
            .media
            .scene_origins(&request.session_id)
            .map_err(|_| Error::forbidden())?;
        let remote = sources
            .iter()
            .find(|s| s.connection_id() == retained_id)
            .ok_or_else(|| Error::new("not-ready", "Retained replacement route is not live"))?;
        let source = if let Some(native) = sources.iter().find(|s| s.connection_id() == source_id) {
            connect_store::NativeReplacementSourceOrigin::Native(native.clone())
        } else {
            let retained = self
                .media
                .entry(&ConnectionId::from_string(
                    remote.runtime_connection_id().to_owned(),
                ))
                .map_err(|_| Error::forbidden())?;
            let phone = self
                .media
                .telephone_sources(&retained)?
                .into_iter()
                .filter_map(|p| p.established_origin())
                .find(|o| o.snapshot().connection_id == source_id)
                .ok_or_else(|| {
                    Error::new("not-ready", "Original replacement source is not live")
                })?;
            connect_store::NativeReplacementSourceOrigin::Telephone(phone)
        };
        self.media
            .store
            .try_native_replacement_preparation_read(origin, &source, remote)
    }
    async fn record_replacement(&self, saved: &PreparedReplacement) -> Result<()> {
        if saved.recorded.load(Ordering::Acquire) {
            return Ok(());
        }
        let record = retry_metadata(&self.media.store, &self.stop, || {
            let store = self.media.store.clone();
            let receipt = saved.receipt.clone();
            let public_video = saved.public_video.clone();
            let original_record = saved.origin.record_id().to_owned();
            store_call(move || {
                if public_video.required() {
                    let (record, reservation) = store
                        .record_native_replacement_prepared_with_public_video_intent(receipt)?;
                    public_video.install(&original_record, reservation)?;
                    Ok(record)
                } else {
                    store.record_native_replacement_prepared(&receipt)
                }
            })
        })
        .await?;
        if !saved.recorded.swap(true, Ordering::AcqRel)
            && record.state == connect_protocol::transitions::OperationState::Preparing
            && record.record_id == saved.origin.record_id()
            && record.operation_id == saved.operation_id()
        {
            self.media.store.announce_runtime_operation(
                &saved.operator.subject,
                &record.operation_id,
                &record.record_id,
                record.state.as_str(),
                record.revision,
                true,
            );
        }
        Ok(())
    }
    async fn watch_replacement(self: &Arc<Self>, record: String, saved: Arc<PreparedReplacement>) {
        let diagnostic_started = tokio::time::Instant::now();
        let mut commits = self.media.commits();
        let mut recovery = watch::Cleanup::default();
        let mut route_lost = false;
        let cancellation = saved.handle.cancellation();
        loop {
            commits.arm();
            // A failed original allocation owns one immutable historical receipt.
            // Reobserve it even when its first settlement lost a SQL/cancel race;
            // this never allocates/configures another physical candidate.
            if let Some(capture) = saved.failed_allocation.get().cloned() {
                let store = self.media.store.clone();
                let _ = self
                    .owned_store_call(move || {
                        store.native_replacement_allocation_capture_uncertain(&capture)
                    })
                    .await;
            }
            let captured = saved
                .allocated
                .lock()
                .ok()
                .and_then(|a| a.clone())
                .and_then(|a| a.started.lock().ok().and_then(|s| s.clone()))
                .and_then(|s| s.commit.lock().ok().and_then(|c| c.clone()));
            let allocated = saved.allocated.lock().ok().and_then(|a| a.clone());
            if let (Some(movement::Capture::Refused(captured)), Some(physical)) = (
                &captured,
                allocated
                    .as_ref()
                    .and_then(|a| a.webrtc.as_ref())
                    .filter(|_| saved.public_video.required()),
            ) {
                let result: Result<()> = async {
                    self.retire_refused_original_public_video(&saved, physical)
                        .await?;
                    let store = self.media.store.clone();
                    let captured = captured.clone();
                    self.owned_store_call(move || {
                        store.native_replacement_commit_uncertain(&captured)
                    })
                    .await?;
                    Ok(())
                }
                .await;
                match result {
                    Ok(()) => {
                        self.replacements
                            .lock()
                            .unwrap_or_else(|p| p.into_inner())
                            .remove(&record);
                    }
                    Err(error) => {
                        tracing::debug!(target:"connect_service::canonical_replacement",record=%record,code=%error.code,
                            "Refused cut original WebRTC retirement remains owned");
                        if recovery.retry(&self.stop, &saved.wake, &mut commits).await {
                            continue;
                        }
                        self.retirement_failed.store(true, Ordering::Release);
                    }
                }
                return;
            }
            if let Some(captured) = captured {
                match captured {
                    // Recorded once already: a replay would only wait to reread it.
                    movement::Capture::Known(captured) if captured.recording.recorded() => {}
                    movement::Capture::Known(captured) => {
                        let _ = captured
                            .recording
                            .record(
                                &self.stop,
                                crate::canonical_consultation::MovementWait::new(&self.media.store),
                                || {
                                    let store = self.media.store.clone();
                                    let capture = captured.value.clone();
                                    move || store.record_native_replacement_committed(&capture)
                                },
                            )
                            .await;
                    }
                    movement::Capture::Unknown(captured) | movement::Capture::Refused(captured) => {
                        let _ = retry_metadata(&self.media.store, &self.stop, || {
                            let store = self.media.store.clone();
                            let capture = captured.clone();
                            store_call(move || store.native_replacement_commit_uncertain(&capture))
                        })
                        .await;
                    }
                    movement::Capture::NotSubmitted(captured) => {
                        let _ = retry_metadata(&self.media.store, &self.stop, || {
                            let store = self.media.store.clone();
                            let capture = captured.clone();
                            store_call(move || {
                                store.record_native_replacement_commit_not_submitted(&capture)
                            })
                        })
                        .await;
                    }
                }
            }
            let telephone = saved.telephone.lock().ok().and_then(|a| a.clone());
            let telephone_capture = telephone
                .as_ref()
                .and_then(|leg| leg.resources.lock().ok().and_then(|s| s.clone()))
                .and_then(|started| started.commit.lock().ok().and_then(|c| c.clone()));
            if let Some(captured) = telephone_capture {
                match captured {
                    crate::telephone_replacement::movement::Capture::Known(known) => {
                        let _ = known.record(self).await;
                    }
                    crate::telephone_replacement::movement::Capture::Unknown(captured) => {
                        let _ = retry_metadata(&self.media.store, &self.stop, || {
                            let store = self.media.store.clone();
                            let capture = captured.clone();
                            store_call(move || {
                                store.record_telephone_replacement_commit_uncertain(&capture)
                            })
                        })
                        .await;
                    }
                }
            }
            // A historical settlement can announce its own commit. Only
            // subsequent commits invalidate the following current reads.
            commits.arm();
            let intent = saved.handle.intent();
            let source = watch::observe(self, &intent.source);
            let retained = watch::observe(self, &intent.retained);
            let candidate = &intent.replacement;
            let native = self.native_release(candidate);
            let lifetime = allocated
                .as_ref()
                .and_then(|a| a.physical.upgrade())
                .map(|physical| physical.lifetime.clone());
            let generation = saved.handle.prepared_binding().generation();
            // A dormant SIP reservation is not yet an admitted dialog.
            let sip = telephone
                .as_ref()
                .filter(|leg| leg.context.route_attached(candidate, generation));
            let deadline = telephone
                .as_ref()
                .and_then(|leg| leg.target.principal.expires_at)
                .map(|at| saved.deadline.min(watch::deadline(at.timestamp())))
                .unwrap_or(saved.deadline);
            let mut diagnostic_stage = "target-current";
            let mut diagnostic_code = None;
            let target_lost = if route_lost {
                diagnostic_stage = "target-route-retired";
                true
            } else if let Some(telephone) = &telephone {
                let absent = self
                    .telephone_route(&telephone.route.policy.route_reference)
                    .map_or(true, |(adapter, _)| {
                        !adapter.is_connection_live(&saved.handle.intent().replacement)
                    });
                let current = self
                    .media
                    .store
                    .telephone_replacement_submission_read(telephone.receipt.clone());
                if absent
                    || current.as_ref().is_err_and(|e| {
                        !matches!(e.code.as_str(), "authority-busy" | "storage-unavailable")
                    })
                {
                    tracing::debug!(target:"connect_service::telephone_replacement",record=%record,absent,code=?current.as_ref().err().map(|e|e.code.as_str()),"Telephone preparation watcher lost target");
                }
                absent
                    || current.is_err_and(|e| {
                        !matches!(e.code.as_str(), "authority-busy" | "storage-unavailable")
                    })
            } else if let Some(allocated) = allocated {
                let resources_lost = allocated
                    .started
                    .lock()
                    .ok()
                    .and_then(|s| s.clone())
                    .is_some_and(|s| {
                        if s.controller.active_bindings().is_empty() {
                            diagnostic_stage = "target-active-bindings-empty";
                            true
                        } else {
                            let lost = s
                                .policy
                                .activation
                                .get()
                                .and_then(|a| a.confirmed_generation())
                                != Some(saved.handle.prepared_binding().generation());
                            if lost {
                                diagnostic_stage = "target-activation-generation";
                            }
                            lost
                        }
                    });
                let physical_lost = resources_lost
                    || allocated.physical.upgrade().is_none_or(|p| {
                        let lost = p.lifetime.is_cancelled();
                        if lost {
                            diagnostic_stage = "target-physical-cancelled";
                        }
                        lost
                    })
                    || {
                        let lost = !self.native_connection_live(&saved.handle.intent().replacement);
                        if lost {
                            diagnostic_stage = "target-adapter-not-live";
                        }
                        lost
                    };
                if !resources_lost && physical_lost && diagnostic_stage == "target-current" {
                    diagnostic_stage = "target-physical-owner-absent";
                }
                let store = self.media.store.clone();
                let receipt = allocated.receipt.clone();
                let current =
                    store_call(move || store.check_native_replacement_allocated_target(&receipt))
                        .await;
                physical_lost
                    || current.is_err_and(|e| {
                        let lost =
                            !matches!(e.code.as_str(), "storage-unavailable" | "authority-busy");
                        if lost {
                            diagnostic_stage = "target-store-current";
                            diagnostic_code = Some(e.code);
                        }
                        lost
                    })
            } else {
                false
            };
            let valid = if target_lost {
                false
            } else if !commits.registered() {
                // This compatibility worker still depends on Store authority
                // notices. Do not park an unobservable private candidate.
                diagnostic_stage = "store-watch-unavailable";
                false
            } else if tokio::time::Instant::now() >= deadline {
                diagnostic_stage = "preparation-expired";
                false
            } else if cancellation.is_cancelled() {
                diagnostic_stage = "root-cancelled";
                false
            } else if self.stop.is_cancelled() {
                diagnostic_stage = "runtime-cancelled";
                false
            } else {
                match self.replacement_read(&saved.origin) {
                    Ok(read) => {
                        let current = read.current();
                        if !current {
                            diagnostic_stage = "source-read-not-current";
                        }
                        current && {
                            let same_role = read.context().role
                                == saved.plan["source_role"].as_str().unwrap_or("");
                            if !same_role {
                                diagnostic_stage = "source-role-changed";
                            }
                            same_role
                        }
                    }
                    Err(error)
                        if matches!(
                            error.code.as_str(),
                            "authority-busy" | "storage-unavailable"
                        ) =>
                    {
                        true
                    }
                    Err(error) => {
                        diagnostic_stage = "source-read-refused";
                        diagnostic_code = Some(error.code.clone());
                        tracing::debug!(target:"connect_service::canonical_replacement",record=%record,code=%error.code,"Replacement preparation watcher lost source");
                        false
                    }
                }
            };
            if !valid {
                tracing::debug!(target:"connect_service::original_replacement_terminal",boundary="service-watcher-before-cancel",
                    stage=diagnostic_stage,result_code=?diagnostic_code,record=%record,
                    operation=%saved.origin.request().operation_id,connection=%saved.handle.intent().replacement,
                    elapsed_us=diagnostic_started.elapsed().as_micros() as u64,"Original replacement terminal boundary");
                let newly_cancelled = saved.handle.cancel();
                if let Some(telephone) = telephone.as_ref().filter(|_| !saved.handle.is_committed())
                {
                    // Only private submissions belong to this preparation watcher.
                    // The committed route has an independent owner and revocation path.
                    let _ = self.abandon_telephone_submission(telephone).await;
                }
                let original_public_cleanup = saved.public_video.required()
                    && !saved.handle.is_committed()
                    && saved
                        .allocated
                        .lock()
                        .ok()
                        .and_then(|a| a.clone())
                        .is_some_and(|a| a.webrtc.is_some());
                if original_public_cleanup {
                    if let Err(error) = cleanup::before_public_abort(
                        self.settle_original_uncertain_start_before_public_abort(&saved),
                        self.finish_original_public_video_abort(&saved),
                    )
                    .await
                    {
                        tracing::debug!(target:"connect_service::original_replacement_terminal",
                            boundary="pre-public-cleanup",stage="cleanup-retry",record=%record,
                            result_code=%error.code,detail=%error.message,
                            "Original pre-public cleanup did not complete");
                        tracing::debug!(target:"connect_service::canonical_replacement",record=%record,code=%error.code,
                            "Original public candidate cleanup/OLD restoration remains owned");
                        if error.code != "cleanup-incomplete"
                            && recovery.retry(&self.stop, &saved.wake, &mut commits).await
                        {
                            continue;
                        }
                        self.retirement_failed.store(true, Ordering::Release);
                        return; // registry retains the unresolved ORIGINAL Root
                    }
                }
                if newly_cancelled || original_public_cleanup {
                    let _ = self.record_replacement(&saved).await;
                    let allocated = saved.allocated.lock().ok().and_then(|a| a.clone());
                    if let Some(allocated) = allocated {
                        let _ = self.record_allocated_replacement(&allocated).await;
                        if !self.released_candidate(&saved).await {
                            // An unresolved route is not a stopped candidate.
                            // Preserve the exact receipt and its registry owner.
                            self.retirement_failed.store(true, Ordering::Release);
                            return;
                        }
                        let started = allocated.started.lock().ok().and_then(|s| s.clone());
                        let uncertain = allocated.failed_start.lock().ok().and_then(|s| s.clone());
                        if let Some(started) = started {
                            let _ = self.record_started_replacement(&started).await;
                            let phases =
                                started.phases.lock().map(|p| p.clone()).unwrap_or_default();
                            for capture in phases {
                                let _ = retry_metadata(&self.media.store, &self.stop, || {
                                    let store = self.media.store.clone();
                                    let capture = capture.clone();
                                    store_call(move || {
                                        store.record_native_replacement_media_phase(&capture)
                                    })
                                })
                                .await;
                            }
                            let _ = retry_metadata(&self.media.store, &self.stop, || {
                                let store = self.media.store.clone();
                                let receipt = started.receipt.clone();
                                let absent = crate::canonical_native::Absent {
                                    natives: self.media_adapters(),
                                    id: saved.handle.intent().replacement.clone(),
                                    generation: saved.handle.prepared_binding().generation(),
                                };
                                store_call(move || {
                                    store.record_native_replacement_started_candidate_stopped(
                                        &receipt, &absent,
                                    )
                                })
                            })
                            .await;
                        } else if let Some(uncertain) = uncertain {
                            let _ = retry_metadata(&self.media.store, &self.stop, || {
                                let store = self.media.store.clone();
                                let uncertain = uncertain.clone();
                                store_call(move || {
                                    store.native_replacement_start_uncertain(&uncertain)
                                })
                            })
                            .await;
                            let _ = retry_metadata(&self.media.store, &self.stop, || {
                                let store = self.media.store.clone();
                                let uncertain = uncertain.clone();
                                let absent = crate::canonical_native::Absent {
                                    natives: self.media_adapters(),
                                    id: saved.handle.intent().replacement.clone(),
                                    generation: saved.handle.prepared_binding().generation(),
                                };
                                store_call(move || {
                                    store.record_native_replacement_uncertain_start_stopped(
                                        &uncertain, &absent,
                                    )
                                })
                            })
                            .await;
                        } else {
                            let _ = retry_metadata(&self.media.store, &self.stop, || {
                                let store = self.media.store.clone();
                                let receipt = allocated.receipt.clone();
                                let absent = crate::canonical_native::Absent {
                                    natives: self.media_adapters(),
                                    id: saved.handle.intent().replacement.clone(),
                                    generation: saved.handle.prepared_binding().generation(),
                                };
                                store_call(move || {
                                    store.record_native_replacement_allocation_stopped(
                                        &receipt, &absent,
                                    )
                                })
                            })
                            .await;
                        }
                    } else if let Some(telephone) = &telephone {
                        if let Some(attempt) = telephone.submission.get() {
                            // Historical custody remains independent of current
                            // authority and cannot create another SIP submission.
                            let capture = attempt.uncertain();
                            let store = self.media.store.clone();
                            let _ = store_call(move || {
                                store.record_telephone_replacement_uncertain(&capture)
                            })
                            .await;
                        }
                    } else {
                        let _ = retry_metadata(&self.media.store, &self.stop, || {
                            let store = self.media.store.clone();
                            let receipt = saved.receipt.clone();
                            store_call(move || {
                                store.record_native_replacement_preparation_stopped(&receipt)
                            })
                        })
                        .await;
                    }
                }
                // The original native media future or RTC worker owns the
                // committed target through actual retirement. Preserve its
                // immutable ready observation for signed delivery recovery.
                if saved.handle.is_committed()
                    && saved
                        .allocated
                        .lock()
                        .ok()
                        .and_then(|a| a.clone())
                        .is_some()
                {
                    return;
                }
                self.replacements
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .remove(&record);
                return;
            }
            let _ = self.record_replacement(&saved).await;
            // No reader, role fence or Core control lease survives this scope.
            let changed = async {
                tokio::select! { biased;
                    _ = watch::optional(native) => route_lost = true,
                    _ = watch::optional(sip.map(|leg| leg.context.route_retired(candidate, generation))) => route_lost = true,
                    _ = watch::optional(lifetime.map(|token| token.cancelled_owned())) => {},
                    _ = source => {},
                    _ = retained => {},
                }
            };
            saved
                .wake
                .wait(&self.stop, &cancellation, deadline, &mut commits, changed)
                .await;
        }
    }
}

impl Runtime {
    /// RT-6 step 4a: once the Store has reserved this replacement, the Session
    /// owner admits the same move and decides alongside, without acting.
    pub(crate) fn follow_in_session_owner(&self, root: &PreparedReplacement) {
        let Some(owner) = self.session_owner.get() else {
            return;
        };
        let intent = root.handle.intent();
        if let Some(shadow) = crate::session_runtime::shadow_replace::ShadowReplace::follow(
            owner,
            root.operator.tenant.as_deref(),
            &root.origin.request().session_id,
            root.operation_id(),
            intent.source.as_str(),
            intent.replacement.as_str(),
        ) {
            let _ = root.owner_shadow.set(shadow);
        }
    }
}

#[cfg(feature = "test-support")]
impl Runtime {
    pub(crate) fn replacement_audio_observer_for_test(
        &self,
        record: &str,
    ) -> Result<crate::CanonicalReplacementAudioObserverForTest> {
        fn lock<T>(value: &std::sync::Mutex<T>) -> Result<std::sync::MutexGuard<'_, T>> {
            value.try_lock().map_err(|error| match error {
                std::sync::TryLockError::WouldBlock => {
                    Error::new("authority-busy", "Private preparation metadata busy")
                }
                std::sync::TryLockError::Poisoned(_) => Error::storage(),
            })
        }
        let root =
            { lock(&self.replacements)?.get(record).cloned() }.ok_or_else(Error::forbidden)?;
        let allocated = { lock(&root.allocated)?.clone() }.ok_or_else(Error::forbidden)?;
        let started = { lock(&allocated.started)?.clone() }.ok_or_else(Error::forbidden)?;
        let preparation = started
            .policy
            .readiness
            .as_ref()
            .and_then(|gate| gate.audio_preroll.get())
            .ok_or_else(Error::forbidden)?;
        Ok(crate::CanonicalReplacementAudioObserverForTest {
            model: Arc::downgrade(&root.handle),
            cancellation: root.handle.cancellation(),
            audio: preparation.observer_for_test(),
        })
    }
}

#[cfg(feature = "test-support")]
impl Runtime {
    pub(crate) fn replacement_successor_observer_for_test(
        &self,
        record: &str,
    ) -> Result<rvoip_core::staged_streams::SuccessorIngressObserverForTest> {
        let root = {
            self.replacements
                .try_lock()
                .map_err(|_| Error::new("authority-busy", "Replacement metadata busy"))?
                .get(record)
                .cloned()
        }
        .ok_or_else(Error::forbidden)?;
        let controller = self.connection_media_controller(&root.handle.intent().replacement)?;
        controller
            .successor_ingress_observer_for_test()
            .map_err(|e| match e {
                rvoip_core::staged_streams::StreamControlError::MetadataBusy => {
                    Error::new("authority-busy", "Successor observation busy")
                }
                _ => Error::forbidden(),
            })
    }
}
