//! One owned, bounded refresh of the exact physical peer's current media.
use super::*;
use crate::canonical_media::{credential_refresh::Invocation, sip_installed::packet_prepare_error};
use rvoip_core::{ids::ConnectionId, staged_streams::metadata_release};
use rvoip_uctp::v2::auth_dispatch::VerifiedCredentialRefresh;
use std::collections::BTreeMap;

struct PhysicalFence {
    refresh: Arc<VerifiedCredentialRefresh>,
    armed: bool,
}
impl Drop for PhysicalFence {
    fn drop(&mut self) {
        if self.armed {
            self.refresh.retire_physical();
        }
    }
}
// Reserve bounded factual-result custody before the first possible effect.
struct ReceiptSlot {
    runtime: Arc<crate::canonical_runtime::Runtime>,
    id: String,
    retained: bool,
}
impl Drop for ReceiptSlot {
    fn drop(&mut self) {
        if !self.retained {
            self.runtime
                .credential_refresh_receipts
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .remove(&self.id);
        }
    }
}
struct WorkerProgress {
    phase: &'static str,
    store_code: Option<String>,
}

impl WorkerProgress {
    fn refusal(&mut self, error: connect_protocol::Error) -> DispatchError {
        self.store_code = Some(error.code.clone());
        store_error(error)
    }
}

/// Whether this exact browser peer still has a media connection of its own.
fn browser_media(
    runtime: &crate::canonical_runtime::Runtime,
    peer: &Arc<rvoip_core::peer_admission::PeerAdmission>,
) -> Result<bool, DispatchError> {
    use rvoip_core::adapter::ConnectionAdapter;
    let Some(host) = runtime.webrtc.get() else {
        return Ok(false);
    };
    let adapter = host.adapter();
    let connections = runtime.media.connections();
    Ok(connections
        .map_err(|_| DispatchError::Authority)?
        .iter()
        .any(|entry| {
            let id = ConnectionId::from_string(entry.origin.runtime_connection_id());
            adapter.is_peer_webrtc_preparation_current(&id, peer)
        }))
}

pub(super) async fn refresh(
    policy: &StorePeerAuthority,
    refresh: Arc<VerifiedCredentialRefresh>,
    held: AuthorityLease,
) -> Result<AuthorityLease, DispatchError> {
    let Some(runtime) = policy.runtime.upgrade() else {
        return Ok(held);
    };
    let Some(physical) = runtime
        .physical_for_peer(refresh.peer())
        .map_err(|_| DispatchError::Authority)?
    else {
        return Ok(held);
    };
    if physical.binding.transport() == rvoip_core::Transport::WebSocket {
        // A browser's media cannot take a new credential yet, so a call of
        // this same socket refuses it. Other people's calls have no say.
        return if browser_media(&runtime, refresh.peer())? {
            Err(DispatchError::Authority)
        } else {
            Ok(held)
        };
    }
    let mut entries = Vec::new();
    for entry in runtime
        .media
        .connections()
        .map_err(|_| DispatchError::Authority)?
    {
        let id = ConnectionId::from_string(entry.origin.runtime_connection_id());
        if runtime
            .native_adapter(physical.binding.transport())
            .map_err(|_| DispatchError::Authority)?
            .physical_source(&id)
            .is_ok_and(|p| Arc::ptr_eq(&p, &physical.binding))
        {
            if !rvoip_core::staged_streams::reliable_data::same_credential(
                &entry.principal,
                &refresh.previous().principal,
            ) {
                return Err(DispatchError::Authority);
            }
            entries.push(entry);
        }
    }
    if entries.is_empty() {
        return Ok(held);
    }
    if refresh.previous().token_id == refresh.next().token_id {
        refresh.mark_media_transition_started();
        let mut fence = PhysicalFence {
            refresh: refresh.clone(),
            armed: true,
        };
        let installation = Installation {
            runtime: &runtime,
            refresh: &refresh,
            lease: &held,
            cutoff: refresh.deadline(),
        };
        for entry in entries {
            let id = ConnectionId::from_string(entry.origin.runtime_connection_id());
            let result = runtime
                .native_adapter(physical.binding.transport())
                .map_err(|_| DispatchError::Authority)?
                .refresh_unchanged_credential(&id, refresh.clone(), &held)
                .map_err(|_| DispatchError::Authority)?;
            installation.install(&entry, &result, &physical).await?;
        }
        if !held.current() || !refresh.current() {
            return Err(DispatchError::Authority);
        }
        fence.armed = false;
        return Ok(held);
    }
    let (request, binding) = {
        let a = held
            .authority::<StoreInvocationAuthority>()
            .ok_or(DispatchError::Authority)?;
        let g = a.guard::<Arc<Grant>>().ok_or(DispatchError::Authority)?;
        if g.policy != policy.id
            || !g.proof.current()
            || g.invocation_id != refresh.refresh_id()
            || g.request.credentials
                != vec![
                    refresh
                        .previous()
                        .token_id
                        .clone()
                        .ok_or(DispatchError::Authentication)?,
                    refresh
                        .next()
                        .token_id
                        .clone()
                        .ok_or(DispatchError::Authentication)?,
                ]
            || g.request.key_id != refresh.key_id()
            || g.request.algorithm != refresh.algorithm()
            || !matches!(g.request.command, PeerCommand::Binding)
        {
            return Err(DispatchError::Authority);
        }
        (g.request.clone(), a.binding().clone())
    };
    // A physically selected SIP pair has no enrolled successor yet. Classify
    // that exact retained peer while its signed Binding and both direction
    // readers are still current. Acquiring the refresh Writer first can
    // withdraw those readers before we can distinguish a pending cut from
    // revoked authority. The worker repeats the in-memory observation only
    // for a cut that races this handoff, before any Begin or adapter effect.
    if entries.iter().any(|entry| entry.telephone_cut_pending()) {
        return Err(DispatchError::AuthorityBusy);
    }
    // Never retain the original Binding-only readers while acquiring a larger
    // union behind a waiting writer. The successor dispatch keeps only metadata.
    drop(held);
    let policy_id = policy.id.clone();
    let stop = policy.stop.clone();
    let (tx, rx) = tokio::sync::oneshot::channel();
    {
        let mut work = runtime.work.lock().map_err(|_| DispatchError::Capacity)?;
        runtime.reap_control_work(&mut work);
        if runtime.stop.is_cancelled()
            || work.len() >= runtime.media.store.limits().connections.saturating_mul(2)
        {
            return Err(DispatchError::Capacity);
        }
        let runtime = runtime.clone();
        work.spawn(async move {
            let mut reply = Some(tx);
            let mut progress = WorkerProgress {
                phase: "admit-original-writer",
                store_code: None,
            };
            let original_records = entries.len();
            let original_record = entries
                .first()
                .filter(|_| original_records == 1)
                .map(|entry| entry.origin.offer_record_id().to_owned());
            let result = worker(
                runtime,
                physical,
                entries,
                refresh.clone(),
                request,
                binding,
                policy_id,
                stop,
                &mut reply,
                &mut progress,
            )
            .await;
            let refused = result.as_ref().err().copied();
            if let Some(reply) = reply {
                if reply.send(result).is_err() && refused.is_none() {
                    refresh.retire_physical();
                }
            }
            if let Some(error) = refused {
                // The original worker has returned its signed reply and
                // released its temporary control owners. Log once here.
                tracing::debug!(target:"connect_service::peer_authority::credential_refresh",
                    refresh = refresh.refresh_id(), ?original_record, original_records,
                    phase = progress.phase, code = ?progress.store_code, ?error,
                    "Original native credential refresh worker refused or ended");
            }
        });
    }
    rx.await.map_err(|_| DispatchError::Closed)?
}
async fn join_refresh_admission<T>(
    mut admission: tokio::task::JoinHandle<connect_protocol::Result<T>>,
    wait: &AuthorityWait,
    cancelled: impl std::future::Future<Output = ()>,
) -> Result<T, DispatchError> {
    tokio::select! { biased;
        result = &mut admission => result.map_err(|_| DispatchError::Authority)?.map_err(store_error),
        _ = cancelled => {
            // This is the original wait and blocking read. A peer closing
            // must not leave an admission owner running outside Runtime work.
            wait.cancel();
            let _ = admission.await;
            Err(DispatchError::Closed)
        }
    }
}

/// Clients wait as long for their answer as the proof lasts, five seconds. A
/// busy answer sent as the proof ends would reach a client that has given up.
const ANSWER_TIME: Duration = Duration::from_secs(1);

/// Read or stage a part of the selected routes for the successor credential. The
/// step takes no lock by waiting, so another holder can refuse it for a
/// moment. Such a refusal has changed nothing: the step runs again when that
/// exact lock is released. The wait keeps the admitted write scopes, so it
/// ends before their proof does, and the refresh is then told as busy.
async fn stage_when_free<T>(
    runtime: &crate::canonical_runtime::Runtime,
    refresh: &VerifiedCredentialRefresh,
    lease: &AuthorityLease,
    proof_expires_at: i64,
    progress: &mut WorkerProgress,
    #[cfg(feature = "test-support")] busy: &str,
    #[cfg(feature = "test-support")] pairs: &[(
        Arc<crate::canonical_media::Connection>,
        Arc<crate::canonical_media::Connection>,
    )],
    mut stage: impl FnMut() -> connect_protocol::Result<T>,
) -> Result<T, DispatchError> {
    let cancelled = refresh.cancellation();
    // A proof that has just ended leaves nothing to wait with.
    let proof_end = crate::canonical_native::offer_deadline(
        proof_expires_at,
        tokio::time::Instant::now(),
        chrono::Utc::now(),
    )
    .map_err(|_| DispatchError::AuthorityBusy)?;
    let answer_by = proof_end.checked_sub(ANSWER_TIME).unwrap_or(proof_end);
    let cutoff = refresh.deadline().min(answer_by);
    loop {
        if !refresh.current() || !lease.current() || runtime.stop.is_cancelled() {
            return Err(DispatchError::Closed);
        }
        let ((staged, mut store), metadata) =
            metadata_release::recording(|| connect_store::Store::contended_attempt(&mut stage));
        let error = match staged {
            Ok(staged) => return Ok(staged),
            Err(error) => error,
        };
        let refused = progress.refusal(error);
        if refused != DispatchError::AuthorityBusy || !(store.blocked() || !metadata.is_empty()) {
            return Err(refused);
        }
        #[cfg(feature = "test-support")]
        for (_, next) in pairs {
            runtime
                .media
                .await_replacement_projection_for_test(
                    &format!("{busy}:{}", next.origin.connection_id()),
                    false,
                    refresh.deadline(),
                    &runtime.stop,
                )
                .await
                .map_err(store_error)?;
        }
        tracing::debug!(
            phase = progress.phase,
            "A credential refresh waits for a held lock"
        );
        let released = async {
            if store.blocked() {
                store.released().await
            } else {
                metadata.released().await
            }
        };
        tokio::select! { biased;
            _ = runtime.stop.cancelled() => return Err(DispatchError::Closed),
            _ = cancelled.cancelled() => return Err(DispatchError::Closed),
            _ = tokio::time::sleep_until(cutoff) => return Err(refused),
            _ = released => {}
        }
        progress.store_code = None;
    }
}

/// The registrations that follow a published credential, or one that was
/// renewed unchanged. Core answers a lock in use by the live media in the same
/// way as missing rights, and an error here ends the person's connection. The
/// recorded refusal tells them apart.
struct Installation<'a> {
    runtime: &'a Arc<crate::canonical_runtime::Runtime>,
    refresh: &'a VerifiedCredentialRefresh,
    lease: &'a AuthorityLease,
    cutoff: tokio::time::Instant,
}

impl Installation<'_> {
    /// Register everything that one connection receives with this refresh.
    async fn install(
        &self,
        entry: &crate::canonical_media::Connection,
        result: &rvoip_uctp::v2::native::RefreshedNativeMedia,
        physical: &crate::canonical_runtime::Physical,
    ) -> Result<(), DispatchError> {
        let runtime = self.runtime;
        let connection = entry.origin.connection_id();
        let id = ConnectionId::from_string(entry.origin.runtime_connection_id());
        result.install_data_origin()?;
        runtime.refresh_native_lifecycle(&id, result, physical)?;
        runtime.refresh_native_dtmf(&id, result, physical)?;
        #[cfg(feature = "test-support")]
        self.pause("credential-refresh-install", connection).await?;
        self.when_free(connection, || {
            runtime.refresh_capability_delivery(&id, result, physical)
        })
        .await?;
        self.when_free(connection, || {
            runtime.refresh_native_reconciliation(&id, result, physical)
        })
        .await
    }

    /// Register, and after a refusal by a held lock wait for its release.
    async fn when_free(
        &self,
        connection: &str,
        mut register: impl FnMut() -> Result<(), DispatchError>,
    ) -> Result<(), DispatchError> {
        let cancelled = self.refresh.cancellation();
        loop {
            let (registered, metadata) = metadata_release::recording(&mut register);
            let Err(refused) = registered else {
                return Ok(());
            };
            if metadata.is_empty() {
                return Err(refused);
            }
            tracing::debug!(connection, "A credential refresh waits for media in use");
            #[cfg(feature = "test-support")]
            self.pause("credential-refresh-install-busy", connection)
                .await?;
            tokio::select! { biased;
                _ = self.runtime.stop.cancelled() => return Err(DispatchError::Closed),
                _ = cancelled.cancelled() => return Err(DispatchError::Closed),
                _ = tokio::time::sleep_until(self.cutoff) => return Err(refused),
                _ = metadata.released() => {}
            }
            if !self.refresh.current() || !self.lease.current() {
                return Err(DispatchError::Closed);
            }
        }
    }

    #[cfg(feature = "test-support")]
    async fn pause(&self, point: &str, connection: &str) -> Result<(), DispatchError> {
        self.runtime
            .media
            .await_replacement_projection_for_test(
                &format!("{point}:{connection}"),
                false,
                self.cutoff,
                &self.runtime.stop,
            )
            .await
            .map_err(store_error)
    }
}

async fn worker(
    runtime: Arc<crate::canonical_runtime::Runtime>,
    physical: Arc<crate::canonical_runtime::Physical>,
    entries: Vec<Arc<crate::canonical_media::Connection>>,
    refresh: Arc<VerifiedCredentialRefresh>,
    request: PeerAuthorityRequest,
    binding: crate::StoreCredentialBinding,
    policy: String,
    stop: CancellationToken,
    reply: &mut Option<tokio::sync::oneshot::Sender<Result<AuthorityLease, DispatchError>>>,
    progress: &mut WorkerProgress,
) -> Result<AuthorityLease, DispatchError> {
    let remaining = refresh
        .deadline()
        .saturating_duration_since(tokio::time::Instant::now())
        .min(Duration::from_secs(2));
    let wait = AuthorityWait::new(remaining);
    let _cancel = wait.cancel_on_drop();
    let origins = entries.iter().map(|e| e.origin.clone()).collect::<Vec<_>>();
    let store = runtime.media.store.clone();
    let req = request.clone();
    let admission_wait = wait.clone();
    let admission = tokio::task::spawn_blocking(move || {
        store.admit_native_credential_refresh(&req, &origins, &admission_wait)
    });
    let (mut proof, plan) = join_refresh_admission(admission, &wait, async {
        tokio::select! {
            _ = refresh.cancellation().cancelled_owned() => (),
            _ = runtime.stop.cancelled() => (),
        }
    })
    .await?;
    progress.phase = "bind-original-controller";
    let expiry = refresh
        .previous()
        .principal
        .expires_at
        .ok_or(DispatchError::Authority)?
        .min(
            refresh
                .next()
                .principal
                .expires_at
                .ok_or(DispatchError::Authority)?,
        )
        .timestamp();
    proof.limit_expiry(expiry).map_err(store_error)?;
    let plan = Arc::new(plan);
    let grant = Arc::new(Grant {
        reading: None,
        _timing: None,
        replacement: None,
        policy,
        invocation_id: refresh.refresh_id().into(),
        proof,
        request,
        credential: refresh.next().clone(),
        native_stream_plan: Mutex::new(None),
        webrtc_answer: Mutex::new(None),
        native_data: Mutex::new(Weak::new()),
    });
    let current = grant.clone();
    let check = refresh.clone();
    let lease = AuthorityLease::checking(
        StoreInvocationAuthority::holding(binding, grant.clone()),
        refresh.deadline(),
        move || current.proof.current() && check.current() && !stop.is_cancelled(),
    );
    let mut pairs = Vec::new();
    let mut invocations = Vec::new();
    let mut rtp_owners = BTreeMap::new();
    for (index, target) in plan.targets().iter().enumerate() {
        let old = entries
            .iter()
            .find(|e| Arc::ptr_eq(&e.origin, target.original()))
            .ok_or(DispatchError::Authority)?;
        let id = ConnectionId::from_string(old.origin.runtime_connection_id());
        let source = runtime
            .native_adapter(physical.binding.transport())
            .map_err(|_| DispatchError::Authority)?
            .physical_source(&id)
            .map_err(|_| DispatchError::Authority)?;
        let controller = runtime
            .native_adapter(physical.binding.transport())
            .map_err(|_| DispatchError::Authority)?
            .media_controller(&id)
            .map_err(|_| DispatchError::Authority)?;
        if !Arc::ptr_eq(&source, &physical.binding)
            || controller.credential_revision() != target.expected_credential_revision()
            || !controller.matches_data_credential(&refresh.previous().principal)
        {
            return Err(DispatchError::Authority);
        }
        // Only this retained port, after physical SIP publication and
        // before the owner's witness, can request a retry on this path.
        if old.telephone_cut_pending() {
            return Err(DispatchError::AuthorityBusy);
        }
        if controller.revision() != target.stream_revision() {
            return Err(DispatchError::Authority);
        }
        let next = runtime
            .media
            .successor(old, target.next().clone(), refresh.next().principal.clone())
            .map_err(|_| DispatchError::Authority)?;
        let rtp = crate::canonical_media::credential_refresh::RtpCredentialOwner::new(
            old.clone(),
            next.clone(),
            &controller,
            target.expected_credential_revision(),
        )
        .map_err(|_| DispatchError::Authority)?;
        rtp_owners.insert(id, Arc::new(rtp));
        pairs.push((old.clone(), next.clone()));
        invocations.push(Invocation {
            policy: runtime.media.clone(),
            plan: plan.clone(),
            grant: grant.clone(),
            refresh: refresh.clone(),
            index,
            next,
        });
    }
    if !lease.current() {
        return Err(DispatchError::Authority);
    }
    progress.phase = "selected-mixed-rtp-preflight";
    #[cfg(feature = "test-support")]
    for (_, next) in &pairs {
        runtime
            .media
            .await_replacement_projection_for_test(
                &format!(
                    "credential-refresh-selection:{}",
                    next.origin.connection_id()
                ),
                false,
                refresh.deadline(),
                &runtime.stop,
            )
            .await
            .map_err(|error| progress.refusal(error))?;
    }
    let selected_rtp = stage_when_free(
        &runtime,
        &refresh,
        &lease,
        grant.proof.expires_at(),
        progress,
        #[cfg(feature = "test-support")]
        "credential-refresh-selection-busy",
        #[cfg(feature = "test-support")]
        &pairs,
        || {
            runtime
                .media
                .prepare_credential_rtp_selection(&runtime.core, &rtp_owners)
        },
    )
    .await?;
    progress.phase = "reserve-result-custody";
    let mut receipt_slot = {
        let mut receipts = runtime
            .credential_refresh_receipts
            .lock()
            .map_err(|_| DispatchError::Capacity)?;
        if receipts.len() >= runtime.media.store.limits().connections.saturating_mul(2)
            || receipts.contains_key(refresh.refresh_id())
        {
            return Err(DispatchError::Capacity);
        }
        receipts.insert(refresh.refresh_id().into(), None);
        ReceiptSlot {
            runtime: runtime.clone(),
            id: refresh.refresh_id().into(),
            retained: false,
        }
    };
    progress.phase = "record-prepared";
    let attempt = runtime
        .media
        .store
        .prepare_native_credential_refresh(&plan, &grant.proof, refresh.refresh_id())
        .map_err(|error| progress.refusal(error))?;
    let staged = async {
        progress.phase = "stage-selected-ordinary-rtp";
        #[cfg(feature = "test-support")]
        for (_, next) in &pairs {
            runtime
                .media
                .await_replacement_projection_for_test(
                    &format!(
                        "credential-refresh-ordinary:{}",
                        next.origin.connection_id()
                    ),
                    false,
                    refresh.deadline(),
                    &runtime.stop,
                )
                .await
                .map_err(|error| progress.refusal(error))?;
        }
        let public = stage_when_free(
            &runtime,
            &refresh,
            &lease,
            grant.proof.expires_at(),
            progress,
            #[cfg(feature = "test-support")]
            "credential-refresh-ordinary-busy",
            #[cfg(feature = "test-support")]
            &pairs,
            || {
                runtime.media.stage_credential_rtp(
                    &runtime.core,
                    &plan,
                    &attempt,
                    &grant.proof,
                    &rtp_owners,
                    selected_rtp.clone(),
                )
            },
        )
        .await?;
        progress.phase = "stage-retained-telephone-rtp";
        let mut telephone = Vec::new();
        for rotation in rtp_owners.values() {
            if let Some(pair) = rotation
                .stage_retained_telephone(&runtime.media.store, &plan, &attempt, &grant.proof)
                .map_err(|error| progress.refusal(error))?
            {
                telephone.push(pair);
            }
        }
        progress.phase = "stage-selected-private-rtp";
        #[cfg(feature = "test-support")]
        for (_, next) in &pairs {
            runtime
                .media
                .await_replacement_projection_for_test(
                    &format!("credential-refresh-private:{}", next.origin.connection_id()),
                    false,
                    refresh.deadline(),
                    &runtime.stop,
                )
                .await
                .map_err(|error| progress.refusal(error))?;
        }
        let private = stage_when_free(
            &runtime,
            &refresh,
            &lease,
            grant.proof.expires_at(),
            progress,
            #[cfg(feature = "test-support")]
            "credential-refresh-private-busy",
            #[cfg(feature = "test-support")]
            &pairs,
            || {
                runtime
                    .media
                    .stage_private_credential_routes(&rtp_owners, &plan, &attempt, &grant.proof)
                    .map_err(packet_prepare_error)
            },
        )
        .await?;
        progress.phase = "verify-staged-rtp";
        if !public.is_ready() || !private.is_ready() {
            return Err(DispatchError::Authority);
        }
        Ok((public, private, telephone))
    }
    .await;
    let (staged_rtp, staged_private, staged_telephone) = match staged {
        Ok(staged) => staged,
        Err(error) => {
            runtime
                .media
                .store
                .record_native_credential_refresh_stopped(&attempt, false)
                .map_err(store_error)?;
            return Err(error);
        }
    };
    #[cfg(feature = "test-support")]
    for (_, next) in &pairs {
        progress.phase = "before-durable-begin";
        runtime
            .media
            .await_replacement_projection_for_test(
                &format!("credential-refresh-begin:{}", next.origin.connection_id()),
                false,
                refresh.deadline(),
                &runtime.stop,
            )
            .await
            .map_err(|error| progress.refusal(error))?;
    }
    progress.phase = "durable-begin";
    if let Err(error) =
        runtime
            .media
            .store
            .try_begin_native_credential_refresh(&attempt, &plan, &grant.proof)
    {
        let failure = progress.refusal(error);
        // The overlay and the privately staged successors can be dropped
        // before a definite refusal. No Core operation has started.
        drop(staged_rtp);
        drop(staged_private);
        drop(staged_telephone);
        if failure == DispatchError::AuthorityBusy {
            if let Some(reply) = reply.take() {
                let _ = reply.send(Err(failure));
            }
        }
        // Keep this exact refusal in the original owned worker after a Busy
        // reply, so SQL exclusion cannot turn it into an ambiguous client
        // timeout. The old physical peer remains valid throughout cleanup.
        let store = runtime.media.store.clone();
        let recording = tokio::task::spawn_blocking(move || {
            let _original = grant;
            store.record_native_credential_refresh_stopped(&attempt, false)
        })
        .await;
        if !matches!(recording, Ok(Ok(()))) {
            tracing::debug!("Original pre-effect credential refusal has no durable observation");
        }
        return Err(failure);
    }
    // A refused journal Begin has not invoked any Core controller. Keep the
    // old credential/media installed through a definite pre-effect failure.
    progress.phase = "publish-core-credential";
    refresh.mark_media_transition_started();
    let mut fence = PhysicalFence {
        refresh: refresh.clone(),
        armed: true,
    };
    let mut results = Vec::new();
    let mut revisions = BTreeMap::new();
    for invocation in &invocations {
        let target = &plan.targets()[invocation.index];
        let id = ConnectionId::from_string(target.original().runtime_connection_id());
        match runtime
            .native_adapter(physical.binding.transport())
            .map_err(|_| DispatchError::Authority)?
            .rebind_verified_credential_with_held(
                &id,
                refresh.clone(),
                target.expected_credential_revision(),
                target.stream_revision(),
                invocation,
                &lease,
            )
            .await
        {
            Ok(result) => {
                revisions.insert(
                    target.original().offer_record_id().into(),
                    result.credential_revision(),
                );
                results.push(result);
            }
            Err(error) => {
                tracing::debug!(
                    ?error,
                    "Original native credential rotation did not return a complete observation"
                );
                let _ = runtime
                    .media
                    .store
                    .record_native_credential_refresh_stopped(&attempt, true);
                return Err(DispatchError::Authority);
            }
        }
    }
    progress.phase = "stage-applied-receipt";
    let receipt = Arc::new(
        attempt
            .applied(revisions)
            .map_err(|error| progress.refusal(error))?,
    );
    runtime
        .credential_refresh_receipts
        .lock()
        .map_err(|_| DispatchError::Authority)?
        .insert(refresh.refresh_id().into(), Some(receipt.clone()));
    receipt_slot.retained = true;
    #[cfg(feature = "test-support")]
    for (_, next) in &pairs {
        progress.phase = "before-applied-recorder";
        runtime
            .media
            .await_replacement_projection_for_test(
                &format!("credential-refresh:{}", next.origin.connection_id()),
                false,
                refresh.deadline(),
                &runtime.stop,
            )
            .await
            .map_err(|error| progress.refusal(error))?;
    }
    progress.phase = "record-applied";
    let cutoff = refresh.deadline();
    let refresh_cancel = refresh.cancellation();
    loop {
        if !refresh.current() || !lease.current() || runtime.stop.is_cancelled() {
            return Err(DispatchError::Closed);
        }
        let store = runtime.media.store.clone();
        let observed = receipt.clone();
        let (recorded, mut wake) = tokio::task::spawn_blocking(move || {
            let mut wake = connect_store::NativeRecoveryWait::default();
            let recorded =
                store.try_record_native_credential_refresh_applied_waiting(&observed, &mut wake);
            (recorded, wake)
        })
        .await
        .map_err(|_| DispatchError::StorageUnavailable)?;
        match recorded {
            Ok(()) => break,
            Err(error) if error.code == "authority-busy" && wake.blocked() => {}
            Err(error) => return Err(progress.refusal(error)),
        }
        #[cfg(feature = "test-support")]
        for (_, next) in &pairs {
            runtime
                .media
                .await_replacement_projection_for_test(
                    &format!(
                        "credential-refresh-write-busy:{}",
                        next.origin.connection_id()
                    ),
                    false,
                    cutoff,
                    &runtime.stop,
                )
                .await
                .map_err(store_error)?;
        }
        tokio::select! { biased;
            _ = runtime.stop.cancelled() => return Err(DispatchError::Closed),
            _ = refresh_cancel.cancelled() => return Err(DispatchError::Closed),
            _ = tokio::time::sleep_until(cutoff) => return Err(DispatchError::Closed),
            _ = wake.released() => {}
        }
    }
    progress.phase = "install-observed-successors";
    receipt_slot.retained = false;
    runtime
        .credential_refresh_receipts
        .lock()
        .map_err(|_| DispatchError::Authority)?
        .remove(refresh.refresh_id());
    runtime
        .media
        .install_successors(&pairs)
        .map_err(|_| DispatchError::Authority)?;
    if let Some(owner) = runtime.session_owner.get() {
        for (old, next) in &pairs {
            owner.signed_in_anew(&old.origin, &next.origin);
        }
    }
    staged_rtp.finish();
    staged_private.finish();
    drop(staged_telephone);
    let installation = Installation {
        runtime: &runtime,
        refresh: &refresh,
        lease: &lease,
        cutoff,
    };
    for ((_, next), result) in pairs.iter().zip(results) {
        installation.install(next, &result, &physical).await?;
    }
    if !lease.current() {
        return Err(DispatchError::Authority);
    }
    fence.armed = false;
    Ok(lease)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn cancelled_credential_admission_keeps_the_original_worker_owned_until_exit() {
        let wait = AuthorityWait::new(Duration::from_secs(2));
        let (entered, running) = tokio::sync::oneshot::channel();
        let (release, released) = std::sync::mpsc::channel();
        let admission = tokio::task::spawn_blocking(move || {
            entered.send(()).unwrap();
            released.recv_timeout(Duration::from_secs(2)).unwrap();
            Ok(())
        });
        running.await.unwrap();
        let mut waiting = std::pin::pin!(join_refresh_admission(
            admission,
            &wait,
            std::future::ready(()),
        ));
        let held = std::future::poll_fn(|context| {
            std::task::Poll::Ready(std::future::Future::poll(waiting.as_mut(), context))
        })
        .await;
        release.send(()).unwrap();
        assert!(held.is_pending());
        assert!(matches!(waiting.await, Err(DispatchError::Closed)));
    }
}
