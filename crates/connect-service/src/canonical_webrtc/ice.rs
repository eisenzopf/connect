//! Original physical restart custody. Wire dispatch remains separately gated.
use super::*;
use crate::canonical_media::Policy;
use crate::canonical_native_streams::CapturedStreamOutcome;
use connect_store::{
    AuthorityWait, NativeIceOrigin, NativeStreamCommitted, NativeStreamLease, PeerAuthorityGuard,
};
use rvoip_core::{peer_admission::PeerAdmission, staged_streams::TransportUpdateSlot};
use rvoip_webrtc::canonical::OriginalWebRtcIceControl;

/// The ordinary signed reply writer owns the original invocation through its
/// actual write. Read the private original answer under that SAME current proof;
/// never embed SDP in operation.updated, shared results or journal projections.
pub(crate) fn ack_details(store: &Store, a: &AuthorizedEnvelope) -> Result<serde_json::Value> {
    let mut details = serde_json::json!({"reply_complete":true});
    if a.envelope().kind() != "connection.update"
        || a.envelope().original()["payload"]["action"] != "ice-restart"
    {
        return Ok(details);
    }
    let authority = a
        .authority::<StoreInvocationAuthority>()
        .ok_or_else(Error::forbidden)?;
    let proof = authority.peer_guard().ok_or_else(Error::forbidden)?;
    let wire = crate::canonical_native_streams::intent(a.envelope())?;
    let update = connect_protocol::webrtc_ice_restart::parse_update(&wire.payload)?;
    if let Some(answer) =
        store.native_ice_answer_with_peer(authority.binding().credential_id(), proof)?
    {
        details["ice_restart"] =
            serde_json::to_value(connect_protocol::webrtc_ice_restart::IceRestartAnswer::new(
                update.details.expected_ice_generation,
                answer,
            )?)
            .map_err(|_| Error::storage())?;
    }
    Ok(details)
}

/// One owned local attempt. Only the caller's tracked worker may own this
/// value. Idle custody holds the exclusive Core slot, never a Store reader or
/// originating AuthorizedEnvelope. Retain it through answer delivery and the
/// original-generation observation; uncertain recovery must never call start.
pub(super) struct Restart {
    policy: Arc<Policy>,
    adapter: Arc<CanonicalWebRtcAdapter>,
    peer: Arc<PeerAdmission>,
    origin: Arc<NativeIceOrigin>,
    credential: String,
    id: ConnectionId,
    lease: Option<NativeStreamLease>,
    receipt: Option<NativeStreamCommitted>,
    slot: Option<TransportUpdateSlot>,
    rtc: Option<OriginalWebRtcIceControl>,
    submitted: bool,
    deadline: Instant,
    stop: CancellationToken,
    physical: CancellationToken,
}
impl Restart {
    /// Consume only a fresh already-begun Store lease. A saved baseline/answer
    /// requires original-attempt reconciliation, never a new physical worker.
    pub(super) fn new(
        policy: Arc<Policy>,
        adapter: Arc<CanonicalWebRtcAdapter>,
        peer: Arc<PeerAdmission>,
        credential: String,
        proof: &PeerAuthorityGuard,
        lease: NativeStreamLease,
        deadline: Instant,
        stop: CancellationToken,
        physical: CancellationToken,
    ) -> std::result::Result<Self, (Error, NativeStreamLease)> {
        if lease
            .ice_restart()
            .is_none_or(|ice| ice.previous_local_answer().is_some() || ice.answer().is_some())
        {
            return Err((
                Error::new(
                    "reconciliation-required",
                    "Original ICE attempt already has negotiation custody",
                ),
                lease,
            ));
        }
        let origin = match policy
            .store
            .native_ice_origin_with_peer(&credential, proof, &lease)
        {
            Ok(origin) => origin,
            Err(e) => return Err((e, lease)),
        };
        let deadline = deadline.min(Instant::now() + Duration::from_secs(30)).min(
            Instant::now()
                + Duration::from_secs(
                    (lease.expires_at() - chrono::Utc::now().timestamp()).max(0) as u64
                ),
        );
        let id = ConnectionId::from_string(lease.runtime_connection_id().to_owned());
        Ok(Self {
            policy,
            adapter,
            peer,
            origin,
            credential,
            id,
            lease: Some(lease),
            receipt: None,
            slot: None,
            rtc: None,
            submitted: false,
            deadline,
            stop,
            physical,
        })
    }
    fn lease(&self) -> Result<&NativeStreamLease> {
        self.lease.as_ref().ok_or_else(Error::forbidden)
    }
    fn diagnostic(&self, phase: &'static str, error: Option<&Error>) {
        #[cfg(feature = "test-support")]
        if std::env::var("CONNECT_GATE6_ICE_DIAGNOSTICS").as_deref() == Ok("1") {
            let code = match error.map(|e| e.code.as_str()) {
                None => "none",
                Some(
                    code @ ("forbidden"
                    | "conflict"
                    | "reconciliation-required"
                    | "authority-busy"
                    | "storage"),
                ) => code,
                _ => "other",
            };
            if code == "authority-busy" && phase != "negotiate" {
                return;
            }
            let generation = self
                .lease
                .as_ref()
                .and_then(|lease| lease.ice_restart())
                .map(|ice| ice.expected_generation());
            eprintln!(
                "rtc-ice-worker-failure {}",
                serde_json::json!({"phase":phase,"code":code,
                "expected_generation":generation,"submitted":self.submitted,"receipt_captured":self.receipt.is_some(),
                "stop_cancelled":self.stop.is_cancelled(),"physical_cancelled":self.physical.is_cancelled(),
                "deadline_elapsed":Instant::now()>=self.deadline})
            );
        }
        #[cfg(not(feature = "test-support"))]
        let _ = (phase, error);
    }
    fn invocation(&self) -> Result<crate::canonical_media::ice::Invocation> {
        if self.stop.is_cancelled()
            || self.physical.is_cancelled()
            || Instant::now() >= self.deadline
        {
            return Err(Error::forbidden());
        }
        let proof = self.policy.store.resume_native_ice_authority(
            &self.credential,
            &self.origin,
            self.lease()?,
            &AuthorityWait::new(self.deadline.saturating_duration_since(Instant::now())),
        )?;
        self.policy.ice_invocation(
            Arc::new(proof),
            self.lease()?,
            self.peer.clone(),
            self.deadline,
        )
    }
    /// Exactly one physical invocation, never called by status/replay. Every
    /// error after submission remains possible-effect; no regather/retry path.
    /// Returns the persisted original answer, not an ICE-ready receipt.
    pub(super) async fn negotiate(
        &mut self,
        authority: &StoreInvocationAuthority,
        cancelled: &CancellationToken,
    ) -> Result<String> {
        tokio::select! { biased;
            _ = cancelled.cancelled() => Err(Error::forbidden()),
            answer = self.negotiate_held(authority) => answer,
        }
    }
    /// Everything before the first physical effect: the rights of this
    /// restart, its slot in the media core, the peer and the saved baseline.
    async fn prepare(
        &mut self,
        authority: &StoreInvocationAuthority,
    ) -> Result<(
        crate::canonical_media::ice::Invocation,
        OriginalWebRtcIceControl,
        String,
        Box<dyn rvoip_core::staged_streams::MediaAuthorityLease>,
    )> {
        // Derive from the handler's SAME interval instead of reacquiring
        // readers behind a waiting authority writer during first negotiation.
        let invocation = self
            .policy
            .held_ice_invocation(authority, self.lease()?, self.peer.clone(), self.deadline)
            .inspect_err(|e| busy_at("held-invocation", e))?;
        let controller = self
            .adapter
            .staged_controller(&self.id)
            .ok_or_else(Error::forbidden)?;
        if self.slot.is_none() {
            let expected = self.lease()?.expected_revision();
            self.slot = Some(
                controller
                    .reserve_transport_update_until(expected, self.deadline, &invocation)
                    .await
                    .map_err(media_error)
                    .inspect_err(|e| busy_at("reserve", e))?,
            );
        }
        let rtc = bounded(
            self.deadline,
            &self.stop,
            &self.physical,
            self.adapter
                .original_ice_control(&self.id, &self.peer, self.deadline),
        )
        .await?
        .map_err(|_| Error::forbidden())?;
        let descriptions = bounded(
            self.deadline,
            &self.stop,
            &self.physical,
            rtc.descriptions(),
        )
        .await?;
        let (Some(local), Some(remote)) = descriptions else {
            return Err(Error::forbidden());
        };
        let proposed = self
            .lease()?
            .ice_restart()
            .ok_or_else(Error::forbidden)?
            .proposed_remote_offer()
            .to_owned();
        let lease = self.lease.as_mut().ok_or_else(Error::forbidden)?;
        self.policy
            .store
            .capture_native_ice_baseline(lease, &local, &remote)
            .inspect_err(|e| busy_at("baseline", e))?;
        let current = self
            .slot
            .as_ref()
            .ok_or_else(Error::forbidden)?
            .current_with_held(&invocation)
            .map_err(media_error)
            .inspect_err(|e| busy_at("current-slot", e))?;
        Ok((invocation, rtc, proposed, current))
    }
    async fn negotiate_held(&mut self, authority: &StoreInvocationAuthority) -> Result<String> {
        if self.submitted {
            return Err(Error::forbidden());
        }
        // Nothing is submitted yet, so a Store lock that was in use for a
        // moment says nothing about this restart. Wait for the release of
        // exactly that lock, within the restart's own limit, and prepare
        // again: every step below gives the same result a second time. A
        // busy answer that names no release stays the answer. The command's
        // own Store interval is kept meanwhile, as through the whole
        // negotiation, so the wait also ends when that interval does.
        let (invocation, rtc, proposed, current) = loop {
            let scope = self.policy.store.release_scope();
            let busy = match scope.scoped(self.prepare(authority)).await {
                Err(error) if error.code == "authority-busy" && scope.refused() => error,
                prepared => break prepared?,
            };
            // A command without such an interval prepares once, as before,
            // and its busy answer stands.
            let Some(interval) = authority.peer_guard().map(|guard| guard.expires_at()) else {
                return Err(busy);
            };
            let left = (interval - chrono::Utc::now().timestamp()).max(0) as u64;
            let until = self
                .deadline
                .min(Instant::now() + Duration::from_secs(left));
            tokio::select! { biased;
                _ = self.stop.cancelled() => return Err(busy),
                _ = self.physical.cancelled() => return Err(busy),
                _ = tokio::time::sleep_until(until) => return Err(busy),
                _ = scope.busy() => (),
            }
        };
        // Baseline persistence can outlive the original allocation. Never
        // dispatch a selected repair to a successor under the old lease.
        if !self
            .adapter
            .is_peer_webrtc_preparation_current(&self.id, &self.peer)
            || self.stop.is_cancelled()
            || self.physical.is_cancelled()
            || Instant::now() >= self.deadline
        {
            return Err(Error::forbidden());
        }
        self.rtc = Some(rtc.clone());
        // Set before the first possible physical effect, including an engine
        // error or cancelled observer. Those outcomes cannot become no-effect.
        self.submitted = true;
        let answer = bounded(
            self.deadline,
            &self.stop,
            &self.physical,
            rtc.restart_ice_as_answerer(&proposed),
        )
        .await?
        .map_err(|_| {
            Error::new(
                "reconciliation-required",
                "Original ICE restart outcome is uncertain",
            )
        })?;
        self.slot
            .as_ref()
            .ok_or_else(Error::forbidden)?
            .current_with_held(&invocation)
            .map_err(media_error)?;
        if !self
            .adapter
            .is_peer_webrtc_preparation_current(&self.id, &self.peer)
        {
            return Err(Error::forbidden());
        }
        self.policy.store.capture_native_ice_answer(
            self.lease.as_mut().ok_or_else(Error::forbidden)?,
            &answer,
        )?;
        drop(current);
        drop(invocation);
        Ok(answer)
    }
    /// One short fresh-authority observation, without sleeping or retaining
    /// readers after return. A true result has captured an immutable original
    /// receipt; metadata persistence may retry without another RTC invocation.
    pub(super) async fn observe(&mut self) -> Result<bool> {
        if self.receipt.is_some() {
            return Ok(true);
        }
        let invocation = self
            .invocation()
            .inspect_err(|e| self.diagnostic("current-authority", Some(e)))?;
        let slot = self.slot.as_ref().ok_or_else(Error::forbidden)?;
        let current = slot
            .current_with_held(&invocation)
            .map_err(media_error)
            .inspect_err(|e| self.diagnostic("original-slot", Some(e)))?;
        let rtc = self.rtc.as_ref().ok_or_else(Error::forbidden)?;
        let same = bounded(
            self.deadline,
            &self.stop,
            &self.physical,
            self.adapter
                .original_ice_control(&self.id, &self.peer, self.deadline),
        )
        .await?
        .map_err(|_| Error::forbidden())
        .inspect_err(|e| self.diagnostic("original-peer", Some(e)))?;
        if !rtc.same_physical(&same) {
            self.diagnostic("original-identity", Some(&Error::forbidden()));
            return Err(Error::forbidden());
        }
        let intent = self.lease()?.ice_restart().ok_or_else(Error::forbidden)?;
        let answer = intent.answer().ok_or_else(Error::forbidden)?;
        let ready = bounded(
            self.deadline,
            &self.stop,
            &self.physical,
            rtc.ice_descriptions_ready(answer, intent.proposed_remote_offer()),
        )
        .await
        .inspect_err(|e| self.diagnostic("rtc-observation", Some(e)))?;
        // Verify the same slot/owner/ports/credential and physical lifetime
        // again after the live core lock observation, before taking the receipt.
        slot.current_with_held(&invocation)
            .map_err(media_error)
            .inspect_err(|e| self.diagnostic("current-slot", Some(e)))?;
        if !self
            .adapter
            .is_peer_webrtc_preparation_current(&self.id, &self.peer)
        {
            self.diagnostic("physical-current", Some(&Error::forbidden()));
            return Err(Error::forbidden());
        }
        if ready {
            // Only the current physical witness can enter native.repaired.
            // Answer delivery and a transport progress notice cannot do so.
            if self.stop.is_cancelled()
                || self.physical.is_cancelled()
                || Instant::now() >= self.deadline
            {
                return Err(Error::forbidden());
            }
            let generation = intent.expected_generation() + 1;
            self.receipt = Some(
                self.lease
                    .take()
                    .ok_or_else(Error::forbidden)?
                    .ice_committed(generation)?,
            );
        }
        drop(current);
        drop(invocation);
        Ok(ready)
    }
    fn into_uncertain(mut self) -> Result<CapturedStreamOutcome> {
        self.release_slot();
        Ok(CapturedStreamOutcome::Uncertain(
            self.lease.take().ok_or_else(Error::forbidden)?,
        ))
    }
    pub(super) fn submitted(&self) -> bool {
        self.submitted
    }
    pub(super) fn deadline(&self) -> Instant {
        self.deadline
    }
    /// Release exclusive negotiation custody before Core's original close/join.
    /// The actual attempt and peer remain owned until retirement is confirmed.
    pub(super) fn release_slot(&mut self) {
        self.slot.take();
    }
    async fn close_original(&mut self) -> Result<()> {
        self.release_slot();
        let rtc = self.rtc.as_ref().ok_or_else(Error::forbidden)?;
        // Historical cleanup is bound to actual allocation identity, even
        // after authority or the physical signaling peer has retired.
        self.adapter
            .end_original_ice_control(self.id.clone(), &self.peer, rtc, EndReason::Normal)
            .await
            .map_err(|_| {
                Error::new(
                    "reconciliation-required",
                    "Original ICE cleanup is unconfirmed",
                )
            })
    }
    /// Definitive refusal is possible only before calling the physical engine.
    fn into_refusal(mut self, error: Error) -> Result<CapturedStreamOutcome> {
        if self.submitted {
            return Err(Error::forbidden());
        }
        self.release_slot();
        Ok(CapturedStreamOutcome::NoEffect(
            self.lease
                .take()
                .ok_or_else(Error::forbidden)?
                .without_effect(error),
        ))
    }
}

fn original_proof(a: &AuthorizedEnvelope) -> Result<&PeerAuthorityGuard> {
    a.authority::<StoreInvocationAuthority>()
        .and_then(|h| h.peer_guard())
        .ok_or_else(Error::forbidden)
}
fn reply(record: connect_protocol::transitions::OperationRecord) -> Reply {
    Reply {
        record,
        answered: false,
    }
}
impl Runtime {
    pub(crate) async fn ice_stream(
        self: &Arc<Self>,
        a: Arc<AuthorizedEnvelope>,
        physical: Arc<Physical>,
        credential: String,
    ) -> Result<Reply> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let runtime = self.clone();
        {
            let mut work = self.work.lock().map_err(|_| Error::storage())?;
            self.reap_control_work(&mut work);
            if self.stop.is_cancelled()
                || work.len() >= self.media.store.limits().connections.saturating_mul(2)
            {
                return Err(Error::new("busy", "RTC control workers are at capacity"));
            }
            work.spawn(self.drive_admitted(async move {
                Box::pin(runtime.ice_worker(a, physical, credential, tx)).await;
            }));
        }
        rx.await.map_err(|_| Error::storage())?
    }
    async fn ice_worker(
        self: Arc<Self>,
        a: Arc<AuthorizedEnvelope>,
        physical: Arc<Physical>,
        credential: String,
        tx: tokio::sync::oneshot::Sender<Result<Reply>>,
    ) {
        let store = &self.media.store;
        // Exact retained intent/current authority, with no live peer needed
        // for historical metadata and no second attempt on Unknown/replay.
        match original_proof(&a).and_then(|p| store.native_stream_record_with_peer(&credential, p))
        {
            Ok(Some(record)) if record.state != OperationState::Accepted => {
                let _ = tx.send(Ok(reply(record)));
                return;
            }
            Ok(_) => (),
            Err(e) => {
                let _ = tx.send(Err(e));
                return;
            }
        }
        if let Err(e) = self.rtc_stream_source(&a, &physical, &credential) {
            let _ = tx.send(Err(e));
            return;
        }
        let accepted = match original_proof(&a)
            .and_then(|p| store.accept_native_stream_with_peer(&credential, p))
        {
            Ok(record) => record,
            Err(e) => {
                let _ = tx.send(Err(e));
                return;
            }
        };
        if accepted.state != OperationState::Accepted {
            let _ = tx.send(Ok(reply(accepted)));
            return;
        }
        let (lease, started) = match original_proof(&a)
            .and_then(|p| store.begin_native_stream_with_peer(&credential, p))
        {
            Ok(Some(value)) => value,
            Ok(None) => {
                let _ = tx.send(
                    original_proof(&a)
                        .and_then(|p| store.native_stream_record_with_peer(&credential, p))
                        .and_then(|r| r.ok_or_else(Error::storage))
                        .map(reply),
                );
                return;
            }
            Err(e) => {
                let _ = tx.send(Err(e));
                return;
            }
        };
        let host = self.webrtc.get().expect("RTC source already verified");
        let peer = a
            .peer_admission()
            .expect("RTC source already verified")
            .clone();
        let authority = a
            .authority::<StoreInvocationAuthority>()
            .expect("RTC source already verified");
        let mut attempt = match Restart::new(
            self.media.clone(),
            host.adapter(),
            peer,
            credential.clone(),
            original_proof(&a).expect("RTC source already verified"),
            lease,
            Instant::now() + Duration::from_secs(30),
            self.stop.clone(),
            physical.lifetime.clone(),
        ) {
            Ok(attempt) => attempt,
            Err((error, lease)) => {
                let captured = if error.code == "reconciliation-required" {
                    CapturedStreamOutcome::Uncertain(lease)
                } else {
                    CapturedStreamOutcome::NoEffect(lease.without_effect(error))
                };
                let _ = tx.send(Ok(reply(started)));
                drop(a);
                drop(physical);
                drop(credential);
                settle_original(store, captured).await;
                return;
            }
        };
        let finished = a.invocation_cancellation();
        let outcome = attempt.negotiate(authority, &finished).await;
        if let Err(error) = outcome {
            attempt.diagnostic("negotiate", Some(&error));
            if !attempt.submitted() {
                let captured = attempt.into_refusal(error);
                let response = captured
                    .as_ref()
                    .map(|_| reply(started))
                    .map_err(Clone::clone);
                let _ = tx.send(response);
                drop(a);
                drop(physical);
                drop(credential);
                if let Ok(captured) = captured {
                    settle_original(store, captured).await;
                }
                return;
            }
            let _ = tx.send(Ok(reply(started)));
            drop(a);
            // Close the same physical attempt before waiting on journal access.
            let _ = attempt.close_original().await;
            let captured = attempt.into_uncertain();
            drop(physical);
            drop(credential);
            if let Ok(captured) = captured {
                settle_original(store, captured).await;
            }
            return;
        }
        let response = original_proof(&a)
            .and_then(|p| store.native_stream_record_with_peer(&credential, p))
            .and_then(|r| r.ok_or_else(Error::storage))
            .map(reply);
        let valid = response.is_ok();
        let delivered = tx.send(response).is_ok();
        drop(a);
        // The physical actor owns the original reply readers through its write;
        // none of those readers survives in this tracked worker's idle custody.
        let finished = valid
            && delivered
            && tokio::select! { biased;
                _ = self.stop.cancelled() => false,
                _ = physical.lifetime.cancelled() => false,
                _ = tokio::time::sleep_until(attempt.deadline()) => false,
                _ = finished.cancelled() => true,
            };
        if finished {
            // Subscribe before checking readiness. Progress coalesces and
            // cannot be lost between the core observation and changed().
            let mut progress = attempt.rtc.as_ref().map(|rtc| rtc.ice_progress());
            // Withdrawn authority commits no ICE progress. Observe again after
            // a committed change so that the original is retired promptly.
            // Without it a withdrawal could go unseen, so fail closed: skip
            // the observation and retire the original, but say why.
            let mut commits = match store.movement_cursor() {
                Ok(commits) => Some(commits),
                Err(error) => {
                    tracing::warn!(target: "connect_service::canonical_webrtc", code = %error.code,
                        "ICE restart cannot observe Store commits; retiring the original peer");
                    attempt.diagnostic("commit-cursor", Some(&error));
                    None
                }
            };
            while let (Some(rx), Some(commits)) = (progress.as_mut(), commits.as_mut()) {
                commits.begin_scan();
                // A busy Store refuses this one observation. It says nothing
                // about the original peer, so wait for the holder's release.
                let scope = store.release_scope();
                let mut released = None;
                match scope.scoped(attempt.observe()).await {
                    Ok(true) => {
                        attempt.release_slot();
                        if let Some(receipt) = attempt.receipt.take() {
                            settle_original(store, CapturedStreamOutcome::Committed(receipt)).await;
                        }
                        return;
                    }
                    Ok(false) => (),
                    Err(e) if e.code == "authority-busy" => released = Some(scope.busy()),
                    Err(e) => {
                        attempt.diagnostic("observe", Some(&e));
                        break;
                    }
                }
                tokio::select! { biased;
                    _ = self.stop.cancelled() => break,
                    _ = physical.lifetime.cancelled() => break,
                    _ = tokio::time::sleep_until(attempt.deadline()) => break,
                    _ = async { released.as_mut().expect("busy observation").await }, if released.is_some() => (),
                    _ = commits.changed() => (),
                    changed=rx.changed()=>if changed.is_err(){break;},
                }
            }
        }
        attempt.diagnostic(if finished { "retire" } else { "reply-wait" }, None);
        let _ = attempt.close_original().await;
        let captured = attempt.into_uncertain();
        drop(physical);
        drop(credential);
        if let Ok(captured) = captured {
            settle_original(store, captured).await;
        }
        // The original parent custodian observes this actual joined close and
        // records its own attributed lifetime retirement. ICE stays Unknown.
    }
}
async fn bounded<T>(
    deadline: Instant,
    stop: &CancellationToken,
    physical: &CancellationToken,
    future: impl std::future::Future<Output = T>,
) -> Result<T> {
    tokio::select! { biased;
        _ = stop.cancelled() => Err(Error::forbidden()),
        _ = physical.cancelled() => Err(Error::forbidden()),
        _ = tokio::time::sleep_until(deadline) => Err(Error::new("reconciliation-required", "Original ICE observation expired")),
        result = future => Ok(result),
    }
}

/// Which step of a restart met a lock in use, before anything was submitted.
fn busy_at(step: &'static str, error: &Error) {
    if error.code == "authority-busy" {
        tracing::debug!(target: "connect_service::canonical_webrtc", step,
            detail = %error.message, "ICE restart met a lock in use");
    }
}

fn media_error(error: rvoip_core::staged_streams::StreamControlError) -> Error {
    use rvoip_core::{
        staged_streams::StreamControlError as E, stream_lifecycle::MediaTransitionError,
    };
    match error {
        E::NotReady | E::Backpressure => {
            Error::new("authority-busy", "ICE current authority is busy")
        }
        E::Model(MediaTransitionError::Conflict) => {
            Error::new("conflict", "Original ICE media binding changed")
        }
        E::Deadline => Error::new("reconciliation-required", "Original ICE control expired"),
        _ => Error::forbidden(),
    }
}

async fn settle_original(store: &Store, outcome: CapturedStreamOutcome) {
    let result = match outcome {
        CapturedStreamOutcome::Committed(receipt) => store.settle_ice_success(&receipt).await,
        CapturedStreamOutcome::NoEffect(receipt) => store.settle_ice_refusal(&receipt).await,
        CapturedStreamOutcome::Uncertain(lease) => store.settle_ice_uncertain(&lease).await,
    };
    if let Err(error) = result {
        tracing::warn!(code=%error.code,"ICE result remains unconfirmed");
    }
}

#[cfg(feature = "fault-injection")]
impl crate::Service {
    /// The next ICE restart does its work, and the save of its result fails.
    pub fn lose_ice_result_for_test(&self) -> Option<()> {
        use connect_durable::session_journal::{Phase, SUBJECT_ICE};
        let owner = self.canonical_runtime.get()?.session_owner.get()?;
        let journal = &owner.membership.get()?.journal;
        journal.fault_fail_next_commit(|facts| {
            facts.iter().any(|fact| {
                fact.subject_kind == SUBJECT_ICE && matches!(fact.phase, Phase::Settlement { .. })
            })
        });
        Some(())
    }
}
