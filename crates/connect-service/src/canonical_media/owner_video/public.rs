//! Receiver B: anchor the actual source while OLD remains eligible, warm
//! one new writer, await signed decode and paint, then seal the same plan.
//! No Session guard or Store reader crosses any physical wait.
use super::{ready::Receipt, NativeMove, Video};
use crate::{
    canonical_media::{owner_continuation::Invocation, Connection},
    session_runtime::replace_participant_control::HeldPhase,
};
use connect_protocol::{Error, Result};
use rvoip_core::{
    orchestrator::participant_control::ManagedAudioDeviceReplacementPlan as Plan,
    staged_streams::{
        direct_subscriptions::{
            PublicVideoWarmInvocation as Attempt, PublicVideoWarmPreparation as Warm,
        },
        metadata_release,
        old_video_freeze::FrozenOldVideoFrontier as Frontier,
        ControlResult,
    },
};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc, OnceLock,
};
use tokio::{sync::Notify, time::Instant};

#[derive(Default)]
pub(super) struct Public {
    pub(super) cut: OnceLock<Cut>,
    pub(super) queued_receiver: OnceLock<Arc<super::warm::QueuedReceiver>>,
    pub(super) ready: OnceLock<Receipt>,
    pub(super) signal: Notify,
    pub(super) confirmed: AtomicBool,
    pub(super) captured: std::sync::Mutex<()>,
    sealed: AtomicBool,
}

pub(super) struct Cut {
    pub(super) id: String,
    pub(super) nonce: String,
    pub(super) plan: Plan,
    pub(super) frontier: Arc<Frontier>,
    pub(super) warm: Arc<Warm>,
}

impl NativeMove {
    /// Called only after C1's duplex IO and signed private decoder proof.
    pub(crate) async fn before_video_switch(self: &Arc<Self>) -> Result<()> {
        let Some(video) = self.video.as_ref().filter(|v| v.reserved.is_some()) else {
            return Ok(());
        };
        let handle = self.prepared.get().ok_or_else(Error::forbidden)?;
        let cancel = handle.cancellation();
        tokio::select! {biased;
            _=cancel.cancelled()=>Err(Error::forbidden()),
            _=self.cancel.cancelled()=>Err(Error::forbidden()),
            _=tokio::time::sleep_until(self.deadline)=>Err(Error::new("expired","Public video preparation expired")),
            result=Box::pin(video.prepare_public(self))=>result,
        }
    }
}

impl Video {
    /// A wakeup or a private/bridge preview is never permission to seal OLD.
    /// Only the signed paint of this exact public receiver and cut qualifies.
    fn require_public_paint(&self, root: &NativeMove) -> Result<()> {
        let ready = self.public.ready.get().ok_or_else(Error::forbidden)?;
        ready
            .marker
            .validate(&self.context(root, false)?, &self.challenge(root)?)
    }

    pub(in crate::canonical_media) fn plan(&self, root: &NativeMove) -> Result<Option<Plan>> {
        if self.reserved.is_none() {
            return Ok(None);
        }
        let cut = self.public.cut.get().ok_or_else(Error::forbidden)?;
        if !self.public.sealed.load(Ordering::Acquire)
            || !cut.warm.is_current()
            || !cut.warm.matches_original_plan(&cut.plan)
            || !root.video_selected()
        {
            return Err(Error::forbidden());
        }
        self.require_submission(true, false)?;
        self.require_public_paint(root)?;
        Ok(Some(cut.plan.clone()))
    }

    async fn prepare_public(&self, root: &Arc<NativeMove>) -> Result<()> {
        let runtime = root.current()?;
        let handle = root.prepared.get().ok_or_else(Error::forbidden)?;
        let reserved = self.resources.reserved.get().ok_or_else(Error::forbidden)?;
        let cancel = handle.cancellation();
        if !reserved.is_current()
            || !reserved.matches_original_preparation(handle)
            || !root.video_selected()
        {
            return Err(Error::forbidden());
        }
        let plan = root
            .when_available(&cancel, || {
                runtime
                    .core
                    .plan_staged_device_replacement(handle, Some(self.mapping.clone()))
            })
            .await?;
        if plan.media().private_predecessor().is_some() {
            return Err(Error::forbidden());
        }
        let freeze = Invocation {
            root: root.clone(),
            phase: HeldPhase::FreezeVideo(plan.clone()),
        };
        self.retain_cleanup(&freeze, &plan)?;
        let withdrawal = if let Some(bridge) = self.bridge.as_ref() {
            Some(Box::pin(bridge.anchor(root, self, &plan, &freeze)).await?)
        } else {
            None
        };
        let frontier = match withdrawal.as_ref() {
            Some(w) => w.frontier_owner().clone(),
            None => loop {
                let (result, excluded) = metadata_release::recording_async(
                    runtime
                        .core
                        .try_anchor_staged_public_video_with_reservation(&plan, reserved, &freeze),
                )
                .await;
                if let Some(current) = result.map_err(|_| Error::forbidden())? {
                    break current;
                }
                root.wait_release(&cancel, excluded).await?;
            },
        };
        if frontier.operation_id() != handle.intent().operation_id
            || frontier.source_connection() != &handle.intent().source
            || frontier.target_connection() != &root.candidate
            || frontier.realm_incarnation() != reserved.realm_incarnation()
            || !frontier.requires_final_seal()
        {
            return Err(Error::forbidden());
        }
        let authority = Invocation {
            root: root.clone(),
            phase: HeldPhase::WarmVideo(plan.clone()),
        };
        let warm = loop {
            let (result, excluded) = metadata_release::recording(|| match withdrawal.as_ref() {
                Some(w) => runtime
                    .core
                    .try_prepare_staged_withdrawn_public_video_bridge_warm_with_held(
                        &plan, w, &authority,
                    ),
                None => runtime
                    .core
                    .try_prepare_staged_public_video_warm_with_held(&plan, &authority),
            });
            if let Some(warm) = result.map_err(|_| Error::forbidden())? {
                break Arc::new(warm);
            }
            root.wait_release(&cancel, excluded).await?;
        };
        let scopes = warm.scopes();
        if !warm.matches_original_plan(&plan)
            || !warm.is_current()
            || !matches!(scopes.as_slice(),[scope] if scope.is_current() && !scope.is_published() && scope.target()==reserved.target()
            && Arc::ptr_eq(scope.frontier_owner(),&frontier) && scope.original_intent()==handle.intent())
        {
            return Err(Error::forbidden());
        }
        let source = runtime
            .media
            .entry(&scopes[0].source().connection)
            .map_err(|_| Error::forbidden())?;
        self.public
            .cut
            .set(Cut {
                plan: plan.clone(),
                frontier: frontier.clone(),
                warm: warm.clone(),
                id: format!("pvc_{}", uuid::Uuid::new_v4()),
                nonce: format!("pvk_{}", uuid::Uuid::new_v4()),
            })
            .map_err(|_| Error::forbidden())?;
        // The anchor and guarded writer are now fixed. This publishes
        // only the challenge. No decoder proof is inferred from it.
        let _ = invoke(root, &source, warm.start()).await?;
        let mut last_picture_request = invoke(root, &source, warm.request_initial_picture())
            .await?
            .ok_or_else(Error::forbidden)?;
        root.current()?;
        // A bridge reader needs both the cut and the first complete frame.
        // The latter may already be recorded or may need the recovery picture.
        let mut awaiting_floor = self.bridge.is_some();
        if !awaiting_floor {
            root.video_progress("cut-bound");
        }
        let floor = async {
            self.bridge
                .as_ref()
                .ok_or_else(Error::forbidden)?
                .wait_first_post_cut()
                .await
        };
        tokio::pin!(floor);
        let mut recovery = warm.recovery_picture_at();
        loop {
            let notified = self.public.signal.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.public.confirmed.load(Ordering::Acquire) {
                break;
            }
            tokio::select! {
                _=notified=>{}
                result = &mut floor, if awaiting_floor => {
                    result?;
                    awaiting_floor = false;
                    root.video_progress("cut-bound-floor");
                }
                _=tokio::time::sleep_until(recovery.unwrap_or(root.deadline)),if recovery.is_some()=>{
                    recovery=None;
                    // A complete keyframe may have arrived during metadata
                    // contention. A skipped hint consumes no encoder turn.
                    last_picture_request = invoke(root, &source, warm.request_recovery_picture())
                        .await?.unwrap_or(last_picture_request);
                }
            }
        }
        // Keep the incumbent feeding through the encoder's request window.
        // Otherwise a coalesced final keyframe request can leave the sealed
        // route silent until the next periodic keyframe. Time spent decoding
        // already counts. Only the opted-in WebRTC bridge needs this guard.
        if withdrawal.is_some() {
            crate::canonical_replacement::wait_for_post_cut_picture_turn(
                last_picture_request,
                scopes[0]
                    .deadline()
                    .ok_or_else(Error::forbidden)?
                    .min(root.deadline),
                &runtime.stop,
                &cancel,
            )
            .await?;
        }
        loop {
            root.current()?;
            if !root.video_selected() {
                return Err(Error::forbidden());
            }
            self.require_public_paint(root)?;
            self.require_submission(false, false)?;
            let (result, excluded) = metadata_release::recording_async(
                runtime
                    .core
                    .try_seal_staged_public_video_after_ready_with_held(&plan, &frontier, &freeze),
            )
            .await;
            if result.map_err(|_| Error::forbidden())?.is_some() {
                break;
            }
            root.wait_release(&cancel, excluded).await?;
        }
        let sealed_at = tokio::time::Instant::now();
        tracing::debug!(target: "connect_service::session_runtime::replacement",
            record = %handle.intent().operation_id,
            since_request_ms = last_picture_request.elapsed().as_millis() as u64,
            bridge = withdrawal.is_some(), "Incumbent video sealed");
        let _ = invoke(root, &source, warm.request_final_picture()).await?;
        scopes[0]
            .wait_final_keyframe_submission()
            .await
            .map_err(|_| Error::forbidden())?;
        self.require_submission(true, false)?;
        tracing::debug!(target: "connect_service::session_runtime::replacement",
            record = %handle.intent().operation_id,
            since_seal_ms = sealed_at.elapsed().as_millis() as u64,
            "Final replacement keyframe submitted");
        root.current()?;
        self.public.sealed.store(true, Ordering::Release);
        Ok(())
    }
}

/// Only a linear original token and an observed metadata release can
/// authorize re-entry. A fresh invocation cannot replace the first one.
///
/// Core asks for the picture under the source's own ordinary publication. The
/// source's setup leaves that publication out while the Store is busy, and
/// its established packets never need it, so it is made current here first.
/// Return a timestamp only for a real callback, including after a linear retry.
async fn invoke<'a>(
    root: &NativeMove,
    source: &Arc<Connection>,
    action: std::pin::Pin<
        Box<dyn std::future::Future<Output = ControlResult<Attempt<'a>>> + Send + 'a>,
    >,
) -> Result<Option<Instant>> {
    let runtime = root.current()?;
    let store = &runtime.media.store;
    crate::canonical_consultation::retry_metadata(store, &root.cancel, || async {
        source.prepare_own_route(store)
    })
    .await?;
    let (mut result, mut excluded) = metadata_release::recording_async(action).await;
    loop {
        match result.map_err(|_| Error::forbidden())? {
            done @ (Attempt::Complete | Attempt::AlreadySubmitted) => {
                return Ok(callback_time(&done))
            }
            Attempt::DefinitelyUnstarted(retry) => {
                let deadline = retry.deadline();
                tokio::select! {
                    _=tokio::time::sleep_until(deadline)=>return Err(Error::forbidden()),
                    wait=root.wait_release(retry.cancellation(),excluded)=>wait?,
                }
                (result, excluded) = metadata_release::recording_async(retry.retry()).await;
            }
        }
    }
}

fn callback_time(attempt: &Attempt<'_>) -> Option<Instant> {
    matches!(attempt, Attempt::Complete).then(Instant::now)
}

#[cfg(test)]
#[tokio::test(start_paused = true)]
async fn a_skipped_recovery_preserves_the_initial_picture_turn() {
    use std::time::Duration;
    use tokio_util::sync::CancellationToken;
    let initial = callback_time(&Attempt::Complete).unwrap();
    let until = initial + Duration::from_millis(500);
    tokio::time::advance(Duration::from_millis(350)).await;
    let ready = Instant::now();
    let last = callback_time(&Attempt::AlreadySubmitted).unwrap_or(initial);
    let stop = CancellationToken::new();
    let cancel = CancellationToken::new();
    crate::canonical_replacement::wait_for_post_cut_picture_turn(last, until, &stop, &cancel)
        .await
        .unwrap();
    assert_eq!(Instant::now(), ready);
    let recovery = callback_time(&Attempt::Complete).unwrap();
    assert!(
        crate::canonical_replacement::wait_for_post_cut_picture_turn(
            recovery, until, &stop, &cancel
        )
        .await
        .is_err()
    );
}

// Read-only observation of the existing Core seal. This cannot prepare,
// confirm, cancel or advance any resource or weaken an admission deadline.
#[cfg(feature = "test-support")]
impl crate::Service {
    #[doc(hidden)]
    pub fn sealed_original_video_for_test(&self, record: &str) -> Option<u64> {
        let root = self
            .canonical_runtime
            .get()?
            .replacer
            .get()?
            .native_plan(record)?;
        let handle = root.prepared.get()?;
        if handle.intent().operation_id != record
            || handle.cancellation().is_cancelled()
            || handle.is_committed()
        {
            return None;
        }
        let cut = root.video.as_ref()?.public.cut.get()?;
        if cut.frontier.operation_id() != record || !cut.frontier.requires_final_seal() {
            return None;
        }
        cut.frontier.final_ordinal()
    }
}
