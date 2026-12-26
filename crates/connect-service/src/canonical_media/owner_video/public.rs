//! Receiver B: anchor the actual source while OLD remains eligible, warm
//! one new writer, await the signed decoder report, then seal the same plan.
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
use tokio::sync::Notify;

#[derive(Default)]
pub(super) struct Public {
    pub(super) cut: OnceLock<Cut>,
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
        let ready = self.public.ready.get().ok_or_else(Error::forbidden)?;
        ready
            .marker
            .validate(&self.context(root, false)?, &self.challenge(root)?)?;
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
        invoke(root, &source, warm.start()).await?;
        invoke(root, &source, warm.request_initial_picture()).await?;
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
                    invoke(root, &source, warm.request_recovery_picture()).await?;
                }
            }
        }
        self.require_submission(false, false)?;
        loop {
            root.current()?;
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
        invoke(root, &source, warm.request_final_picture()).await?;
        scopes[0]
            .wait_final_keyframe_submission()
            .await
            .map_err(|_| Error::forbidden())?;
        self.require_submission(true, false)?;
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
async fn invoke<'a>(
    root: &NativeMove,
    source: &Arc<Connection>,
    action: std::pin::Pin<
        Box<dyn std::future::Future<Output = ControlResult<Attempt<'a>>> + Send + 'a>,
    >,
) -> Result<()> {
    let runtime = root.current()?;
    let store = &runtime.media.store;
    crate::canonical_consultation::retry_metadata(store, &root.cancel, || async {
        source.prepare_own_route(store)
    })
    .await?;
    let (mut result, mut excluded) = metadata_release::recording_async(action).await;
    loop {
        match result.map_err(|_| Error::forbidden())? {
            Attempt::Complete | Attempt::AlreadySubmitted => return Ok(()),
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
