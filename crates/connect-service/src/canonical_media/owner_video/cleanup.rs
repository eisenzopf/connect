//! Failed moves may thaw OLD only after that very acceptance has settled,
//! Core has cancelled the original preparation and its actual physical
//! driver and terminal owner have both joined. Replay owns none of this.
mod restore;
use super::{NativeMove, Video};
use crate::{
    canonical_media::{owner_continuation::Invocation, *},
    canonical_runtime::Runtime,
};
use connect_protocol::{Error, Result};
pub(in crate::canonical_media) use restore::Restore;
use rvoip_core::{
    orchestrator::participant_control::{
        ControlResult as RoleResult, ManagedAudioDeviceReplacementPlan as Plan,
        ParticipantControlError, ParticipantReplacementAuthority as Authority,
        ParticipantReplacementControl, ParticipantReplacementLease, ParticipantReplacementScope,
        ReplacementPhase,
    },
    staged_streams::{metadata_release, reliable_data::same_credential},
};
use std::sync::atomic::Ordering;
use tokio::time::Instant;

pub(super) struct Snapshot {
    plan: Plan,
    identity: Authority,
}
impl Video {
    pub(super) fn retain_cleanup(&self, freeze: &Invocation, plan: &Plan) -> Result<()> {
        let root = &freeze.root;
        let target = freeze
            .owner(&root.candidate)
            .map_err(|_| Error::forbidden())?;
        let identity = Authority {
            actor: current_member(
                root.credential.principal(),
                &root.source.original_view.session,
            )
            .map_err(|_| Error::forbidden())?,
            target: target.member,
            endpoint: target.endpoint,
            may_send_audio: false,
            may_receive_audio: false,
        };
        self.cleanup
            .set(Box::new(Snapshot {
                plan: plan.clone(),
                identity,
            }))
            .map_err(|_| Error::forbidden())
    }
}

#[derive(Clone)]
pub(in crate::canonical_media) struct Discard {
    root: Arc<NativeMove>,
    host: Arc<Runtime>,
    deadline: Instant,
    record: String,
}
impl NativeMove {
    /// Only the matching, committed, unsuccessful finish invokes this.
    /// Nothing else (including cancelled IO) authorizes OLD restoration.
    pub(crate) fn settled_unpublished(self: &Arc<Self>, record: &str) {
        if self.video.as_ref().and_then(|v| v.cleanup.get()).is_none() {
            return;
        }
        let Some(host) = self.runtime.upgrade() else {
            return;
        };
        let owner = Discard {
            root: self.clone(),
            host: host.clone(),
            record: record.into(),
            deadline: Instant::now() + std::time::Duration::from_secs(5),
        };
        if host.spawn_native_control(async move {
            if let Err(error)=owner.close().await {
                tracing::warn!(code=%error.code,"Unpublished original video cleanup could not be verified");
                owner.host.retirement_failed.store(true,Ordering::Release);
            }
        }).is_err(){
            host.retirement_failed.store(true,Ordering::Release);
        }
    }
}

impl Discard {
    fn snapshot(&self) -> Option<&Snapshot> {
        self.root.video.as_ref()?.cleanup.get().map(Box::as_ref)
    }

    pub(in crate::canonical_media) fn control(
        &self,
        policy: &Policy,
        scope: &ParticipantReplacementScope<'_>,
    ) -> RoleResult<ParticipantReplacementControl> {
        if !std::ptr::eq(policy, Arc::as_ptr(&self.host.media)) {
            return Err(ParticipantControlError::Authority);
        }
        self.current(scope)?;
        ParticipantReplacementControl::new(
            Box::new(self.clone()),
            self.host.stop.clone(),
            self.deadline,
        )
    }

    async fn close(&self) -> Result<()> {
        let prepared = self.root.prepared.get().ok_or_else(Error::forbidden)?;
        let physical = self
            .root
            .allocated
            .get()
            .and_then(|a| a.webrtc.clone())
            .ok_or_else(Error::forbidden)?;
        let adapter = self
            .host
            .webrtc
            .get()
            .ok_or_else(Error::forbidden)?
            .adapter();
        let context = self
            .unstarted(|| {
                self.host
                    .core
                    .discard_staged_device_replacement_with_held(prepared, self)
            })
            .await?;
        let mut close = adapter
            .prepare_original_candidate_discard(
                context,
                &physical,
                rvoip_core::adapter::EndReason::Normal,
            )
            .map_err(|_| Error::forbidden())?;
        // The owned task joins the original even if the observer has gone
        // away. Its result can never authorize a different preparation.
        let closed = close.join(&adapter).await.map_err(|_| {
            Error::new(
                "cleanup-unconfirmed",
                "Original WebRTC candidate did not close",
            )
        })?;
        if self.host.stop.is_cancelled() || Instant::now() >= self.deadline {
            return Ok(());
        }
        self.restore(closed, physical, adapter).await
    }

    /// Only retry a physical operation when Core has explicitly reported
    /// the metadata exclusion that prevented its first invocation.
    async fn unstarted<T>(&self, mut op: impl FnMut() -> RoleResult<T>) -> Result<T> {
        loop {
            if Instant::now() >= self.deadline || self.host.stop.is_cancelled() {
                return Err(Error::forbidden());
            }
            let (result, excluded) = metadata_release::recording(&mut op);
            match result {
                Ok(value) => return Ok(value),
                Err(ParticipantControlError::Media(StreamControlError::MetadataBusy))
                    if !excluded.is_empty() =>
                {
                    tokio::select! {
                        _=self.host.stop.cancelled()=>return Err(Error::forbidden()),
                        _=tokio::time::sleep_until(self.deadline)=>return Err(Error::forbidden()),
                        _=excluded.released()=>{},
                    }
                }
                Err(_) => return Err(Error::forbidden()),
            }
        }
    }
}

impl ParticipantReplacementLease for Discard {
    fn current(&self, scope: &ParticipantReplacementScope<'_>) -> RoleResult<Authority> {
        let deny = || ParticipantControlError::Authority;
        let handle = self.root.prepared.get().ok_or_else(deny)?;
        let facts = &self.snapshot().ok_or_else(deny)?.identity;
        if scope.phase != ReplacementPhase::Discard
            || scope.plan.is_some()
            || !self.root.cancel.is_cancelled()
            || handle.is_committed()
            || scope.intent != handle.intent()
            || scope.intent.operation_id != self.record
            || scope.intent.replacement != self.root.candidate
            || scope.session.as_str() != self.root.source.origin.session_id()
            || scope.conversation.as_str() != self.root.source.origin.conversation_id()
            || !same_credential(scope.principal, self.root.credential.principal())
            || self.host.stop.is_cancelled()
            || Instant::now() >= self.deadline
        {
            return Err(deny());
        }
        Ok(Authority {
            actor: facts.actor.clone(),
            target: facts.target.clone(),
            endpoint: facts.endpoint.clone(),
            may_send_audio: false,
            may_receive_audio: false,
        })
    }
}
