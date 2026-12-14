//! One managed native cut. No owner, permission, or resource guards
//! survive a cold wait. Only Core can return a reusable preparation.
use super::{owner_continuation::Invocation, owner_move::NativeMove, *};
use crate::{canonical_runtime::Runtime, session_runtime::replace_participant_control::HeldPhase};
use connect_protocol::{Error, Result};
use connect_session_runtime::CutPlan;
use rvoip_core::{
    orchestrator::participant_control::{
        ManagedAudioDeviceReplacementPlan, ParticipantControlError, PreparedManagedCut,
    },
    staged_streams::metadata_release,
};
use tokio_util::sync::CancellationToken;

pub(super) struct Prepared {
    pub(super) runtime: Arc<Runtime>,
    pub(super) held: Invocation,
    pub(super) active: ConnectionBinding,
    pub(super) cancel: CancellationToken,
    pub(super) plan: ManagedAudioDeviceReplacementPlan,
    pub(super) token: PreparedManagedCut,
}

impl NativeMove {
    pub(super) fn check_cut(&self, issued: &CutPlan) -> Result<Arc<Runtime>> {
        let runtime = self.current()?;
        let owner = runtime.session_owner.get().ok_or_else(Error::forbidden)?;
        let old = self.source.origin.runtime_connection_id();
        let remote = self.retained.origin.runtime_connection_id();
        let new = self.candidate.as_str();
        // The pair profile may not silently drop another receiver, track,
        // private consultation, or an unrelated retiring attachment.
        let exact = |edges: &[connect_session_runtime::Edge], from: &str, to: &str, video: bool| {
            edges.len() == 1 + usize::from(video)
                && edges
                    .iter()
                    .all(|edge| edge.source.as_str() == from && edge.receiver.as_str() == to)
                && edges.iter().any(|edge| edge.track.as_str() == "audio")
                && (!video || edges.iter().any(|edge| edge.track.as_str() == "video"))
        };
        if issued.attempt.original != self.original
            || !matches!(issued.fence_senders.as_slice(), [id] if id.as_str() == old)
            || !exact(&issued.switch_sources, old, remote, self.publishes_video())
            || !exact(&issued.add_receivers, remote, new, self.receives_video())
            || !issued.remove.iter().all(|edge| {
                edge.source.as_str() == remote
                    && edge.receiver.as_str() == old
                    && (edge.track.as_str() == "audio"
                        || (self.receives_video() && edge.track.as_str() == "video"))
            })
            || !self.video_selected()
            || !self.edges.remote_current()
            || !self.edges.local_current()
            || owner
                .read(self.slot, |s| {
                    s.issued_cut(&self.original) == Some(&issued.attempt)
                })
                .ok()
                != Some(true)
        {
            return Err(Error::forbidden());
        }
        Ok(runtime)
    }

    pub(super) async fn prepare_cut(self: &Arc<Self>, issued: &CutPlan) -> Result<Prepared> {
        let runtime = self.check_cut(issued)?;
        let preparation = self.prepared.get().ok_or_else(Error::forbidden)?;
        let cancel = preparation.cancellation();
        let video = self.video.as_ref().map(|v| v.mapping.clone());
        let plan = match self
            .video
            .as_ref()
            .map(|v| v.plan(self))
            .transpose()?
            .flatten()
        {
            Some(frozen) => frozen,
            None => {
                self.when_available(&cancel, || {
                    runtime
                        .core
                        .plan_staged_device_replacement(preparation, video.clone())
                })
                .await?
            }
        };
        if plan.media().private_predecessor().is_some() {
            return Err(Error::forbidden());
        }
        let held = Invocation {
            root: self.clone(),
            phase: HeldPhase::Commit(plan.clone()),
        };
        let (facts, active) = self
            .when_available(&cancel, || {
                // This is the actual activated resource. The pending model
                // binding still has no right to publish.
                let active = held
                    .owner(&self.candidate)
                    .map_err(ParticipantControlError::Media)?
                    .connection;
                let facts = runtime.core.capture_staged_replacement_cut_facts(
                    &plan,
                    self.deadline,
                    cancel.clone(),
                    &held,
                )?;
                Ok((facts, active))
            })
            .await?;
        let token = tokio::select! {
            _ = self.cancel.cancelled() => return Err(Error::forbidden()),
            _ = cancel.cancelled() => return Err(Error::forbidden()),
            _ = tokio::time::sleep_until(self.deadline) => return Err(Error::forbidden()),
            result = runtime.core.prepare_staged_managed_cut(facts) =>
                result.map_err(|_| Error::forbidden())?,
        };
        self.check_cut(issued)?;
        Ok(Prepared {
            runtime,
            held,
            active,
            cancel,
            plan,
            token,
        })
    }

    pub(super) async fn when_available<T>(
        &self,
        cancel: &CancellationToken,
        mut attempt: impl FnMut() -> std::result::Result<T, ParticipantControlError>,
    ) -> Result<T> {
        loop {
            self.current()?;
            let (result, refused) = metadata_release::recording(&mut attempt);
            match result {
                Ok(value) => return Ok(value),
                Err(ParticipantControlError::Media(
                    StreamControlError::MetadataBusy | StreamControlError::Backpressure,
                )) => self.wait_release(cancel, refused).await?,
                Err(_) => return Err(Error::forbidden()),
            }
        }
    }

    pub(super) async fn wait_release(
        &self,
        cancel: &CancellationToken,
        refused: metadata_release::Refused,
    ) -> Result<()> {
        if refused.is_empty() {
            return Err(Error::new(
                "authority-busy",
                "No release signal for the busy resource",
            ));
        }
        tokio::select! {
            _ = self.cancel.cancelled() => Err(Error::forbidden()),
            _ = cancel.cancelled() => Err(Error::forbidden()),
            _ = tokio::time::sleep_until(self.deadline) => Err(Error::forbidden()),
            _ = refused.released() => Ok(()),
        }
    }
}
