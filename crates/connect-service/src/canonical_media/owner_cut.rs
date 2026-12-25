//! One managed native cut. No owner, permission, or resource guards
//! survive a cold wait. Only Core can return a reusable preparation.
use super::{owner_continuation::Invocation, owner_move::NativeMove, *};
use crate::{
    canonical_runtime::Runtime, lock_release,
    session_runtime::replace_participant_control::HeldPhase,
};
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
        // The signed preparation fixes the role. A missing or revoked
        // speaker selection must never be interpreted as an Observer.
        let observer = self
            .started
            .get()
            .is_some_and(|active| active.start.target.presence_role == "observer");
        let switches = if observer {
            !self.publishes_video() && issued.switch_sources.is_empty()
        } else {
            self.edges.local_current()
                && exact(&issued.switch_sources, old, remote, self.publishes_video())
        };
        let removed = if self.video_overlap().is_some() {
            // This profile drains old audio only. Video stops at the cut.
            self.receives_video()
                && matches!(issued.remove.as_slice(), [edge]
                if edge.source.as_str()==remote && edge.receiver.as_str()==old && edge.track.as_str()=="video")
        } else {
            exact(&issued.remove, remote, old, self.receives_video())
        };
        if issued.attempt.original != self.original
            || !matches!(issued.fence_senders.as_slice(), [id] if id.as_str() == old)
            || !switches
            || !exact(&issued.add_receivers, remote, new, self.receives_video())
            || !removed
            || !self.video_selected()
            || !self.edges.remote_current()
            || owner.read(self.slot, |s| s.owns_cut(issued)).ok() != Some(true)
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
        let plan = match (&self.private, plan.media().private_predecessor()) {
            (None, None) => plan,
            // Core also retains a closed receiver group after a public
            // handoff. Its original operation alone cannot release it.
            // Require both published audio directions and the exact Core
            // handoff handle before capturing public sequence cursors.
            (None, Some(parent))
                if self.video.is_none()
                    && self.provisional.is_none()
                    && matches!(
                        self.endpoint.transport,
                        connect_protocol::provisioning::EndpointTransport::Quic
                            | connect_protocol::provisioning::EndpointTransport::Webtransport
                    ) =>
            {
                established_native::private_rtp::PrivateMove::public_handoff(
                    &runtime,
                    &self.source,
                    &self.retained,
                )?;
                let original =
                    runtime.committed_handoff_handle(self.source.origin.session_id(), parent)?;
                plan.with_public_handoff(&original)
                    .map_err(|_| Error::forbidden())?
            }
            (Some(pair), Some(parent))
                if pair.grant.consultation() == parent
                    && pair.handle.primary_connection() == &plan.media().request().source
                    && pair.current() =>
            {
                plan.with_private_consultation(&pair.handle)
                    .map_err(|_| Error::forbidden())?
            }
            _ => return Err(Error::forbidden()),
        };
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
        attempt: impl FnMut() -> std::result::Result<T, ParticipantControlError>,
    ) -> Result<T> {
        self.when_released(cancel, lock_release::only_busy, attempt)
            .await
    }

    /// For Core's endpoint preparation, which reports a held lock as
    /// `Conflict` (see [`lock_release::held_lock_conflict`]).
    pub(super) async fn when_lock_released<T>(
        &self,
        cancel: &CancellationToken,
        attempt: impl FnMut() -> std::result::Result<T, ParticipantControlError>,
    ) -> Result<T> {
        self.when_released(cancel, lock_release::held_lock_conflict, attempt)
            .await
    }

    async fn when_released<T>(
        &self,
        cancel: &CancellationToken,
        held_lock: impl Fn(&ParticipantControlError) -> bool,
        attempt: impl FnMut() -> std::result::Result<T, ParticipantControlError>,
    ) -> Result<T> {
        lock_release::until_released(
            &[&self.cancel, cancel],
            Some(self.deadline),
            || self.current().map(drop),
            held_lock,
            attempt,
        )
        .await
        .map_err(|stop| {
            if let lock_release::Stop::Refused(error) = &stop {
                super::owner_turn::cut_refused("planning", error);
            }
            stopped(stop)
        })
    }

    pub(super) async fn wait_release(
        &self,
        cancel: &CancellationToken,
        refused: metadata_release::Refused,
    ) -> Result<()> {
        lock_release::released(refused, &[&self.cancel, cancel], Some(self.deadline))
            .await
            .map_err(stopped)
    }
}

fn stopped(stop: lock_release::Stop) -> Error {
    match stop {
        lock_release::Stop::Current(error) => error,
        lock_release::Stop::NoSignal => {
            Error::new("authority-busy", "No release signal for the busy resource")
        }
        _ => Error::forbidden(),
    }
}
