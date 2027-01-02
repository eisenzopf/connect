//! One managed native cut. No owner, permission, or resource guards
//! survive a cold wait. Only Core can return a reusable preparation.
use super::{
    owner_continuation::Invocation,
    owner_move::NativeMove,
    owner_others::{is_moved, Stale},
    *,
};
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
    /// What the Session holds now. It can name fewer people than the plan that
    /// was dispatched, under the same attempt.
    pub(super) issued: CutPlan,
}

/// Why no cut was prepared.
pub(super) enum Unprepared {
    Refused,
    /// Whose newest selection the Session needs before it plans again.
    Behind(Arc<Connection>),
}

impl From<Error> for Unprepared {
    fn from(_: Error) -> Self {
        Self::Refused
    }
}

impl NativeMove {
    pub(super) fn check_cut(&self, issued: &CutPlan) -> Result<Arc<Runtime>> {
        let runtime = self.current()?;
        self.phone_moves_alone(&runtime)?;
        let owner = runtime.session_owner.get().ok_or_else(Error::forbidden)?;
        let old = self.source.origin.runtime_connection_id();
        let remote = self.retained.origin.runtime_connection_id();
        let new = self.candidate.as_str();
        // A move may not silently drop another receiver, track, private
        // consultation, or an unrelated retiring attachment. Anybody besides
        // the retained person is matched with the captured set below.
        let others = self.moves_others();
        let video = self.video.is_some();
        let further = |edge: &connect_session_runtime::Edge| {
            others
                && is_moved(edge, video)
                && edge.source.as_str() != remote
                && edge.receiver.as_str() != remote
        };
        let exact = |edges: &[connect_session_runtime::Edge], from: &str, to: &str, video: bool| {
            let edges: Vec<_> = edges.iter().filter(|edge| !further(edge)).collect();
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
        // A called phone has no Session route. Its two directions are proved by
        // `hears_kept` and `mover_heard`, and the Session names the others only.
        let phone = self.retained.is_phone();
        let switches = if phone {
            !self.publishes_video()
                && self.mover_heard()
                && issued.switch_sources.iter().all(further)
        } else if observer {
            !self.publishes_video() && issued.switch_sources.iter().all(further)
        } else {
            // Somebody else hears this device and the retained person never
            // did. That was so when the move began and must still be so.
            self.heard()
                && if self.edges.retained_hears() {
                    exact(
                        &issued.switch_sources,
                        old,
                        remote,
                        self.publishes_video() && self.edges.retained_watches(),
                    )
                } else {
                    issued.switch_sources.iter().all(further)
                }
        };
        // Somebody who may only listen has no voice that the switch could join
        // to the new device. Everybody else who speaks is matched below.
        let silent = self.beside_silence();
        let heard_now = if phone || silent {
            !self.receives_video() && issued.add_receivers.iter().all(further)
        } else {
            exact(&issued.add_receivers, remote, new, self.receives_video())
        };
        let removed = if phone || silent {
            issued.remove.iter().all(further)
        } else if self.video_overlap().is_some() {
            // This profile drains old audio only. Video stops at the cut.
            let own: Vec<_> = issued.remove.iter().filter(|edge| !further(edge)).collect();
            self.receives_video()
                && matches!(own.as_slice(), [edge]
                if edge.source.as_str()==remote && edge.receiver.as_str()==old && edge.track.as_str()=="video")
        } else {
            exact(&issued.remove, remote, old, self.receives_video())
        };
        let heard = issued.add_receivers.iter().map(|edge| {
            let mut edge = edge.clone();
            edge.receiver = self.edges.replaced().clone();
            edge
        });
        let moved: Vec<_> = issued
            .switch_sources
            .iter()
            .cloned()
            .chain(heard)
            .filter(further)
            .collect();
        let captured = self.edges.others();
        if issued.attempt.original != self.original
            || !captured.match_plan(moved.iter())
            || (others && !captured.current())
            || !issued
                .remove
                .iter()
                .filter(|edge| further(edge))
                .all(|edge| edge.source.as_str() == old || edge.receiver.as_str() == old)
            || !matches!(issued.fence_senders.as_slice(), [id] if id.as_str() == old)
            || !switches
            || !heard_now
            || !removed
            || !self.video_selected()
            || !self.hears_kept()
            || owner.read(self.slot, |s| s.owns_cut(issued)).ok() != Some(true)
        {
            return Err(Error::forbidden());
        }
        Ok(runtime)
    }

    pub(super) async fn prepare_cut(
        self: &Arc<Self>,
        issued: &CutPlan,
    ) -> std::result::Result<Prepared, Unprepared> {
        let runtime = self.current()?;
        self.recapture_others(&runtime)?;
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
                // For a called phone `current` has just checked that both
                // directions name this pair and that nobody talks privately.
                if let Ok(kept) = self.retained.device() {
                    established_native::private_rtp::PrivateMove::public_handoff(
                        &runtime,
                        self.source.device().map_err(|_| Error::forbidden())?,
                        kept,
                    )?;
                }
                self.after_handoff(&runtime, plan.clone(), parent)?
            }
            (Some(pair), Some(parent))
                if pair.grant.consultation() == parent
                    && pair.handle.primary_connection() == &plan.media().request().source
                    && pair.current() =>
            {
                plan.with_private_consultation(&pair.handle)
                    .map_err(|_| Error::forbidden())?
            }
            _ => return Err(Unprepared::Refused),
        };
        // Everybody else in the call goes along, or is left out because they
        // lost their own part, in Core and in the Session alike.
        let pictures = self.pictures(&runtime, &cancel).await?;
        let (plan, issued) = match self.settle_others(&runtime, plan, issued, &pictures)? {
            Ok(settled) => settled,
            Err(Stale::Behind(person)) => return Err(Unprepared::Behind(person)),
        };
        let held = Invocation {
            root: self.clone(),
            phase: HeldPhase::Commit(plan.clone()),
        };
        let attempt =
            crate::session_runtime::durable_sink::ExternalAttempt::takeover(&issued.attempt);
        let route = self
            .source
            .route_guard(&preparation.intent().operation_id, &attempt)?;
        let (facts, active) = self
            .when_available(&cancel, || {
                super::owner_source::with_route(route.as_ref(), |_| {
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
            })
            .await?;
        drop(route);
        let token = tokio::select! {
            _ = self.cancel.cancelled() => return Err(Unprepared::Refused),
            _ = cancel.cancelled() => return Err(Unprepared::Refused),
            _ = tokio::time::sleep_until(self.deadline) => return Err(Unprepared::Refused),
            result = runtime.core.prepare_staged_managed_cut(facts) =>
                result.map_err(|_| Error::forbidden())?,
        };
        self.check_cut(&issued)?;
        Ok(Prepared {
            runtime,
            held,
            active,
            cancel,
            plan,
            token,
            issued,
        })
    }

    /// Move on from the exact public handoff that gave this pair the call.
    pub(super) fn after_handoff(
        &self,
        runtime: &Runtime,
        plan: ManagedAudioDeviceReplacementPlan,
        handoff: &str,
    ) -> Result<ManagedAudioDeviceReplacementPlan> {
        let session = self.source.origin.session_id();
        let original = runtime.committed_handoff_handle(session, handoff)?;
        plan.with_public_handoff(&original)
            .map_err(|_| Error::forbidden())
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
