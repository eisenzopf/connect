//! Native audio has one private preparation under the original operation.
//! Signal callbacks wake the exact run. Neither media nor timers scan Sessions.
use super::{owner_continuation::Authority, owner_move::NativeMove, *};
use crate::{
    canonical_runtime::{Physical, Runtime},
    session_runtime::{
        replace::audio::AudioOwner,
        replace_participant_control::{ControllerHost, RvoipParticipantControl, Staged},
        replace_preparation::{Pending, Settled},
    },
};
use connect_media::replace::OwnerEvent;
use connect_protocol::{Error, Result};

use rvoip_core::staged_streams::{audience::AudioAudienceCommit, StreamController};
// Do not retain the service or the public transport through a dormant leg.
struct Host(Weak<Runtime>, Weak<NativeMove>);
impl ControllerHost for Host {
    fn controller(&self, id: &ConnectionId) -> Option<Arc<StreamController>> {
        let root = self.1.upgrade()?;
        if let Some(line) = root.source.phone().filter(|line| line.connection() == id) {
            root.source.active().ok()?;
            return line.installed_controller();
        }
        if let Some(sip) = root.sip.as_ref().filter(|leg| leg.names(id)) {
            return sip.controller().filter(|_| sip.current());
        }
        self.0.upgrade()?.connection_media_controller(id).ok()
    }
    fn observe_audience(&self, id: &ConnectionId, commit: &AudioAudienceCommit) -> bool {
        let Some(root) = self.1.upgrade() else {
            return false;
        };
        if root.source.names_phone(id) {
            // Only the muted candidate may change here. The installed SIP
            // source must still have the very same speaking revision.
            let Some(controller) = self.controller(id) else {
                return false;
            };
            return commit
                .revisions_for(&controller)
                .is_ok_and(|(before, after)| {
                    before != 0
                        && before == after
                        && controller.revision() == after
                        && root.source.current_phone()
                });
        }
        if let Some(sip) = root.sip.as_ref().filter(|leg| leg.names(id)) {
            return sip.current() && sip.observe_audience(commit).is_some();
        }
        self.0
            .upgrade()
            .is_some_and(|r| r.observe_native_audio_audience_commit(id, commit).is_ok())
    }
}

impl NativeMove {
    pub(super) fn begin_audio(
        self: &Arc<Self>,
        runtime: &Arc<Runtime>,
        physical: &Arc<Physical>,
    ) -> Result<()> {
        let owner = runtime.replacer.get().ok_or_else(Error::forbidden)?;
        let started = self.started.get().ok_or_else(Error::forbidden)?;
        let allocated = self.allocated.get().ok_or_else(Error::forbidden)?;
        let handle = self.prepared.get().ok_or_else(Error::forbidden)?;
        let pending = Pending::new(self.slot);
        let runtime_handle = tokio::runtime::Handle::current();
        let control = Arc::new(RvoipParticipantControl::new(
            runtime_handle.clone(),
            pending.events.clone(),
        ));
        let original = self.original.as_str();
        let id = self.candidate.as_str();
        self.audio
            .set(control.clone())
            .map_err(|_| Error::forbidden())?;
        control
            .register(
                original,
                id,
                Staged {
                    slot: self.slot,
                    core: runtime.core.clone(),
                    session: SessionId::from_string(self.source.origin.session_id()),
                    handle: handle.clone(),
                    peer: Some(allocated.peer.upgrade().ok_or_else(Error::forbidden)?),
                    controller: started.controller.clone(),
                    authority: Arc::new(Authority(Arc::downgrade(self))),
                    host: Arc::new(Host(Arc::downgrade(runtime), Arc::downgrade(self))),
                },
            )
            .map_err(|_| Error::forbidden())?;
        self.current()?;
        let live = AudioOwner::new(self, owner);
        let (input, mut worker) = pending.start(original, id, control, live.clone());
        let stopped = self.cancel.clone();
        let candidate = handle.cancellation();
        let closed = physical.lifetime.clone();
        let until = self.deadline;
        let weak = Arc::downgrade(self);
        let owner = Arc::downgrade(owner);
        let original = self.original.clone();
        runtime_handle.spawn(async move {
            let outcome = tokio::select! { biased;
                _ = stopped.cancelled() => None,
                _ = closed.cancelled() => None,
                _ = candidate.cancelled() => None,
                _ = tokio::time::sleep_until(until) => None,
                result = &mut worker => Some(result),
            };
            let (code, reason) = match outcome {
                Some(Ok(result)) if live.complete(&result).await => return,
                Some(Ok(Settled::Failed(reason))) => ("refused", Some(reason)),
                Some(Ok(Settled::Proceed { .. })) => ("completion-refused", None),
                Some(Err(_)) => ("worker-lost", None),
                None => {
                    input.event(OwnerEvent::Deadline {
                        original: original.as_str().to_owned(),
                    });
                    let _ = worker.await;
                    ("interrupted", None)
                }
            };
            if let (Some(plan), Some(owner)) = (weak.upgrade(), owner.upgrade()) {
                if let Some(handle) = plan.prepared.get() {
                    tracing::debug!(target: "connect_service::session_runtime::replacement",
                        record = %handle.intent().operation_id, retained_sip = plan.sip.is_some(), stage = "prepare-audio",
                        code, ?reason, "Replacement preparation ended before cut");
                }
                plan.discard();
                let _ = owner
                    .owner()
                    .turn(plan.slot, |s| ((), s.prepare_refused(&original)));
            }
        });
        Ok(())
    }
}
