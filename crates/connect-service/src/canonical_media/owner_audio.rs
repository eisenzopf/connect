//! Native audio has one private preparation under the original operation.
//! Signal callbacks wake the exact run. Neither media nor timers scan Sessions.
use super::{owner_continuation::Authority, owner_move::NativeMove, *};
use crate::{
    canonical_runtime::{Physical, Runtime},
    session_runtime::{
        replace::audio::AudioOwner,
        replace_participant_control::{
            ControllerHost, OwnerEventPump, RvoipParticipantControl, Staged,
        },
        replace_preparation::{self, PreparationHandle},
    },
};
use connect_media::replace::{OwnerEvent, OwnerEvents};
use connect_protocol::{Error, Result};
use connect_session_runtime::SlotRef;
use rvoip_core::staged_streams::{audience::AudioAudienceCommit, StreamController};
use std::sync::OnceLock;

struct Signals {
    slot: SlotRef,
    input: OnceLock<PreparationHandle>,
}

impl OwnerEvents for Signals {
    fn deliver(&self, slot: SlotRef, event: OwnerEvent) {
        if self.slot == slot {
            if let Some(input) = self.input.get() {
                input.event(event);
            }
        }
    }
}

// Do not retain the service or the public transport through a dormant leg.
struct Host(Weak<Runtime>);
impl ControllerHost for Host {
    fn controller(&self, id: &ConnectionId) -> Option<Arc<StreamController>> {
        self.0.upgrade()?.connection_media_controller(id).ok()
    }
    fn observe_audience(&self, id: &ConnectionId, commit: &AudioAudienceCommit) -> bool {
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
        let signals = Arc::new(Signals {
            slot: self.slot,
            input: OnceLock::new(),
        });
        let runtime_handle = tokio::runtime::Handle::current();
        let control = Arc::new(RvoipParticipantControl::new(
            runtime_handle.clone(),
            OwnerEventPump::start(signals.clone()),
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
                    host: Arc::new(Host(Arc::downgrade(runtime))),
                },
            )
            .map_err(|_| Error::forbidden())?;
        self.current()?;
        let live = AudioOwner::new(self, owner);
        let (input, mut worker) = replace_preparation::spawn(original, id, control, live.clone());
        signals
            .input
            .set(input.clone())
            .map_err(|_| Error::forbidden())?;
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
            match outcome {
                Some(Ok(result)) if live.complete(&result) => return,
                None => {
                    input.event(OwnerEvent::Deadline {
                        original: original.as_str().to_owned(),
                    });
                    let _ = worker.await;
                }
                _ => {}
            }
            if let (Some(plan), Some(owner)) = (weak.upgrade(), owner.upgrade()) {
                plan.discard();
                let _ = owner
                    .owner()
                    .turn(plan.slot, |s| ((), s.prepare_refused(&original)));
            }
        });
        Ok(())
    }
}
