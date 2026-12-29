//! Verify the signed decoder report for the exact live physical target.
//! The report cannot replace the receiver's own duplex and delivery evidence.
use super::{owner_move::NativeMove, *};
use crate::{
    canonical_native::Reply,
    canonical_runtime::{Physical, Runtime},
    session_runtime::{
        replace::target::{ReadyArrival, READY_PROFILE},
        replace_submit,
    },
};
use connect_media::replace::target::{Preroll, ReadyFacts};
use connect_protocol::{Error, Result};
use rvoip_core::staged_streams::audio_subscriptions::AudioReplacementPreparation;

struct Audio(Arc<AudioReplacementPreparation>);
impl Preroll for Audio {
    fn is_current(&self) -> bool {
        self.0.is_current()
    }
}

impl NativeMove {
    pub(crate) fn decoder_observed(&self) -> Result<()> {
        self.current()?;
        let audio = self.audio.get().ok_or_else(Error::forbidden)?;
        audio.decoder_observed(self.original.as_str(), true);
        Ok(())
    }
}

impl NativeMove {
    /// Core's private audio preparation for this move was made, is no
    /// longer current, and the cut has not taken it over. It is made once
    /// and never becomes current again, so this move cannot become ready.
    fn outdated(&self) -> bool {
        self.prepared
            .get()
            .is_some_and(|handle| !handle.is_committed())
            && self
                .audio
                .get()
                .and_then(|control| control.audio_preparation(self.original.as_str()))
                .is_some_and(|audio| !audio.is_current())
    }
}

impl Runtime {
    /// Somebody's stream change was carried out. A move of the same Session
    /// still being prepared whose private preparation the change ended is
    /// ended here, in the turn of the change, instead of waiting for a ready
    /// word that can no longer be accepted.
    pub(crate) fn outdated_moves(&self, change: &crate::canonical_native_streams::control::Armed) {
        let origin = change.prepared.origin();
        let Some(owner) = self.replacer.get() else {
            return;
        };
        for root in owner.preparing_native_plans() {
            let moving = &root.source.origin;
            if moving.conversation_id() == origin.conversation_id()
                && moving.session_id() == origin.session_id()
                && root.outdated()
            {
                let _ = root.end_outdated(owner.owner());
            }
        }
    }

    pub(crate) fn session_target_ready(
        self: &Arc<Self>,
        command: &AuthorizedEnvelope,
        physical: &Arc<Physical>,
    ) -> Result<Reply> {
        let intent = crate::canonical_native::intent(command.envelope())?;
        if let Some(reply) = self.replayed_decoder_receipt(&intent, command, physical)? {
            return Ok(reply);
        }
        let marker = &intent.offer["replacement_preparation"];
        if marker["profile"] != READY_PROFILE {
            return Err(Error::forbidden());
        }
        let record = marker["operation_record_id"]
            .as_str()
            .ok_or_else(Error::forbidden)?
            .to_owned();
        let owner = self.replacer.get().ok_or_else(Error::forbidden)?;
        let (key, original, slot, named) =
            owner.find_record(&record).ok_or_else(Error::forbidden)?;
        let root = owner.native_plan(&record).ok_or_else(Error::forbidden)?;
        if !Arc::ptr_eq(&root.current()?, self)
            || slot != root.slot
            || original != root.original
            || key.operation != intent.operation_id
        {
            return Err(Error::forbidden());
        }
        let grant = root.allocated.get().ok_or_else(Error::forbidden)?;
        grant.current(physical, command)?;
        let arrival = root.arrival(self, command, physical, intent)?;
        let started = root
            .started
            .get()
            .ok_or_else(|| Error::new("not-ready", "Replacement media has not started"))?;
        let activation = started
            .start
            .activation
            .get()
            .ok_or_else(Error::forbidden)?;
        let handle = root.prepared.get().ok_or_else(Error::forbidden)?;
        let audio = root
            .audio
            .get()
            .and_then(|control| control.audio_preparation(original.as_str()))
            .map(Audio);
        // A person this move carries left while the new device was prepared.
        // Core's private preparation names that person and is made once, so
        // the move ends here as refused and the old device keeps the call.
        let others = root.edges.others();
        if root.moves_others()
            && others.iter().next().is_some()
            && !others.current()
            && !handle.is_committed()
            && audio.as_ref().is_some_and(|audio| !audio.0.is_current())
        {
            root.refuse_preparation(owner.owner());
            return Err(Error::forbidden());
        }
        // The second place that ends a move whose private preparation a
        // change in the call ended; the first is the turn of that change.
        if root.outdated() && root.end_outdated(owner.owner()) {
            return Err(Error::new(
                "conflict",
                "The call changed while the new device was prepared",
            ));
        }
        let facts = ReadyFacts {
            committed: handle.is_committed(),
            cancelled: handle.cancellation().is_cancelled() || root.cancel.is_cancelled(),
            replacement_live: self.native_connection_live(&root.candidate),
            controller_revision: started.controller.revision(),
            confirmed_generation: activation
                .try_confirmed_generation()
                .map_err(|_| Error::forbidden())?,
        };
        let ready = ReadyArrival {
            original: original.clone(),
            profile: READY_PROFILE,
            physical: arrival.physical,
            physical_valid: arrival.physical_valid,
            webrtc: arrival.webrtc,
            observation: &arrival.intent.offer["replacement_preparation"]["readiness"],
            facts,
            audio: audio.as_ref().map(|a| a as &dyn Preroll),
            video: root.video.as_deref().map(|v| v as &dyn Preroll),
            now: arrival.now,
        };
        owner
            .target_ready(slot, &ready)
            .map_err(|e| Error::new(e.code, e.message))?;
        grant.current(physical, command)?;
        root.remember_observation(&arrival.intent)?;
        let view = owner.view(slot, &original).ok_or_else(Error::forbidden)?;
        if view.record_id != record {
            return Err(Error::forbidden());
        }
        Ok(Reply {
            record: replace_submit::live_record(
                &key.operation,
                &named,
                &view,
                &owner.status(slot, &original),
            ),
            answered: false,
        })
    }
}
