//! Hold a discard-only decoder until the actual SIP adapter proves its
//! answer and DTMF confirmation. Duplex alone cannot activate the leg.
use super::{
    audio::Muted,
    dialog::Dialog,
    scene::{Phase, Scene},
};
use crate::lock_release;
use connect_media::replace::telephone::Leg;
use connect_protocol::{Error, Result};
use rvoip_core::{
    participant_transitions::EndpointConfirmationObservation as Observation,
    staged_streams::{
        endpoint_preparation::AudioEndpointPreparation, local_audio::LocalAudioPurpose,
        StreamControlError,
    },
};
use std::time::Duration;
use tokio::time::{Instant, MissedTickBehavior};

/// Why a prepared telephone leg was given up. The caller sees a refusal.
fn stopped(why: &'static str) -> Error {
    tracing::debug!(why, "Telephone preparation stopped");
    Error::forbidden()
}

pub(crate) struct Ready {
    pub(super) muted: Muted,
    pub(super) preparation: AudioEndpointPreparation,
}
impl Muted {
    fn scene(&self, phase: Phase) -> Scene {
        Scene {
            audio: self.audio.clone(),
            phase,
            answered: Default::default(),
        }
    }
    pub(crate) async fn attach(&self) -> Result<()> {
        let permit = &self.audio.control.permit;
        let runtime = permit.current()?;
        let handle = permit
            .leg
            .pair
            .prepared
            .get()
            .ok_or_else(Error::forbidden)?;
        runtime
            .core
            .attach_staged_device_replacement_with_held(handle, None, &self.scene(Phase::Attach))
            .await
            .map_err(|_| Error::forbidden())?;
        permit.current()?;
        Ok(())
    }
    pub(crate) async fn activate(&self) -> Result<(String, AudioEndpointPreparation)> {
        let permit = &self.audio.control.permit;
        let runtime = permit.current()?;
        let pair = &permit.leg.pair;
        let handle = pair.prepared.get().ok_or_else(Error::forbidden)?;
        let plan = runtime
            .core
            .plan_staged_device_replacement_muted_activation(handle)
            .map_err(|_| Error::forbidden())?;
        if !plan.is_muted_endpoint_preparation() {
            return Err(Error::forbidden());
        }
        let held = self.scene(Phase::Activate(plan.clone()));
        #[cfg(feature = "test-support")]
        runtime
            .media
            .await_muted_activation_for_test(
                &pair.operation,
                crate::canonical_media::continuation_fixture::MutedActivation::new(
                    &runtime.media,
                    &held,
                    &plan,
                ),
                pair.deadline,
                &pair.cancel,
            )
            .await?;
        let context = runtime
            .core
            .activate_staged_device_replacement_with_held(handle, plan, &held)
            .await
            .map_err(|_| Error::forbidden())?;
        permit.current()?;
        held.require_receipt(&runtime, context.commit(), &self.controller)?;
        let operation = context.operation_id().to_owned();
        self.audio
            .open_probe(&operation)
            .map_err(|_| Error::forbidden())?;
        let preparation = pair
            .when_lock_released(&handle.cancellation(), || {
                runtime.core.prepare_staged_audio_endpoint(
                    self.audio.pending.appearance().session(),
                    &pair.candidate,
                    &operation,
                )
            })
            .await?;
        Ok((operation, preparation))
    }
    pub(crate) async fn wait(
        self,
        dialog: &mut Dialog,
        operation: String,
        preparation: AudioEndpointPreparation,
    ) -> Result<Ready> {
        let permit = &self.audio.control.permit;
        let pair = &permit.leg.pair;
        let cancel = pair
            .prepared
            .get()
            .ok_or_else(Error::forbidden)?
            .cancellation();
        let binding = self.audio.binding.get().ok_or_else(Error::forbidden)?;
        let mut confirmed = false;
        let started = Instant::now();
        // The encoder emits one real 20ms quantum. Stop producing it as
        // soon as the decoder and output both confirm this preparation.
        let mut silence = tokio::time::interval(Duration::from_millis(20));
        silence.set_missed_tick_behavior(MissedTickBehavior::Skip);
        {
            // Keep the original subscriptions while generating muted media.
            let lost = permit.invalidated();
            let retired = dialog
                .context
                .route_retired(&pair.candidate, self.audio.pending.generation());
            let deadline = tokio::time::sleep_until(pair.deadline);
            tokio::pin!(lost, retired, deadline);
            loop {
                let changed = preparation.duplex_changed();
                tokio::pin!(changed);
                changed.as_mut().enable();
                let duplex = preparation.has_duplex_io();
                if Leg::ready_to_confirm(duplex, confirmed) {
                    break;
                }
                tokio::select! { biased;
                    _=permit.stop.cancelled()=>return Err(stopped("permit stopped")),
                    _=pair.cancel.cancelled()=>return Err(stopped("pair cancelled")),
                    _=cancel.cancelled()=>return Err(stopped("preparation cancelled")),
                    _=&mut deadline=>return Err(stopped("deadline")),
                    _=&mut lost=>return Err(stopped("permit lost")),
                    _=&mut retired=>return Err(stopped("route retired")),
                    signal=dialog.signals.recv()=>{
                        let signal=signal.ok_or_else(Error::forbidden)?;
                        if signal.connection()!=&pair.candidate{return Err(Error::forbidden());}
                        let phase=Phase::Signal(signal.event().clone());
                        let event=signal.into_event();
                        #[cfg(feature = "test-support")]
                        if let Phase::Signal(event)=&phase {
                            super::signal_hold::before(&pair.operation,event,&self.controller);
                        }
                        // Core reads its locks without waiting and says busy when
                        // one is held. The same event is then observed again once
                        // that lock is free: nothing of it was consumed.
                        let observed=loop {
                            let held=self.scene(phase.clone());
                            match lock_release::attempt(lock_release::only_busy,||event.observe_with_held(&held)) {
                                lock_release::Step::Ready(observed)=>break observed,
                                lock_release::Step::Refuse(error)=>{
                                    tracing::debug!(?error,"Telephone confirmation signal refused");
                                    return Err(Error::forbidden());
                                }
                                lock_release::Step::Wait(refused)=>{ let stops=[&permit.stop,&pair.cancel,&cancel]; tokio::select! { biased;
                                    _=&mut lost=>return Err(stopped("permit lost")),
                                    _=&mut retired=>return Err(stopped("route retired")),
                                    free=lock_release::released(refused,&stops,Some(pair.deadline))=>{
                                        free.map_err(|_|Error::forbidden())?;
                                    },
                                } },
                            }
                        };
                        confirmed=matches!(observed,Observation::Confirmed|Observation::AlreadyConfirmed);
                    },
                    _=&mut changed, if !duplex=>{},
                    _=silence.tick(), if !duplex=>{
                        let timestamp=(started.elapsed().as_micros()*u128::from(self.observed.clock_rate_hz)/1_000_000) as u32;
                        match self.controller.try_queue_local_silence(&binding.negotiated.requested.logical_id,
                            LocalAudioPurpose::EndpointPreparation{operation_id:operation.clone()},timestamp) {
                            Ok(()) | Err(StreamControlError::Backpressure|StreamControlError::NotReady|StreamControlError::MetadataBusy)=>{},
                            Err(_)=>return Err(Error::forbidden()),
                        }
                    },
                }
            }
            // Capture the confirmed dialog before publication. The same
            // deadline and cancellation subscriptions bound the snapshot.
            permit.current()?;
            tokio::select! { biased;
                _=permit.stop.cancelled()=>return Err(stopped("permit stopped")),
                _=pair.cancel.cancelled()=>return Err(stopped("pair cancelled")),
                _=cancel.cancelled()=>return Err(stopped("preparation cancelled")),
                _=&mut deadline=>return Err(stopped("deadline")),
                _=&mut lost=>return Err(stopped("permit lost")),
                _=&mut retired=>return Err(stopped("route retired")),
                result=dialog.capture(&self.audio.line)=>result?,
            }
            permit.current()?;
            if !self.audio.line.current() {
                return Err(Error::forbidden());
            }
        }
        Ok(Ready {
            muted: self,
            preparation,
        })
    }
}
