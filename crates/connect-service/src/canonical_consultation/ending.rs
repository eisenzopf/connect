//! The server's own end of a private consultation that lost its agent or its
//! consultant. The generated chart orders the steps: first shut the private
//! device off, then give the call back, then record it. The live Session asks
//! for one step at a time, and only the confirmation of a step asks for the
//! next one.
//!
//! Every step waits for events and never for the journal. A step that can't be
//! confirmed in time ends the Session: nobody is left on hold for nothing, and
//! nobody hears a restored call who should not.
use super::live::Decided;
use super::*;
use connect_session_runtime::{
    Command, ConsultationReport, ConsultationRequest, OriginalId, SlotRef,
};
use connect_store::ConsultationEndApplied;
use tokio::time::Instant;

/// How long the private device may take to be gone. Its audio stops at once.
/// The rest is the time that a network connection needs to close.
const SHUT_OFF: Duration = Duration::from_secs(10);
/// How long giving the call back may take, with every wait for another change to
/// one of the connections. It waits for no phone to confirm its BYE.
const GIVE_BACK: Duration = Duration::from_secs(15);

fn unconfirmed(step: &str) -> Error {
    Error::new("reconciliation-required", step)
}

impl Runtime {
    /// Shut the private device off, give the call back, record it or end the
    /// Session, as the chart row says. Only starts the work.
    pub(super) fn run_consultation_row(self: &Arc<Self>, decided: &Decided<'_>) {
        #[cfg(feature = "test-support")]
        self.media
            .switch_faults
            .consultation_decided(decided.original.as_str(), decided.row);
        let Decided {
            slot,
            effects,
            request,
            ..
        } = *decided;
        let runtime = self.clone();
        let original = decided.original.clone();
        let work = async move {
            let record = original.as_str();
            if effects.contains(&Command::AuthorityFenceSession) {
                runtime.end_unrestored_session(slot, record).await;
                return;
            }
            if effects.contains(&Command::JournalRecordConsultEnded) {
                runtime.record_consultation_end(record).await;
                return;
            }
            if effects.contains(&Command::AdapterDiscardCandidate) {
                let done = runtime.shut_off_consulted(record).await;
                match (request, done) {
                    (Some(request), done) => {
                        let answer = ConsultationReport::Isolated(request);
                        runtime.report_consultation_step(slot, &original, request, (done, answer));
                    }
                    // The call was never private, or it is back already.
                    (None, Err(error)) => {
                        tracing::warn!(target: "connect_service::canonical_consultation",
                            original = record, code = %error.code, step = %error.message,
                            "The private device of a finished consultation is not confirmed closed");
                    }
                    (None, Ok(())) => {}
                }
                return;
            }
            // Only the Session's own request restores the call here. A person's
            // return has its own worker.
            if let Some(request) = request {
                #[cfg(feature = "test-support")]
                runtime.media.switch_faults.before_give_back().await;
                let done = runtime.end_hold(record).await;
                let answer = ConsultationReport::HoldEnded(request);
                runtime.report_consultation_step(slot, &original, request, (done, answer));
            }
        };
        if let Ok(mut running) = self.work.lock() {
            running.spawn(work);
        }
    }

    /// The answer carries the key of its own request. The Session refuses one
    /// that it no longer waits for.
    fn report_consultation_step(
        &self,
        slot: SlotRef,
        original: &OriginalId,
        request: ConsultationRequest,
        (done, answer): (Result<()>, ConsultationReport),
    ) {
        if self.stop.is_cancelled() {
            return;
        }
        if let Err(error) = &done {
            tracing::error!(target: "connect_service::canonical_consultation",
                original = %original.as_str(), code = %error.code, step = %error.message,
                "A consultation that lost somebody could not be ended");
        }
        let Some(owner) = self.session_owner.get() else {
            return;
        };
        let reported = owner.turn(slot, |session| {
            let report = match done {
                Ok(()) => answer,
                Err(_) => ConsultationReport::Failed {
                    request,
                    engagement: session.member_engagement(),
                },
            };
            match session.report_consultation(original, report) {
                Ok(effects) => (Ok(()), effects),
                Err(error) => (Err(error), Vec::new()),
            }
        });
        if !matches!(reported, Ok(Ok(()))) {
            tracing::debug!(target: "connect_service::canonical_consultation",
                original = %original.as_str(), ?reported, "The Session no longer waits for this step");
        }
    }

    /// Take the consulted person's private device off the consultation, for
    /// good. This returns only after the core and the private browser route have
    /// dropped it, a private phone has left Core's audio and is refused every
    /// packet, and the private assistant's loop can carry nothing more. A device
    /// that comes later is refused by the Store. This also serves a consultation
    /// that never switched.
    pub(crate) async fn shut_off_consulted(&self, record: &str) -> Result<()> {
        // In memory and first: from here on no read for this device succeeds.
        let port = self.media.store.withdraw_consulted_connection(record)?;
        let port = port.map(ConnectionId::from_string);
        if let Some(id) = &port {
            self.media.close_private_audio(id);
        }
        // Cancelled, a phone is refused every further packet at once, and it
        // leaves Core's audio here. Its BYE goes on in the call's own worker for
        // as long as the other side needs. Nothing waits for that.
        if let Some(host) = self
            .initial_telephone_host
            .get()
            .and_then(crate::back_reference::BackRef::upgrade)
        {
            if let Some(phone) = port.as_ref().filter(|_| host.end_private(record)) {
                if let Some(session) = self.consultation_scene(record)? {
                    self.core.detach_session_connection(&session, phone);
                }
            }
        }
        let assistant = async {
            match self.consultation_initializer.get() {
                Some(initializer) => initializer.silence(record).await,
                None => Ok(()),
            }
        };
        let device = async {
            let Some(id) = &port else { return Ok(()) };
            // Listen before asking, so that a quick removal isn't missed.
            let Some(removed) = self.native_release(id) else {
                return Ok(());
            };
            let ended = self
                .core
                .end_connection(id.clone(), rvoip_core::adapter::EndReason::Normal)
                .await;
            if let Err(error) = ended {
                tracing::debug!(target: "connect_service::canonical_consultation",
                    original = %record, ?error, "The private device was already closing");
            }
            removed.await;
            Ok(())
        };
        let done = tokio::select! { biased;
            _ = self.stop.cancelled() => return Err(Error::forbidden()),
            done = tokio::time::timeout(SHUT_OFF, async { tokio::try_join!(assistant, device) }) => done,
        };
        match done {
            Ok(Ok(_)) => {}
            Ok(Err(error)) => return Err(error),
            Err(_) => return Err(unconfirmed("The private device did not close in time")),
        }
        if port
            .as_ref()
            .is_some_and(|id| self.native_release(id).is_some() && self.native_connection_live(id))
        {
            return Err(unconfirmed("The private device is still connected"));
        }
        Ok(())
    }

    /// The Core Session whose audio this consultation split, once it did.
    fn consultation_scene(&self, record: &str) -> Result<Option<SessionId>> {
        let audiences = self
            .consultation_audiences
            .lock()
            .map_err(|_| Error::storage())?;
        let audience = audiences.get(record);
        Ok(audience.map(|audience| SessionId::from_string(audience.session.clone())))
    }

    /// Give the call back to everyone who is still connected. An answer is
    /// `Ok` once Core has done it, or when there is nobody left to connect.
    pub(crate) async fn end_hold(self: &Arc<Self>, record: &str) -> Result<()> {
        let until = Instant::now() + GIVE_BACK;
        let expires = chrono::Utc::now().timestamp() + GIVE_BACK.as_secs() as i64;
        let mut changes = MovementWait::new(&self.media.store);
        loop {
            changes.arm()?;
            // The Session has ended with everything in it, or Core's answer to
            // the switch could not be kept.
            let Some(session) = self.consultation_scene(record)? else {
                return Err(unconfirmed("Nothing is left to give back"));
            };
            let Ok(clock) = self.core.staged_media_selection_clock(&session) else {
                if self.core.session(&session).is_none() {
                    return Ok(());
                }
                return Err(unconfirmed("The restored call could not be observed"));
            };
            let scene = clock.notifier();
            let moved = scene.notified();
            tokio::pin!(moved);
            moved.as_mut().enable();
            let mut nobody = false;
            let turn = self.try_end_hold(record, &session, expires, until, &mut nobody);
            let refused = match changes.turn(turn).await {
                Ok(()) => return Ok(()),
                Err(_) if nobody => return Ok(()),
                Err(error) => error,
            };
            tracing::debug!(target: "connect_service::canonical_consultation",
                original = %record, code = %refused.code, detail = %refused.message,
                "The call can't be given back yet");
            let contention = matches!(
                refused.code.as_str(),
                "authority-busy" | "storage-unavailable"
            );
            tokio::select! { biased;
                _ = self.stop.cancelled() => return Err(Error::forbidden()),
                _ = tokio::time::sleep_until(until) =>
                    return Err(unconfirmed("The call was not given back in time")),
                _ = &mut moved => {}
                _ = changes.changed(contention) => {}
            }
        }
    }

    /// One plan over the people who are connected now. Nothing has changed in
    /// Core when this fails, except for a late success that Core itself will
    /// not repeat.
    async fn try_end_hold(
        self: &Arc<Self>,
        record: &str,
        session: &SessionId,
        expires: i64,
        until: Instant,
        nobody: &mut bool,
    ) -> Result<()> {
        let (handle, applied, receivers, ended) = {
            let audiences = self
                .consultation_audiences
                .lock()
                .map_err(|_| Error::storage())?;
            let audience = audiences.get(record).ok_or_else(Error::forbidden)?;
            (
                audience.handle.clone(),
                audience.receipt.clone(),
                audience.original_receivers.clone(),
                audience.ended.is_some(),
            )
        };
        if ended {
            return Ok(());
        }
        let store = self.media.store.clone();
        let original = record.to_owned();
        let origin = store_call(move || {
            // Somebody can be lost before the switch itself is recorded.
            match store.consultation_end_origin(&original, expires) {
                Err(error) if error.code == "forbidden" => {
                    store.record_native_consultation_applied(&applied)?;
                    store.consultation_end_origin(&original, expires)
                }
                found => found,
            }
        })
        .await?;
        // Somebody's own return or handoff ended it first.
        let Some(origin) = origin else { return Ok(()) };
        let revision = self
            .core
            .audio_audience_revision(session)
            .map_err(crate::canonical_runtime::participant_observation_error)?;
        let plan = self
            .core
            .plan_restore_staged_audio_audience(
                session,
                handle.audience(),
                origin.record_id().into(),
                revision,
            )
            .map_err(crate::canonical_runtime::participant_observation_error)?;
        let planned = plan
            .expected_receiver_revisions()
            .keys()
            .map(|id| id.as_str().to_owned())
            .collect::<std::collections::BTreeSet<_>>();
        *nobody = planned.is_empty();
        let present = |id: &str| planned.contains(id);
        let mut sources = self.media.scene_origins(session.as_str()).map_err(denied)?;
        sources.retain(|source| present(source.runtime_connection_id()));
        let mut phones = self
            .media
            .scene_sip_origins(session.as_str())
            .map_err(denied)?;
        phones.retain(|source| present(source.runtime_connection_id()));
        if sources.len() + phones.len() != planned.len() {
            return Err(Error::new(
                "authority-busy",
                "Somebody is still connecting or leaving",
            ));
        }
        let remote = origin.request().intent.retained();
        let continuing = sources
            .iter()
            .any(|source| source.connection_id() == remote)
            || phones.iter().any(|source| source.connection_id() == remote);
        // A telephone has no client to tell, and an agent who is gone no ear.
        let primary = origin.request().connection_id.as_deref();
        let agent = sources
            .iter()
            .find(|source| Some(source.connection_id()) == primary)
            .cloned();
        // Before the first restored sound. Whether an agent comes back muted
        // would be decided here too, between this notice and the plan.
        if let Some(agent) = &agent {
            self.tell_agent_of_return(record, agent, continuing).await;
        }
        let mut intent = descriptor(&plan)?;
        intent["consultation_record_id"] = serde_json::json!(record);
        intent["restore"] = serde_json::json!(true);
        intent["known_departed_connections"] = serde_json::json!(receivers
            .iter()
            .filter(|id| !present(id.as_str()))
            .collect::<Vec<_>>());
        let store = self.media.store.clone();
        let (attempt, read) = store_call(move || {
            let mut cap = expires;
            let wait = connect_store::AuthorityWait::new(Duration::from_millis(100));
            let read = store.native_return_planning_read_with_wait(
                &origin, &sources, &phones, &mut cap, &wait,
            )?;
            store.admit_consultation_end(read, intent)
        })
        .await?;
        let invocation = AudienceInvocation {
            policy: self.media.clone(),
            plan: plan.clone(),
            read: AudienceRead::Return(Arc::new(read)),
            cancel: self.stop.child_token(),
        };
        let (outcome, handle) = self
            .core
            .change_staged_audio_audience_with_held(
                session,
                plan,
                until,
                invocation.cancel.clone(),
                &invocation,
            )
            .await
            .map_err(|error| {
                tracing::debug!(target: "connect_service::canonical_consultation",
                    original = %record, ?error, "Core did not give the call back");
                if crate::canonical_runtime::audience_switch_busy(&error) {
                    return Error::new("authority-busy", "The media core was busy");
                }
                crate::canonical_runtime::participant_observation_error(error)
            })?;
        // The people hear each other from here on. Nothing below may undo or
        // repeat that, so nothing below fails this step.
        if !self.carry_audio_audience_commit(handle.commit(), &invocation) {
            tracing::warn!(target: "connect_service::canonical_consultation",
                original = %record, "A connection did not confirm the restored call");
        }
        drop(invocation);
        if let Some(agent) = &agent {
            self.tell_agent_of_return(record, agent, continuing).await;
        }
        let receipt = crate::canonical_runtime::capture_audience_metadata(handle.commit())
            .and_then(|metadata| attempt.applied(outcome_record(&outcome), metadata));
        match receipt {
            Ok(receipt) => {
                if let Some(audience) = self
                    .consultation_audiences
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .get_mut(record)
                {
                    audience.ended = Some(Arc::new(receipt));
                }
            }
            Err(error) => tracing::error!(target: "connect_service::canonical_consultation",
                original = %record, code = %error.code,
                "The restored call can't be recorded"),
        }
        Ok(())
    }

    /// Record what Core already did. Only the journal's own events are waited
    /// for, until the server stops.
    pub(crate) async fn record_consultation_end(&self, record: &str) {
        let receipt: Option<Arc<ConsultationEndApplied>> = self
            .consultation_audiences
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(record)
            .and_then(|audience| audience.ended.clone());
        let Some(receipt) = receipt else { return };
        let recorded = self
            .keep_recording(record, || {
                let receipt = receipt.clone();
                move |store| store.record_consultation_ended(&receipt)
            })
            .await;
        if let Err(error) = recorded {
            tracing::error!(target: "connect_service::canonical_consultation",
                original = %record, code = %error.code, "The restored call was not recorded");
        }
    }

    /// The call could not be given back. Nobody stays on hold for it.
    async fn end_unrestored_session(self: &Arc<Self>, slot: SlotRef, record: &str) {
        let session = self
            .session_owner
            .get()
            .and_then(|owner| owner.key(slot).ok());
        // Nothing is left to end once the Session itself is gone.
        let (Some(key), Ok(writer)) = (session, self.membership_writer()) else {
            return;
        };
        let session = key.session.as_str();
        let ended = writer.end_failed_session(self, session).await;
        if let Err(error) = ended {
            tracing::error!(target: "connect_service::canonical_consultation",
                original = %record, code = error.code(), "The Session could not be ended");
        }
    }
}
