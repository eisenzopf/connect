//! One current native audience application and observed native human completion.
//! AI provider context readiness remains a separate initialization boundary.
mod answering;
mod ending;
pub(crate) mod live;
#[cfg(test)]
mod movement_wait_tests;
mod returning;
#[cfg(test)]
mod scheduling_tests;
mod session_owner;

use crate::{
    canonical_media::consultation::{changes_nothing_on_error, AudienceInvocation, AudienceRead},
    canonical_runtime::Runtime,
};
use connect_protocol::{transitions::TransitionCommand, Error, Result};
use connect_session_runtime::ConsultationReport as Report;
use connect_store::ConsultationMediaOrigin;
use rvoip_core::{
    ids::{ConnectionId, SessionId},
    orchestrator::participant_control::ParticipantControlError,
    staged_streams::{
        audio_subscriptions::AudioSubscription,
        consultation::{PrivateConsultationHandle, PrivateConsultationRequest},
    },
};
use std::{collections::BTreeMap, sync::Arc, time::Duration};

#[cfg(feature = "test-support")]
pub(crate) use answering::BusyAnswer;
pub(crate) use answering::Invitation;

pub(crate) struct AppliedAudience {
    pub session: String,
    pub handle: PrivateConsultationHandle,
    pub receipt: Arc<connect_store::NativeConsultationApplied>,
    /// The server gave this call back itself. Only its record may be missing.
    ended: Option<Arc<connect_store::ConsultationEndApplied>>,
    /// The notice to the agent that the call returns.
    told: Option<returning::Told>,
    confirmation_carried: bool,
    /// The consultant's first private sound is recorded.
    heard: bool,
    session_owner: Option<Arc<session_owner::Enrollment>>,
    pub original_receivers: std::collections::BTreeSet<String>,
    pub retirements: ReceiverRetirements,
}

/// Only the original worker can signal that its physical release has
/// settled. Keep neither its media reader nor its credentials alive.
pub(crate) type ReceiverRetirements = Vec<(
    String,
    crate::back_reference::BackRef<crate::canonical_media::PhysicalRetirement>,
)>;
/// Longer than any call. The end of the private audience ends the wait.
const UNTIL_ENDED: Duration = Duration::from_secs(365 * 24 * 60 * 60);
fn denied<T>(_: T) -> Error {
    Error::forbidden()
}
struct Job {
    runtime: crate::back_reference::BackRef<Runtime>,
    record: Option<String>,
}
impl Job {
    fn claim(runtime: &Arc<Runtime>, record: &str) -> Option<Self> {
        let started = runtime
            .consultation_jobs
            .lock()
            .ok()?
            .start_consultation_check(record, runtime.media.store.limits().connections);
        started.then(|| Self {
            runtime: Arc::downgrade(runtime).into(),
            record: Some(record.to_owned()),
        })
    }

    // Only the candidate lookup can run again. Provider initialization, Store
    // Begin and the physical publication stay outside this loop.
    async fn plan_candidate<T>(
        &mut self,
        runtime: &Runtime,
        mut plan: impl FnMut() -> Result<Option<T>>,
    ) -> Result<Option<T>> {
        loop {
            let candidate = retry_metadata(&runtime.media.store, &runtime.stop, || {
                std::future::ready(plan().map_err(scene_moved))
            })
            .await?;
            if candidate.is_some() {
                return Ok(candidate);
            }
            let record = self.record.as_deref().ok_or_else(Error::forbidden)?;
            let finished = runtime
                .consultation_jobs
                .lock()
                .map_err(|_| Error::storage())?
                .finish_missing_consultation(record);
            if finished {
                // A resume can now own a fresh job for this same original.
                // Dropping this worker must leave that successor in place.
                self.record = None;
                return Ok(None);
            }
            tokio::task::yield_now().await;
        }
    }
}
impl Drop for Job {
    fn drop(&mut self) {
        if let (Some(record), Some(runtime)) = (self.record.take(), self.runtime.upgrade()) {
            runtime
                .consultation_jobs
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .remove(&record);
        }
    }
}

/// Observe one inline publication. Core errors prove non-application. A
/// panic can instead lose the answer after the switch. Deliver exactly that
/// uncertainty to the Session before resuming the panic. The durable attempt
/// keeps its existing deadline and original for reconciliation. Never reissue.
pub(crate) async fn observe_switch<T, E>(
    switch: impl std::future::Future<Output = std::result::Result<T, E>>,
    lost: impl FnOnce(),
) -> std::result::Result<T, E> {
    use std::panic::{catch_unwind, resume_unwind, AssertUnwindSafe};
    use std::task::Poll;
    let mut switch = std::pin::pin!(switch);
    let result = std::future::poll_fn(|cx| {
        match catch_unwind(AssertUnwindSafe(|| {
            std::future::Future::poll(switch.as_mut(), cx)
        })) {
            Ok(progress) => progress.map(Ok),
            Err(panic) => Poll::Ready(Err(panic)),
        }
    })
    .await;
    match result {
        Ok(answer) => answer,
        Err(panic) => {
            lost();
            resume_unwind(panic)
        }
    }
}

impl Runtime {
    /// What Core did is a fact. The Session may only have left the step that
    /// waited for it.
    pub(crate) fn tell_session(&self, session: &str, consultation: &str, report: Report) {
        if let Err(error) = self.report_consultation(session, consultation, report) {
            tracing::debug!(target: "connect_service::canonical_consultation",
                original = %consultation, code = %error.code,
                "The Session did not wait for this answer");
        }
    }
    pub(crate) fn carry_audio_audience_commit(
        &self,
        commit: &rvoip_core::staged_streams::audience::AudioAudienceCommit,
        invocation: &AudienceInvocation,
    ) -> bool {
        let mut carried = true;
        for connection in commit.connections() {
            carried &= match self
                .media
                .observe_sip_audio_audience_commit(connection, commit, invocation)
            {
                Ok(Some(())) => true,
                Ok(None) => self
                    .observe_native_audio_audience_commit(connection, commit)
                    .is_ok(),
                Err(_) => false,
            };
        }
        carried
    }
    /// The queue retains IDs and immutable intent only, never the original
    /// HTTP/signed command readers. Every worker obtains its own current source.
    pub(crate) fn queue_consultation(
        self: &Arc<Self>,
        credential: String,
        command: TransitionCommand,
        record: String,
    ) {
        let Some(mut job) = Job::claim(self, &record) else {
            return;
        };
        let runtime = self.clone();
        let Ok(mut work) = self.work.lock() else {
            return;
        };
        work.spawn(self.drive_admitted(async move {
            let Err(error) = runtime
                .apply_consultation(credential, command.clone(), record.clone(), &mut job)
                .await
            else {
                return;
            };
            tracing::debug!(target: "connect_service::canonical_consultation", %record,
                code = %error.code, detail = %error.message, "Native consultation did not apply");
            // A stopping server refuses work that the next one may still judge.
            if runtime.stop.is_cancelled() {
                return;
            }
            // The Store keeps an attempt that may have reached the engine. Any
            // other original ends here, so its issuer never waits for nothing.
            let code = refusal_code(&error);
            let recorded = retry_metadata(&runtime.media.store, &runtime.stop, || {
                let store = runtime.media.store.clone();
                let (record, command, code) = (record.clone(), command.clone(), code.clone());
                store_call(move || store.fail_native_consultation_preflight(&record, &command, &code))
            })
            .await;
            if let Err(refusal) = recorded {
                tracing::warn!(target: "connect_service::canonical_consultation", %record,
                    code = %refusal.code, "Consultation refusal unavailable; recover by original operation ID");
            }
        }));
    }
    fn plan_consultation(
        &self,
        origin: &connect_store::NativeConsultationOrigin,
    ) -> Result<
        Option<(
            connect_store::NativeConsultationRead,
            rvoip_core::staged_streams::consultation::PrivateConsultationPlan,
            connect_session_runtime::ConsultationLeg,
        )>,
    > {
        let all = self
            .media
            .scene_origins(&origin.request().session_id)
            .map_err(denied)?;
        let primary_id = origin.request().connection_id.as_deref().ok_or_else(|| {
            Error::new(
                "unsupported-media-profile",
                "Consultation requires an explicit primary",
            )
        })?;
        let retained = origin.request().intent.retained();
        let sips = self
            .media
            .scene_sip_origins(&origin.request().session_id)
            .map_err(denied)?;
        let mut candidate = None;
        for entry in &all {
            if self
                .media
                .store
                .native_consultation_candidate_matches(origin, entry)?
            {
                if candidate
                    .replace(ConsultationMediaOrigin::Native(entry.clone()))
                    .is_some()
                {
                    return Err(Error::forbidden());
                }
            }
        }
        for entry in &sips {
            if self
                .media
                .store
                .sip_consultation_candidate_matches(origin, entry)?
            {
                if candidate
                    .replace(ConsultationMediaOrigin::Sip(entry.clone()))
                    .is_some()
                {
                    return Err(Error::forbidden());
                }
            }
        }
        let Some(candidate) = candidate else {
            return Ok(None);
        };
        if self.waits_on_moved_telephone(origin)? {
            return Err(live::not_applied());
        }
        let mut sources = all
            .into_iter()
            .map(ConsultationMediaOrigin::Native)
            .chain(sips.into_iter().map(ConsultationMediaOrigin::Sip))
            .collect::<Vec<_>>();
        let mut take = |id: &str| -> Result<ConsultationMediaOrigin> {
            let index = sources
                .iter()
                .position(|s| s.connection_id() == id)
                .ok_or_else(Error::forbidden)?;
            Ok(sources.remove(index))
        };
        let primary = take(primary_id)?;
        let remote = take(retained)?;
        let consultant = take(candidate.connection_id())?;
        let leg = live::leg(&consultant)?;
        let selected = vec![primary.clone(), consultant];
        let mut outside = vec![];
        let mut outside_sip = vec![];
        for source in sources {
            match source {
                ConsultationMediaOrigin::Native(native) => outside.push(native),
                ConsultationMediaOrigin::Sip(sip) => outside_sip.push(sip),
            }
        }
        let read = self.media.store.try_native_consultation_scene_read(
            origin,
            &remote,
            &selected,
            &outside,
            &outside_sip,
        )?;
        for entry in &selected {
            let audio_only = match entry {
                ConsultationMediaOrigin::Native(_) => {
                    read.media(entry.connection_id(), None)
                        .ok_or_else(Error::forbidden)?
                        .target()
                        .session
                        .session
                        .media
                        == ["audio"]
                }
                ConsultationMediaOrigin::Sip(_) => {
                    read.sip(entry.connection_id())
                        .ok_or_else(Error::forbidden)?
                        .session()
                        .media
                        == ["audio"]
                }
            };
            if !audio_only {
                return Err(Error::new(
                    "unsupported-media-profile",
                    "Private audience requires an audio-only Session",
                ));
            }
        }
        let sid = SessionId::from_string(origin.request().session_id.clone());
        let request = PrivateConsultationRequest {
            operation_id: origin.record_id().into(),
            expected_revision: self.core.audio_audience_revision(&sid).map_err(denied)?,
            primary: rvoip_core::ids::ConnectionId::from_string(primary.runtime_connection_id()),
            remote: rvoip_core::ids::ConnectionId::from_string(remote.runtime_connection_id()),
            consultant: rvoip_core::ids::ConnectionId::from_string(
                candidate.runtime_connection_id(),
            ),
            hold_source: None,
        };
        let plan = if let Some(previous) = read.predecessor_handoff_record() {
            // Store selected the settled original for this exact active pair. Core
            // pins its physical generation and checks it again at publication.
            let handle = self.committed_handoff_handle(sid.as_str(), previous)?;
            let plan = self
                .core
                .plan_private_consultation_replacing_handoff(&sid, request, &handle)
                .map_err(crate::canonical_runtime::participant_observation_error)?;
            tracing::debug!(target: "connect_service::canonical_consultation",
                original = %origin.record_id(), predecessor = %previous,
                phase = "plan-after-handoff", "Prepared consultation against its published handoff");
            plan
        } else {
            self.core
                .plan_private_consultation(&sid, request)
                .map_err(crate::canonical_runtime::participant_observation_error)?
        };
        Ok(Some((read, plan, leg)))
    }
    async fn apply_consultation(
        self: &Arc<Self>,
        credential: String,
        command: TransitionCommand,
        record: String,
        job: &mut Job,
    ) -> Result<()> {
        if self.stop.is_cancelled() {
            return Err(Error::forbidden());
        }
        if self
            .consultation_audiences
            .lock()
            .map_err(|_| Error::storage())?
            .contains_key(&record)
        {
            return self.settle_consultation(&record).await;
        }
        let origin = retry_metadata(&self.media.store, &self.stop, || {
            let store = self.media.store.clone();
            let credential = credential.clone();
            let command = command.clone();
            store_call(move || store.native_consultation_origin(&credential, command))
        })
        .await?;
        if let connect_protocol::transitions::TransitionIntent::Consult {
            hold_treatment: connect_protocol::transitions::HoldTreatment::ConfiguredMedia,
            ..
        } = origin.request().intent
        {
            return Err(Error::new(
                "unsupported-media-profile",
                "Configured consultation hold source is not installed",
            ));
        }
        self.require_answerable(&origin).await?;
        let sip_candidate = if let Some(host) = self
            .initial_telephone_host
            .get()
            .and_then(crate::back_reference::BackRef::upgrade)
        {
            host.prepare_private(origin.clone()).await?.is_some()
        } else {
            false
        };
        if let Some(initializer) = self
            .consultation_initializer
            .get()
            .filter(|_| !sip_candidate)
        {
            let result = initializer
                .initialize(crate::ConsultationInitialization {
                    credential_id: credential.clone(),
                    command: command.clone(),
                    origin: origin.clone(),
                })
                .await;
            if let Err(error) = result {
                let cleanup = tokio_util::sync::CancellationToken::new();
                let code = error.code.clone();
                let recorded = retry_metadata(&self.media.store, &cleanup, || {
                    let store = self.media.store.clone();
                    let origin = origin.clone();
                    let code = code.clone();
                    store_call(move || {
                        store.fail_native_consultation_initialization(&origin, &code)
                    })
                })
                .await;
                if let Err(refusal) = recorded {
                    tracing::debug!(target:"connect_service::canonical_consultation",code=%refusal.code,"Consultation initialization failure recording deferred");
                }
                return Err(error);
            }
        }
        let Some((read, plan, leg)) = job
            .plan_candidate(self, || self.plan_consultation(&origin))
            .await?
        else {
            return Ok(());
        };
        let sid = SessionId::from_string(origin.request().session_id.clone());
        let session_owner = self.session_owner_enrollment(&origin, &plan)?;
        tracing::debug!(target: "connect_service::canonical_consultation",
            original = %record, phase = "classify-session-owner", eligible = session_owner.is_some(),
            "Classified the physical receivers for native Session ownership");
        changes_nothing_on_error(plan.audience())?;
        let descriptor = descriptor(plan.audience())?;
        // Consumes/drops planning readers before its metadata writer. The
        // private primary content floor is installed in this transaction.
        let store = self.media.store.clone();
        let until = read.expires_at();
        let Some(lease) = store_call(move || store.prepare_native_consultation(read, descriptor))
            .await
            .map_err(|error| {
                if chrono::Utc::now().timestamp() < until {
                    error
                } else {
                    preflight_timeout()
                }
            })?
        else {
            return Ok(());
        };
        // Preparing persisted an immutable plan but performed no IO. A status
        // poll or native lifetime writer can briefly own its authority fence;
        // retry only this fresh read, never begin or the Core submission.
        let preparation = Arc::new(lease.preparation());
        // A cancel that is recorded after the begin ends only the idle wait
        // for a busy lock, at once: nothing was switched then, so the call
        // is given back. It is known from before the begin, so that no
        // cancel can fall between the begin and the wait. A cancel before
        // the begin ends the record itself, and the begin is refused.
        let wanted = self.stop.child_token();
        let _waiting = self.switch_waits.waiting(&record, wanted.clone());
        let started = async {
            let read = retry_metadata(&self.media.store, &self.stop, || {
                std::future::ready(self.media.store.native_consultation_attempt_read(&lease))
            })
            .await?;
            // The Session agrees before the record can say that it began.
            self.consultation_prepared(sid.as_str(), &record, leg)?;
            let store = self.media.store.clone();
            store_call(move || store.begin_native_consultation(lease, read)).await
        }
        .await;
        let (attempt, read) = match started {
            Ok(value) => value,
            Err(error) => {
                // No new IO is authorized here. This receipt can cancel only
                // a durable started=0 preparation, even if the begin's commit
                // outcome was uncertain or its execution grant is now gone.
                let cleanup = tokio_util::sync::CancellationToken::new();
                let settled = retry_metadata(&self.media.store, &cleanup, || {
                    let store = self.media.store.clone();
                    let proof = preparation.clone();
                    store_call(move || store.settle_native_consultation_preparation(&proof))
                })
                .await;
                let settled = match settled {
                    // It did begin, although the answer was lost. No attempt
                    // exists that could have entered Core.
                    Ok(false) => {
                        self.keep_recording(&record, || {
                            let proof = preparation.clone();
                            move |store| store.settle_unentered_native_consultation(&proof)
                        })
                        .await
                    }
                    settled => settled,
                };
                if let Err(refusal) = settled {
                    tracing::debug!(target:"connect_service::canonical_consultation",code=%refusal.code,"Unstarted native consultation settlement deferred");
                }
                // Core was never asked.
                self.tell_session(sid.as_str(), &record, Report::Refused);
                return Err(error);
            }
        };
        // The begin is confirmed. It may have come too late, or for people who
        // changed while it was written.
        if !self.consultation_may_switch(sid.as_str(), &record) {
            drop(read);
            // Core was never asked.
            self.tell_session(sid.as_str(), &record, Report::Refused);
            self.settle_unchanged_consultation(attempt).await?;
            return Err(preflight_timeout());
        }
        let remaining = (read.expires_at() - chrono::Utc::now().timestamp()).max(0) as u64;
        let receivers = &plan.audience().request().receivers;
        let original_receivers = receivers.keys().map(|id| id.as_str().to_owned()).collect();
        // A peer can depart as soon as the private graph is published.
        // Capture its exact transport before crossing that boundary.
        let retirements = receivers
            .keys()
            .filter_map(|id| {
                let entry = self.media.entry(id).ok()?;
                // Replacement owners have their own settlement path.
                entry.origin.runtime_successor_current().is_none().then(|| {
                    (
                        id.as_str().to_owned(),
                        Arc::downgrade(&entry.physical_retirement).into(),
                    )
                })
            })
            .collect();
        // The read holds the Writer of the conversation, and the seal belongs
        // to it. Core gets them for one ask. When it finds a lock in use they
        // are let go before the wait, so that a revocation, an end or the
        // holder of that very lock never waits behind an idle consultation,
        // and are taken afresh, with every right read again, for the next ask.
        let until = tokio::time::Instant::now() + Duration::from_secs(remaining);
        // The seal is made in the ask too, also the first one. When the
        // Store is busy then, the begin's read and its Writer are let go
        // like every later one, and nobody waits behind them.
        let mut first = Some(read);
        let applied = switch_when_free(
            MovementWait::new(&self.media.store),
            &wanted,
            until,
            || self.consultation_may_switch(sid.as_str(), &record),
            NotSwitched::in_use,
            || {
                let held = first.take();
                let (attempt, plan, sid, record) = (&attempt, &plan, &sid, &record);
                async move {
                    let store = &self.media.store;
                    let read = match held {
                        Some(read) if read.current() => read,
                        Some(_) => return Err(NotSwitched::Store(Error::forbidden())),
                        None => store
                            .try_native_consultation_started_read(attempt)
                            .map_err(NotSwitched::Store)?,
                    };
                    let seal = store
                        .seal_native_private_consultation(attempt, &read)
                        .map_err(NotSwitched::Store)?;
                    let left = (read.expires_at() - chrono::Utc::now().timestamp()).max(0) as u64;
                    let invocation = AudienceInvocation {
                        policy: self.media.clone(),
                        plan: plan.audience().clone(),
                        read: AudienceRead::Consult(Arc::new(read), seal),
                        cancel: self.stop.child_token(),
                    };
                    // Await Core here and nowhere else. Its call has one
                    // publication, with every check before it and no wait
                    // after it, so an ordinary error or a dropped wait means
                    // that nothing changed. In a task of its own a dropped
                    // waiter would prove nothing. A panic records nothing,
                    // and the original then ends `unknown`.
                    let asked = observe_switch(
                        async {
                            let result = self
                                .core
                                .start_private_consultation_with_held(
                                    sid,
                                    plan.clone(),
                                    until.min(
                                        tokio::time::Instant::now() + Duration::from_secs(left),
                                    ),
                                    invocation.cancel.clone(),
                                    &invocation,
                                )
                                .await;
                            #[cfg(feature = "test-support")]
                            if result.is_ok() {
                                self.media.switch_faults.answered();
                            }
                            result
                        },
                        || self.tell_session(sid.as_str(), record, Report::Unknown),
                    )
                    .await;
                    match asked {
                        Ok((outcome, handle)) => Ok((outcome, handle, invocation)),
                        // The invocation ends here, with the read, its
                        // Writer and the seal.
                        Err(error) => Err(NotSwitched::Core(error)),
                    }
                }
            },
        )
        .await;
        let applied = match applied {
            Ok(applied) => applied,
            Err(refusal) => {
                // The Core runtime variant can contain free-form context. Report
                // only its category; the typed participant/media reasons are bounded.
                match &refusal {
                    NotSwitched::Core(ParticipantControlError::Core(_)) => tracing::debug!(
                        target: "connect_service::canonical_consultation",
                        original = %record, phase = "core-private-audience", reason = "Core",
                        "Started private consultation could not confirm its audience"),
                    NotSwitched::Core(typed) => tracing::debug!(
                        target: "connect_service::canonical_consultation",
                        original = %record, phase = "core-private-audience", reason = ?typed,
                        "Started private consultation could not confirm its audience"),
                    NotSwitched::Store(error) => tracing::debug!(
                        target: "connect_service::canonical_consultation",
                        original = %record, phase = "store-private-read", reason = %error.code,
                        "Started private consultation could not confirm its audience"),
                }
                // An ordinary error of Core means that nothing changed, and
                // a refused read never asked it.
                self.tell_session(sid.as_str(), &record, Report::Refused);
                self.settle_unchanged_consultation(attempt).await?;
                return Err(refusal.told(until));
            }
        };
        let (outcome, handle, invocation) = applied;
        let observation = outcome_record(&outcome);
        let receipt =
            crate::canonical_runtime::capture_audience_metadata(handle.audience().commit())
                .and_then(|metadata| attempt.applied(observation, metadata));
        let receipt = match receipt {
            Ok(receipt) => Arc::new(receipt),
            Err(error) => {
                // Core has switched, and nothing can restore the call later.
                // The Session refuses a return and ends if somebody is lost.
                self.tell_session(sid.as_str(), &record, Report::Applied);
                return Err(error);
            }
        };
        {
            let mut audiences = self
                .consultation_audiences
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            let agent = origin.request().connection_id.as_deref();
            for earlier in audiences.values_mut() {
                earlier.told.take_if(|told| told.concerns(agent));
            }
            audiences.insert(
                origin.record_id().into(),
                AppliedAudience {
                    session: sid.as_str().into(),
                    handle: handle.clone(),
                    receipt: receipt.clone(),
                    ended: None,
                    told: None,
                    original_receivers,
                    retirements,
                    heard: false,
                    session_owner,
                    confirmation_carried: false,
                },
            );
        }
        // Core has switched. A failed record cannot undo that. The Session may
        // answer at once that somebody was lost, so what a restore needs is
        // kept first.
        #[cfg(feature = "test-support")]
        let pending = if self.media.switch_faults.untold() {
            None
        } else {
            self.media.hold_report_for_test(&record, false, || {
                self.tell_session(sid.as_str(), &record, Report::Applied);
            })
        };
        #[cfg(not(feature = "test-support"))]
        self.tell_session(sid.as_str(), &record, Report::Applied);

        // The sealed Core commit pins the exact unchanged native ports. This
        // carries confirmation; it is not another negotiation/readiness claim.
        let carry_failed =
            !self.carry_audio_audience_commit(handle.audience().commit(), &invocation);
        if let Some(applied) = self
            .consultation_audiences
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get_mut(origin.record_id())
        {
            applied.confirmation_carried = !carry_failed;
        }
        drop(invocation);
        #[cfg(feature = "test-support")]
        if let Some(report) = pending {
            report.after_readers_drop(&self.stop).await;
        }
        self.settle_consultation(origin.record_id()).await
    }
    /// Core changed nothing for this attempt. The caller is heard again and the
    /// consultant's leg ends with the original.
    async fn settle_unchanged_consultation(
        &self,
        attempt: connect_store::NativeConsultationAttempt,
    ) -> Result<()> {
        let attempt = Arc::new(attempt);
        self.keep_recording(attempt.record_id(), || {
            let attempt = attempt.clone();
            move |store| store.record_native_consultation_not_applied(&attempt)
        })
        .await
    }
    async fn settle_consultation(self: &Arc<Self>, record: &str) -> Result<()> {
        let (session, receipt, receivers, carried, session_owner) = {
            let saved = self
                .consultation_audiences
                .lock()
                .map_err(|_| Error::storage())?;
            let a = saved.get(record).ok_or_else(Error::storage)?;
            (
                a.session.clone(),
                a.receipt.clone(),
                a.original_receivers.clone(),
                a.confirmation_carried,
                a.session_owner.clone(),
            )
        };
        // A recording retry never performs another Core call or reacquires an
        // obsolete command grant. Readers were dropped above.
        self.keep_recording(record, || {
            let proof = receipt.clone();
            move |store| store.record_native_consultation_applied(&proof)
        })
        .await?;
        self.media.keep_private_lineage(&receivers);
        if !carried {
            self.keep_recording(record, || {
                let proof = receipt.clone();
                move |store| {
                    store.record_native_consultation_interrupted(&proof, "native-confirmation-lost")
                }
            })
            .await?;
            self.complete_consultation(record, &receipt).await?;
            return Err(Error::new(
                "native-confirmation-lost",
                "Native route confirmation could not follow the actual audience commit",
            ));
        }
        // The pair's right to its audio comes from the switch recorded above.
        // It doesn't wait for a first sound. If the agent or the consultant is
        // gone, this refuses, and the Session gives the call back.
        // A handoff sent from here on waits until the Session owner has the
        // call, or is known not to get it.
        let mut installing = session_owner.as_deref().and_then(|owner| owner.begin());
        let renewed = self.renew_private_routes(record, installing.as_mut()).await;
        // The switch is what was asked for. Silence, or a loss right after it,
        // doesn't make it undone.
        self.complete_consultation(record, &receipt).await?;
        // The Session owner keeps the revision it finds, and the completion has
        // just moved the Session to the one the agent now reads. So it gets the
        // call only afterwards, or it would refuse the agent's handoff.
        if let (Ok(()), Some(owner), Some(installing)) = (renewed, &session_owner, installing) {
            let _logged = self
                .give_to_session_owner(&session, record, owner, installing)
                .await;
        }
        self.listen_for_private_sound(record);
        Ok(())
    }
    async fn complete_consultation(
        &self,
        record: &str,
        receipt: &Arc<connect_store::NativeConsultationApplied>,
    ) -> Result<()> {
        let completed = self
            .keep_recording(record, || {
                let proof = receipt.clone();
                move |store| store.complete_native_consultation(&proof)
            })
            .await;
        let Err(refused) = completed else {
            return Ok(());
        };
        if self.stop.is_cancelled() {
            return Err(refused);
        }
        tracing::debug!(target:"connect_service::canonical_consultation",original=%record,code=%refused.code,"The completion was refused; the recorded switch completes the consultation");
        self.keep_recording(record, || {
            let proof = receipt.clone();
            move |store| store.settle_switched_consultation(&proof)
        })
        .await
        .map(drop)
    }

    /// Record once that the consultant was heard after the switch. A handoff to
    /// them needs that. Silence is no failure, so this waits as long as this
    /// private audience lasts. After the agent's move to another device it is
    /// called again for the audience that followed.
    pub(crate) fn listen_for_private_sound(self: &Arc<Self>, record: &str) {
        let (session, handle, receipt) = {
            let audiences = self
                .consultation_audiences
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            let Some(a) = audiences.get(record).filter(|a| !a.heard) else {
                return;
            };
            (
                SessionId::from_string(a.session.clone()),
                a.handle.clone(),
                a.receipt.clone(),
            )
        };
        // The wait can last as long as the call, so it must not keep the runtime.
        let (core, stop) = (self.core.clone(), self.stop.child_token());
        let runtime = Arc::downgrade(self);
        let record = record.to_owned();
        let work = async move {
            use rvoip_core::staged_streams::consultation::PrivateConsultationMediaOutcome as Media;
            let heard = core
                .wait_private_consultation_audio(
                    &session,
                    &handle,
                    tokio::time::Instant::now() + UNTIL_ENDED,
                    stop,
                )
                .await;
            // Any other answer means that this audience is over. Whoever ended
            // it has recorded that.
            if !matches!(heard, Ok(Media::DecodedAudioObserved)) {
                return;
            }
            let Some(runtime) = runtime.upgrade() else {
                return;
            };
            let recorded = runtime
                .keep_recording(&record, || {
                    let proof = receipt.clone();
                    move |store| store.record_native_consultation_decoded(&proof)
                })
                .await;
            match recorded {
                Ok(()) => {
                    if let Some(a) = runtime
                        .consultation_audiences
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .get_mut(&record)
                    {
                        a.heard = true;
                    }
                }
                Err(error) => {
                    tracing::warn!(target: "connect_service::canonical_consultation",
                        original = %record, code = %error.code,
                        "The first private sound can't be recorded")
                }
            }
        };
        if let Ok(mut running) = self.work.lock() {
            running.spawn(work);
        }
    }

    /// Renew the pair's private routes. They need the recorded switch, and
    /// not the customer.
    async fn renew_private_routes(
        &self,
        record: &str,
        mut installing: Option<&mut session_owner::Installing<'_>>,
    ) -> Result<()> {
        retry_metadata(&self.media.store, &self.stop, || {
            let media = self.media.clone();
            let record = record.to_owned();
            store_call(move || media.promote_active_private_routes(&record))
        })
        .await
        .inspect_err(|error| {
            if let Some(attempt) = installing.as_mut() {
                attempt.failed_after_switch(error);
            }
            tracing::debug!(target: "connect_service::canonical_consultation",
                original = %record, phase = "promote-switched-rtp", code = %error.code,
                "Could not renew the consultation's private RTP routes");
        })
    }

    /// Give the call to its Session owner, once the consultation is completed.
    async fn give_to_session_owner(
        &self,
        session: &str,
        record: &str,
        enrollment: &session_owner::Enrollment,
        mut installing: session_owner::Installing<'_>,
    ) -> Result<()> {
        retry_metadata(&self.media.store, &self.stop, || {
            self.install_consultation_owner(session, record, enrollment)
        })
        .await
        .inspect_err(|error| {
            installing.failed_after_switch(error);
            tracing::debug!(target: "connect_service::canonical_consultation",
                original = %record, phase = "install-session-owner", code = %error.code,
                "Could not transfer the native consultation to its Session owner");
        })?;
        installing.finish();
        Ok(())
    }
}
/// What Core reports about one change of who hears whom.
pub(super) fn outcome_record(
    outcome: &rvoip_core::staged_streams::audience::AudioAudienceOutcome,
) -> serde_json::Value {
    serde_json::json!({"operation_id":outcome.operation_id,"audience_revision":outcome.audience_revision,"receiver_revisions":outcome.receiver_revisions.iter().map(|(k,v)|(k.as_str().to_owned(),*v)).collect::<BTreeMap<_,_>>(),"restored":outcome.restored,"departed_connections":outcome.departed_connections.iter().map(|c|c.as_str()).collect::<Vec<_>>(),"participant_handoff":null,"participant_replacement":null})
}
pub(super) fn descriptor(
    plan: &rvoip_core::staged_streams::audience::AudioAudiencePlan,
) -> Result<serde_json::Value> {
    let request = plan.request();
    let receivers = request
        .receivers
        .iter()
        .map(|(id, sources)| {
            let sources = sources
                .iter()
                .map(|s| match s {
                    AudioSubscription::Connection(id) => Ok(id.as_str()),
                    _ => Err(Error::forbidden()),
                })
                .collect::<Result<Vec<_>>>()?;
            Ok((id.as_str().to_owned(), sources))
        })
        .collect::<Result<BTreeMap<_, _>>>()?;
    Ok(
        serde_json::json!({"operation_id":request.operation_id,"audience_revision":request.expected_revision,"private_connections":request.private_connections.iter().map(|c|c.as_str()).collect::<Vec<_>>(),"receivers":receivers,"activate_muted":request.activate_muted.as_ref().map(|c|c.as_str()),"expected_receiver_revisions":plan.expected_receiver_revisions().iter().map(|(id,r)|(id.as_str().to_owned(),*r)).collect::<BTreeMap<_,_>>()}),
    )
}

#[cfg_attr(feature = "test-support", track_caller)]
pub(super) fn store_call<T: Send + 'static>(
    f: impl FnOnce() -> Result<T> + Send + 'static,
) -> impl std::future::Future<Output = Result<T>> + Send {
    // Test-only SQL accounting by call site; the call itself is unchanged.
    #[cfg(feature = "test-support")]
    let f = {
        use connect_store::native_handoff_pilot_for_test::{line_scope, scope};
        let caller = line_scope(std::panic::Location::caller());
        move || scope(caller, f)
    };
    async move {
        crate::Service::spawn_application_worker(crate::runtime_retention::Kind::ControlStore, f)
            .await
            .map_err(|_| Error::storage())?
    }
}

/// Run one attempt's blocking Store work inside its release capture.
pub(super) fn in_scope<T>(scope: Option<connect_store::ReleaseScope>, f: impl FnOnce() -> T) -> T {
    match scope {
        Some(scope) => scope.enter(f),
        None => f(),
    }
}

/// Sample before looking at readiness. An attempt run through `turn`,
/// `turn_sync` or inside `release_scope` captures the Store release
/// generation first and counts its own guard releases, so contention parks
/// until another holder releases, including a release between the busy
/// refusal and the park. A refusal by none of the Store's own locks (SQLite
/// busy has no in-process release signal), or an untracked attempt, keeps one
/// fresh lookup first and then waits for a new event or a guard release.
pub(super) enum MovementWait<'a> {
    Store {
        store: &'a connect_store::Store,
        cursor: Option<connect_store::NativeWorkCursor>,
        rechecked: bool,
        refused: rvoip_core::staged_streams::metadata_release::Refused,
        release: Option<connect_store::ReleaseScope>,
        /// The scopes of the last two attempts. What a refused writer asked
        /// of audio readers lives in its scope and must stay asked until the
        /// next attempt has ended. Nothing else is kept alive by them.
        asked: [Option<Asked>; 2],
    },
    #[cfg(test)]
    Inject(bool),
}
/// One attempt's scope, kept for what its refused writer asked of audio
/// readers. Says how long they stayed asked when the request ends.
pub(super) struct Asked {
    scope: connect_store::ReleaseScope,
    since: tokio::time::Instant,
}
impl Asked {
    fn new(scope: connect_store::ReleaseScope) -> Self {
        Self {
            scope,
            since: tokio::time::Instant::now(),
        }
    }
}
impl Drop for Asked {
    fn drop(&mut self) {
        if self.scope.asking() {
            tracing::debug!(
                asked_us = self.since.elapsed().as_micros() as u64,
                "Audio readers were asked to let go until the waiting writer's next try ended"
            );
        }
    }
}
impl<'a> MovementWait<'a> {
    pub(super) fn new(store: &'a connect_store::Store) -> Self {
        Self::Store {
            store,
            cursor: None,
            rechecked: false,
            refused: Default::default(),
            release: None,
            asked: Default::default(),
        }
    }
    /// Capture immediately before one attempt. Run each part of the attempt
    /// that touches the Store, on any thread, inside the returned scope.
    pub(super) fn release_scope(&mut self) -> Option<connect_store::ReleaseScope> {
        match self {
            Self::Store {
                store,
                release,
                asked,
                ..
            } => {
                let scope = store.release_scope();
                *release = Some(scope.clone());
                // The attempt before the last one is over for good.
                *asked = [asked[1].take(), Some(Asked::new(scope.clone()))];
                Some(scope)
            }
            #[cfg(test)]
            Self::Inject(_) => None,
        }
    }
    /// The attempt taken with `release_scope` has ended, so what the attempt
    /// before it asked of audio readers is withdrawn, except what this
    /// attempt did not get to ask for itself (`Store::keep_asked`).
    fn attempt_ended(&mut self) {
        match self {
            Self::Store { store, asked, .. } => {
                if let [Some(earlier), Some(ended)] = &*asked {
                    store.keep_asked(&ended.scope, &earlier.scope);
                }
                asked[0] = None
            }
            #[cfg(test)]
            Self::Inject(_) => (),
        }
    }
    /// Wait for the refusal of this attempt, whose scope was taken elsewhere.
    pub(super) fn refused_in(&mut self, scope: connect_store::ReleaseScope) {
        match self {
            Self::Store { release, .. } => *release = Some(scope),
            #[cfg(test)]
            Self::Inject(_) => (),
        }
    }
    pub(super) fn arm(&mut self) -> Result<()> {
        match self {
            Self::Store { store, cursor, .. } => {
                if let Some(c) = cursor {
                    c.begin_scan()
                } else {
                    *cursor = Some(store.movement_cursor()?)
                }
            }
            #[cfg(test)]
            Self::Inject(_) => (),
        }
        Ok(())
    }
    /// Record only locks refused by this turn. A release before the future
    /// yields remains visible through the lock's generation.
    pub(super) fn turn_sync<T>(&mut self, call: impl FnOnce() -> T) -> T {
        let scope = self.release_scope();
        let record = || rvoip_core::staged_streams::metadata_release::recording(call);
        let (value, held) = match scope {
            Some(scope) => scope.enter(record),
            None => record(),
        };
        match self {
            Self::Store { refused, .. } => *refused = held,
            #[cfg(test)]
            Self::Inject(_) => (),
        }
        self.attempt_ended();
        value
    }
    pub(super) async fn turn<F: std::future::Future>(&mut self, call: F) -> F::Output {
        let record = rvoip_core::staged_streams::metadata_release::recording_async(call);
        let (value, held) = match self.release_scope() {
            Some(scope) => scope.scoped(record).await,
            None => record.await,
        };
        match self {
            Self::Store { refused, .. } => *refused = held,
            #[cfg(test)]
            Self::Inject(_) => (),
        }
        self.attempt_ended();
        value
    }
    pub(super) async fn changed(&mut self, contention: bool) {
        match self {
            Self::Store {
                store,
                cursor,
                rechecked,
                refused,
                release,
                ..
            } => {
                // One capture serves exactly one attempt. It is used only when
                // a Store lock refused that attempt: such an attempt holds no
                // guard, while an admitted read dropped after its turn would
                // otherwise count as another holder's release and spin.
                let release = release.take().filter(|scope| scope.refused());
                if !refused.is_empty() {
                    std::mem::take(refused).released().await;
                    *rechecked = false;
                    return;
                }
                let Some(changes) = cursor.as_mut() else {
                    return std::future::pending().await;
                };
                if !contention {
                    changes.changed().await;
                    return;
                }
                if let Some(scope) = release {
                    // The attempt has returned and dropped its guards. Arm
                    // now; a release by another holder since the capture,
                    // including one after the busy refusal, resolves at once.
                    let released = scope.busy();
                    *rechecked = false;
                    tokio::select! {_=changes.changed()=>(),_=released=>()}
                    return;
                }
                if !*rechecked {
                    *rechecked = true;
                    tokio::task::yield_now().await;
                    return;
                }
                tokio::select! {_=changes.changed()=>(),_=store.movement_released()=>()}
                *rechecked = false;
            }
            #[cfg(test)]
            Self::Inject(immediate) => {
                if !*immediate {
                    std::future::pending().await
                } else {
                    tokio::task::yield_now().await
                }
            }
        }
    }
}

fn preflight_timeout() -> Error {
    Error::new(
        "preflight-timeout",
        "The consultation scene could not be confirmed in time",
    )
}
/// Someone joined or left while the scene was read. Read it again.
fn scene_moved(error: Error) -> Error {
    if error.code == "authority-unavailable" {
        Error::new("authority-busy", &error.message)
    } else {
        error
    }
}
/// What the issuer reads on a consultation that never started. A wait that ran
/// out is one public reason, whichever reader was busy last.
fn refusal_code(error: &Error) -> String {
    match error.code.as_str() {
        "authority-busy" | "storage-unavailable" => preflight_timeout().code,
        code => code.to_owned(),
    }
}

// Only pre-submission planning or idempotent refusal recording belongs here.
// Begin and Core submission must never be wrapped in this retry helper.
pub(super) async fn retry_metadata<T, F, Fut>(
    store: &connect_store::Store,
    stop: &tokio_util::sync::CancellationToken,
    mut call: F,
) -> Result<T>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T>>,
{
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let mut events = MovementWait::new(store);
    loop {
        events.arm()?;
        if stop.is_cancelled() {
            return Err(Error::forbidden());
        }
        match events.turn(call()).await {
            Ok(value) => return Ok(value),
            Err(error)
                if matches!(
                    error.code.as_str(),
                    "authority-busy" | "storage-unavailable"
                ) && tokio::time::Instant::now() < deadline =>
            {
                tokio::select! {biased; _=stop.cancelled()=>return Err(Error::forbidden()),_=tokio::time::sleep_until(deadline)=>return Err(error),_=events.changed(true)=>{}}
            }
            Err(error) => return Err(error),
        }
    }
}

/// Why one ask for the private audience did not switch it.
pub(super) enum NotSwitched {
    /// Core answered. Nothing changed.
    Core(ParticipantControlError),
    /// The fresh read or its seal was refused. Core was not asked.
    Store(Error),
}
impl NotSwitched {
    /// A lock was in use for a moment: one that Core only tries, or one of
    /// the Store. That is no refusal of the people.
    fn in_use(&self) -> bool {
        match self {
            Self::Core(error) => crate::canonical_runtime::audience_switch_busy(error),
            Self::Store(error) => error.code == "authority-busy",
        }
    }
    /// What the caller is told. A lock that stayed in use until the wait
    /// ended is told as it is: not done in time, or busy when the wait was
    /// ended early. A refusal of the Store keeps its own code.
    fn told(self, until: tokio::time::Instant) -> Error {
        if self.in_use() {
            if tokio::time::Instant::now() >= until {
                return preflight_timeout();
            }
            return Error::new("authority-busy", "The media core was busy");
        }
        match self {
            Self::Core(error) => denied(error),
            Self::Store(error) => error,
        }
    }
}

/// The consultations that wait to switch, by their record. A cancel of such
/// a consultation is kept in the record until Core has answered, so the
/// record alone would not end the wait.
#[derive(Default)]
pub(crate) struct SwitchWaits(
    std::sync::Mutex<BTreeMap<String, tokio_util::sync::CancellationToken>>,
);

impl SwitchWaits {
    fn waiting(&self, record: &str, wanted: tokio_util::sync::CancellationToken) -> Waiting<'_> {
        if let Ok(mut waits) = self.0.lock() {
            waits.insert(record.to_owned(), wanted);
        }
        Waiting(self, record.to_owned())
    }
    /// The journal recorded a cancel for this consultation.
    pub(crate) fn cancel_asked(&self, record: &str) {
        if let Some(wanted) = self
            .0
            .lock()
            .ok()
            .and_then(|waits| waits.get(record).cloned())
        {
            wanted.cancel();
        }
    }
}

/// One waiting consultation, known for as long as this lives.
struct Waiting<'a>(&'a SwitchWaits, String);

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        if let Ok(mut waits) = self.0 .0.lock() {
            waits.remove(&self.1);
        }
    }
}

/// One switch of Core, asked again while a lock is in use. `switch` takes
/// what it needs from the Store, asks Core once and lets everything go again
/// before it answers, so nothing is held while this waits. Core changes
/// nothing before its one publication, so an answer that `in_use` accepts
/// has done nothing, and the lock that refused is recorded in this turn.
/// Wait for its release and ask again. Every other answer is final.
/// `may_switch` is asked again after each wait: the people can have changed
/// meanwhile. `until`, `stop` and a Session that no longer agrees end the
/// wait with the last answer.
pub(super) async fn switch_when_free<T, E, F, Fut>(
    mut events: MovementWait<'_>,
    stop: &tokio_util::sync::CancellationToken,
    until: tokio::time::Instant,
    mut may_switch: impl FnMut() -> bool,
    in_use: impl Fn(&E) -> bool,
    mut switch: F,
) -> std::result::Result<T, E>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = std::result::Result<T, E>>,
{
    loop {
        // Without a view of the Store's changes there is nothing to wait
        // for, and the answer stands as it comes.
        let armed = events.arm().is_ok();
        let answer = events.turn(switch()).await;
        if !answer.as_ref().is_err_and(&in_use) || !armed || stop.is_cancelled() {
            return answer;
        }
        tokio::select! {
            biased;
            _ = stop.cancelled() => return answer,
            _ = tokio::time::sleep_until(until) => return answer,
            _ = events.changed(true) => {}
        }
        if !may_switch() {
            return answer;
        }
    }
}

/// Repeat a read that others already wait for until it is answered or refused.
/// Slow storage is neither. A busy lock waits for its holder. A failed read
/// names no holder, so it repeats once and then waits for a commit, which
/// shows that storage works again. Two failing readers cannot wake each other.
/// Neither may ever come, so `until` ends the wait with the last failure.
pub(super) async fn answered<T, F, Fut>(
    store: &connect_store::Store,
    stop: &tokio_util::sync::CancellationToken,
    until: tokio::time::Instant,
    mut read: F,
) -> Result<T>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T>>,
{
    let mut events = MovementWait::new(store);
    let mut repeated = false;
    loop {
        events.arm()?;
        let error = match events.turn(read()).await {
            Ok(value) => return Ok(value),
            Err(error) => error,
        };
        if stop.is_cancelled() || tokio::time::Instant::now() >= until {
            return Err(error);
        }
        let contention = error.code == "authority-busy";
        if !contention {
            if error.code != "storage-unavailable" {
                return Err(error);
            }
            if !std::mem::replace(&mut repeated, true) {
                tokio::task::yield_now().await;
                continue;
            }
        }
        tokio::select! {
            biased;
            _ = stop.cancelled() => return Err(error),
            _ = tokio::time::sleep_until(until) => return Err(error),
            _ = events.changed(contention) => {}
        }
    }
}

impl crate::Service {
    /// Server-owned provider composition over this runtime's actual native scene.
    /// Both named credentials are independently checked by the Store. This is
    /// not a wire command, a model tool, or an unsigned physical invitation.
    pub fn prepare_private_provider_context(
        &self,
        credential: &str,
        command: TransitionCommand,
        context_credential: &str,
        endpoint: &str,
    ) -> Result<connect_store::PrivateProviderContext> {
        let runtime = self
            .canonical_runtime
            .get()
            .ok_or_else(|| Error::new("not-ready", "Canonical native runtime is not installed"))?;
        let origin = self.store.native_consultation_origin(credential, command)?;
        let (read, _, _) = runtime.plan_consultation(&origin)?.ok_or_else(|| {
            Error::new("not-ready", "Fresh private native candidate is not ready")
        })?;
        self.store
            .prepare_private_provider_context(read, context_credential, endpoint)
    }
}

impl crate::Service {
    /// Scheduling after captured provider initialization; current origin and
    /// native custody still decide whether any audience action may begin.
    pub fn resume_private_consultation(
        &self,
        credential: &str,
        command: TransitionCommand,
    ) -> Result<()> {
        let runtime = self.canonical_runtime.get().ok_or_else(Error::forbidden)?;
        let origin = self
            .store
            .native_consultation_origin(credential, command.clone())?;
        runtime.queue_consultation(credential.into(), command, origin.record_id().into());
        Ok(())
    }
}
