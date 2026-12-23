//! Actual managed SIP receive custody. Queues contain no permission readers.
use crate::{
    canonical_native_dtmf::{wait, Flight, Listener, Touch},
    canonical_runtime::Runtime,
    canonical_sip_signal::SipLeg,
};
use connect_protocol::{
    native_dtmf::SubmissionDisposition as D,
    received_dtmf::{RtpObservation, SourceKind, SourceObservation},
    Error, Result,
};
use connect_store::{
    NativeDtmfRecipient, ReceivedDtmfPreparation, ReceivedDtmfRead, ReceivedDtmfTarget,
};
use rvoip_core::{
    dtmf::*,
    ids::ConnectionId,
    orchestrator::participant_control::ParticipantControlError,
    staged_streams::{metadata_release, MediaActivation, MediaOwner, StreamControlError},
};
use rvoip_uctp::v2::{Envelope, Scope};
use std::{
    collections::BTreeMap,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

/// Only look up metadata for the already sealed observation. Core reports
/// both lost readiness and a contended try-lock as NotReady. Only the
/// latter records the exact release event that permits another lookup.
/// The physical route, attempt append and write are outside this loop.
async fn metadata<T>(
    stop: &CancellationToken,
    physical: &CancellationToken,
    deadline: Instant,
    mut lookup: impl FnMut() -> std::result::Result<T, DtmfWriteError>,
) -> std::result::Result<T, DtmfWriteError> {
    loop {
        if stop.is_cancelled() || physical.is_cancelled() {
            return Err(DtmfWriteError::Refused);
        }
        if Instant::now() >= deadline {
            return Err(DtmfWriteError::DeadlineBeforeWrite);
        }
        let (result, refused) = metadata_release::recording(&mut lookup);
        if !matches!(result, Err(DtmfWriteError::NotReady)) || refused.is_empty() {
            return result;
        }
        tokio::select! {
            biased;
            _ = stop.cancelled() => return Err(DtmfWriteError::Refused),
            _ = physical.cancelled() => return Err(DtmfWriteError::Refused),
            _ = tokio::time::sleep_until(deadline) => return Err(DtmfWriteError::DeadlineBeforeWrite),
            _ = refused.released() => {}
        }
    }
}

fn observation(observed: &ReceivedDtmfObservation) -> Result<SourceObservation> {
    let input = observed.input();
    let kind = match input.kind() {
        DtmfSourceKind::SipInfo => SourceKind::SipInfo,
        DtmfSourceKind::SipRfc4733 => SourceKind::SipRfc4733,
        _ => return Err(Error::forbidden()),
    };
    let o = SourceObservation {
        kind,
        observation_id: input.observation_id().into(),
        received_at: input.received_at(),
        digits: input.digits().into(),
        duration_ms: input.duration_ms(),
        rtp: input.rtp().map(|r| RtpObservation {
            ssrc: r.ssrc,
            payload_type: r.payload_type,
            clock_rate_hz: r.clock_rate_hz,
            rtp_timestamp: r.rtp_timestamp,
            extended_timestamp: r.extended_timestamp,
            last_segment_timestamp: r.last_segment_timestamp,
            duration_samples: r.duration_samples,
            event: r.event,
            start_observed: r.start_observed,
        }),
    };
    o.validate()?;
    Ok(o)
}
impl Runtime {
    pub(crate) fn enqueue_received_dtmf(
        self: &Arc<Self>,
        leg: SipLeg,
        observed: ReceivedDtmfObservation,
    ) -> Result<()> {
        let source = leg.origin().map_err(|_| Error::forbidden())?;
        if observed.disclosure().is_none()
            || observed.source().connection()
                != &leg.connection().map_err(|_| Error::forbidden())?
            || observed.source().session().as_str() != source.session_id()
            || observed.source().conversation().as_str() != source.conversation_id()
            || observed.source().participant().as_str() != source.participant_id()
        {
            return Err(Error::forbidden());
        }
        let facts = observation(&observed)?;
        // Capture original installed registrations before queuing or metadata
        // waits. The sealed Core disclosure independently closes late audiences.
        let listeners = self
            .dtmf_listeners
            .candidates(source.session_id())
            .map_err(|_| Error::storage())?
            .into_iter()
            .filter(|v| {
                v.registration.current()
                    && !v.physical.is_cancelled()
                    && v.entry.origin.session_id() == source.session_id()
                    && v.entry.origin.conversation_id() == source.conversation_id()
            })
            .map(|v| (v.id.clone(), v))
            .collect::<BTreeMap<_, _>>();
        let mut work = self.work.lock().map_err(|_| Error::storage())?;
        self.reap_control_work(&mut work);
        if self.stop.is_cancelled()
            || leg.cancelled()
            || work.len() >= self.media.store.limits().connections.saturating_mul(2)
        {
            return Err(Error::new(
                "busy",
                "Received signal workers are at capacity",
            ));
        }
        let runtime = self.clone();
        work.spawn(async move {
            if let Err(error) = runtime.received_dtmf_worker(leg, observed, facts, listeners).await {
                tracing::debug!(code=%error.code, "Received DTMF remains unsubmitted or awaits journal recovery");
            }
        });
        Ok(())
    }
    async fn received_dtmf_worker(
        self: Arc<Self>,
        leg: SipLeg,
        observed: ReceivedDtmfObservation,
        facts: SourceObservation,
        listeners: BTreeMap<String, Arc<Listener>>,
    ) -> Result<()> {
        let source = leg.origin().map_err(|_| Error::forbidden())?;
        let deadline = Instant::now() + Duration::from_secs(2);
        // Kept across the tries. It asks audio to let go until one succeeds.
        let mut wake = connect_store::NativeRecoveryWait::default();
        let batch = loop {
            if self.stop.is_cancelled() || leg.cancelled() || Instant::now() >= deadline {
                return Err(Error::forbidden());
            }
            let candidates = listeners
                .values()
                .map(|v| NativeDtmfRecipient {
                    origin: v.entry.origin.clone(),
                    registration_id: v.id.clone(),
                })
                .collect();
            let store = self.media.store.clone();
            let input = facts.clone();
            let phone = source.clone();
            let result;
            (result, wake) = tokio::task::spawn_blocking(move || {
                let result =
                    store.prepare_received_dtmf_waiting(phone, input, candidates, &mut wake);
                (result, wake)
            })
            .await
            .map_err(|_| Error::storage())?;
            match result {
                Ok(ReceivedDtmfPreparation::New(batch)) => break batch,
                Ok(ReceivedDtmfPreparation::NoAudience | ReceivedDtmfPreparation::Replay(_)) => {
                    return Ok(())
                }
                Err(e) if e.code == "authority-busy" => {
                    if !wait::released(&mut wake, &self.stop, deadline).await {
                        return Err(e);
                    }
                }
                Err(e) => return Err(e),
            }
        };
        drop(wake);
        let mut jobs = tokio::task::JoinSet::new();
        let mut recorded = true;
        for target in batch.targets() {
            if jobs.len() == rvoip_core::orchestrator::dtmf_routing::MAX_ACTIVE_DTMF_SEQUENCES {
                recorded &= matches!(jobs.join_next().await, Some(Ok(true)));
            }
            let listener = listeners
                .get(target.registration_id())
                .ok_or_else(Error::forbidden)?
                .clone();
            jobs.spawn(self.clone().deliver_received_dtmf(
                leg.clone(),
                observed.clone(),
                target.clone(),
                listener,
            ));
        }
        while let Some(result) = jobs.join_next().await {
            recorded &= matches!(result, Ok(true));
        }
        if !recorded {
            return Err(Error::new(
                "reconciliation-required",
                "Received signal outcomes await runtime recovery",
            ));
        }
        wait::record(&self.stop, batch.expires_at(), |wake| {
            self.media.store.finish_received_dtmf_waiting(&batch, wake)
        })
        .await
        .map(|_| ())
    }
    async fn deliver_received_dtmf(
        self: Arc<Self>,
        leg: SipLeg,
        observed: ReceivedDtmfObservation,
        target: ReceivedDtmfTarget,
        listener: Arc<Listener>,
    ) -> bool {
        let deadline =
            wait::expiry(target.expires_at()).min(Instant::now() + Duration::from_secs(2));
        let policy = Arc::new(Policy {
            runtime: Arc::downgrade(&self).into(),
            deadline,
            leg: leg.clone(),
            target: target.clone(),
            listener,
            observed: observed.clone(),
            flight: Arc::new(Flight::default()),
            touched: Arc::new(AtomicBool::new(false)),
        });
        let cancel = self.stop.child_token();
        let result = async {
            if !target.observation().forwardable() {
                return Err(DtmfWriteError::Refused);
            }
            if self.stop.is_cancelled() || leg.cancelled() || Instant::now() >= deadline {
                return Err(DtmfWriteError::Refused);
            }
            let method = match target.observation().kind {
                SourceKind::SipInfo => DtmfMethod::Info,
                SourceKind::SipRfc4733 => DtmfMethod::Rfc4733,
            };
            let route = metadata(&cancel, &policy.listener.physical, deadline, || {
                if policy.stopped(&self) {
                    return Err(DtmfWriteError::Refused);
                }
                observed.prepare_route(
                    &self.core,
                    ConnectionId::from_string(target.origin().runtime_connection_id()),
                    target.operation_id().into(),
                    method,
                )
            })
            .await?;
            self.core
                .route_dtmf(&route, policy.clone(), cancel.clone(), deadline)
                .await
        }
        .await;
        cancel.cancel();
        policy.flight.close();
        policy.flight.stopped().await;
        let disposition = match result {
            Ok(()) => D::LocalSubmitted,
            Err(DtmfWriteError::OutcomeUnknown) => D::OutcomeUnknown,
            Err(_) if policy.touched.load(Ordering::Acquire) => D::OutcomeUnknown,
            Err(_) => D::NotStarted,
        };
        crate::canonical_native_dtmf::settle(move |wake| {
            self.media
                .store
                .try_record_received_dtmf_outcome_waiting(&target, disposition, wake)
        })
        .await
    }
}
struct Policy {
    deadline: Instant,
    runtime: crate::back_reference::BackRef<Runtime>,
    leg: SipLeg,
    target: ReceivedDtmfTarget,
    listener: Arc<Listener>,
    observed: ReceivedDtmfObservation,
    flight: Arc<Flight>,
    touched: Arc<AtomicBool>,
}
struct Lease {
    read: Option<Arc<ReceivedDtmfRead>>,
    _owner: MediaOwner,
    flight: Arc<Flight>,
}
impl Drop for Lease {
    fn drop(&mut self) {
        drop(self.read.take());
        self.flight
            .state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .1 -= 1;
        self.flight.changed.notify_waiters();
    }
}
impl Policy {
    fn stopped(&self, runtime: &Runtime) -> bool {
        self.flight.state.lock().map_or(true, |s| s.0)
            || Instant::now() >= self.deadline
            || runtime.stop.is_cancelled()
            || self.leg.cancelled()
            || self.listener.physical.is_cancelled()
            || !self.listener.registration.current()
    }
}
impl Policy {
    fn acquire_native_body<'a>(
        &'a self,
        route: &'a DtmfRouteScope<'a>,
        native: &'a DtmfNativeWriteScope<'a>,
    ) -> crate::back_reference::Work<'a, std::result::Result<DtmfWriteLease, DtmfWriteError>> {
        Box::pin(async move {
            let runtime = self.runtime.upgrade().ok_or(DtmfWriteError::Refused)?;
            let source = self.target.source();
            let recipient = self.target.origin();
            let actual = native.recipient;
            let facts = self.target.observation();
            let method = match facts.kind {
                SourceKind::SipInfo => DtmfMethod::Info,
                SourceKind::SipRfc4733 => DtmfMethod::Rfc4733,
            };
            if self.stopped(&runtime)
                || !self.leg.matches(source)
                || !Arc::ptr_eq(&self.listener.entry.origin, recipient)
                || route.source.connection() != &self.leg.connection()?
                || route.source.session().as_str() != source.session_id()
                || route.source.conversation().as_str() != source.conversation_id()
                || route.source.participant().as_str() != source.participant_id()
                || route.recipient.connection().as_str() != recipient.runtime_connection_id()
                || route.recipient.session().as_str() != recipient.session_id()
                || route.recipient.conversation().as_str() != recipient.conversation_id()
                || route.recipient.participant().as_str() != recipient.participant_id()
                || route.intent != native.intent
                || route.observation != native.observation
                || route.intent.operation_id() != self.target.operation_id()
                || route.intent.digits() != facts.digits
                || route.intent.duration_ms() != facts.duration_ms
                || route.intent.method() != method
                || route.observation.kind().as_str() != facts.kind.as_str()
                || route.observation.observation_id() != Some(facts.observation_id.as_str())
                || route.observation.received_at() != facts.received_at
                || actual.connection.as_str() != recipient.runtime_connection_id()
                || actual.session.as_str() != recipient.session_id()
                || actual.conversation.as_str() != recipient.conversation_id()
                || actual.participant.as_str() != recipient.participant_id()
                || actual.membership_epoch != recipient.membership_epoch()
                || actual.wire_connection != recipient.connection_id()
                || actual.wire_session != recipient.session_id()
                || actual.wire_conversation != recipient.conversation_id()
                || !rvoip_core::staged_streams::reliable_data::same_credential(
                    &actual.principal,
                    &self.listener.entry.principal,
                )
            {
                return Err(DtmfWriteError::Refused);
            }
            let frame =
                Envelope::parse(native.wire_envelope).map_err(|_| DtmfWriteError::Refused)?;
            if frame.kind() != "dtmf.received"
                || frame.scope(Scope::Operation) != Some(self.target.operation_id())
                || frame.scope(Scope::Conversation) != Some(recipient.conversation_id())
                || frame.scope(Scope::Session) != Some(recipient.session_id())
                || frame.scope(Scope::Connection) != Some(recipient.connection_id())
                || frame.original()["payload"]["digits"] != facts.digits
                || frame.original()["payload"]["duration_ms"] != facts.duration_ms
                || frame.original()["payload"]["source"] != facts.kind.as_str()
                || frame.original()["payload"]["received_at"]
                    != serde_json::json!(facts.received_at)
            {
                return Err(DtmfWriteError::Refused);
            }
            let disclosure = self.observed.disclosure().ok_or(DtmfWriteError::Refused)?;
            let fence = metadata(
                &runtime.stop,
                &self.listener.physical,
                self.deadline,
                || {
                    if self.stopped(&runtime) {
                        return Err(DtmfWriteError::Refused);
                    }
                    runtime
                        .core
                        .received_native_dtmf_audience_fence(disclosure, actual)
                        .map_err(|error| match error {
                            ParticipantControlError::Media(
                                StreamControlError::NotReady | StreamControlError::MetadataBusy,
                            ) => DtmfWriteError::NotReady,
                            _ => DtmfWriteError::Refused,
                        })
                },
            )
            .await?;
            // The existing frame lease includes writer admission. A lock wake
            // must not restart it or extend the original route deadline.
            let mut deadline = self.deadline.min(
                Instant::now() + connect_store::session_signal::SignalReservation::FRAME_LEASE,
            );
            loop {
                if self.stopped(&runtime) {
                    return Err(DtmfWriteError::Refused);
                }
                let mut wake = connect_store::NativeRecoveryWait::default();
                let read = match runtime
                    .media
                    .store
                    .try_received_dtmf_read_waiting(&self.target, &mut wake)
                {
                    Ok(r) => r,
                    Err(e) if e.code == "authority-busy" => {
                        if !wait::released(&mut wake, &runtime.stop, deadline).await {
                            return Err(DtmfWriteError::Refused);
                        }
                        continue;
                    }
                    Err(_) => return Err(DtmfWriteError::Refused),
                };
                let view = read.pair().native().target();
                if actual.identity.as_str() != view.session.actor.identity_id
                    || actual.device.as_str() != view.device_id
                    || actual.endpoint.as_str() != view.connection.endpoint_id
                {
                    return Err(DtmfWriteError::Refused);
                }
                let owner = self
                    .listener
                    .entry
                    .owner(view, &actual.principal, false)
                    .map_err(|_| DtmfWriteError::Refused)?;
                let owner = self
                    .listener
                    .entry
                    .activation()
                    .map_err(|_| DtmfWriteError::Refused)?
                    .ok_or(DtmfWriteError::Refused)?
                    .current(owner)
                    .map_err(|_| DtmfWriteError::Refused)?;
                deadline = deadline.min(wait::expiry(read.expires_at()));

                if !read.current() {
                    return Err(DtmfWriteError::Refused);
                }
                let reservation = read.clone();
                let store = runtime.media.store.clone();
                let frame_id = frame.id().to_owned();
                let reserved = self
                    .flight
                    .reserve(
                        &mut wake,
                        deadline,
                        &runtime.stop,
                        &self.listener.physical,
                        Some(&self.leg),
                        move |wake, admission| {
                            store.try_start_received_dtmf_write_waiting(
                                &reservation,
                                &frame_id,
                                wake,
                                admission,
                            )
                        },
                    )
                    .await?;
                match reserved {
                    Ok(()) => (),
                    Err(e) if e.code == "authority-busy" => {
                        drop(owner);
                        drop(read);
                        if !wait::released(&mut wake, &runtime.stop, deadline).await {
                            return Err(DtmfWriteError::Refused);
                        }
                        continue;
                    }
                    Err(_) => return Err(DtmfWriteError::Refused),
                }
                let current = Arc::downgrade(&read);
                let stop = runtime.stop.clone();
                let leg = self.leg.clone();
                let physical = self.listener.physical.clone();
                return DtmfWriteLease::new(
                    Lease {
                        read: Some(read),
                        _owner: owner,
                        flight: self.flight.clone(),
                    },
                    deadline,
                    move || {
                        current.upgrade().is_some_and(|r| r.current())
                            && !stop.is_cancelled()
                            && !leg.cancelled()
                            && !physical.is_cancelled()
                    },
                )
                .with_fence(fence.clone())?
                .with_fence(Arc::new(Touch(self.touched.clone())));
            }
        })
    }
}
#[async_trait::async_trait]
impl DtmfRoutePolicy for Policy {
    async fn acquire_native(
        &self,
        route: &DtmfRouteScope<'_>,
        native: &DtmfNativeWriteScope<'_>,
    ) -> std::result::Result<DtmfWriteLease, DtmfWriteError> {
        self.acquire_native_body(route, native).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use metadata_release::ReleaseMutex;
    use std::{
        cell::Cell,
        future::Future,
        task::{Context, Waker},
    };

    #[tokio::test(start_paused = true)]
    async fn received_metadata_resumes_the_original_only_after_its_lock_releases() {
        let source = ReleaseMutex::new(());
        let unrelated = ReleaseMutex::new(());
        let stop = CancellationToken::new();
        let physical = CancellationToken::new();
        let held = source.lock().unwrap();
        let start = Instant::now();
        let attempts = Cell::new(0);
        let ready = metadata(&stop, &physical, start + Duration::from_secs(2), || {
            attempts.set(attempts.get() + 1);
            let _guard = source.try_lock().map_err(|_| DtmfWriteError::NotReady)?;
            Ok("original")
        });
        tokio::pin!(ready);
        let mut cx = Context::from_waker(Waker::noop());
        assert!(ready.as_mut().poll(&mut cx).is_pending());
        drop(unrelated.lock().unwrap());
        assert!(ready.as_mut().poll(&mut cx).is_pending());
        assert_eq!(attempts.get(), 1);
        drop(held);
        assert_eq!(ready.await, Ok("original"));
        assert_eq!(attempts.get(), 2);
        assert_eq!(Instant::now(), start);
    }

    #[tokio::test(start_paused = true)]
    async fn received_metadata_cannot_turn_refusal_or_uncertainty_into_a_retry() {
        let source = ReleaseMutex::new(());
        let stop = CancellationToken::new();
        let physical = CancellationToken::new();
        let start = Instant::now();
        let until = start + Duration::from_secs(2);
        for error in [
            DtmfWriteError::Refused,
            DtmfWriteError::OutcomeUnknown,
            DtmfWriteError::NotReady,
        ] {
            let held = source.lock().unwrap();
            let mut calls = 0;
            let answer = metadata(&stop, &physical, until, || {
                calls += 1;
                if error != DtmfWriteError::NotReady {
                    assert!(source.try_lock().is_err());
                }
                Err::<(), _>(error)
            })
            .await;
            drop(held);
            assert_eq!(answer, Err(error));
            assert_eq!(calls, 1);
            assert_eq!(Instant::now(), start);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn received_metadata_respects_retirement_and_the_original_deadline() {
        for expire in [false, true] {
            let source = ReleaseMutex::new(());
            let held = source.lock().unwrap();
            let stop = CancellationToken::new();
            let physical = CancellationToken::new();
            let until = Instant::now() + Duration::from_secs(2);
            let calls = Cell::new(0);
            let ready = metadata(&stop, &physical, until, || {
                calls.set(calls.get() + 1);
                source
                    .try_lock()
                    .map(drop)
                    .map_err(|_| DtmfWriteError::NotReady)
            });
            tokio::pin!(ready);
            assert!(ready
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending());
            if expire {
                assert_eq!(ready.await, Err(DtmfWriteError::DeadlineBeforeWrite));
                assert!(Instant::now() >= until);
            } else {
                physical.cancel();
                drop(held);
                assert_eq!(ready.await, Err(DtmfWriteError::Refused));
                assert!(Instant::now() < until);
            }
            assert_eq!(calls.get(), 1);
        }
    }
}
