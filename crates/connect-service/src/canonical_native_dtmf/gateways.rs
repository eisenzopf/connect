//! One frozen native-source SIP schedule; no queued permission readers.
use super::*;
use crate::canonical_sip_signal::SipLeg;
use connect_store::{NativeDtmfGatewayRead, NativeDtmfGatewayTarget};
type WriteResult<T> = std::result::Result<T, DtmfWriteError>;

struct Policy {
    deadline: Instant,
    runtime: crate::back_reference::BackRef<Runtime>,
    source: Arc<Connection>,
    leg: SipLeg,
    observed: NativeDtmfObservation,
    target: NativeDtmfGatewayTarget,
    attempt: String,
    flight: Arc<Flight>,
    touched: Arc<AtomicBool>,
}
struct Owner {
    read: Option<Arc<NativeDtmfGatewayRead>>,
    flight: Arc<Flight>,
}
impl Drop for Owner {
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
    fn scope(&self, route: &DtmfRouteScope<'_>, method: DtmfMethod) -> WriteResult<()> {
        let source = &self.source.origin;
        let phone = self.target.origin();
        if !self.leg.matches(phone)
            || self.leg.registration() != Some(self.target.registration_id())
            || self.leg.cancelled()
            || route.source.connection().as_str() != source.runtime_connection_id()
            || route.source.session().as_str() != source.session_id()
            || route.source.conversation().as_str() != source.conversation_id()
            || route.source.participant().as_str() != source.participant_id()
            || route.recipient.connection().as_str() != phone.runtime_connection_id()
            || route.recipient.session().as_str() != phone.session_id()
            || route.recipient.conversation().as_str() != phone.conversation_id()
            || route.recipient.participant().as_str() != phone.participant_id()
            || route.recipient.transport() != rvoip_core::Transport::Sip
            || route.intent.operation_id() != self.target.intent().operation_id
            || route.intent.digits() != self.observed.digits()
            || route.intent.duration_ms() != self.observed.duration_ms()
            || route.intent.method() != method
            || method
                != match self.observed.method() {
                    rvoip_uctp::v2::native_dtmf::NativeDtmfMethod::Info => DtmfMethod::Info,
                    rvoip_uctp::v2::native_dtmf::NativeDtmfMethod::Rfc4733 => DtmfMethod::Rfc4733,
                }
            || route.observation.kind() != DtmfSourceKind::Native
            || route.observation.observation_id() != Some(self.observed.observation_id())
            || route.observation.received_at() != self.observed.received_at()
        {
            return Err(DtmfWriteError::Refused);
        }
        Ok(())
    }
    async fn acquire(
        &self,
        route: &DtmfRouteScope<'_>,
        method: DtmfMethod,
    ) -> WriteResult<DtmfWriteLease> {
        self.scope(route, method)?;
        let runtime = self.runtime.upgrade().ok_or(DtmfWriteError::Refused)?;
        let controller = self.leg.controller()?;
        let connection = self.leg.connection()?;
        let principal = self.leg.principal()?;
        // Prepare engine metadata before acquiring any Store readers. The
        // exact source/route physical guards will surround each actual poll.
        let disclosure = self.observed.disclosure().ok_or(DtmfWriteError::Refused)?;
        let fence = wait::metadata(&runtime.stop, &runtime.stop, self.deadline, || {
            if self.leg.cancelled() {
                return Err(DtmfWriteError::Refused);
            }
            runtime
                .core
                .native_sip_dtmf_audience_fence(disclosure, &connection, &controller, &principal)
                .map_err(wait::audience_refused)
        })
        .await?;
        // The existing frame lease includes writer admission. A lock wake
        // must not restart it or extend the original route deadline.
        let mut deadline = self
            .deadline
            .min(Instant::now() + connect_store::session_signal::SignalReservation::FRAME_LEASE);
        loop {
            if self.leg.cancelled()
                || Instant::now() >= deadline
                || runtime.stop.is_cancelled()
                || self
                    .flight
                    .state
                    .lock()
                    .map_err(|_| DtmfWriteError::Refused)?
                    .0
            {
                return Err(DtmfWriteError::Refused);
            }
            let mut wake = connect_store::NativeRecoveryWait::default();
            let read = match runtime
                .media
                .store
                .try_native_dtmf_gateway_read_waiting(&self.target, &mut wake)
            {
                Ok(read) => read,
                Err(e) if e.code == "authority-busy" => {
                    if !wait::released(&mut wake, &runtime.stop, deadline).await {
                        return Err(DtmfWriteError::Refused);
                    }
                    continue;
                }
                Err(_) => return Err(DtmfWriteError::Refused),
            };
            if !self.leg.matches_member(read.phone_member()) {
                return Err(DtmfWriteError::Refused);
            }
            if !read.current() {
                return Err(DtmfWriteError::Refused);
            }
            deadline = deadline.min(wait::expiry(read.expires_at()));
            let physical = match &self.leg {
                SipLeg::Initial(leg) => &leg.cancel,
                SipLeg::Established(_) | SipLeg::Installed(_) => &runtime.stop,
            };
            let reservation = read.clone();
            let store = runtime.media.store.clone();
            let frame_id = self.attempt.clone();
            let reserved = self
                .flight
                .reserve(
                    &mut wake,
                    deadline,
                    &runtime.stop,
                    physical,
                    Some(&self.leg),
                    move |wake, admission| {
                        store.try_start_native_dtmf_gateway_write_waiting(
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
                    drop(read);
                    if !wait::released(&mut wake, &runtime.stop, deadline).await {
                        return Err(DtmfWriteError::Refused);
                    }
                    continue;
                }
                Err(_) => return Err(DtmfWriteError::Refused),
            }
            // Only these exact named-signal readers survive into IO. No media
            // owner or RTP permission is constructed from a signal read.
            let current = Arc::downgrade(&read);
            let stop = runtime.stop.clone();
            let leg = self.leg.clone();
            return DtmfWriteLease::new(
                Owner {
                    read: Some(read),
                    flight: self.flight.clone(),
                },
                deadline,
                move || {
                    current.upgrade().is_some_and(|r| r.current())
                        && !stop.is_cancelled()
                        && !leg.cancelled()
                },
            )
            .with_fence(fence)?
            .with_fence(Arc::new(Touch(self.touched.clone())));
        }
    }
}
impl Policy {
    fn acquire_body<'a>(
        &'a self,
        route: &'a DtmfRouteScope<'a>,
        packet: &'a DtmfWriteScope<'a>,
    ) -> crate::back_reference::Work<'a, WriteResult<DtmfWriteLease>> {
        Box::pin(async move {
            if packet.digits != self.observed.digits()
                || packet.duration_ms != self.observed.duration_ms()
            {
                return Err(DtmfWriteError::Refused);
            }
            Policy::acquire(self, route, DtmfMethod::Rfc4733).await
        })
    }
}
#[async_trait::async_trait]
impl DtmfRoutePolicy for Policy {
    async fn acquire(
        &self,
        route: &DtmfRouteScope<'_>,
        packet: &DtmfWriteScope<'_>,
    ) -> WriteResult<DtmfWriteLease> {
        self.acquire_body(route, packet).await
    }
    async fn acquire_info(
        &self,
        route: &DtmfRouteScope<'_>,
        packet: &DtmfInfoWriteScope<'_>,
    ) -> WriteResult<DtmfWriteLease> {
        if packet.digits != self.observed.digits()
            || packet.duration_ms != self.observed.duration_ms()
            || packet.wire_request.is_empty()
        {
            return Err(DtmfWriteError::Refused);
        }
        Policy::acquire(self, route, DtmfMethod::Info).await
    }
}
pub(super) async fn deliver(
    runtime: Arc<Runtime>,
    source: Arc<Connection>,
    leg: SipLeg,
    observed: NativeDtmfObservation,
    target: NativeDtmfGatewayTarget,
    expires_at: i64,
    place: super::order::Place,
) -> bool {
    let deadline = wait::expiry(expires_at);
    let policy = Arc::new(Policy {
        runtime: Arc::downgrade(&runtime).into(),
        deadline,
        source,
        leg,
        observed: observed.clone(),
        target,
        attempt: format!("dtmfg_{}", uuid::Uuid::new_v4().simple()),
        flight: Arc::new(Flight::default()),
        touched: Arc::new(AtomicBool::new(false)),
    });
    let cancel = runtime.stop.child_token();
    #[cfg(feature = "test-support")]
    let gate = runtime.tone_gate.lock().unwrap().clone();
    #[cfg(feature = "test-support")]
    if let Some(gate) = &gate {
        gate.stage_phone(&policy.leg);
    }
    let turn = place
        .begins(&runtime.tone_deliveries, [&runtime.stop, &cancel], deadline)
        .await;
    let route = match &turn {
        Ok(_) => {
            runtime
                .prepare_original_dtmf_route(
                    &observed,
                    ConnectionId::from_string(policy.target.origin().runtime_connection_id()),
                    &cancel,
                    deadline,
                    || policy.leg.cancelled(),
                )
                .await
        }
        Err(error) => Err(*error),
    };
    #[cfg(feature = "test-support")]
    let policy = {
        let mut policy = policy;
        if let Some(binding) = gate.and_then(|g| g.take_phone()) {
            Arc::get_mut(&mut policy).expect("before dispatch").leg = binding;
        }
        policy
    };
    let result = match route {
        Ok(route) => {
            runtime
                .core
                .route_dtmf(&route, policy.clone(), cancel.clone(), deadline)
                .await
        }
        Err(e) => Err(e),
    };
    if let Err(error) = result {
        tracing::debug!(
            ?error,
            touched = policy.touched.load(Ordering::Acquire),
            "SIP DTMF delivery stopped"
        );
    }
    cancel.cancel();
    policy.flight.close();
    policy.flight.stopped().await;
    // The phone is free again. Recording the outcome may take longer.
    drop(turn);
    let disposition = match result {
        Ok(()) => SubmissionDisposition::LocalSubmitted,
        Err(DtmfWriteError::OutcomeUnknown) => SubmissionDisposition::OutcomeUnknown,
        Err(_) if policy.touched.load(Ordering::Acquire) => SubmissionDisposition::OutcomeUnknown,
        Err(_) => SubmissionDisposition::NotStarted,
    };
    #[cfg(feature = "test-support")]
    if disposition == SubmissionDisposition::LocalSubmitted {
        let gate = runtime.tone_gate.lock().unwrap().clone();
        if let Some(gate) = gate {
            if gate.gateway_interrupted().await {
                return false;
            }
        }
    }
    super::settle(move |wake| {
        runtime
            .media
            .store
            .try_record_native_dtmf_gateway_outcome_waiting(&policy.target, disposition, wake)
    })
    .await
}
