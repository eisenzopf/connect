//! Native DTMF toward a runtime SIP leg (CONNECT_TELEPHONY_PATH=runtime).
//!
//! The phone leg is owned by the runtime: its side of every write is the
//! leg's runtime state and the Session gate (the phone may receive), never a
//! connect-store row. The native source keeps its own Store-backed capture
//! and batch; this delivery records no durable fact (its outcome is
//! evidence, boundary entry 14 (e)).
use super::*;
use crate::sip_legs::media::RuntimeLegPolicy;
type WriteResult<T> = std::result::Result<T, DtmfWriteError>;

struct Policy {
    runtime: crate::back_reference::BackRef<Runtime>,
    source: Arc<Connection>,
    leg: Arc<RuntimeLegPolicy>,
    observed: NativeDtmfObservation,
    operation_id: String,
    touched: Arc<AtomicBool>,
}

impl Policy {
    fn scope(&self, route: &DtmfRouteScope<'_>, method: DtmfMethod) -> WriteResult<()> {
        let source = &self.source.origin;
        let phone = self.leg.facts();
        if route.source.connection().as_str() != source.runtime_connection_id()
            || route.source.session().as_str() != source.session_id()
            || route.source.conversation().as_str() != source.conversation_id()
            || route.source.participant().as_str() != source.participant_id()
            || *route.recipient.connection() != phone.connection
            || *route.recipient.session() != phone.session
            || *route.recipient.conversation() != phone.conversation
            || route.recipient.participant() != phone.owner.member.participant()
            || route.recipient.transport() != rvoip_core::Transport::Sip
            || route.intent.operation_id() != self.operation_id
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

    fn acquire(
        &self,
        route: &DtmfRouteScope<'_>,
        method: DtmfMethod,
    ) -> WriteResult<DtmfWriteLease> {
        self.scope(route, method)?;
        let runtime = self.runtime.upgrade().ok_or(DtmfWriteError::Refused)?;
        if runtime.stop.is_cancelled() || !self.leg.may_receive() {
            return Err(DtmfWriteError::Refused);
        }
        let controller = self.leg.controller().ok_or(DtmfWriteError::Refused)?;
        let disclosure = self.observed.disclosure().ok_or(DtmfWriteError::Refused)?;
        let fence = runtime
            .core
            .native_sip_dtmf_audience_fence(
                disclosure,
                &self.leg.facts().connection,
                &controller,
                self.leg.principal(),
            )
            .map_err(|_| DtmfWriteError::Refused)?;
        let (leg, stop) = (Arc::downgrade(&self.leg), runtime.stop.clone());
        DtmfWriteLease::new((), Instant::now() + Duration::from_millis(200), move || {
            !stop.is_cancelled() && leg.upgrade().is_some_and(|leg| leg.may_receive())
        })
        .with_fence(fence)?
        .with_fence(Arc::new(Touch(self.touched.clone())))
    }
}

#[async_trait::async_trait]
impl DtmfRoutePolicy for Policy {
    async fn acquire(
        &self,
        route: &DtmfRouteScope<'_>,
        packet: &DtmfWriteScope<'_>,
    ) -> WriteResult<DtmfWriteLease> {
        if packet.digits != self.observed.digits()
            || packet.duration_ms != self.observed.duration_ms()
        {
            return Err(DtmfWriteError::Refused);
        }
        Policy::acquire(self, route, DtmfMethod::Rfc4733)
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
        Policy::acquire(self, route, DtmfMethod::Info)
    }
}

/// Deliver the captured digits to one runtime leg.
pub(super) async fn deliver(
    runtime: Arc<Runtime>,
    source: Arc<Connection>,
    leg: Arc<RuntimeLegPolicy>,
    observed: NativeDtmfObservation,
    operation_id: String,
    expires_at: i64,
) -> SubmissionDisposition {
    let recipient = leg.facts().connection.clone();
    let policy = Arc::new(Policy {
        runtime: Arc::downgrade(&runtime).into(),
        source,
        leg,
        observed: observed.clone(),
        operation_id,
        touched: Arc::new(AtomicBool::new(false)),
    });
    let remaining = chrono::DateTime::from_timestamp(expires_at, 0)
        .map(|at| at - chrono::Utc::now())
        .and_then(|v| v.to_std().ok())
        .unwrap_or(Duration::ZERO);
    let deadline = Instant::now() + remaining;
    let cancel = runtime.stop.child_token();
    let result = match runtime
        .prepare_original_dtmf_route(&observed, recipient, deadline)
        .await
    {
        Ok(route) => {
            runtime
                .core
                .route_dtmf(&route, policy.clone(), cancel.clone(), deadline)
                .await
        }
        Err(e) => Err(e),
    };
    cancel.cancel();
    tracing::debug!(target: "connect_service::sip_legs", ok = result.is_ok(), "Runtime leg DTMF delivery done");
    if let Err(error) = &result {
        tracing::debug!(target: "connect_service::sip_legs", ?error,
            touched = policy.touched.load(Ordering::Acquire), "Runtime leg DTMF delivery stopped");
    }
    match result {
        Ok(()) => SubmissionDisposition::LocalSubmitted,
        Err(DtmfWriteError::OutcomeUnknown) => SubmissionDisposition::OutcomeUnknown,
        Err(_) if policy.touched.load(Ordering::Acquire) => SubmissionDisposition::OutcomeUnknown,
        Err(_) => SubmissionDisposition::NotStarted,
    }
}
