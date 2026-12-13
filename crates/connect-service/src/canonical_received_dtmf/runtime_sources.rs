//! Phone-to-native DTMF from a runtime SIP leg (CONNECT_TELEPHONY_PATH=runtime).
//!
//! The phone leg is owned by the runtime, so the Store never sees it: the
//! source side of every write is the leg's runtime state and the Session
//! gate (the phone may send), and the audience is Core's sealed disclosure
//! for the leg. Each native recipient keeps its own Store-backed permission
//! read. Like native-to-phone DTMF (`runtime_gateways`), this delivery
//! records no durable fact (boundary entry 14 (e)).
use super::*;
use crate::sip_legs::media::RuntimeLegPolicy;
type WriteResult<T> = std::result::Result<T, DtmfWriteError>;

/// The runtime leg forwards the phone's DTMF only while it may send into
/// the Session: a revoked, fenced or ended leg forwards nothing.
pub(crate) fn source_forwards(leg: &RuntimeLegPolicy) -> bool {
    leg.may_send()
}

/// The operation a received digit run is delivered under: derived from the
/// leg's own operation and the transport observation, never stored.
fn operation_id(leg: &RuntimeLegPolicy, observation_id: &str) -> String {
    use sha2::{Digest, Sha256};
    let mut hash = Sha256::new();
    hash.update(leg.facts().operation.as_bytes());
    hash.update([0]);
    hash.update(observation_id.as_bytes());
    format!("dtmf-{}", hex::encode(&hash.finalize()[..16]))
}

impl Runtime {
    pub(crate) fn enqueue_runtime_received_dtmf(
        self: &Arc<Self>,
        leg: Arc<RuntimeLegPolicy>,
        observed: ReceivedDtmfObservation,
    ) -> Result<()> {
        let phone = leg.facts();
        if observed.disclosure().is_none()
            || observed.source().connection() != &phone.connection
            || *observed.source().session() != phone.session
            || *observed.source().conversation() != phone.conversation
            || observed.source().participant() != phone.owner.member.participant()
            || !source_forwards(&leg)
        {
            return Err(Error::forbidden());
        }
        let facts = observation(&observed)?;
        if !facts.forwardable() {
            return Err(Error::forbidden());
        }
        let listeners = self
            .dtmf_listeners
            .lock()
            .map_err(|_| Error::storage())?
            .values()
            .filter_map(Weak::upgrade)
            .filter(|v| {
                v.registration.current()
                    && !v.physical.is_cancelled()
                    && v.entry.origin.session_id() == phone.session.as_str()
                    && v.entry.origin.conversation_id() == phone.conversation.as_str()
            })
            .collect::<Vec<_>>();
        let operation = operation_id(&leg, &facts.observation_id);
        let mut work = self.work.lock().map_err(|_| Error::storage())?;
        while work.try_join_next().is_some() {}
        if self.stop.is_cancelled()
            || work.len() >= self.media.store.limits().connections.saturating_mul(2)
        {
            return Err(Error::new(
                "busy",
                "Received signal workers are at capacity",
            ));
        }
        let runtime = self.clone();
        work.spawn(async move {
            let mut jobs = tokio::task::JoinSet::new();
            for listener in listeners {
                jobs.spawn(runtime.clone().deliver_runtime_received_dtmf(
                    leg.clone(),
                    observed.clone(),
                    facts.clone(),
                    operation.clone(),
                    listener,
                ));
            }
            while let Some(result) = jobs.join_next().await {
                tracing::debug!(target: "connect_service::sip_legs", ?result,
                    "Runtime leg received DTMF delivery done");
            }
        });
        Ok(())
    }

    async fn deliver_runtime_received_dtmf(
        self: Arc<Self>,
        leg: Arc<RuntimeLegPolicy>,
        observed: ReceivedDtmfObservation,
        facts: SourceObservation,
        operation: String,
        listener: Arc<Listener>,
    ) -> D {
        let recipient = listener.entry.origin.clone();
        let policy = Arc::new(RuntimePolicy {
            runtime: Arc::downgrade(&self).into(),
            leg: leg.clone(),
            listener,
            observed: observed.clone(),
            facts: facts.clone(),
            operation: operation.clone(),
            flight: Arc::new(Flight::default()),
            touched: Arc::new(AtomicBool::new(false)),
        });
        let deadline = Instant::now() + Duration::from_secs(2);
        let cancel = self.stop.child_token();
        let method = match facts.kind {
            SourceKind::SipInfo => DtmfMethod::Info,
            SourceKind::SipRfc4733 => DtmfMethod::Rfc4733,
        };
        let result = async {
            let route = loop {
                if self.stop.is_cancelled() || !source_forwards(&leg) || Instant::now() >= deadline
                {
                    return Err(DtmfWriteError::Refused);
                }
                match observed.prepare_route(
                    &self.core,
                    ConnectionId::from_string(recipient.runtime_connection_id()),
                    operation.clone(),
                    method,
                ) {
                    Err(DtmfWriteError::NotReady) => {
                        tokio::time::sleep(Duration::from_millis(5)).await
                    }
                    result => break result?,
                }
            };
            self.core
                .route_dtmf(&route, policy.clone(), cancel.clone(), deadline)
                .await
        }
        .await;
        cancel.cancel();
        policy.flight.close();
        policy.flight.stopped().await;
        match result {
            Ok(()) => D::LocalSubmitted,
            Err(DtmfWriteError::OutcomeUnknown) => D::OutcomeUnknown,
            Err(_) if policy.touched.load(Ordering::Acquire) => D::OutcomeUnknown,
            Err(_) => D::NotStarted,
        }
    }
}

struct RuntimePolicy {
    runtime: crate::back_reference::BackRef<Runtime>,
    leg: Arc<RuntimeLegPolicy>,
    listener: Arc<Listener>,
    observed: ReceivedDtmfObservation,
    facts: SourceObservation,
    operation: String,
    flight: Arc<Flight>,
    touched: Arc<AtomicBool>,
}

struct RuntimeLease {
    _read: Arc<connect_store::NativeMediaRead>,
    _owner: MediaOwner,
    flight: Arc<Flight>,
}
impl Drop for RuntimeLease {
    fn drop(&mut self) {
        self.flight
            .state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .1 -= 1;
        self.flight.changed.notify_waiters();
    }
}

impl RuntimePolicy {
    fn stopped(&self, runtime: &Runtime) -> bool {
        self.flight.state.lock().map_or(true, |s| s.0)
            || runtime.stop.is_cancelled()
            || !source_forwards(&self.leg)
            || self.listener.physical.is_cancelled()
            || !self.listener.registration.current()
    }

    fn scope(&self, route: &DtmfRouteScope<'_>, native: &DtmfNativeWriteScope<'_>) -> bool {
        let phone = self.leg.facts();
        let recipient = &self.listener.entry.origin;
        let actual = native.recipient;
        let facts = &self.facts;
        let method = match facts.kind {
            SourceKind::SipInfo => DtmfMethod::Info,
            SourceKind::SipRfc4733 => DtmfMethod::Rfc4733,
        };
        route.source.connection() == &phone.connection
            && *route.source.session() == phone.session
            && *route.source.conversation() == phone.conversation
            && route.source.participant() == phone.owner.member.participant()
            && route.recipient.connection().as_str() == recipient.runtime_connection_id()
            && route.recipient.session().as_str() == recipient.session_id()
            && route.recipient.conversation().as_str() == recipient.conversation_id()
            && route.recipient.participant().as_str() == recipient.participant_id()
            && route.intent == native.intent
            && route.observation == native.observation
            && route.intent.operation_id() == self.operation
            && route.intent.digits() == facts.digits
            && route.intent.duration_ms() == facts.duration_ms
            && route.intent.method() == method
            && route.observation.kind().as_str() == facts.kind.as_str()
            && route.observation.observation_id() == Some(facts.observation_id.as_str())
            && route.observation.received_at() == facts.received_at
            && actual.connection.as_str() == recipient.runtime_connection_id()
            && actual.session.as_str() == recipient.session_id()
            && actual.conversation.as_str() == recipient.conversation_id()
            && actual.participant.as_str() == recipient.participant_id()
            && actual.membership_epoch == recipient.membership_epoch()
            && actual.wire_connection == recipient.connection_id()
            && actual.wire_session == recipient.session_id()
            && actual.wire_conversation == recipient.conversation_id()
            && rvoip_core::staged_streams::reliable_data::same_credential(
                &actual.principal,
                &self.listener.entry.principal,
            )
    }

    fn frame(&self, native: &DtmfNativeWriteScope<'_>) -> bool {
        let recipient = &self.listener.entry.origin;
        let facts = &self.facts;
        Envelope::parse(native.wire_envelope).is_ok_and(|frame| {
            frame.kind() == "dtmf.received"
                && frame.scope(Scope::Operation) == Some(self.operation.as_str())
                && frame.scope(Scope::Conversation) == Some(recipient.conversation_id())
                && frame.scope(Scope::Session) == Some(recipient.session_id())
                && frame.scope(Scope::Connection) == Some(recipient.connection_id())
                && frame.original()["payload"]["digits"] == facts.digits
                && frame.original()["payload"]["duration_ms"] == facts.duration_ms
                && frame.original()["payload"]["source"] == facts.kind.as_str()
                && frame.original()["payload"]["received_at"]
                    == serde_json::json!(facts.received_at)
        })
    }

    async fn acquire(
        &self,
        route: &DtmfRouteScope<'_>,
        native: &DtmfNativeWriteScope<'_>,
    ) -> WriteResult<DtmfWriteLease> {
        let runtime = self.runtime.upgrade().ok_or(DtmfWriteError::Refused)?;
        if self.stopped(&runtime) || !self.scope(route, native) || !self.frame(native) {
            return Err(DtmfWriteError::Refused);
        }
        let actual = native.recipient;
        // The audience is Core's sealed disclosure for the leg.
        let disclosure = self.observed.disclosure().ok_or(DtmfWriteError::Refused)?;
        let fence = loop {
            if self.stopped(&runtime) {
                return Err(DtmfWriteError::Refused);
            }
            match runtime
                .core
                .received_native_dtmf_audience_fence(disclosure, actual)
            {
                Ok(f) => break f,
                Err(
                    rvoip_core::orchestrator::participant_control::ParticipantControlError::Media(
                        rvoip_core::staged_streams::StreamControlError::NotReady,
                    ),
                ) => tokio::time::sleep(Duration::from_millis(5)).await,
                Err(_) => return Err(DtmfWriteError::Refused),
            }
        };
        // The native recipient's own current permission.
        let read = loop {
            if self.stopped(&runtime) {
                return Err(DtmfWriteError::Refused);
            }
            match runtime
                .media
                .store
                .try_native_media_read(&self.listener.entry.origin, None)
            {
                Ok(r) => break Arc::new(r),
                Err(e) if busy(&e) => tokio::time::sleep(Duration::from_millis(5)).await,
                Err(_) => return Err(DtmfWriteError::Refused),
            }
        };
        let view = read.target();
        if !read.current()
            || !read.permits_subscriptions()
            || actual.identity.as_str() != view.session.actor.identity_id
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
        {
            let mut flight = self
                .flight
                .state
                .lock()
                .map_err(|_| DtmfWriteError::Refused)?;
            if flight.0 || !source_forwards(&self.leg) {
                return Err(DtmfWriteError::Refused);
            }
            flight.1 += 1;
        }
        let current = Arc::downgrade(&read);
        let stop = runtime.stop.clone();
        let leg = self.leg.clone();
        let physical = self.listener.physical.clone();
        DtmfWriteLease::new(
            RuntimeLease {
                _read: read,
                _owner: owner,
                flight: self.flight.clone(),
            },
            Instant::now() + Duration::from_millis(200),
            move || {
                current.upgrade().is_some_and(|r| r.current())
                    && !stop.is_cancelled()
                    && source_forwards(&leg)
                    && !physical.is_cancelled()
            },
        )
        .with_fence(fence)?
        .with_fence(Arc::new(Touch(self.touched.clone())))
    }
}

#[async_trait::async_trait]
impl DtmfRoutePolicy for RuntimePolicy {
    async fn acquire_native(
        &self,
        route: &DtmfRouteScope<'_>,
        native: &DtmfNativeWriteScope<'_>,
    ) -> WriteResult<DtmfWriteLease> {
        self.acquire(route, native).await
    }
}
