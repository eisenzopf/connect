//! Original signed signal custody; queued work retains metadata, not readers.
use rvoip_core::staged_streams::MediaActivation;
#[cfg(feature = "test-support")]
pub(crate) mod gate;
mod gateways;
pub(crate) mod order;
pub(crate) mod wait;
use crate::{
    canonical_media::Connection,
    canonical_runtime::{Physical, Runtime},
    StoreInvocationAuthority,
};
use connect_protocol::{
    native_dtmf::{SourceObservation, SubmissionDisposition},
    Error, Result,
};
use connect_session_runtime::connection::{SignalEffect, SignalFacts, SignalIntent};
use connect_store::{
    NativeDtmfBatch, NativeDtmfRead, NativeDtmfRecipient, NativeStreamLease, PeerAuthorityGuard,
};
use rvoip_core::{
    dtmf::*,
    ids::ConnectionId,
    staged_streams::{metadata_release, MediaOwner},
};
use rvoip_uctp::v2::{
    auth_dispatch::{AuthorityLease, AuthorizedEnvelope, DispatchError},
    native_dtmf::{NativeDtmfObservation, NativeDtmfPolicy, NativeDtmfSink},
    native_dtmf_egress::NativeDtmfRegistration,
    Envelope, Scope,
};
use std::{
    collections::BTreeMap,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

/// How long a tone waits for Core's locks around its sender.
const CAPTURE_WAIT: Duration = Duration::from_millis(250);

pub(crate) struct Listener {
    host: crate::back_reference::BackRef<Runtime>,
    pub(crate) registration: Arc<NativeDtmfRegistration>,
    pub(crate) entry: Arc<Connection>,
    pub(crate) id: String,
    pub(crate) physical: CancellationToken,
    pub(crate) order: order::Order,
}
impl Drop for Listener {
    fn drop(&mut self) {
        if let Some(host) = self.host.upgrade() {
            let origin = &self.entry.origin;
            host.dtmf_listeners
                .remove(origin.session_id(), origin.runtime_connection_id(), self);
        }
    }
}

fn proof(a: &AuthorizedEnvelope) -> Result<&PeerAuthorityGuard> {
    a.authority::<StoreInvocationAuthority>()
        .and_then(|v| v.peer_guard())
        .ok_or_else(Error::forbidden)
}
fn reply(record: connect_protocol::transitions::OperationRecord) -> crate::canonical_native::Reply {
    crate::canonical_native::Reply {
        record,
        answered: false,
    }
}
struct Capture {
    model: crate::RuntimeModel,
    store: Arc<connect_store::Store>,
    source: Arc<Connection>,
    authorized: Arc<AuthorizedEnvelope>,
    lease: NativeStreamLease,
    candidates: Vec<NativeDtmfRecipient>,
    gateways: Vec<connect_store::NativeDtmfGatewayRecipient>,
    batch: Mutex<Option<NativeDtmfBatch>>,
    /// Why the Store refused. The adapter's own error cannot tell a busy
    /// Store, which recorded nothing, from an append of unknown outcome.
    refused: Mutex<Option<Error>>,
}
impl Capture {
    fn refusal(&self) -> Error {
        self.refused
            .lock()
            .ok()
            .and_then(|mut e| e.take())
            .unwrap_or_else(Error::storage)
    }
}
impl NativeDtmfPolicy for Capture {
    fn authorize(
        &self,
        observed: &NativeDtmfObservation,
        request: &AuthorizedEnvelope,
    ) -> std::result::Result<AuthorityLease, DispatchError> {
        let p = proof(request).map_err(|_| DispatchError::Authority)?;
        let facts = SignalFacts {
            current_binding: std::ptr::eq(request, self.authorized.as_ref())
                && observed.connection().as_str() == self.source.origin.runtime_connection_id()
                && Some(observed.operation_id()) == request.envelope().scope(Scope::Operation)
                && observed.participant().as_str() == self.source.origin.participant_id()
                && observed.membership_epoch() == self.source.origin.membership_epoch(),
            signal_scope: p.current()
                && p.metadata.actor.permits("dtmf.send")
                && observed.disclosure().is_some()
                && !request.invocation_cancellation().is_cancelled(),
        };
        if !matches!(
            self.model.signal(SignalIntent::Observation, facts),
            Ok(SignalEffect::Attributed)
        ) {
            return Err(DispatchError::Authority);
        }
        let a = self.authorized.clone();
        let current = a.clone();
        Ok(AuthorityLease::checking(
            a,
            Instant::now() + Duration::from_secs(1),
            move || {
                proof(&current).is_ok_and(|p| p.current())
                    && !current.invocation_cancellation().is_cancelled()
            },
        ))
    }
}
impl NativeDtmfSink for Capture {
    fn observe(
        &self,
        observed: &NativeDtmfObservation,
        current: &AuthorityLease,
    ) -> std::result::Result<(), DispatchError> {
        if !current.current() {
            return Err(DispatchError::Authority);
        }
        // Freeze only the original registrations. An ambiguous commit
        // belongs to recovery and cannot cause a second source capture.
        let candidates = self
            .candidates
            .iter()
            .map(|target| NativeDtmfRecipient {
                origin: target.origin.clone(),
                registration_id: target.registration_id.clone(),
            })
            .collect();
        let batch = self
            .store
            .prepare_native_mixed_dtmf_with_peer(
                &self.lease,
                self.source.origin.clone(),
                candidates,
                self.gateways
                    .iter()
                    .map(|t| connect_store::NativeDtmfGatewayRecipient {
                        origin: t.origin.clone(),
                        registration_id: t.registration_id.clone(),
                    })
                    .collect(),
                proof(&self.authorized).map_err(|_| DispatchError::Authority)?,
                SourceObservation {
                    envelope_id: observed.observation_id().into(),
                    received_at: observed.received_at(),
                    stream_revision: observed.stream_revision(),
                    credential_revision: observed.credential_revision(),
                    signing_key_id: observed.signing_key_id().into(),
                    signing_algorithm: match observed.signing_algorithm() {
                        rvoip_uctp::v2::payloads::SignatureAlg::EdDSA => "EdDSA",
                        rvoip_uctp::v2::payloads::SignatureAlg::ES256 => "ES256",
                        _ => return Err(DispatchError::Authority),
                    }
                    .into(),
                },
            )
            .map_err(|e| {
                if matches!(e.code.as_str(), "storage-unavailable" | "authority-busy") {
                    if let Ok(mut refused) = self.refused.lock() {
                        *refused = Some(e);
                    }
                    DispatchError::StorageUnavailable
                } else {
                    DispatchError::Authority
                }
            })?;
        *self
            .batch
            .lock()
            .map_err(|_| DispatchError::StorageUnavailable)? = Some(batch);
        Ok(())
    }
}
impl Runtime {
    /// Seal the tone's source and audience once. Core answers "not ready"
    /// before it asks the host anything, so nothing is sealed or recorded then:
    /// the locks that refused are returned, and the caller may try again when
    /// they are free. Every later refusal, the Store's included, is final.
    fn capture_dtmf_source(
        &self,
        native: &Arc<rvoip_uctp::v2::native::CanonicalNativeAdapter>,
        id: &ConnectionId,
        request: &AuthorizedEnvelope,
        capture: &Capture,
        deadline: Instant,
    ) -> (
        Result<NativeDtmfObservation>,
        Option<metadata_release::Refused>,
    ) {
        use rvoip_uctp::v2::native_negotiation::NativeOfferError;
        if self.stop.is_cancelled()
            || request.invocation_cancellation().is_cancelled()
            || Instant::now() >= deadline
        {
            return (Err(Error::forbidden()), None);
        }
        let (observed, refused) = metadata_release::recording(|| {
            native.receive_managed_native_dtmf(&self.core, id, request, capture, capture)
        });
        let error = match observed {
            Ok(observed) => return (Ok(observed), None),
            Err(error) => error,
        };
        tracing::debug!(
            ?error,
            stage = "source-capture",
            "Native DTMF source capture refused"
        );
        match error {
            NativeOfferError::Dispatch(DispatchError::StorageUnavailable) => {
                (Err(capture.refusal()), None)
            }
            NativeOfferError::NotReady => (
                Err(Error::new(
                    "authority-busy",
                    "Native signal source capture is busy",
                )),
                Some(refused),
            ),
            _ => (Err(Error::forbidden()), None),
        }
    }

    /// Several recipients of one tone prepare at the same time, and other
    /// work also holds these locks. Wait for the one that refused, inside
    /// the delivery's own bound. Nothing has been written yet, so preparing
    /// again cannot send a tone twice.
    async fn prepare_original_dtmf_route(
        &self,
        observed: &NativeDtmfObservation,
        recipient: ConnectionId,
        physical: &CancellationToken,
        deadline: Instant,
        retired: impl Fn() -> bool,
    ) -> std::result::Result<DtmfRoute, DtmfWriteError> {
        let deadline = deadline.min(Instant::now() + Duration::from_secs(2));
        #[cfg(feature = "test-support")]
        let gate = self.tone_gate.lock().unwrap().clone();
        #[cfg(feature = "test-support")]
        if let Some(gate) = &gate {
            gate.preparing(observed).await;
        }
        let route = wait::metadata(&self.stop, physical, deadline, || {
            if retired() {
                return Err(DtmfWriteError::Refused);
            }
            let route = observed.prepare_core_route(&self.core, recipient.clone());
            #[cfg(feature = "test-support")]
            if let (Some(gate), Err(DtmfWriteError::NotReady)) = (&gate, &route) {
                gate.refused();
            }
            route
        })
        .await;
        #[cfg(feature = "test-support")]
        if let (Some(gate), Ok(_)) = (&gate, &route) {
            gate.prepared(observed).await;
        }
        route
    }

    pub(crate) fn enable_native_dtmf(
        self: &Arc<Self>,
        id: &ConnectionId,
        a: &AuthorizedEnvelope,
        physical: &Physical,
    ) -> Result<()> {
        let entry = self
            .media
            .entry(id)
            .map_err(|error| crate::canonical_native::registration_error(error.into()))?;
        let registration = self
            .connection_native_adapter(id)?
            .native_dtmf_registration(id, a)
            .map_err(crate::canonical_native::registration_error)?;
        self.install_native_dtmf(id, entry, registration, physical)
    }
    pub(crate) fn refresh_native_dtmf(
        self: &Arc<Self>,
        id: &ConnectionId,
        result: &rvoip_uctp::v2::native::RefreshedNativeMedia,
        physical: &Physical,
    ) -> std::result::Result<(), DispatchError> {
        let entry = self.media.entry(id).map_err(|_| DispatchError::Authority)?;
        self.install_native_dtmf(id, entry, result.dtmf()?, physical)
            .map_err(|_| DispatchError::Authority)
    }
    fn install_native_dtmf(
        self: &Arc<Self>,
        id: &ConnectionId,
        entry: Arc<Connection>,
        registration: Arc<NativeDtmfRegistration>,
        physical: &Physical,
    ) -> Result<()> {
        if id.as_str() != entry.origin.runtime_connection_id() {
            return Err(Error::forbidden());
        }
        let mut local = physical
            .dtmf_listeners
            .lock()
            .map_err(|_| Error::storage())?;
        // A renewed registration reaches the same recipient in Core.
        let order = local
            .get(id.as_str())
            .map(|v| v.order.clone())
            .unwrap_or_default();
        let listener = Arc::new(Listener {
            host: Arc::downgrade(self).into(),
            registration: registration.clone(),
            entry,
            id: format!("dtmfreg_{}", uuid::Uuid::new_v4().simple()),
            physical: physical.lifetime.clone(),
            order,
        });
        local.retain(|_, v| v.registration.current() && !v.physical.is_cancelled());
        if local.len() >= 64 && !local.contains_key(id.as_str()) {
            return Err(Error::new(
                "capacity-exceeded",
                "Native DTMF registrations are full",
            ));
        }
        physical
            .dtmf
            .register(id.clone(), registration)
            .map_err(|_| Error::forbidden())?;
        local.insert(id.as_str().into(), listener.clone());
        drop(local);
        self.dtmf_listeners
            .install(listener.entry.origin.session_id(), id.as_str(), &listener)
            .map_err(|_| Error::storage())
    }
    pub(crate) async fn native_dtmf(
        self: &Arc<Self>,
        a: Arc<AuthorizedEnvelope>,
        physical: Arc<Physical>,
        credential: String,
    ) -> Result<crate::canonical_native::Reply> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let runtime = self.clone();
        {
            let mut work = self.work.lock().map_err(|_| Error::storage())?;
            self.reap_control_work(&mut work);
            if self.stop.is_cancelled()
                || work.len() >= self.media.store.limits().connections.saturating_mul(2)
            {
                return Err(Error::new("busy", "Native control workers are at capacity"));
            }
            work.spawn(async move {
                runtime.dtmf_worker(a, physical, credential, tx).await;
            });
        }
        rx.await.map_err(|_| Error::storage())?
    }
    async fn dtmf_worker(
        self: Arc<Self>,
        a: Arc<AuthorizedEnvelope>,
        physical: Arc<Physical>,
        credential: String,
        tx: tokio::sync::oneshot::Sender<Result<crate::canonical_native::Reply>>,
    ) {
        let native = match self.native_adapter(physical.binding.transport()) {
            Ok(native) => native,
            Err(error) => {
                let _ = tx.send(Err(error));
                return;
            }
        };
        let store = &self.media.store;
        match proof(&a).and_then(|p| store.session_signal_record(&credential, p)) {
            Ok(Some(record)) => {
                let _ = tx.send(Ok(reply(record)));
                return;
            }
            Ok(_) => (),
            Err(e) => {
                let _ = tx.send(Err(e));
                return;
            }
        }
        let preflight = (|| {
            physical.validate(
                &a,
                a.authority::<StoreInvocationAuthority>()
                    .ok_or_else(Error::forbidden)?,
            )?;
            if physical.lifetime.is_cancelled() || self.stop.is_cancelled() {
                return Err(Error::forbidden());
            }
            let projected = store.project_native_stream_with_peer(&credential, proof(&a)?)?;
            let id = ConnectionId::from_string(projected.connection.runtime_connection_id);
            let actual = native
                .physical_source(&id)
                .map_err(|_| Error::forbidden())?;
            let source = self.media.entry(&id).map_err(|_| Error::forbidden())?;
            let owner = &source.origin;
            let connection = &projected.connection.connection;
            let admitted = proof(&a)?;
            let facts = SignalFacts {
                current_binding: Arc::ptr_eq(&actual, &physical.binding)
                    && !physical.lifetime.is_cancelled()
                    && owner.offer_record_id() == projected.parent_record_id
                    && owner.generation() == connection.generation
                    && owner.connection_id() == connection.connection_id
                    && owner.membership_epoch() == connection.membership_epoch
                    && owner.participant_id() == connection.participant_id,
                signal_scope: a.envelope().kind() == "dtmf.send"
                    && admitted.current()
                    && admitted.metadata.actor.permits("dtmf.send")
                    && !a.invocation_cancellation().is_cancelled(),
            };
            if !matches!(
                self.model.signal(SignalIntent::Send, facts),
                Ok(SignalEffect::Submit)
            ) {
                return Err(Error::forbidden());
            }
            Ok((id, source))
        })();
        let (id, source) = match preflight {
            Ok(v) => v,
            Err(e) => {
                let _ = tx.send(Err(e));
                return;
            }
        };
        let lease = match proof(&a).and_then(|p| store.prepare_session_signal(&credential, p)) {
            Ok(lease) => lease,
            Err(error) => {
                let _ = tx.send(Err(error));
                return;
            }
        };
        let signal_expires_at = lease.expires_at();
        let preparation_deadline =
            wait::expiry(signal_expires_at).min(Instant::now() + Duration::from_secs(2));
        let prepared = 'prepared: {
            let caller = a.invocation_cancellation();
            let stops = [&self.stop, &caller];
            #[cfg(feature = "test-support")]
            {
                let gate = self.tone_gate.lock().unwrap().clone();
                if let Some(gate) = gate {
                    gate.reading().await;
                }
            }
            let capture = async {
                let listeners = self
                    .dtmf_listeners
                    .candidates(source.origin.session_id())
                    .map_err(|_| Error::storage())?
                    .into_iter()
                    .filter(|v| {
                        v.registration.current()
                            && !v.physical.is_cancelled()
                            && v.entry.origin.runtime_connection_id()
                                != source.origin.runtime_connection_id()
                            && v.entry.origin.conversation_id() == source.origin.conversation_id()
                            && v.entry.origin.session_id() == source.origin.session_id()
                    })
                    .map(|v| (v.id.clone(), v))
                    .collect::<BTreeMap<_, _>>();
                let candidates = wait::read(stops, preparation_deadline, || {
                    let candidates = listeners
                        .values()
                        .map(|target| NativeDtmfRecipient {
                            origin: target.entry.origin.clone(),
                            registration_id: target.id.clone(),
                        })
                        .collect();
                    store.select_native_dtmf_recipients_with_peer(
                        &lease,
                        &source.origin,
                        candidates,
                        proof(&a)?,
                    )
                })
                .await?;
                let gateway_legs = wait::read(stops, preparation_deadline, || {
                    let mut legs = self
                        .media
                        .initial_dtmf_targets(&source.origin)
                        .map_err(|_| {
                            Error::new("authority-busy", "Gateway registration metadata is busy")
                        })?
                        .into_iter()
                        .map(crate::canonical_sip_signal::SipLeg::Initial)
                        .collect::<Vec<_>>();
                    legs.extend(
                        self.media
                            .established_dtmf_targets(&source.origin)
                            .map_err(|_| {
                                Error::new("authority-busy", "Established gateway metadata is busy")
                            })?
                            .into_iter()
                            .map(crate::canonical_sip_signal::SipLeg::Established),
                    );
                    legs.extend(
                        self.installed_dtmf_targets(&source.origin)
                            .map_err(|_| {
                                Error::new("authority-busy", "Installed telephones are changing")
                            })?
                            .into_iter()
                            .map(crate::canonical_sip_signal::SipLeg::Installed),
                    );
                    let mut registrations = BTreeMap::new();
                    for leg in legs {
                        let id = leg.registration().ok_or_else(Error::forbidden)?.to_owned();
                        if registrations.insert(id, leg).is_some() {
                            return Err(Error::forbidden());
                        }
                    }
                    Ok(registrations)
                })
                .await?;
                let gateways = wait::read(stops, preparation_deadline, || {
                    let candidates = gateway_legs
                        .iter()
                        .map(|(id, leg)| {
                            Ok(connect_store::NativeDtmfGatewayRecipient {
                                origin: leg.origin().map_err(|_| Error::forbidden())?,
                                registration_id: id.clone(),
                            })
                        })
                        .collect::<Result<Vec<_>>>()?;
                    store.select_native_dtmf_gateways_with_peer(
                        &lease,
                        source.origin.clone(),
                        candidates,
                        proof(&a)?,
                    )
                })
                .await?;
                if candidates.is_empty() && gateways.is_empty() {
                    return Err(Error::new("not-recipient", "No current signal recipient"));
                }
                Ok::<_, Error>((listeners, candidates, gateway_legs, gateways))
            }
            .await;
            let (listeners, candidates, gateway_legs, gateways) = match capture {
                Ok(v) => v,
                Err(e) => {
                    if e.code == "not-recipient" {
                        let refused = wait::read(stops, preparation_deadline, || {
                            store.refuse_session_signal(&lease, &source.origin, proof(&a)?)
                        })
                        .await;
                        let _ = tx.send(refused.map(reply));
                        return;
                    }
                    break 'prepared Err(e);
                }
            };
            let mut capture = Capture {
                model: self.model,
                store: store.clone(),
                source: source.clone(),
                authorized: a.clone(),
                lease,
                candidates,
                gateways,
                batch: Mutex::new(None),
                refused: Mutex::new(None),
            };
            // The request keeps its rights, shared with every command of the
            // conversation, while it waits here. Core holds these locks for
            // moments only, so this wait is much shorter than the tone's own.
            let capture_deadline = preparation_deadline.min(Instant::now() + CAPTURE_WAIT);
            let accepted = loop {
                #[cfg(feature = "test-support")]
                let gate = self.tone_gate.lock().unwrap().clone();
                #[cfg(feature = "test-support")]
                if let Some(gate) = &gate {
                    gate.capturing(
                        &self.core,
                        &rvoip_core::ids::SessionId::from_string(source.origin.session_id()),
                    );
                }
                let runtime = self.clone();
                let original = a.clone();
                let native = native.clone();
                let id = id.clone();
                let attempt = tokio::task::spawn_blocking(move || {
                    let (observed, refused) = runtime.capture_dtmf_source(
                        &native,
                        &id,
                        &original,
                        &capture,
                        preparation_deadline,
                    );
                    (observed, capture, refused)
                })
                .await;
                let (observed, used, refused) = match attempt {
                    Ok(attempt) => attempt,
                    Err(_) => break Err(Error::storage()),
                };
                capture = used;
                match (observed, refused) {
                    (Ok(observed), _) => break Ok((observed, capture)),
                    (Err(error), None) => break Err(error),
                    (Err(error), Some(refused)) => {
                        #[cfg(feature = "test-support")]
                        if let Some(gate) = &gate {
                            gate.capture_refused();
                        }
                        if !wait::freed(stops, capture_deadline, refused).await {
                            break Err(error);
                        }
                    }
                }
            };
            let (observed, capture) = match accepted {
                Ok(v) => v,
                Err(e) => {
                    tracing::debug!(code=%e.code, "Native DTMF source capture refused");
                    break 'prepared Err(e);
                }
            };
            let Some(batch) = capture.batch.lock().ok().and_then(|mut b| b.take()) else {
                let _ = tx.send(Err(Error::storage()));
                return;
            };
            let batch = Arc::new(batch);
            drop(capture);
            Ok((listeners, gateway_legs, observed, batch))
        };
        let (listeners, gateway_legs, observed, batch) = match prepared {
            Ok(value) => value,
            Err(error) => {
                let _ = tx.send(Err(error));
                return;
            }
        };
        // Taken before the reply, so the sender's next tone comes after this one.
        let places = batch
            .targets()
            .iter()
            .map(|target| listeners[target.registration_id()].order.place())
            .collect::<Vec<_>>();
        let gateway_places = batch
            .gateway_targets()
            .iter()
            .map(|target| {
                let leg = gateway_legs.get(target.registration_id())?;
                Some((leg.clone(), leg.tone_order().place()))
            })
            .collect::<Vec<_>>();
        let started = match batch.record() {
            Ok(r) => r,
            Err(e) => {
                let _ = tx.send(Err(e));
                return;
            }
        };
        // The caller can expire during capture. Withhold its reply while
        // retaining responsibility for every already committed destination.
        let response = proof(&a).and_then(|p| {
            if !p.current() || a.invocation_cancellation().is_cancelled() {
                return Err(Error::forbidden());
            }
            Ok(reply(started))
        });
        let _ = tx.send(response);
        drop(a);
        drop(credential);
        // Only frozen metadata is queued. Each worker obtains fresh short-lived
        // source/recipient permission at actual IO and owns its physical cleanup.
        // Match Core's bounded scheduler; the approved 50-recipient profile fits
        // in one wave. Queued work still uses the original operation expiry.
        let mut deliveries = tokio::task::JoinSet::new();
        let mut recorded = true;
        for ((index, target), place) in batch.targets().iter().enumerate().zip(places) {
            if deliveries.len() == rvoip_core::orchestrator::dtmf_routing::MAX_ACTIVE_DTMF_SEQUENCES
            {
                recorded &= matches!(deliveries.join_next().await, Some(Ok(true)));
            }
            let listener = listeners
                .get(target.registration_id())
                .expect("frozen original registration")
                .clone();
            deliveries.spawn(self.clone().deliver_native_dtmf(
                source.clone(),
                listener,
                observed.clone(),
                batch.clone(),
                index,
                signal_expires_at,
                place,
            ));
        }
        for (target, leg) in batch.gateway_targets().iter().zip(gateway_places) {
            if deliveries.len() == rvoip_core::orchestrator::dtmf_routing::MAX_ACTIVE_DTMF_SEQUENCES
            {
                recorded &= matches!(deliveries.join_next().await, Some(Ok(true)));
            }
            let Some((leg, place)) = leg else {
                tracing::debug!("Original SIP DTMF registration is unavailable");
                recorded = false;
                continue;
            };
            deliveries.spawn(gateways::deliver(
                self.clone(),
                source.clone(),
                leg,
                observed.clone(),
                target.clone(),
                signal_expires_at,
                place,
            ));
        }
        // An uncertain/failed recipient must never abandon another recipient's
        // physical leases or captured outcome. Await every started worker before
        // settling; missing facts remain for the existing runtime recovery path.
        while let Some(result) = deliveries.join_next().await {
            recorded &= matches!(result, Ok(true));
        }
        if !recorded {
            return;
        }
        if let Err(error) = wait::record(&self.stop, signal_expires_at, |wake| {
            store.finish_native_dtmf_waiting(&batch, wake)
        })
        .await
        {
            tracing::debug!(code=%error.code, "Native DTMF settlement awaits recovery");
        }
    }
    async fn deliver_native_dtmf(
        self: Arc<Self>,
        source: Arc<Connection>,
        listener: Arc<Listener>,
        observed: NativeDtmfObservation,
        batch: Arc<NativeDtmfBatch>,
        index: usize,
        signal_expires_at: i64,
        place: order::Place,
    ) -> bool {
        let store = &self.media.store;
        let target = &batch.targets()[index];
        let deadline = wait::expiry(signal_expires_at).min(Instant::now() + Duration::from_secs(2));
        let policy = Arc::new(Policy {
            runtime: Arc::downgrade(&self).into(),
            deadline,
            source: source.clone(),
            target: listener,
            observed: observed.clone(),
            batch: batch.clone(),
            index,
            flight: Arc::new(Flight::default()),
            touched: Arc::new(AtomicBool::new(false)),
        });
        let cancel = self.stop.child_token();
        #[cfg(feature = "test-support")]
        let gate = self.tone_gate.lock().unwrap().clone();
        #[cfg(feature = "test-support")]
        if let Some(gate) = &gate {
            gate.stage_device(&policy.target);
        }
        let turn = place
            .begins(
                &self.tone_deliveries,
                [&self.stop, &policy.target.physical],
                deadline,
            )
            .await;
        let route = match &turn {
            Ok(_) => {
                self.prepare_original_dtmf_route(
                    &observed,
                    ConnectionId::from_string(target.origin().runtime_connection_id()),
                    &policy.target.physical,
                    deadline,
                    || !policy.target.registration.current(),
                )
                .await
            }
            Err(error) => Err(*error),
        };
        #[cfg(feature = "test-support")]
        let policy = {
            let mut policy = policy;
            if let Some(binding) = gate.and_then(|g| g.take_device()) {
                Arc::get_mut(&mut policy).expect("before dispatch").target = binding;
            }
            policy
        };
        let result = match route {
            Ok(route) => {
                self.core
                    .route_dtmf(&route, policy.clone(), cancel.clone(), deadline)
                    .await
            }
            Err(e) => {
                tracing::debug!(
                    ?e,
                    stage = "route-preparation",
                    "Native DTMF delivery refused"
                );
                Err(e)
            }
        };
        if let Err(error) = result {
            tracing::debug!(
                ?error,
                touched = policy.touched.load(Ordering::Acquire),
                stage = "route-outcome",
                "Native DTMF delivery stopped"
            );
        }
        cancel.cancel();
        // Core receipt/deadline can race physical cleanup. Close admission,
        // then wait until all actual writer leases have been destroyed.
        policy.flight.close();
        policy.flight.stopped().await;
        // The recipient is free again. Recording the outcome may take longer.
        drop(turn);
        let disposition = match result {
            Ok(()) => SubmissionDisposition::LocalSubmitted,
            Err(DtmfWriteError::OutcomeUnknown) => SubmissionDisposition::OutcomeUnknown,
            Err(_) if policy.touched.load(Ordering::Acquire) => {
                SubmissionDisposition::OutcomeUnknown
            }
            Err(_) => SubmissionDisposition::NotStarted,
        };
        let store = store.clone();
        settle(move |wake| {
            store.try_record_native_dtmf_outcome_waiting(&batch.targets()[index], disposition, wake)
        })
        .await
    }
}
/// Final IO lease destruction may race a callback's temporary reference.
/// Wait only on that exact receipt and destination. A failed append remains
/// with the writer recovery owner and never causes another physical write.
pub(crate) async fn settle(
    mut record: impl Fn(&mut connect_store::NativeRecoveryWait) -> Result<()> + Send + 'static,
) -> bool {
    loop {
        let Ok((result, mut wake, retained)) = tokio::task::spawn_blocking(move || {
            let mut wake = connect_store::NativeRecoveryWait::default();
            let result = record(&mut wake);
            (result, wake, record)
        })
        .await
        else {
            return false;
        };
        match result {
            Ok(()) => return true,
            Err(e) if e.code == "authority-busy" && wake.blocked() => {
                wake.released().await;
                record = retained;
            }
            Err(_) => return false,
        }
    }
}

#[derive(Default)]
pub(crate) struct Flight {
    pub(crate) state: Mutex<(bool, usize)>,
    pub(crate) changed: tokio::sync::Notify,
    closed: CancellationToken,
}

// Core may cancel or drop this waiter during a blocking journal admission.
// Only the pending reservation can be withdrawn. A job past its final guard
// still holds PendingFlight and the actual reader until commit or rollback.
struct PendingReservation(Arc<connect_store::session_signal::SignalReservation>);

impl Drop for PendingReservation {
    fn drop(&mut self) {
        self.0.withdraw();
    }
}
struct PendingFlight(Option<Arc<Flight>>);

impl Drop for PendingFlight {
    fn drop(&mut self) {
        if let Some(flight) = self.0.take() {
            flight.state.lock().unwrap_or_else(|e| e.into_inner()).1 -= 1;
            flight.changed.notify_waiters();
        }
    }
}

impl Flight {
    /// Count the reservation before dispatch. Even a dropped future must
    /// keep shutdown waiting for the real ordered commit. No flight lock
    /// survives the enqueue, IO wait or authority release.
    pub(crate) async fn reserve(
        self: &Arc<Self>,
        wake: &mut connect_store::NativeRecoveryWait,
        deadline: Instant,
        stop: &CancellationToken,
        physical: &CancellationToken,
        phone: Option<&crate::canonical_sip_signal::SipLeg>,
        action: impl FnOnce(
                &mut connect_store::NativeRecoveryWait,
                Arc<connect_store::session_signal::SignalReservation>,
            ) -> Result<()>
            + Send
            + 'static,
    ) -> std::result::Result<Result<()>, DtmfWriteError> {
        {
            let mut state = self.state.lock().map_err(|_| DtmfWriteError::Refused)?;
            if state.0 {
                return Err(DtmfWriteError::Refused);
            }
            state.1 += 1;
        }
        let ticket = PendingFlight(Some(self.clone()));
        let closed = self.closed.clone();
        let shutdown = stop.clone();
        let detached = physical.clone();
        // Do not keep a retired telephone allocation alive in the writer.
        // Its physical incarnation can end independently of native IO.
        use crate::canonical_sip_signal::SipLeg;
        let initial = match phone {
            Some(SipLeg::Initial(leg)) => Some(leg.cancel.clone()),
            _ => None,
        };
        let established = match phone {
            Some(SipLeg::Established(policy)) => Some(Arc::downgrade(policy)),
            _ => None,
        };
        let installed = match phone {
            Some(SipLeg::Installed(leg)) => Some(leg.presence()),
            _ => None,
        };
        let phone_retired = async {
            match phone {
                Some(SipLeg::Initial(leg)) => leg.cancel.cancelled().await,
                Some(SipLeg::Established(policy)) => policy.established_signal_retired().await,
                Some(SipLeg::Installed(leg)) => leg.retired().await,
                None => std::future::pending::<()>().await,
            }
        };
        let pending = PendingReservation(connect_store::session_signal::SignalReservation::new(
            deadline.into_std(),
            move || {
                !closed.is_cancelled()
                    && !shutdown.is_cancelled()
                    && !detached.is_cancelled()
                    && initial.as_ref().is_none_or(|token| !token.is_cancelled())
                    && established.as_ref().is_none_or(|weak| {
                        weak.upgrade()
                            .is_some_and(|policy| policy.established_signal_current())
                    })
                    && installed.as_ref().is_none_or(|present| present())
            },
        ));
        let admission = pending.0.clone();
        let mut waiter = std::mem::take(wake);
        let work = tokio::task::spawn_blocking(move || {
            let result = action(&mut waiter, admission);
            (ticket, waiter, result)
        });
        let (mut ticket, waiter, result) = tokio::select! {
            biased;
            _ = self.closed.cancelled() => return Err(DtmfWriteError::Refused),
            _ = stop.cancelled() => return Err(DtmfWriteError::Refused),
            _ = physical.cancelled() => return Err(DtmfWriteError::Refused),
            _ = phone_retired => return Err(DtmfWriteError::Refused),
            done = work => done.map_err(|_| DtmfWriteError::Refused)?,
        };
        *wake = waiter;
        if result.is_ok() {
            if self.state.lock().map_err(|_| DtmfWriteError::Refused)?.0
                || Instant::now() >= deadline
            {
                return Err(DtmfWriteError::Refused);
            }
            // The caller transfers the count directly to its IO lease
            // without another suspension point.
            ticket.0 = None;
        }
        Ok(result)
    }
    pub(crate) fn close(&self) {
        self.state.lock().unwrap_or_else(|p| p.into_inner()).0 = true;
        self.closed.cancel();
    }
    pub(crate) async fn stopped(&self) {
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if self.state.lock().unwrap_or_else(|p| p.into_inner()).1 == 0 {
                return;
            }
            changed.await;
        }
    }
}
struct LeaseOwner {
    read: Option<Arc<NativeDtmfRead>>,
    _owners: (MediaOwner, MediaOwner),
    flight: Arc<Flight>,
}
impl Drop for LeaseOwner {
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
pub(crate) struct Touch(pub(crate) Arc<AtomicBool>);
impl DtmfIoFence for Touch {
    fn poll(&self, io: &mut dyn FnMut() -> DtmfIoPoll) -> DtmfIoPoll {
        self.0.store(true, Ordering::Release);
        io()
    }
}
struct Policy {
    deadline: Instant,
    runtime: crate::back_reference::BackRef<Runtime>,
    source: Arc<Connection>,
    target: Arc<Listener>,
    observed: NativeDtmfObservation,
    batch: Arc<NativeDtmfBatch>,
    index: usize,
    flight: Arc<Flight>,
    touched: Arc<AtomicBool>,
}
impl Policy {
    fn acquire_native_body<'a>(
        &'a self,
        route: &'a DtmfRouteScope<'a>,
        native: &'a DtmfNativeWriteScope<'a>,
    ) -> crate::back_reference::Work<'a, std::result::Result<DtmfWriteLease, DtmfWriteError>> {
        Box::pin(async move {
            let runtime = self.runtime.upgrade().ok_or(DtmfWriteError::Refused)?;
            let target = &self.batch.targets()[self.index];
            let source = &self.source.origin;
            let recipient = &self.target.entry.origin;
            let actual = native.recipient;
            let wire = &self.batch.intent();
            tracing::debug!(
                stage = "native-scope",
                "Native DTMF writer acquiring current signal authority"
            );
            if route.source.connection().as_str() != source.runtime_connection_id()
                || route.recipient.connection().as_str() != recipient.runtime_connection_id()
                || route.source.session().as_str() != source.session_id()
                || route.recipient.session().as_str() != recipient.session_id()
                || route.source.participant().as_str() != source.participant_id()
                || route.recipient.participant().as_str() != recipient.participant_id()
                || route.source.conversation().as_str() != source.conversation_id()
                || route.recipient.conversation().as_str() != recipient.conversation_id()
                || route.intent != native.intent
                || route.observation != native.observation
                || route.intent.operation_id() != wire.operation_id
                || route.intent.digits() != self.observed.digits()
                || route.intent.duration_ms() != self.observed.duration_ms()
                || route.intent.method()
                    != match self.observed.method() {
                        rvoip_uctp::v2::native_dtmf::NativeDtmfMethod::Info => DtmfMethod::Info,
                        rvoip_uctp::v2::native_dtmf::NativeDtmfMethod::Rfc4733 => {
                            DtmfMethod::Rfc4733
                        }
                    }
                || route.observation.observation_id() != Some(self.observed.observation_id())
                || route.observation.received_at() != self.observed.received_at()
                || route.observation.kind() != DtmfSourceKind::Native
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
                    &self.target.entry.principal,
                )
                || !self.target.registration.current()
                || self.target.physical.is_cancelled()
                || runtime.stop.is_cancelled()
            {
                tracing::debug!(
                    stage = "native-scope",
                    "Native DTMF immutable scope refused"
                );
                return Err(DtmfWriteError::Refused);
            }
            let frame =
                Envelope::parse(native.wire_envelope).map_err(|_| DtmfWriteError::Refused)?;
            if frame.kind() != "dtmf.received"
                || frame.scope(Scope::Operation) != Some(wire.operation_id.as_str())
                || frame.scope(Scope::Conversation) != Some(recipient.conversation_id())
                || frame.scope(Scope::Session) != Some(recipient.session_id())
                || frame.scope(Scope::Connection) != Some(recipient.connection_id())
                || frame.original()["payload"]["digits"] != self.observed.digits()
                || frame.original()["payload"]["duration_ms"] != self.observed.duration_ms()
                || frame.original()["payload"]["source"] != "uctp-native"
                || frame.original()["payload"]["received_at"]
                    != serde_json::json!(self.observed.received_at())
            {
                tracing::debug!(
                    stage = "signed-frame",
                    "Native DTMF signed frame scope refused"
                );
                return Err(DtmfWriteError::Refused);
            }
            // Scene metadata carries no permission. Wait for its try-locks before
            // acquiring domain readers, so a queued authority writer can progress.
            // Actual IO still composes this original/current scene fence with the
            // subsequently acquired exact fresh source/recipient Store interval.
            let disclosure = self.observed.disclosure().ok_or(DtmfWriteError::Refused)?;
            let fence = wait::metadata(&runtime.stop, &self.target.physical, self.deadline, || {
                if !self.target.registration.current() {
                    return Err(DtmfWriteError::Refused);
                }
                runtime
                    .core
                    .native_dtmf_audience_fence(disclosure, actual)
                    .map_err(wait::audience_refused)
            })
            .await?;
            // The existing frame lease includes writer admission. A lock wake
            // must not restart it or extend the original route deadline.
            let mut deadline = self.deadline.min(
                Instant::now() + connect_store::session_signal::SignalReservation::FRAME_LEASE,
            );
            'reservation: loop {
                let mut wake = connect_store::NativeRecoveryWait::default();
                let read = loop {
                    if self
                        .flight
                        .state
                        .lock()
                        .map_err(|_| DtmfWriteError::Refused)?
                        .0
                        || runtime.stop.is_cancelled()
                        || Instant::now() >= deadline
                        || self.target.physical.is_cancelled()
                    {
                        return Err(DtmfWriteError::Refused);
                    }
                    match runtime
                        .media
                        .store
                        .try_native_dtmf_read_waiting(target, &mut wake)
                    {
                        Ok(v) => break v,
                        Err(e) if e.code == "authority-busy" => {
                            if !wait::released(&mut wake, &runtime.stop, deadline).await {
                                return Err(DtmfWriteError::Refused);
                            }
                        }
                        Err(error) => {
                            tracing::debug!(code=%error.code,stage="fresh-signal-read","Native DTMF admission refused");
                            return Err(DtmfWriteError::Refused);
                        }
                    }
                };
                let view = read.media().target();
                if actual.identity.as_str() != view.session.actor.identity_id
                    || actual.device.as_str() != view.device_id
                    || actual.endpoint.as_str() != view.connection.endpoint_id
                {
                    return Err(DtmfWriteError::Refused);
                }
                let source_view = read.media().source().ok_or(DtmfWriteError::Refused)?;
                let source_owner = self
                    .source
                    .owner(source_view, &self.source.principal, false)
                    .map_err(|error| {
                        tracing::debug!(
                            ?error,
                            stage = "source-owner",
                            "Native DTMF admission refused"
                        );
                        DtmfWriteError::Refused
                    })?;
                let target_owner = self
                    .target
                    .entry
                    .owner(view, &actual.principal, false)
                    .map_err(|error| {
                        tracing::debug!(
                            ?error,
                            stage = "recipient-owner",
                            "Native DTMF admission refused"
                        );
                        DtmfWriteError::Refused
                    })?;
                let source_owner = self
                    .source
                    .activation()
                    .map_err(|_| DtmfWriteError::Refused)?
                    .ok_or(DtmfWriteError::Refused)?
                    .current(source_owner)
                    .map_err(|error| {
                        tracing::debug!(
                            ?error,
                            stage = "source-activation",
                            "Native DTMF admission refused"
                        );
                        DtmfWriteError::Refused
                    })?;
                let target_owner = self
                    .target
                    .entry
                    .activation()
                    .map_err(|_| DtmfWriteError::Refused)?
                    .ok_or(DtmfWriteError::Refused)?
                    .current(target_owner)
                    .map_err(|error| {
                        tracing::debug!(
                            ?error,
                            stage = "recipient-activation",
                            "Native DTMF admission refused"
                        );
                        DtmfWriteError::Refused
                    })?;
                deadline = deadline.min(wait::expiry(read.expires_at()));

                let current = Arc::downgrade(&read);
                let stop = runtime.stop.clone();
                let physical = self.target.physical.clone();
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
                        &self.target.physical,
                        None,
                        move |wake, admission| {
                            store.try_start_native_dtmf_write_waiting(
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
                    Err(error) if error.code == "authority-busy" => {
                        // No write lease was issued. Release every reader and
                        // owner, then reacquire current rights after the wake.
                        drop(source_owner);
                        drop(target_owner);
                        drop(read);
                        if !wait::released(&mut wake, &runtime.stop, deadline).await {
                            return Err(DtmfWriteError::Refused);
                        }
                        continue 'reservation;
                    }
                    Err(error) => {
                        tracing::debug!(code=%error.code,stage="frame-reservation","Native DTMF reservation refused");
                        return Err(DtmfWriteError::Refused);
                    }
                }
                return DtmfWriteLease::new(
                    LeaseOwner {
                        read: Some(read),
                        _owners: (source_owner, target_owner),
                        flight: self.flight.clone(),
                    },
                    deadline,
                    move || {
                        current.upgrade().is_some_and(|r| r.current())
                            && !stop.is_cancelled()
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
