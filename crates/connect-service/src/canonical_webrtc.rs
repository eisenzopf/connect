//! Protected WebRTC signaling composition. An SDP answer is not media readiness.
use crate::{
    canonical_native::{OfferAttempt, OfferTransport, Reply},
    canonical_runtime::{Physical, Runtime},
    Service, StoreInvocationAuthority,
};
use async_trait::async_trait;
use connect_protocol::{
    provisioning::EndpointTransport, transitions::OperationState, Error, Result,
};
use connect_store::{
    NativeMediaOrigin, NativeMediaRead, NativeOfferLease, NativeOfferObservation,
    NativeOfferRuntimeObservation, Store,
};
use rvoip_core::{
    adapter::{ConnectionAdapter, EndReason},
    ids::{ConnectionId, ConversationId, SessionId},
    orchestrator::peer_native::{PeerNativeAuthority, PeerNativeAuthorityLease, PeerWebRtcIntent},
};
use rvoip_uctp::v2::{auth_dispatch::AuthorizedEnvelope, payloads::ConnectionAnswer};
use rvoip_webrtc::canonical::{CanonicalWebRtcAdapter, WebRtcPhysicalBinding};
use std::{sync::Arc, time::Duration};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
mod admission;
#[cfg(feature = "test-support")]
pub(crate) use admission::HeldStart;
mod flow;
mod gates;
mod ice;
mod offer;
pub(crate) mod pending;
pub(crate) use ice::ack_details as ice_ack_details;
pub(crate) mod recovery;
mod reserved_replacement;
mod retirement;
mod streams;
mod witness;
pub use reserved_replacement::ReservedReplacementVideo;
pub(crate) use streams::engine_error as rtc_engine_error;
pub use witness::OfferWitness;

/// One original reservation. The host takes physical custody synchronously.
/// It must not publish media or report operation success from SDP/DTLS alone.
pub struct Preparation {
    pub store: Arc<Store>,
    pub origin: Arc<NativeMediaOrigin>,
    pub attempt: OfferWitness,
    /// Immutable original offer/resource lifetime only. No domain reader may
    /// cross SDP, ICE or codec preparation; activation reacquires current Write.
    pub source: Arc<dyn ReplacementSource>,
    pub physical: CancellationToken,
    pub binding: Arc<WebRtcPhysicalBinding>,
    pub deadline: Instant,
}
/// Read-only current attribution for one prepared replacement. The service
/// supplies this from its original Store attempt, never from caller SDP claims.
#[derive(Clone)]
pub struct ReplacementOffer {
    pub participant_id: String,
    pub offer: serde_json::Value,
}
pub trait ReplacementSource: Send + Sync {
    /// Immutable Store-issued original setup class only; no media/ready grant.
    /// A JSON echo cannot opt a generic physical binding into this profile.
    fn reserved_public_video(&self) -> Option<Arc<ReservedReplacementVideo>> {
        None
    }
    fn offer(&self) -> Result<ReplacementOffer>;
    fn current(&self) -> Result<()>;
    fn release_invocation(&self);
}
pub struct ReplacementPreparation {
    pub source: Arc<dyn ReplacementSource>,
    pub physical: CancellationToken,
    pub binding: Arc<WebRtcPhysicalBinding>,
    pub deadline: Instant,
}
#[async_trait]
pub trait ReplacementAttempt: Send + Sync {
    async fn answer(&self, deadline: Instant) -> Result<ConnectionAnswer>;
    async fn shutdown(&self) -> Result<()>;
    async fn closed(&self) -> Result<()>;
}
#[async_trait]
pub trait Attempt: Send + Sync {
    fn original_attempt(&self) -> &OfferWitness;
    /// Release every retained originating reader after answer/refusal delivery.
    fn release_invocation(&self) {}
    /// Actual engine answer with selected stream codecs. The service checks the
    /// current canonical negotiation plan before admitting the signed write.
    async fn answer(&self, deadline: Instant) -> Result<ConnectionAnswer>;
    /// Joins the original worker; a cancelled observer must not detach cleanup.
    async fn shutdown(&self) -> Result<()>;
    /// A positively attributed peer failure. Cleanup and local cancellation
    /// alone do not qualify, including on drivers without a loss observer.
    async fn retirement_was_transport_loss(&self) -> bool {
        let _ = self.closed().await;
        false
    }
    /// Observes spontaneous transport retirement without requesting a new close.
    async fn closed(&self) -> Result<()>;
}
pub trait Host: Send + Sync {
    fn adapter(&self) -> Arc<CanonicalWebRtcAdapter>;
    /// Reserve deployment capacity without starting physical RTC resources.
    fn reserve_physical(
        &self,
        peer: &Arc<rvoip_core::peer_admission::PeerAdmission>,
        physical: CancellationToken,
    ) -> Result<Arc<WebRtcPhysicalBinding>>;
    /// Explicit SAME recorded public A/B setup. Default hosts refuse; never
    /// silently allocate a singleton/private receiver in place of fresh B.
    fn reserve_replacement_public_video(
        &self,
        _peer: &Arc<rvoip_core::peer_admission::PeerAdmission>,
        _physical: CancellationToken,
        _original: &ReservedReplacementVideo,
    ) -> Result<Arc<WebRtcPhysicalBinding>> {
        Err(Error::new(
            "unsupported-media-profile",
            "Public B reservation host is not configured",
        ))
    }
    /// Return an owner even on allocation refusal so the original lease remains
    /// available for attributed cleanup. This must not start another attempt.
    fn start(&self, preparation: Preparation) -> Arc<dyn Attempt>;
    /// Starts only the physical replacement reserved by its original Core ticket.
    /// The service retains the non-cloneable Store effect and cleanup custody.
    fn start_replacement(
        &self,
        _preparation: ReplacementPreparation,
    ) -> Result<Arc<dyn ReplacementAttempt>> {
        Err(Error::new(
            "unsupported-media-profile",
            "WebRTC replacement host is not configured",
        ))
    }
}
// Freeze the adapter installed in Core even when a trusted host delegates its
// construction to another component.
struct Installed {
    host: Arc<dyn Host>,
    adapter: Arc<CanonicalWebRtcAdapter>,
}
impl Host for Installed {
    fn adapter(&self) -> Arc<CanonicalWebRtcAdapter> {
        self.adapter.clone()
    }
    fn reserve_physical(
        &self,
        peer: &Arc<rvoip_core::peer_admission::PeerAdmission>,
        physical: CancellationToken,
    ) -> Result<Arc<WebRtcPhysicalBinding>> {
        self.host.reserve_physical(peer, physical)
    }
    fn reserve_replacement_public_video(
        &self,
        peer: &Arc<rvoip_core::peer_admission::PeerAdmission>,
        physical: CancellationToken,
        original: &ReservedReplacementVideo,
    ) -> Result<Arc<WebRtcPhysicalBinding>> {
        self.host
            .reserve_replacement_public_video(peer, physical, original)
    }
    fn start(&self, preparation: Preparation) -> Arc<dyn Attempt> {
        self.host.start(preparation)
    }
    fn start_replacement(
        &self,
        preparation: ReplacementPreparation,
    ) -> Result<Arc<dyn ReplacementAttempt>> {
        self.host.start_replacement(preparation)
    }
}
impl Service {
    /// Trusted startup composition only, before the first physical admission.
    /// This enables SDP control, not a media capability advertisement.
    pub fn install_canonical_webrtc(&self, host: Arc<dyn Host>) -> Result<()> {
        let runtime = self.canonical_runtime.get().ok_or_else(Error::forbidden)?;
        let closed = runtime
            .host_configuration_closed
            .lock()
            .map_err(|_| Error::storage())?;
        if *closed || runtime.stop.is_cancelled() {
            return Err(Error::forbidden());
        }
        if runtime.webrtc.get().is_some() {
            return Err(Error::new("conflict", "WebRTC host already installed"));
        }
        let adapter = host.adapter();
        runtime
            .core
            .register(adapter.clone())
            .map_err(|_| Error::forbidden())?;
        runtime
            .webrtc
            .set(Arc::new(Installed { host, adapter }))
            .map_err(|_| Error::new("conflict", "WebRTC host already installed"))
    }
}
struct InitialResourceSource {
    offer: ReplacementOffer,
    origin: Arc<NativeMediaOrigin>,
    admitted: std::sync::atomic::AtomicBool,
    binding: rvoip_core::relationships::ConnectionBinding,
    runtime: crate::back_reference::BackRef<Runtime>,
    physical: CancellationToken,
    deadline: Instant,
}
impl ReplacementSource for InitialResourceSource {
    fn offer(&self) -> Result<ReplacementOffer> {
        self.current()?;
        Ok(self.offer.clone())
    }
    fn current(&self) -> Result<()> {
        let runtime = self.runtime.upgrade().ok_or_else(Error::forbidden)?;
        if runtime.stop.is_cancelled() || self.physical.is_cancelled() {
            return Err(Error::forbidden());
        }
        if self.admitted.load(std::sync::atomic::Ordering::Acquire) {
            return if runtime
                .media
                .connection_lifetime_current(&self.origin, Some(&self.binding))?
            {
                Ok(())
            } else {
                Err(Error::forbidden())
            };
        }
        if !pending::current(&self.origin, self.deadline) {
            return Err(Error::forbidden());
        }
        Ok(())
    }
    fn release_invocation(&self) {}
}
#[derive(Default)]
struct Owned {
    lease: Option<OfferAttempt>,
    transport: Option<OfferTransport>,
    target_preparation: Option<crate::canonical_native::TargetPreparation>,
    attempt: Option<Arc<dyn Attempt>>,
    binding: Option<Arc<WebRtcPhysicalBinding>>,
    id: Option<ConnectionId>,
    reserved: bool,
    entry: Option<Arc<crate::canonical_media::Connection>>,
    controller: Option<Arc<rvoip_core::staged_streams::StreamController>>,
    peer: Option<Arc<rvoip_core::peer_admission::PeerAdmission>>,
    deadline: Option<Instant>,
    correlation: Option<String>,
    quarantined: Option<rvoip_core::staged_streams::QuarantinedInitialMedia>,
    resource_source: Option<Arc<InitialResourceSource>>,
}
impl Owned {
    fn lease(&self) -> Result<&OfferAttempt> {
        self.lease.as_ref().ok_or_else(Error::storage)
    }
}
// Preserve the existing owned Box and lexical await/drop boundary, while
// checking Send here instead of exposing this whole child coroutine to callers.
type OriginalWorker<'a, T> =
    std::pin::Pin<Box<dyn std::future::Future<Output = Result<T>> + Send + 'a>>;

impl Runtime {
    pub(crate) async fn webrtc_worker(
        self: Arc<Self>,
        a: Arc<AuthorizedEnvelope>,
        physical: Arc<Physical>,
        credential: String,
        tx: tokio::sync::oneshot::Sender<Result<Reply>>,
        operation_stop: CancellationToken,
    ) -> Result<()> {
        let mut owned = Owned::default();
        let handler_finished = a.invocation_cancellation();
        let start: OriginalWorker<'_, Reply> =
            Box::pin(self.webrtc_start(a, &physical, &credential, &mut owned, &operation_stop));
        let outcome = start.await;
        let succeeded = outcome.is_ok();
        // A signed end is handed to this owner, as on every other transport.
        // Closing the inbox answers a command that arrives too late.
        let ends = match (&owned.lease, &owned.entry) {
            (Some(OfferAttempt::Session(_)), Some(entry)) => Some(
                crate::canonical_native_streams::end::Custody(entry.physical_retirement.clone()),
            ),
            _ => None,
        };
        let mut explicit_end = None;
        let _ = tx.send(outcome);
        if let Some(attempt) = &owned.attempt {
            attempt.release_invocation();
        }
        // The dispatcher cancels this child when the original handler returns.
        // Release our Arc and every host read before observing actual resources.
        if let (Some(attempt), Some(_), Some(entry)) = (
            owned.attempt.clone(),
            &owned.resource_source,
            owned.entry.clone(),
        ) {
            if succeeded {
                let deadline = owned.deadline.unwrap_or_else(Instant::now);
                let finished = tokio::select! { biased;
                    _=self.stop.cancelled()=>false,
                    _=operation_stop.cancelled()=>false,
                    _=pending::withdrawn(&entry.origin)=>false,
                    _=physical.lifetime.cancelled()=>false,
                    _=tokio::time::sleep_until(deadline)=>false,
                    _=handler_finished.cancelled()=>true,
                };
                if finished {
                    let admission: OriginalWorker<'_, admission::Ready> =
                        Box::pin(self.webrtc_admit(
                            &mut owned,
                            physical.clone(),
                            &credential,
                            &operation_stop,
                        ));
                    match admission.await {
                        Ok(ready) => {
                            if let (Some(id), Some(entry)) = (&owned.id, &owned.entry) {
                                let observe = || match ready.current() {
                                    Ok(()) => Ok(true),
                                    Err(e) if e.code == "authority-busy" => Err(e),
                                    Err(error) => {
                                        tracing::debug!(target: "connect_service::canonical_webrtc::ready",
                                            connection=?id, code=%error.code, "RTC liveness observation retired original media");
                                        Ok(false)
                                    }
                                };
                                tokio::select! { biased;
                                    claim=self.await_browser_end(
                                        id, &physical, &operation_stop, entry, attempt.as_ref(),
                                        ends.as_ref(), owned.transport.as_ref(), &observe,
                                    )=>explicit_end=claim,
                                    never=self.follow_rtc_flow(
                                        id, &entry.physical_retirement, &physical.lifetime
                                    )=>match never {},
                                }
                            }
                        }
                        Err(e) => {
                            tracing::debug!(code=%e.code,"RTC original media admission refused")
                        }
                    }
                }
            }
        }
        drop(ends);
        self.retire_webrtc(owned, explicit_end).await
    }

    /// Follow one admitted browser until its media ends. A signed end issues
    /// exactly one Core call and keeps its claim for the release receipt.
    async fn await_browser_end(
        &self,
        id: &ConnectionId,
        physical: &Physical,
        stop: &CancellationToken,
        entry: &crate::canonical_media::Connection,
        attempt: &dyn Attempt,
        ends: Option<&crate::canonical_native_streams::end::Custody>,
        transport: Option<&OfferTransport>,
        live: &(dyn Fn() -> Result<bool> + Sync),
    ) -> Option<Box<dyn crate::canonical_native_streams::end::Claim>> {
        let mut locally_issued = false;
        loop {
            // Only the idle wait can lose to the driver closing by itself.
            // Our own end also closes the driver, before Core has answered.
            tokio::select! { biased;
                lost = attempt.retirement_was_transport_loss() => {
                    // Even a stale worker joins only its own adapter below.
                    if lost && !locally_issued && !self.stop.is_cancelled()
                        && !stop.is_cancelled() && !physical.lifetime.is_cancelled()
                        && !entry.physical_retirement.end.pending()
                        && self.media.entry(id).is_ok_and(|current|
                            Arc::ptr_eq(&entry.physical_retirement, &current.physical_retirement))
                    {
                        if let Some(transport) = transport {
                            if let Err(error) = transport.remote_ended(self,entry) {
                                tracing::debug!(code=%error.code, "Original RTC offer no longer owns the remote loss");
                            }
                        }
                    }
                    return None;
                },
                _ = self.follow_live_offer(
                    id, physical, Some(stop), &entry.physical_retirement, None, live
                ) => {},
            }
            let mut claim = ends?.0.end.take()?;
            let adapter = self.webrtc.get()?.adapter();
            if !adapter.is_connection_live(id)
                || stop.is_cancelled()
                || claim.begin(self, physical).is_err()
            {
                continue;
            }
            locally_issued = true;
            if self
                .core
                .end_connection(id.clone(), EndReason::Normal)
                .await
                .is_ok()
            {
                return Some(claim);
            }
            // The claim drops as uncertain. A browser that is still live
            // keeps this owner until something else ends it.
        }
    }
    async fn webrtc_start(
        self: &Arc<Self>,
        a: Arc<AuthorizedEnvelope>,
        physical: &Physical,
        credential: &str,
        owned: &mut Owned,
        operation_stop: &CancellationToken,
    ) -> Result<Reply> {
        let host = self.webrtc.get().ok_or_else(|| {
            Error::new(
                "unsupported-media-profile",
                "Canonical WebRTC media host is not configured",
            )
        })?;
        let authority = a
            .authority::<StoreInvocationAuthority>()
            .ok_or_else(Error::forbidden)?;
        physical.validate(&a, authority)?;
        let proof = authority.peer_guard().ok_or_else(Error::forbidden)?;
        let intent = crate::canonical_native::intent(a.envelope())?;
        if physical.binding.transport() != rvoip_core::Transport::WebSocket
            || intent.endpoint_transport()? != EndpointTransport::Webrtc
        {
            return Err(Error::forbidden());
        }
        let base = crate::canonical_native::base_profile()?;
        let (record, prepared_offer) = match owned
            .start(self, &a, physical, credential, proof, &base, operation_stop)
            .await?
        {
            offer::Setup::Replay(reply) => return Ok(reply),
            offer::Setup::Issue(record, prepared) => (record, prepared),
        };
        let started = Instant::now();
        let deadline = crate::canonical_native::offer_deadline(
            owned.lease()?.expires_at(),
            started,
            chrono::Utc::now(),
        )?
        .min(started + Duration::from_secs(30));
        owned.deadline = Some(deadline);
        owned.correlation = Some(a.envelope().id().to_owned());
        // Origin issuance uses the exact current originating invocation fence.
        // Every suspension retains the original lease in the outer worker.
        // Borrow only the original lease across this wait. Owned also holds a
        // move-only quarantined candidate; it is not shared across workers.
        let lease = owned.lease()?;
        let origin = self
            .native_preflight(&a, deadline, || {
                lease.origin(&self.media.store, credential, proof)
            })
            .await?;
        let read = match self
            .native_preflight(&a, deadline, || {
                self.media
                    .store
                    .native_media_read_with_peer(&origin, None, proof)
            })
            .await
        {
            Ok(read) => Arc::new(read),
            Err(error) => {
                return Err(error);
            }
        };
        let peer = a.peer_admission().ok_or_else(Error::forbidden)?.clone();
        self.attach_until(
            &read.target().session,
            a.principal(),
            peer.clone(),
            authority.retained(),
            deadline,
            &a.invocation_cancellation(),
        )
        .await?;
        let entry = self
            .media
            .register(origin.clone(), a.principal().clone(), &base, &read)
            .map_err(|_| Error::forbidden())?;
        let id = ConnectionId::from_string(origin.runtime_connection_id().to_owned());
        // Register cleanup custody before any reservation/configuration can fail.
        owned.id = Some(id.clone());
        entry.physical_retirement.bind(&physical.lifetime);
        owned.entry = Some(entry.clone());
        owned.peer = Some(peer.clone());
        owned.register_offer(self, physical, prepared_offer, &read)?;
        if operation_stop.is_cancelled() {
            return Err(Error::forbidden());
        }
        let binding = host.reserve_physical(&peer, physical.lifetime.child_token())?;
        owned.binding = Some(binding.clone());
        let owner = entry
            .owner(read.target(), a.principal(), false)
            .map_err(|_| Error::forbidden())?;
        let view = Preparing {
            authority: PeerNativeAuthority {
                actor: owner.member,
                endpoint: owner.endpoint,
                may_prepare: true,
            },
            _read: read.clone(),
        };
        let prepared = self
            .core
            .prepare_peer_webrtc_connection(
                peer.clone(),
                a.principal(),
                PeerWebRtcIntent {
                    session: SessionId::from_string(origin.session_id().to_owned()),
                    connection: id.clone(),
                },
                &view,
                binding.clone(),
            )
            .map_err(|_| Error::forbidden())?;
        // Only a successful preparation proves custody of this Core route.
        // A refusal must never end an unrelated conflicting route.
        owned.reserved = true;
        prepared
            .retain(a.principal(), &view)
            .map_err(|_| Error::forbidden())?;
        let invocation = crate::canonical_media::Invocation {
            policy: self.media.clone(),
            connection: entry.clone(),
            authorized: a.clone(),
            resumed: None,
            read: read.clone(),
            participant_revision: self
                .participant_revision_until(
                    &SessionId::from_string(origin.session_id().to_owned()),
                    deadline,
                    &a.invocation_cancellation(),
                )
                .await?,
        };
        // Bound the controller by this exact selected program, rather than
        // the former single-audio constant or an untrusted advertised ceiling.
        let maximum_ports = entry.plan.selected().len();
        if !(1..=2).contains(&maximum_ports) {
            return Err(Error::new(
                "unsupported-media-profile",
                "RTC requires one audio stream and an optional VP8 camera",
            ));
        }
        let (controller, activation) = host
            .adapter()
            .configure_media(
                &id,
                a.principal().clone(),
                ConversationId::from_string(origin.conversation_id().to_owned()),
                self.media.clone(),
                maximum_ports,
                &invocation,
            )
            .map_err(|_| Error::forbidden())?;
        owned.controller = Some(controller.clone());
        entry
            .set_activation(Arc::new(crate::canonical_replacement::Activation::WebRtc(
                activation,
            )))
            .map_err(|_| Error::forbidden())?;
        owned.quarantined = Some(
            controller
                .stage_initial_selected_with_held(
                    entry.plan.selected(),
                    deadline,
                    physical.lifetime.child_token(),
                    Arc::new(invocation),
                )
                .await
                .map_err(|_| Error::forbidden())?,
        );
        let participant = origin.participant_id().to_owned();
        let source = Arc::new(InitialResourceSource {
            offer: ReplacementOffer {
                participant_id: participant.clone(),
                offer: read.target().offer.clone(),
            },
            origin: origin.clone(),
            admitted: std::sync::atomic::AtomicBool::new(false),
            binding: entry.lifetime_binding().map_err(|_| Error::forbidden())?,
            runtime: Arc::downgrade(self).into(),
            physical: physical.lifetime.child_token(),
            deadline,
        });
        drop(view);
        drop(read);
        let streams = entry
            .plan
            .selected()
            .iter()
            .map(|s| s.requested.logical_id.as_str().to_owned())
            .collect();
        let original = Arc::try_unwrap(a)
            .map_err(|_| Error::new("conflict", "Original RTC invocation still retained"))?;
        let OfferAttempt::Session(operation) = owned.lease()? else {
            return Err(Error::forbidden());
        };
        let a = Arc::new(
            original
                .into_pending_offer_preparation(
                    participant.clone(),
                    streams,
                    deadline,
                    operation.clone(),
                )
                .map_err(|_| Error::forbidden())?,
        );
        owned.resource_source = Some(source.clone());
        let witness = OfferWitness::issue(&origin, &binding, owned.lease()?)?;
        let attempt = host.start(Preparation {
            store: self.media.store.clone(),
            origin: origin.clone(),
            attempt: witness,
            source,
            physical: physical.lifetime.child_token(),
            binding: binding.clone(),
            deadline,
        });
        if !attempt.original_attempt().matches(&origin, &binding) {
            return Err(Error::forbidden());
        }
        owned.attempt = Some(attempt.clone());
        let answer = tokio::select! {
            biased;
            _=self.stop.cancelled()=>return Err(Error::forbidden()),
            _=operation_stop.cancelled()=>return Err(Error::forbidden()),
            _=pending::withdrawn(&entry.origin)=>return Err(Error::forbidden()),
            _=physical.lifetime.cancelled()=>return Err(Error::forbidden()),
            _=tokio::time::sleep_until(deadline)=>return Err(Error::new("timeout","WebRTC answer deadline")),
            answer=attempt.answer(deadline)=>answer?,
        };
        let payload = serde_json::to_value(answer).map_err(|_| Error::storage())?;
        crate::peer_authority::validate_webrtc_resource_answer(
            &payload,
            &entry.plan,
            Some(&participant),
        )?;
        let envelope = crate::canonical::reply(a.envelope(), "connection.answer", payload)
            .map_err(|_| Error::forbidden())?;
        // Validation and SDP gathering may race withdrawal.
        owned
            .resource_source
            .as_ref()
            .ok_or_else(Error::forbidden)?
            .current()?;
        if operation_stop.is_cancelled() {
            return Err(Error::forbidden());
        }
        a.answer_offer(envelope, deadline)
            .await
            .map_err(|_| Error::forbidden())?;
        Ok(Reply {
            record,
            answered: true,
        })
    }
}

struct Preparing {
    authority: PeerNativeAuthority,
    _read: Arc<NativeMediaRead>,
}
impl PeerNativeAuthorityLease for Preparing {
    fn authority(&self) -> &PeerNativeAuthority {
        &self.authority
    }
}
