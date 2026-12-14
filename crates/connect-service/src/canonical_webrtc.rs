//! Protected WebRTC signaling composition. An SDP answer is not media readiness.
use crate::{
    canonical_native::Reply,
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
mod gates;
mod ice;
pub(crate) use ice::ack_details as ice_ack_details;
mod reserved_replacement;
mod streams;
pub use reserved_replacement::ReservedReplacementVideo;

/// One original Store-issued attempt; the host must take custody synchronously.
/// It must not publish media or report operation success from SDP/DTLS alone.
pub struct Preparation {
    pub store: Arc<Store>,
    pub origin: Arc<NativeMediaOrigin>,
    pub attempt: NativeOfferLease,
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
    fn original_attempt(&self) -> &NativeOfferLease;
    /// Release every retained originating reader after answer/refusal delivery.
    fn release_invocation(&self) {}
    /// Actual engine answer with selected stream codecs. The service checks the
    /// current canonical negotiation plan before admitting the signed write.
    async fn answer(&self, deadline: Instant) -> Result<ConnectionAnswer>;
    /// Joins the original worker; a cancelled observer must not detach cleanup.
    async fn shutdown(&self) -> Result<()>;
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
    runtime: std::sync::Weak<Runtime>,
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
        if Instant::now() >= self.deadline {
            return Err(Error::forbidden());
        }
        Ok(())
    }
    fn release_invocation(&self) {}
}
#[derive(Default)]
struct Owned {
    lease: Option<NativeOfferLease>,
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
    fn lease(&self) -> Result<&NativeOfferLease> {
        self.attempt
            .as_ref()
            .map(|a| a.original_attempt())
            .or(self.lease.as_ref())
            .ok_or_else(Error::storage)
    }
}
// Retirement retains only the original attempt identity after physical close.
// A quarantined resource plan is single-owner Send state and must not be shared
// merely to record an already observed retirement.
struct Retired {
    lease: Option<NativeOfferLease>,
    attempt: Option<Arc<dyn Attempt>>,
    id: Option<ConnectionId>,
}
impl Retired {
    fn lease(&self) -> Result<&NativeOfferLease> {
        self.attempt
            .as_ref()
            .map(|attempt| attempt.original_attempt())
            .or(self.lease.as_ref())
            .ok_or_else(Error::storage)
    }
}
struct Closed<'a>(&'a Retired);
impl NativeOfferRuntimeObservation for Closed<'_> {
    fn observe(&self) -> Result<NativeOfferObservation> {
        let a = self.0.lease()?;
        Ok(NativeOfferObservation::Retired {
            runtime_connection_id: a.runtime_connection_id().into(),
            generation: a.generation(),
        })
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
    ) -> Result<()> {
        let mut owned = Owned::default();
        let handler_finished = a.invocation_cancellation();
        let start: OriginalWorker<'_, Reply> =
            Box::pin(self.webrtc_start(a, &physical, &credential, &mut owned));
        let outcome = start.await;
        let succeeded = outcome.is_ok();
        let _ = tx.send(outcome);
        if let Some(attempt) = &owned.attempt {
            attempt.release_invocation();
        }
        // The dispatcher cancels this child when the original handler returns.
        // Release our Arc and every host read before observing actual resources.
        if let Some(attempt) = owned.attempt.clone() {
            if succeeded {
                let deadline = owned.deadline.unwrap_or_else(Instant::now);
                let finished = tokio::select! { biased;
                    _=self.stop.cancelled()=>false,
                    _=physical.lifetime.cancelled()=>false,
                    _=tokio::time::sleep_until(deadline)=>false,
                    _=handler_finished.cancelled()=>true,
                };
                if finished {
                    let mut reconciled_role = None;
                    let admission: OriginalWorker<'_, admission::Ready> =
                        Box::pin(self.webrtc_admit(&mut owned, physical.clone(), &credential));
                    match admission.await {
                        Ok(ready) => loop {
                            tokio::select! { biased;
                                _=self.stop.cancelled()=>break,
                                _=physical.lifetime.cancelled()=>break,
                                _=attempt.closed()=>break,
                                _=tokio::time::sleep(Duration::from_millis(100))=>{},
                            }
                            match ready.current() {
                                Ok(()) => {}
                                Err(e) if e.code == "authority-busy" => continue,
                                Err(error) => {
                                    tracing::debug!(target: "connect_service::canonical_webrtc::ready",
                                        connection=?owned.id, code=%error.code, "RTC idle observation retired original media");
                                    break;
                                }
                            }
                            // Project the latest durable Session role under its
                            // own bounded current read; no offer reader survives
                            // into this idle loop or becomes role authority.
                            if let Some(id) = &owned.id {
                                self.reconcile_connection_role_generation(id, &mut reconciled_role)
                                    .await;
                            }
                        },
                        Err(e) => {
                            tracing::debug!(code=%e.code,"RTC original media admission refused")
                        }
                    }
                }
            }
        }
        // Release an unactivated plan's original inflight permit before the
        // adapter drains its controller. Physical owners remain retained below.
        drop(owned.quarantined.take());
        if let Some(attempt) = &owned.attempt {
            // The original owner confirms actual RTC close. A missing confirmation
            // cannot produce a durable retirement fact or release its owned capacity.
            if attempt.shutdown().await.is_err() {
                return Err(Error::new(
                    "shutdown-incomplete",
                    "Original RTC retirement is not confirmed",
                ));
            }
        }
        if let Some(binding) = &owned.binding {
            if binding.shutdown().await.is_err() {
                return Err(Error::new(
                    "shutdown-incomplete",
                    "Original RTC retirement is not confirmed",
                ));
            }
        }
        if let Some(id) = &owned.id {
            let Some(host) = self.webrtc.get() else {
                return Err(Error::new(
                    "shutdown-incomplete",
                    "Original RTC retirement is not confirmed",
                ));
            };
            if owned.reserved
                && host
                    .adapter()
                    .end(id.clone(), EndReason::Normal)
                    .await
                    .is_err()
            {
                return Err(Error::new(
                    "shutdown-incomplete",
                    "Original RTC retirement is not confirmed",
                ));
            }
            if owned.reserved && host.adapter().is_connection_live(id) {
                return Err(Error::new(
                    "shutdown-incomplete",
                    "Original RTC retirement is not confirmed",
                ));
            }
            if let Some(entry) = &owned.entry {
                entry.physical_retirement.before_detach(&self.stop).await;
                self.media.remove_physical(id, &entry.physical_retirement);
            }
        }
        if owned.lease().is_err() {
            return Ok(());
        }
        let retirement = owned.entry.as_ref().map(|e| e.physical_retirement.clone());
        let retired = Retired {
            lease: owned.lease.take(),
            attempt: owned.attempt.take(),
            id: owned.id.take(),
        };
        // Physical shutdown and absence were checked above. Drop any remaining
        // unactivated plan before sharing immutable retirement custody.
        drop(owned);
        let owned = Arc::new(retired);
        let mut cleanup_cutoff = None;
        let cleanup_started = Instant::now();
        let mut cleanup_retries = 0_u64;
        let mut previous_code: Option<String> = None;
        let mut retry_diagnostics = 0_u8;
        loop {
            if let Err(error) = self.check_custodian_stop_deadline(&mut cleanup_cutoff) {
                tracing::debug!(
                    target: "connect_service::runtime_retention",
                    stage = "durable-retirement-stop-cutoff",
                    connection = ?owned.id,
                    code = %error.code,
                    retries = cleanup_retries,
                    previous_code = previous_code.as_deref().unwrap_or("none"),
                    elapsed_ms = cleanup_started.elapsed().as_millis(),
                    "RTC offer cleanup stage"
                );
                return Err(error);
            }
            let store = self.media.store.clone();
            let owner = owned.clone();
            let budget = Duration::from_millis(500);
            let remaining = cleanup_cutoff
                .map(|cutoff| cutoff.saturating_duration_since(Instant::now()))
                .unwrap_or(budget);
            // The same bounded wait covers blocking-pool queueing, SQL and
            // authority admission. It never renews the original stop cutoff.
            let wait = connect_store::AuthorityWait::new(remaining.min(budget));
            let settled = crate::runtime_retention::spawn_blocking(
                crate::runtime_retention::Kind::WebRtcRetirement,
                move || {
                    store.settle_native_offer_cleanup_with_wait(
                        owner.lease()?,
                        &Closed(&owner),
                        &wait,
                    )
                },
            )
            .await;
            let code = match settled {
                Ok(Ok(())) => {
                    if let Some(token) = &retirement {
                        token.committed();
                    }
                    tracing::debug!(
                        target: "connect_service::runtime_retention",
                        stage = "durable-retirement-recorded",
                        connection = ?owned.id,
                        retries = cleanup_retries,
                        elapsed_ms = cleanup_started.elapsed().as_millis(),
                        "RTC offer cleanup stage"
                    );
                    break;
                }
                Ok(Err(error)) => error.code,
                Err(_) => "join-error".into(),
            };
            cleanup_retries = cleanup_retries.saturating_add(1);
            // Diagnose the first refusal and code changes, at most eight rows
            // per original owner. This cap bounds logging only, never custody.
            if previous_code.as_ref() != Some(&code) && retry_diagnostics < 8 {
                tracing::debug!(
                    target: "connect_service::runtime_retention",
                    stage = "durable-retirement-retry",
                    connection = ?owned.id,
                    code = %code,
                    retries = cleanup_retries,
                    "RTC offer cleanup stage"
                );
                retry_diagnostics += 1;
            }
            previous_code = Some(code);
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        Ok(())
    }
    async fn webrtc_start(
        self: &Arc<Self>,
        a: Arc<AuthorizedEnvelope>,
        physical: &Physical,
        credential: &str,
        owned: &mut Owned,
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
        let record = self.media.store.prepare_native_offer_with_peer(
            credential,
            proof,
            Some(EndpointTransport::Webrtc),
        )?;
        if record.state != OperationState::Accepted {
            return Ok(Reply {
                record,
                answered: false,
            });
        }
        let Some((lease, record)) = self
            .media
            .store
            .begin_native_offer_with_peer(credential, proof)?
        else {
            return Ok(Reply {
                record: self.media.store.prepare_native_offer_with_peer(
                    credential,
                    proof,
                    Some(EndpointTransport::Webrtc),
                )?,
                answered: false,
            });
        };
        // Retain the non-cloneable original lease before the first suspension.
        owned.lease = Some(lease);
        let remaining =
            (owned.lease()?.expires_at() - chrono::Utc::now().timestamp()).max(0) as u64;
        let deadline = Instant::now() + Duration::from_secs(remaining.min(30));
        owned.deadline = Some(deadline);
        owned.correlation = Some(a.envelope().id().to_owned());
        // Origin issuance uses the exact current originating invocation fence.
        // Every suspension retains the original lease in the outer worker.
        // Borrow only the original lease across this wait. Owned also holds a
        // move-only quarantined candidate; it is not shared across workers.
        let lease = owned.lease()?;
        let origin = self
            .native_preflight(&a, deadline, || {
                self.media
                    .store
                    .native_media_origin_with_peer(credential, proof, lease)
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
        let base = crate::canonical_native::base_profile()?;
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
            runtime: Arc::downgrade(self),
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
        let a = Arc::new(
            Arc::try_unwrap(a)
                .map_err(|_| Error::new("conflict", "Original RTC invocation still retained"))?
                .into_resource_preparation(participant.clone(), streams, deadline)
                .map_err(|_| Error::forbidden())?,
        );
        owned.resource_source = Some(source.clone());
        let attempt = host.start(Preparation {
            store: self.media.store.clone(),
            origin,
            attempt: owned.lease.take().ok_or_else(Error::storage)?,
            source,
            physical: physical.lifetime.child_token(),
            binding,
            deadline,
        });
        owned.attempt = Some(attempt.clone());
        let answer = tokio::select! {
            biased;
            _=self.stop.cancelled()=>return Err(Error::forbidden()),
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
