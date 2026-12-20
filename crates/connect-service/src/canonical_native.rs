//! One owned native exchange, real engine observations and isolated cleanup.
mod attempt;
mod custody;
mod running;
use attempt::Attempt;
pub(crate) use attempt::{Attempt as OfferAttempt, Decision as OfferDecision};
pub(crate) use running::finish_journal;
pub(crate) use running::Running;
pub(crate) use transport::{deadline as offer_deadline, Transport as OfferTransport};
mod negotiation;
mod refusal;
mod retirement;
mod target;
mod transport;
mod worker;
pub(crate) mod workers;
use crate::{
    canonical_media::{Invocation, PhysicalRetirement},
    canonical_runtime::{Physical, Runtime},
    StoreInvocationAuthority,
};
use connect_protocol::transitions::{OperationRecord, OperationState};
use connect_protocol::{Error, Result};
use connect_store::{
    NativeOfferLease, NativeOfferObservation, NativeOfferPreflightRefusal,
    NativeOfferRuntimeObservation, NativeReadyObservation,
};
use rvoip_core::{
    adapter::ConnectionAdapter,
    ids::{ConnectionId, ConversationId, ParticipantId, SessionId},
    orchestrator::peer_native::{PeerNativeAuthority, PeerNativeAuthorityLease, PeerNativeIntent},
    participant_transitions::{ParticipantChange, ParticipantMutation},
    staged_streams::{MediaOwner, StreamController},
    stream_lifecycle::{EndpointMediaCapabilities, MediaCapability, MediaFormat, Medium},
};
use rvoip_uctp::{
    staged_media::StagedRtpScope,
    v2::{
        auth_dispatch::AuthorizedEnvelope,
        native_negotiation::{NativeMediaActivation, NativeMediaProfile},
        Scope,
    },
};
use std::{sync::Arc, time::Duration};
use tokio::time::Instant;
// Preserve the existing owned Box and lexical poll/drop boundary. Check Send
// here without exposing the complete child coroutine shape to its caller.
// This is control-plane ownership only, never a media permission or new task.
type OriginalWorker<'a, T> =
    std::pin::Pin<Box<dyn std::future::Future<Output = Result<T>> + Send + 'a>>;

/// Preserve temporary metadata unavailability while installing observers on an
/// already admitted original route. The caller retains its original deadline;
/// no negotiation, media effect, or physical writer is repeated by this retry.
pub(crate) fn registration_error(
    error: rvoip_uctp::v2::native_negotiation::NativeOfferError,
) -> Error {
    use rvoip_uctp::v2::{auth_dispatch::DispatchError, native_negotiation::NativeOfferError};
    match error {
        NativeOfferError::NotReady
        | NativeOfferError::Dispatch(DispatchError::StorageUnavailable) => {
            Error::new("authority-busy", "Native observer metadata is busy")
        }
        _ => Error::forbidden(),
    }
}
pub(crate) fn intent(
    e: &rvoip_uctp::v2::Envelope,
) -> Result<connect_protocol::connection_control::OfferIntent> {
    if e.kind() != "connection.offer" || e.scope(Scope::Reply).is_some() {
        return Err(Error::forbidden());
    }
    let required = |scope| {
        e.scope(scope)
            .map(str::to_owned)
            .ok_or_else(|| Error::new("invalid-request", "Native offer scopes are required"))
    };
    let mut intent = connect_protocol::connection_control::OfferIntent {
        operation_id: required(Scope::Operation)?,
        conversation_id: required(Scope::Conversation)?,
        session_id: required(Scope::Session)?,
        connection_id: required(Scope::Connection)?,
        by_participant: e.original()["payload"]["by_participant"]
            .as_str()
            .map(str::to_owned),
        expected_revision: e.expected_revision(),
        offer: e.original()["payload"].clone(),
    };
    intent.normalize()?;
    Ok(intent)
}
fn denied<T>(_: T) -> Error {
    Error::forbidden()
}
fn proof(a: &AuthorizedEnvelope) -> Result<&connect_store::PeerAuthorityGuard> {
    a.authority::<StoreInvocationAuthority>()
        .and_then(|a| a.peer_guard())
        .ok_or_else(Error::forbidden)
}
pub(crate) fn base_profile() -> Result<NativeMediaProfile> {
    use rvoip_core::capability::AssuranceLevel;
    let encoded = |name: &str, clock_rate_hz, channels| MediaFormat::Encoded {
        name: name.into(),
        clock_rate_hz,
        channels,
        fmtp: None,
    };
    let caps = vec![
        MediaCapability {
            medium: Medium::Audio,
            formats: vec![
                encoded("opus", 48000, 1),
                encoded("pcmu", 8000, 1),
                encoded("pcma", 8000, 1),
            ],
        },
        MediaCapability {
            medium: Medium::Video,
            formats: vec![encoded("vp8", 90000, 0)],
        },
        MediaCapability {
            medium: Medium::Screen,
            formats: vec![encoded("vp8", 90000, 0)],
        },
        MediaCapability {
            medium: Medium::Data,
            formats: vec![
                MediaFormat::ReliableOrdered(rvoip_core::capability::DataProtocol::Text),
                MediaFormat::ReliableOrdered(rvoip_core::capability::DataProtocol::Json),
                MediaFormat::ReliableOrdered(rvoip_core::capability::DataProtocol::Binary),
            ],
        },
    ];
    NativeMediaProfile::new(
        EndpointMediaCapabilities {
            send: caps.clone(),
            receive: caps,
            max_streams: 32,
            renegotiation: true,
        },
        AssuranceLevel::Identified,
        AssuranceLevel::Identified,
    )
    // The canonical host installs the signed native lifecycle writer. This
    // advertises support only: the original peer offer and confirmation must
    // both select the profile before any packet tag or feedback IO is enabled.
    .map(NativeMediaProfile::with_video_feedback)
    .map_err(denied)
}
struct Preparing {
    authority: PeerNativeAuthority,
    _read: Arc<connect_store::NativeMediaRead>,
}
impl PeerNativeAuthorityLease for Preparing {
    fn authority(&self) -> &PeerNativeAuthority {
        &self.authority
    }
}
struct Ready {
    native: Arc<NativeMediaActivation>,
    controller: Arc<StreamController>,
    owner: MediaOwner,
    runtime: Arc<Runtime>,
    physical: Arc<Physical>,
    expected: NativeReadyObservation,
    bindings: Vec<connect_protocol::native_streams::CodecBinding>,
}
impl NativeOfferRuntimeObservation for Ready {
    fn bindings(&self) -> Result<Vec<connect_protocol::native_streams::CodecBinding>> {
        self.observe()?;
        Ok(self.bindings.clone())
    }
    fn observe(&self) -> Result<NativeOfferObservation> {
        if self.physical.lifetime.is_cancelled()
            || self.controller.revision() != self.expected.stream_revision
        {
            return Err(Error::forbidden());
        }
        let owner = self.native.current(self.owner.clone()).map_err(denied)?;
        if owner.connection.connection().as_str() != self.expected.runtime_connection_id
            || owner.connection.generation() != self.expected.generation
            || self.native.confirmed_generation() != Some(self.expected.generation)
        {
            return Err(Error::forbidden());
        }
        let session = self
            .runtime
            .core
            .session(&SessionId::from_string(self.expected.session_id.clone()))
            .ok_or_else(Error::forbidden)?;
        let session = session
            .try_read()
            .map_err(|_| Error::new("authority-busy", "Managed Session observation is busy"))?;
        if !session.connections.contains_key(&ConnectionId::from_string(
            self.expected.runtime_connection_id.clone(),
        )) {
            return Err(Error::forbidden());
        }
        Ok(NativeOfferObservation::Ready(self.expected.clone()))
    }
}
pub(crate) struct Absent {
    pub(crate) natives: Vec<Arc<dyn rvoip_core::adapter::ConnectionAdapter>>,
    pub(crate) id: ConnectionId,
    pub(crate) generation: u64,
}
pub(crate) struct Recovery(pub(crate) [Arc<rvoip_uctp::v2::native::CanonicalNativeAdapter>; 2]);
impl connect_store::NativeOfferRecoveryObservation for Recovery {
    fn observe_retired(&self, id: &str, generation: u64) -> Result<NativeOfferObservation> {
        let id = ConnectionId::from_string(id.to_owned());
        if self.0.iter().any(|native| native.is_connection_live(&id)) {
            return Err(Error::new(
                "reconciliation-required",
                "Native route cleanup is not confirmed",
            ));
        }
        Ok(NativeOfferObservation::Retired {
            runtime_connection_id: id.as_str().into(),
            generation,
        })
    }
}
impl NativeOfferRuntimeObservation for Absent {
    fn observe(&self) -> Result<NativeOfferObservation> {
        if self
            .natives
            .iter()
            .any(|native| native.is_connection_live(&self.id))
        {
            return Err(Error::new(
                "reconciliation-required",
                "Native route cleanup is not confirmed",
            ));
        }
        Ok(NativeOfferObservation::Retired {
            runtime_connection_id: self.id.as_str().into(),
            generation: self.generation,
        })
    }
}
struct OfferCustody {
    transport: Option<transport::Transport>,
    lease: Attempt,
    retirement: Option<Arc<PhysicalRetirement>>,
}

pub(crate) struct Reply {
    pub record: OperationRecord,
    pub answered: bool,
}
impl Runtime {
    pub(crate) fn native_offer_intake(
        &self,
    ) -> Result<std::sync::MutexGuard<'_, crate::canonical_runtime::ControlWork>> {
        let mut work = self.work.lock().map_err(|_| Error::storage())?;
        self.reap_control_work(&mut work);
        if self.stop.is_cancelled()
            || work.len() >= self.media.store.limits().connections.saturating_mul(2)
        {
            return Err(Error::new(
                "busy",
                "Native connection workers are at capacity",
            ));
        }
        Ok(work)
    }

    pub(crate) async fn native_offer(
        self: &Arc<Self>,
        a: Arc<AuthorizedEnvelope>,
        physical: Arc<Physical>,
        credential: String,
    ) -> Result<Reply> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let runtime = self.clone();
        let ordinary = a.envelope().original()["payload"]
            .get("replacement_preparation")
            .is_none();
        {
            let mut work = self.native_offer_intake()?;
            let registration = if ordinary {
                let connection = a
                    .envelope()
                    .scope(Scope::Connection)
                    .ok_or_else(Error::forbidden)?;
                let session = attempt::ordinary(&a)
                    && (physical.binding.transport() != rvoip_core::Transport::WebSocket
                        || proof(&a)?.admitted_session_offer());
                let limit = self.media.store.limits().connections;
                let registration = if session {
                    self.native_workers
                        .register_session(connection, limit, &self.stop)?
                } else {
                    self.native_workers
                        .register(connection, limit, &self.stop)?
                };
                if registration.is_none() && !session {
                    // A closed candidate lane admits metadata replay, never a
                    // second preparation. Release the global work lock first.
                    drop(work);
                    let authority = a
                        .authority::<StoreInvocationAuthority>()
                        .ok_or_else(Error::forbidden)?;
                    physical.validate(&a, authority)?;
                    let transport =
                        crate::canonical_runtime::endpoint_transport(physical.binding.transport())?;
                    let transport = physical.binding.media().map(|_| transport);
                    let store = self.media.store.clone();
                    let record = self
                        .owned_store_call(move || {
                            store.prepare_native_offer_with_peer(&credential, proof(&a)?, transport)
                        })
                        .await?;
                    return Ok(Reply {
                        record,
                        answered: false,
                    });
                }
                registration
            } else {
                None
            };
            work.spawn(self.drive_admitted(async move {
                let original: OriginalWorker<'_, ()> =
                    Box::pin(runtime.clone().native_worker(a, physical, credential, tx, registration.as_ref()));
                let retired = original.await;
                if let Err(error) = retired {
                    runtime.retirement_failed.store(true, std::sync::atomic::Ordering::Release);
                    tracing::debug!(code=%error.code,"Original native custodian retirement remains incomplete");
                } else if let Some(guard) = registration {
                    guard.complete();
                }
            }));
        }
        rx.await.map_err(|_| Error::storage())?
    }
    /// Retry only synchronous metadata preflight. Callers must not put Core or
    /// transport effects in this closure: a lost effect result is never retried.
    pub(crate) async fn native_preflight<T>(
        &self,
        authorized: &AuthorizedEnvelope,
        deadline: Instant,
        mut read: impl FnMut() -> Result<T>,
    ) -> Result<T> {
        loop {
            if self.stop.is_cancelled()
                || authorized.invocation_cancellation().is_cancelled()
                || Instant::now() >= deadline
            {
                return Err(Error::forbidden());
            }
            // Capture before the attempt; on contention wait for another
            // holder's in-process release, never on a timer.
            let notice = self.media.store.release_notice();
            let released = match read() {
                Err(error) if error.code == "authority-busy" => notice.busy(),
                result => return result,
            };
            let invocation = authorized.invocation_cancellation();
            tokio::select! {
                biased;
                _ = self.stop.cancelled() => return Err(Error::forbidden()),
                _ = invocation.cancelled() => return Err(Error::forbidden()),
                _ = tokio::time::sleep_until(deadline) => return Err(Error::forbidden()),
                _ = released => {},
            }
        }
    }
}
