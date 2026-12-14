//! Native controls retain exact wire intent and owned effect custody.
mod subscription_resources;
pub(crate) mod control;
pub(crate) mod end;
mod selection;
use connect_protocol::{
    native_streams::{Command, Intent},
    Error, Result,
};
use rvoip_uctp::v2::{Envelope, Scope};

pub(crate) fn intent(e: &Envelope) -> Result<Intent> {
    let command = match e.kind() {
        "stream.subscribe" => Command::Subscribe,
        "stream.unsubscribe" => Command::Unsubscribe,
        "connection.end" => Command::End,
        "message.send" => Command::Data,
        "capability.advertise" => Command::Advertise,
        "dtmf.send" => Command::Dtmf,
        "connection.update" => {
            if !matches!(e.payload(),rvoip_uctp::v2::Payload::ConnectionUpdate(u)
                if matches!(u.action, rvoip_uctp::v2::payloads::ConnectionUpdateAction::CodecRenegotiate | rvoip_uctp::v2::payloads::ConnectionUpdateAction::Quality | rvoip_uctp::v2::payloads::ConnectionUpdateAction::Hold | rvoip_uctp::v2::payloads::ConnectionUpdateAction::Resume | rvoip_uctp::v2::payloads::ConnectionUpdateAction::Mute | rvoip_uctp::v2::payloads::ConnectionUpdateAction::Unmute | rvoip_uctp::v2::payloads::ConnectionUpdateAction::IceRestart))
            {
                return Err(Error::new(
                    "unsupported-media-profile",
                    "Native connection update action is not installed",
                ));
            }
            Command::Update
        }
        _ => return Err(Error::forbidden()),
    };
    if e.scope(Scope::Reply).is_some() {
        return Err(Error::forbidden());
    }
    let required = |scope| {
        e.scope(scope).map(str::to_owned).ok_or_else(|| {
            Error::new(
                "invalid-request",
                "Native stream command scopes are required",
            )
        })
    };
    let wire = Intent {
        operation_id: required(Scope::Operation)?,
        conversation_id: required(Scope::Conversation)?,
        session_id: required(Scope::Session)?,
        connection_id: required(Scope::Connection)?,
        expected_revision: e.expected_revision(),
        by_participant: e.original()["payload"][if command == Command::Data {
            "from"
        } else {
            "by_participant"
        }]
        .as_str()
        .map(str::to_owned),
        command,
        payload: e.original()["payload"].clone(),
    };
    wire.validate()?;
    Ok(wire)
}

use crate::canonical_media::streams::Plan;
use crate::{
    canonical_runtime::{Physical, Runtime},
    StoreInvocationAuthority,
};
use connect_protocol::transitions::OperationState;
use rvoip_core::{ids::ConnectionId, ConnectionAdapter};
use rvoip_uctp::v2::auth_dispatch::AuthorizedEnvelope;
use std::{sync::Arc, time::Duration};
use tokio::time::Instant;
enum Observed {
    Streams(rvoip_uctp::v2::native_subscriptions::NativeSubscriptionOutcome),
    Codecs(rvoip_uctp::v2::native_negotiation::NativeOfferOutcome),
    Gates(rvoip_uctp::v2::native_control::NativeControlOutcome),
}
pub(crate) mod subscription_observation;

/// Original engine outcome retained by the same control worker after command
/// readers leave. Recording these values can never invoke the engine again.
pub(crate) enum CapturedStreamOutcome {
    Committed(connect_store::NativeStreamCommitted),
    NoEffect(connect_store::NativeStreamNoEffect),
    Uncertain(connect_store::NativeStreamLease),
}
impl CapturedStreamOutcome {
    pub(crate) fn record(
        &self,
        store: &connect_store::Store,
    ) -> Result<connect_protocol::transitions::OperationRecord> {
        match self {
            Self::Committed(receipt) => store.complete_native_stream(receipt),
            Self::NoEffect(receipt) => store.record_native_stream_without_effect(receipt),
            Self::Uncertain(lease) => store.native_stream_attempt_uncertain(lease),
        }
    }
}

impl CapturedStreamOutcome {
    /// Called only after original command readers leave. Retains the same
    /// captured outcome in its original worker; never runs another media effect.
    pub(crate) async fn settle(
        &self,
        store: &connect_store::Store,
        stop: &tokio_util::sync::CancellationToken,
    ) -> bool {
        settle_stream_recording(stop, || self.record(store)).await
    }
}
pub(crate) fn stream_recording_retryable(error: &Error) -> bool {
    // These failures leave the same historical receipt unrecorded.
    matches!(
        error.code.as_str(),
        "authority-busy" | "storage-unavailable" | "capacity-exceeded"
    )
}

async fn settle_completed_native_end(
    mut receipt: connect_store::NativeStreamCommitted,
    store: &Arc<connect_store::Store>,
    stop: &tokio_util::sync::CancellationToken,
) -> bool {
    while !stop.is_cancelled() {
        // This short fair wait is used only after the physical connection has
        // ended. Do not run it on the async media/control executor or retain
        // the initiating authorized envelope while waiting for its writer.
        let wait = connect_store::AuthorityWait::new(Duration::from_millis(10));
        let blocking_wait = wait.clone();
        let store = store.clone();
        let mut original = crate::runtime_retention::spawn_blocking(
            crate::runtime_retention::Kind::NativeRetirement,
            move || {
                let outcome = store.complete_native_end_with_wait(&receipt, &blocking_wait);
                (receipt, outcome)
            },
        );
        let completed = tokio::select! {
            result = &mut original => result,
            _ = stop.cancelled() => {
                wait.cancel();
                // The original owner's stop still joins the current Store call.
                let _ = original.await;
                return false;
            }
        };
        let Ok((original_receipt, outcome)) = completed else {
            return false;
        };
        receipt = original_receipt;
        match outcome {
            Ok(_) => return true,
            Err(error) if stream_recording_retryable(&error) => {}
            Err(error) => {
                tracing::debug!(code = %error.code, "Original physical end recording refused permanently");
                return false;
            }
        }
        tokio::select! {
            _ = stop.cancelled() => return false,
            _ = tokio::time::sleep(Duration::from_millis(15)) => {},
        }
    }
    false
}

async fn settle_stream_recording<T>(
    stop: &tokio_util::sync::CancellationToken,
    mut record: impl FnMut() -> Result<T>,
) -> bool {
    loop {
        if stop.is_cancelled() {
            return false;
        }
        match record() {
            Ok(_) => return true,
            Err(error) if stream_recording_retryable(&error) => {}
            Err(error) => {
                tracing::debug!(code=%error.code, "Original stream outcome recording refused permanently");
                return false;
            }
        }
        tokio::select! { biased;
            _ = stop.cancelled() => return false,
            _ = tokio::time::sleep(Duration::from_millis(100)) => {},
        }
    }
}

pub(crate) fn gate_streams(
    streams: &[rvoip_core::stream_lifecycle::LogicalStream],
    connection_generation: u64,
) -> Result<Vec<connect_protocol::native_gates::GateStream>> {
    use rvoip_core::stream_lifecycle::{LogicalStreamState, Medium, StreamDirection};
    let direction = |d| {
        match d {
            StreamDirection::Send => "sendonly",
            StreamDirection::Receive => "recvonly",
            StreamDirection::Both => "sendrecv",
        }
        .to_owned()
    };
    streams
        .iter()
        .map(|stream| {
            let requested = &stream.negotiated.requested;
            Ok(connect_protocol::native_gates::GateStream {
                binding: connect_protocol::native_streams::CodecBinding {
                    stream_id: requested.logical_id.as_str().into(),
                    medium: match requested.medium {
                        Medium::Audio => "audio",
                        Medium::Video => "video",
                        Medium::Screen => "screen",
                        Medium::Data => "data",
                    }
                    .into(),
                    direction: direction(requested.direction),
                    codec: crate::peer_authority::native_stream_codec(&stream.negotiated.format)
                        .map_err(|_| Error::forbidden())?,
                    stream_local_id: stream.stream_local_id,
                    stream_generation: stream.generation,
                    connection_generation,
                },
                state: match stream.state {
                    LogicalStreamState::Active => "active",
                    LogicalStreamState::Paused => "paused",
                    LogicalStreamState::Ended => return Err(Error::forbidden()),
                }
                .into(),
                source_muted: stream.source_muted,
                held_direction: stream.hold_direction.map(direction),
            })
        })
        .collect()
}
pub(crate) fn codec_bindings(
    bindings: &[rvoip_core::stream_lifecycle::ReadyMediaBinding],
) -> Result<Vec<connect_protocol::native_streams::CodecBinding>> {
    use rvoip_core::stream_lifecycle::{Medium, StreamDirection};
    bindings
        .iter()
        .map(|b| {
            Ok(connect_protocol::native_streams::CodecBinding {
                stream_id: b.negotiated.requested.logical_id.as_str().into(),
                medium: match b.negotiated.requested.medium {
                    Medium::Audio => "audio",
                    Medium::Video => "video",
                    Medium::Screen => "screen",
                    Medium::Data => "data",
                }
                .into(),
                direction: match b.negotiated.requested.direction {
                    StreamDirection::Send => "sendonly",
                    StreamDirection::Receive => "recvonly",
                    StreamDirection::Both => "sendrecv",
                }
                .into(),
                codec: crate::peer_authority::native_stream_codec(&b.negotiated.format)
                    .map_err(|_| Error::forbidden())?,
                stream_local_id: b.stream_local_id,
                stream_generation: b.generation,
                connection_generation: b.connection_generation,
            })
        })
        .collect()
}
fn proof(a: &AuthorizedEnvelope) -> Result<&connect_store::PeerAuthorityGuard> {
    a.authority::<StoreInvocationAuthority>()
        .and_then(|h| h.peer_guard())
        .ok_or_else(Error::forbidden)
}
impl Runtime {
    pub(crate) async fn accept_after_managed(
        &self,
        a: &AuthorizedEnvelope,
        physical: &Physical,
        credential: &str,
    ) -> Result<connect_protocol::transitions::OperationRecord> {
        let deadline = Instant::now() + Duration::from_secs(1);
        let cancelled = a.invocation_cancellation();
        loop {
            if self.stop.is_cancelled()
                || cancelled.is_cancelled()
                || physical.lifetime.is_cancelled()
            {
                return Err(Error::forbidden());
            }
            if Instant::now() >= deadline {
                return Err(Error::new(
                    "busy",
                    "Managed reconciliation has not settled before control admission",
                ));
            }
            physical.validate(
                a,
                a.authority::<StoreInvocationAuthority>()
                    .ok_or_else(Error::forbidden)?,
            )?;
            // None alone proves that this exact intent has made no ledger or
            // engine effect. Accepted records and all errors leave the loop;
            // an uncertain effect is never submitted again here.
            if let Some(record) = self
                .media
                .store
                .try_accept_native_control_with_peer(credential, proof(a)?)?
            {
                return Ok(record);
            }
            tokio::select! {
                biased;
                _ = self.stop.cancelled() => return Err(Error::forbidden()),
                _ = cancelled.cancelled() => return Err(Error::forbidden()),
                _ = physical.lifetime.cancelled() => return Err(Error::forbidden()),
                _ = tokio::time::sleep_until(deadline) => return Err(Error::new("busy", "Managed reconciliation has not settled before control admission")),
                _ = tokio::time::sleep(Duration::from_millis(5)) => {},
            }
        }
    }
    pub(crate) async fn native_stream(
        self: &Arc<Self>,
        a: Arc<AuthorizedEnvelope>,
        physical: Arc<Physical>,
        credential: String,
    ) -> Result<crate::canonical_native::Reply> {
        if physical.binding.transport() == rvoip_core::Transport::WebSocket {
            return self.webrtc_stream(a, physical, credential).await;
        }
        if a.envelope().original()["payload"]["action"] == "ice-restart" {
            return Err(Error::new(
                "unsupported-media-profile",
                "ICE restart requires the original WebRTC peer",
            ));
        }
        let (tx, rx) = tokio::sync::oneshot::channel();
        let runtime = self.clone();
        self.spawn_native_control(async move {
            runtime.stream_worker(a, physical, credential, tx).await;
        })?;
        rx.await.map_err(|_| Error::storage())?
    }
    async fn stream_worker(
        self: Arc<Self>,
        a: Arc<AuthorizedEnvelope>,
        physical: Arc<Physical>,
        credential: String,
        tx: tokio::sync::oneshot::Sender<Result<crate::canonical_native::Reply>>,
    ) {
        if proof(&a).is_ok_and(|proof| proof.offer_record().is_some()) {
            let outcome = match a.envelope().kind() {
                "connection.end" => self.session_end(a, physical, &credential).await,
                "stream.subscribe" | "stream.unsubscribe" =>
                    self.session_selection(a, physical, &credential).await,
                _ => Err(Error::forbidden()),
            };
            let _ = tx.send(outcome);
            return;
        }
        let native = match self.native_adapter(physical.binding.transport()) {
            Ok(native) => native,
            Err(error) => {
                let _ = tx.send(Err(error));
                return;
            }
        };
        let store = &self.media.store;
        match proof(&a).and_then(|p| store.native_stream_record_with_peer(&credential, p)) {
            Ok(Some(record)) if record.state != OperationState::Accepted => {
                let _ = tx.send(Ok(crate::canonical_native::Reply {
                    record,
                    answered: false,
                }));
                return;
            }
            Ok(_) => (),
            Err(e) => {
                crate::peer_authority::observe_unavailable(
                    "native-stream-worker",
                    a.envelope().payload().kind(),
                    "replay-read",
                    &e,
                );
                let _ = tx.send(Err(e));
                return;
            }
        }
        // A foreign physical replay must not fail an already accepted original
        // root. Resolve this exact source before creating/mutating its ledger.
        let physical_source = (|| {
            physical.validate(
                &a,
                a.authority::<StoreInvocationAuthority>()
                    .ok_or_else(Error::forbidden)?,
            )?;
            if physical.lifetime.is_cancelled() {
                return Err(Error::forbidden());
            }
            let source = store.project_native_stream_with_peer(&credential, proof(&a)?)?;
            let id = ConnectionId::from_string(source.connection.runtime_connection_id);
            let bound = native
                .physical_source(&id)
                .map_err(|_| Error::forbidden())?;
            if !Arc::ptr_eq(&bound, &physical.binding) {
                return Err(Error::forbidden());
            }
            Ok(())
        })();
        if let Err(error) = physical_source {
            crate::peer_authority::observe_unavailable(
                "native-stream-worker",
                a.envelope().payload().kind(),
                "physical-source",
                &error,
            );
            let _ = tx.send(Err(error));
            return;
        }
        let ending = a.envelope().kind() == "connection.end";
        let admission = if ending {
            self.accept_after_managed(&a, &physical, &credential).await
        } else {
            proof(&a).and_then(|p| store.accept_native_stream_with_peer(&credential, p))
        };
        let accepted = match admission {
            Ok(record) => record,
            Err(e) => {
                crate::peer_authority::observe_unavailable(
                    "native-stream-worker",
                    a.envelope().payload().kind(),
                    "accept",
                    &e,
                );
                let _ = tx.send(Err(e));
                return;
            }
        };
        if accepted.state != OperationState::Accepted {
            let _ = tx.send(Ok(crate::canonical_native::Reply {
                record: accepted,
                answered: false,
            }));
            return;
        }
        let quality = intent(a.envelope())
            .ok()
            .and_then(|wire| wire.quality_interval_ms())
            .is_some();
        let gates = a.envelope().kind() == "connection.update"
            && connect_protocol::native_gates::is_gate(&a.envelope().original()["payload"]);
        let codecs = a.envelope().kind() == "connection.update" && !quality && !gates;
        let advertising = a.envelope().kind() == "capability.advertise";
        // Metadata retries share the accepted operation's absolute cutoff.
        // They cannot create an attempt, park a proposal lock or restart a
        // fresh command budget before the owned engine lease is begun.
        let preflight_remaining = accepted
            .expires_at
            .unwrap_or(0)
            .saturating_mul(1000)
            .saturating_sub(chrono::Utc::now().timestamp_millis())
            .max(0) as u64;
        let preflight_deadline = Instant::now() + Duration::from_millis(preflight_remaining);
        let mut preflight_stage = "source";
        let preflight = self.native_preflight(&a, preflight_deadline, || {
            preflight_stage = "source";
            let p = proof(&a)?;
            let authority = a
                .authority::<StoreInvocationAuthority>()
                .ok_or_else(Error::forbidden)?;
            physical.validate(&a, authority)?;
            if physical.lifetime.is_cancelled() {
                return Err(Error::forbidden());
            }
            let source = store.project_native_stream_with_peer(&credential, p)?;
            let id = ConnectionId::from_string(source.connection.runtime_connection_id.clone());
            let bound = native
                .physical_source(&id)
                .map_err(|_| Error::forbidden())?;
            if !Arc::ptr_eq(&bound, &physical.binding) {
                return Err(Error::forbidden());
            }
            if ending || quality || advertising {
                return Ok((id, None));
            }
            preflight_stage = "engine-plan";
            let plan = if codecs {
                native
                    .plan_native_codec_update(&id, &a)
                    .map(Plan::Codecs)
            } else if gates {
                native.plan_native_control(&id, &a).map(Plan::Gates)
            } else {
                native
                    .plan_native_subscriptions(&self.core, &id, &a)
                    .map(Plan::Subscriptions)
            }
            .map_err(|e| {
                tracing::debug!(?e, requested_revision=?a.envelope().expected_revision(), actual_revision=?native.media_controller(&id).ok().map(|c| c.revision()), "Native stream plan refused");
                match e {
                    rvoip_uctp::v2::native_negotiation::NativeOfferError::NegotiationBusy => {
                        Error::new("busy", "Native media negotiation is in progress")
                    }
                    rvoip_uctp::v2::native_negotiation::NativeOfferError::RevisionConflict { expected, actual } => {
                        Error::new("conflict", &format!("Native stream revision conflicts (expected {expected}, current {actual})"))
                    }
                    rvoip_uctp::v2::native_negotiation::NativeOfferError::Conflict => {
                        Error::new("conflict", "Native stream revision or catalog conflicts")
                    }
                    rvoip_uctp::v2::native_negotiation::NativeOfferError::Dispatch(
                        rvoip_uctp::v2::auth_dispatch::DispatchError::StorageUnavailable,
                    ) => Error::new("authority-busy", "Native subscription catalog is busy"),
                    rvoip_uctp::v2::native_negotiation::NativeOfferError::Unsupported => {
                        if a.envelope().kind() == "stream.subscribe" {
                            return Error::new(
                                "incompatible-capabilities",
                                "Subscription capabilities have no usable intersection",
                            );
                        }
                        Error::new(
                            "unsupported-media-profile",
                            "Native control profile is not supported",
                        )
                    }
                    rvoip_uctp::v2::native_negotiation::NativeOfferError::NotReady
                        if a.envelope().kind() == "stream.subscribe" =>
                    {
                        Error::new("not-found", "Subscription source is unavailable")
                    }
                    _ => Error::forbidden(),
                }
            })?;
            if let Plan::Subscriptions(subscription) = &plan {
                if a.envelope().kind() == "stream.subscribe" {
                    preflight_stage = "source-compatibility";
                    let kinds = subscription
                        .default_media()
                        .iter()
                        .map(|kind| {
                            match kind {
                                rvoip_core::stream_lifecycle::Medium::Audio => "audio",
                                rvoip_core::stream_lifecycle::Medium::Video => "video",
                                rvoip_core::stream_lifecycle::Medium::Screen => "screen",
                                rvoip_core::stream_lifecycle::Medium::Data => "data",
                            }
                            .to_owned()
                        })
                        .collect::<Vec<_>>();
                    store.validate_native_subscription_sources_with_peer(&credential, p, &kinds)?;
                }
            }
            if let Plan::Subscriptions(subscription) = &plan {
                preflight_stage = "source-authorization";
                self.media.preflight_subscription_sources(
                    &self.core, a.clone(), &id, subscription.selection(), preflight_deadline,
                )?;
            }
            if let Some(media) = plan.media() {
                preflight_stage = "bind-plan";
                crate::peer_authority::bind_native_stream_plan(&a, media, physical.binding.transport())?;
            }
            Ok((id, Some(plan)))
        }).await;
        let (id, plan) = match preflight {
            Ok(v) => v,
            Err(e) => {
                tracing::debug!(target: "connect_service::canonical_native_streams", stage=preflight_stage, code=%e.code, "Native stream metadata preflight refused");
                let result = proof(&a)
                    .and_then(|p| {
                        store.refuse_native_stream_before_effect_with_peer(&credential, p, e)
                    })
                    .map(|record| crate::canonical_native::Reply {
                        record,
                        answered: false,
                    });
                let _ = tx.send(result);
                return;
            }
        };
        let (lease, started) =
            match proof(&a).and_then(|p| store.begin_native_stream_with_peer(&credential, p)) {
                Ok(Some(value)) => value,
                Ok(None) => {
                    let result = proof(&a)
                        .and_then(|p| store.accept_native_stream_with_peer(&credential, p))
                        .map(|record| crate::canonical_native::Reply {
                            record,
                            answered: false,
                        });
                    let _ = tx.send(result);
                    return;
                }
                Err(e) => {
                    crate::peer_authority::observe_unavailable(
                        "native-stream-worker",
                        a.envelope().payload().kind(),
                        "begin",
                        &e,
                    );
                    let _ = tx.send(Err(e));
                    return;
                }
            };
        let seconds = (lease.expires_at() - chrono::Utc::now().timestamp()).max(0) as u64;
        let deadline = Instant::now() + Duration::from_secs(seconds);
        let mut capability = None;
        let mut response_error = None;
        let changed_routes = (!ending && !quality).then(|| id.clone());
        let captured = 'captured: {
            let mut preparation_stage = "stream-invocation";
            let ready = self
                .native_preflight(&a, deadline, || {
                    preparation_stage = "stream-invocation";
                    let invocation = plan
                        .clone()
                        .map(|plan| {
                            self.media
                                .stream_invocation(a.clone(), plan, &lease, deadline)
                        })
                        .transpose()?;
                    preparation_stage = "original-attempt";
                    store.validate_native_stream_attempt(&credential, proof(&a)?, &lease)?;
                    preparation_stage = "physical-source";
                    physical.validate(
                        &a,
                        a.authority::<StoreInvocationAuthority>()
                            .ok_or_else(Error::forbidden)?,
                    )?;
                    preparation_stage = "physical-lifetime";
                    if physical.lifetime.is_cancelled() || self.stop.is_cancelled() {
                        return Err(Error::forbidden());
                    }
                    let quality_invocation = if quality {
                        preparation_stage = "quality-invocation";
                        Some(crate::canonical_native_quality::Invocation::prepare(
                            &self,
                            a.clone(),
                            &lease,
                            &physical,
                            deadline,
                        )?)
                    } else {
                        None
                    };
                    let advertisement = if advertising {
                        preparation_stage = "capability-invocation";
                        Some(crate::canonical_native_capabilities::Received::prepare(
                            &self,
                            a.clone(),
                            &lease,
                            &physical,
                            deadline,
                        )?)
                    } else {
                        None
                    };
                    Ok((invocation, quality_invocation, advertisement))
                })
                .await;
            let (invocation, quality_invocation, advertisement) = match ready {
                Ok(v) => v,
                Err(e) => {
                    tracing::debug!(target: "connect_service::native_stream_preparation", stage = preparation_stage,
                    code = %e.code, "Native stream invocation preparation refused before media IO");
                    tracing::debug!(target: "connect_service::canonical_native_streams", code=%e.code, "Native stream invocation preparation refused");
                    break 'captured CapturedStreamOutcome::NoEffect(lease.without_effect(e));
                }
            };
            if let Some(Plan::Subscriptions(subscription)) = plan.as_ref() {
                if subscription.changes_resources() {
                    // Transfer this same admitted worker and exact attempt. Its
                    // resource wait must not retain the original planning readers.
                    let Some(invocation) = invocation else {
                        break 'captured CapturedStreamOutcome::NoEffect(
                            lease.without_effect(Error::forbidden()),
                        );
                    };
                    drop(quality_invocation);
                    drop(advertisement);
                    self.clone()
                        .subscription_resource_worker(
                            a,
                            physical,
                            credential,
                            id,
                            subscription.clone(),
                            invocation,
                            lease,
                            started,
                            deadline,
                            tx,
                        )
                        .await;
                    return;
                }
            }
            // Media and quality receipts capture actual returned outcomes. A
            // capability receipt instead captures the verified declaration above;
            // replacement is metadata, committed atomically with its operation.
            // Possible media IO stays uncertain; definite local refusal does not.
            let receipt = if let Some(received) = &advertisement {
                if !received.current() {
                    break 'captured CapturedStreamOutcome::NoEffect(
                        lease.without_effect(Error::forbidden()),
                    );
                }
                match native.declare_native_capabilities(&self.core, &id, &a, received) {
                    Ok(observed) => {
                        capability = Some((
                            Arc::new(observed),
                            received.entry(),
                            lease.record_id().to_owned(),
                        ));
                    }
                    Err(error) => {
                        // This synchronous local metadata setter returns errors only
                        // before commit. Interrupted calls remain uncertain instead.
                        let problem = match error {
                            rvoip_uctp::v2::native_negotiation::NativeOfferError::Conflict => {
                                Error::new("conflict", "Native declaration revision conflicts")
                            }
                            rvoip_uctp::v2::native_negotiation::NativeOfferError::Unsupported => {
                                Error::new(
                                    "unsupported-media-profile",
                                    "Native declaration profile is unsupported",
                                )
                            }
                            rvoip_uctp::v2::native_negotiation::NativeOfferError::Capacity => {
                                Error::new(
                                    "capacity-exceeded",
                                    "Native declaration capacity exceeded",
                                )
                            }
                            _ => Error::forbidden(),
                        };
                        break 'captured CapturedStreamOutcome::NoEffect(
                            lease.without_effect(problem),
                        );
                    }
                }
                lease.advertisement_received()
            } else if let Some(invocation) = quality_invocation {
                match native.configure_native_quality(&id, &a, &invocation) {
                    Ok(interval_ms) => lease.quality_configured(interval_ms),
                    Err(error) => {
                        // Returned errors precede this synchronous local setter's
                        // commit. A panic/interruption still leaves its attempt
                        // uncertain rather than reconstructing or repeating it.
                        let problem = match error {
                            rvoip_uctp::v2::native_negotiation::NativeOfferError::Conflict => {
                                Error::new("conflict", "Native quality revision conflicts")
                            }
                            _ => Error::forbidden(),
                        };
                        break 'captured CapturedStreamOutcome::NoEffect(
                            lease.without_effect(problem),
                        );
                    }
                }
            } else if let Some(invocation) = invocation {
                // Bind metadata observation to the actual installed controller
                // BEFORE Core runs, not to a post-hoc revision/binding read.
                let subscription_observation = if !gates && !codecs {
                    native
                        .media_controller(&id)
                        .ok()
                        .and_then(|owner| invocation.begin_subscription_observation(&owner))
                } else {
                    None
                };
                let outcome = tokio::select! {
                    r=async {
                        if gates {native.control_native_media(&id,a.clone(),invocation.clone(),deadline).await.map(Observed::Gates)}
                        else if codecs {native.renegotiate_native_codecs(&id,a.clone(),invocation.clone(),deadline).await.map(Observed::Codecs)}
                        else {native.subscribe_native_media(&self.core,&id,a.clone(),invocation.clone(),deadline).await.map(Observed::Streams)}
                    }=>r,
                    _=self.stop.cancelled()=>Err(rvoip_uctp::v2::native_negotiation::NativeOfferError::Cancelled),
                };
                let historical = match (&outcome, subscription_observation.as_ref()) {
                    (Ok(Observed::Streams(outcome)), Some(observation)) => {
                        observation.unchanged_av(lease.expected_revision(), outcome.revision)
                    }
                    _ => None,
                };
                if outcome.is_ok() {
                    invocation.remember_confirmed_selection();
                }
                drop(invocation);
                match outcome {
                    Ok(Observed::Gates(outcome)) => {
                        match gate_streams(&outcome.streams, lease.generation()) {
                            Ok(streams) => lease.gates_committed(outcome.revision, streams),
                            Err(error) => {
                                response_error = Some(error);
                                break 'captured CapturedStreamOutcome::Uncertain(lease);
                            }
                        }
                    }
                    Ok(Observed::Streams(outcome)) => {
                        let revision = outcome.revision;
                        subscription_observation::capture(lease, &a, outcome, historical, || {
                            captured_projection(&self, &id, revision)
                        })
                    }
                    Ok(Observed::Codecs(outcome)) => match codec_bindings(&outcome.bindings) {
                        Ok(bindings) => lease.codecs_committed(outcome.revision, bindings),
                        Err(error) => {
                            response_error = Some(error);
                            break 'captured CapturedStreamOutcome::Uncertain(lease);
                        }
                    },
                    Err(error) => {
                        tracing::debug!(?error, operation_record = %lease.record_id(),
                        operation = a.envelope().scope(Scope::Operation),
                        connection = %id, command = a.envelope().kind(),
                        "Native stream engine outcome remains uncertain");
                        break 'captured CapturedStreamOutcome::Uncertain(lease);
                    }
                }
            } else {
                let outcome = tokio::select! {
                    r=self.core.end_connection(id.clone(),rvoip_core::EndReason::Normal)=>r.map_err(|_| Error::new("reconciliation-required", "Native termination is uncertain")),
                    _=self.stop.cancelled()=>Err(Error::forbidden()),
                    _=tokio::time::sleep_until(deadline)=>Err(Error::new("reconciliation-required", "Native termination is uncertain")),
                };
                if outcome.is_err() || native.is_connection_live(&id) {
                    break 'captured CapturedStreamOutcome::Uncertain(lease);
                }
                let absent = crate::canonical_native::Absent {
                    natives: self.media_adapters(),
                    id,
                    generation: lease.generation(),
                };
                lease.ended(&absent)
            };
            let receipt = match receipt {
                Ok(v) => v,
                Err(e) => {
                    let _ = tx.send(Err(e));
                    return;
                }
            };
            CapturedStreamOutcome::Committed(receipt)
        };
        let refresh_routes = changed_routes.filter(|_| matches!(&captured, CapturedStreamOutcome::Committed(_)));
        let first = captured.record(store);
        match first {
            Ok(record) => {
                let response = response_error.take().map_or_else(
                    || {
                        Ok(crate::canonical_native::Reply {
                            record,
                            answered: false,
                        })
                    },
                    Err,
                );
                let _ = tx.send(response);
                drop(a);
                drop(physical);
                drop(credential);
                if let Some(id) = &refresh_routes {
                    self.refresh_native_quic_routes(id);
                }
                if let Some((declaration, entry, record)) = capability.take() {
                    self.publish_capability(declaration, entry, record).await;
                }
                return;
            }
            Err(error) => {
                tracing::debug!(code=%error.code,"Native stream outcome awaits durable recording");
                let response = response_error.take().map_or_else(
                    || {
                        Ok(crate::canonical_native::Reply {
                            record: started,
                            answered: false,
                        })
                    },
                    Err,
                );
                let _ = tx.send(response);
            }
        }
        // Original command readers are bounded to control. This owned job now
        // retains only the captured outcome while storage recovers.
        // The same admitted worker remains owned; no second job or effect is started.
        drop(a);
        drop(physical);
        drop(credential);
        let recorded = match captured {
            CapturedStreamOutcome::Committed(receipt) if ending => {
                settle_completed_native_end(receipt, store, &self.stop).await
            }
            outcome => outcome.settle(store, &self.stop).await,
        };
        if recorded {
            if let Some(id) = &refresh_routes {
                self.refresh_native_quic_routes(id);
            }
            if let Some((declaration, entry, record)) = capability.take() {
                self.publish_capability(declaration, entry, record).await;
            }
        }
    }
}

/// Fence a metadata-only copy with the actual operation result's revision.
/// A concurrent later commit makes the descriptor unavailable; the captured
/// successful operation outcome is still recorded without repeating Core IO.
pub(crate) fn captured_projection(
    runtime: &Runtime,
    id: &rvoip_core::ids::ConnectionId,
    revision: u64,
) -> Option<Vec<connect_protocol::native_streams::CodecBinding>> {
    let native = runtime.connection_native_adapter(id).ok()?;
    let controller = native.media_controller(id).ok()?;
    if controller.revision() != revision {
        return None;
    }
    let bindings = controller.active_bindings();
    if controller.revision() != revision {
        return None;
    }
    codec_bindings(&bindings).ok()
}

#[cfg(test)]
mod outcome_recording_tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio_util::sync::CancellationToken;

    #[tokio::test]
    async fn temporary_recording_failures_keep_one_original_capture_until_success() {
        struct Capture(Arc<AtomicUsize>);
        impl Drop for Capture {
            fn drop(&mut self) {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
        }
        let dropped = Arc::new(AtomicUsize::new(0));
        let capture = Capture(dropped.clone());
        let original = &capture as *const Capture;
        let stop = CancellationToken::new();
        let mut calls = 0;
        assert!(
            settle_stream_recording(&stop, || {
                assert_eq!(&capture as *const Capture, original);
                assert_eq!(dropped.load(Ordering::SeqCst), 0);
                calls += 1;
                match calls {
                    1 => Err(Error::new(
                        "authority-busy",
                        "Original reply still holds Read",
                    )),
                    2 => Err(Error::storage()),
                    3 => Err(Error::new(
                        "capacity-exceeded",
                        "Durable operation journal capacity exceeded",
                    )),
                    _ => Ok(()),
                }
            })
            .await
        );
        assert_eq!(calls, 4);
        assert_eq!(dropped.load(Ordering::SeqCst), 0);
        drop(capture);
        assert_eq!(dropped.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn permanent_recording_conflict_does_not_keep_an_idle_worker() {
        let stop = CancellationToken::new();
        let mut calls = 0;
        assert!(
            !settle_stream_recording(&stop, || -> Result<()> {
                calls += 1;
                Err(Error::new(
                    "conflict",
                    "Original receipt cannot be recorded",
                ))
            })
            .await
        );
        assert_eq!(calls, 1);
    }

    #[tokio::test]
    async fn runtime_stop_during_temporary_recording_does_not_start_another_attempt() {
        for code in ["authority-busy", "capacity-exceeded"] {
            let stop = CancellationToken::new();
            let mut calls = 0;
            assert!(
                !settle_stream_recording(&stop, || -> Result<()> {
                    calls += 1;
                    stop.cancel();
                    Err(Error::new(
                        code,
                        "Original metadata recording is temporarily unavailable",
                    ))
                })
                .await
            );
            assert_eq!(calls, 1, "{code}");
        }
    }
}
