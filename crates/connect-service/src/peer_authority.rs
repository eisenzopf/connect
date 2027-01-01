//! Store-backed policy for canonical authentication and installed data commands.
use crate::{StoreCredentialBinding, StoreInvocationAuthority};
use async_trait::async_trait;
use connect_store::{
    AuthorityWait, PeerAuthorityGuard, PeerAuthorityRequest, PeerCommand, PeerConversationCommand,
    PeerDataCommand, PeerDeviceClaim, PeerOperationClaim, RuntimeRetirementSignal, Store,
    StoreChange, StoreChangeSignal,
};
use rvoip_auth_core::bearer::ValidatedBearer;
use rvoip_uctp::v2::{
    auth_dispatch::{AuthorityLease, DispatchError, MAX_DISPATCH_WAIT},
    auth_peer::{AuthorityLifetime, PeerAuthority, RetirementReason},
    payloads::{Device, Payload},
    Envelope, Identifier, Scope,
};
use std::{
    sync::{Arc, Mutex, Weak},
    time::Duration,
};
use tokio_util::sync::CancellationToken;
const MAX_BINDINGS: usize = 1024;
struct RuntimeSignal(CancellationToken);
impl RuntimeRetirementSignal for RuntimeSignal {
    fn retire(&self) {
        self.0.cancel();
    }
}
/// Minimum gap between two checks while authority keeps changing. It only
/// delays a check that already has a cause; it never starts one.
const WATCH_SPACING: Duration = Duration::from_millis(100);
struct ChangeSignal {
    wake: Arc<tokio::sync::Notify>,
    commits: tokio::sync::watch::Sender<u64>,
}
impl StoreChangeSignal for ChangeSignal {
    fn changed(&self, change: &StoreChange) {
        if *change == StoreChange::PeerAuthority {
            self.wake.notify_one();
        }
    }
    fn committed(&self) {
        self.commits.send_modify(|n| *n = n.wrapping_add(1));
    }
}
struct Watch {
    credential: ValidatedBearer,
    request: PeerAuthorityRequest,
    signal: CancellationToken,
}
struct Registry {
    watches: Mutex<Vec<Weak<Watch>>>,
    capacity: usize,
    command_timings: Arc<std::sync::atomic::AtomicUsize>,
    wake: Arc<tokio::sync::Notify>,
    checks: Arc<std::sync::atomic::AtomicU64>,
}
impl Drop for Registry {
    fn drop(&mut self) {
        // The waiting observer holds only a Weak reference; let it finish.
        self.wake.notify_one();
    }
}
pub(crate) struct Grant {
    policy: String,
    invocation_id: String,
    pub(crate) proof: PeerAuthorityGuard,
    pub(crate) reading: Option<crate::canonical_session_lifecycle::interests::Admission>,
    pub(crate) replacement: Option<Box<crate::canonical_transitions::CommandSource>>,
    request: PeerAuthorityRequest,
    credential: ValidatedBearer,
    native_stream_plan: Mutex<Option<native_streams::Planned>>,
    webrtc_answer: Mutex<Option<serde_json::Value>>,
    native_data: Mutex<Weak<crate::canonical_media::data::DataInvocation>>,
    _timing: Option<lifetime::CommandTiming>,
}
impl Grant {
    /// What a later notice about this read operation is checked against.
    pub(crate) fn notice(
        &self,
        record: &connect_protocol::transitions::OperationRecord,
    ) -> Option<operation_delivery::Reading> {
        let grant = self.proof.operation_delivery(record).ok()?;
        Some(operation_delivery::Reading::new(
            grant,
            self.credential.clone(),
        ))
    }
}
mod credential_refresh;
mod invitations;
mod lifetime;
pub(crate) mod operation_delivery;
mod replacement;
pub(crate) mod unavailable;
pub(crate) use unavailable::observe as observe_unavailable;
mod native_data;
pub(crate) use native_data::{bind as bind_native_data, invocation as native_data_invocation};
mod native_streams;
mod webrtc;
pub(crate) use native_streams::bind_plan as bind_native_stream_plan;
pub(crate) use native_streams::codec as native_stream_codec;
pub(crate) use webrtc::{
    bind_answer as bind_webrtc_answer, bind_replacement_answer as bind_webrtc_replacement_answer,
    validate_replacement_resource_answer,
};
/// Explicit composition only. Unsupported commands receive only Identity/key
/// proof for a bounded rejection, never a resource grant or stock Core fallback.
pub struct StorePeerAuthority {
    runtime: crate::back_reference::BackRef<crate::canonical_runtime::Runtime>,
    assurance: Arc<crate::canonical_assurance::Policy>,
    store: Arc<Store>,
    id: String,
    stop: CancellationToken,
    _runtime_signal: Arc<dyn RuntimeRetirementSignal>,
    _change_signal: Arc<dyn StoreChangeSignal>,
    registry: Arc<Registry>,
    record_references: Option<Arc<rvoip_uctp::v2::recording::RecordReferenceRegistry>>,
}
fn device(d: &Device) -> PeerDeviceClaim {
    PeerDeviceClaim {
        id: d.id.as_str().to_owned(),
        kind: d.kind.clone(),
        platform: d.platform.clone(),
    }
}
impl StorePeerAuthority {
    pub async fn new(
        store: Arc<Store>,
        capacity: usize,
        record_references: Option<Arc<rvoip_uctp::v2::recording::RecordReferenceRegistry>>,
    ) -> Result<Arc<Self>, DispatchError> {
        Self::with_assurance(
            store,
            capacity,
            record_references,
            Arc::new(Default::default()),
            Weak::new().into(),
        )
        .await
    }
    pub(crate) async fn with_assurance(
        store: Arc<Store>,
        capacity: usize,
        record_references: Option<Arc<rvoip_uctp::v2::recording::RecordReferenceRegistry>>,
        assurance: Arc<crate::canonical_assurance::Policy>,
        runtime: crate::back_reference::BackRef<crate::canonical_runtime::Runtime>,
    ) -> Result<Arc<Self>, DispatchError> {
        if capacity == 0 || capacity > MAX_BINDINGS {
            return Err(DispatchError::Capacity);
        }
        let stop = CancellationToken::new();
        let signal: Arc<dyn RuntimeRetirementSignal> = Arc::new(RuntimeSignal(stop.clone()));
        let setup_store = store.clone();
        let setup_signal = signal.clone();
        let wake = Arc::new(tokio::sync::Notify::new());
        let (commits, mut committed) = tokio::sync::watch::channel(0);
        let change_signal: Arc<dyn StoreChangeSignal> = Arc::new(ChangeSignal {
            wake: wake.clone(),
            commits,
        });
        let setup_changes = change_signal.clone();
        tokio::task::spawn_blocking(move || {
            setup_store.register_runtime_retirement(&setup_signal)?;
            setup_store.register_store_changes(&setup_changes)
        })
        .await
        .map_err(|_| DispatchError::Authority)?
        .map_err(|_| DispatchError::Authority)?;
        if stop.is_cancelled() {
            return Err(DispatchError::Authority);
        }
        let registry = Arc::new(Registry {
            watches: Mutex::new(vec![]),
            capacity,
            command_timings: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            wake: wake.clone(),
            checks: Default::default(),
        });
        let weak = Arc::downgrade(&registry);
        let shutdown = stop.clone();
        let observed_store = store.clone();
        let command_timings = registry.command_timings.clone();
        let checks = registry.checks.clone();
        // Wait for a committed authority change or a new binding. Expiry is the
        // lifetime's own deadline and runtime loss its own signal, so neither
        // needs a periodic Store read.
        tokio::spawn(async move {
            let mut last: Option<tokio::time::Instant> = None;
            let mut unread: Option<lifetime::Unread> = None;
            loop {
                let pending = unread.take();
                tokio::select! {biased;
                    _=shutdown.cancelled()=>break,
                    _=wake.notified()=>{},
                    _=lifetime::readable(pending, &mut committed)=>{},
                }
                if let Some(last) = last {
                    tokio::select! {biased;
                        _=shutdown.cancelled()=>break,
                        _=tokio::time::sleep_until(last + WATCH_SPACING)=>{},
                    }
                }
                let Some(registry) = weak.upgrade() else {
                    break;
                };
                let watches = match registry.watches.lock() {
                    Ok(mut rows) => {
                        rows.retain(|w| w.strong_count() > 0);
                        rows.iter().filter_map(Weak::upgrade).collect::<Vec<_>>()
                    }
                    Err(_) => {
                        shutdown.cancel();
                        break;
                    }
                };
                drop(registry);
                if watches.is_empty() {
                    continue;
                }
                // A commit during the check stays visible to the next wait.
                committed.mark_unchanged();
                let store = observed_store.clone();
                let command_timings = command_timings.clone();
                let checks = checks.clone();
                let check = tokio::task::spawn_blocking(move || {
                    let notice = store.release_notice();
                    let mut deferred = false;
                    let mut contended = false;
                    let mut expires = None;
                    for watch in watches {
                        checks.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        #[cfg(feature = "test-support")]
                        let _sql =
                            connect_store::native_handoff_pilot_for_test::enter("peer_watch_check");
                        let current =
                            StoreCredentialBinding::from_validated(&store, &watch.credential)
                                .and_then(|_| store.check_peer_authority(&watch.request));
                        let busy = matches!(&current, Err(e) if e.code == "authority-busy");
                        if lifetime::observe(&watch.signal, current, &command_timings) {
                            deferred = true;
                            contended |= busy;
                            expires = expires
                                .into_iter()
                                .chain(watch.credential.principal.expires_at)
                                .min();
                        }
                    }
                    deferred.then(|| lifetime::Unread {
                        released: contended.then(|| notice.busy()),
                        freed: Box::pin(store.movement_released()),
                        expires: lifetime::until(expires),
                    })
                })
                .await;
                last = Some(tokio::time::Instant::now());
                let Ok(result) = check else {
                    shutdown.cancel();
                    break;
                };
                unread = result;
            }
        });
        Ok(Arc::new(Self {
            runtime: runtime.into(),
            assurance,
            store,
            id: uuid::Uuid::new_v4().to_string(),
            stop,
            _runtime_signal: signal,
            _change_signal: change_signal,
            registry,
            record_references,
        }))
    }
    /// How many binding lifetimes have been re-read from the Store.
    #[doc(hidden)]
    pub fn lifetime_checks(&self) -> u64 {
        self.registry
            .checks
            .load(std::sync::atomic::Ordering::Relaxed)
    }
    fn request(
        &self,
        credentials: &[&ValidatedBearer],
        d: &Device,
        e: &Envelope,
    ) -> Result<PeerAuthorityRequest, DispatchError> {
        if self.stop.is_cancelled() {
            return Err(DispatchError::Authority);
        }
        let command = match e.payload() {
            Payload::IdentityStepUpResponse(_) if e.scope(Scope::Reply).is_some() => {
                PeerCommand::Binding
            }
            Payload::AuthResponse(_)
            | Payload::AuthRefresh(_)
            | Payload::AuthKeepalive(_)
            | Payload::AuthBye(_) => {
                if [
                    Scope::Conversation,
                    Scope::Session,
                    Scope::Connection,
                    Scope::Operation,
                ]
                .iter()
                .any(|s| e.scope(*s).is_some())
                    || e.expected_revision().is_some()
                {
                    return Err(DispatchError::Unsupported);
                }
                PeerCommand::Binding
            }
            Payload::RecordingVconFetch(_) => {
                let Ok(intent) = crate::canonical_records::native::intent(e) else {
                    return self.rejection_request(credentials, d, e);
                };
                PeerCommand::RecordFetch(crate::canonical_records::resolve_selector(
                    intent,
                    self.record_references.as_deref(),
                ))
            }
            Payload::MessageSend(_)
                if e.scope(Scope::Session).is_some() || e.scope(Scope::Connection).is_some() =>
            {
                crate::canonical_native_data::checkpoint("authority-entered");
                let intent = match crate::canonical_native_streams::intent(e) {
                    Ok(intent) => intent,
                    Err(error) => {
                        crate::canonical_native_data::failure(
                            "authority-intent-validation",
                            &error,
                        );
                        return self.rejection_request(credentials, d, e);
                    }
                };
                PeerCommand::NativeStream(intent)
            }
            Payload::MessageSend(_) | Payload::MessageHistory(_) => {
                if [Scope::Session, Scope::Connection, Scope::Reply]
                    .iter()
                    .any(|s| e.scope(*s).is_some())
                    || e.expected_revision().is_some()
                {
                    return self.rejection_request(credentials, d, e);
                }
                let cid = e
                    .scope(Scope::Conversation)
                    .ok_or(DispatchError::ScopeDenied)?
                    .to_owned();
                let command = match e.payload() {
                    Payload::MessageSend(_) => PeerDataCommand::MessageSend,
                    Payload::MessageHistory(_) => PeerDataCommand::MessageHistory,
                    _ => unreachable!("message-only branch"),
                };
                PeerCommand::Data {
                    conversation_id: cid,
                    command,
                }
            }
            Payload::StreamSubscribe(_)
            | Payload::StreamUnsubscribe(_)
            | Payload::ConnectionEnd(_)
            | Payload::ConnectionUpdate(_)
            | Payload::CapabilityAdvertise(_)
            | Payload::DtmfSend(_) => {
                let Ok(intent) = crate::canonical_native_streams::intent(e) else {
                    return self.rejection_request(credentials, d, e);
                };
                PeerCommand::NativeStream(intent)
            }
            Payload::ConnectionOffer(_) => {
                let Ok(intent) = crate::canonical_native::intent(e) else {
                    return self.rejection_request(credentials, d, e);
                };
                PeerCommand::NativeConnectionOffer(intent)
            }
            Payload::SessionInvite(_)
            | Payload::SessionAccept(_)
            | Payload::SessionUpdate(_)
            | Payload::SessionEnd(_)
            | Payload::SessionReject(_)
            | Payload::SessionCancel(_) => {
                let Ok(Some(request)) = crate::canonical_sessions::command(e) else {
                    return self.rejection_request(credentials, d, e);
                };
                PeerCommand::SessionControl(request)
            }
            Payload::MessageRead(_) => {
                let Ok(Some(command)) = crate::canonical_receipts::command(e) else {
                    return self.rejection_request(credentials, d, e);
                };
                PeerCommand::ReadReceipt(command)
            }
            Payload::ConversationGet(input) => {
                if crate::canonical_subscriptions::assert_read_scopes(e).is_err() {
                    return self.rejection_request(credentials, d, e);
                }
                let Ok(query) = crate::canonical_subscriptions::snapshot_query(input) else {
                    return self.rejection_request(credentials, d, e);
                };
                PeerCommand::Snapshot {
                    conversation_id: e
                        .scope(Scope::Conversation)
                        .ok_or(DispatchError::ScopeDenied)?
                        .into(),
                    query,
                }
            }
            Payload::ConversationSubscribe(_) => {
                let Ok(command) = crate::canonical_subscriptions::command(e) else {
                    return self.rejection_request(credentials, d, e);
                };
                PeerCommand::Subscription(command)
            }
            Payload::ConversationCreate(_)
            | Payload::ConversationClose(_)
            | Payload::ConversationList(_) => {
                let Ok(Some(operation)) = crate::canonical_conversations::operation(e) else {
                    return self.rejection_request(credentials, d, e);
                };
                let candidate_cid = matches!(operation, connect_protocol::Operation::Create { .. })
                    .then(|| format!("conv_{}", uuid::Uuid::new_v4().simple()));
                PeerCommand::Conversation(PeerConversationCommand {
                    operation,
                    candidate_cid,
                })
            }
            Payload::ConversationParticipantAdd(_)
            | Payload::ConversationParticipantUpdate(_)
            | Payload::ConversationParticipantRemove(_) => {
                let Ok(Some(request)) = crate::canonical_membership::request(e) else {
                    return self.rejection_request(credentials, d, e);
                };
                PeerCommand::Membership(request)
            }
            Payload::OperationGet(_)
            | Payload::OperationCancel(_)
            | Payload::OperationReconcile(_) => {
                if e.scope(Scope::Reply).is_some() {
                    return self.rejection_request(credentials, d, e);
                }
                let Ok(Some(action)) = crate::canonical_operations::action(e) else {
                    return self.rejection_request(credentials, d, e);
                };
                PeerCommand::Operation(PeerOperationClaim {
                    action,
                    conversation_id: e.scope(Scope::Conversation).map(str::to_owned),
                    session_id: e.scope(Scope::Session).map(str::to_owned),
                    connection_id: e.scope(Scope::Connection).map(str::to_owned),
                })
            }
            Payload::SessionConsult(_)
            | Payload::SessionConsultReturn(_)
            | Payload::SessionHandoff(_)
            | Payload::ConnectionReplace(_) => {
                let Ok(Some(command)) = crate::canonical_transitions::command(e) else {
                    return self.rejection_request(credentials, d, e);
                };
                PeerCommand::Transition(command)
            }
            _ => return self.rejection_request(credentials, d, e),
        };
        let sig = &e.original()["signature"];
        Ok(PeerAuthorityRequest {
            credentials: credentials
                .iter()
                .map(|c| c.token_id.clone().ok_or(DispatchError::Authority))
                .collect::<Result<_, _>>()?,
            device: device(d),
            key_id: sig["keyid"]
                .as_str()
                .ok_or(DispatchError::Signature)?
                .into(),
            algorithm: sig["alg"].as_str().ok_or(DispatchError::Signature)?.into(),
            command,
        })
    }
    fn rejection_request(
        &self,
        credentials: &[&ValidatedBearer],
        d: &Device,
        e: &Envelope,
    ) -> Result<PeerAuthorityRequest, DispatchError> {
        let sig = &e.original()["signature"];
        Ok(PeerAuthorityRequest {
            credentials: credentials
                .iter()
                .map(|c| c.token_id.clone().ok_or(DispatchError::Authentication))
                .collect::<Result<_, _>>()?,
            device: device(d),
            key_id: sig["keyid"]
                .as_str()
                .ok_or(DispatchError::Signature)?
                .into(),
            algorithm: sig["alg"].as_str().ok_or(DispatchError::Signature)?.into(),
            command: PeerCommand::Binding,
        })
    }
    /// Protected standalone-dispatch composition; it does not create a physical
    /// peer binding or bypass normal canonical authentication on a listener.
    pub fn invocation_authority(
        self: &Arc<Self>,
        credential: ValidatedBearer,
        device: Device,
    ) -> Result<Arc<dyn rvoip_uctp::v2::auth_dispatch::CurrentAuthority>, DispatchError> {
        let identity = Identifier::try_from(credential.principal.subject.clone())?;
        Ok(Arc::new(Bound {
            policy: self.clone(),
            credential,
            device,
            identity,
        }))
    }
    async fn admit(
        &self,
        credentials: Vec<ValidatedBearer>,
        d: &Device,
        identity: &Identifier,
        e: &Envelope,
    ) -> Result<AuthorityLease, DispatchError> {
        let record_principal = credentials
            .last()
            .ok_or(DispatchError::Authority)?
            .principal
            .clone();
        let refs = credentials.iter().collect::<Vec<_>>();
        let request = self.request(&refs, d, e)?;
        if credentials
            .iter()
            .any(|c| c.principal.subject != identity.as_str())
        {
            return Err(DispatchError::Authority);
        }
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        if let PeerCommand::Transition(command) = &request.command {
            if let Some(runtime) = self.runtime.upgrade() {
                runtime
                    .await_native_session_enrollment(&record_principal, command, deadline)
                    .await?;
            }
        }
        let invocation_id = e.id().to_owned();
        let command = e.payload().kind();
        let policy = self.id.clone();
        let timing = Arc::new(Mutex::new(lifetime::CommandTiming::start(
            e.payload().kind(),
            self.registry.command_timings.clone(),
        )));
        let store = self.store.clone();
        let lifetime = self.stop.clone();
        let wait =
            AuthorityWait::new(deadline.saturating_duration_since(tokio::time::Instant::now()));
        let _cancel = wait.cancel_on_drop();
        let runtime = self.runtime.upgrade();
        let read_trace = lifetime::read_admission_trace(command);
        // A read of a conversation that is being changed gives back what it
        // took and is admitted again once the change has ended.
        let read_of = match &request.command {
            PeerCommand::Snapshot {
                conversation_id, ..
            } => Some(conversation_id.clone()),
            PeerCommand::Subscription(subscription) => Some(subscription.conversation_id.clone()),
            _ => None,
        };
        let read_refused = Arc::new(Mutex::new(None::<connect_protocol::Error>));
        let refused_here = read_refused.clone();
        let read_runtime = runtime.clone();
        let attempt = move || {
            let read_span = read_trace.map(|(observation, queued)| {
                let span = tracing::debug_span!(target: "connect_store::peer_admission",
                    "peer_read", observation, command);
                {
                    let _entered = span.enter();
                    tracing::debug!(target: "connect_store::peer_admission",
                        queue_wait_us=queued.elapsed().as_micros() as u64,
                        "Peer read entered the blocking worker");
                }
                span
            });
            let _read_entered = read_span.as_ref().map(tracing::Span::enter);
            // Test-only SQL accounting, named by the closed static wire kind.
            #[cfg(feature = "test-support")]
            let _sql = connect_store::native_handoff_pilot_for_test::enter(command);
            let reading = match (&runtime, &request.command) {
                (
                    Some(runtime),
                    PeerCommand::Operation(PeerOperationClaim {
                        action: connect_protocol::transitions::OperationAction::Get { operation_id },
                        ..
                    }),
                ) => Some(
                    runtime.operation_interests.admitting(
                        credentials
                            .last()
                            .ok_or(DispatchError::Authority)?
                            .principal
                            .subject
                            .as_str(),
                        operation_id,
                    ),
                ),
                _ => None,
            };
            let (mut proof, replacement) =
                replacement::admit(&store, runtime.as_deref(), &request, &credentials, &wait)
                    .map_err(|error| {
                        observe_unavailable("peer-policy", command, "store-admit", &error);
                        // The wire shows most refusals of a data message as
                        // plain "forbidden". The log keeps the server's own
                        // code, so a refused send is never a silent one.
                        if matches!(&request.command, PeerCommand::NativeStream(intent)
                            if intent.command == connect_protocol::native_streams::Command::Data)
                        {
                            crate::canonical_native_data::failure("authority-admission", &error);
                        }
                        if connect_store::ReadRefusal::of(&error).is_some() {
                            if let Ok(mut refused) = refused_here.lock() {
                                *refused = Some(error.clone());
                            }
                        }
                        admission_error(&request.command, error)
                    })?;
            // A snapshot is read by its handler under this admission, which
            // cannot be given back there. Look before it is handed over.
            if let (
                PeerCommand::Snapshot {
                    conversation_id, ..
                },
                Some(runtime),
            ) = (&request.command, &runtime)
            {
                use crate::session_runtime::membership_journal::host::ReadState;
                if runtime.read_state(conversation_id) == ReadState::Changing {
                    drop((proof, replacement));
                    let error = connect_store::ReadRefusal::session_change();
                    if let Ok(mut refused) = refused_here.lock() {
                        *refused = Some(error.clone());
                    }
                    return Err(admission_error(&request.command, error));
                }
            }
            let mut bindings = credentials
                .iter()
                .enumerate()
                .map(|(index, c)| {
                    // A rotation also validates the old credential. Only the
                    // final credential is carried in the admitted proof.
                    let binding = if index + 1 == credentials.len() {
                        StoreCredentialBinding::from_peer(&proof, c)
                    } else {
                        StoreCredentialBinding::from_validated(&store, c)
                    };
                    binding.map_err(|_| DispatchError::Authority)
                })
                .collect::<Result<Vec<_>, _>>()?;
            let source_expiry = credentials
                .iter()
                .map(|c| {
                    c.principal
                        .expires_at
                        .map(|time| time.timestamp())
                        .ok_or(DispatchError::Authority)
                })
                .collect::<Result<Vec<_>, _>>()?
                .into_iter()
                .min()
                .ok_or(DispatchError::Authority)?;
            proof
                .limit_expiry(source_expiry)
                .map_err(|_| DispatchError::Authority)?;
            let mut binding = bindings.pop().ok_or(DispatchError::Authority)?;
            binding.controller = proof.runtime_controller_witness();
            if bindings
                .iter()
                .any(|b| !b.principal().has_same_owner(binding.principal()))
                || !proof.current()
            {
                return Err(DispatchError::Authority);
            }
            let credential = credentials
                .last()
                .cloned()
                .ok_or(DispatchError::Authority)?;
            let end = chrono::DateTime::from_timestamp(proof.expires_at(), 0)
                .ok_or(DispatchError::Authority)?
                .min(
                    credential
                        .principal
                        .expires_at
                        .ok_or(DispatchError::Authority)?,
                );
            let duration = (end - chrono::Utc::now())
                .to_std()
                .map_err(|_| DispatchError::Authority)?;
            let mut timing = timing.lock().map_err(|_| DispatchError::Authority)?.take();
            if let Some(timing) = &mut timing {
                timing.admitted();
            }
            let grant = Arc::new(Grant {
                policy,
                invocation_id,
                proof,
                reading,
                replacement,
                request,
                credential,
                native_stream_plan: Mutex::new(None),
                webrtc_answer: Mutex::new(None),
                native_data: Mutex::new(Weak::new()),
                _timing: timing,
            });
            let current = grant.clone();
            Ok(AuthorityLease::checking(
                StoreInvocationAuthority::holding(binding, grant),
                tokio::time::Instant::now() + duration,
                move || current.proof.current() && !lifetime.is_cancelled(),
            ))
        };
        let mut read_wait = crate::read_wait::ReadWait::until(deadline);
        let lease = loop {
            match &read_of {
                Some(conversation) => read_wait.before_in(&self.store, conversation),
                None => read_wait.before(&self.store),
            }
            let result = through_storage(&self.store, deadline, &self.stop, || {
                let attempt = attempt.clone();
                async move {
                    tokio::task::spawn_blocking(attempt)
                        .await
                        .map_err(|_| DispatchError::Authority)?
                }
            })
            .await;
            let refused = read_refused.lock().ok().and_then(|mut error| error.take());
            match (&result, refused, &read_of) {
                (Err(_), Some(error), Some(conversation)) => {
                    let again = tokio::select! { biased;
                        _ = self.stop.cancelled() => false,
                        again = read_wait.again(read_runtime.as_deref(), conversation, &error) => again,
                    };
                    if !again {
                        break result;
                    }
                }
                _ => {
                    if result.is_ok() {
                        read_wait.taken();
                    }
                    break result;
                }
            }
        }?;
        if matches!(e.payload(), Payload::RecordingVconFetch(_)) {
            crate::canonical_records::native::authorize(
                self.store.clone(),
                e,
                &record_principal,
                lease,
                self.stop.clone(),
                self.record_references.clone(),
            )
            .await
        } else {
            Ok(lease)
        }
    }
}
impl Drop for StorePeerAuthority {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}
impl StorePeerAuthority {
    fn step_up_body<'a>(
        &'a self,
        old: &'a ValidatedBearer,
        next: &'a ValidatedBearer,
        d: &'a Device,
        i: &'a Identifier,
        requirement: &'a rvoip_uctp::v2::auth_peer::AssuranceRequirement,
        blocked: &'a Envelope,
        response: &'a Envelope,
    ) -> crate::back_reference::Work<'a, Result<AuthorityLease, DispatchError>> {
        Box::pin(async move {
            if !matches!(response.payload(), Payload::IdentityStepUpResponse(_))
                || response.scope(Scope::Reply).is_none()
                || [
                    Scope::Conversation,
                    Scope::Session,
                    Scope::Connection,
                    Scope::Operation,
                ]
                .iter()
                .any(|scope| response.scope(*scope) != blocked.scope(*scope))
                || response
                    .expected_revision()
                    .is_some_and(|revision| Some(revision) != blocked.expected_revision())
                || self.assurance.requirement(blocked).as_ref() != Some(requirement)
                || !self.assurance.permits(blocked, &next.principal)
            {
                return Err(DispatchError::Authority);
            }
            // Validate both enrolled credentials without projecting the successor
            // as the old native source. The original command gets its own current
            // grant after the exact physical credential transition.
            if let PeerCommand::NativeStream(intent) =
                self.request(&[old, next], d, blocked)?.command
            {
                if intent.command != connect_protocol::native_streams::Command::Dtmf
                    && !next.principal.has_scope("connection.offer")
                {
                    return Err(DispatchError::ScopeDenied);
                }
            }
            self.admit(vec![old.clone(), next.clone()], d, i, response)
                .await
        })
    }
}
impl StorePeerAuthority {
    fn step_up_media_body<'a>(
        &'a self,
        transition: Arc<rvoip_uctp::v2::auth_dispatch::VerifiedCredentialRefresh>,
        d: &'a Device,
        i: &'a Identifier,
        blocked: &'a Envelope,
        held: AuthorityLease,
    ) -> crate::back_reference::Work<'a, Result<AuthorityLease, DispatchError>> {
        Box::pin(async move {
            let media = credential_refresh::refresh(self, transition.clone(), held).await?;
            // Do not nest new readers behind a queued writer while retaining the
            // larger transition union. New media already requires the observed
            // successor's current authority, independently of this pending command.
            drop(media);
            self.admit(vec![transition.next().clone()], d, i, blocked)
                .await
        })
    }
}
impl StorePeerAuthority {
    fn identity_body<'a>(
        &'a self,
        c: &'a ValidatedBearer,
        d: &'a Device,
    ) -> crate::back_reference::Work<'a, Result<Identifier, DispatchError>> {
        Box::pin(async move {
            if self.stop.is_cancelled() {
                return Err(DispatchError::Authority);
            }
            let store = self.store.clone();
            let c = c.clone();
            let d = device(d);
            tokio::task::spawn_blocking(move || {
                let binding = StoreCredentialBinding::from_validated(&store, &c)
                    .map_err(|_| DispatchError::Authority)?;
                store
                    .inspect_peer_device(binding.credential_id(), &d)
                    .map_err(|_| DispatchError::Authority)?;
                Identifier::try_from(c.principal.subject).map_err(DispatchError::from)
            })
            .await
            .map_err(|_| DispatchError::Authority)?
        })
    }
}
impl StorePeerAuthority {
    fn refresh_body<'a>(
        &'a self,
        old: &'a ValidatedBearer,
        next: &'a ValidatedBearer,
        d: &'a Device,
        i: &'a Identifier,
        e: &'a Envelope,
    ) -> crate::back_reference::Work<'a, Result<AuthorityLease, DispatchError>> {
        Box::pin(async move { self.admit(vec![old.clone(), next.clone()], d, i, e).await })
    }
}
impl StorePeerAuthority {
    fn refresh_media_body<'a>(
        &'a self,
        refresh: Arc<rvoip_uctp::v2::auth_dispatch::VerifiedCredentialRefresh>,
        held: AuthorityLease,
    ) -> crate::back_reference::Work<'a, Result<AuthorityLease, DispatchError>> {
        Box::pin(async move { credential_refresh::refresh(self, refresh, held).await })
    }
}
impl StorePeerAuthority {
    fn acquire_body<'a>(
        &'a self,
        c: &'a ValidatedBearer,
        d: &'a Device,
        i: &'a Identifier,
        e: &'a Envelope,
    ) -> crate::back_reference::Work<'a, Result<AuthorityLease, DispatchError>> {
        Box::pin(async move { self.admit(vec![c.clone()], d, i, e).await })
    }
}
#[async_trait]
impl PeerAuthority for StorePeerAuthority {
    fn assurance_requirement(
        &self,
        _c: &ValidatedBearer,
        _d: &Device,
        _i: &Identifier,
        e: &Envelope,
    ) -> Result<Option<rvoip_uctp::v2::auth_peer::AssuranceRequirement>, DispatchError> {
        if e.scope(Scope::Reply).is_some() && !crate::canonical_sessions::correlated_cancel(e) {
            return Ok(None);
        }
        let requirement = self.assurance.requirement(e);
        if requirement.is_some() && e.scope(Scope::Operation).is_none() {
            return Err(DispatchError::ScopeDenied);
        }
        Ok(requirement)
    }
    async fn step_up(
        &self,
        old: &ValidatedBearer,
        next: &ValidatedBearer,
        d: &Device,
        i: &Identifier,
        requirement: &rvoip_uctp::v2::auth_peer::AssuranceRequirement,
        blocked: &Envelope,
        response: &Envelope,
    ) -> Result<AuthorityLease, DispatchError> {
        self.step_up_body(old, next, d, i, requirement, blocked, response)
            .await
    }
    async fn step_up_media(
        &self,
        transition: Arc<rvoip_uctp::v2::auth_dispatch::VerifiedCredentialRefresh>,
        d: &Device,
        i: &Identifier,
        blocked: &Envelope,
        held: AuthorityLease,
    ) -> Result<AuthorityLease, DispatchError> {
        self.step_up_media_body(transition, d, i, blocked, held)
            .await
    }
    async fn identity(&self, c: &ValidatedBearer, d: &Device) -> Result<Identifier, DispatchError> {
        self.identity_body(c, d).await
    }
    async fn acquire(
        &self,
        c: &ValidatedBearer,
        d: &Device,
        i: &Identifier,
        e: &Envelope,
    ) -> Result<AuthorityLease, DispatchError> {
        self.acquire_body(c, d, i, e).await
    }
    async fn refresh(
        &self,
        old: &ValidatedBearer,
        next: &ValidatedBearer,
        d: &Device,
        i: &Identifier,
        e: &Envelope,
    ) -> Result<AuthorityLease, DispatchError> {
        self.refresh_body(old, next, d, i, e).await
    }
    async fn refresh_media(
        &self,
        refresh: Arc<rvoip_uctp::v2::auth_dispatch::VerifiedCredentialRefresh>,
        held: AuthorityLease,
    ) -> Result<AuthorityLease, DispatchError> {
        self.refresh_media_body(refresh, held).await
    }
    fn negotiation_answer(
        &self,
        c: &ValidatedBearer,
        d: &Device,
        i: &Identifier,
        offer: &Envelope,
        answer: &Envelope,
        h: &AuthorityLease,
    ) -> Result<AuthorityLease, DispatchError> {
        let grant = self.native_held(c, d, i, h)?;
        if offer.original()["payload"]["substrate"] == "websocket+webrtc" {
            self.webrtc_outgoing(grant, offer, answer)?;
        } else {
            self.native_outgoing(grant, offer, answer, true)?;
        }
        Ok(h.retained())
    }
    fn exchange_request(
        &self,
        c: &ValidatedBearer,
        d: &Device,
        i: &Identifier,
        offer: &Envelope,
        request: &Envelope,
        h: &AuthorityLease,
    ) -> Result<AuthorityLease, DispatchError> {
        let grant = self.native_held(c, d, i, h)?;
        self.native_outgoing(grant, offer, request, false)?;
        Ok(h.retained())
    }
    fn exchange_reply(
        &self,
        c: &ValidatedBearer,
        d: &Device,
        i: &Identifier,
        request: &Envelope,
        reply: &Envelope,
        h: &AuthorityLease,
    ) -> Result<rvoip_uctp::v2::auth_dispatch::ExchangeReplyAuthority, DispatchError> {
        if let Some(result) = crate::canonical_native_subscriptions::reply(
            &self.store,
            &self.stop,
            c,
            d,
            i,
            request,
            reply,
            h,
        ) {
            return result;
        }
        use rvoip_auth_core::sig9421::{PrincipalVerificationKey, ResolvedVerificationKey};
        let grant = self.native_held(c, d, i, h)?;
        self.native_scopes(&grant.request.command, request)?;
        self.native_scopes(&grant.request.command, reply)?;
        let p = &reply.original()["payload"];
        let setup = &request.original()["payload"]["substrate_setup"];
        if request.kind() != "connection.offer"
            || reply.kind() != "connection.answer"
            || reply.scope(Scope::Reply) != Some(request.id())
            || p["substrate_setup"] != *setup
            || p["substrate"] != request.original()["payload"]["substrate"]
            || p["by_participant"].as_str() != grant.proof.native_member().map(|v| v.0)
            || setup["offer_id"] != grant.invocation_id
            || reply.original()["signature"]["keyid"] != grant.request.key_id
            || reply.original()["signature"]["alg"] != grant.request.algorithm
        {
            return Err(DispatchError::Authority);
        }
        let expected=setup["streams"].as_array().ok_or(DispatchError::Authority)?.iter().map(|s|serde_json::json!({"id":s["strm_id"],"kind":s["kind"],"direction":match s["direction"].as_str(){Some("sendonly")=>"recvonly",Some("recvonly")=>"sendonly",Some("sendrecv")=>"sendrecv",_=>"inactive"},"codec":s["codec"]})).collect::<Vec<_>>();
        if p["streams_answered"] != serde_json::json!(expected) {
            return Err(DispatchError::Authority);
        }
        let current = &grant.proof.key;
        let key = PrincipalVerificationKey::from_current(
            &c.principal,
            grant.request.key_id.clone(),
            ResolvedVerificationKey {
                public_key: current.public_key.clone(),
                algorithm: current.algorithm.as_str().into(),
                not_before: chrono::DateTime::from_timestamp(current.not_before, 0),
                expires_at: chrono::DateTime::from_timestamp(current.expires_at, 0),
                revoked: false,
            },
        )
        .map_err(|_| DispatchError::Authority)?;
        Ok(rvoip_uctp::v2::auth_dispatch::ExchangeReplyAuthority {
            lease: h.retained(),
            key,
        })
    }
    fn authority_lifetime(
        &self,
        c: &ValidatedBearer,
        d: &Device,
        i: &Identifier,
        held: &AuthorityLease,
    ) -> Result<AuthorityLifetime, DispatchError> {
        let authority = held
            .authority::<StoreInvocationAuthority>()
            .ok_or(DispatchError::Authority)?;
        let grant = authority
            .guard::<Arc<Grant>>()
            .ok_or(DispatchError::Authority)?;
        if grant.policy != self.id
            || !grant.proof.current()
            || self.stop.is_cancelled()
            || !authority.binding().matches(&c.principal)
            || c.token_id.as_deref() != Some(authority.binding().credential_id())
            || c.issued_at != grant.credential.issued_at
            || grant.request.device != device(d)
            || i.as_str() != c.principal.subject
        {
            return Err(DispatchError::Authority);
        }
        let mut request = grant.request.clone();
        request.credentials = vec![authority.binding().credential_id().into()];
        request.command = PeerCommand::Binding;
        let watch = Arc::new(Watch {
            credential: c.clone(),
            request,
            signal: CancellationToken::new(),
        });
        let mut records = self
            .registry
            .watches
            .lock()
            .map_err(|_| DispatchError::Authority)?;
        records.retain(|r| r.strong_count() > 0);
        if records.len() >= self.registry.capacity {
            return Err(DispatchError::Capacity);
        }
        records.push(Arc::downgrade(&watch));
        drop(records);
        // Cover a change committed before this binding was being watched.
        self.registry.wake.notify_one();
        // The union lease protects refresh verification and delivery under both
        // credentials. The new binding's lifetime belongs to its own current
        // credential and key, so it does not inherit the predecessor's expiry.
        let expiry = chrono::DateTime::from_timestamp(
            grant
                .proof
                .metadata
                .actor
                .expires_at
                .min(grant.proof.key.expires_at),
            0,
        )
        .ok_or(DispatchError::Authority)?;
        let principal_expiry = c.principal.expires_at.ok_or(DispatchError::Authority)?;
        let end = expiry.min(principal_expiry);
        let duration = (end - chrono::Utc::now())
            .to_std()
            .map_err(|_| DispatchError::Authority)?;
        let reason = if end == principal_expiry
            || grant.proof.metadata.actor.expires_at < grant.proof.key.expires_at
        {
            RetirementReason::CredentialExpired
        } else {
            RetirementReason::AuthorityRetired
        };
        AuthorityLifetime::new(watch.signal.clone(), RetirementReason::AuthorityRetired)
            .with_signal(self.stop.child_token(), RetirementReason::AuthorityRetired)
            .map(|l| {
                l.with_deadline(tokio::time::Instant::now() + duration, reason)
                    .with_custody(watch)
            })
    }
}

/// Hold one signed command through a failed statement until its deadline. The
/// read repeats once, then waits for a commit, which shows that storage works
/// again. A busy lock already waits inside the attempt, and a changed or unsafe
/// authority file cannot be waited out. The deadline is never extended, and the
/// temporary refusal is what the peer gets when it passes.
async fn through_storage<T, F, Fut>(
    store: &Store,
    deadline: tokio::time::Instant,
    stop: &CancellationToken,
    mut attempt: F,
) -> Result<T, DispatchError>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T, DispatchError>>,
{
    let mut result = attempt().await;
    if !matches!(result, Err(DispatchError::StorageUnavailable)) {
        return result;
    }
    // Watch before the repeat, so a commit during it is not missed.
    let Ok(mut commits) = store.movement_cursor() else {
        return result;
    };
    loop {
        if stop.is_cancelled() {
            return Err(DispatchError::Authority);
        }
        if tokio::time::Instant::now() >= deadline {
            return result;
        }
        commits.begin_scan();
        result = attempt().await;
        if !matches!(result, Err(DispatchError::StorageUnavailable)) {
            return result;
        }
        tokio::select! { biased;
            _ = stop.cancelled() => return Err(DispatchError::Authority),
            _ = tokio::time::sleep_until(deadline) => return result,
            _ = commits.changed() => {}
        }
    }
}

/// Clients read `AuthorityUnavailable` as "nothing was recorded". An accepted
/// command that prepares media repeats this same admission after its own work
/// has begun and keeps the plain refusal. A subscription records nothing, and
/// its admission checks the signer's credential, Device, key and current
/// membership before it reads the history that may be unavailable.
fn admission_error(command: &PeerCommand, error: connect_protocol::Error) -> DispatchError {
    match command {
        PeerCommand::Subscription(_) if error.code == "unavailable" => {
            DispatchError::AuthorityUnavailable
        }
        _ => store_error(error),
    }
}
fn store_error(error: connect_protocol::Error) -> DispatchError {
    match error.code.as_str() {
        "unauthorized" => DispatchError::Authentication,
        "capacity-exceeded" => DispatchError::Capacity,
        "authority-busy" => DispatchError::AuthorityBusy,
        "authority-unavailable" => DispatchError::AuthorityUnavailable,
        "storage-unavailable" => DispatchError::StorageUnavailable,
        _ => DispatchError::Authority,
    }
}
struct Bound {
    policy: Arc<StorePeerAuthority>,
    credential: ValidatedBearer,
    device: Device,
    identity: Identifier,
}
impl Bound {
    fn acquire_body<'a>(
        &'a self,
        p: &'a rvoip_core::AuthenticatedPrincipal,
        e: &'a Envelope,
    ) -> crate::back_reference::Work<'a, Result<AuthorityLease, DispatchError>> {
        Box::pin(async move {
            let original = &self.credential.principal;
            if !p.has_same_owner(original)
                || p.scopes != original.scopes
                || p.expires_at != original.expires_at
                || p.method != original.method
            {
                return Err(DispatchError::Authority);
            }
            self.policy
                .acquire(&self.credential, &self.device, &self.identity, e)
                .await
        })
    }
}
#[async_trait]
impl rvoip_uctp::v2::auth_dispatch::CurrentAuthority for Bound {
    async fn acquire(
        &self,
        p: &rvoip_core::AuthenticatedPrincipal,
        e: &Envelope,
    ) -> Result<AuthorityLease, DispatchError> {
        self.acquire_body(p, e).await
    }
}

impl StorePeerAuthority {
    fn native_held<'a>(
        &self,
        c: &ValidatedBearer,
        d: &Device,
        i: &Identifier,
        h: &'a AuthorityLease,
    ) -> Result<&'a Grant, DispatchError> {
        let authority = h
            .authority::<StoreInvocationAuthority>()
            .ok_or(DispatchError::Authority)?;
        let grant = authority
            .guard::<Arc<Grant>>()
            .ok_or(DispatchError::Authority)?;
        if !h.current()
            || !grant.proof.current()
            || grant.policy != self.id
            || self.stop.is_cancelled()
            || !authority.binding().matches(&c.principal)
            || c.token_id.as_deref() != Some(authority.binding().credential_id())
            || c.issued_at != grant.credential.issued_at
            || grant.request.device != device(d)
            || i.as_str() != c.principal.subject
            || !matches!(
                grant.request.command,
                PeerCommand::NativeConnectionOffer(_) | PeerCommand::NativeStream(_)
            )
        {
            return Err(DispatchError::Authority);
        }
        if matches!(grant.request.command, PeerCommand::NativeStream(_))
            && grant
                .native_stream_plan
                .try_lock()
                .map_err(|_| DispatchError::Authority)?
                .is_none()
        {
            return Err(DispatchError::Authority);
        }
        Ok(grant)
    }
    fn native_scopes(&self, command: &PeerCommand, e: &Envelope) -> Result<(), DispatchError> {
        let (cid, sid, conn, op) = match command {
            PeerCommand::NativeConnectionOffer(i) => (
                i.conversation_id.as_str(),
                i.session_id.as_str(),
                i.connection_id.as_str(),
                i.operation_id.as_str(),
            ),
            PeerCommand::NativeStream(i) => (
                i.conversation_id.as_str(),
                i.session_id.as_str(),
                i.connection_id.as_str(),
                i.operation_id.as_str(),
            ),
            _ => return Err(DispatchError::Authority),
        };
        if e.scope(Scope::Conversation) != Some(cid)
            || e.scope(Scope::Session) != Some(sid)
            || e.scope(Scope::Connection) != Some(conn)
            || e.scope(Scope::Operation) != Some(op)
        {
            return Err(DispatchError::ScopeDenied);
        }
        Ok(())
    }
    fn native_outgoing(
        &self,
        grant: &Grant,
        offer: &Envelope,
        frame: &Envelope,
        answer: bool,
    ) -> Result<(), DispatchError> {
        if matches!(grant.request.command, PeerCommand::NativeStream(_)) {
            return self.native_stream_outgoing(grant, offer, frame, answer);
        }
        let PeerCommand::NativeConnectionOffer(intent) = &grant.request.command else {
            return Err(DispatchError::Authority);
        };
        if crate::canonical_native::intent(offer).as_ref() != Ok(intent)
            || offer.id() != grant.invocation_id
        {
            return Err(DispatchError::Authority);
        }
        self.native_scopes(&grant.request.command, frame)?;
        let p = &frame.original()["payload"];
        let setup = &p["substrate_setup"];
        if frame.kind()
            != if answer {
                "connection.answer"
            } else {
                "connection.offer"
            }
            || frame.scope(Scope::Reply) != if answer { Some(offer.id()) } else { None }
            || p["substrate"] != intent.offer["substrate"]
            || p["by_participant"].as_str() != grant.proof.native_member().map(|v| v.0)
            || setup["kind"] != "native-prepared/1"
            || setup["offer_id"] != offer.id()
            || setup["revision"].as_u64() != Some(intent.expected_revision.unwrap_or(0) + 1)
        {
            return Err(DispatchError::Authority);
        }
        let streams = setup["streams"]
            .as_array()
            .ok_or(DispatchError::Authority)?;
        let offered = intent.offer["streams_offered"]
            .as_array()
            .ok_or(DispatchError::Authority)?;
        if streams.is_empty() || streams.len() > 32 || streams.len() > offered.len() {
            return Err(DispatchError::Capacity);
        }
        let normal = |value: &str| match value.to_ascii_lowercase().as_str() {
            "g.711-mu" => "pcmu".to_owned(),
            "g.711-a" => "pcma".to_owned(),
            v => v.to_owned(),
        };
        let mut ids = std::collections::BTreeSet::new();
        for stream in streams {
            let id = stream["strm_id"].as_str().ok_or(DispatchError::Authority)?;
            let source = offered
                .iter()
                .find(|s| s["id"].as_str() == Some(id))
                .ok_or(DispatchError::Authority)?;
            let codec = stream["codec"]["name"]
                .as_str()
                .ok_or(DispatchError::Authority)?;
            let handle = stream["stream_local_id"]
                .as_u64()
                .ok_or(DispatchError::Authority)?;
            let peer_direction = match stream["direction"].as_str() {
                Some("sendonly") => "recvonly",
                Some("recvonly") => "sendonly",
                Some("sendrecv") => "sendrecv",
                _ => return Err(DispatchError::Authority),
            };
            if !ids.insert(id)
                || !(1..=65535).contains(&handle)
                || stream["kind"] != source["kind"]
                || source["direction"] != peer_direction
                || !source["codec_preferences"].as_array().is_some_and(|cs| {
                    cs.iter()
                        .any(|v| v.as_str().is_some_and(|v| normal(v) == normal(codec)))
                })
            {
                return Err(DispatchError::Authority);
            }
        }
        let expected = streams.iter().map(|s| {
            if answer {
                serde_json::json!({"id":s["strm_id"],"kind":s["kind"],"direction":s["direction"],"codec":s["codec"]})
            } else {
                serde_json::json!({"id":s["strm_id"],"kind":s["kind"],"direction":s["direction"],"codec_preferences":[s["codec"]["name"]]})
            }
        }).collect::<Vec<_>>();
        if p[if answer {
            "streams_answered"
        } else {
            "streams_offered"
        }] != serde_json::json!(expected)
        {
            return Err(DispatchError::Authority);
        }
        Ok(())
    }
}

pub(crate) use webrtc::validate as validate_webrtc_resource_answer;

#[cfg(test)]
mod busy_error_tests {
    use super::*;
    use connect_protocol::Error;
    #[test]
    fn temporary_contention_is_typed_separately_from_permanent_authority_file_refusal() {
        assert_eq!(
            store_error(Error::new("authority-busy", "Current authority is busy")),
            DispatchError::AuthorityBusy
        );
        for message in [
            "Authority file changed",
            "Unsafe authority file",
            "Authority files must remain private to the state owner",
        ] {
            assert_eq!(
                store_error(Error::new("authority-unavailable", message)),
                DispatchError::AuthorityUnavailable
            );
        }
        assert_eq!(store_error(Error::forbidden()), DispatchError::Authority);
        assert_eq!(
            store_error(Error::storage()),
            DispatchError::StorageUnavailable
        );
    }

    fn owned() -> (
        tempfile::TempDir,
        Arc<Store>,
        Arc<crate::canonical_runtime::Runtime>,
    ) {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("state.sqlite3");
        let store = Arc::new(Store::initialize(&path, Default::default()).unwrap());
        let runtime = crate::canonical_runtime::Runtime::new(store.clone()).unwrap();
        (directory, store, runtime)
    }
    /// A device move must not fail because one statement failed. The same
    /// signed command goes on after the next commit, inside its own deadline.
    #[tokio::test]
    async fn a_storage_fault_that_clears_before_the_deadline_admits_the_same_command() {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        let (_directory, store, _runtime) = owned();
        let identity = store.create_identity("commit").unwrap();
        let until = chrono::Utc::now().timestamp() + 60;
        let scope = connect_store::Scope::operator();
        let key = store.issue(&identity.id, scope, until).unwrap();
        let actor = store.authenticate(&key.token).unwrap();
        let (healthy, calls) = (AtomicBool::new(false), AtomicUsize::new(0));
        let stop = CancellationToken::new();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        let mut held = std::pin::pin!(through_storage(&store, deadline, &stop, || async {
            calls.fetch_add(1, Ordering::SeqCst);
            if healthy.load(Ordering::SeqCst) {
                Ok(())
            } else {
                Err(DispatchError::StorageUnavailable)
            }
        }));
        assert!(
            tokio::time::timeout(Duration::from_millis(200), held.as_mut())
                .await
                .is_err()
        );
        assert_eq!(calls.load(Ordering::SeqCst), 2, "one repeat, then no ticks");
        healthy.store(true, Ordering::SeqCst);
        store.revoke(&actor, &key.id).unwrap();
        let admitted = tokio::time::timeout(Duration::from_secs(5), held).await;
        assert_eq!(admitted.expect("a commit resumes the command"), Ok(()));
        assert_eq!(calls.load(Ordering::SeqCst), 3);
    }
    #[tokio::test]
    async fn a_lasting_storage_fault_keeps_its_temporary_refusal_at_the_deadline() {
        let (_directory, store, _runtime) = owned();
        let started = tokio::time::Instant::now();
        let within = Duration::from_millis(300);
        let mut calls = 0;
        let refused = through_storage(&store, started + within, &CancellationToken::new(), || {
            calls += 1;
            async { Err::<(), _>(DispatchError::StorageUnavailable) }
        })
        .await;
        assert_eq!(refused, Err(DispatchError::StorageUnavailable));
        assert!(started.elapsed() >= within);
        assert_eq!(
            calls, 2,
            "nothing committed, so nothing may repeat it again"
        );
    }
    #[tokio::test]
    async fn only_a_storage_fault_is_repeated_and_shutdown_ends_the_wait() {
        let (_directory, store, _runtime) = owned();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        let stop = CancellationToken::new();
        for error in [
            DispatchError::Authority,
            DispatchError::Authentication,
            DispatchError::AuthorityBusy,
            DispatchError::AuthorityUnavailable,
        ] {
            let mut calls = 0;
            let refused = through_storage(&store, deadline, &stop, || {
                calls += 1;
                async move { Err::<(), _>(error) }
            })
            .await;
            assert_eq!(refused, Err(error));
            assert_eq!(calls, 1);
        }
        stop.cancel();
        let ended = through_storage(&store, deadline, &stop, || async {
            Err::<(), _>(DispatchError::StorageUnavailable)
        })
        .await;
        assert_eq!(ended, Err(DispatchError::Authority));
    }

    #[test]
    fn only_a_subscription_reports_a_temporary_condition_as_retryable() {
        let temporary = || Error::new("unavailable", "Session receipt has not been published");
        let subscription = PeerCommand::Subscription(connect_store::PeerSubscriptionCommand {
            actor_epoch: None,
            ceiling: None,
            conversation_id: "room".into(),
            query: Default::default(),
            live: true,
        });
        assert_eq!(
            admission_error(&subscription, temporary()),
            DispatchError::AuthorityUnavailable
        );
        assert_eq!(
            admission_error(&subscription, Error::forbidden()),
            DispatchError::Authority
        );
        // These may be checked again after the command has recorded something.
        for other in [
            PeerCommand::Binding,
            PeerCommand::Data {
                conversation_id: "room".into(),
                command: PeerDataCommand::MessageSend,
            },
        ] {
            assert_eq!(
                admission_error(&other, temporary()),
                DispatchError::Authority
            );
        }
        assert_eq!(store_error(temporary()), DispatchError::Authority);
    }
}
