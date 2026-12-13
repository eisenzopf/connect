//! The rvoip adapter for runtime SIP legs ([`RvoipSignal`]) and the
//! `session.invite` initializer that places them ([`RuntimeInitializer`]).
//!
//! One job per invited phone member, in this order (boundary entry 10 (c)):
//!
//! 1. one admission read of the member facts (boundary entries 2 and 3),
//!    snapshotted into the leg's immutable media facts;
//! 2. the leg's own operation is accepted in connect-durable;
//! 3. Core prepares the outbound connection (no network), which plans the
//!    SIP Call-ID; the leg is attached to the runtime Session gate and placed
//!    in [`SipLegHost`];
//! 4. the INVITE goes out only when the host hands the adapter
//!    [`TelephonyEffect::Invite`], i.e. after the effect begin committed;
//!    [`RuntimeInviteAuthority`] refuses any earlier or foreign write without
//!    reading storage;
//! 5. answer -> [`SipLegHost::answered`]; Core admission and the one audio
//!    stream -> [`SipLegHost::connected`], which finishes the leg's operation;
//! 6. the phone's BYE -> [`SipLegHost::remote_ended`]; a local hangup arrives
//!    as [`TelephonyEffect::Hangup`]; either way the job ends the Core
//!    connection and reports [`SipLegHost::released`].
//!
//! The leg writes no Store rows (ruling 2026-12-12 (b)): `session.invite` is
//! an unswitched sessions command whose operation its own Store path already
//! completed at the Session receipt (the admission read requires that).
use super::durable::{LegOutcome, TelephoneAccept, TelephoneIntent, TelephoneOperations};
use super::media::{LegAdmission, LegFacts, RuntimeLegPolicy};
use super::{LegAuthority, SipLegHost, SipSignal};
use crate::canonical_runtime::Runtime;
use crate::initial_telephone::InitialTelephoneRoute;
use crate::{SessionInitialization, SessionInitializer};
use connect_protocol::{session_control::Action, Error, Result};
use connect_session_runtime::binding::{
    Binding, CredentialId, DeviceId as BindingDevice, IdentityId as BindingIdentity, KeyId,
    PreparationId, Resources,
};
use connect_session_runtime::connection::{EndpointId, RuntimeConnectionId};
use connect_session_runtime::telephony::{
    CallId, Direction, EndCause, LegParent, LegSpec, Report, TelephonyEffect,
};
use connect_session_runtime::{OriginalId, SessionKey};
use rvoip_core::adapter::{ConnectionAdapter, EndReason};
use rvoip_core::ids::{
    ConnectionId, ConversationId, DeviceId, EndpointId as CoreEndpointId, IdentityId,
    ParticipantId, SessionId,
};
use rvoip_core::orchestrator::participant_control::ParticipantControlError;
use rvoip_core::participant_transitions::{ParticipantChange, ParticipantMutation};
use rvoip_core::relationships::{
    ConnectionBinding, EndpointBinding, IdentityBinding, Membership, SessionAppearance,
};
use rvoip_core::staged_streams::MediaOwner;
use rvoip_core::stream_lifecycle::{
    EndpointMediaCapabilities, MediaCapability, MediaFormat, Medium,
};
use rvoip_core::{OriginateRequest, Transport};
use rvoip_sip::SipAdapter;
use rvoip_sip_core::{Message, Method};
use rvoip_sip_dialog::transaction::egress::{
    ClientRequestWriteAuthority, ClientRequestWriteFuture, ClientRequestWriteScope,
};
use std::collections::{BTreeSet, HashMap};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::Duration;
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;

/// How often an established leg looks at its admitted SIP dialog. rvoip
/// exposes the dialog's lifetime only as a query
/// (`SipInitialParticipantContext::admitted_route_is_live`), not as an event;
/// the old path polls it at the same interval. No storage is read.
const DIALOG_WATCH: Duration = Duration::from_millis(25);

/// One placed leg's adapter-side handles, by Call-ID.
struct Job {
    /// Fired by [`TelephonyEffect::Invite`]: the effect begin committed.
    invite: Option<oneshot::Sender<()>>,
    /// Fired by [`TelephonyEffect::Hangup`] or [`TelephonyEffect::Ended`].
    hangup: CancellationToken,
    /// The leg's tenant and the credentials it is bound to (endpoint, route),
    /// rechecked when the Store reports an authority change.
    credentials: (connect_session_runtime::TenantId, [String; 2]),
}

/// The rvoip side of [`SipSignal`]: routes the host's media effects to the
/// leg's job. Enqueues and returns; never blocks the owner turn.
pub(crate) struct RvoipSignal {
    jobs: Mutex<HashMap<CallId, Job>>,
    operations: Arc<dyn TelephoneOperations>,
    /// An uncertain dial begin stops the outbound worker (`worker-exited`).
    readiness: Option<Arc<crate::readiness::OperationalReadiness>>,
}

impl RvoipSignal {
    pub(crate) fn supervised(
        operations: Arc<dyn TelephoneOperations>,
        readiness: Option<Arc<crate::readiness::OperationalReadiness>>,
    ) -> Arc<Self> {
        Arc::new(Self {
            jobs: Mutex::new(HashMap::new()),
            operations,
            readiness,
        })
    }

    fn jobs(&self) -> std::sync::MutexGuard<'_, HashMap<CallId, Job>> {
        self.jobs.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Register a leg before it is placed; returns the INVITE permission and
    /// the hangup signal.
    fn register(
        &self,
        call_id: &CallId,
        credentials: (connect_session_runtime::TenantId, [String; 2]),
    ) -> (oneshot::Receiver<()>, CancellationToken) {
        let (tx, rx) = oneshot::channel();
        let hangup = CancellationToken::new();
        self.jobs().insert(
            call_id.clone(),
            Job {
                invite: Some(tx),
                hangup: hangup.clone(),
                credentials,
            },
        );
        (rx, hangup)
    }

    /// The distinct credentials live legs are bound to.
    fn bound_credentials(&self) -> BTreeSet<(connect_session_runtime::TenantId, String)> {
        self.jobs()
            .values()
            .flat_map(|job| {
                let (tenant, ids) = &job.credentials;
                ids.iter().map(move |id| (tenant.clone(), id.clone()))
            })
            .collect()
    }

    fn forget(&self, call_id: &CallId) {
        self.jobs().remove(call_id);
    }
}

impl SipSignal for RvoipSignal {
    fn signal(&self, _session: &SessionKey, effect: TelephonyEffect) {
        match effect {
            TelephonyEffect::Invite { call_id, .. } => {
                if let Some(tx) = self.jobs().get_mut(&call_id).and_then(|j| j.invite.take()) {
                    let _ = tx.send(());
                }
            }
            TelephonyEffect::Hangup { call_id, .. } => {
                if let Some(job) = self.jobs().get(&call_id) {
                    job.hangup.cancel();
                }
            }
            // Inbound answers are not switched; nothing else is a media effect.
            _ => {}
        }
    }

    fn ended(&self, _session: &SessionKey, effect: TelephonyEffect) {
        let TelephonyEffect::Ended {
            call_id,
            original,
            cause,
            ..
        } = effect
        else {
            return;
        };
        let unsent = if let Some(job) = self.jobs().get(&call_id) {
            job.hangup.cancel();
            job.invite.is_some()
        } else {
            false
        };
        // The dial begin's durable write is uncertain and no INVITE went:
        // the outbound worker cannot continue safely (restart recovery
        // closes the row). This is never a remote rejection.
        if unsent && cause == EndCause::Unknown {
            if let Some(readiness) = &self.readiness {
                readiness.fail("sip-outbound");
            }
        }
        if let Some(original) = original {
            let operations = self.operations.clone();
            tokio::spawn(async move {
                let _ = operations.finish(&original, LegOutcome::Ended(cause)).await;
            });
        }
    }
}

/// The INVITE write authority of one runtime leg. Decides from memory only:
/// the request is the leg's own INVITE (method, Call-ID, Request-URI), the
/// host has released it (effect begin committed), and the leg is neither
/// cancelled nor past its deadline. After the leg is live, in-dialog
/// re-INVITEs are allowed while it stays live.
pub(crate) struct RuntimeInviteAuthority {
    call_id: OnceLock<String>,
    uri: rvoip_sip_core::Uri,
    permitted: AtomicBool,
    live: OnceLock<Arc<super::media::LegLive>>,
    cancel: CancellationToken,
    deadline: tokio::time::Instant,
}

fn denied() -> rvoip_sip_transport::Error {
    rvoip_sip_transport::Error::InvalidState("runtime telephone write authority refused".into())
}

impl RuntimeInviteAuthority {
    fn allows(&self, scope: &ClientRequestWriteScope<'_>) -> bool {
        let Message::Request(request) = scope.message else {
            return false;
        };
        let live = self.live.get().is_some_and(|l| l.is_live());
        request.method() == Method::Invite
            && !self.cancel.is_cancelled()
            && self.permitted.load(Ordering::Acquire)
            && (live || tokio::time::Instant::now() < self.deadline)
            && request.call_id().map(|v| v.value()).as_deref()
                == self.call_id.get().map(String::as_str)
            && request.uri == self.uri
    }
}

#[async_trait::async_trait]
impl ClientRequestWriteAuthority for RuntimeInviteAuthority {
    async fn write(
        &self,
        scope: &ClientRequestWriteScope<'_>,
        io: ClientRequestWriteFuture<'_>,
    ) -> rvoip_sip_transport::Result<rvoip_sip_transport::TransportRoute> {
        if !self.allows(scope) {
            return Err(denied());
        }
        let until = tokio::time::Instant::now() + Duration::from_secs(2);
        tokio::select! { biased;
            _ = self.cancel.cancelled() => Err(denied()),
            _ = tokio::time::sleep_until(until) => Err(denied()),
            result = io => result,
        }
    }
}

/// A configured phone profile: the endpoint identity and its route.
struct Profile {
    identity: String,
    route: InitialTelephoneRoute,
}

/// The `session.invite` initializer on the runtime path. Cancellation and
/// drain also cover the old host it wraps, which still owns consultation
/// (private) legs (boundary entry 10 (b)).
pub(crate) struct RuntimeInitializer {
    runtime: crate::back_reference::BackRef<Runtime>,
    adapter: Arc<SipAdapter>,
    host: Arc<SipLegHost>,
    signal: Arc<RvoipSignal>,
    operations: Arc<dyn TelephoneOperations>,
    profiles: Vec<Profile>,
    legacy: Arc<dyn SessionInitializer>,
    stop: CancellationToken,
    state: Mutex<State>,
    capacity: usize,
    me: Weak<Self>,
}

#[derive(Default)]
struct State {
    closed: bool,
    unconfirmed: bool,
    jobs: tokio::task::JoinSet<Result<()>>,
    /// Running jobs by `credential:operation:participant`, with their Session.
    active: HashMap<String, (String, CancellationToken)>,
}

impl RuntimeInitializer {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        runtime: &Arc<Runtime>,
        adapter: Arc<SipAdapter>,
        host: Arc<SipLegHost>,
        signal: Arc<RvoipSignal>,
        operations: Arc<dyn TelephoneOperations>,
        profiles: Vec<(String, InitialTelephoneRoute)>,
        legacy: Arc<dyn SessionInitializer>,
        capacity: usize,
    ) -> Arc<Self> {
        Arc::new_cyclic(|me| Self {
            me: me.clone(),
            runtime: Arc::downgrade(runtime).into(),
            adapter,
            host,
            signal,
            operations,
            profiles: profiles
                .into_iter()
                .map(|(identity, route)| Profile { identity, route })
                .collect(),
            legacy,
            stop: runtime.stop.child_token(),
            state: Mutex::new(State::default()),
            capacity,
        })
    }

    fn state(&self) -> Result<std::sync::MutexGuard<'_, State>> {
        self.state.lock().map_err(|_| Error::storage())
    }

    async fn initialize_body(self: Arc<Self>, invocation: SessionInitialization) -> Result<()> {
        let runtime = self.runtime.upgrade().ok_or_else(Error::forbidden)?;
        if matches!(
            invocation.request.action,
            Action::End { .. } | Action::Cancel { .. }
        ) {
            for (sid, cancel) in self.state()?.active.values() {
                if sid == &invocation.request.session_id {
                    cancel.cancel();
                }
            }
            return Ok(());
        }
        let Action::Invite { .. } = &invocation.request.action else {
            return Ok(());
        };
        let members = runtime
            .media
            .store
            .initial_telephone_invitees(&invocation.credential_id, &invocation.request)?;
        for (index, profile) in self.profiles.iter().enumerate() {
            let Some(member) = members.iter().find(|m| m.identity_id == profile.identity) else {
                continue;
            };
            let key = format!(
                "{}:{}:{}",
                invocation.credential_id, invocation.request.operation_id, member.participant_id
            );
            let mut state = self.state()?;
            if state.closed || self.stop.is_cancelled() {
                return Err(Error::forbidden());
            }
            while let Some(result) = state.jobs.try_join_next() {
                state.unconfirmed |= !matches!(result, Ok(Ok(())));
            }
            if state.active.contains_key(&key) {
                continue;
            }
            if state.active.len() >= self.capacity {
                return Err(Error::new(
                    "capacity-exceeded",
                    "Initial telephone job capacity exhausted",
                ));
            }
            let cancel = self.stop.child_token();
            state.active.insert(
                key.clone(),
                (invocation.request.session_id.clone(), cancel.clone()),
            );
            let me = self.clone();
            let request = invocation.clone();
            let target = member.participant_id.clone();
            state.jobs.spawn(async move {
                let result = me
                    .clone()
                    .run(request, target, index, key.clone(), cancel)
                    .await;
                if let Ok(mut state) = me.state.lock() {
                    state.active.remove(&key);
                }
                if let Err(error) = &result {
                    tracing::debug!(target: "connect_service::sip_legs", code = %error.code,
                        "Runtime telephone job stopped");
                }
                result
            });
        }
        Ok(())
    }

    /// One phone member's leg, from admission to release. Refusals before
    /// the leg is placed own nothing and return Ok.
    async fn run(
        self: Arc<Self>,
        invocation: SessionInitialization,
        target: String,
        profile: usize,
        key: String,
        cancel: CancellationToken,
    ) -> Result<()> {
        let runtime = self.runtime.upgrade().ok_or_else(Error::forbidden)?;
        let route = self.profiles[profile].route.clone();
        let store = runtime.media.store.clone();
        let (credential, request, policy) = (
            invocation.credential_id.clone(),
            invocation.request.clone(),
            route.policy.clone(),
        );
        let participant = target.clone();
        let admission = match crate::canonical_consultation::store_call(move || {
            store.initial_telephone_admission(&credential, request, &participant, &policy)
        })
        .await
        {
            Ok(admission) => admission,
            Err(error) => {
                tracing::debug!(target: "connect_service::sip_legs", code = %error.code,
                    "Runtime telephone invitation refused before placement");
                return Ok(());
            }
        };
        let source = admission.source.clone();
        let principal =
            crate::authentication::StoreValidator::canonical(runtime.media.store.clone())
                .principal(admission.endpoint_actor.clone())
                .map_err(|_| Error::forbidden())?;
        let Some(session) =
            crate::session_runtime::session_key(principal.tenant.as_deref(), &source.session_id)
        else {
            return Ok(());
        };
        let now = chrono::Utc::now().timestamp();
        let expires_at = admission
            .expires_at
            .min(now + i64::from(route.policy.timeout_seconds));
        let deadline =
            tokio::time::Instant::now() + Duration::from_secs((expires_at - now).max(0) as u64);
        let original = OriginalId::new(operation_id(&key)).map_err(|_| Error::forbidden())?;
        let intent = TelephoneIntent {
            original: original.clone(),
            tenant_id: session.tenant.to_string(),
            owner_id: source.target.identity_id.clone(),
            operation_id: original.as_str().as_bytes().to_vec(),
            digest: digest(&source.session_id, &target, &source.destination),
            expires_at: Some(admission.expires_at.saturating_mul(1000)),
        };
        match self.operations.accept(intent).await? {
            TelephoneAccept::New => {}
            TelephoneAccept::Replay => return Ok(()),
        }
        let placed = self
            .clone()
            .place(
                &runtime,
                &admission,
                principal,
                session,
                original.clone(),
                deadline,
                cancel,
            )
            .await;
        if let Err(error) = &placed {
            // Nothing was placed, so the host will not finish it.
            let _ = self
                .operations
                .finish(&original, LegOutcome::Ended(EndCause::Refused))
                .await;
            tracing::debug!(target: "connect_service::sip_legs", code = %error.code,
                "Runtime telephone leg not placed");
            return Ok(());
        }
        placed?
    }

    /// Prepare, place and run the leg. Errors here mean nothing was placed;
    /// once placed the leg always ends through the host.
    #[allow(clippy::too_many_arguments)]
    async fn place(
        self: Arc<Self>,
        runtime: &Arc<Runtime>,
        admission: &connect_store::InitialTelephoneAdmission,
        principal: rvoip_core::AuthenticatedPrincipal,
        session: SessionKey,
        original: OriginalId,
        deadline: tokio::time::Instant,
        cancel: CancellationToken,
    ) -> Result<Result<()>> {
        let source = &admission.source;
        let target = member_target(&principal, admission)?;
        let writer = Arc::new(RuntimeInviteAuthority {
            call_id: OnceLock::new(),
            uri: source
                .destination
                .parse::<rvoip_sip_core::Uri>()
                .map_err(|_| Error::forbidden())?,
            permitted: AtomicBool::new(false),
            live: OnceLock::new(),
            cancel: cancel.clone(),
            deadline,
        });
        let route = &self
            .profiles
            .iter()
            .find(|p| p.identity == source.target.identity_id)
            .ok_or_else(Error::forbidden)?
            .route;
        let sid = SessionId::from_string(source.session_id.clone());
        let pid = ParticipantId::from_string(source.target.participant_id.clone());
        let prepared = runtime
            .core
            .prepare_outbound_connection(
                OriginateRequest::new(
                    sid.clone(),
                    pid.clone(),
                    source.destination.clone(),
                    rvoip_core::connection::Direction::Outbound,
                    rvoip_core::capability::CapabilityDescriptor::default(),
                )
                .with_transport(Transport::Sip)
                .with_context(
                    route
                        .originate
                        .clone()
                        .with_request_write_authority(writer.clone()),
                ),
            )
            .await
            .map_err(|_| Error::forbidden())?;
        let observer = Arc::new(
            self.adapter
                .initial_participant_observation(&prepared)
                .map_err(|_| Error::forbidden())?,
        );
        let core = prepared.connection_id().clone();
        let call = observer.planned_reference().expose_secret().to_owned();
        writer
            .call_id
            .set(call.clone())
            .map_err(|_| Error::forbidden())?;
        let call_id = CallId::new(call).map_err(|_| Error::forbidden())?;
        let attachment = connect_session_runtime::ConnectionId::new(core.as_str())
            .map_err(|_| Error::forbidden())?;
        // The Session gate: attach the leg (projecting the member's permit).
        let owner = runtime
            .media
            .session_owner
            .get()
            .and_then(Weak::upgrade)
            .ok_or_else(Error::forbidden)?;
        let slot = owner
            .project_attach(
                session.clone(),
                attachment.clone(),
                connect_session_runtime::ParticipantId::new(source.target.participant_id.as_str())
                    .map_err(|_| Error::forbidden())?,
                source.target.membership_epoch,
            )
            .map_err(|_| Error::forbidden())?;
        let detach = Detach {
            owner: Arc::downgrade(&owner),
            slot,
            attachment: attachment.clone(),
        };
        let view = owner.route_view(slot).map_err(|_| Error::forbidden())?;
        let spec = LegSpec {
            connection: attachment.clone(),
            runtime_connection: RuntimeConnectionId::new(core.as_str())
                .map_err(|_| Error::forbidden())?,
            endpoint: EndpointId::new(source.endpoint_id.as_str())
                .map_err(|_| Error::forbidden())?,
            participant: connect_session_runtime::ParticipantId::new(
                source.target.participant_id.as_str(),
            )
            .map_err(|_| Error::forbidden())?,
            call_id: call_id.clone(),
            parent: LegParent::Invitation {
                original: original.clone(),
            },
            direction: Direction::Outbound,
            from_uri: format!("sip:connect@{}", route.policy.sip_authority).into(),
            to_uri: source.destination.clone().into(),
            deadline: self.host.now()
                + deadline
                    .saturating_duration_since(tokio::time::Instant::now())
                    .as_millis() as u64,
        };
        let authority = leg_authority(&self.host, &session, admission)?;
        let (invite, hangup) = self.signal.register(
            &call_id,
            (
                session.tenant.clone(),
                [
                    admission.endpoint_actor.credential_id.clone(),
                    admission.route_actor.credential_id.clone(),
                ],
            ),
        );
        if let Err(refused) = self.host.place(&session, spec, &authority) {
            self.signal.forget(&call_id);
            tracing::debug!(target: "connect_service::sip_legs", ?refused, "Runtime leg refused");
            return Err(Error::forbidden());
        }
        let live = self
            .host
            .liveness(call_id.as_str())
            .ok_or_else(Error::forbidden)?;
        let _ = writer.live.set(live.clone());
        let facts = LegFacts {
            conversation: ConversationId::from_string(source.conversation_id.clone()),
            session: sid.clone(),
            connection: core.clone(),
            attachment,
            principal: principal.clone(),
            operation: original.as_str().to_owned(),
            owner: target.template(&sid, &core)?,
        };
        let admission_policy = RuntimeLegPolicy::new(facts.clone(), view.clone(), live.clone());
        let leg = Leg {
            me: self.clone(),
            runtime: runtime.clone(),
            prepared: Mutex::new(Some(prepared)),
            observer: observer.clone(),
            facts,
            view,
            live,
            writer,
            admission_policy,
            target,
            accept: (
                admission.endpoint_actor.credential_id.clone(),
                connect_protocol::session_control::Request {
                    operation_id: format!("answer-{}", original.as_str()),
                    conversation_id: source.conversation_id.clone(),
                    session_id: source.session_id.clone(),
                    by_participant: Some(source.target.participant_id.clone()),
                    // The topology read with the admission: the runtime leg
                    // writes no Session row before the answer.
                    expected_revision: Some(admission.session_topology_revision),
                    action: Action::Accept {
                        capabilities: serde_json::Value::Null,
                    },
                },
            ),
            call_id: call_id.clone(),
            original,
            deadline,
            cancel: cancel.clone(),
            hangup: hangup.clone(),
        };
        let outcome = leg.call(invite).await;
        // Ended for any reason: hang up what is still up, then release.
        if outcome.is_err() {
            let _ = self.host.hang_up(call_id.as_str(), EndCause::Refused);
        }
        let cleanup = self.adapter.end(core.clone(), EndReason::Normal).await;
        let _ = runtime
            .core
            .end_connection(core.clone(), EndReason::Normal)
            .await;
        let confirmed = cleanup.is_ok() || observer.confirmed_local_absence();
        let _ = self.host.released(call_id.as_str(), confirmed);
        runtime.media.remove_runtime_leg(&core);
        self.signal.forget(&call_id);
        drop(detach);
        if !confirmed {
            return Ok(Err(Error::new(
                "reconciliation-required",
                "Runtime SIP cleanup unconfirmed",
            )));
        }
        if let Err(error) = outcome {
            tracing::debug!(target: "connect_service::sip_legs", code = %error.code,
                "Runtime telephone call ended before ready");
        }
        Ok(Ok(()))
    }
}

#[async_trait::async_trait]
impl SessionInitializer for RuntimeInitializer {
    async fn initialize(&self, invocation: SessionInitialization) -> Result<()> {
        // Invites are placed here only; the old initializer is kept for
        // cancel and drain of the consultation legs its host still owns.
        let me = self.me.upgrade().ok_or_else(Error::forbidden)?;
        me.initialize_body(invocation).await
    }
    fn cancel(&self) {
        if let Ok(mut state) = self.state.lock() {
            state.closed = true;
        }
        self.stop.cancel();
        self.legacy.cancel();
    }
    async fn drain(&self) -> Result<()> {
        self.cancel();
        let (mut jobs, mut failed) = {
            let mut state = self.state()?;
            (std::mem::take(&mut state.jobs), state.unconfirmed)
        };
        while let Some(result) = jobs.join_next().await {
            failed |= !matches!(result, Ok(Ok(())));
        }
        self.state()?.unconfirmed |= failed;
        let legacy = self.legacy.drain().await;
        if failed {
            return Err(Error::new(
                "reconciliation-required",
                "Initial telephone drain includes unconfirmed work",
            ));
        }
        legacy
    }
}

/// Detaches the leg from the runtime Session gate when the job is done.
struct Detach {
    owner: Weak<crate::session_runtime::SessionRuntime>,
    slot: connect_session_runtime::SlotRef,
    attachment: connect_session_runtime::ConnectionId,
}

impl Drop for Detach {
    fn drop(&mut self) {
        if let Some(owner) = self.owner.upgrade() {
            let _ = owner.project_detach(self.slot, &self.attachment);
        }
    }
}

/// The phone member's facts from the admission read, taken once.
#[derive(Clone)]
struct Target {
    member: Membership,
    endpoint: EndpointBinding,
    role: String,
}

impl Target {
    /// The media owner for admission control, before Core prepared the
    /// participant (only the member and endpoint are consulted then).
    fn template(&self, session: &SessionId, core: &ConnectionId) -> Result<MediaOwner> {
        let presence = SessionAppearance::admit(
            &self.member,
            session.clone(),
            Some(crate::canonical_runtime::participant_role(&self.role)),
        )
        .map_err(|_| Error::forbidden())?;
        let connection =
            ConnectionBinding::prepare(&self.member, &presence, &self.endpoint, core.clone())
                .map_err(|_| Error::forbidden())?;
        Ok(self.owner(presence, connection, None))
    }

    /// The media owner of the prepared participant with its negotiated codec.
    fn owner(
        &self,
        presence: SessionAppearance,
        connection: ConnectionBinding,
        codec: Option<&rvoip_core::capability::CodecInfo>,
    ) -> MediaOwner {
        let formats = codec
            .map(|codec| {
                vec![MediaFormat::Encoded {
                    name: match codec.name.to_ascii_lowercase().as_str() {
                        "g.711-mu" => "pcmu".into(),
                        "g.711-a" => "pcma".into(),
                        _ => codec.name.clone(),
                    },
                    clock_rate_hz: codec.clock_rate_hz,
                    channels: codec.channels,
                    fmtp: codec.fmtp.clone(),
                }]
            })
            .unwrap_or_default();
        let caps = EndpointMediaCapabilities {
            send: vec![MediaCapability {
                medium: Medium::Audio,
                formats: formats.clone(),
            }],
            receive: vec![MediaCapability {
                medium: Medium::Audio,
                formats,
            }],
            max_streams: 1,
            renegotiation: false,
        };
        MediaOwner {
            actor: self.member.clone(),
            member: self.member.clone(),
            presence,
            endpoint: self.endpoint.clone(),
            connection,
            local: caps.clone(),
            remote: caps,
            // Narrowed per check by the Session gate.
            send_media: BTreeSet::from([Medium::Audio]),
            receive_media: if self.role != "observer" {
                BTreeSet::from([Medium::Audio])
            } else {
                BTreeSet::new()
            },
            may_control: true,
            may_route_source: false,
        }
    }
}

fn member_target(
    principal: &rvoip_core::AuthenticatedPrincipal,
    admission: &connect_store::InitialTelephoneAdmission,
) -> Result<Target> {
    let source = &admission.source;
    let member = crate::initial_telephone::policy::member(
        principal,
        &source.target,
        admission.conversation_revision,
    )
    .map_err(|_| Error::forbidden())?;
    let identity = IdentityBinding::from_authenticated(
        principal,
        IdentityId::from_string(source.target.identity_id.clone()),
        chrono::Utc::now(),
    )
    .map_err(|_| Error::forbidden())?;
    let mut endpoint = EndpointBinding::provision(
        identity.clone(),
        CoreEndpointId::from_string(source.endpoint_id.clone()),
        DeviceId::from_string(source.device_id.clone()),
        Transport::Sip,
        source.destination.clone(),
    )
    .map_err(|_| Error::forbidden())?;
    endpoint
        .verify(
            &identity,
            "connect-runtime-telephone".into(),
            chrono::Utc::now(),
        )
        .map_err(|_| Error::forbidden())?;
    Ok(Target {
        member,
        endpoint,
        role: source.target.role.clone(),
    })
}

/// The bindings whose revocation or expiry ends the leg: the endpoint and
/// route credentials from the admission read, with expiry on the host clock.
fn leg_authority(
    host: &SipLegHost,
    session: &SessionKey,
    admission: &connect_store::InitialTelephoneAdmission,
) -> Result<LegAuthority> {
    let now = chrono::Utc::now().timestamp();
    let binding = |actor: &connect_store::Actor, device: &str| -> Result<Binding> {
        let left = actor.expires_at.saturating_sub(now).max(0) as u64;
        let invalid = |_| Error::forbidden();
        Ok(Binding {
            tenant: session.tenant.clone(),
            identity: BindingIdentity::new(actor.identity_id.as_str()).map_err(invalid)?,
            credential: CredentialId::new(actor.credential_id.as_str()).map_err(invalid)?,
            key: KeyId::new(actor.credential_id.as_str()).map_err(invalid)?,
            device: BindingDevice::new(device).map_err(invalid)?,
            source_expires_at: host.now().saturating_add(left.saturating_mul(1000)),
            resources: Resources::new([]).map_err(invalid)?,
            preparation: PreparationId::new(actor.credential_id.as_str()).map_err(invalid)?,
        })
    };
    let source = &admission.source;
    Ok(LegAuthority {
        tenant: session.tenant.clone(),
        endpoint: binding(&admission.endpoint_actor, &source.device_id)?,
        route: Some(binding(&admission.route_actor, &source.route_owner_id)?),
    })
}

/// The leg's operation ID: Core participant transitions accept only
/// `[A-Za-z0-9._~-]{1,128}`, so the job key (credential, invite operation,
/// participant) is hashed.
fn operation_id(key: &str) -> String {
    use sha2::{Digest, Sha256};
    format!("tel-{}", hex::encode(&Sha256::digest(key.as_bytes())[..16]))
}

/// The leg operation's request digest: what it dials, for whom.
fn digest(session: &str, participant: &str, destination: &str) -> [u8; 32] {
    use sha2::{Digest, Sha256};
    let mut hash = Sha256::new();
    for part in [session, participant, destination] {
        hash.update((part.len() as u64).to_be_bytes());
        hash.update(part.as_bytes());
    }
    hash.finalize().into()
}

/// One placed leg while its call runs.
struct Leg {
    me: Arc<RuntimeInitializer>,
    runtime: Arc<Runtime>,
    prepared: Mutex<Option<rvoip_core::orchestrator::PreparedOutboundConnection>>,
    observer: Arc<rvoip_sip::SipInitialCallObservation>,
    facts: LegFacts,
    view: Arc<connect_session_runtime::RouteView>,
    live: Arc<super::media::LegLive>,
    writer: Arc<RuntimeInviteAuthority>,
    admission_policy: Arc<RuntimeLegPolicy>,
    target: Target,
    /// The phone's Session acceptance: the sessions command's own Store path
    /// (ruling 2026-12-12 (b)), run with the endpoint credential on answer.
    accept: (String, connect_protocol::session_control::Request),
    call_id: CallId,
    original: OriginalId,
    deadline: tokio::time::Instant,
    cancel: CancellationToken,
    hangup: CancellationToken,
}

fn refused<T>(_: T) -> Error {
    Error::forbidden()
}

impl Leg {
    fn mutation(&self, revision: u64) -> ParticipantMutation {
        ParticipantMutation {
            operation_id: self.facts.operation.clone().into(),
            correlation_id: self.facts.operation.clone().into(),
            expected_revision: revision,
            participant: self.facts.owner.member.participant().clone(),
            change: ParticipantChange::Admit {
                connection: self.facts.connection.clone(),
                role_override: None,
            },
        }
    }

    fn admission(&self) -> Box<LegAdmission> {
        Box::new(LegAdmission {
            control: self.admission_policy.control(),
            cancel: self.cancel.clone(),
            deadline: self.deadline,
        })
    }

    /// Waits for `future` unless the leg is hung up, cancelled or late.
    async fn bounded<T>(&self, future: impl std::future::Future<Output = T>) -> Result<T> {
        tokio::select! { biased;
            _ = self.hangup.cancelled() => Err(Error::forbidden()),
            _ = self.cancel.cancelled() => Err(Error::forbidden()),
            _ = self.runtime.stop.cancelled() => Err(Error::forbidden()),
            _ = tokio::time::sleep_until(self.deadline) => Err(Error::new("timeout", "Runtime telephone leg deadline")),
            value = future => Ok(value),
        }
    }

    async fn call(&self, invite: oneshot::Receiver<()>) -> Result<()> {
        let host = &self.me.host;
        // The INVITE goes out only after its effect begin committed.
        self.bounded(invite).await?.map_err(refused)?;
        self.writer.permitted.store(true, Ordering::Release);
        let sid = self.facts.session.clone();
        let revision = self
            .runtime
            .participant_revision_until(&sid, self.deadline, &self.cancel)
            .await?;
        let prepared = self
            .prepared
            .lock()
            .map_err(|_| Error::storage())?
            .take()
            .ok_or_else(Error::forbidden)?;
        let active = self
            .bounded(prepared.activate_initial_participant_with_held(
                self.facts.principal.clone(),
                self.mutation(revision),
                self.deadline,
                self.cancel.clone(),
                self.admission(),
            ))
            .await?
            .map_err(|error| {
                tracing::debug!(target: "connect_service::sip_legs", ?error, "Runtime activation refused");
                Error::forbidden()
            })?;
        let answer = self
            .bounded(
                self.observer
                    .wait_answered(self.deadline, self.cancel.clone()),
            )
            .await?
            .map_err(refused)?;
        if answer.connection() != &self.facts.connection
            || answer.external_reference().expose_secret() != self.call_id.as_str()
        {
            return Err(Error::forbidden());
        }
        let codec = self.observer.negotiated_audio_codec().map_err(refused)?;
        if !matches!(
            host.answered(self.call_id.as_str(), &codec.name),
            Report::Applied(_)
        ) {
            return Err(Error::forbidden());
        }
        // The phone accepts the Session through the sessions command's own
        // Store path (unswitched; the old answer ran the same command).
        let (credential, mut request) = self.accept.clone();
        request.action = Action::Accept {
            capabilities: serde_json::json!({ "audio": [codec.name] }),
        };
        let store = self.runtime.media.store.clone();
        crate::canonical_consultation::store_call(move || {
            store.execute(
                &credential,
                &connect_protocol::Operation::SessionControl { request },
            )
        })
        .await
        .map_err(|error| {
            tracing::debug!(target: "connect_service::sip_legs", code = %error.code, "Runtime phone Session accept refused");
            error
        })?;
        let revision = self
            .runtime
            .participant_revision_until(&sid, self.deadline, &self.cancel)
            .await?;
        let keeper = Arc::new(Mutex::new(None));
        let (adapter, target, facts, view, live) = (
            self.me.adapter.clone(),
            self.target.clone(),
            self.facts.clone(),
            self.view.clone(),
            self.live.clone(),
        );
        let (cancel, deadline, kept) = (self.cancel.clone(), self.deadline, keeper.clone());
        let callback_codec = codec.clone();
        let media = self.runtime.media.clone();
        let facts_connection = self.facts.connection.clone();
        self.bounded(active.commit_staged_participant_with_held(
            self.mutation(revision),
            self.deadline,
            self.cancel.clone(),
            self.admission(),
            move |p| async move {
                let context = adapter
                    .initial_participant_context(p.clone())
                    .map_err(ParticipantControlError::Core)?;
                let presence = SessionAppearance::admit(
                    &target.member,
                    p.appearance().session().clone(),
                    Some(crate::canonical_runtime::participant_role(&target.role)),
                )
                .map_err(|error| {
                    tracing::debug!(target: "connect_service::sip_legs", ?error, "Runtime leg appearance refused");
                    ParticipantControlError::Authority
                })?;
                let owner = target.owner(presence, p.binding().clone(), Some(&callback_codec));
                let policy = RuntimeLegPolicy::new(LegFacts { owner, ..facts }, view, live);
                media
                    .register_runtime_leg(&facts_connection, &policy)
                    .map_err(ParticipantControlError::Media)?;
                let invocation = policy.invocation(cancel.clone(), deadline);
                let controller = context
                    .prepare_media_controller(
                        // The Session's own policy: Core's media scene admits only
                        // controllers of it; it hands this leg's connection to the
                        // runtime policy registered above.
                        media.clone() as Arc<dyn rvoip_core::staged_streams::MediaPolicy>,
                        4,
                        &invocation,
                    )
                    .map_err(|error| {
                        tracing::debug!(target: "connect_service::sip_legs", ?error, "Runtime leg controller refused");
                        error
                    })?;
                controller
                    .change_with_held(
                        0,
                        &[RuntimeLegPolicy::desired()],
                        &BTreeSet::new(),
                        deadline,
                        cancel,
                        Arc::new(invocation.clone()),
                    )
                    .await
                    .map_err(|error| {
                        tracing::debug!(target: "connect_service::sip_legs", ?error, "Runtime leg streams refused");
                        error
                    })?;
                if controller.active_bindings().len() != 1 {
                    tracing::debug!(target: "connect_service::sip_legs",
                        bindings = controller.active_bindings().len(), "Runtime leg bindings");
                    return Err(ParticipantControlError::Authority);
                }
                policy.set_controller(&controller);
                *kept.lock().map_err(|_| ParticipantControlError::Authority)? =
                    Some((context, controller, policy));
                Ok(Arc::new(invocation) as Arc<dyn std::any::Any + Send + Sync>)
            },
        ))
        .await?
        .map_err(|error| {
            tracing::debug!(target: "connect_service::sip_legs", ?error, "Runtime admission refused");
            Error::forbidden()
        })?;
        if !matches!(host.connected(self.call_id.as_str()), Report::Applied(_)) {
            return Err(Error::forbidden());
        }
        let _ = self
            .me
            .operations
            .finish(&self.original, LegOutcome::Connected)
            .await;
        let (context, controller, policy) = keeper
            .lock()
            .map_err(|_| Error::storage())?
            .as_ref()
            .map(|(context, controller, policy)| {
                (context.clone(), controller.clone(), policy.clone())
            })
            .ok_or_else(Error::forbidden)?;
        // The phone's DTMF goes to the natives through the runtime path
        // (boundary entry 14 (e)); the Store never sees this leg.
        let mut received = None;
        // Established: watch the admitted dialog until either side ends it.
        loop {
            if received.is_none() {
                received = self
                    .me
                    .adapter
                    .subscribe_managed_dtmf_source(
                        &self.runtime.core,
                        self.facts.connection.clone(),
                        &controller,
                        self.facts.principal.clone(),
                    )
                    .ok();
            }
            let input = async {
                match received.as_mut() {
                    Some(subscription) => subscription.recv().await,
                    None => std::future::pending().await,
                }
            };
            tokio::select! { biased;
                observed = input => match observed {
                    Some(observed) => {
                        if let Err(error) = self
                            .runtime
                            .enqueue_runtime_received_dtmf(policy.clone(), observed)
                        {
                            tracing::debug!(target: "connect_service::sip_legs", code = %error.code,
                                "Runtime leg received DTMF refused");
                        }
                        continue;
                    }
                    None => {
                        received = None;
                        continue;
                    }
                },
                _ = self.hangup.cancelled() => return Ok(()),
                _ = self.runtime.stop.cancelled() => {
                    let _ = host.hang_up(self.call_id.as_str(), EndCause::Shutdown);
                    return Ok(());
                }
                _ = self.cancel.cancelled() => {
                    let _ = host.hang_up(self.call_id.as_str(), EndCause::Local);
                    return Ok(());
                }
                _ = tokio::time::sleep(DIALOG_WATCH) => {
                    if !context.admitted_route_is_live() {
                        let _ = host.remote_ended(self.call_id.as_str());
                        return Ok(());
                    }
                }
            }
        }
    }
}

impl crate::Service {
    /// The runtime telephony path's pieces: one durable binding, the leg
    /// host, the rvoip adapter and the initializer.
    pub(crate) fn runtime_telephone(
        &self,
        runtime: &Arc<Runtime>,
        adapter: Arc<SipAdapter>,
        profiles: Vec<(String, InitialTelephoneRoute)>,
        legacy: Arc<dyn SessionInitializer>,
    ) -> Result<Arc<RuntimeInitializer>> {
        let telephone = super::durable::DurableTelephone::new(self.durable()?);
        let signal = RvoipSignal::supervised(telephone.clone(), Some(self.readiness.clone()));
        let limits = self.store.limits();
        let budget = |limit| connect_session_runtime::capacity::Budget {
            limit,
            consumed: 0,
            other: 0,
        };
        let capacity = limits.connections;
        let host = SipLegHost::start(
            telephone.clone(),
            signal.clone(),
            capacity,
            connect_session_runtime::capacity::Limits {
                journal: budget(limits.journal_events),
                receipts: budget(limits.operation_receipts),
            },
            runtime.stop.child_token(),
        );
        runtime
            .sip_legs
            .set(host.clone())
            .map_err(|_| Error::new("conflict", "Runtime SIP legs already installed"))?;
        revocations(&self.store, &host, &signal, runtime.stop.child_token())?;
        Ok(RuntimeInitializer::new(
            runtime, adapter, host, signal, telephone, profiles, legacy, capacity,
        ))
    }
}

/// Wakes the revocation check: the Store's authority-change hint.
struct AuthorityHint(tokio::sync::Notify);
impl connect_store::StoreChangeSignal for AuthorityHint {
    fn changed(&self, change: &connect_store::StoreChange) {
        if matches!(change, connect_store::StoreChange::PeerAuthority) {
            self.0.notify_one();
        }
    }
}

/// Ends live legs whose endpoint or route credential stopped being current.
/// The Store's authority hint wakes it (notifications are hints): it then
/// reads each credential live legs are bound to once, and revokes the
/// refused ones in the host, which hangs those legs up with `Revoked`. No
/// read happens without an authority change.
fn revocations(
    store: &Arc<connect_store::Store>,
    host: &Arc<SipLegHost>,
    signal: &Arc<RvoipSignal>,
    stop: CancellationToken,
) -> Result<()> {
    let hint = Arc::new(AuthorityHint(tokio::sync::Notify::new()));
    let registered: Arc<dyn connect_store::StoreChangeSignal> = hint.clone();
    store.register_store_changes(&registered)?;
    let (store, host, signal) = (store.clone(), Arc::downgrade(host), Arc::downgrade(signal));
    tokio::spawn(async move {
        // The registration lives as long as this task.
        let _registered = registered;
        loop {
            tokio::select! {
                _ = stop.cancelled() => return,
                _ = hint.0.notified() => {}
            }
            let (Some(host), Some(signal)) = (host.upgrade(), signal.upgrade()) else {
                return;
            };
            let bound = signal.bound_credentials();
            if bound.is_empty() {
                continue;
            }
            let store = store.clone();
            let refused = crate::canonical_consultation::store_call(move || {
                Ok(bound
                    .into_iter()
                    .filter(|(_, id)| {
                        store.credential_metadata(id).is_err_and(|error| {
                            matches!(error.code.as_str(), "unauthorized" | "forbidden")
                        })
                    })
                    .collect::<Vec<_>>())
            })
            .await
            .unwrap_or_default();
            for (tenant, id) in refused {
                let Ok(credential) = CredentialId::new(id.as_str()) else {
                    continue;
                };
                let subject = connect_session_runtime::binding::Subject {
                    tenant,
                    kind: connect_session_runtime::binding::SubjectKind::Credential(credential),
                };
                let ended = host.revoke(subject, host.now().saturating_add(60_000));
                tracing::debug!(target: "connect_service::sip_legs", ended, "Runtime legs revoked");
            }
        }
    });
    Ok(())
}
