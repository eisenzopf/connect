//! Own configured telephone agent, using the original canonical Session invite.
mod answer;
mod changes;
pub(crate) mod policy;
mod private_candidate;
#[cfg(feature = "test-support")]
pub(crate) mod projection_hold;
mod write;
use crate::{
    canonical_runtime::Runtime, HostedSessionJob, Service, SessionInitialization,
    SessionInitializer,
};
use connect_protocol::{session_control::Action, Error, Result};
use connect_store::InitialTelephonePolicy;
use rvoip_core::staged_streams::StreamControlError;
use rvoip_core::{
    adapter::*, ids::*, orchestrator::participant_control::*, participant_transitions::*, Transport,
};
use rvoip_sip::{SipAdapter, SipInitialCallObservation, SipOriginateContext};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, OnceLock, Weak},
    time::Duration,
};
use tokio_util::sync::CancellationToken;
#[derive(Clone)]
pub struct InitialTelephoneRoute {
    pub policy: InitialTelephonePolicy,
    pub originate: SipOriginateContext,
    /// The operator's check of a trunk: no answer is recorded, so none is
    /// acknowledged either.
    pub withhold_ack: bool,
}
impl std::fmt::Debug for InitialTelephoneRoute {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("InitialTelephoneRoute(redacted)")
    }
}
struct Profile {
    identity: String,
    route: InitialTelephoneRoute,
}
struct State {
    closed: bool,
    unconfirmed: bool,
    jobs: tokio::task::JoinSet<Result<()>>,
    active: BTreeMap<String, HostedSessionJob>,
    private: BTreeMap<String, tokio::sync::watch::Receiver<private_candidate::Outcome>>,
}
pub(crate) struct Host {
    runtime: crate::back_reference::BackRef<Runtime>,
    adapter: Arc<SipAdapter>,
    profiles: Vec<Profile>,
    gateways: Arc<connect_store::InitialTelephoneGateways>,
    stop: CancellationToken,
    state: Mutex<State>,
    capacity: usize,
}
fn enrollment_error(error: StreamControlError) -> Error {
    match error {
        StreamControlError::NotReady | StreamControlError::MetadataBusy => {
            Error::new("authority-busy", "Telephone media metadata is busy")
        }
        _ => Error::forbidden(),
    }
}
/// Repeat one metadata step of an owned call when the lock that refused it is
/// released. Only contention repeats; any other refusal ends the step. The
/// step never redials, admits or publishes.
async fn contended<T>(
    store: &connect_store::Store,
    stops: [&CancellationToken; 2],
    deadline: tokio::time::Instant,
    mut step: impl FnMut() -> Result<T>,
) -> Result<T> {
    let mut events = crate::canonical_consultation::MovementWait::new(store);
    loop {
        events.arm()?;
        let error = match events.turn_sync(&mut step) {
            Ok(value) => return Ok(value),
            Err(error) if error.code == "authority-busy" => error,
            Err(error) => return Err(error),
        };
        tokio::select! { biased;
            _ = stops[0].cancelled() => return Err(Error::forbidden()),
            _ = stops[1].cancelled() => return Err(Error::forbidden()),
            _ = tokio::time::sleep_until(deadline) => return Err(error),
            _ = events.changed(true) => {}
        }
    }
}
/// Repeat after a named wake, and exactly once more when the deadline arrives.
struct LastAttempt {
    deadline: tokio::time::Instant,
    last: bool,
}
impl LastAttempt {
    fn new(deadline: tokio::time::Instant) -> Self {
        Self {
            deadline,
            last: false,
        }
    }
    /// False once the attempt at the deadline has failed too.
    async fn next(&mut self, woken: impl std::future::Future<Output = ()>) -> bool {
        if self.last {
            return false;
        }
        tokio::select! { biased;
            _ = tokio::time::sleep_until(self.deadline) => self.last = true,
            _ = woken => {}
        }
        true
    }
}
/// Repeat one durable write of an owned call. Unavailable storage waits for the
/// next commit or release. Storage can also recover without either, so the
/// deadline makes one last attempt. The step never dials or admits.
async fn until_stored<T: Send + 'static>(
    store: &Arc<connect_store::Store>,
    stops: [&CancellationToken; 2],
    deadline: tokio::time::Instant,
    step: impl Fn(&connect_store::Store) -> Result<T> + Send + Sync + 'static,
) -> Result<T> {
    let step = Arc::new(step);
    let mut events = crate::canonical_consultation::MovementWait::new(store);
    let mut attempts = LastAttempt::new(deadline);
    loop {
        events.arm()?;
        let scope = events.release_scope();
        let (store, step) = (store.clone(), step.clone());
        let (result, mut turn) = crate::canonical_consultation::store_call(move || {
            Ok(crate::canonical_consultation::in_scope(scope, || {
                connect_store::Store::contended_attempt(|| step(&store))
            }))
        })
        .await?;
        let error = match result {
            Ok(value) => return Ok(value),
            Err(error) => error,
        };
        if !matches!(
            error.code.as_str(),
            "storage-unavailable" | "capacity-exceeded" | "authority-busy"
        ) {
            return Err(error);
        }
        let woken = async {
            tokio::select! { biased;
                _ = turn.released(), if turn.blocked() => {}
                _ = events.changed(true) => {}
            }
        };
        tokio::select! { biased;
            _ = stops[0].cancelled() => return Err(Error::forbidden()),
            _ = stops[1].cancelled() => return Err(Error::forbidden()),
            again = attempts.next(woken) => if !again { return Err(error) },
        }
    }
}
struct Active {
    host: crate::back_reference::BackRef<Host>,
    key: String,
    done: tokio::sync::watch::Sender<bool>,
}
impl Active {
    fn confirmed(self) {
        if let Some(h) = self.host.upgrade() {
            h.state
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .active
                .remove(&self.key);
            self.done.send_replace(true);
        }
    }
}
impl Service {
    pub fn install_initial_telephone_host(
        &self,
        adapter: Arc<SipAdapter>,
        routes: Vec<InitialTelephoneRoute>,
    ) -> Result<()> {
        let runtime = self.canonical_runtime.get().ok_or_else(Error::forbidden)?;
        let closed = runtime
            .host_configuration_closed
            .lock()
            .map_err(|_| Error::storage())?;
        if *closed
            || runtime.stop.is_cancelled()
            || routes.is_empty()
            || routes.len() > self.store.limits().connections
        {
            return Err(Error::forbidden());
        }
        let mut profiles = vec![];
        let mut identities = std::collections::BTreeSet::new();
        for route in routes {
            route.policy.validate()?;
            route.originate.validate().map_err(|_| Error::forbidden())?;
            let actor = self
                .store
                .revalidate(&route.policy.endpoint_credential_id)?;
            actor.require("connection.offer")?;
            actor.require("session.accept")?;
            self.store
                .revalidate(&route.policy.route_credential_id)?
                .require("sip_dial")?;
            if !identities.insert(actor.identity_id.clone()) {
                return Err(Error::new(
                    "conflict",
                    "Initial telephone target has ambiguous configured Endpoints",
                ));
            }
            profiles.push(Profile {
                identity: actor.identity_id,
                route: InitialTelephoneRoute {
                    originate: crate::telephone_target::bounded(route.originate),
                    policy: route.policy,
                    withhold_ack: route.withhold_ack,
                },
            });
        }
        let mut installed = runtime.telephone.lock().map_err(|_| Error::storage())?;
        if let Some(old) = installed.as_ref() {
            if !Arc::ptr_eq(&old.adapter, &adapter) {
                return Err(Error::new(
                    "conflict",
                    "Canonical telephone adapter differs",
                ));
            }
        } else {
            runtime
                .core
                .register(adapter.clone())
                .map_err(|_| Error::new("conflict", "Canonical SIP registration failed"))?;
            *installed = Some(Arc::new(crate::telephone_replacement::TelephoneRuntime {
                adapter: adapter.clone(),
                routes: BTreeMap::new(),
            }));
        }
        let gateways = self.store.install_initial_telephone_gateways(
            profiles
                .iter()
                .map(|profile| profile.route.policy.clone())
                .collect(),
        )?;
        let host = Arc::new(Host {
            runtime: Arc::downgrade(runtime).into(),
            adapter,
            profiles,
            gateways,
            stop: runtime.stop.child_token(),
            state: Mutex::new(State {
                closed: false,
                unconfirmed: false,
                jobs: tokio::task::JoinSet::new(),
                active: BTreeMap::new(),
                private: BTreeMap::new(),
            }),
            capacity: self.store.limits().connections,
        });
        self.install_session_initializer("initial-telephone", Arc::new(Initializer(host.clone())))?;
        runtime
            .initial_telephone_host
            .set(Arc::downgrade(&host).into())
            .map_err(|_| Error::new("conflict", "Initial telephone host already installed"))
    }
}
struct Initializer(Arc<Host>);
impl Initializer {
    fn initialize_body<'a>(
        &'a self,
        invocation: SessionInitialization,
    ) -> crate::back_reference::Work<'a, Result<()>> {
        Box::pin(async move {
            let host = &self.0;
            let runtime = host.runtime.upgrade().ok_or_else(Error::forbidden)?;
            if matches!(
                invocation.request.action,
                Action::End { .. } | Action::Cancel { .. }
            ) {
                let state = host.state.lock().map_err(|_| Error::storage())?;
                for job in state.active.values() {
                    if job.belongs_to(
                        &invocation.request.conversation_id,
                        &invocation.request.session_id,
                    ) {
                        job.cancel();
                    }
                }
                return Ok(());
            }
            let Action::Invite { .. } = &invocation.request.action else {
                return Ok(());
            };
            let store = runtime.media.store.clone();
            let source = invocation.clone();
            let members = crate::canonical_consultation::store_call(move || {
                store.initial_telephone_invitees(&source.credential_id, &source.request)
            })
            .await?;
            for profile in &host.profiles {
                let Some(member) = members.iter().find(|m| m.identity_id == profile.identity)
                else {
                    continue;
                };
                let key = format!(
                    "{}:{}:{}",
                    invocation.credential_id,
                    invocation.request.operation_id,
                    member.participant_id
                );
                let mut state = host.state.lock().map_err(|_| Error::storage())?;
                if state.closed
                    || host.stop.is_cancelled()
                    || !runtime.media.store.session_hosts_open(
                        &invocation.request.conversation_id,
                        &invocation.request.session_id,
                    )?
                {
                    return Err(Error::forbidden());
                }
                while let Some(result) = state.jobs.try_join_next() {
                    state.unconfirmed |= !matches!(result, Ok(Ok(())));
                }
                if state.active.contains_key(&key) {
                    continue;
                }
                if state.active.len() >= host.capacity {
                    return Err(Error::new(
                        "capacity-exceeded",
                        "Initial telephone job capacity exhausted",
                    ));
                }
                let cancel = host.stop.child_token();
                let (job, done) = HostedSessionJob::start(
                    &invocation.request.conversation_id,
                    &invocation.request.session_id,
                    cancel.clone(),
                );
                state.active.insert(key.clone(), job);
                let active = Active {
                    host: Arc::downgrade(host).into(),
                    key,
                    done,
                };
                let route = profile.route.clone();
                let request = invocation.clone();
                let target = member.participant_id.clone();
                let runner = Runner {
                    runtime: host.runtime.clone(),
                    adapter: host.adapter.clone(),
                };
                state.jobs.spawn(async move {
                let result = runner.run(request, target, route, cancel).await;
                if let Err(error) = &result {
                    tracing::debug!(target:"connect_service::initial_telephone",code=%error.code,"Initial telephone job stopped");
                } else {
                    active.confirmed();
                }
                result
            });
            }
            Ok(())
        })
    }
}
#[async_trait::async_trait]
impl SessionInitializer for Initializer {
    async fn initialize(&self, invocation: SessionInitialization) -> Result<()> {
        self.initialize_body(invocation).await
    }
    async fn release_session(&self, cid: &str, sid: &str) -> Result<()> {
        let jobs = self
            .0
            .state
            .lock()
            .map_err(|_| Error::storage())?
            .active
            .values()
            .filter(|job| job.belongs_to(cid, sid))
            .cloned()
            .collect();
        HostedSessionJob::release(jobs).await
    }
    fn cancel(&self) {
        let mut state = self.0.state.lock().unwrap_or_else(|p| p.into_inner());
        state.closed = true;
        self.0.gateways.close();
        self.0.stop.cancel();
    }
    async fn drain(&self) -> Result<()> {
        self.cancel();
        let (mut jobs, mut failed) = {
            let mut state = self.0.state.lock().map_err(|_| Error::storage())?;
            (
                std::mem::replace(&mut state.jobs, tokio::task::JoinSet::new()),
                state.unconfirmed,
            )
        };
        while let Some(result) = jobs.join_next().await {
            failed |= !matches!(result, Ok(Ok(())));
        }
        self.0
            .state
            .lock()
            .map_err(|_| Error::storage())?
            .unconfirmed |= failed;
        if failed {
            Err(Error::new(
                "reconciliation-required",
                "Initial telephone drain includes unconfirmed work",
            ))
        } else {
            Ok(())
        }
    }
}
#[derive(Clone)]
struct Runner {
    runtime: crate::back_reference::BackRef<Runtime>,
    adapter: Arc<SipAdapter>,
}
impl Runner {
    async fn run(
        &self,
        invocation: SessionInitialization,
        target_pid: String,
        route: InitialTelephoneRoute,
        cancel: CancellationToken,
    ) -> Result<()> {
        let runtime = self.runtime.upgrade().ok_or_else(Error::forbidden)?;
        let store = runtime.media.store.clone();
        let credential = invocation.credential_id.clone();
        let request = invocation.request.clone();
        let selected = route.policy.clone();
        let origin = match crate::canonical_consultation::store_call(move || {
            store.prepare_initial_telephone(&credential, request, &target_pid, selected)
        })
        .await
        {
            Ok(origin) => origin,
            Err(error) => {
                // This notification has not allocated any physical resource.
                // Refusal is distinct from uncertainty about an owned call.
                tracing::debug!(target:"connect_service::initial_telephone",code=%error.code,"Initial telephone invitation refused before allocation");
                return Ok(());
            }
        };
        let result = self
            .run_allocated(&runtime, origin.clone(), route, cancel, None)
            .await;
        if result.is_err() {
            let store = runtime.media.store.clone();
            let original = origin.clone();
            let _ = crate::canonical_consultation::store_call(move || {
                store.abandon_initial_telephone_unstarted(&original)
            })
            .await;
        }
        result
    }
    async fn run_allocated(
        &self,
        runtime: &Arc<Runtime>,
        origin: connect_store::InitialTelephoneOrigin,
        route: InitialTelephoneRoute,
        cancel: CancellationToken,
        ready: Option<tokio::sync::watch::Sender<private_candidate::Outcome>>,
    ) -> Result<()> {
        // Keep every fallible authority check before Core allocation in one
        // phase. A terminal replay or withdrawn grant owns no new call and
        // must not poison the host's physical-resource drain.
        if origin.source().is_private_candidate() != ready.is_some() {
            return Err(Error::new(
                "private-context-required",
                "Initial SIP admission purpose does not match its owned job",
            ));
        }
        let allocation: Result<_> = async {
            let store = runtime.media.store.clone();
            let start = origin.clone();
            let Some(attempt) = crate::canonical_consultation::store_call(move || {
                store.begin_initial_telephone_allocation(&start)
            })
            .await?
            else {
                return Ok(None);
            };
            let attempt = Arc::new(attempt);
            let store = runtime.media.store.clone();
            let original = attempt.clone();
            let read = crate::canonical_consultation::store_call(move || {
                store.initial_telephone_allocation_read(&original)
            })
            .await?;
            let target = policy::target(runtime, &read)?;
            Ok(Some((attempt, target)))
        }
        .await;
        let (attempt, target) = match allocation {
            Ok(Some(prepared)) => prepared,
            Ok(None) => return Ok(()),
            Err(error) => {
                tracing::debug!(target:"connect_service::initial_telephone",code=%error.code,"Initial telephone allocation refused before Core work");
                let store = runtime.media.store.clone();
                let original = origin.clone();
                // Only an unstarted attempt may be retired here. An existing
                // submitted attempt remains untouched and never redials.
                let _ = crate::canonical_consultation::store_call(move || {
                    store.abandon_initial_telephone_unstarted(&original)
                })
                .await;
                return Ok(());
            }
        };
        // The allocation read above has ended; open/close observer resources
        // outside its SQL/file interval and before publishing any Core leg.
        let deadline = tokio::time::Instant::now()
            + Duration::from_secs(
                (origin.expires_at() - chrono::Utc::now().timestamp()).max(0) as u64,
            );
        let store = runtime.media.store.clone();
        let observer_stop = cancel.clone();
        let packet_observers = crate::canonical_consultation::store_call(move || {
            store.retain_packet_observers_until(deadline.into_std(), observer_stop.cancelled())
        })
        .await?;
        let sid = SessionId::from_string(origin.source().session_id.clone());
        let writer = Arc::new(write::InviteAuthority {
            runtime: Arc::downgrade(&runtime).into(),
            signal: OnceLock::new(),
            media: OnceLock::new(),
            cancel: cancel.clone(),
            deadline,
            ringing: crate::invite_expiry::Ringing::stating(origin.ring_limit(), deadline),
        });
        let context = route.originate.with_request_write_authority(writer.clone());
        let prepared = runtime
            .core
            .prepare_outbound_connection(
                OriginateRequest::new(
                    sid.clone(),
                    ParticipantId::from_string(origin.source().target.participant_id.clone()),
                    origin.source().destination.clone(),
                    rvoip_core::connection::Direction::Outbound,
                    rvoip_core::capability::CapabilityDescriptor::default(),
                )
                .with_transport(Transport::Sip)
                .with_context(context),
            )
            .await
            .map_err(|_| Error::forbidden())?;
        let observer = Arc::new(
            self.adapter
                .initial_participant_observation(&prepared)
                .map_err(|_| Error::forbidden())?,
        );
        let store = runtime.media.store.clone();
        let a = attempt.clone();
        let core = prepared.connection_id().as_str().to_owned();
        let call = observer.planned_reference().expose_secret().to_owned();
        crate::canonical_consultation::store_call(move || {
            store.record_initial_telephone_allocation(&a, &core, &call)
        })
        .await?;
        let store = runtime.media.store.clone();
        let Some(signal) = crate::canonical_consultation::store_call(move || {
            store.begin_initial_telephone_signaling(attempt)
        })
        .await?
        else {
            return Ok(());
        };
        let signal = Arc::new(signal);
        writer
            .signal
            .set(signal.clone())
            .map_err(|_| Error::forbidden())?;
        let leg = Arc::new_cyclic(|weak| policy::Leg {
            _packet_observers: packet_observers,
            self_ref: weak.clone().into(),
            registry: OnceLock::new(),
            runtime: Arc::downgrade(&runtime).into(),
            signal: signal.clone(),
            target,
            cancel: cancel.clone(),
            deadline,
            prepared: OnceLock::new(),
            media: OnceLock::new(),
            context: OnceLock::new(),
            controller: OnceLock::new(),
            codec: OnceLock::new(),
            binding: OnceLock::new(),
            proof: arc_swap::ArcSwapOption::empty(),
            snapshots: policy::snapshots::Routes::default(),
            enrollment: Default::default(),
            admitted: OnceLock::new(),
            dtmf_registration: OnceLock::new(),
            tone_order: Default::default(),
            unrecorded: Default::default(),
            #[cfg(feature = "test-support")]
            watcher_turns: Default::default(),
            #[cfg(feature = "test-support")]
            watcher_held: tokio::sync::watch::channel(false).0,
            #[cfg(feature = "test-support")]
            watcher_looking: tokio::sync::watch::channel(false).0,
        });
        runtime
            .media
            .register_initial_telephone(&leg)
            .map_err(|_| Error::forbidden())?;
        // From before the INVITE until the call is over: also an answer that
        // crosses a cancel is recorded before the library acknowledges it.
        let recorder = answer::Recorder::start(
            &runtime.media.store,
            observer.hold_answer().map_err(|_| Error::forbidden())?,
            signal.clone(),
            route.withhold_ack,
            leg.cancel.clone(),
        );
        let result = self
            .call(
                &runtime,
                prepared,
                observer.clone(),
                &recorder,
                leg.clone(),
                writer,
                deadline,
                cancel.clone(),
                ready,
            )
            .await;
        // A phone that no longer answers takes its time to confirm the BYE.
        // Whoever stays in the call waits for none of that: the phone is refused
        // every packet, leaves the call's audio and is reported gone first.
        leg.cancel.cancel();
        let source = leg.signal.origin().source();
        let session = SessionId::from_string(source.session_id.clone());
        // The call is given up here, whatever the phone still confirms. Its
        // connection leaves the Session's record in the owner's turn before
        // the BYE is sent, so nothing recorded from now on lists it. The dialog
        // and the media port stay held until the cleanup below has settled,
        // and the person stays a member of the conversation. A server that
        // stops records nothing here: its memory ends with it.
        if !source.is_private_candidate() && !runtime.stop.is_cancelled() {
            if let Some(owner) = runtime.session_owner.get().cloned() {
                let (sid, call) = (source.session_id.clone(), leg.connection());
                let _ = crate::canonical_consultation::store_call(move || {
                    connect_store::RuntimeSessionMedia::retired(
                        owner.as_ref(),
                        &sid,
                        call.as_str(),
                        1,
                    );
                    Ok(())
                })
                .await;
            }
        }
        runtime
            .core
            .detach_session_connection(&session, &leg.connection());
        if let Err(error) = runtime.consultation_call_ended(source, &leg.connection()) {
            tracing::warn!(target:"connect_service::initial_telephone",code=%error.code,"The Session was not told that a telephone call has ended");
        }
        let cleanup = self.adapter.end(leg.connection(), EndReason::Normal).await;
        let _ = runtime
            .core
            .end_connection(leg.connection(), EndReason::Normal)
            .await;
        let refused = recorder.finish().await;
        let absent = Absence {
            observer: observer.clone(),
            refused,
        };
        let store = runtime.media.store.clone();
        let signal = signal.clone();
        let recorded = crate::canonical_consultation::store_call(move || {
            store.settle_initial_telephone_cleanup(&signal, &absent)
        })
        .await;
        runtime.media.remove_initial_telephone(&leg);
        if cleanup.is_err() && !observer.confirmed_local_absence() {
            return Err(Error::new(
                "reconciliation-required",
                "Initial SIP cleanup unconfirmed",
            ));
        }
        recorded?;
        if let Err(error) = result {
            tracing::debug!(target:"connect_service::initial_telephone",code=%error.code,"Initial telephone call ended before ready");
        }
        Ok(())
    }
    async fn call(
        &self,
        runtime: &Arc<Runtime>,
        prepared: rvoip_core::orchestrator::PreparedOutboundConnection,
        observer: Arc<SipInitialCallObservation>,
        recorder: &answer::Recorder,
        leg: Arc<policy::Leg>,
        writer: Arc<write::InviteAuthority>,
        deadline: tokio::time::Instant,
        cancel: CancellationToken,
        ready: Option<tokio::sync::watch::Sender<private_candidate::Outcome>>,
    ) -> Result<()> {
        let sid = SessionId::from_string(leg.signal.origin().source().session_id.clone());
        let mutation = |revision| ParticipantMutation {
            operation_id: leg.signal.origin().operation_id().into(),
            correlation_id: leg.signal.origin().operation_id().into(),
            expected_revision: revision,
            participant: leg.target.member.participant().clone(),
            change: ParticipantChange::Admit {
                connection: leg.connection(),
                role_override: None,
            },
        };
        let revision = runtime
            .participant_revision_until(&sid, deadline, &cancel)
            .await?;
        let private = leg.signal.origin().source().is_private_candidate();
        let held = Box::new(policy::DialInvocation {
            leg: leg.clone(),
            revision,
            media: None,
        });
        let active = if private {
            prepared.activate_private_initial_participant_with_held(
                leg.target.principal.clone(),mutation(revision),deadline,cancel.clone(),held,
            ).await
        } else {
            prepared.activate_initial_participant_with_held(
                leg.target.principal.clone(),
                mutation(revision),
                deadline,
                cancel.clone(),
                held,
            ).await
        }
            .map_err(|error| { tracing::debug!(target:"connect_service::initial_telephone",?error,"Owned initial activation refused"); Error::forbidden() })?;
        let answer::Stored {
            accepted: recorded,
            codec: planned,
        } = recorder.stored(deadline, &cancel).await?;
        // The ACK was allowed after that write. Only then does the library
        // report the answer and start the media.
        let answer = observer
            .wait_answered(deadline, cancel.clone())
            .await
            .map_err(|_| Error::forbidden())?;
        if answer.connection() != &leg.connection()
            || answer.external_reference().expose_secret() != leg.signal.sip_call_id()
        {
            return Err(Error::forbidden());
        }
        let codec = observer
            .negotiated_audio_codec()
            .map_err(|_| Error::forbidden())?;
        if !codec.name.eq_ignore_ascii_case(&planned) {
            return Err(Error::forbidden());
        }
        let origin = recorded.media.ok_or_else(|| {
            Error::new(
                &recorded
                    .problem
                    .unwrap_or_else(|| "authority-unavailable".into()),
                "Observed SIP answer could not be admitted",
            )
        })?;
        leg.media
            .set(origin.clone())
            .map_err(|_| Error::forbidden())?;
        leg.codec.set(codec).map_err(|_| Error::forbidden())?;
        let revision = runtime
            .participant_revision_until(&sid, deadline, &cancel)
            .await?;
        // Answered but not yet admitted. Unavailable storage ends this attempt
        // and its cleanup owns the call; contention waits for its release.
        contended(
            &runtime.media.store,
            [&runtime.stop, &cancel],
            deadline,
            || {
                leg.enroll_snapshot_route(&runtime.media.store, None)
                    .map_err(enrollment_error)
            },
        )
        .await?;
        let admission_read = Arc::new(
            contended(
                &runtime.media.store,
                [&runtime.stop, &leg.cancel],
                deadline,
                || leg.current_media_read(),
            )
            .await?,
        );
        let callback_read = admission_read.clone();
        let callback_cancel = cancel.clone();

        let adapter = self.adapter.clone();
        let callback_leg = leg.clone();
        let media_policy = runtime.media.clone();
        let retained_context = Arc::new(Mutex::new(None));
        let context_keeper = retained_context.clone();
        let (_, joined) = active
            .commit_staged_participant_with_held(
                mutation(revision),
                deadline,
                cancel.clone(),
                Box::new(policy::DialInvocation {
                    leg: leg.clone(),
                    revision,
                    media: Some(admission_read),
                }),
                move |p| async move {
                    callback_leg
                        .prepared
                        .set(p.clone())
                        .map_err(|_| ParticipantControlError::Authority)?;
                    let context = adapter
                        .initial_participant_context(p)
                        .map_err(ParticipantControlError::Core)?;
                    callback_leg
                        .context
                        .set(Arc::downgrade(&context))
                        .map_err(|_| ParticipantControlError::Authority)?;
                    if !callback_read.current() {return Err(ParticipantControlError::Authority);}
                    let read=callback_read;
                    let invocation = policy::MediaInvocation {
                        leg: callback_leg.clone(),
                        read,
                        revision,
                    };
                    let controller =
                        context.prepare_media_controller(media_policy, 4, &invocation).map_err(|error| {tracing::debug!(target:"connect_service::initial_telephone",?error,"Initial guarded controller refused");error})?;
                    callback_leg
                        .controller
                        .set(Arc::downgrade(&controller))
                        .map_err(|_| ParticipantControlError::Authority)?;
                    controller
                        .change_with_held(
                            0,
                            &[policy::Leg::desired()],
                            &std::collections::BTreeSet::new(),
                            deadline,
                            callback_cancel,
                            Arc::new(invocation.clone()),
                        )
                        .await.map_err(|error| {tracing::debug!(target:"connect_service::initial_telephone",?error,"Initial guarded streams refused");error})?;
                    if private {
                        controller.set_media_gate_with_held(
                            1,&std::collections::BTreeSet::from([policy::Leg::desired().logical_id]),
                            rvoip_core::stream_lifecycle::StreamGateAction::Mute,deadline,Arc::new(invocation.clone()),
                        ).await?;
                    }
                    let bindings = controller.active_bindings();
                    if bindings.len() != 1 {
                        return Err(ParticipantControlError::Authority);
                    }
                    callback_leg.binding.set(bindings[0].clone())
                        .map_err(|_| ParticipantControlError::Authority)?;
                    // The outer context must live as long as this managed leg. It is
                    // retained by the job, not by its own controller/policy cycle.
                    *context_keeper
                        .lock()
                        .map_err(|_| ParticipantControlError::Authority)? = Some(context);
                    Ok(Arc::new(invocation) as Arc<dyn std::any::Any + Send + Sync>)
                },
            )
            .await
            .map_err(|error| { tracing::debug!(target:"connect_service::initial_telephone",?error,"Guarded initial admission refused"); Error::forbidden() })?;
        leg.admitted.set(joined).map_err(|_| Error::forbidden())?;
        // Core admission is already observed. Retain this exact owned leg and
        // retry only its durable metadata, never originate/admit a second call.
        // The call is live here, so this waits for the storage.
        let ready_leg = policy::Ready { leg: leg.clone() };
        let saved = origin.clone();
        until_stored(
            &runtime.media.store,
            [&runtime.stop, &leg.cancel],
            deadline,
            move |store| {
                if private {
                    store.record_private_initial_telephone_connected(saved.clone(), &ready_leg)
                } else {
                    store.record_initial_telephone_connected(saved.clone(), &ready_leg)
                }
            },
        )
        .await?;
        if !private {
            // NotReady may mean that Core has not selected a publisher yet.
            // Its selection hint is registered before each attempt.
            let selection = runtime
                .core
                .staged_media_selection_clock(&sid)
                .map_err(|_| Error::forbidden())?
                .notifier();
            let mut events = crate::canonical_consultation::MovementWait::new(&runtime.media.store);
            loop {
                let selected = selection.notified();
                tokio::pin!(selected);
                selected.as_mut().enable();
                events.arm()?;
                match events.turn_sync(|| {
                    runtime.media.enroll_selected_route(
                        &runtime.core,
                        &sid,
                        &leg.connection(),
                        None,
                    )
                }) {
                    Ok(()) => break,
                    Err(StreamControlError::NotReady | StreamControlError::MetadataBusy) => {}
                    Err(_) => return Err(Error::forbidden()),
                }
                tokio::select! { biased;
                    _ = runtime.stop.cancelled() => return Err(Error::forbidden()),
                    _ = cancel.cancelled() => return Err(Error::forbidden()),
                    _ = tokio::time::sleep_until(deadline) => return Err(Error::forbidden()),
                    _ = selected => {},
                    _ = events.changed(true) => {},
                }
            }
        }
        writer
            .media
            .set(origin.clone())
            .map_err(|_| Error::forbidden())?;
        runtime.enroll_selected_media_routes(&sid, &leg.connection(), &leg.enrollment);
        if let Some(ready) = ready {
            ready.send_replace(Some(Ok(leg.clone())));
            return private_candidate::wait_private(runtime, &self.adapter, &leg).await;
        }
        leg.dtmf_registration
            .set(format!("dtmfsip_{}", uuid::Uuid::new_v4().simple()))
            .map_err(|_| Error::forbidden())?;
        let mut received = None;
        let mut projected = std::collections::BTreeSet::new();
        // Core has already installed this selection. Only its durable observation may be retried.
        let mut pending_projection: Option<(String, u64)> = None;
        let mut changes = changes::CallChanges::new(runtime, &sid, leg.admitted_dialog_ended());
        loop {
            changes.arm()?;
            if leg.cancel.is_cancelled() || runtime.stop.is_cancelled() {
                return Ok(());
            }
            if !leg.admitted_dialog_is_live() {
                return Ok(());
            }
            #[cfg(feature = "test-support")]
            loop {
                // Said before the hold is read, so a test that sets the hold
                // and then waits for "not looking" has no turn left running.
                leg.watcher_looking.send_replace(true);
                if !*leg.watcher_held.borrow() {
                    break;
                }
                leg.watcher_looking.send_replace(false);
                let mut held = leg.watcher_held.subscribe();
                tokio::select! { biased;
                    _ = runtime.stop.cancelled() => return Ok(()),
                    _ = leg.cancel.cancelled() => return Ok(()),
                    _ = held.wait_for(|held| !*held) => {}
                }
            }
            let turn = changes.turn(self.established_turn(
                runtime,
                &leg,
                &origin,
                &mut projected,
                &mut pending_projection,
                &mut received,
            ));
            let Some(open) = turn.await? else {
                return Ok(());
            };
            #[cfg(feature = "test-support")]
            leg.watcher_looking.send_replace(false);
            let input = async {
                match received.as_mut() {
                    Some(subscription) => subscription.recv().await,
                    None => std::future::pending().await,
                }
            };
            tokio::select! { biased;
                _ = runtime.stop.cancelled() => return Ok(()),
                _ = leg.cancel.cancelled() => return Ok(()),
                input = input => match input {
                    Some(observed) => if let Err(error) = runtime.enqueue_received_dtmf(crate::canonical_sip_signal::SipLeg::Initial(leg.clone()), observed) {
                        tracing::debug!(code=%error.code, "Received SIP signal refused before journal admission");
                    },
                    None => received = None,
                },
                _ = changes.changed(open) => {}
            }
        }
    }

    /// One pass over an established public call. `None` means its authority is
    /// withdrawn and the call must end; anything unfinished is in `Open`.
    #[allow(clippy::too_many_arguments)]
    async fn established_turn(
        &self,
        runtime: &Arc<Runtime>,
        leg: &Arc<policy::Leg>,
        origin: &Arc<connect_store::InitialTelephoneMediaOrigin>,
        projected: &mut std::collections::BTreeSet<String>,
        pending_projection: &mut Option<(String, u64)>,
        received: &mut Option<rvoip_core::orchestrator::dtmf_routing::DtmfSourceSubscription>,
    ) -> Result<Option<changes::Open>> {
        let mut open = changes::Open::default();
        let sid = SessionId::from_string(leg.signal.origin().source().session_id.clone());
        let mut read_expires = None;
        let mut media = true;
        match leg.ordinary_lifetime_is_current(origin, || {
            runtime
                .media
                .store
                .try_initial_telephone_media_read(origin.clone())
                .map(|read| {
                    read_expires = Some(read.expires_at());
                    read.current()
                })
        }) {
            Ok(true) => {
                #[cfg(feature = "test-support")]
                leg.watcher_turns
                    .fetch_add(1, std::sync::atomic::Ordering::Release);
            }
            Err(error) if matches!(error.code.as_str(), "forbidden" | "unauthorized") => {
                // Named signal authority is independent of media/codec
                // permission. Keeping this existing physical call alive
                // grants no RTP; every packet still uses its media guard.
                let mut alive = false;
                for direction in [
                    connect_store::InitialTelephoneSignalDirection::FromTelephone,
                    connect_store::InitialTelephoneSignalDirection::ToTelephone,
                ] {
                    match runtime
                        .media
                        .store
                        .try_initial_telephone_signal_read(origin.clone(), direction)
                    {
                        Ok(read) => {
                            alive |= read.current();
                            open.until(read.expires_at());
                        }
                        Err(e) => {
                            open.busy |= !matches!(e.code.as_str(), "forbidden" | "unauthorized")
                        }
                    }
                }
                if !alive && !open.busy {
                    tracing::debug!(target:"connect_service::initial_telephone",code=%error.code,"Current initial telephone media and signal authority withdrawn");
                    return Ok(None);
                }
                // Every route of this phone needs the right just refused, and
                // no lock keeps it. A returned right is a commit, which wakes
                // the next turn; until then nothing is registered again.
                media = false;
            }
            // The packet owner enforces its own grant during a control refresh.
            Err(_) => open.busy = true,
            Ok(false) => return Ok(None),
        }
        if let Some(expires) = read_expires {
            open.until(expires);
        }
        if leg.installed_routes().needs_refresh() {
            leg.enrollment.invalidate();
        }
        open.busy |= media
            && runtime
                .try_enroll_selected_media_routes(&sid, &leg.connection(), &leg.enrollment)
                .is_err();
        if let Some(expires) = leg.installed_routes().next_expiry() {
            open.until(expires);
        }
        if let Some(controller) = leg.controller.get().and_then(Weak::upgrade) {
            for source in &leg.signal.origin().source().audience {
                if source.participant_id == leg.signal.origin().source().target.participant_id
                    || projected.contains(&source.participant_id)
                {
                    continue;
                }
                let participant = &source.participant_id;
                let before = if let Some((pending, before)) = &*pending_projection {
                    if pending != participant {
                        continue;
                    }
                    *before
                } else if !media {
                    break;
                } else {
                    if runtime
                        .media
                        .enroll_initial_receive_participant(leg, participant)
                        .is_err()
                    {
                        open.busy = true;
                        continue;
                    }
                    // Listen before the attempt that needs the publication.
                    open.publication = leg.snapshot_changes();
                    let before = controller.revision();
                    if let Some(ends) = leg.unrecorded.switch_ends() {
                        open.switch = Some(Box::pin(ends));
                        break;
                    }
                    let selection =
                        rvoip_core::staged_streams::audio_subscriptions::AudioSubscription::Participant(
                            ParticipantId::from_string(participant.clone()),
                        );
                    #[cfg(feature = "test-support")]
                    projection_hold::at(
                        projection_hold::PhoneHearsStep::BeforeItsChange,
                        leg,
                        &controller,
                        before,
                    )
                    .await;
                    leg.unrecorded.begin();
                    let result = runtime.core.change_staged_audio_subscriptions(
                        &sid, &leg.connection(), before,
                        rvoip_core::staged_streams::audio_subscriptions::AudioSubscriptionChange::Subscribe(vec![selection]),
                        tokio::time::Instant::now() + Duration::from_secs(2), leg.cancel.clone(), None,
                    ).await;
                    match result {
                        Ok(after) if after == before + 1 => before,
                        // Core refuses before it changes anything, so a refusal
                        // is certain. Somebody else may have moved the revision
                        // meanwhile. The next turn reads every right and the
                        // revision again. What moved it is later than this
                        // turn's arming, so its event starts that turn.
                        Err(_) => {
                            leg.unrecorded.end(&runtime.media.store, origin);
                            open.busy = true;
                            continue;
                        }
                        _ => {
                            return Err(Error::new(
                                "reconciliation-required",
                                "Initial receive projection is uncertain",
                            ))
                        }
                    }
                };
                #[cfg(feature = "test-support")]
                projection_hold::at(
                    projection_hold::PhoneHearsStep::BeforeItsRecord,
                    leg,
                    &controller,
                    before + 1,
                )
                .await;
                let store = runtime.media.store.clone();
                let saved = origin.clone();
                let selected = participant.clone();
                // The record names the step this phone took. Somebody may
                // have moved the revision on since, and that is no doubt
                // about the step.
                let ready = policy::Received {
                    leg: leg.clone(),
                    after: before + 1,
                };
                // One capture serves one attempt.
                let held = runtime.media.store.release_scope();
                let attempt = held.clone();
                let (recorded, turn) = crate::canonical_consultation::store_call(move || {
                    Ok(crate::canonical_consultation::in_scope(
                        Some(attempt),
                        || {
                            connect_store::Store::contended_attempt(|| {
                                store.record_initial_telephone_receive_projection(
                                    saved, &selected, before, &ready,
                                )
                            })
                        },
                    ))
                })
                .await?;
                match recorded {
                    Ok(()) => {
                        leg.unrecorded.end(&runtime.media.store, origin);
                        *pending_projection = None;
                        projected.insert(participant.clone());
                    }
                    Err(error)
                        if matches!(
                            error.code.as_str(),
                            "authority-busy" | "storage-unavailable" | "capacity-exceeded"
                        ) =>
                    {
                        tracing::debug!(target:"connect_service::initial_telephone",code=%error.code,before,"Initial telephone receive projection awaits durable recording");
                        *pending_projection = Some((participant.clone(), before));
                        open.recording = Some(held);
                        open.journal_turn = Some(turn);
                        break;
                    }
                    Err(error) => return Err(error),
                }
            }
        }
        if received.is_none() {
            if let Some(controller) = leg.controller.get().and_then(Weak::upgrade) {
                if open.publication.is_none() {
                    open.publication = leg.snapshot_changes();
                }
                match self.adapter.subscribe_managed_dtmf_source(
                    &runtime.core,
                    leg.connection(),
                    &controller,
                    leg.target.principal.clone(),
                ) {
                    Ok(subscription) => *received = Some(subscription),
                    // Metadata only; this never redials or grants media.
                    Err(_) => open.busy = true,
                }
            }
        }
        Ok(Some(open))
    }
}
struct Absence {
    observer: Arc<SipInitialCallObservation>,
    /// The refusal the SIP library received for this dial, if any.
    refused: Option<u16>,
}
impl connect_store::TelephoneConnectionRuntimeObservation for Absence {
    fn refused(&self) -> Option<u16> {
        self.refused
    }
    fn observe_absent(&self, id: &str, generation: u64) -> Result<()> {
        if id == self.observer.connection().as_str()
            && generation == 1
            && self.observer.confirmed_local_absence()
        {
            Ok(())
        } else {
            Err(Error::new(
                "reconciliation-required",
                "Exact SIP cleanup is not confirmed",
            ))
        }
    }
}
#[cfg(test)]
mod contended_tests;
