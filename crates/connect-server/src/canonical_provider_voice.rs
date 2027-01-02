//! Owned canonical Session host for normalized provider telephone control.
//! Physical media/bridge admission remains with the corresponding real adapter.
use connect_connector_api::{
    manifest::{ConnectorOperation, Manifest},
    VoiceConnector,
};
use connect_protocol::{events::ProviderCallState, session_control::Action, Error, Result};
use connect_service::{HostedSessionJob, Service, SessionInitialization, SessionInitializer};
use connect_store::{
    ProviderSessionVoiceAction as ActionKind, ProviderSessionVoiceDispatch as Dispatch,
    ProviderSessionVoiceOrigin as Origin, ProviderSessionVoicePolicy as Policy,
    ProviderSessionVoiceWorker as Role, ProviderVoiceIngressPolicy, Store,
};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex, Weak},
    time::Duration,
};
use tokio_util::sync::CancellationToken;
const NAME: &str = "provider-voice";
mod incoming;
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CanonicalProviderVoiceConfig {
    #[serde(default)]
    pub routes: Vec<Policy>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub ingress: Vec<ProviderVoiceIngressPolicy>,
}
impl CanonicalProviderVoiceConfig {
    pub(crate) fn validate(&self, capacity: usize) -> anyhow::Result<()> {
        anyhow::ensure!(
            (!self.routes.is_empty() || !self.ingress.is_empty())
                && self.routes.len() <= capacity
                && self.ingress.len() <= capacity,
            "Invalid provider voice route capacity"
        );
        for policy in self
            .routes
            .iter()
            .chain(self.ingress.iter().map(|p| &p.policy))
        {
            policy.validate()?;
            anyhow::ensure!(
                policy.provider == "vapi-telephone",
                "No constructed provider driver for this route"
            );
        }
        Ok(())
    }
}
#[derive(Clone)]
pub struct ProviderVoiceRoute {
    pub policy: Policy,
    pub driver: Arc<dyn VoiceConnector>,
    pub automatic_outbound: bool,
}
use crate::store_wait::{recording_turn, until_released, RecordingProgress};

struct Profile {
    progress: Arc<RecordingProgress>,
    // Distinct from local commits. A status response must never schedule
    // another provider read. Receivers subscribe before their first read.
    reconcile: tokio::sync::watch::Sender<()>,
    policy: Policy,
    driver: Arc<dyn VoiceConnector>,
    manifest: Manifest,
    speaker: String,
    target: String,
    automatic_outbound: bool,
    recording_stop: CancellationToken,
}
type Key = (String, String, String);
struct State {
    closed: bool,
    failed: bool,
    role: Option<Arc<Role>>,
    jobs: tokio::task::JoinSet<Result<()>>,
    scans: tokio::task::JoinSet<Result<()>>,
    active: BTreeMap<Key, HostedSessionJob>,
    resolutions: tokio::task::JoinSet<Result<()>>,
    resolving: BTreeSet<Key>,
}
struct Host {
    store: Arc<Store>,
    profiles: Vec<Arc<Profile>>,
    stop: CancellationToken,
    state: Mutex<State>,
    draining: tokio::sync::Mutex<()>,
    capacity: usize,
}
pub struct Worker {
    host: Arc<Host>,
    finished: bool,
    handle: tokio::runtime::Handle,
}
async fn database<T: Send + 'static>(f: impl FnOnce() -> Result<T> + Send + 'static) -> Result<T> {
    connect_service::Service::spawn_session_worker(f)
        .await
        .map_err(|_| {
            Error::new(
                "storage-unavailable",
                "Provider Session metadata job failed",
            )
        })?
}
impl Worker {
    pub(crate) fn start(
        config: &CanonicalProviderVoiceConfig,
        service: &Arc<Service>,
    ) -> anyhow::Result<Self> {
        config.validate(service.store.limits().connections)?;
        let mut drivers: BTreeMap<String, Arc<dyn VoiceConnector>> = BTreeMap::new();
        let mut routes = vec![];
        let mut selected: Vec<(&Policy, bool)> = config.routes.iter().map(|p| (p, true)).collect();
        for ingress in &config.ingress {
            if !selected.iter().any(|(p, _)| **p == ingress.policy) {
                selected.push((&ingress.policy, false));
            }
        }
        for (policy, automatic_outbound) in selected {
            let driver = if let Some(driver) = drivers.get(&policy.route_reference) {
                driver.clone()
            } else {
                let key = crate::secrets::resolve(&policy.route_reference)?;
                let driver: Arc<dyn VoiceConnector> =
                    Arc::new(connect_connectors::Vapi::with_reference(
                        key.expose(),
                        connect_connectors::vapi_api_base()?.as_str(),
                        &policy.route_reference,
                    )?);
                drivers.insert(policy.route_reference.clone(), driver.clone());
                driver
            };
            routes.push(ProviderVoiceRoute {
                policy: policy.clone(),
                driver,
                automatic_outbound,
            });
        }
        Self::with_routes_and_ingress(service, routes, config.ingress.clone()).map_err(Into::into)
    }
    /// Protected composition; adapters receive only attributed provider requests.
    /// Ordinary callers use public Session commands, never this configuration.
    pub fn with_routes(service: &Arc<Service>, routes: Vec<ProviderVoiceRoute>) -> Result<Self> {
        Self::with_routes_and_ingress(service, routes, vec![])
    }
    pub fn with_routes_and_ingress(
        service: &Arc<Service>,
        routes: Vec<ProviderVoiceRoute>,
        ingress: Vec<ProviderVoiceIngressPolicy>,
    ) -> Result<Self> {
        let store = service.store.clone();
        if routes.is_empty() || routes.len() > store.limits().connections {
            return Err(Error::new(
                "capacity-exceeded",
                "Invalid provider voice host capacity",
            ));
        }
        let recording_stop = CancellationToken::new();
        let progress = Arc::new(RecordingProgress(tokio::sync::watch::channel(()).0));
        let mut profiles = vec![];
        let mut unique = BTreeSet::new();
        for route in routes {
            let manifest = route.driver.voice_manifest();
            let configuration = route.driver.voice_configuration();
            manifest
                .validate_configuration(&configuration)
                .map_err(|_| {
                    Error::new("invalid-request", "Provider voice configuration is invalid")
                })?;
            if manifest.name != route.policy.provider
                || manifest
                    .operations
                    .contains(&ConnectorOperation::MediaExchange)
                || manifest.media != connect_connector_api::media::MediaSupport::Unsupported
                || configuration.get("private-key")
                    != Some(&format!("secret:{}", route.policy.route_reference))
            {
                return Err(Error::new("unsupported-feature","Provider telephone control requires its actual configured key reference and separate media adapter"));
            }
            let (speaker, target) = store.provider_session_voice_binding(&route.policy)?;
            if !unique.insert((speaker.clone(), target.clone())) {
                return Err(Error::new(
                    "conflict",
                    "Provider voice target has ambiguous configured accounts",
                ));
            }
            profiles.push(Profile {
                policy: route.policy,
                driver: route.driver,
                manifest,
                speaker,
                target,
                automatic_outbound: route.automatic_outbound,
                recording_stop: recording_stop.clone(),
                progress: progress.clone(),
                reconcile: tokio::sync::watch::channel(()).0,
            });
        }
        if ingress.len() > store.limits().connections {
            return Err(Error::new(
                "capacity-exceeded",
                "Incoming provider profile capacity exhausted",
            ));
        }
        let mut incoming_ids = BTreeSet::new();
        for incoming in &ingress {
            if !incoming_ids.insert(incoming.id.clone()) {
                return Err(Error::new(
                    "conflict",
                    "Duplicate incoming provider binding",
                ));
            }
            let profile = profiles
                .iter()
                .find(|p| p.policy == incoming.policy)
                .ok_or_else(|| {
                    Error::new(
                        "invalid-request",
                        "Incoming provider binding has no configured adapter",
                    )
                })?;
            // Configuration does not invent a capability. A profile without
            // discovery keeps its explicit ingress dormant and still controls
            // original known resources through independent status/end support.
            let _ = profile;
        }
        // Register only after the complete composition validates. Recovery must
        // acquire the same exclusive role retained by old transports/captures.
        let shared = RecordingProgress::register(&store, || progress)?;
        for p in &mut profiles {
            p.progress = shared.clone();
            store.register_extension_manifest(&p.manifest)?;
        }
        let profiles = profiles.into_iter().map(Arc::new).collect();
        let role = store.acquire_provider_session_voice_worker()?;
        store.recover_provider_session_voice(&role)?;
        for incoming in &ingress {
            store.configure_provider_voice_ingress(&role, incoming.clone())?;
        }
        if !ingress.is_empty() && !store.takes_incoming_calls() {
            crate::restored_copy::refuse(&service.readiness, "provider-voice-discovery");
        }
        let pending = store.pending_provider_session_voice(&role)?;
        let host = Arc::new(Host {
            capacity: store.limits().connections,
            store,
            profiles,
            stop: recording_stop,
            state: Mutex::new(State {
                closed: false,
                failed: false,
                role: Some(role),
                jobs: tokio::task::JoinSet::new(),
                scans: tokio::task::JoinSet::new(),
                active: BTreeMap::new(),
                resolutions: tokio::task::JoinSet::new(),
                resolving: BTreeSet::new(),
            }),
            draining: tokio::sync::Mutex::new(()),
        });
        for origin in pending {
            if let Some(profile) = host
                .profiles
                .iter()
                .find(|p| &p.policy == origin.policy())
                .cloned()
            {
                host.queue_origin(origin, profile, true)?;
            } else {
                host.state
                    .lock()
                    .map_err(|_| {
                        Error::new("storage-unavailable", "Provider host state unavailable")
                    })?
                    .failed = true;
            }
        }
        let initializer: Arc<dyn SessionInitializer> = Arc::new(Initializer(host.clone()));
        if let Err(error) = service.install_or_replace_session_initializer(NAME, initializer) {
            host.cancel();
            let held = host.clone();
            tokio::spawn(async move {
                let _ = held.drain().await;
            });
            return Err(error);
        }
        for incoming in ingress {
            let profile = host
                .profiles
                .iter()
                .find(|p| p.policy == incoming.policy)
                .cloned()
                .ok_or_else(Error::forbidden)?;
            if profile
                .manifest
                .operations
                .contains(&ConnectorOperation::VoiceDiscover)
            {
                host.queue_scanner(incoming, profile)?;
            }
        }
        Ok(Self {
            host,
            finished: false,
            handle: tokio::runtime::Handle::current(),
        })
    }
    /// Protected host resync. The request carries no provider data or
    /// authority. Each worker rechecks the original scope before reading.
    /// Repeated requests coalesce while a provider request is in flight.
    pub fn request_reconciliation(&self) -> Result<usize> {
        let state = self.host.state.lock().map_err(|_| Error::storage())?;
        if state.closed || self.host.stop.is_cancelled() {
            return Err(Error::forbidden());
        }
        let mut signalled = 0;
        for profile in &self.host.profiles {
            if profile.reconcile.send(()).is_ok() {
                signalled += 1;
            }
        }
        Ok(signalled)
    }

    pub async fn shutdown(mut self) -> Result<()> {
        let result = self.host.drain().await;
        self.finished = true;
        result
    }
}
impl Drop for Worker {
    fn drop(&mut self) {
        if !self.finished {
            self.host.cancel();
            let host = self.host.clone();
            self.handle.spawn(async move {
                let _ = host.drain().await;
            });
        }
    }
}
impl Host {
    fn reap(state: &mut State) {
        while let Some(result) = state.jobs.try_join_next() {
            state.failed |= !matches!(result, Ok(Ok(())));
        }
        while let Some(result) = state.scans.try_join_next() {
            state.failed |= !matches!(result, Ok(Ok(())));
        }
        while let Some(result) = state.resolutions.try_join_next() {
            state.failed |= !matches!(result, Ok(Ok(())));
        }
    }
    fn queue_scanner(
        self: &Arc<Self>,
        ingress: ProviderVoiceIngressPolicy,
        profile: Arc<Profile>,
    ) -> Result<()> {
        let mut state = self.state.lock().map_err(|_| Error::storage())?;
        if state.closed {
            return Err(Error::forbidden());
        }
        let role = state.role.as_ref().cloned().ok_or_else(Error::forbidden)?;
        let store = self.store.clone();
        let weak = Arc::downgrade(self);
        let stop = self.stop.child_token();
        state
            .scans
            .spawn(async move { scan_loop(weak, store, role, ingress, profile, stop).await });
        Ok(())
    }
    fn queue_origin(
        self: &Arc<Self>,
        origin: Origin,
        profile: Arc<Profile>,
        recovered: bool,
    ) -> Result<()> {
        let key = (
            profile.speaker.clone(),
            origin.operation_id().into(),
            origin.participant_id().into(),
        );
        self.queue(
            key,
            origin.conversation_id().into(),
            origin.session_id().into(),
            recovered,
            move |store, role, cancel| async move {
                run(store, role, origin, profile, cancel, recovered).await
            },
        )
    }
    fn queue<F, Fut>(
        self: &Arc<Self>,
        key: Key,
        cid: String,
        sid: String,
        recovered: bool,
        build: F,
    ) -> Result<()>
    where
        F: FnOnce(Arc<Store>, Arc<Role>, CancellationToken) -> Fut + Send + 'static,
        Fut: std::future::Future<Output = Result<()>> + Send + 'static,
    {
        let mut state = self
            .state
            .lock()
            .map_err(|_| Error::new("storage-unavailable", "Provider host state unavailable"))?;
        Self::reap(&mut state);
        // Recovery reattaches original obligations before the host is
        // registered. Live enqueue must serialize with the release snapshot.
        // A call that already has its job stays with that job, also while
        // the host stops: a second owner would end the call a second time
        // and leave both ends unresolved.
        if state.active.contains_key(&key) {
            return Ok(());
        }
        if state.closed
            || self.stop.is_cancelled()
            || (!recovered && !self.store.session_hosts_open(&cid, &sid)?)
        {
            return Err(Error::forbidden());
        }
        if state.active.len() >= self.capacity {
            return Err(Error::new(
                "capacity-exceeded",
                "Provider voice job capacity exhausted",
            ));
        }
        let role = state.role.as_ref().cloned().ok_or_else(Error::forbidden)?;
        let cancel = self.stop.child_token();
        let (job, done) = HostedSessionJob::start(&cid, &sid, cancel.clone());
        state.active.insert(key.clone(), job);
        let host = Arc::downgrade(self);
        let store = self.store.clone();
        state.jobs.spawn(async move {
            let result = build(store, role, cancel).await;
            if let Err(error) = &result {
                tracing::debug!(target:"connect_server::canonical_provider_voice",code=%error.code,"Provider Session job retained unresolved work");
            } else if let Some(host) = host.upgrade() {
                host.state.lock().map_err(|_| Error::storage())?.active.remove(&key);
                done.send_replace(true);
            }
            result
        });
        Ok(())
    }
}
impl Host {
    fn cancel(&self) {
        let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
        state.closed = true;
        self.stop.cancel();
    }
    async fn drain(&self) -> Result<()> {
        self.cancel();
        let _serial = self.draining.lock().await;
        let (mut jobs, mut scans, mut resolutions, mut failed) = {
            let mut state = self.state.lock().map_err(|_| {
                Error::new("storage-unavailable", "Provider host state unavailable")
            })?;
            (
                std::mem::replace(&mut state.jobs, tokio::task::JoinSet::new()),
                std::mem::replace(&mut state.scans, tokio::task::JoinSet::new()),
                std::mem::replace(&mut state.resolutions, tokio::task::JoinSet::new()),
                state.failed,
            )
        };
        while let Some(result) = scans.join_next().await {
            failed |= !matches!(result, Ok(Ok(())));
        }
        while let Some(result) = resolutions.join_next().await {
            failed |= !matches!(result, Ok(Ok(())));
        }
        while let Some(result) = jobs.join_next().await {
            failed |= !matches!(result, Ok(Ok(())));
        }
        let role = {
            let mut state = self.state.lock().map_err(|_| {
                Error::new("storage-unavailable", "Provider host state unavailable")
            })?;
            state.failed |= failed;
            state.role.take()
        };
        if let Some(role) = role {
            role.retire();
        }
        if failed {
            Err(Error::new(
                "reconciliation-required",
                "Provider Session drain includes unresolved effects",
            ))
        } else {
            Ok(())
        }
    }
    fn replacement_ready(&self) -> bool {
        let state = self.state.lock().unwrap_or_else(|p| p.into_inner());
        state.closed
            && state.role.is_none()
            && state.jobs.is_empty()
            && state.scans.is_empty()
            && state.resolutions.is_empty()
    }
}
const RELEASE_WINDOW: Duration = Duration::from_secs(6);

// Bound the caller's join, not the worker holding an unrecorded result.
// A timeout leaves the job registered and a later join sees the same
// completion. Cancellation cannot turn a possible effect into absence.
async fn release_provider_jobs(jobs: Vec<HostedSessionJob>, window: Duration) -> Result<()> {
    tokio::time::timeout(window, HostedSessionJob::release(jobs))
        .await
        .map_err(|_| {
            Error::new(
                "reconciliation-required",
                "Provider release remains unconfirmed",
            )
        })?
}

struct Initializer(Arc<Host>);
#[async_trait::async_trait]
impl SessionInitializer for Initializer {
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
        release_provider_jobs(jobs, RELEASE_WINDOW).await
    }
    async fn resolve_incoming_voice(
        &self,
        credential: String,
        selection: connect_protocol::incoming_contacts::IncomingContactSelection,
    ) -> Option<Result<connect_protocol::incoming_contacts::IncomingContact>> {
        Some(self.0.resolve_incoming(credential, selection).await)
    }
    async fn initialize(&self, invocation: SessionInitialization) -> Result<()> {
        let host = &self.0;
        if matches!(
            invocation.request.action,
            Action::End { .. } | Action::Cancel { .. }
        ) {
            let state = host.state.lock().map_err(|_| {
                Error::new("storage-unavailable", "Provider host state unavailable")
            })?;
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
        if !matches!(invocation.request.action, Action::Invite { .. }) {
            return Ok(());
        }
        if host.stop.is_cancelled() {
            return Err(Error::forbidden());
        }
        for profile in &host.profiles {
            if !profile.automatic_outbound {
                continue;
            }
            let store = host.store.clone();
            let request = invocation.request.clone();
            let credential = invocation.credential_id.clone();
            let speaker = profile.speaker.clone();
            let target = profile.target.clone();
            let Some(pid) = database(move || {
                store.provider_session_voice_invited_target(
                    &credential,
                    &request,
                    &speaker,
                    &target,
                )
            })
            .await?
            else {
                continue;
            };
            let key = (
                profile.speaker.clone(),
                invocation.request.operation_id.clone(),
                pid.clone(),
            );
            let sid = invocation.request.session_id.clone();
            let cid = invocation.request.conversation_id.clone();
            let profile = profile.clone();
            let invocation = invocation.clone();
            host.queue(
                key,
                cid,
                sid,
                false,
                move |store, role, cancel| async move {
                    let Some(origin) = prepare(&store, &profile, &cancel, &invocation, &pid).await
                    else {
                        return Ok(());
                    };
                    run(store, role, origin, profile, cancel, false).await
                },
            )?;
        }
        Ok(())
    }
    fn cancel(&self) {
        self.0.cancel();
    }
    async fn drain(&self) -> Result<()> {
        self.0.drain().await
    }
    fn replacement_ready(&self) -> bool {
        self.0.replacement_ready()
    }
}
/// Save the call before anything is dialed. Whoever holds a lock it needs
/// only delays it: it asks again when that holder is done, until the Session
/// ends. A call that the rules do not allow is not placed.
async fn prepare(
    store: &Arc<Store>,
    profile: &Profile,
    cancel: &CancellationToken,
    invocation: &SessionInitialization,
    pid: &str,
) -> Option<Origin> {
    let saved = until_released(cancel, None, || {
        let (store, policy) = (store.clone(), profile.policy.clone());
        let (credential, request) = (invocation.credential_id.clone(), invocation.request.clone());
        let pid = pid.to_owned();
        move || store.prepare_provider_session_voice(&credential, request, &pid, policy)
    })
    .await;
    match saved {
        Ok(origin) => return Some(origin),
        Err(_) if cancel.is_cancelled() => {}
        Err(error)
            if matches!(
                error.code.as_str(),
                "forbidden" | "unauthorized" | "unsupported-feature" | "conflict"
            ) =>
        {
            tracing::debug!(target:"connect_server::canonical_provider_voice",code=%error.code,"Provider invitation refused before dispatch");
        }
        Err(error) => {
            tracing::warn!(target:"connect_server::canonical_provider_voice",code=%error.code,"A provider call could not be saved and was not placed");
        }
    }
    None
}
/// The first dispatch of a saved call. It too waits for a holder, until the
/// call expires or its Session ends.
async fn begin_start(
    store: &Arc<Store>,
    role: &Arc<Role>,
    origin: &Origin,
    profile: &Arc<Profile>,
    cancel: &CancellationToken,
) -> Result<Option<Dispatch>> {
    let left = origin
        .expires_at()
        .saturating_sub(chrono::Utc::now().timestamp());
    let until = tokio::time::Instant::now() + Duration::from_secs(left.max(0) as u64);
    until_released(cancel, Some(until), || {
        let (store, role) = (store.clone(), role.clone());
        let (origin, profile) = (origin.clone(), profile.clone());
        move || {
            store.begin_provider_session_voice(&role, &origin, ActionKind::Start, &profile.manifest)
        }
    })
    .await
}
/// Record that a saved call was never dialed.
async fn refuse_unstarted(
    store: &Arc<Store>,
    origin: &Origin,
    profile: &Profile,
    problem: &str,
) -> Result<bool> {
    until_released(&profile.recording_stop, None, || {
        let (store, origin, problem) = (store.clone(), origin.clone(), problem.to_owned());
        move || store.refuse_provider_session_voice_unstarted(&origin, &problem)
    })
    .await
}
async fn begin(
    store: Arc<Store>,
    role: Arc<Role>,
    origin: Origin,
    profile: Arc<Profile>,
    action: ActionKind,
) -> Result<Option<Dispatch>> {
    database(move || store.begin_provider_session_voice(&role, &origin, action, &profile.manifest))
        .await
}
async fn observed(
    store: Arc<Store>,
    role: Arc<Role>,
    origin: Origin,
) -> Result<connect_store::ProviderSessionVoiceView> {
    database(move || store.provider_session_voice_observed(&role, &origin)).await
}
async fn attempt(
    store: Arc<Store>,
    dispatch: Dispatch,
    profile: Arc<Profile>,
    cancel: CancellationToken,
    creating: bool,
) -> Result<connect_store::ProviderSessionVoiceView> {
    let remaining = dispatch
        .expires_at()
        .saturating_sub(chrono::Utc::now().timestamp());
    let result = if remaining <= 0 || !dispatch.current() {
        Err(connect_connector_api::Failure::Rejected)
    } else {
        let request = async {
            if !dispatch.current() {
                return Err(connect_connector_api::Failure::Rejected);
            }
            match dispatch.action() {
                ActionKind::Start => {
                    let request = dispatch
                        .start_request()
                        .map_err(|_| connect_connector_api::Failure::Rejected)?;
                    profile
                        .driver
                        .start_receipt(dispatch.mutation_id(), &request)
                        .await
                }
                ActionKind::Status => {
                    let (id, _) = dispatch
                        .existing_resource()
                        .map_err(|_| connect_connector_api::Failure::Rejected)?;
                    profile
                        .driver
                        .status_receipt(dispatch.mutation_id(), id)
                        .await
                }
                ActionKind::Reconcile | ActionKind::ResolveQuarantine => {
                    let query = dispatch
                        .reconcile_query()
                        .map_err(|_| connect_connector_api::Failure::Rejected)?;
                    profile
                        .driver
                        .reconcile_receipt(dispatch.mutation_id(), &query)
                        .await
                }
                ActionKind::End => {
                    let (id, control) = dispatch
                        .existing_resource()
                        .map_err(|_| connect_connector_api::Failure::Rejected)?;
                    profile
                        .driver
                        .end_receipt(dispatch.mutation_id(), id, control)
                        .await
                }
            }
        };
        if creating {
            tokio::select! {biased;_ =cancel.cancelled()=>Err(connect_connector_api::Failure::Uncertain),result=tokio::time::timeout(Duration::from_secs(remaining.min(2) as u64),request)=>result.unwrap_or(Err(connect_connector_api::Failure::Uncertain))}
        } else {
            tokio::time::timeout(Duration::from_secs(remaining.min(2) as u64), request)
                .await
                .unwrap_or(Err(connect_connector_api::Failure::Uncertain))
        }
    };
    let capture = Arc::new(dispatch.capture(result));
    settle_provider_recording(&profile.recording_stop, &profile.progress, || {
        let store = store.clone();
        let capture = capture.clone();
        let progress = profile.progress.clone();
        async move {
            let scope = store.release_scope();
            let worker = scope.clone();
            let result = database(move || {
                worker.enter(|| {
                    recording_turn(Some(&progress), || {
                        store.record_provider_session_voice(&capture)
                    })
                })
            })
            .await;
            (result, scope.refused().then(|| scope.busy()))
        }
    })
    .await
}
async fn settle_provider_recording<T, F, Fut>(
    stop: &CancellationToken,
    progress: &RecordingProgress,
    mut record: F,
) -> Result<T>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = (Result<T>, Option<connect_store::StoreReleaseWait>)>,
{
    let mut storage = progress.0.subscribe();
    loop {
        // Registration precedes the attempt so a concurrent commit or
        // release remains observable even before the first park.
        storage.borrow_and_update();
        let (result, refused) = record().await;
        match result {
            Err(error)
                if matches!(
                    error.code.as_str(),
                    "authority-busy" | "storage-unavailable" | "capacity-exceeded"
                ) =>
            {
                tokio::select! { biased;
                    _ = stop.cancelled() => return Err(error),
                    _ = async {
                        match refused {
                            Some(exact) => exact.await,
                            None => { let _ = storage.changed().await; }
                        }
                    } => {}
                }
            }
            result => return result,
        }
    }
}
async fn refresh(
    store: Arc<Store>,
    role: Arc<Role>,
    origin: Origin,
    profile: Arc<Profile>,
) -> Result<connect_store::ProviderSessionVoiceView> {
    let dispatch = match begin(
        store.clone(),
        role.clone(),
        origin.clone(),
        profile.clone(),
        ActionKind::Status,
    )
    .await
    {
        Err(error)
            if error.code == "reconciliation-required"
                && profile
                    .manifest
                    .operations
                    .contains(&ConnectorOperation::VoiceReconcile) =>
        {
            match begin(
                store.clone(),
                role.clone(),
                origin.clone(),
                profile.clone(),
                ActionKind::Reconcile,
            )
            .await
            {
                Err(error) if error.code == "reconciliation-required" => {
                    begin(
                        store.clone(),
                        role.clone(),
                        origin.clone(),
                        profile.clone(),
                        ActionKind::ResolveQuarantine,
                    )
                    .await?
                }
                other => other?,
            }
        }
        other => other?,
    };
    if let Some(dispatch) = dispatch {
        attempt(store, dispatch, profile, CancellationToken::new(), false).await
    } else {
        observed(store, role, origin).await
    }
}
// A caller that could not install a job has only the bounded release
// window. An installed owner lives until confirmation or host shutdown.
async fn cleanup(
    store: Arc<Store>,
    role: Arc<Role>,
    origin: Origin,
    profile: Arc<Profile>,
) -> Result<()> {
    finish_end(
        store,
        role,
        origin,
        profile,
        Some(tokio::time::Instant::now() + RELEASE_WINDOW),
    )
    .await
}

async fn finish_end(
    store: Arc<Store>,
    role: Arc<Role>,
    origin: Origin,
    profile: Arc<Profile>,
    deadline: Option<tokio::time::Instant>,
) -> Result<()> {
    let reconciliation = profile.reconcile.subscribe();
    let view = observed(store.clone(), role.clone(), origin.clone()).await?;
    if view.closed_at.is_some() {
        return Ok(());
    }
    let mut read_first = false;
    let dispatch = match begin(
        store.clone(),
        role.clone(),
        origin.clone(),
        profile.clone(),
        ActionKind::End,
    )
    .await
    {
        Err(error)
            if error.code == "reconciliation-required"
                && profile
                    .manifest
                    .operations
                    .contains(&ConnectorOperation::VoiceReconcile) =>
        {
            let current =
                refresh(store.clone(), role.clone(), origin.clone(), profile.clone()).await?;
            if current.closed_at.is_some() {
                return Ok(());
            }
            begin(
                store.clone(),
                role.clone(),
                origin.clone(),
                profile.clone(),
                ActionKind::End,
            )
            .await?
        }
        // This copy took over the provider account, but another copy accepted
        // the call. Below, each end follows a read that found it live.
        Err(error) if error.code == crate::restored_copy::REASON => {
            read_first = true;
            None
        }
        other => other?,
    };
    let previously_issued = dispatch.is_none();
    if let Some(dispatch) = dispatch {
        let recorded = attempt(
            store.clone(),
            dispatch,
            profile.clone(),
            CancellationToken::new(),
            false,
        )
        .await?;
        if recorded.closed_at.is_some() {
            return Ok(());
        }
    }
    // The release caller has its own bounded join. The registered owner
    // must remain addressable after that join expires. A recovered End
    // gets one read immediately and can never be reissued.
    observe_end(
        &profile.recording_stop,
        reconciliation,
        previously_issued,
        deadline,
        || {
            let (store, role, origin, profile) =
                (store.clone(), role.clone(), origin.clone(), profile.clone());
            async move {
                let view =
                    refresh(store.clone(), role.clone(), origin.clone(), profile.clone()).await?;
                if view.closed_at.is_some() || !read_first {
                    return Ok(view.closed_at.is_some());
                }
                let end = begin(
                    store.clone(),
                    role,
                    origin,
                    profile.clone(),
                    ActionKind::End,
                );
                match end.await {
                    Ok(Some(dispatch)) => {
                        Ok(
                            attempt(store, dispatch, profile, CancellationToken::new(), false)
                                .await?
                                .closed_at
                                .is_some(),
                        )
                    }
                    Ok(None) => Ok(false),
                    // The read did not find it live. The next one may.
                    Err(error) if error.code == crate::restored_copy::REASON => Ok(false),
                    Err(error) => Err(error),
                }
            }
        },
    )
    .await
}

async fn observe_end<F, Fut>(
    stop: &CancellationToken,
    mut notices: tokio::sync::watch::Receiver<()>,
    mut recovering: bool,
    deadline: Option<tokio::time::Instant>,
    mut read: F,
) -> Result<()>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<bool>>,
{
    let unresolved = || {
        Error::new(
            "reconciliation-required",
            "Provider cleanup is not terminal",
        )
    };
    loop {
        if !std::mem::take(&mut recovering) {
            tokio::select! {
                biased;
                _ = stop.cancelled() => return Err(unresolved()),
                _ = async {
                    match deadline {
                        Some(at) => tokio::time::sleep_until(at).await,
                        None => std::future::pending().await,
                    }
                } => return Err(unresolved()),
                result = notices.changed() => result.map_err(|_| unresolved())?,
            }
        }
        if stop.is_cancelled() || deadline.is_some_and(|at| at <= tokio::time::Instant::now()) {
            return Err(unresolved());
        }
        notices.borrow_and_update();
        match read().await {
            Ok(true) => return Ok(()),
            Ok(false) => {}
            Err(error)
                if matches!(
                    error.code.as_str(),
                    "reconciliation-required" | "authority-busy" | "storage-unavailable"
                ) =>
            {
                // A transient refusal is not permission to redial or to poll.
            }
            Err(error) => return Err(error),
        }
    }
}

async fn wait_for_voice_change(
    cancel: &CancellationToken,
    change: impl std::future::Future<Output = ()>,
    expires: Option<i64>,
    next_status: impl Into<Option<tokio::time::Instant>>,
) {
    let mut deadline = next_status.into();
    if let Some(at) = expires {
        let remaining = at
            .saturating_mul(1000)
            .saturating_sub(chrono::Utc::now().timestamp_millis());
        if remaining <= 0 {
            return;
        }
        let now = tokio::time::Instant::now();
        let ttl = Duration::from_millis(remaining as u64);
        if deadline.is_none_or(|end| ttl < end.saturating_duration_since(now)) {
            deadline = now.checked_add(ttl);
        }
    }
    tokio::select! {
        biased;
        _ = cancel.cancelled() => {},
        _ = change => {},
        _ = async {
            match deadline {
                Some(at) => tokio::time::sleep_until(at).await,
                None => std::future::pending().await,
            }
        } => {},
    }
}

async fn run(
    store: Arc<Store>,
    role: Arc<Role>,
    origin: Origin,
    profile: Arc<Profile>,
    cancel: CancellationToken,
    recovered: bool,
) -> Result<()> {
    let mut reconciliation = profile.reconcile.subscribe();
    let s = store.clone();
    let r = role.clone();
    let o = origin.clone();
    let (started, ending) = database(move || s.provider_session_voice_started(&r, &o)).await?;
    if ending {
        return finish_end(store, role, origin, profile, None).await;
    }
    // Both fresh and recovered intents keep their original binding/deadline.
    if !started {
        if cancel.is_cancelled() {
            refuse_unstarted(&store, &origin, &profile, "cancelled").await?;
            return Ok(());
        }
        match begin_start(&store, &role, &origin, &profile, &cancel).await {
            Ok(Some(dispatch)) => {
                attempt(
                    store.clone(),
                    dispatch,
                    profile.clone(),
                    cancel.clone(),
                    true,
                )
                .await?;
            }
            Ok(None) => (),
            Err(error) => {
                let code = if matches!(
                    error.code.as_str(),
                    "unsupported-connector-operation"
                        | "unsupported-feature"
                        | "unauthorized"
                        | "forbidden"
                ) {
                    error.code.clone()
                } else if cancel.is_cancelled() {
                    "cancelled".into()
                } else {
                    "not-started".into()
                };
                if refuse_unstarted(&store, &origin, &profile, &code).await? {
                    return Ok(());
                }
                return Err(error);
            }
        }
    }
    let mut established =
        origin.direction() == connect_protocol::events::ProviderCallDirection::Inbound;
    // A start acknowledgement can be nonterminal. Observe it once.
    // Restored calls also get one fresh read. Later reads require a
    // protected reconciliation request, even after unrelated commits.
    let mut initial = true;
    loop {
        let view = observed(store.clone(), role.clone(), origin.clone()).await?;
        if view.closed_at.is_some() {
            return Ok(());
        }
        established |= view.state == ProviderCallState::Active;
        if cancel.is_cancelled()
            || (!established && chrono::Utc::now().timestamp() >= origin.expires_at())
        {
            return finish_end(store, role, origin, profile, None).await;
        }
        let s = store.clone();
        let o = origin.clone();
        let scope = store.release_scope();
        let worker = scope.clone();
        let mut progress = profile.progress.0.subscribe();
        let (until, changed) = match database(move || {
            worker.enter(|| s.provider_session_voice_lifetime(&o, established))
        })
        .await
        {
            Ok(watch) => watch,
            Err(e) if matches!(e.code.as_str(), "forbidden" | "unauthorized") => {
                return finish_end(store, role, origin, profile, None).await
            }
            Err(_) => {
                // A failed local lifetime read cannot schedule a provider
                // status request. Retry only on release, installation
                // progress, or settlement of this suspended projection.
                let suspended = store
                    .media_projection_lifetime(origin.session_id())
                    .ok()
                    .flatten()
                    .filter(|pin| pin.settling());
                let refused = scope.refused().then(|| scope.busy());
                wait_for_voice_change(
                    &cancel,
                    async move {
                        match (suspended, refused) {
                            (Some(pin), _) => pin.changed().await,
                            (_, Some(release)) => release.await,
                            _ => {
                                let _ = progress.changed().await;
                            }
                        }
                    },
                    (!established).then_some(origin.expires_at()),
                    None,
                )
                .await;
                continue;
            }
        };
        if chrono::Utc::now().timestamp() >= until {
            continue;
        }
        let first_observation = std::mem::take(&mut initial) && (recovered || !established);
        if first_observation
            || reconciliation
                .has_changed()
                .map_err(|_| Error::forbidden())?
        {
            reconciliation.borrow_and_update();
            let current =
                refresh(store.clone(), role.clone(), origin.clone(), profile.clone()).await?;
            if current.closed_at.is_some() {
                return Ok(());
            }
            if !established && current.state == ProviderCallState::Active {
                established = true;
                continue;
            }
        }
        // Do not consume the notice until current authorization has been
        // checked at the top of the loop. An event during a read stays armed.
        tokio::select! {
            biased;
            _ = wait_for_voice_change(&cancel, changed, Some(until), None) => {},
            result = reconciliation.changed() => {
                result.map_err(|_| Error::forbidden())?;
                reconciliation.mark_changed();
            }
        }
    }
}

async fn scan_loop(
    host: Weak<Host>,
    store: Arc<Store>,
    role: Arc<Role>,
    ingress: ProviderVoiceIngressPolicy,
    profile: Arc<Profile>,
    stop: CancellationToken,
) -> Result<()> {
    let mut reconciliation = profile.reconcile.subscribe();
    loop {
        if stop.is_cancelled() {
            return Ok(());
        }
        if !store.takes_incoming_calls() {
            tracing::warn!(ingress=%ingress.id,"Incoming provider calls not searched. {}",crate::restored_copy::NOTICE);
        }
        let s = store.clone();
        let r = role.clone();
        let p = ingress.clone();
        let manifest = profile.manifest.clone();
        let scan = match database(move || s.begin_provider_voice_scan(&r, &p, &manifest)).await {
            Ok(scan) => Some(scan),
            Err(error) if matches!(error.code.as_str(), "forbidden" | "unauthorized") => {
                return Ok(())
            }
            Err(error) => {
                tracing::debug!(code=%error.code,"Provider incoming scan refused");
                None
            }
        };
        if let Some(scan) = scan {
            let Ok(query) = scan.query() else {
                return Ok(());
            };
            let remaining = scan
                .expires_at()
                .saturating_sub(chrono::Utc::now().timestamp());
            if remaining > 0 {
                let receipts = tokio::select! {biased;_=stop.cancelled()=>return Ok(()), result=tokio::time::timeout(Duration::from_secs(remaining as u64),profile.driver.inbound_receipts(&query))=>result};
                if !stop.is_cancelled() {
                    if let Ok(Ok(receipts)) = receipts {
                        match scan.capture(receipts) {
                            Ok(captured) => {
                                let s = store.clone();
                                match database(move || s.record_provider_voice_scan(&captured))
                                    .await
                                {
                                    Ok(batch) => {
                                        for origin in batch.calls {
                                            let queued = host.upgrade().map(|h| {
                                                h.queue_origin(
                                                    origin.clone(),
                                                    profile.clone(),
                                                    true,
                                                )
                                            });
                                            if !matches!(queued, Some(Ok(()))) {
                                                cleanup(
                                                    store.clone(),
                                                    role.clone(),
                                                    origin,
                                                    profile.clone(),
                                                )
                                                .await?;
                                            }
                                        }
                                    }
                                    Err(error)
                                        if matches!(
                                            error.code.as_str(),
                                            "forbidden" | "unauthorized"
                                        ) =>
                                    {
                                        return Ok(())
                                    }
                                    Err(error) => {
                                        tracing::debug!(code=%error.code,"Provider incoming batch retained its original cursor")
                                    }
                                }
                            }
                            Err(error) => {
                                tracing::debug!(code=%error.code,"Provider incoming receipts refused")
                            }
                        }
                    }
                }
            }
        }
        // One initial scan, then only an explicit resync. A failed scan
        // retains its cursor. Never enter Store scan admission on a tick.
        tokio::select! {
            biased;
            _ = stop.cancelled() => return Ok(()),
            result = reconciliation.changed() => result.map_err(|_| Error::forbidden())?,
        }
    }
}

#[cfg(test)]
mod outcome_recording_tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    struct Original(Arc<AtomicUsize>);
    impl Drop for Original {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[tokio::test]
    async fn provider_capture_survives_temporary_metadata_pressure_without_new_io() {
        let drops = Arc::new(AtomicUsize::new(0));
        let capture = Arc::new(Original(drops.clone()));
        let original = capture.clone();
        let calls = AtomicUsize::new(0);
        let stop = CancellationToken::new();
        let progress = RecordingProgress(tokio::sync::watch::channel(()).0);
        let result = settle_provider_recording(&stop, &progress, || {
            assert!(Arc::ptr_eq(&capture, &original));
            let call = calls.fetch_add(1, Ordering::SeqCst);
            use connect_store::StoreChangeSignal;
            let outcome = recording_turn(Some(&progress), || {
                std::thread::scope(|scope| {
                    scope.spawn(|| progress.committed()).join().unwrap();
                });
                progress.committed();
                match call {
                    0 => Err(Error::new("authority-busy", "Original snapshot draining")),
                    1 => Err(Error::storage()),
                    2 => Err(Error::new("capacity-exceeded", "Original journal full")),
                    _ => Ok(7),
                }
            });
            std::future::ready((outcome, None))
        })
        .await
        .unwrap();
        assert_eq!(result, 7);
        assert_eq!(calls.load(Ordering::SeqCst), 4);
        assert_eq!(drops.load(Ordering::SeqCst), 0);
        drop(original);
        drop(capture);
        assert_eq!(drops.load(Ordering::SeqCst), 1);
    }
    #[tokio::test]
    async fn provider_capture_parks_until_storage_progress_and_remains_cancellable() {
        use connect_store::StoreChangeSignal;
        let stop = CancellationToken::new();
        let signal = RecordingProgress(tokio::sync::watch::channel(()).0);
        let calls = AtomicUsize::new(0);
        let mut recording = std::pin::pin!(settle_provider_recording::<(), _, _>(
            &stop,
            &signal,
            || {
                calls.fetch_add(1, Ordering::SeqCst);
                let result = recording_turn(Some(&signal), || {
                    signal.committed();
                    Err(Error::storage())
                });
                std::future::ready((result, None))
            }
        ));
        for expected in 1..=2 {
            assert!(
                tokio::time::timeout(Duration::from_millis(180), &mut recording)
                    .await
                    .is_err()
            );
            assert_eq!(calls.load(Ordering::SeqCst), expected);
            signal.committed();
        }
        stop.cancel();
        assert_eq!(recording.await.unwrap_err().code, "storage-unavailable");
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn provider_capture_stops_on_original_host_shutdown_or_permanent_error() {
        for code in [
            "authority-busy",
            "storage-unavailable",
            "capacity-exceeded",
            "forbidden",
        ] {
            let stop = CancellationToken::new();
            let calls = AtomicUsize::new(0);
            let progress = RecordingProgress(tokio::sync::watch::channel(()).0);
            let result: Result<()> = settle_provider_recording(&stop, &progress, || {
                calls.fetch_add(1, Ordering::SeqCst);
                stop.cancel();
                std::future::ready((Err(Error::new(code, "Original recording outcome")), None))
            })
            .await;
            assert_eq!(result.unwrap_err().code, code);
            assert_eq!(calls.load(Ordering::SeqCst), 1);
        }
    }
}

#[cfg(test)]
mod observation_wait_tests {
    use super::*;
    use futures_util::FutureExt;

    #[tokio::test]
    async fn restored_end_reads_once_and_an_unconfirmed_owner_receives_late_resync() {
        let (signal, events) = tokio::sync::watch::channel(());
        let stop = CancellationToken::new();
        let reads = std::cell::Cell::new(0);
        let read = || {
            reads.set(reads.get() + 1);
            std::future::ready(Ok(reads.get() > 1))
        };
        let observer = observe_end(&stop, events, true, None, read);
        tokio::pin!(observer);
        assert!(observer.as_mut().now_or_never().is_none());
        assert_eq!(reads.get(), 1);
        assert!(observer.as_mut().now_or_never().is_none());
        assert_eq!(reads.get(), 1);
        signal.send_replace(());
        signal.send_replace(());
        observer.await.unwrap();
        assert_eq!(reads.get(), 2);

        let mut reads = 0;
        observe_end(&stop, signal.subscribe(), true, None, || {
            reads += 1;
            std::future::ready(Ok(true))
        })
        .await
        .unwrap();
        assert_eq!(reads, 1);
        let cutoff = Some(tokio::time::Instant::now());
        let expired = observe_end(&stop, signal.subscribe(), false, cutoff, || {
            std::future::ready(Ok(true))
        })
        .await
        .unwrap_err();
        assert_eq!(expired.code, "reconciliation-required");
    }

    #[tokio::test]
    async fn provider_release_deadline_preserves_the_original_recording_owner() {
        let stop = CancellationToken::new();
        let (job, done) = HostedSessionJob::start("room", "session", stop.clone());
        let failure = release_provider_jobs(vec![job.clone()], Duration::from_millis(20))
            .await
            .unwrap_err();
        assert_eq!(failure.code, "reconciliation-required");
        assert!(stop.is_cancelled());
        // The host continues to own the job and its capture. The original
        // receipt can still resolve its join without another dispatch.
        done.send(true).unwrap();
        release_provider_jobs(vec![job], RELEASE_WINDOW)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn provider_wait_respects_authority_shutdown_and_remote_deadlines() {
        let cancel = CancellationToken::new();
        let later = tokio::time::Instant::now() + Duration::from_secs(120);
        let wait = || wait_for_voice_change(&cancel, std::future::pending(), None, later);
        assert!(
            wait_for_voice_change(&cancel, std::future::pending(), None, None)
                .now_or_never()
                .is_none()
        );
        assert!(wait().now_or_never().is_none());
        let lost = tokio::sync::Notify::new();
        lost.notify_one();
        assert!(wait_for_voice_change(&cancel, lost.notified(), None, later)
            .now_or_never()
            .is_some());
        assert!(
            wait_for_voice_change(&cancel, std::future::pending(), Some(0), later)
                .now_or_never()
                .is_some()
        );
        assert!(tokio::time::timeout(
            Duration::from_secs(1),
            wait_for_voice_change(
                &cancel,
                std::future::pending(),
                None,
                tokio::time::Instant::now(),
            )
        )
        .await
        .is_ok());
        cancel.cancel();
        assert!(wait().now_or_never().is_some());
    }
}
