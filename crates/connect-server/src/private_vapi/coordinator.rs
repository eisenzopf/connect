//! Once-only owned provider initialization from an admitted public consultation.
use super::*;
use connect_service::{ConsultationInitialization, ConsultationInitializer};
use std::{
    collections::BTreeMap,
    sync::{Mutex, OnceLock, Weak},
};

/// Protected host configuration. No participant command chooses peers, keys,
/// provider credentials, model prompts, transport origins or a context owner.
pub struct PrivateVapiTarget {
    pub native_peer: CanonicalClientConfig,
    pub native_endpoint: String,
    pub provider_endpoint: String,
    pub profile: PrivateVapiProfile,
}
/// How long one shutdown waits for these jobs.
const DRAIN_BUDGET: Duration = Duration::from_secs(10);
/// How long after the stop an unsaved end may still wait for the Store. The
/// drain above must still see that job finish.
const LAST_RECORDING: Duration = Duration::from_secs(9);

/// The request to stop, and when it was made. Every job of one server counts
/// its last recordings from that same moment. One consultation can be stopped
/// before, and that doesn't start the time of the others.
#[derive(Clone, Default)]
pub(super) struct Stop {
    token: CancellationToken,
    at: Arc<OnceLock<tokio::time::Instant>>,
    alone: Arc<OnceLock<tokio::time::Instant>>,
}
impl Stop {
    fn request(&self) {
        self.at.get_or_init(tokio::time::Instant::now);
        self.token.cancel();
    }
    fn child(&self) -> Self {
        Self {
            token: self.token.child_token(),
            at: self.at.clone(),
            alone: Arc::default(),
        }
    }
    /// Stop this consultation only.
    fn alone(&self) {
        self.alone.get_or_init(tokio::time::Instant::now);
        self.token.cancel();
    }
    /// The end of the last recordings after a stop.
    async fn limit(&self) {
        self.token.cancelled().await;
        let at = match (self.alone.get(), self.at.get()) {
            (Some(alone), Some(server)) => *alone.min(server),
            (None, Some(server)) => *server,
            // The server's own time is set before it cancels, never here.
            (_, None) => *self.alone.get_or_init(tokio::time::Instant::now),
        };
        tokio::time::sleep_until(at + LAST_RECORDING).await;
    }
    #[cfg(test)]
    pub(super) fn requested_past_its_limit() -> Self {
        let stop = Self::default();
        let now = tokio::time::Instant::now();
        stop.at.set(now - LAST_RECORDING).unwrap();
        stop.token.cancel();
        stop
    }
}
impl std::ops::Deref for Stop {
    type Target = CancellationToken;
    fn deref(&self) -> &CancellationToken {
        &self.token
    }
}

struct Job {
    ready: watch::Receiver<Option<Result<()>>>,
    state: watch::Receiver<PrivateVapiStatus>,
    task: JoinHandle<()>,
    stop: Stop,
    silent: CancellationToken,
}
pub struct PrivateVapiCoordinator {
    service: Weak<Service>,
    targets: BTreeMap<String, Arc<PrivateVapiTarget>>,
    secrets: ProviderSecrets,
    stop: Stop,
    jobs: Mutex<BTreeMap<String, Job>>,
    registered: tokio::sync::Notify,
    draining: tokio::sync::Mutex<()>,
    capacity: usize,
}
impl PrivateVapiCoordinator {
    pub fn install(
        service: &Arc<Service>,
        targets: Vec<PrivateVapiTarget>,
        secrets: ProviderSecrets,
    ) -> Result<Arc<Self>> {
        let capacity = service.store.limits().connections;
        if targets.is_empty() || targets.len() > capacity {
            return Err(problem("unsupported-media-profile"));
        }
        let mut configured = BTreeMap::new();
        for target in targets {
            target.profile.validate()?;
            target
                .native_peer
                .validate()
                .map_err(|_| problem("private-native-peer-failed"))?;
            if target.native_peer.timeout_ms > 5000
                || target.native_endpoint.is_empty()
                || target.provider_endpoint.is_empty()
            {
                return Err(problem("unsupported-media-profile"));
            }
            let identity = target.native_peer.identity_id.clone();
            if configured.insert(identity, Arc::new(target)).is_some() {
                return Err(problem("conflict"));
            }
        }
        let host = Arc::new(Self {
            service: Arc::downgrade(service),
            targets: configured,
            secrets,
            stop: Stop::default(),
            jobs: Mutex::new(BTreeMap::new()),
            registered: tokio::sync::Notify::new(),
            draining: tokio::sync::Mutex::new(()),
            capacity,
        });
        service.install_consultation_initializer(host.clone())?;
        Ok(host)
    }
    /// Safe per-record observation; no model context, credentials or media.
    pub fn job_count(&self) -> usize {
        self.jobs.lock().map(|j| j.len()).unwrap_or(self.capacity)
    }
    /// Observe an admitted job without retaining its mutex or a credential.
    /// The caller supplies its own deadline if registration has not happened.
    pub async fn context_ready(&self, record: &str) -> Result<()> {
        let mut state = loop {
            // Listen before looking up the job so an insertion in between
            // cannot strand the waiter. Later updates are per-record only.
            let registered = self.registered.notified();
            if let Some(state) = self
                .jobs
                .lock()
                .map_err(|_| Error::storage())?
                .get(record)
                .map(|j| j.state.clone())
            {
                break state;
            }
            tokio::select! {
                _ = self.stop.cancelled() => return Err(problem("cancelled")),
                _ = registered => {}
            }
        };
        tokio::select! {
            _ = self.stop.cancelled() => Err(problem("cancelled")),
            observed = state.wait_for(|s| !matches!(s, PrivateVapiStatus::Preparing)) => {
                match &*observed.map_err(|_| Error::storage())? {
                    PrivateVapiStatus::ContextReady => Ok(()),
                    PrivateVapiStatus::Stopped { problem: code } => Err(problem(code.as_deref().unwrap_or("gone"))),
                    PrivateVapiStatus::Preparing => Err(Error::storage()),
                }
            }
        }
    }

    pub fn status(&self, record: &str) -> Option<PrivateVapiStatus> {
        self.jobs.lock().ok()?.get(record).map(|j| {
            let status = j.state.borrow().clone();
            if j.task.is_finished() && !matches!(status, PrivateVapiStatus::Stopped { .. }) {
                PrivateVapiStatus::Stopped {
                    problem: Some("storage-unavailable".into()),
                }
            } else {
                status
            }
        })
    }
}
impl Drop for PrivateVapiCoordinator {
    fn drop(&mut self) {
        self.stop.request();
    }
}
/// Save an outcome that nobody else will report. A Store that is busy or full
/// is asked again when a holder releases it or a write succeeds, up to the
/// deadline or else for as long as the server runs. A stopping server allows it
/// what is left of the drain; a restart then finishes the original as unknown.
pub(super) async fn keep_recording<T, W>(
    store: &Arc<Store>,
    stop: &Stop,
    deadline: Option<tokio::time::Instant>,
    prepare: impl FnMut() -> W,
) -> Result<T>
where
    W: FnOnce() -> Result<T> + Send + 'static,
    T: Send + 'static,
{
    let last = CancellationToken::new();
    let recording = crate::store_wait::settle(store, &last, deadline, prepare);
    tokio::pin!(recording);
    tokio::select! { biased;
        result = &mut recording => return result,
        _ = stop.limit() => {}
    }
    last.cancel();
    recording.await
}
#[async_trait::async_trait]
impl ConsultationInitializer for PrivateVapiCoordinator {
    async fn initialize(&self, request: ConsultationInitialization) -> Result<()> {
        if self.stop.is_cancelled() {
            return Err(problem("cancelled"));
        }
        let service = self.service.upgrade().ok_or_else(Error::forbidden)?;
        let store = service.store.clone();
        let credential = request.credential_id.clone();
        let command = request.command.clone();
        let current =
            store_call(move || store.native_consultation_origin(&credential, command)).await?;
        if current.record_id() != request.origin.record_id()
            || current.request() != request.origin.request()
        {
            return Err(Error::forbidden());
        }
        let store = service.store.clone();
        let origin = request.origin.clone();
        let target = store_call(move || store.native_consultation_target(&origin)).await?;
        // Human peers continue through the signed native invitation path.
        if target.kind != "ai" {
            return Ok(());
        }
        let profile = self
            .targets
            .get(&target.identity_id)
            .cloned()
            .ok_or_else(|| problem("unsupported-media-profile"))?;
        if !target.present {
            let s = service.store.clone();
            let origin = request.origin.clone();
            let configured = profile.clone();
            store_call(move || {
                let delegate = s.authenticate(&configured.native_peer.credential)?;
                if delegate.identity_id != configured.native_peer.identity_id {
                    return Err(Error::forbidden());
                }
                s.join_configured_native_consultant(
                    &origin,
                    &delegate.credential_id,
                    &configured.native_endpoint,
                )
            })
            .await?;
        }
        let record = request.origin.record_id().to_owned();
        let mut ready = {
            let mut jobs = self.jobs.lock().map_err(|_| Error::storage())?;
            if self.stop.is_cancelled() {
                return Err(problem("cancelled"));
            }
            if let Some(job) = jobs.get(&record) {
                job.ready.clone()
            } else {
                jobs.retain(|_, job| {
                    !job.task.is_finished()
                        || !matches!(*job.state.borrow(), PrivateVapiStatus::Stopped { .. })
                });
                // Completed process-local cache entries may be pruned, but an
                // already registered durable leg can never start another job.
                if target.registered {
                    return Err(problem("reconciliation-required"));
                }
                if jobs.len() >= self.capacity {
                    return Err(problem("capacity-exceeded"));
                }
                let (tx, rx) = watch::channel(None);
                let (state, state_rx) = watch::channel(PrivateVapiStatus::Preparing);
                let stop = self.stop.child();
                let silent = CancellationToken::new();
                let (cancel, audio) = (stop.clone(), silent.clone().drop_guard());
                let secrets = self.secrets.clone();
                let stopping = self.stop.clone();
                let task = tokio::spawn(async move {
                    let origin = request.origin;
                    let store = service.store.clone();
                    let invocation = PrivateVapiInvocation {
                        command: request.command,
                        execution_credential: request.credential_id.clone(),
                        context_credential: request.credential_id,
                        native_peer: profile.native_peer.clone(),
                        native_endpoint: profile.native_endpoint.clone(),
                        provider_endpoint: profile.provider_endpoint.clone(),
                    };
                    match PrivateVapiBridge::start_with_stop(
                        service,
                        invocation,
                        profile.profile.clone(),
                        secrets,
                        stop,
                        audio,
                    )
                    .await
                    {
                        Ok(mut bridge) => {
                            let result = bridge.context_ready().await;
                            state.send_replace(bridge.status());
                            tx.send_replace(Some(result));
                            let result = bridge.finish().await;
                            let code = result
                                .as_ref()
                                .err()
                                .map(|e| e.code.clone())
                                .unwrap_or_else(|| "cancelled".into());
                            // The bridge has already reported whether the
                            // captured provider ended. Without that report
                            // this owner has reached its limit.
                            let settled = keep_recording(&store, &stopping, None, || {
                                let store = store.clone();
                                let origin = origin.clone();
                                let code = code.clone();
                                move || {
                                    Ok(store
                                        .fail_native_consultation_initialization(&origin, &code)?
                                        || store
                                            .abandon_native_consultation_initialization(&origin)?)
                                }
                            })
                            .await;
                            if let Err(error) = settled {
                                tracing::warn!(
                                    code = %error.code,
                                    "Private consultation outcome was not recorded"
                                );
                            }
                            state.send_replace(PrivateVapiStatus::Stopped {
                                problem: result.err().map(|e| e.code),
                            });
                        }
                        Err(error) => {
                            state.send_replace(PrivateVapiStatus::Stopped {
                                problem: Some(error.code.clone()),
                            });
                            tx.send_replace(Some(Err(error)));
                        }
                    }
                });
                jobs.insert(
                    record,
                    Job {
                        ready: rx.clone(),
                        state: state_rx,
                        task,
                        stop: cancel,
                        silent,
                    },
                );
                self.registered.notify_waiters();
                rx
            }
        };
        loop {
            if let Some(result) = ready.borrow().clone() {
                return result;
            }
            tokio::select! {_=self.stop.cancelled()=>return Err(problem("cancelled")),value=ready.changed()=>{value.map_err(|_|Error::storage())?;}}
        }
    }
    async fn silence(&self, record_id: &str) -> Result<()> {
        let silent = {
            let jobs = self.jobs.lock().map_err(|_| Error::storage())?;
            let Some(job) = jobs.get(record_id) else {
                return Ok(());
            };
            job.stop.alone();
            job.silent.clone()
        };
        silent.cancelled().await;
        Ok(())
    }
    fn cancel(&self) {
        self.stop.request();
    }
    async fn drain(&self) -> Result<()> {
        self.cancel();
        let _drain = self.draining.lock().await;
        let mut jobs = std::mem::take(&mut *self.jobs.lock().map_err(|_| Error::storage())?);
        let deadline = tokio::time::Instant::now() + DRAIN_BUDGET;
        let mut failed = false;
        while let Some((record, mut job)) = jobs.pop_first() {
            match tokio::time::timeout_at(deadline, &mut job.task).await {
                Ok(result) => {
                    failed |= result.is_err();
                }
                Err(_) => {
                    jobs.insert(record, job);
                    self.jobs.lock().map_err(|_| Error::storage())?.extend(jobs);
                    return Err(problem("timeout"));
                }
            }
        }
        if failed {
            Err(Error::storage())
        } else {
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn store() -> (tempfile::TempDir, Arc<Store>) {
        let root = tempfile::tempdir().unwrap();
        let store = Store::initialize_owned_for_test(
            &root.path().join("store.sqlite"),
            connect_protocol::Limits::default(),
        )
        .unwrap();
        (root, Arc::new(store))
    }

    /// Fails like a full disk until `works` is set. Counts its calls.
    fn failing(
        works: &Arc<AtomicUsize>,
        calls: &Arc<AtomicUsize>,
    ) -> impl FnMut() -> Box<dyn FnOnce() -> Result<bool> + Send> {
        let (works, calls) = (works.clone(), calls.clone());
        move || {
            let (works, calls) = (works.clone(), calls.clone());
            Box::new(move || {
                calls.fetch_add(1, Ordering::SeqCst);
                if works.load(Ordering::SeqCst) == 0 {
                    return Err(Error::storage());
                }
                Ok(true)
            })
        }
    }
    async fn called(calls: &AtomicUsize, times: usize) {
        tokio::time::timeout(Duration::from_secs(5), async {
            while calls.load(Ordering::SeqCst) < times {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn an_end_the_store_could_not_save_is_saved_after_the_next_write() {
        let (_dir, store) = store();
        let progress = crate::store_wait::progress_for_test(&store);
        let (works, calls) = (Arc::default(), Arc::default());
        let mut prepare = failing(&works, &calls);
        let waiter = {
            let store = store.clone();
            tokio::spawn(async move {
                keep_recording(&store, &Stop::default(), None, &mut prepare).await
            })
        };
        called(&calls, 1).await;
        // Longer than the limit that used to end this wait would need a slow
        // test. What matters is that no timer asks again.
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(calls.load(Ordering::SeqCst), 1, "no timer");
        works.store(1, Ordering::SeqCst);
        progress.committed();
        assert!(tokio::time::timeout(Duration::from_secs(5), waiter)
            .await
            .unwrap()
            .unwrap()
            .unwrap());
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn a_stopping_server_waits_for_an_unsaved_end_within_the_drain() {
        let (_dir, store) = store();
        let (works, calls) = (Arc::default(), Arc::default());
        // The stop came long enough ago that only one attempt is left.
        let stop = Stop::requested_past_its_limit();
        let result = tokio::time::timeout(
            Duration::from_secs(5),
            keep_recording(&store, &stop, None, failing(&works, &calls)),
        )
        .await
        .unwrap();
        assert_eq!(result.unwrap_err().code, "storage-unavailable");
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        const { assert!(LAST_RECORDING.as_secs() < DRAIN_BUDGET.as_secs()) };
    }

    #[tokio::test]
    async fn one_consultation_that_ended_long_ago_takes_no_time_from_another() {
        let (_dir, store) = store();
        let progress = crate::store_wait::progress_for_test(&store);
        let server = Stop::default();
        let (ended, dropped, other) = (server.child(), server.child(), server.child());
        let long_ago = tokio::time::Instant::now() - LAST_RECORDING;
        ended.alone.set(long_ago).unwrap();
        ended.alone();
        // Its own last recordings are over, and nothing else has stopped.
        tokio::time::timeout(Duration::from_secs(1), ended.limit())
            .await
            .unwrap();
        // Dropping a bridge cancels without saying when.
        dropped.cancel();
        let early = tokio::time::timeout(Duration::from_millis(20), dropped.limit());
        assert!(early.await.is_err());
        assert!(!server.is_cancelled() && !other.is_cancelled());
        assert!(server.at.get().is_none());

        // The server stops now. The other one still has its full time.
        server.request();
        let (works, calls) = (Arc::default(), Arc::default());
        let mut prepare = failing(&works, &calls);
        let waiter = {
            let store = store.clone();
            tokio::spawn(async move { keep_recording(&store, &other, None, &mut prepare).await })
        };
        called(&calls, 1).await;
        progress.committed();
        called(&calls, 2).await;
        works.store(1, Ordering::SeqCst);
        progress.committed();
        let saved = tokio::time::timeout(Duration::from_secs(5), waiter).await;
        assert!(saved.unwrap().unwrap().unwrap());
        assert_eq!(calls.load(Ordering::SeqCst), 3);
    }
}
