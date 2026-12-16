//! Owned provider jobs after an AI accepts an ordinary canonical Session.
use super::*;
use connect_client::canonical::{CanonicalClient, CanonicalClientConfig, CommandScope};
use connect_protocol::{routing::ReachabilityPolicy, session_control::Action};
use connect_service::{SessionInitialization, SessionInitializer};
use sha2::{Digest, Sha256};
use std::sync::atomic::{AtomicBool, Ordering};
use std::{
    collections::BTreeMap,
    sync::{Mutex, Weak},
};

/// Protected host configuration. The accepting identity must match this exact
/// native peer. Runtime profiles describe constructed adapters/secret bindings;
/// they cannot create a verified Endpoint or fabricate reachability.
pub struct PublicVapiTarget {
    pub native_peer: CanonicalClientConfig,
    pub provider_endpoint: String,
    pub profile: AssistantVapiProfile,
    pub routing: connect_store::DiscoveryRuntime,
    pub reachability: ReachabilityPolicy,
}
#[derive(Clone)]
struct Job {
    conversation: String,
    session: String,
    acceptance: String,
    state: watch::Receiver<AssistantVapiStatus>,
    task: Arc<tokio::sync::Mutex<Option<JoinHandle<Result<()>>>>>,
    cleanup_unconfirmed: Arc<AtomicBool>,
}
impl Job {
    // A close and a server drain may wait for the same original. Keep the
    // handle in the slot across cancellation and retain a failed join.
    async fn join_cleanup(&self) -> Result<()> {
        let mut task = self.task.lock().await;
        if let Some(handle) = task.as_mut() {
            if handle.await.is_err() {
                self.cleanup_unconfirmed.store(true, Ordering::Release);
            }
            *task = None;
        }
        if self.cleanup_unconfirmed.load(Ordering::Acquire) {
            return Err(problem_error("public-provider-unconfirmed"));
        }
        Ok(())
    }
}
pub struct PublicVapiCoordinator {
    service: Weak<Service>,
    targets: BTreeMap<String, Arc<PublicVapiTarget>>,
    secrets: ProviderSecrets,
    stop: CancellationToken,
    jobs: Mutex<BTreeMap<String, Job>>,
    published: tokio::sync::Notify,
    draining: tokio::sync::Mutex<()>,
    cleanup_unconfirmed: AtomicBool,
    capacity: usize,
}
impl PublicVapiCoordinator {
    /// Install before accepting public Sessions. Session acceptance remains an
    /// explicit current participant decision; installation never auto-accepts.
    pub fn install(
        service: &Arc<Service>,
        targets: Vec<PublicVapiTarget>,
        secrets: ProviderSecrets,
    ) -> Result<Arc<Self>> {
        let capacity = service.store.limits().connections;
        if targets.is_empty() || targets.len() > capacity {
            return Err(Error::new(
                "capacity-exceeded",
                "Invalid public assistant capacity",
            ));
        }
        let mut configured = BTreeMap::new();
        for target in targets {
            target.profile.validate()?;
            target
                .native_peer
                .validate()
                .map_err(|_| Error::new("invalid-request", "Invalid configured assistant peer"))?;
            rvoip_uctp::v2::Identifier::try_from(target.provider_endpoint.clone()).map_err(
                |_| Error::new("invalid-request", "Invalid configured assistant endpoint"),
            )?;
            if target.native_peer.timeout_ms > 5000
                || configured
                    .insert(target.native_peer.identity_id.clone(), Arc::new(target))
                    .is_some()
            {
                return Err(Error::new(
                    "invalid-request",
                    "Invalid or duplicate configured assistant",
                ));
            }
        }
        let host = Arc::new(Self {
            service: Arc::downgrade(service),
            targets: configured,
            secrets,
            stop: CancellationToken::new(),
            jobs: Mutex::new(BTreeMap::new()),
            published: tokio::sync::Notify::new(),
            draining: tokio::sync::Mutex::new(()),
            cleanup_unconfirmed: AtomicBool::new(false),
            capacity,
        });
        service.install_session_initializer("public-vapi", host.clone())?;
        Ok(host)
    }
    pub fn job_count(&self) -> usize {
        self.jobs.lock().map(|j| j.len()).unwrap_or(self.capacity)
    }
    /// Observe the exact accepting operation, even when another appearance
    /// in this membership epoch is still draining. Cancel the wait at the
    /// caller's deadline if admission was refused before publication.
    pub async fn watch_job(
        &self,
        cid: &str,
        sid: &str,
        identity: &str,
        epoch: u64,
        acceptance: &str,
    ) -> Result<watch::Receiver<AssistantVapiStatus>> {
        let id = key(cid, sid, identity, epoch);
        loop {
            let changed = self.published.notified();
            if let Some(job) = self
                .jobs
                .lock()
                .map_err(|_| Error::storage())?
                .get(&id)
                .filter(|job| job.acceptance == acceptance)
            {
                return Ok(job.state.clone());
            }
            tokio::select! {
                biased;
                _ = self.stop.cancelled() => return Err(problem_error("cancelled")),
                _ = changed => {}
            }
        }
    }
    pub fn status(
        &self,
        cid: &str,
        sid: &str,
        identity: &str,
        epoch: u64,
    ) -> Option<AssistantVapiStatus> {
        self.jobs
            .lock()
            .ok()?
            .get(&key(cid, sid, identity, epoch))
            .map(|j| {
                let state = j.state.borrow().clone();
                if j.task
                    .try_lock()
                    .is_ok_and(|task| task.as_ref().is_none_or(|h| h.is_finished()))
                    && !matches!(state, AssistantVapiStatus::Stopped { .. })
                {
                    AssistantVapiStatus::Stopped {
                        problem: Some("storage-unavailable".into()),
                    }
                } else {
                    state
                }
            })
    }
}
impl Drop for PublicVapiCoordinator {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}
#[async_trait::async_trait]
impl SessionInitializer for PublicVapiCoordinator {
    async fn initialize(&self, invocation: SessionInitialization) -> Result<()> {
        if !matches!(invocation.request.action, Action::Accept { .. }) {
            return Ok(());
        }
        if self.stop.is_cancelled() {
            return Err(Error::new("cancelled", "Public assistant host stopped"));
        }
        let service = self.service.upgrade().ok_or_else(Error::forbidden)?;
        let store = service.store.clone();
        let credential = invocation.credential_id.clone();
        let actor = blocking(move || store.revalidate(&credential)).await?;
        let Some(target) = self.targets.get(&actor.identity_id).cloned() else {
            return Ok(());
        };
        // The committed Session owns the join. The host never needs a
        // second SQL roster read or a periodic membership check.
        let Some(join) = service.store.assistant_join(&actor, &invocation.request)? else {
            return Ok(());
        };
        let id = key(
            &invocation.request.conversation_id,
            &invocation.request.session_id,
            &actor.identity_id,
            join.epoch(),
        );
        // A second acceptance can commit while the previous end-call is
        // still awaiting confirmation. Keep the old job in drain custody
        // and wait on its terminal status without holding the registry.
        let previous = {
            let jobs = self.jobs.lock().map_err(|_| Error::storage())?;
            match jobs.get(&id) {
                Some(job) if job.acceptance == invocation.request.operation_id => return Ok(()),
                Some(job) => Some(job.state.clone()),
                None => None,
            }
        };
        if let Some(mut previous) = previous {
            tokio::select! {
                biased;
                _ = self.stop.cancelled() => return Err(problem_error("cancelled")),
                _ = join.departed() => return Ok(()),
                stopped = previous.wait_for(|s| matches!(s, AssistantVapiStatus::Stopped { .. })) => {
                    stopped.map_err(|_| problem_error("public-provider-unconfirmed"))?;
                }
            }
        }
        let mut jobs = self.jobs.lock().map_err(|_| Error::storage())?;
        if self.stop.is_cancelled() {
            return Err(Error::new("cancelled", "Public assistant host stopped"));
        }
        if let Some(previous) = jobs.get(&id) {
            // Never replace an in-flight task or lose unresolved cleanup.
            if !matches!(
                *previous.state.borrow(),
                AssistantVapiStatus::Stopped { .. }
            ) || previous.cleanup_unconfirmed.load(Ordering::Acquire)
            {
                return Ok(());
            }
        }
        jobs.retain(|key, j| {
            key == &id
                || !matches!(*j.state.borrow(), AssistantVapiStatus::Stopped { .. })
                || j.cleanup_unconfirmed.load(Ordering::Acquire)
        });
        if !jobs.contains_key(&id) && jobs.len() >= self.capacity {
            return Err(Error::new(
                "capacity-exceeded",
                "Public assistant capacity exhausted",
            ));
        }
        if !join.claim() {
            return Ok(());
        }
        let (state, rx) = watch::channel(AssistantVapiStatus::Preparing);
        let secrets = self.secrets.clone();
        let stop = self.stop.child_token();
        // The status selector is stable for a membership epoch. A new
        // acceptance in that epoch needs fresh offer, stream and context IDs.
        let acceptance = invocation.request.operation_id.clone();
        let conversation = invocation.request.conversation_id.clone();
        let session = invocation.request.session_id.clone();
        let job_id = join.job_id().to_owned();
        let cleanup_unconfirmed = Arc::new(AtomicBool::new(false));
        let cleanup = cleanup_unconfirmed.clone();
        let task = tokio::spawn(async move {
            let work = run_job(
                service,
                invocation,
                target,
                secrets,
                stop.clone(),
                &state,
                &job_id,
                &cleanup,
            );
            tokio::pin!(work);
            let result = tokio::select! {
                biased;
                departure = join.departed() => {
                    stop.cancel();
                    // Never drop the task while it owns an external call. A
                    // committed leave may race the old media read's refusal.
                    let result = work.await;
                    match (departure, result) {
                        (Err(loss), Ok(())) => Err(loss),
                        (Ok(()), Err(error))
                            if !cleanup.load(Ordering::Acquire)
                                && matches!(error.code.as_str(), "forbidden" | "cancelled" | "assistant-native-ended") => Ok(()),
                        (_, result) => result,
                    }
                }
                result = &mut work => result,
            };
            let result = result.and_then(|()| {
                if cleanup.load(Ordering::Acquire) {
                    Err(problem_error("public-provider-unconfirmed"))
                } else {
                    Ok(())
                }
            });
            state.send_replace(AssistantVapiStatus::Stopped {
                problem: result.as_ref().err().map(|e| e.code.clone()),
            });
            result
        });
        jobs.insert(
            id,
            Job {
                conversation,
                session,
                acceptance,
                state: rx,
                task: Arc::new(tokio::sync::Mutex::new(Some(task))),
                cleanup_unconfirmed,
            },
        );
        drop(jobs);
        self.published.notify_waiters();
        Ok(())
    }
    async fn release_session(&self, cid: &str, sid: &str) -> Result<()> {
        // The Store has revoked every matching AssistantJoin. The same
        // jobs lock serializes this snapshot with the final join.claim().
        let jobs = {
            let jobs = self.jobs.lock().map_err(|_| Error::storage())?;
            if self.stop.is_cancelled() {
                return Err(problem_error("public-provider-unconfirmed"));
            }
            jobs.values()
                .filter(|j| j.conversation == cid && j.session == sid)
                .cloned()
                .collect::<Vec<_>>()
        };
        let mut uncertain = false;
        for job in jobs {
            uncertain |= job.join_cleanup().await.is_err();
        }
        if uncertain || self.stop.is_cancelled() {
            return Err(problem_error("public-provider-unconfirmed"));
        }
        Ok(())
    }
    fn cancel(&self) {
        self.stop.cancel();
    }
    async fn drain(&self) -> Result<()> {
        self.drain_for(Duration::from_secs(10)).await
    }
}

impl PublicVapiCoordinator {
    async fn drain_for(&self, timeout: Duration) -> Result<()> {
        self.stop.cancel();
        let _held = self.draining.lock().await;
        let mut jobs = std::mem::take(&mut *self.jobs.lock().map_err(|_| Error::storage())?);
        let deadline = tokio::time::Instant::now() + timeout;
        let mut failed = self.cleanup_unconfirmed.load(Ordering::Acquire);
        let mut problems = Vec::new();
        while let Some((id, job)) = jobs.pop_first() {
            match tokio::time::timeout_at(deadline, job.join_cleanup()).await {
                Ok(result) => {
                    let unconfirmed = result.is_err();
                    failed |= unconfirmed;
                    if unconfirmed {
                        // A later job can time out. Once this job leaves the
                        // map, its missing proof must survive every drain.
                        self.cleanup_unconfirmed.store(true, Ordering::Release);
                        if let Err(error) = result {
                            problems.push(error.code);
                        }
                    }
                }
                Err(_) => {
                    jobs.insert(id, job);
                    self.jobs.lock().map_err(|_| Error::storage())?.extend(jobs);
                    return Err(Error::new(
                        "timeout",
                        "Public assistant drain remains pending",
                    ));
                }
            }
        }
        if failed {
            return Err(Error::new(
                "public-provider-unconfirmed",
                &format!(
                    "Public assistant cleanup remains unconfirmed: {}",
                    problems.join(", ")
                ),
            ));
        }
        Ok(())
    }
}
fn key(cid: &str, sid: &str, identity: &str, epoch: u64) -> String {
    let bytes =
        serde_json::to_vec(&(cid, sid, identity, epoch)).expect("string tuple serialization");
    format!("public_ai_{}", hex::encode(Sha256::digest(bytes)))
}
async fn selection(
    service: &Arc<Service>,
    target: &PublicVapiTarget,
    credential: &str,
    connection: &str,
    stop: &CancellationToken,
) -> Result<AssistantContextRead> {
    let wait = connect_store::AuthorityWait::new(Duration::from_secs(5));
    let _cancel = wait.cancel_on_drop();
    let service = service.clone();
    let endpoint = target.provider_endpoint.clone();
    let routing = target.routing.clone();
    let reachability = target.reachability;
    let credential = credential.to_owned();
    let connection = connection.to_owned();
    tokio::select! {
        biased;
        _ = stop.cancelled() => Err(problem_error("cancelled")),
        selected = blocking(move || {
            service.routed_assistant_context_read(
                &credential,
                &connection,
                1,
                &endpoint,
                &routing,
                reachability,
                &wait,
            )
        }) => selected,
    }
}
async fn run_job(
    service: Arc<Service>,
    invocation: SessionInitialization,
    target: Arc<PublicVapiTarget>,
    secrets: ProviderSecrets,
    stop: CancellationToken,
    state: &watch::Sender<AssistantVapiStatus>,
    id: &str,
    cleanup: &AtomicBool,
) -> Result<()> {
    let connection = format!("{id}_conn");
    let scope = CommandScope {
        conversation_id: Some(invocation.request.conversation_id),
        session_id: Some(invocation.request.session_id),
        connection_id: Some(connection.clone()),
        operation_id: Some(format!("{id}_offer")),
        expected_revision: Some(0),
    };
    let offer = json!({"substrate":"quic","capabilities":{"audio_codecs":[{"name":"pcmu","params":{"sample_rate":8000,"channels":1}}],"max_streams_per_connection":8,"identity_assurance_offered":"identified"},"streams_offered":[{"id":format!("{id}_voice"),"kind":"audio","direction":"sendrecv","codec_preferences":["g.711-mu"]}]});
    let prepare = async {
        let client = CanonicalClient::open(target.native_peer.clone())
            .await
            .map_err(|_| {
                Error::new(
                    "public-native-peer-failed",
                    "Configured public assistant peer failed",
                )
            })?;
        client
            .prepare_public_native_audio(scope, offer)
            .await
            .map_err(|_| {
                Error::new(
                    "public-native-peer-failed",
                    "Configured public assistant audio failed",
                )
            })
    };
    let mut audio =
        tokio::select! {biased;_=stop.cancelled()=>return Ok(()),result=prepare=>result?};
    let prepared = async {
        let selected = selection(
            &service,
            &target,
            &invocation.credential_id,
            &connection,
            &stop,
        )
        .await?;
        let own = selected.target().connection.participant_id.clone();
        let subscriptions = selected
            .audience()
            .iter()
            .filter(|(_, pid, _)| pid != &own)
            .map(|(_, pid, _)| {
                serde_json::from_value(json!({"from_participant":pid,"kinds":["audio"]}))
                    .map_err(|_| Error::storage())
            })
            .collect::<Result<Vec<_>>>()?;
        drop(selected); // No media/context reader may cover a stream mutation.
        if !subscriptions.is_empty() {
            let revision = audio.stream_revision();
            audio
                .subscribe_audio(&format!("{id}_hear"), revision, subscriptions)
                .await
                .map_err(|_| {
                    Error::new(
                        "public-native-subscription-failed",
                        "Configured public assistant subscription failed",
                    )
                })?;
        }
        selection(
            &service,
            &target,
            &invocation.credential_id,
            &connection,
            &stop,
        )
        .await
    }
    .await;
    let selected = match prepared {
        Ok(s) => s,
        Err(e) => {
            audio.close();
            if audio.shutdown().await.is_err() {
                cleanup.store(true, Ordering::Release);
            }
            return Err(e);
        }
    };
    if stop.is_cancelled() {
        drop(selected);
        audio.close();
        if audio.shutdown().await.is_err() {
            cleanup.store(true, Ordering::Release);
        }
        return Ok(());
    }
    let mut job = match AssistantVapiContextSession::start_with_audio(
        service,
        format!("{id}_context"),
        selected,
        target.profile.clone(),
        secrets,
        audio,
    )
    .await
    {
        Ok(job) => job,
        Err(error) => {
            if error.code == "public-native-drain-unconfirmed" {
                cleanup.store(true, Ordering::Release);
            }
            return Err(error);
        }
    };
    let ready =
        tokio::select! {biased;_=stop.cancelled()=>None,result=job.context_ready()=>Some(result)};
    if let Some(ready) = ready {
        if let Err(error) = ready {
            let (_, confirmed) = job.finish().await;
            cleanup.store(!confirmed, Ordering::Release);
            return Err(error);
        }
        state.send_replace(AssistantVapiStatus::ContextReady);
        // watch::wait_for tests the current state before awaiting a change.
        // A stop preceding our first poll is therefore never lost.
        tokio::select! {
            biased;
            _ = stop.cancelled() => {}
            _ = job.status.wait_for(|s| matches!(s, AssistantVapiStatus::Stopped { .. })) => {}
        }
    }
    let (result, confirmed) = job.finish().await;
    cleanup.store(!confirmed, Ordering::Release);
    result
}

#[cfg(test)]
mod drain_tests {
    use super::*;

    #[tokio::test]
    async fn session_release_survives_a_cancelled_waiter_and_preserves_sibling_uncertainty() {
        let (release, blocker) = oneshot::channel::<()>();
        let waiting = tokio::spawn(async move { blocker.await.map_err(|_| Error::storage()) });
        let other = tokio::spawn(async move { Err(Error::storage()) });
        let mut jobs = BTreeMap::new();
        for (cid, task, missing) in [("room", waiting, false), ("other", other, true)] {
            jobs.insert(
                cid.to_string(),
                Job {
                    conversation: cid.into(),
                    session: "call".into(),
                    acceptance: cid.into(),
                    state: watch::channel(AssistantVapiStatus::Preparing).1,
                    task: Arc::new(tokio::sync::Mutex::new(Some(task))),
                    cleanup_unconfirmed: Arc::new(AtomicBool::new(missing)),
                },
            );
        }
        let host = PublicVapiCoordinator {
            service: Weak::new(),
            targets: Default::default(),
            secrets: Arc::new(|_| Err(Error::forbidden())),
            stop: CancellationToken::new(),
            jobs: Mutex::new(jobs),
            published: tokio::sync::Notify::new(),
            draining: tokio::sync::Mutex::new(()),
            cleanup_unconfirmed: AtomicBool::new(false),
            capacity: 2,
        };
        tokio::select! {
            biased;
            _ = host.release_session("room", "call") => panic!("unanswered cleanup reported release"),
            _ = std::future::ready(()) => {}
        }
        release.send(()).unwrap();
        for _ in 0..2 {
            host.release_session("room", "call").await.unwrap();
            assert_eq!(
                host.release_session("other", "call")
                    .await
                    .unwrap_err()
                    .code,
                "public-provider-unconfirmed"
            );
        }
        assert!(host.drain().await.is_err());
    }

    #[tokio::test]
    async fn an_unconfirmed_job_stays_unconfirmed_after_a_sibling_times_out() {
        let (finished, first_ready) = oneshot::channel();
        let (release, blocker) = oneshot::channel();
        let completed = tokio::spawn(async move {
            let _ = finished.send(());
            Ok(())
        });
        first_ready.await.unwrap();
        let pending = tokio::spawn(async move {
            blocker.await.map_err(|_| Error::storage())?;
            Ok(())
        });
        let mut jobs = BTreeMap::new();
        for (id, task, missing) in [("first", completed, true), ("next", pending, false)] {
            jobs.insert(
                id.to_owned(),
                Job {
                    conversation: "room".into(),
                    session: "call".into(),
                    acceptance: id.to_owned(),
                    state: watch::channel(AssistantVapiStatus::Preparing).1,
                    task: Arc::new(tokio::sync::Mutex::new(Some(task))),
                    cleanup_unconfirmed: Arc::new(AtomicBool::new(missing)),
                },
            );
        }
        let host = PublicVapiCoordinator {
            service: Weak::new(),
            targets: Default::default(),
            secrets: Arc::new(|_| Err(Error::forbidden())),
            stop: CancellationToken::new(),
            jobs: Mutex::new(jobs),
            published: tokio::sync::Notify::new(),
            draining: tokio::sync::Mutex::new(()),
            cleanup_unconfirmed: AtomicBool::new(false),
            capacity: 2,
        };
        assert_eq!(
            host.drain_for(Duration::from_millis(10))
                .await
                .unwrap_err()
                .code,
            "timeout"
        );
        assert_eq!(host.job_count(), 1);
        release.send(()).unwrap();
        assert_eq!(
            host.drain().await.unwrap_err().code,
            "public-provider-unconfirmed"
        );
        assert_eq!(host.job_count(), 0);
        assert_eq!(
            host.drain().await.unwrap_err().code,
            "public-provider-unconfirmed"
        );
    }
}
