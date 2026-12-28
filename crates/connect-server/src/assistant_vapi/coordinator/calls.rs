//! One assistant in one Session, and the provider calls it makes there. The
//! provider remembers what it heard, so a call may only go on with people who
//! were in it. When somebody joins, a new call with a fresh selection follows
//! under the same acceptance and through the same native peer.
use super::*;
use stop_report::Step;

/// Longest wait for the metadata of one selection.
const SELECT: Duration = Duration::from_secs(5);

pub(super) struct Assistant {
    pub service: Arc<Service>,
    pub target: Arc<PublicVapiTarget>,
    pub secrets: ProviderSecrets,
    pub conversation: String,
    pub session: String,
    pub credential: String,
    /// The accepted appearance. Every operation ID below comes from it.
    pub id: String,
    pub stop: CancellationToken,
    pub state: watch::Sender<AssistantVapiStatus>,
    pub cleanup: Arc<AtomicBool>,
}

/// How one provider call ended.
enum End {
    /// The assistant is finished, with or without a problem.
    Stopped(Result<()>),
    /// The call is over and confirmed closed. Its native peer can go on.
    Next {
        audio: PublicNativeAudio,
        error: Error,
        /// People joined or left since the last check this call passed.
        changed: bool,
        /// The call had received its context.
        ready: bool,
    },
}

impl Assistant {
    fn connection(&self) -> String {
        format!("{}_conn", self.id)
    }

    /// The first operation of a kind keeps its plain name.
    fn operation(&self, kind: &str, call: u64) -> String {
        match call {
            1 => format!("{}_{kind}", self.id),
            _ => format!("{}_{kind}_{call}", self.id),
        }
    }

    /// Tell the operator at which step this assistant could not go on.
    fn failed(&self, step: Step, error: &Error) {
        // A stop that was asked for is no failure.
        if !self.stop.is_cancelled() {
            stop_report::step_failed(&self.conversation, &self.session, step, error);
        }
    }

    pub(super) async fn run(&self) -> Result<()> {
        let mut audio = tokio::select! {
            biased;
            _ = self.stop.cancelled() => return Ok(()),
            audio = self.join() => audio.inspect_err(|error| self.failed(Step::NativePeer, error))?,
        };
        for call in 1.. {
            // Taken before anything is checked, so that no change is missed.
            let group = match self.service.store.assistant_group(&self.session) {
                Ok(group) => group,
                Err(error) => return self.leave(audio, Err(error)).await,
            };
            let (error, changed, ready) = match self.call(audio, call).await {
                End::Stopped(result) => return result,
                End::Next {
                    audio: kept,
                    error,
                    changed,
                    ready,
                } => {
                    audio = kept;
                    (error, changed || !ready && !group.current(), ready)
                }
            };
            if self.stop.is_cancelled() {
                return self.leave(audio, Ok(())).await;
            }
            if !changed {
                if ready || call == 1 {
                    return self.leave(audio, Err(error)).await;
                }
                // The new call could not start. Stay in the Session, silent,
                // until the group changes again.
                stop_report::paused(&self.conversation, &self.session, &error.code);
                self.state.send_replace(AssistantVapiStatus::Paused {
                    problem: error.code,
                });
                if let Err(error) = self.changed(&mut audio, &group).await {
                    return self.leave(audio, Err(error)).await;
                }
                if self.stop.is_cancelled() {
                    return self.leave(audio, Ok(())).await;
                }
            }
            self.state.send_replace(AssistantVapiStatus::Preparing);
        }
        unreachable!("calls are counted without an end")
    }

    /// Open the native peer that every call of this assistant speaks through.
    async fn join(&self) -> Result<PublicNativeAudio> {
        let scope = CommandScope {
            conversation_id: Some(self.conversation.clone()),
            session_id: Some(self.session.clone()),
            connection_id: Some(self.connection()),
            operation_id: Some(self.operation("offer", 1)),
            expected_revision: Some(0),
        };
        let voice = format!("{}_voice", self.id);
        let offer = json!({"substrate":"quic","capabilities":{"audio_codecs":[{"name":"pcmu","params":{"sample_rate":8000,"channels":1}}],"max_streams_per_connection":8,"identity_assurance_offered":"identified"},"streams_offered":[{"id":voice,"kind":"audio","direction":"sendrecv","codec_preferences":["g.711-mu"]}]});
        let failed = |text| move |_| Error::new("public-native-peer-failed", text);
        let client = CanonicalClient::open(self.target.native_peer.clone())
            .await
            .map_err(failed("Configured public assistant peer failed"))?;
        client
            .prepare_public_native_audio(scope, offer)
            .await
            .map_err(failed("Configured public assistant audio failed"))
    }

    /// Close and drain the native peer when no call uses it.
    async fn leave(&self, audio: PublicNativeAudio, result: Result<()>) -> Result<()> {
        audio.close();
        if audio.shutdown().await.is_err() {
            self.cleanup.store(true, Ordering::Release);
        }
        result
    }

    /// Wait for another group. What is said meanwhile is thrown away.
    async fn changed(
        &self,
        audio: &mut PublicNativeAudio,
        group: &connect_store::AssistantGroup,
    ) -> Result<()> {
        loop {
            tokio::select! {
                biased;
                _ = self.stop.cancelled() => return Ok(()),
                _ = group.changed() => return Ok(()),
                packet = audio.receive_pcmu() => match packet {
                    Ok(_) | Err(connect_client::ClientError::Timeout) => {}
                    Err(_) => return Err(problem_error("assistant-native-ended")),
                },
            }
        }
    }

    async fn selection(&self) -> Result<AssistantContextRead> {
        let wait = connect_store::AuthorityWait::new(SELECT);
        let _cancel = wait.cancel_on_drop();
        let (service, target) = (self.service.clone(), self.target.clone());
        let (credential, connection) = (self.credential.clone(), self.connection());
        tokio::select! {
            biased;
            _ = self.stop.cancelled() => Err(problem_error("cancelled")),
            selected = blocking(move || {
                service.routed_assistant_context_read(
                    &credential,
                    &connection,
                    1,
                    &target.provider_endpoint,
                    &target.routing,
                    target.reachability,
                    &wait,
                )
            }) => selected,
        }
    }

    /// Listen to everybody who is present, then select what they all may read.
    async fn select(
        &self,
        audio: &mut PublicNativeAudio,
        call: u64,
    ) -> Result<AssistantContextRead> {
        let selected = self.selection().await?;
        let own = &selected.target().connection.participant_id;
        let subscriptions = selected
            .audience()
            .iter()
            .filter(|(_, participant, _)| participant != own)
            .map(|(_, participant, _)| {
                serde_json::from_value(json!({"from_participant":participant,"kinds":["audio"]}))
                    .map_err(|_| Error::storage())
            })
            .collect::<Result<Vec<_>>>()?;
        if subscriptions.is_empty() {
            return Ok(selected);
        }
        drop(selected); // No media/context reader may cover a stream mutation.
        let revision = audio.stream_revision();
        audio
            .subscribe_audio(&self.operation("hear", call), revision, subscriptions)
            .await
            .map_err(|_| {
                Error::new(
                    "public-native-subscription-failed",
                    "Configured public assistant subscription failed",
                )
            })?;
        self.selection().await
    }

    /// One provider call, from its selection to its confirmed end.
    async fn call(&self, mut audio: PublicNativeAudio, call: u64) -> End {
        let selected = match self.select(&mut audio, call).await {
            Ok(selected) => selected,
            // A failed subscription has closed the peer.
            Err(error) if error.code == "public-native-subscription-failed" => {
                self.failed(Step::Selection, &error);
                return End::Stopped(self.leave(audio, Err(error)).await);
            }
            Err(error) => {
                self.failed(Step::Selection, &error);
                return End::Next {
                    audio,
                    error,
                    changed: false,
                    ready: false,
                };
            }
        };
        if self.stop.is_cancelled() {
            drop(selected);
            return End::Stopped(self.leave(audio, Ok(())).await);
        }
        let (back, kept) = oneshot::channel();
        let started = AssistantVapiContextSession::start_owned(
            self.service.clone(),
            self.operation("context", call),
            selected,
            self.target.profile.clone(),
            self.secrets.clone(),
            Some(NativePeer::returning(audio, back)),
        )
        .await;
        let mut ready = false;
        let result = match started {
            Err(error) => {
                if error.code == "public-native-drain-unconfirmed" {
                    self.cleanup.store(true, Ordering::Release);
                    self.failed(Step::Cleanup, &error);
                } else {
                    self.failed(Step::Preparation, &error);
                }
                Err(error)
            }
            Ok(mut job) => {
                let context = tokio::select! {
                    biased;
                    _ = self.stop.cancelled() => None,
                    result = job.context_ready() => Some(result),
                };
                if let Some(Ok(())) = context {
                    ready = true;
                    self.state.send_replace(AssistantVapiStatus::ContextReady);
                    // watch::wait_for tests the current state before awaiting a change.
                    // A stop preceding our first poll is therefore never lost.
                    tokio::select! {
                        biased;
                        _ = self.stop.cancelled() => {}
                        _ = job.status.wait_for(|s| matches!(s, AssistantVapiStatus::Stopped { .. })) => {}
                    }
                }
                let (result, confirmed) = job.finish().await;
                self.cleanup.store(!confirmed, Ordering::Release);
                match context {
                    Some(Err(error)) => {
                        self.failed(Step::ProviderContext, &error);
                        Err(error)
                    }
                    _ => result.inspect_err(|error| self.failed(Step::ProviderCall, error)),
                }
            }
        };
        match (result, kept.await) {
            (Err(error), Ok(Returned { audio, changed })) => End::Next {
                audio,
                error,
                changed,
                ready,
            },
            (Ok(()), Ok(returned)) => End::Stopped(self.leave(returned.audio, Ok(())).await),
            (result, Err(_)) => End::Stopped(result),
        }
    }
}
