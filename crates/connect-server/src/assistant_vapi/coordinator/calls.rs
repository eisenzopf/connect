//! One assistant in one Session, and the provider calls it makes there. The
//! provider remembers what it heard, so a call may only go on with people who
//! were in it. When somebody joins, a new call with a fresh selection follows
//! under the same acceptance and through the same native peer.
use super::*;
use stop_report::Step;

/// How often one call is tried again after a step of somebody else held its
/// Conversation. Every attempt waits for the end of that step first.
const HELD: u32 = 8;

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

/// Split the assistant's own group into those who have a connection now and
/// those who have none. Only names of the group go in, so a member of the
/// Session outside it is never listened to, whatever connections exist.
fn audible_now(group: Vec<String>, connected: impl Fn(&str) -> bool) -> (Vec<String>, Vec<String>) {
    group.into_iter().partition(|member| connected(member))
}

/// Count the quiet people who are on a phone this peer never listened to.
fn on_a_phone_unheard(quiet: &[String], listening: &[String], phones: &[String]) -> usize {
    quiet
        .iter()
        .filter(|member| phones.contains(member) && !listening.contains(member))
        .count()
}

#[cfg(test)]
mod audible_tests {
    use super::{audible_now, on_a_phone_unheard};

    #[test]
    fn only_a_phone_that_was_never_listened_to_is_reported() {
        let names = |names: &[&str]| names.iter().map(|n| n.to_string()).collect::<Vec<_>>();
        // "anna" is still connecting, "ben" moved before the assistant came,
        // "cleo" moved during its call, "outsider" is not in its group.
        let quiet = names(&["anna", "ben", "cleo"]);
        let phones = names(&["ben", "cleo", "outsider"]);
        assert_eq!(on_a_phone_unheard(&quiet, &names(&["cleo"]), &phones), 1);
        assert_eq!(on_a_phone_unheard(&quiet, &[], &[]), 0);
    }

    #[test]
    fn only_members_of_the_group_are_listened_to() {
        // "outsider" has a connection and is not in the assistant's group.
        let connected = ["outsider", "anna"];
        let group = vec!["anna".to_owned(), "ben".to_owned()];
        let (heard, quiet) = audible_now(group, |p| connected.contains(&p));
        assert_eq!(heard, ["anna"]);
        assert_eq!(quiet, ["ben"]);
    }

    #[test]
    fn a_group_nobody_of_which_is_connected_hears_nobody() {
        let connected = ["outsider"];
        let (heard, quiet) = audible_now(vec!["anna".to_owned()], |p| connected.contains(&p));
        assert!(heard.is_empty());
        assert_eq!(quiet, ["anna"]);
    }
}

/// The people of a call's group whom it cannot hear yet.
struct Quiet {
    participants: Vec<String>,
    sources: connect_store::SessionSources,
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
        // Whom this peer already listens to. Asking again for the same people
        // changes nothing and is answered as no change.
        let mut listening = Vec::new();
        for call in 1.. {
            // Taken before anything is checked, so that no change is missed.
            let group = match self.service.store.assistant_group(&self.session) {
                Ok(group) => group,
                Err(error) => return self.leave(audio, Err(error)).await,
            };
            // People who are still connecting hold the Conversation for
            // moments. Each further attempt follows the end of such a step.
            let mut held = 0;
            let (error, changed, ready) = loop {
                match self.call(audio, call, &mut listening).await {
                    End::Stopped(result) => return result,
                    End::Next {
                        audio: kept,
                        error,
                        changed,
                        ready,
                    } => {
                        audio = kept;
                        if error.code == ADMISSION_RELEASED {
                            if held < HELD && !self.stop.is_cancelled() {
                                held += 1;
                                continue;
                            }
                            let error = Error::new("authority-busy", &error.message);
                            self.failed(Step::Preparation, &error);
                            break (error, changed || !group.current(), ready);
                        }
                        break (error, changed || !ready && !group.current(), ready);
                    }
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

    /// Wait until a connection of this Session is published or ended. What is
    /// said meanwhile is thrown away.
    async fn sources_changed(
        &self,
        audio: &mut PublicNativeAudio,
        sources: &connect_store::SessionSources,
    ) -> Result<()> {
        loop {
            tokio::select! {
                biased;
                _ = self.stop.cancelled() => return Err(problem_error("cancelled")),
                _ = sources.changed() => return Ok(()),
                packet = audio.receive_pcmu() => match packet {
                    Ok(_) | Err(connect_client::ClientError::Timeout) => {}
                    Err(_) => return Err(problem_error("assistant-native-ended")),
                },
            }
        }
    }

    /// Listen to everybody who is present and can be heard, then select what
    /// they all may read. Somebody who accepted has no sound before their
    /// connection is published, so a subscription to them would be refused.
    /// With nobody to hear, wait for the first connection instead of asking
    /// again: its publication is the event. Whoever cannot be heard yet is
    /// returned, so that the call can make room for a new one when they can.
    async fn select(
        &self,
        audio: &mut PublicNativeAudio,
        call: u64,
        listening: &mut Vec<String>,
    ) -> Result<(AssistantContextRead, Option<Quiet>)> {
        let mut told = false;
        loop {
            let selected = self.selection().await?;
            let own = &selected.target().connection.participant_id;
            let others = selected
                .audience()
                .iter()
                .filter(|(_, participant, _)| participant != own)
                .map(|(_, participant, _)| participant.clone())
                .collect::<Vec<_>>();
            if others.is_empty() {
                return Ok((selected, None));
            }
            // Read before the subscription, so that no publication is missed.
            let sources = self
                .service
                .store
                .session_sources(&self.conversation, &self.session)?;
            let (heard, quiet) = audible_now(others, |p| sources.has(p));
            drop(selected); // No media/context reader may cover a stream mutation.
            if heard.is_empty() {
                if !std::mem::replace(&mut told, true) {
                    stop_report::waiting(&self.conversation, &self.session);
                }
                self.sources_changed(audio, &sources).await?;
                continue;
            }
            let quiet = (!quiet.is_empty()).then_some(Quiet {
                participants: quiet,
                sources,
            });
            let added = heard
                .into_iter()
                .filter(|participant| !listening.contains(participant))
                .collect::<Vec<_>>();
            if added.is_empty() {
                return Ok((self.selection().await?, quiet));
            }
            let subscriptions = added
                .iter()
                .map(|participant| {
                    serde_json::from_value(
                        json!({"from_participant":participant,"kinds":["audio"]}),
                    )
                    .map_err(|_| Error::storage())
                })
                .collect::<Result<Vec<_>>>()?;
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
            listening.extend(added);
            return Ok((self.selection().await?, quiet));
        }
    }

    /// How many of those without a connection of their own are in the call
    /// all the same, on a phone that a move put there. Somebody this peer
    /// listened to before they moved took its sound along to their phone. An
    /// unreadable answer claims nothing: only the report depends on it.
    fn unheard(&self, quiet: &[String], listening: &[String]) -> usize {
        self.service
            .participants_on_moved_telephones(&self.conversation, &self.session)
            .map_or(0, |phones| on_a_phone_unheard(quiet, listening, &phones))
    }

    /// Completes when somebody this call cannot hear has a connection.
    async fn audible(&self, quiet: Option<Quiet>) {
        let Some(Quiet {
            participants,
            mut sources,
        }) = quiet
        else {
            return std::future::pending().await;
        };
        loop {
            sources.changed().await;
            match self
                .service
                .store
                .session_sources(&self.conversation, &self.session)
            {
                Ok(next) if participants.iter().any(|p| next.has(p)) => return,
                Ok(next) => sources = next,
                // The Session is going. Its end stops this assistant.
                Err(_) => return std::future::pending().await,
            }
        }
    }

    /// One provider call, from its selection to its confirmed end.
    async fn call(
        &self,
        mut audio: PublicNativeAudio,
        call: u64,
        listening: &mut Vec<String>,
    ) -> End {
        let (selected, quiet) = match self.select(&mut audio, call, listening).await {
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
        let renew = CancellationToken::new();
        let started = AssistantVapiContextSession::start_owned(
            self.service.clone(),
            self.operation("context", call),
            selected,
            self.target.profile.clone(),
            self.secrets.clone(),
            Some(NativePeer::returning(
                audio,
                back,
                renew.clone(),
                self.stop.clone(),
            )),
        )
        .await;
        let mut ready = false;
        let result = match started {
            Err(error) => {
                if error.code == "public-native-drain-unconfirmed" {
                    self.cleanup.store(true, Ordering::Release);
                    self.failed(Step::Cleanup, &error);
                } else if error.code != ADMISSION_RELEASED {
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
                    let unheard = quiet
                        .as_ref()
                        .map_or(0, |quiet| self.unheard(&quiet.participants, listening));
                    self.state.send_replace(if unheard == 0 {
                        AssistantVapiStatus::ContextReady
                    } else {
                        stop_report::hears_partly(&self.conversation, &self.session, unheard);
                        AssistantVapiStatus::HearsPartly {
                            problem: stop_report::UNHEARD.into(),
                        }
                    });
                    // watch::wait_for tests the current state before awaiting a change.
                    // A stop preceding our first poll is therefore never lost.
                    let ended =
                        |s: &AssistantVapiStatus| matches!(s, AssistantVapiStatus::Stopped { .. });
                    let renewed = tokio::select! {
                        biased;
                        _ = self.stop.cancelled() => false,
                        _ = job.status.wait_for(ended) => false,
                        _ = self.audible(quiet) => true,
                    };
                    if renewed {
                        // The call ends itself, closes at the provider and
                        // gives the peer back for the next one.
                        renew.cancel();
                        tokio::select! {
                            biased;
                            _ = self.stop.cancelled() => {}
                            _ = job.status.wait_for(ended) => {}
                        }
                    }
                }
                let (result, confirmed) = job.finish().await;
                self.cleanup.store(!confirmed, Ordering::Release);
                match context {
                    Some(Err(error)) => {
                        self.failed(Step::ProviderContext, &error);
                        Err(error)
                    }
                    _ => result.inspect_err(|error| {
                        if error.code != RENEWED {
                            self.failed(Step::ProviderCall, error)
                        }
                    }),
                }
            }
        };
        match (result, kept.await) {
            (Err(error), Ok(Returned { audio, changed })) => End::Next {
                audio,
                // A renewed call is followed at once, like one for a new group.
                changed: changed || renew.is_cancelled(),
                error,
                ready,
            },
            (Ok(()), Ok(returned)) => End::Stopped(self.leave(returned.audio, Ok(())).await),
            (result, Err(_)) => End::Stopped(result),
        }
    }
}
