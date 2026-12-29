//! The person whom a consultation asks for answers it from their own device.
//!
//! The Session's chart decides how long that is possible: it opens with
//! `consult.reserved` and closes with the first row that leaves `preparing`.
//! Here is only what the server needs to go on afterwards. It is live state. A
//! restart loses it, and the original with it.
use super::*;
use crate::canonical_native::{offer_deadline, proof, workers::Registration};
use connect_session_runtime::{Command, SessionConsultation as At};
use rvoip_uctp::v2::auth_dispatch::AuthorizedEnvelope;

/// How long an answer may wait for a Store that is in use.
const CLAIM_WAIT: Duration = Duration::from_secs(2);

/// What the agent asked for. It names their credential and grants nothing.
#[derive(Clone)]
pub(crate) struct Invitation {
    credential: String,
    command: TransitionCommand,
    record: String,
}

/// Test only: something else uses the Store while the next answer takes its
/// place.
#[cfg(feature = "test-support")]
#[derive(Default)]
pub(crate) struct BusyAnswer(std::sync::Mutex<Option<Duration>>);
#[cfg(feature = "test-support")]
impl BusyAnswer {
    pub(crate) fn arm(&self, hold: Duration) {
        *self.0.lock().unwrap() = Some(hold);
    }
    pub(crate) fn armed(&self) -> bool {
        self.0.lock().unwrap().is_some()
    }
    fn occupy(&self, store: &Arc<connect_store::Store>) {
        let Some(hold) = self.0.lock().unwrap().take() else {
            return;
        };
        let store = store.clone();
        let (held, holding) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let hold = || {
                held.send(()).unwrap();
                std::thread::sleep(hold);
            };
            store.occupied_for_test(hold).unwrap();
        });
        holding.recv().unwrap();
    }
}

/// The rows that lead to the open invitation. Every other one closes it.
pub(super) fn keeps_open(effects: &[Command]) -> bool {
    effects.iter().any(|effect| {
        matches!(
            effect,
            Command::AdapterPreparePrivateLeg | Command::JournalReserveConsultation
        )
    })
}

impl Runtime {
    pub(crate) fn open_invitation(
        self: &Arc<Self>,
        credential: &str,
        command: &TransitionCommand,
        record: &str,
    ) {
        let invitation = Invitation {
            credential: credential.into(),
            command: command.clone(),
            record: record.into(),
        };
        let mut open = self
            .private_invitations
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        // Admission can race the end of the Session. Hold the same lock as
        // the close, so either the fence gets this invitation or we see the
        // end here. A preparation that already switched has its own custody.
        if self.awaits_consultant(&command.session_id, record) {
            open.insert(record.into(), invitation);
            return;
        }
        drop(open);
        if self.session_owner.get().is_some_and(|owner| {
            self.consultation_session(&command.session_id)
                .ok()
                .and_then(|key| owner.resolve(&key).ok())
                .and_then(|slot| {
                    owner
                        .read(slot, connect_session_runtime::Session::fenced_for_end)
                        .ok()
                })
                .unwrap_or(false)
        }) {
            self.end_unanswered(&invitation, "private-leg-ended");
        }
    }

    pub(super) fn close_invitation(&self, record: &str) -> Option<Invitation> {
        self.private_invitations
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(record)
    }

    fn awaits_consultant(&self, session: &str, record: &str) -> bool {
        self.live_consultation(session, record) == Some(At::Preparing)
    }

    /// The credential of the agent, if `person` may answer this consultation
    /// now. The server calls a person with a configured phone itself.
    pub(super) fn invitation_for(
        &self,
        session: &str,
        record: &str,
        person: &str,
    ) -> Option<String> {
        let called = self
            .initial_telephone_host
            .get()
            .and_then(crate::back_reference::BackRef::upgrade)
            .is_some_and(|host| host.calls(person));
        if called || !self.awaits_consultant(session, record) {
            return None;
        }
        let open = self.private_invitations.lock().ok()?;
        let invitation = open.get(record)?;
        (invitation.command.session_id == session).then(|| invitation.credential.clone())
    }

    /// Take the one place. This offer has passed every other check.
    pub(crate) async fn answer_consultation(
        &self,
        a: &Arc<AuthorizedEnvelope>,
        registration: Option<&Registration>,
    ) -> Result<()> {
        let registration = registration.ok_or_else(Error::forbidden)?;
        let Some(record) = self.claim_consultation(a).await? else {
            return Ok(());
        };
        // Without it the original ended in the meantime.
        let invitation = self
            .private_invitations
            .lock()
            .map_err(|_| Error::storage())?
            .get(&record)
            .cloned()
            .ok_or_else(Error::forbidden)?;
        registration.answer(invitation);
        Ok(())
    }

    /// Something else may use the Store at this moment. Each attempt only tries
    /// and takes nothing when it is refused. The next one follows the release
    /// that the refusal named. The offer holds its readers meanwhile, so this
    /// lasts for a moment only. The same offer can be sent again after it.
    async fn claim_consultation(&self, a: &Arc<AuthorizedEnvelope>) -> Result<Option<String>> {
        use crate::canonical_webrtc::recovery;
        let invocation = a.invocation_cancellation();
        let stops = [&self.stop, &invocation];
        let started = tokio::time::Instant::now();
        let until = offer_deadline(proof(a)?.expires_at(), started, chrono::Utc::now())?
            .min(started + CLAIM_WAIT);
        #[cfg(feature = "test-support")]
        self.busy_answer.occupy(&self.media.store);
        loop {
            let (store, offer) = (self.media.store.clone(), a.clone());
            let (claimed, mut wake) = self
                .owned_store_call(move || {
                    let proof = proof(&offer)?;
                    Ok(recovery::recorded(|| {
                        store.answer_private_consultation(proof)
                    }))
                })
                .await?;
            match claimed {
                Err(error) if error.code == "authority-busy" && wake.blocked() => {
                    if !recovery::park(&mut wake, &stops, Some(until)).await {
                        return Err(error);
                    }
                }
                claimed => return claimed,
            }
        }
    }

    /// The muted leg is ready. The worker reads the rights of both people again.
    pub(crate) fn switch_to_consultant(self: &Arc<Self>, answered: &Invitation) {
        let Invitation {
            credential,
            command,
            record,
        } = answered.clone();
        self.queue_consultation(credential, command, record);
    }

    /// The device failed, or went before the call was switched to it. There is
    /// no second answer to one consultation: it ends, everybody hears the call
    /// as before, and the agent can ask again. A consultation that may have
    /// been switched keeps its own ending.
    pub(crate) fn end_unanswered(self: &Arc<Self>, answered: &Invitation, code: &'static str) {
        let (runtime, answered) = (self.clone(), answered.clone());
        let Ok(mut work) = self.work.lock() else {
            return;
        };
        work.spawn(async move {
            let ended = retry_metadata(&runtime.media.store, &runtime.stop, || {
                let (store, original) = (runtime.media.store.clone(), answered.clone());
                store_call(move || {
                    store.fail_native_consultation_preflight(
                        &original.record,
                        &original.command,
                        code,
                    )
                })
            })
            .await;
            if let Err(error) = ended {
                tracing::warn!(target: "connect_service::canonical_consultation",
                    original = %answered.record, code = %error.code,
                    "The end of an unanswered consultation is not recorded yet");
            }
        });
    }
}
