//! Record that a phone answered before the SIP library acknowledges it.
//!
//! An acknowledged call without a recorded answer would look unanswered after a
//! crash, while the carrier still has it connected. So the library holds back
//! every ACK of a dial. This records the answer first and then lets it go on.
//! Without a record it never does, and the library ends the call unacknowledged.
use super::until_stored;
use connect_protocol::{Error, Result};
use connect_store::{InitialTelephoneAnswerRecorded, InitialTelephoneSignaling, Store};
use rvoip_sip::SipInitialAnswerHold;
use std::{sync::Arc, time::Duration};
use tokio::{sync::watch, time::Instant};
use tokio_util::sync::CancellationToken;

/// The far end repeats its answer for 64*T1, and the library then ends the call
/// without an ACK. A later record allows nothing any more.
const ANSWER_LIFETIME: Duration = Duration::from_secs(32);
/// Recorded in place of a codec when the answer selects no usable one.
const NO_CODEC: &str = "none";

#[derive(Clone)]
pub(super) struct Stored {
    /// Whether the call was accepted as well. A public call needs a Session
    /// command for that, which runs after the ACK was allowed.
    pub(super) accepted: InitialTelephoneAnswerRecorded,
    /// The codec of the recorded answer, as the route will name it.
    pub(super) codec: String,
}

/// Owned by the job of one dial for as long as that dial can be answered. It
/// does not stop with a cancel: an answer may cross it.
pub(super) struct Recorder {
    task: tokio::task::JoinHandle<()>,
    outcome: watch::Receiver<Option<Result<Stored>>>,
    /// Set once the hold was told that the journal has the answer.
    allowed: watch::Receiver<bool>,
    over: CancellationToken,
    ack: Arc<Ack>,
}

/// The first release decides. The store can report the answer more than once.
struct Ack {
    hold: SipInitialAnswerHold,
    sent: std::sync::OnceLock<bool>,
    allowed: watch::Sender<bool>,
}

impl Ack {
    /// False when the record came too late: the call then gets no ACK.
    fn allow(&self) -> bool {
        let sent = *self.sent.get_or_init(|| self.hold.release());
        self.allowed.send_replace(true);
        sent
    }
}

impl Recorder {
    /// Take the hold before the INVITE leaves.
    pub(super) fn start(
        store: &Arc<Store>,
        hold: SipInitialAnswerHold,
        signal: Arc<InitialTelephoneSignaling>,
        withhold: bool,
        ending: CancellationToken,
    ) -> Self {
        let (sender, outcome) = watch::channel(None);
        let (allowed, was_allowed) = watch::channel(false);
        let over = CancellationToken::new();
        let (store, ended) = (store.clone(), over.clone());
        let ack = Arc::new(Ack {
            hold,
            sent: Default::default(),
            allowed,
        });
        let kept = ack.clone();
        let task = tokio::spawn(async move {
            let codec = tokio::select! { biased;
                codec = ack.hold.answered() => codec,
                _ = ended.cancelled() => return,
            };
            let stored = if withhold {
                Err(Error::new(
                    "forbidden",
                    "The telephone check withholds every ACK",
                ))
            } else {
                record(&store, signal, codec, ack.clone(), ending)
                    .await
                    // Too late: the call counts as answered and gets no ACK.
                    .and_then(|stored| ack.allow().then_some(stored).ok_or_else(Error::forbidden))
            };
            if let Err(error) = &stored {
                tracing::warn!(code=%error.code, "An answered telephone call was not acknowledged");
            }
            sender.send_replace(Some(stored));
        });
        Self {
            task,
            outcome,
            allowed: was_allowed,
            over,
            ack: kept,
        }
    }

    /// The recorded answer of this dial. The library may acknowledge it now.
    pub(super) async fn stored(
        &self,
        deadline: Instant,
        cancel: &CancellationToken,
    ) -> Result<Stored> {
        let mut outcome = self.outcome.clone();
        tokio::select! { biased;
            _ = cancel.cancelled() => Err(Error::forbidden()),
            _ = tokio::time::sleep_until(deadline) => Err(Error::forbidden()),
            stored = outcome.wait_for(Option::is_some) => stored
                .map_err(|_| Error::forbidden())?
                .clone()
                .ok_or_else(Error::forbidden)?,
        }
    }

    /// The call is over. An answer that is being recorded is still recorded,
    /// and this waits for that. It does not wait for the Session to accept the
    /// call: an ending Session answers only after the call is over.
    ///
    /// Returns the SIP status with which the phone's side refused the dial, if
    /// that reply has arrived. The hold ends here, as it did with its task.
    pub(super) async fn finish(mut self) -> Option<u16> {
        self.over.cancel();
        tokio::select! { biased;
            _ = &mut self.task => {}
            _ = self.allowed.wait_for(|allowed| *allowed) => {}
        }
        self.ack.hold.refused()
    }
}

async fn record(
    store: &Arc<Store>,
    signal: Arc<InitialTelephoneSignaling>,
    codec: Option<String>,
    ack: Arc<Ack>,
    ending: CancellationToken,
) -> Result<Stored> {
    let codec = codec.unwrap_or_else(|| NO_CODEC.to_owned());
    let private = signal.origin().source().is_private_candidate();
    let capture = signal.capture_answer(signal.sip_call_id(), &codec)?;
    let never = CancellationToken::new();
    let accepted = until_stored(
        store,
        [&never, &never],
        Instant::now() + ANSWER_LIFETIME,
        move |store| {
            if private {
                store.record_private_initial_telephone_answer(&capture)
            } else {
                // One pass, as before the ACK was held back. The ACK goes out
                // when the answer is stored and does not wait for the Session.
                // A call that this server is already ending is not offered
                // to the Session: the command that ends the Session waits
                // for this call, and the acceptance would wait behind it.
                store.record_initial_telephone_answer_then(&capture, &|| {
                    ack.allow();
                    !ending.is_cancelled()
                })
            }
        },
    )
    .await?;
    Ok(Stored { accepted, codec })
}
