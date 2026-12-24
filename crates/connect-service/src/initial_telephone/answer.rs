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
    /// A private call is accepted in the same write. A public one still needs
    /// a Session command, which may have to wait for others.
    pub(super) accepted: Option<InitialTelephoneAnswerRecorded>,
    /// The codec of the recorded answer, as the route will name it.
    pub(super) codec: String,
}

/// Owned by the job of one dial for as long as that dial can be answered. It
/// does not stop with a cancel: an answer may cross it.
pub(super) struct Recorder {
    task: tokio::task::JoinHandle<()>,
    outcome: watch::Receiver<Option<Result<Stored>>>,
    over: CancellationToken,
}

impl Recorder {
    /// Take the hold before the INVITE leaves.
    pub(super) fn start(
        store: &Arc<Store>,
        hold: SipInitialAnswerHold,
        signal: Arc<InitialTelephoneSignaling>,
        withhold: bool,
    ) -> Self {
        let (sender, outcome) = watch::channel(None);
        let over = CancellationToken::new();
        let (store, ended) = (store.clone(), over.clone());
        let task = tokio::spawn(async move {
            let codec = tokio::select! { biased;
                codec = hold.answered() => codec,
                _ = ended.cancelled() => return,
            };
            let stored = if withhold {
                Err(Error::new(
                    "forbidden",
                    "The telephone check withholds every ACK",
                ))
            } else {
                record(&store, signal, codec).await.and_then(|stored| {
                    // Too late: the call counts as answered and gets no ACK.
                    hold.release()
                        .then_some(stored)
                        .ok_or_else(Error::forbidden)
                })
            };
            if let Err(error) = &stored {
                tracing::warn!(code=%error.code, "An answered telephone call was not acknowledged");
            }
            sender.send_replace(Some(stored));
        });
        Self {
            task,
            outcome,
            over,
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

    /// The call is over. An answer that is being recorded is still recorded.
    pub(super) async fn finish(self) {
        self.over.cancel();
        let _ = self.task.await;
    }
}

async fn record(
    store: &Arc<Store>,
    signal: Arc<InitialTelephoneSignaling>,
    codec: Option<String>,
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
                store
                    .record_private_initial_telephone_answer(&capture)
                    .map(Some)
            } else {
                store
                    .observe_initial_telephone_answer(&capture)
                    .map(|()| None)
            }
        },
    )
    .await?;
    Ok(Stored { accepted, codec })
}
