//! The activated RTC observation and current proof must bind one writer:
//! the original Session reservation.
use super::*;

impl Ready {
    pub(super) async fn commit(
        &self,
        invocation: &RtcInvocation,
        lease: &OfferAttempt,
        transport: Option<&OfferTransport>,
    ) -> Result<()> {
        let (OfferAttempt::Session(operation), Some(offer)) = (lease, transport) else {
            return Err(Error::forbidden());
        };
        invocation.check(&self.runtime.media).map_err(denied)?;
        #[cfg(feature = "test-support")]
        self.runtime.held_start.hold(self);
        // Somebody else joining holds the Session at this moment. Read
        // again when they let go of it; a refusal for that would end this
        // person's connection.
        // The connection can end while this waits.
        let codecs = tokio::select! { biased;
            _ = invocation.cancel.cancelled() => return Err(Error::forbidden()),
            read = crate::canonical_webrtc::recovery::metadata(
                invocation.deadline,
                || self.bindings(),
            ) => read?,
        };
        offer.ready(&self.runtime, &self.controller, &self.expected)?;
        invocation.check(&self.runtime.media).map_err(denied)?;
        operation
            .ready(&self.runtime, &self.expected, &codecs)
            .await?;
        Ok(())
    }
}

/// Test only: another holder keeps the Core Session of one conversation
/// while the next browser start in it takes its last reading.
#[cfg(feature = "test-support")]
#[derive(Default)]
pub(crate) struct HeldStart(std::sync::Mutex<Option<(String, std::time::Duration)>>);
#[cfg(feature = "test-support")]
impl HeldStart {
    pub(crate) fn arm(&self, conversation: &str, hold: std::time::Duration) {
        *self.0.lock().unwrap() = Some((conversation.into(), hold));
    }
    pub(crate) fn armed(&self) -> bool {
        self.0.lock().unwrap().is_some()
    }
    fn hold(&self, ready: &Ready) {
        let mut armed = self.0.lock().unwrap();
        if armed
            .as_ref()
            .is_none_or(|(conversation, _)| *conversation != ready.expected.conversation_id)
        {
            return;
        }
        let (_, hold) = armed.take().unwrap();
        let session = SessionId::from_string(ready.expected.session_id.clone());
        let session = ready.runtime.core.session(&session).unwrap();
        let (held, holding) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let _session = session.write().unwrap();
            held.send(()).unwrap();
            std::thread::sleep(hold);
        });
        holding.recv().unwrap();
    }
}
