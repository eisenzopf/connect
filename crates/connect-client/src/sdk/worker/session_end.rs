//! A completed signed command retires media on its own Client. Unsolicited
//! lifecycle hints and incomplete reply batches never enter this path.
use super::*;
use crate::canonical::Payload;
mod receipt;
pub(in crate::sdk) use receipt::{check, Receipt};

pub(in crate::sdk) struct Terminal<'a> {
    conversation: &'a ConversationId,
    session: &'a SessionId,
}

impl Terminal<'_> {
    fn retire(
        self,
        native: &std::sync::Mutex<NativeCache>,
        media: &media::Inbox,
        data: &data::Inbox,
        offers: &session_offers::Offers,
    ) -> Result<()> {
        let mut entries = native
            .lock()
            .map_err(|_| Error::local(ErrorKind::Protocol))?;
        offers.withdraw(self.conversation, self.session);
        for (id, entry) in entries.iter_mut() {
            if !entry.ended
                && &entry.conversation == self.conversation
                && &entry.session == self.session
            {
                retire_entry(media, id, entry)?;
            }
        }
        data.session_ended(self.conversation, self.session)
    }
}

impl Shared {
    pub(in crate::sdk) fn retire_session(&self, terminal: Terminal<'_>) -> Result<()> {
        terminal.retire(&self.native, &self.media, &self.data, &self.offers)
    }
}

impl InFlight {
    /// After a caller drops its waiter the worker still owns the original
    /// correlation until the batch closes or the authority expires.
    pub(super) fn finish(
        self,
        native: &std::sync::Mutex<NativeCache>,
        media: &media::Inbox,
        data: &data::Inbox,
        offers: &session_offers::Offers,
    ) {
        let batch = self.exchange.finish();
        let end = self.key.as_ref().filter(|k| {
            k.command == "session.end"
                && batch
                    .frames
                    .last()
                    .is_some_and(|f| matches!(f.payload(), Payload::Ack(_)))
        });
        let result = end.map_or(Ok(()), |key| {
            let issued = self
                .control
                .as_ref()
                .ok_or_else(|| Error::request(ErrorKind::Protocol, Some(key), true))?;
            let (_, terminal) = check(key, &batch, Some((&issued.0, issued.1)))?;
            if let Some(terminal) = terminal {
                terminal.retire(native, media, data, offers)?;
            }
            Ok(())
        });
        if let Some(reply) = self.reply {
            let _ = reply.send(result.map(|()| batch));
        }
    }
}
