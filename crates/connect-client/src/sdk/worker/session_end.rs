//! A completed signed command retires media on its own Client. Unsolicited
//! lifecycle hints and incomplete reply batches never enter this path.
use super::*;
use crate::canonical::Payload;
use connect_protocol::Outcome;

pub(in crate::sdk) struct Terminal<'a> {
    conversation: &'a ConversationId,
    session: &'a SessionId,
}

impl<'a> Terminal<'a> {
    /// Exchange has already authenticated all frames and checked reply,
    /// Conversation, Session, Connection, and operation envelope scopes.
    fn checked(
        key: &'a OperationKey,
        batch: &ReplyBatch,
        issued: Option<&(Value, u64)>,
    ) -> Result<Self> {
        let bad = || Error::request(ErrorKind::Protocol, Some(key), issued.is_some());
        let [reply, ack] = batch.frames.as_slice() else {
            return Err(bad());
        };
        let (Payload::OperationUpdated(update), Payload::Ack(_)) = (reply.payload(), ack.payload())
        else {
            return Err(bad());
        };
        if key.command != "session.end"
            || key.scope.connection_id.is_some()
            || update.operation_id.as_str() != key.operation_id.as_str()
            || update
                .command_type
                .as_ref()
                .is_some_and(|v| *v != key.command)
            || update.revision > 9_007_199_254_740_991
            || update.problem.is_some()
            || update.state != rvoip_uctp::v2::payloads::OperationState::Completed
        {
            return Err(bad());
        }
        let conversation = key.scope.conversation_id.as_ref().ok_or_else(bad)?;
        let session = key.scope.session_id.as_ref().ok_or_else(bad)?;
        let Some(result) = &update.result else {
            return Err(bad());
        };
        let Outcome::SessionControl(control) =
            serde_json::from_value(result.clone()).map_err(|_| bad())?
        else {
            return Err(bad());
        };
        let expected = match issued {
            Some((input, original)) => {
                if update.expected_revision.is_some_and(|v| v != *original)
                    || input["reason"].as_str() != control.session.ended_reason.as_deref()
                {
                    return Err(bad());
                }
                *original
            }
            None => {
                if update.record_id.is_none() || update.command_type.is_none() {
                    return Err(bad());
                }
                update.expected_revision.ok_or_else(bad)?
            }
        };
        let view = SessionSnapshot::try_from(control.session).map_err(|_| bad())?;
        if control.action != key.command
            || control.operation_id != key.operation_id.as_str()
            || control.codec_reconciliation.is_some()
            || &view.conversation_id != conversation
            || &view.id != session
            || view.state != "ended"
            || view.ended_reason.is_none()
            || expected.checked_add(1) != Some(view.topology_revision.get())
        {
            return Err(bad());
        }
        Ok(Self {
            conversation,
            session,
        })
    }

    pub(in crate::sdk) fn recovered(key: &'a OperationKey, batch: &ReplyBatch) -> Result<Self> {
        Self::checked(key, batch, None)
    }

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
            Terminal::checked(key, &batch, Some(issued))?.retire(native, media, data, offers)
        });
        if let Some(reply) = self.reply {
            let _ = reply.send(result.map(|()| batch));
        }
    }
}
