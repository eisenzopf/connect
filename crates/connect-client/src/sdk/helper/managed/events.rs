//! One SDK pending fact remains charged until its exact local acknowledgement.
use super::*;
use tokio::time::{timeout_at, Instant};
pub(super) struct Slot {
    pub(super) cid: ConversationId,
    pub(super) reader: tokio::sync::Mutex<Reader>,
    pub(super) stop: CancellationToken,
    /// The current parked wait. A cancel by reader ID ends just this wait.
    wait: std::sync::Mutex<Option<(u64, CancellationToken)>>,
    waits: std::sync::atomic::AtomicU64,
}

/// Clears the registered wait when that wait ends or its bridge is dropped.
pub(super) struct Parked<'a>(&'a Slot, u64, CancellationToken);
impl Parked<'_> {
    pub(super) fn cancelled(&self) -> tokio_util::sync::WaitForCancellationFuture<'_> {
        self.2.cancelled()
    }
}
impl Drop for Parked<'_> {
    fn drop(&mut self) {
        let mut wait = self.0.wait.lock().unwrap_or_else(|e| e.into_inner());
        if wait.as_ref().is_some_and(|(current, _)| *current == self.1) {
            wait.take();
        }
    }
}

pub(super) struct Reader {
    client: Client,
    cid: ConversationId,
    after: Option<Cursor>,
    baseline: Option<Cursor>,
    acknowledged: Option<EventAcknowledgement>,
    exposed: Option<EventAcknowledgement>,
    stream: EventStream,
    health: Arc<crate::sdk::events::Inbox>,
}

impl Slot {
    pub(super) fn new(client: &Client, cid: ConversationId, after: Option<Cursor>) -> Result<Self> {
        let stream = client
            .conversation_by_id(cid.clone())
            .events(after.clone(), RequestOptions::new(Duration::from_secs(60))?);
        Ok(Self {
            cid: cid.clone(),
            stop: CancellationToken::new(),
            wait: Default::default(),
            waits: Default::default(),
            reader: tokio::sync::Mutex::new(Reader {
                client: client.clone(),
                cid,
                after,
                baseline: None,
                acknowledged: None,
                exposed: None,
                health: stream.helper_inbox(),
                stream,
            }),
        })
    }

    /// Register before the wait begins, so a cancel sent at any later point
    /// reaches it. The slot's reader lock already admits one wait at a time.
    pub(super) fn park(&self) -> Parked<'_> {
        let token = self.stop.child_token();
        let id = self
            .waits
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        *self.wait.lock().unwrap_or_else(|e| e.into_inner()) = Some((id, token.clone()));
        Parked(self, id, token)
    }

    /// True when a parked wait existed and was cancelled.
    pub(super) fn cancel_wait(&self) -> bool {
        self.wait
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
            .inspect(|(_, token)| token.cancel())
            .is_some()
    }

    pub(super) async fn close(&self, until: Instant) -> Result<()> {
        self.stop.cancel();
        timeout_at(until, async {
            self.reader.lock().await.stream.close().await
        })
        .await
        .map_err(|_| failure(ErrorKind::CleanupIncomplete))?
    }
}

impl Reader {
    pub(super) async fn wait(
        &mut self,
        reader: &OperationId,
        cid: &ConversationId,
        after: Option<&Cursor>,
        ack: Option<EventAcknowledgement>,
        ready: bool,
        until: Instant,
    ) -> Result<Value> {
        if cid != &self.cid || after != self.after.as_ref() {
            return Err(failure(ErrorKind::Validation));
        }
        self.health.check()?;
        if let Some(ack) = ack {
            if self.acknowledged.as_ref() != Some(&ack) {
                if self.exposed.as_ref() != Some(&ack) {
                    return Err(failure(ErrorKind::Validation));
                }
                self.stream.helper_acknowledge(&ack.event_id, &ack.cursor)?;
                self.acknowledged = Some(ack);
                self.exposed = None;
            }
        }
        // The stream owns incomplete initialization and the unacknowledged
        // front. Dropping this IPC wait cannot advance either cursor.
        if self.baseline.is_none() {
            self.stream.helper_open().await?;
            self.baseline = Some(
                self.stream
                    .cursor()
                    .ok_or_else(|| failure(ErrorKind::Protocol))?,
            );
        }
        if ready {
            return Ok(self.reply(reader, None, false));
        }
        let Some(event) = self.stream.helper_peek(until).await? else {
            return Ok(self.reply(reader, None, true));
        };
        let remaining = until
            .saturating_duration_since(Instant::now())
            .min(Duration::from_secs(60));
        if remaining.is_zero() {
            return Err(failure(ErrorKind::Deadline));
        }
        self.client
            .reauthorize_journal(&self.cid, &event.cursor, RequestOptions::new(remaining)?)
            .await?;
        self.health.check()?;
        let value = event_json(&event)?;
        self.exposed = Some(EventAcknowledgement {
            event_id: event.event_id,
            cursor: event.cursor,
        });
        Ok(self.reply(reader, Some(value), false))
    }

    fn reply(&self, reader: &OperationId, event: Option<Value>, done: bool) -> Value {
        json!({"reader_id":reader,"conversation_id":self.cid,"ready":true,"cursor":self.baseline,"event":event,"done":done})
    }
}

fn event_json(event: &JournalEvent) -> Result<Value> {
    let value = json!({"eventId":event.event_id,"cursor":event.cursor,"conversationId":event.conversation_id,
        "sessionId":event.session_id,"connectionId":event.connection_id,"operationId":event.operation_id,
        "participantId":event.participant_id,"audience":event.audience.iter().map(|member|json!({"participantId":member.participant_id,"membershipEpoch":member.membership_epoch})).collect::<Vec<_>>(),
        "kind":event.kind,"revision":event.revision,"source":{"kind":event.source.kind,"correlationId":event.source.correlation_id},"observedAt":event.observed_at,"data":event.data});
    if serde_json::to_vec(&value)
        .map_err(|_| failure(ErrorKind::Protocol))?
        .len()
        > 2 * 1024 * 1024 - 1024
    {
        return Err(failure(ErrorKind::Protocol));
    }
    Ok(value)
}
