//! Live event sources share the one signed reader and explicit control capacity.
mod wake;
use super::super::events as api;
use super::*;
use crate::canonical::{exchange::Exchange, Envelope, Scope};
use std::collections::VecDeque;
use tokio::time::Instant;
pub(super) use wake::PendingSlot;
const LEASE_SECONDS: u64 = 10;
const SOURCE_LIMIT: usize = 8;
const RETIRED_LIMIT: usize = 64;
struct Source {
    inbox: Arc<api::Inbox>,
    detached: std::pin::Pin<Box<tokio_util::sync::WaitForCancellationFutureOwned>>,
    exchange: Exchange,
    cursor: Cursor,
    deadline: Instant,
    renew: Instant,
    startup: Option<oneshot::Sender<Result<ReplyBatch>>>,
    slot: Option<OwnedSemaphorePermit>,
    retried_busy: bool,
}
impl Source {
    fn renew_at(&self) -> Option<Instant> {
        (self.slot.is_none() && self.exchange.is_empty()).then_some(self.renew)
    }
}
#[derive(Default)]
pub(super) struct Driver {
    sources: Vec<Source>,
    retired: VecDeque<(String, Instant)>,
}
fn error(kind: ErrorKind) -> Error {
    Error::request(kind, None, false)
}
struct Page {
    events: Vec<api::Parsed>,
    cursor: Cursor,
    deadline: Instant,
    renew: Instant,
}
fn page(batch: &ReplyBatch, inbox: &api::Inbox) -> Result<Page> {
    super::super::check_batch(batch, None)?;
    let mut events = Vec::new();
    for frame in &batch.frames[..batch.frames.len().saturating_sub(1)] {
        match frame.kind() {
            "conversation.event" => events.push(api::parse(frame, &inbox.cid)?),
            "conversation.snapshot" => return Err(error(ErrorKind::ResyncRequired)),
            "session.started"
            | "session.ended"
            | "session.participant.joined"
            | "session.participant.left"
            | "conversation.closed"
            | "recording.vcon-ready"
            | "message.read"
            | "message.delivered" => (),
            _ => return Err(error(ErrorKind::Protocol)),
        }
    }
    if events.len() > 32 {
        return Err(error(ErrorKind::Protocol));
    }
    let details = batch
        .ack()
        .map_err(|e| Error::transport(e, None))?
        .details
        .as_ref()
        .ok_or_else(|| error(ErrorKind::Protocol))?;
    if details["resync_required"] == true || details["live"] == false {
        return Err(error(ErrorKind::ResyncRequired));
    }
    if details["resync_required"] != false
        || details["live"] != true
        || details["has_more"].as_bool().is_none()
    {
        return Err(error(ErrorKind::Protocol));
    }
    let cursor: Cursor = serde_json::from_value(details["cursor"].clone())
        .map_err(|_| error(ErrorKind::Protocol))?;
    let lease = details["lease"]
        .as_str()
        .filter(|s| !s.is_empty() && s.len() <= 2048 && s.bytes().all(|b| b.is_ascii_graphic()))
        .ok_or_else(|| error(ErrorKind::Protocol))?;
    let _ = lease;
    let expires = details["expires_at"]
        .as_i64()
        .ok_or_else(|| error(ErrorKind::Protocol))?;
    let remaining = (chrono::DateTime::from_timestamp(expires, 0)
        .ok_or_else(|| error(ErrorKind::Protocol))?
        - chrono::Utc::now())
    .to_std()
    .map_err(|_| error(ErrorKind::ResyncRequired))?;
    if remaining > Duration::from_secs(LEASE_SECONDS + 1) {
        return Err(error(ErrorKind::Protocol));
    }
    let deadline = Instant::now() + remaining;
    let renew = deadline - Duration::from_millis(500).min(remaining);
    Ok(Page {
        events,
        cursor,
        deadline,
        renew,
    })
}
fn payload(cursor: &Cursor) -> Value {
    serde_json::json!({"after":cursor.as_str(),"live":true,"limit":32,"lease_seconds":LEASE_SECONDS})
}
impl Driver {
    fn retire(&mut self, source: Source, failure: Option<Error>) {
        if let Some(failure) = &failure {
            source.inbox.fail(failure.clone());
        }
        if let Some(startup) = source.startup {
            let _ = startup.send(Err(failure.unwrap_or_else(|| error(ErrorKind::Cancelled))));
        }
        self.retired.push_back((
            source.exchange.id.clone(),
            Instant::now() + Duration::from_secs(LEASE_SECONDS + 2),
        ));
    }
    pub(super) fn can_start(&mut self, inbox: &api::Inbox) -> Result<()> {
        self.prune();
        if !inbox.active() {
            return Err(error(ErrorKind::Cancelled));
        }
        if self.sources.iter().any(|s| s.inbox.cid == inbox.cid) {
            return Err(error(ErrorKind::Conflict));
        }
        if self.sources.len() >= SOURCE_LIMIT
            || self.retired.len() + self.sources.len() >= RETIRED_LIMIT
        {
            return Err(error(ErrorKind::Configuration));
        }
        if inbox.cursor().is_none() {
            return Err(error(ErrorKind::Protocol));
        }
        Ok(())
    }
    fn prune(&mut self) {
        self.retired.retain(|(_, end)| *end > Instant::now());
        for index in (0..self.sources.len()).rev() {
            if !self.sources[index].inbox.active() {
                let source = self.sources.remove(index);
                let failure = source
                    .inbox
                    .signal
                    .is_cancelled()
                    .then(|| error(ErrorKind::Cancelled));
                self.retire(source, failure);
            }
        }
    }
    pub(super) fn start(
        &mut self,
        exchange: Exchange,
        inbox: Arc<api::Inbox>,
        startup: oneshot::Sender<Result<ReplyBatch>>,
        slot: OwnedSemaphorePermit,
    ) {
        let cursor = inbox.cursor().expect("validated subscription cursor");
        let deadline = exchange.deadline;
        self.sources.push(Source {
            detached: Box::pin(inbox.detached()),
            inbox,
            exchange,
            cursor,
            deadline,
            renew: deadline,
            startup: Some(startup),
            slot: Some(slot),
            retried_busy: false,
        });
    }
    fn expire(&mut self, index: usize) {
        let source = self.sources.remove(index);
        let kind = if source.startup.is_some() {
            ErrorKind::Deadline
        } else {
            ErrorKind::ResyncRequired
        };
        self.retire(source, Some(error(kind)));
    }

    pub(super) async fn tick(
        &mut self,
        peer: &mut CanonicalClient,
        slots: &Arc<Semaphore>,
    ) -> Result<()> {
        self.prune();
        for index in (0..self.sources.len()).rev() {
            if Instant::now() >= self.sources[index].deadline {
                self.expire(index);
            }
        }
        let ready = self
            .sources
            .iter()
            .position(|s| s.renew_at().is_some_and(|when| when <= Instant::now()));
        if let Some(index) = ready {
            if self.at_capacity() {
                return Ok(());
            }
            let Some(slot) = wake::renewal_slot(slots) else {
                return Ok(());
            };
            // Keep ownership in the driver across the write. A transport
            // failure or worker shutdown must still reach this inbox via end().
            let source = &mut self.sources[index];
            let scope = CommandScope {
                conversation_id: Some(source.inbox.cid.as_str().into()),
                ..Default::default()
            };
            let exchange = match peer
                .begin_exchange_until(
                    "conversation.subscribe",
                    payload(&source.cursor),
                    scope,
                    &mut false,
                    Some(ReadDeadline::Lease(source.deadline)),
                )
                .await
            {
                Ok(Some(exchange)) => exchange,
                Ok(None) => {
                    self.expire(index);
                    return Ok(());
                }
                Err(error) => return Err(Error::transport(error, None)),
            };
            self.retired.push_back((
                source.exchange.id.clone(),
                Instant::now() + Duration::from_secs(LEASE_SECONDS + 2),
            ));
            // A request ID alone cannot extend an existing grant. Only a
            // verified ACK may establish a later delivery deadline.
            source.deadline = exchange.deadline;
            source.exchange = exchange;
            source.slot = Some(slot);
        }
        Ok(())
    }
    pub(super) fn frame(&mut self, peer: &mut CanonicalClient, frame: &Envelope) -> Result<bool> {
        let Some(reply) = frame.scope(Scope::Reply) else {
            return Ok(false);
        };
        if self
            .retired
            .iter()
            .any(|(id, end)| id == reply && *end > Instant::now())
        {
            return Ok(true);
        }
        let Some(index) = self.sources.iter().position(|s| s.exchange.id == reply) else {
            return Ok(false);
        };
        if Instant::now() >= self.sources[index].deadline {
            self.expire(index);
            return Ok(true);
        }
        // The busy request already terminated. Ignore any old frames while
        // waiting for a slot to issue its fresh replacement.
        if self.sources[index].retried_busy && self.sources[index].slot.is_none() {
            return Ok(true);
        }
        let accepted = peer.accept_exchange_frame(&mut self.sources[index].exchange, frame.clone());
        match accepted {
            Ok(false) => (),
            Err(crate::ClientError::Timeout) => self.expire(index),
            Err(_) => {
                tracing::debug!(target:"connect_client::sdk::events",kind=frame.kind(),"Live batch reply scope refused");
                let source = self.sources.remove(index);
                self.retire(source, Some(error(ErrorKind::Protocol)));
            }
            Ok(true) => {
                let mut source = self.sources.remove(index);
                let next = source.exchange.continuation(source.deadline);
                let batch = std::mem::replace(&mut source.exchange, next).finish();
                if source.slot.is_some()
                    && !source.retried_busy
                    && api::busy_read(&batch)
                    && Instant::now() < source.deadline
                    && source.inbox.active()
                {
                    // No lease or event was accepted. Preserve the last
                    // complete watermark and queued facts. The driver yields
                    // to foreground capacity and checks detach before sending.
                    source.slot.take();
                    source.retried_busy = true;
                    source.renew = Instant::now();
                    self.sources.push(source);
                    return Ok(true);
                }
                match page(&batch, &source.inbox).and_then(|mut page| {
                    source.inbox.accept(std::mem::take(&mut page.events))?;
                    Ok(page)
                }) {
                    Ok(page) => {
                        source.retried_busy = false;
                        source.cursor = page.cursor;
                        source.deadline = page.deadline;
                        source.renew = page.renew;
                        source.exchange.deadline = page.deadline;
                        source.slot.take();
                        if let Some(startup) = source.startup.take() {
                            let _ = startup.send(Ok(batch));
                        }
                        self.sources.push(source);
                    }
                    Err(failure) => {
                        tracing::debug!(target:"connect_client::sdk::events",?failure,"Live event batch refused");
                        self.retire(source, Some(failure));
                    }
                }
            }
        }
        Ok(true)
    }
    pub(super) fn end(&mut self, kind: ErrorKind) {
        while let Some(source) = self.sources.pop() {
            self.retire(source, Some(Error::ended(kind, None, false)));
        }
    }
}
impl Shared {
    pub(in crate::sdk) async fn subscribe_events(
        &self,
        inbox: Arc<api::Inbox>,
        options: RequestOptions,
    ) -> Result<ReplyBatch> {
        let cursor = inbox.cursor().ok_or_else(|| error(ErrorKind::Protocol))?;
        let scope = CommandScope {
            conversation_id: Some(inbox.cid.as_str().into()),
            ..Default::default()
        };
        self.request_inner(
            false,
            Some(inbox),
            "conversation.subscribe",
            payload(&cursor),
            scope,
            None,
            options,
        )
        .await
    }
}
