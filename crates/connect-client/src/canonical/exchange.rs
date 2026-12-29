//! Bounded correlation shared by serial callers and the owned SDK driver.
mod advisory;
use super::*;

/// At expiry a finite caller stops waiting, but the worker still owns any
/// submitted correlation. A live lease also bounds acceptance of the ACK.
#[derive(Clone, Copy)]
pub(crate) enum ReadDeadline {
    Submit(tokio::time::Instant),
    Lease(tokio::time::Instant),
}

pub(crate) struct Exchange {
    pub(crate) id: String,
    pub(crate) deadline: tokio::time::Instant,
    scope: CommandScope,
    assigned_conversation: bool,
    frames: Vec<Envelope>,
    bytes: usize,
}
impl Exchange {
    pub(crate) fn is_empty(&self) -> bool {
        self.frames.is_empty()
    }
    pub(crate) fn continuation(&self, deadline: tokio::time::Instant) -> Self {
        Self {
            id: self.id.clone(),
            deadline,
            scope: self.scope.clone(),
            assigned_conversation: self.assigned_conversation,
            frames: Vec::new(),
            bytes: 0,
        }
    }
    pub(crate) fn finish(self) -> ReplyBatch {
        ReplyBatch {
            request_id: self.id,
            frames: self.frames,
        }
    }
}
/// The request that this frame answers. The news that somebody accepted or
/// rejected an invitation names the inviting request too, but it is no reply to
/// it: it can overtake that command's own receipt or come much later.
pub(crate) fn reply_to(frame: &Envelope) -> Option<&str> {
    match frame.kind() {
        "session.accept" | "session.reject" => None,
        _ => frame.scope(Scope::Reply),
    }
}
impl CanonicalClient {
    pub(super) fn prepare_exchange(
        &self,
        kind: &str,
        payload: Value,
        scope: CommandScope,
        invitation_reference: Option<&str>,
    ) -> Result<(Value, Exchange)> {
        if self.step_up.is_some() {
            return Err(ClientError::Protocol);
        }
        let mut value = command_value(kind, payload, scope.clone())?;
        if let Some(reference) = invitation_reference {
            if kind != "session.cancel" || Identifier::try_from(reference.to_owned()).is_err() {
                return Err(ClientError::Protocol);
            }
            value["in_reply_to"] = json!(reference);
        }
        let id = value["id"]
            .as_str()
            .ok_or(ClientError::Protocol)?
            .to_owned();
        let remaining = (self.authenticated_until.min(self.server_key_expires_at)
            - chrono::Utc::now())
        .to_std()
        .unwrap_or_default();
        Ok((
            value,
            Exchange {
                id,
                deadline: tokio::time::Instant::now() + self.deadline.min(remaining),
                scope,
                assigned_conversation: matches!(kind, "conversation.create" | "conversation.list"),
                frames: Vec::new(),
                bytes: 0,
            },
        ))
    }
    fn authority_ended(&self) -> bool {
        self.owned_signaling
            .as_ref()
            .and_then(|reader| reader.terminal_error())
            .is_some_and(|error| matches!(error, ClientError::Authentication))
    }
    pub(crate) async fn with_owned_signaling_cause(&self, error: ClientError) -> ClientError {
        let cause = match &self.owned_signaling {
            Some(reader) => {
                let status = reader.native_status();
                let error = status.settled_error(&self.connection, error).await;
                status.terminal_error().unwrap_or(error)
            }
            None => error,
        };
        // The reader may see this peer close just before its own expiry timer.
        if chrono::Utc::now() >= self.authenticated_until.min(self.server_key_expires_at) {
            return ClientError::Authentication;
        }
        cause
    }
    /// The SDK owns this peer and the one signature-verifying reader. A dropped
    /// wait cannot consume a partial frame or abandon another request's reply.
    /// A reply still queued when the notice was verified may hold data that only
    /// the retired authority allowed, so it is never handed out.
    pub(crate) async fn receive_owned_frame(&self) -> Result<Envelope> {
        let frame = self
            .owned_signaling
            .as_ref()
            .ok_or(ClientError::Protocol)?
            .receive()
            .await?;
        let notice = matches!(frame.kind(), "auth.bye" | "identity.assurance-changed");
        if !notice && self.authority_ended() {
            return Err(ClientError::Authentication);
        }
        Ok(frame)
    }
    /// `sent` reports whether any byte of this request was accepted, also when
    /// this fails or is dropped. See `write_observed`.
    pub(crate) async fn begin_exchange(
        &mut self,
        kind: &str,
        payload: Value,
        scope: CommandScope,
        sent: &mut bool,
    ) -> Result<Exchange> {
        self.begin_exchange_until(kind, payload, scope, sent, None)
            .await?
            .ok_or(ClientError::Timeout)
    }
    /// Before the first byte a read may expire without disturbing the peer.
    /// Once submitted, preserve the transport budget for signed correlation.
    pub(crate) async fn begin_exchange_until(
        &mut self,
        kind: &str,
        payload: Value,
        scope: CommandScope,
        sent: &mut bool,
        deadline: Option<ReadDeadline>,
    ) -> Result<Option<Exchange>> {
        let (value, mut exchange) = self.prepare_exchange(kind, payload, scope, None)?;
        let until = deadline.map(|limit| match limit {
            ReadDeadline::Submit(at) | ReadDeadline::Lease(at) => at,
        });
        let submitted = tokio::time::timeout_at(
            exchange.deadline,
            self.write_observed(value, true, sent, until),
        )
        .await
        .map_err(|_| ClientError::Timeout)??;
        if let Some(ReadDeadline::Lease(until)) = deadline {
            exchange.deadline = exchange.deadline.min(until);
        }
        Ok(submitted.then_some(exchange))
    }
    pub(crate) fn accept_exchange_frame(
        &mut self,
        exchange: &mut Exchange,
        frame: Envelope,
    ) -> Result<bool> {
        self.accept_exchange_frame_at(exchange, frame, tokio::time::Instant::now(), None)
    }
    pub(crate) fn accept_exchange_frame_at(
        &mut self,
        exchange: &mut Exchange,
        frame: Envelope,
        received_at: tokio::time::Instant,
        late_observation_until: Option<tokio::time::Instant>,
    ) -> Result<bool> {
        if received_at >= late_observation_until.unwrap_or(exchange.deadline) {
            return Err(ClientError::Timeout);
        }
        if frame.scope(Scope::Reply) != Some(exchange.id.as_str()) {
            return Err(ClientError::Protocol);
        }
        check_reply_scope(&frame, &exchange.scope, exchange.assigned_conversation)?;
        if frame.kind() == "identity.step-up-request" {
            if late_observation_until.is_none() && self.step_up.is_some() {
                return Err(ClientError::Protocol);
            }
            let challenge = step_up::Challenge::new(
                &frame,
                &exchange.id,
                exchange.scope.clone(),
                exchange.deadline,
                exchange.assigned_conversation,
            )?;
            if late_observation_until.is_none() {
                self.step_up = Some(challenge);
            }
        }
        exchange.bytes = exchange
            .bytes
            .checked_add(encoded_size(&frame)?)
            .ok_or(ClientError::Protocol)?;
        if exchange.frames.len() >= MAX_BATCH_FRAMES || exchange.bytes > MAX_BATCH_BYTES {
            return Err(ClientError::Protocol);
        }
        let end = matches!(frame.kind(), "ack" | "error" | "identity.step-up-request");
        exchange.frames.push(frame);
        Ok(end)
    }
    // Only the SDK worker calls this fallback, after handling every active
    // exchange and stream. It never drains the standalone receive() queue.
    // An unsolicited live snapshot has no remaining consumer here. Preserve
    // replies, journal evidence, operations and unrecognized extensions.
    pub(crate) fn retain_unmatched_frame(&mut self, frame: Envelope) -> Result<()> {
        if advisory::consumed(&frame) {
            return Ok(());
        }
        self.queue_event(frame)
    }
}
