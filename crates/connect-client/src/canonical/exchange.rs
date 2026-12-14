//! Bounded correlation shared by serial callers and the owned SDK driver.
use super::*;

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
    pub(crate) fn with_owned_signaling_cause(&self, error: ClientError) -> ClientError {
        self.owned_signaling
            .as_ref()
            .and_then(|reader| reader.terminal_error())
            .unwrap_or(error)
    }
    /// The SDK owns this peer and the one signature-verifying reader. A dropped
    /// wait cannot consume a partial frame or abandon another request's reply.
    pub(crate) async fn receive_owned_frame(&self) -> Result<Envelope> {
        self.owned_signaling
            .as_ref()
            .ok_or(ClientError::Protocol)?
            .receive()
            .await
    }
    pub(crate) async fn begin_exchange(
        &mut self,
        kind: &str,
        payload: Value,
        scope: CommandScope,
    ) -> Result<Exchange> {
        let (value, exchange) = self.prepare_exchange(kind, payload, scope, None)?;
        tokio::time::timeout_at(exchange.deadline, self.write(value, true))
            .await
            .map_err(|_| ClientError::Timeout)??;
        Ok(exchange)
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
        if sdk_advisory(&frame) {
            return Ok(());
        }
        self.queue_event(frame)
    }
}

fn sdk_advisory(frame: &Envelope) -> bool {
    if frame.scope(Scope::Reply).is_some()
        || frame.scope(Scope::Operation).is_some()
        || frame.expected_revision().is_some()
        || frame.scope(Scope::Conversation).is_none()
        || frame.scope(Scope::Session).is_none()
    {
        return false;
    }
    let (connection, fields): (bool, &[&str]) = match frame.kind() {
        "capability.advertise" => (true, &["by_participant", "capabilities", "trigger"]),
        "connection.quality" => (true, &["interval_ms", "streams"]),
        "connection.ready" => (true, &["streams"]),
        "stream.opened" => (true, &["stream"]),
        "session.participant.joined" => (false, &["participant", "via_connection"]),
        "session.started" => (
            false,
            &[
                "started_at",
                "participants_present",
                "active_connections",
                "negotiated_capabilities",
            ],
        ),
        _ => return false,
    };
    // Never consume a new wire extension just because its outer kind
    // matches a currently understood hint.
    frame.scope(Scope::Connection).is_some() == connection
        && frame.original().as_object().is_some_and(|envelope| {
            envelope.keys().all(|name| {
                matches!(
                    name.as_str(),
                    "v" | "type" | "id" | "ts" | "cid" | "sid" | "connid" | "payload" | "signature"
                )
            })
        })
        && frame.original()["payload"]
            .as_object()
            .is_some_and(|value| value.keys().all(|name| fields.contains(&name.as_str())))
}
