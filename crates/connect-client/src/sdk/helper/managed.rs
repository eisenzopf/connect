//! Owned reader waits keep pending deliveries charged until an exact acknowledgement.
use super::*;
#[path = "managed/events.rs"]
mod events;

#[derive(Default)]
struct Delivery {
    reader: Option<OperationId>,
    acknowledged: Option<OperationId>,
    pending: Option<(OperationId, Value)>,
}
fn failure(kind: ErrorKind) -> Error {
    Error::request(kind, None, false)
}
impl Delivery {
    fn claim(&mut self, reader: &OperationId, acknowledged: Option<&OperationId>) -> Result<()> {
        if self
            .reader
            .as_ref()
            .is_some_and(|current| current != reader)
        {
            return Err(failure(ErrorKind::Conflict));
        }
        if self.reader.is_none() {
            if acknowledged.is_some() {
                return Err(failure(ErrorKind::Validation));
            }
            self.reader = Some(reader.clone());
        }
        if let Some(acknowledged) = acknowledged {
            if self.acknowledged.as_ref() != Some(acknowledged) {
                if self.pending.as_ref().map(|(id, _)| id) != Some(acknowledged) {
                    return Err(failure(ErrorKind::Validation));
                }
                self.pending.take();
                self.acknowledged = Some(acknowledged.clone());
            }
        }
        Ok(())
    }
    fn detach(&mut self) {
        self.reader.take();
        self.acknowledged.take();
        // An unacknowledged hint stays available to the next local reader.
    }
}
#[derive(Default)]
struct Incoming {
    delivery: Delivery,
    stream: Option<InvitationStream>,
}
type IncomingWait = std::sync::Mutex<Option<(OperationId, CancellationToken)>>;

// A cancelled bridge future drops its registration before a later owner can
// reuse the invitation stream. No retained subscription loses a queued hint.
struct Registered<'a>(&'a IncomingWait);
impl Drop for Registered<'_> {
    fn drop(&mut self) {
        self.0.lock().unwrap_or_else(|e| e.into_inner()).take();
    }
}

pub struct ManagedClient {
    client: Client,
    incoming: tokio::sync::Mutex<Incoming>,
    // The invitation lease is exclusive. Keep a close signal outside the
    // state lock so a quiet source never delays its own shutdown.
    incoming_wait: IncomingWait,
    events: tokio::sync::Mutex<BTreeMap<OperationId, Arc<events::Slot>>>,
    media: tokio::sync::Mutex<Option<media::Channel>>,
}
impl ManagedClient {
    pub fn new(client: Client) -> Self {
        Self {
            client,
            incoming: Default::default(),
            incoming_wait: Default::default(),
            events: Default::default(),
            media: Default::default(),
        }
    }
    pub async fn execute(&self, request: Request) -> Result<Value> {
        // Node allows a two-minute reader wait. A native request, including
        // initialization and reauthorization, still has its one-minute cap.
        let budget = Duration::from_millis(request.timeout_ms);
        let native = if matches!(
            &request.action,
            Action::EventsWait { .. } | Action::IncomingWait { .. }
        ) && request.timeout_ms <= 120_000
        {
            budget.min(Duration::from_secs(60))
        } else {
            budget
        };
        let options = RequestOptions::new(native)?;
        let until = tokio::time::Instant::now() + budget;
        match request.action {
            Action::CapabilitiesRefresh => {
                let mut value = super::execute(
                    &self.client,
                    Request {
                        timeout_ms: request.timeout_ms,
                        action: Action::CapabilitiesRefresh,
                    },
                )
                .await?;
                value["features"]
                    .as_array_mut()
                    .ok_or_else(|| failure(ErrorKind::Protocol))?
                    .push(json!(media::CAPABILITY));
                Ok(value)
            }
            Action::MediaAttach { attachment } => {
                let mut media = tokio::time::timeout_at(until, self.media.lock())
                    .await
                    .map_err(|_| failure(ErrorKind::Deadline))?;
                if media.is_some() {
                    return Err(failure(ErrorKind::Conflict));
                }
                *media =
                    Some(media::Channel::attach(self.client.clone(), attachment, options).await?);
                Ok(
                    json!({"profile":media::PROFILE,"attached":true,"window":media::WINDOW,
                    "header_bytes":media_ipc::HEADER_BYTES,"metadata_max_bytes":media_ipc::MAX_METADATA_BYTES,
                    "payload_max_bytes":media_ipc::MAX_PAYLOAD_BYTES}),
                )
            }
            Action::MediaDetach {} => {
                let mut media = tokio::time::timeout_at(until, self.media.lock())
                    .await
                    .map_err(|_| failure(ErrorKind::Deadline))?;
                if let Some(channel) = media.take() {
                    channel.close(options).await?;
                }
                Ok(json!({"profile":media::PROFILE,"closed":true}))
            }
            Action::EventsWait {
                reader_id,
                conversation_id,
                after,
                acknowledged,
                ready,
            } => {
                self.client.capabilities().refresh(options).await?;
                let mut readers = tokio::time::timeout_at(until, self.events.lock())
                    .await
                    .map_err(|_| failure(ErrorKind::Deadline))?;
                if !readers.contains_key(&reader_id) {
                    if acknowledged.is_some() {
                        return Err(failure(ErrorKind::Validation));
                    }
                    if readers.len() >= 8 {
                        return Err(failure(ErrorKind::Configuration));
                    }
                    readers.insert(
                        reader_id.clone(),
                        Arc::new(events::Slot::new(
                            &self.client,
                            conversation_id.clone(),
                            after.clone(),
                        )?),
                    );
                }
                let slot = readers[&reader_id].clone();
                drop(readers);
                let mut reader = slot
                    .reader
                    .try_lock()
                    .map_err(|_| failure(ErrorKind::Conflict))?;
                let parked = slot.park();
                let wait = reader.wait(
                    &reader_id,
                    &conversation_id,
                    after.as_ref(),
                    acknowledged,
                    ready,
                    until,
                );
                // Cancellation drops only this wait. The stream keeps its
                // charged front, so the next wait returns the same fact.
                tokio::select! { biased;
                    _ = parked.cancelled() => Err(failure(ErrorKind::Cancelled)),
                    result = tokio::time::timeout_at(until, wait) =>
                        result.map_err(|_| failure(ErrorKind::Deadline))?,
                }
            }
            Action::EventsCancel {
                reader_id,
                conversation_id,
            } => {
                let slot = tokio::time::timeout_at(until, self.events.lock())
                    .await
                    .map_err(|_| failure(ErrorKind::Deadline))?
                    .get(&reader_id)
                    .cloned();
                if slot
                    .as_ref()
                    .is_some_and(|slot| slot.cid != conversation_id)
                {
                    return Err(failure(ErrorKind::Validation));
                }
                let cancelled = slot.is_some_and(|slot| slot.cancel_wait());
                Ok(
                    json!({"reader_id":reader_id,"conversation_id":conversation_id,"cancelled":cancelled}),
                )
            }
            Action::IncomingCancel { reader_id } => {
                let active = self
                    .incoming_wait
                    .lock()
                    .map_err(|_| failure(ErrorKind::Protocol))?
                    .clone();
                let cancelled = match active {
                    Some((id, _)) if id != reader_id => return Err(failure(ErrorKind::Conflict)),
                    Some((_, stop)) => {
                        stop.cancel();
                        true
                    }
                    None => false,
                };
                Ok(json!({"reader_id":reader_id,"cancelled":cancelled}))
            }
            Action::EventsClose {
                reader_id,
                conversation_id,
            } => {
                let readers = tokio::time::timeout_at(until, self.events.lock())
                    .await
                    .map_err(|_| failure(ErrorKind::Deadline))?;
                if readers
                    .get(&reader_id)
                    .is_some_and(|reader| reader.cid != conversation_id)
                {
                    return Err(failure(ErrorKind::Validation));
                }
                let slot = readers.get(&reader_id).cloned();
                drop(readers);
                if let Some(slot) = slot {
                    slot.close(until).await?;
                    let mut readers = self.events.lock().await;
                    if readers
                        .get(&reader_id)
                        .is_some_and(|s| Arc::ptr_eq(s, &slot))
                    {
                        readers.remove(&reader_id);
                    }
                }
                Ok(json!({"reader_id":reader_id,"conversation_id":conversation_id,"closed":true}))
            }
            Action::IncomingWait {
                reader_id,
                acknowledged,
            } => {
                // Local runtime closure/expiry still fences retained metadata.
                self.client.capabilities().refresh(options.clone()).await?;
                self.client.shared.invitations.check()?;
                let stop = CancellationToken::new();
                {
                    let mut active = self
                        .incoming_wait
                        .lock()
                        .map_err(|_| failure(ErrorKind::Protocol))?;
                    if active.is_some() {
                        return Err(failure(ErrorKind::Conflict));
                    }
                    *active = Some((reader_id.clone(), stop.clone()));
                }
                let _registered = Registered(&self.incoming_wait);
                let mut state = self
                    .incoming
                    .try_lock()
                    .map_err(|_| failure(ErrorKind::Conflict))?;
                state.delivery.claim(&reader_id, acknowledged.as_ref())?;
                if state.delivery.pending.is_none() {
                    if state.stream.is_none() {
                        state.stream =
                            Some(self.client.incoming_invitations(RequestOptions::new(
                                Duration::from_secs(60),
                            )?));
                    }
                    let received = tokio::select! { biased;
                        _ = stop.cancelled() => Err(failure(ErrorKind::Cancelled)),
                        outcome = state.stream.as_mut().unwrap().next_until(until) => outcome,
                    };
                    let hint = received?.ok_or_else(|| failure(ErrorKind::Cancelled))?;
                    let medium = match hint.medium {
                        SessionMedium::Voice => "voice",
                        SessionMedium::Video => "video",
                        SessionMedium::VoiceVideo => "voice+video",
                        SessionMedium::ScreenShare => "screen-share",
                        SessionMedium::TextChat => "text-chat",
                        SessionMedium::Mixed => "mixed",
                    };
                    let value = json!({
                        "conversation_id":hint.session.conversation_id(),"session_id":hint.session.id(),
                        "from_participant":hint.from_participant,"to_participant":hint.to_participant,
                        "operation_id":hint.operation_id,"source":{"kind":hint.source.kind,"correlation_id":hint.source.correlation_id},
                        "medium":medium,"intent":hint.intent,"capabilities":hint.capabilities_offer
                    });
                    if serde_json::to_vec(&value)
                        .map_err(|_| failure(ErrorKind::Protocol))?
                        .len()
                        > 63 * 1024
                    {
                        return Err(failure(ErrorKind::Protocol));
                    }
                    let id = format!("invitation-{}", uuid::Uuid::new_v4())
                        .parse()
                        .unwrap();
                    state.delivery.pending = Some((id, value));
                }
                self.client.shared.invitations.check()?;
                self.client.capabilities().refresh(options).await?;
                if stop.is_cancelled() {
                    return Err(failure(ErrorKind::Cancelled));
                }
                let (id, value) = state
                    .delivery
                    .pending
                    .as_ref()
                    .ok_or_else(|| failure(ErrorKind::Protocol))?;
                Ok(json!({"reader_id":reader_id,"delivery_id":id,"invitation":value}))
            }
            Action::IncomingClose {
                reader_id,
                acknowledged,
            } => {
                if let Some((id, stop)) = self
                    .incoming_wait
                    .lock()
                    .map_err(|_| failure(ErrorKind::Protocol))?
                    .as_ref()
                {
                    if id != &reader_id {
                        return Err(failure(ErrorKind::Conflict));
                    }
                    stop.cancel();
                }
                let mut state = tokio::time::timeout_at(until, self.incoming.lock())
                    .await
                    .map_err(|_| failure(ErrorKind::Deadline))?;
                state.delivery.claim(&reader_id, acknowledged.as_ref())?;
                if let Some(mut stream) = state.stream.take() {
                    stream.close().await?;
                }
                state.delivery.detach();
                Ok(json!({"reader_id":reader_id,"closed":true}))
            }
            action => {
                super::execute(
                    &self.client,
                    Request {
                        timeout_ms: request.timeout_ms,
                        action,
                    },
                )
                .await
            }
        }
    }
    pub async fn close(self, options: RequestOptions) -> Result<()> {
        let until = tokio::time::Instant::now() + options.timeout;
        let mut incoming = self.incoming.into_inner();
        let readers = self.events.into_inner();
        let media = self.media.into_inner();
        let close_media = async {
            if let Some(channel) = media {
                channel.close(options.clone()).await?;
            }
            Ok::<_, Error>(())
        };
        let detach = async {
            if let Some(mut stream) = incoming.stream.take() {
                stream.close().await?;
            }
            for (_, reader) in readers {
                reader.close(until).await?;
            }
            Ok::<_, Error>(())
        };
        let (client, readers, media) =
            tokio::join!(self.client.close(options.clone()), detach, close_media);
        client?;
        media?;
        readers
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn id(value: &str) -> OperationId {
        value.parse().unwrap()
    }
    #[test]
    fn incoming_inbox_check_preserves_current_failure() {
        let inbox = super::super::super::invitations::Inbox::default();
        inbox.check().unwrap();
        inbox.end(ErrorKind::Authentication);
        let error = inbox.check().unwrap_err();
        assert_eq!(error.kind, ErrorKind::Authentication);
        assert_eq!(error.certainty, Certainty::ReadOnly);
    }
    #[test]
    fn pending_hint_requires_exact_owner_and_acknowledgement() {
        let mut delivery = Delivery::default();
        delivery.claim(&id("reader"), None).unwrap();
        delivery.pending = Some((id("original"), json!({"operation_id":"invite"})));
        assert!(delivery
            .claim(&id("foreign"), Some(&id("original")))
            .is_err());
        assert!(delivery.claim(&id("reader"), Some(&id("foreign"))).is_err());
        assert!(delivery.pending.is_some());
        delivery.claim(&id("reader"), None).unwrap();
        assert!(delivery.pending.is_some());
        delivery
            .claim(&id("reader"), Some(&id("original")))
            .unwrap();
        assert!(delivery.pending.is_none());
        delivery
            .claim(&id("reader"), Some(&id("original")))
            .unwrap();
    }
    #[test]
    fn detach_preserves_unacknowledged_hint_but_no_old_reader_authority() {
        let mut delivery = Delivery::default();
        delivery.claim(&id("reader"), None).unwrap();
        delivery.pending = Some((id("original"), json!({"operation_id":"invite"})));
        delivery.detach();
        assert!(delivery.claim(&id("new"), Some(&id("original"))).is_err());
        delivery.claim(&id("new"), None).unwrap();
        assert!(delivery.pending.is_some());
        assert!(delivery.claim(&id("reader"), None).is_err());
        delivery.claim(&id("new"), Some(&id("original"))).unwrap();
        assert!(delivery.pending.is_none());
    }
}
