//! An explicitly selected, signed pilot subscription. The owner publishes a
//! revision into a bounded mailbox. This physical worker owns all subsequent
//! authorization and writer IO, independently of the owner and the media task.
use super::*;
use crate::session_update_pilot::{SessionUpdatePilot, SessionUpdateReceiver};
use connect_store::Store;
use tokio::sync::mpsc;

pub(super) fn selection(
    request: &Envelope,
    command: &PeerSubscriptionCommand,
    service: &Service,
) -> Result<Option<(String, Arc<SessionUpdatePilot>)>> {
    let Some(selector) = request.original()["payload"].get("session_owner_updates") else {
        return Ok(None);
    };
    let sid = selector.as_str().ok_or_else(invalid)?;
    if !command.live || sid.is_empty() {
        return Err(invalid());
    }
    Ok(Some((
        sid.to_owned(),
        service.session_update_pilot_for_test(&command.conversation_id, sid)?,
    )))
}

pub(super) struct Lane {
    sender: mpsc::Sender<HandlerDelivery>,
    receiver: tokio::sync::Mutex<mpsc::Receiver<HandlerDelivery>>,
}
impl Lane {
    pub(super) fn new() -> Self {
        let (sender, receiver) = mpsc::channel(1);
        Self {
            sender,
            receiver: tokio::sync::Mutex::new(receiver),
        }
    }
    pub(super) async fn next(&self) -> std::result::Result<HandlerDelivery, DispatchError> {
        self.receiver
            .lock()
            .await
            .recv()
            .await
            .ok_or(DispatchError::Closed)
    }
}

impl Subscriptions {
    pub(super) fn register_session_updates(
        &self,
        store: Arc<Store>,
        released: Arc<Notify>,
        request: &Envelope,
        origin: SubscriptionOrigin,
        source: PeerSubscriptionSource,
        session: String,
        pilot: Arc<SessionUpdatePilot>,
    ) -> Result<Vec<Envelope>> {
        let cid = cid(request)?;
        self.available(&cid)?;
        let (participant, epoch) = source.pilot_membership().ok_or_else(Error::forbidden)?;
        let participant = participant.to_owned();
        let marker = super::super::canonical::reply(
            request,
            "ack",
            json!({"details":{
                "session_owner_subscription":{"session_id":session,"participant_id":participant,"membership_epoch":epoch}
            }}),
        )?;
        let changes = pilot.subscribe(&participant, epoch)?;
        {
            let mut state = self.state.lock().map_err(|_| Error::storage())?;
            if !state.origins.contains_key(&cid) && state.origins.len() >= MAX_SUBSCRIPTIONS {
                return Err(Error::new(
                    "capacity-exceeded",
                    "Physical subscription capacity exceeded",
                ));
            }
            if let Some(previous) = state.origins.insert(cid.clone(), origin.clone()) {
                previous.retire();
            }
            state
                .queue
                .retain(|sub| sub.request.scope(Scope::Conversation) != Some(cid.as_str()));
        }
        let sender = self.session_updates.sender.clone();
        let physical = self.physical.clone();
        let request = request.clone();
        tokio::spawn(async move {
            tokio::select! {
                biased;
                _ = physical.cancelled() => (),
                _ = origin.retired() => (),
                _ = tokio::time::sleep_until(origin.deadline()) => (),
                _ = deliver(SubscriptionWriter {store, source, session, participant, pilot, request, sender}, changes, &origin, released) => (),
            }
            origin.retire();
        });
        Ok(vec![marker])
    }
}
struct SubscriptionWriter {
    store: Arc<Store>,
    source: PeerSubscriptionSource,
    session: String,
    participant: String,
    pilot: Arc<SessionUpdatePilot>,
    request: Envelope,
    sender: mpsc::Sender<HandlerDelivery>,
}

fn hint(request: &Envelope, session: &str, revision: u64) -> Result<Envelope> {
    super::super::canonical::reply(
        request,
        "ack",
        json!({"details":{
            "session_owner_update":{"session_id":session,"revision":revision}
        }}),
    )
}

async fn deliver(
    writer: SubscriptionWriter,
    mut changes: SessionUpdateReceiver,
    origin: &SubscriptionOrigin,
    released: Arc<Notify>,
) -> Result<()> {
    // notify_one retains a permit if the ACK completes before this task
    // starts. The outer select also bounds this wait by retirement and expiry.
    released.notified().await;
    if !origin.is_ready() || !origin.current() {
        return Err(Error::forbidden());
    }
    while let Some(revision) = changes.changed().await {
        let store = writer.store.clone();
        let source = writer.source.clone();
        let session = writer.session.clone();
        // Local contention already parks inside AuthorityWait. A refusal
        // retires this exact registration. Never poll for a new grant.
        let until = origin.deadline().min(utc_deadline(
            source.expires_at().min(source.source_expires_at()),
        ));
        let remaining = until.saturating_duration_since(Instant::now());
        if remaining.is_zero() || !origin.current() {
            return Err(Error::forbidden());
        }
        let wait = AuthorityWait::new(remaining);
        let _cancel = wait.cancel_on_drop();
        let proof = Arc::new(
            tokio::task::spawn_blocking(move || {
                store.session_update_authority(&source, &session, &wait)
            })
            .await
            .map_err(|_| Error::storage())??,
        );
        let end = utc_deadline(proof.expires_at()).min(until);
        let current = proof.clone();
        let scope = origin.clone();
        let lease =
            AuthorityLease::checking(proof, end, move || current.current() && scope.current());
        let frames = HandlerReplies::new(vec![hint(&writer.request, &writer.session, revision)?])
            .map_err(|_| Error::storage())?;
        let (delivery, completion) =
            HandlerDelivery::new(origin, frames, lease).map_err(|_| Error::forbidden())?;
        writer
            .sender
            .send(delivery)
            .await
            .map_err(|_| Error::forbidden())?;
        completion
            .await
            .map_err(|_| Error::forbidden())?
            .map_err(|_| Error::forbidden())?;
        writer.pilot.record_written(&writer.participant, revision);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn owner_hint_has_only_the_session_revision_and_exact_subscription_correlation() {
        let request = Envelope::from_value(json!({
            "v":2,"type":"conversation.subscribe","id":"sub-1","cid":"conversation-1",
            "ts":"2026-12-01T00:00:00Z","payload":{"live":true,"session_owner_updates":"session-1"}
        }))
        .unwrap();
        let frame = hint(&request, "session-1", 12).unwrap();
        assert_eq!(frame.kind(), "ack");
        assert_eq!(frame.scope(Scope::Conversation), Some("conversation-1"));
        assert_eq!(frame.scope(Scope::Reply), Some("sub-1"));
        assert_eq!(
            frame.original()["payload"],
            json!({"details":{"session_owner_update":{"session_id":"session-1","revision":12}}})
        );
    }
}
