//! Durable activation snapshots, bounded hints, and independent recipient IO.
mod drain;
pub(crate) mod interests;
mod lanes;
mod reconnect;
use crate::canonical_runtime::Runtime;
use crate::session_runtime::membership_journal::delivery::{DeliveryIndex, Hint, Visibility};
use connect_protocol::{
    events::{JournalData, RecordAvailability, SessionEnded, SessionStarted},
    Error, Result,
};
use drain::Next;
use rvoip_uctp::v2::{auth_dispatch::MAX_DISPATCH_WAIT, Envelope};
use serde_json::{json, Value};
use std::{sync::Arc, time::Duration};
pub(crate) fn started_payload(fact: &SessionStarted) -> Result<Value> {
    Ok(
        json!({"started_at":chrono::DateTime::from_timestamp(fact.started_at,0).ok_or_else(Error::storage)?,"participants_present":fact.participants_present,"active_connections":fact.active_connections,"negotiated_capabilities":fact.negotiated_capabilities}),
    )
}
pub(crate) fn started_hint(fact: &SessionStarted, reply: Option<&str>) -> Result<Envelope> {
    let mut value = json!({"v":2,"type":"session.started","id":format!("started_hint_{}",uuid::Uuid::new_v4().simple()),"ts":chrono::Utc::now(),"cid":fact.session.conversation_id,"sid":fact.session.id,"payload":started_payload(fact)?});
    if let Some(reply) = reply {
        value["in_reply_to"] = json!(reply);
    }
    Envelope::from_value(value).map_err(|_| Error::storage())
}

pub(crate) fn ended_payload(fact: &SessionEnded) -> Result<Value> {
    Ok(
        json!({"ended_at":chrono::DateTime::from_timestamp(fact.ended_at,0).ok_or_else(Error::storage)?,"by":fact.by_participant,"reason_code":fact.reason_code,"reason":fact.reason}),
    )
}
pub(crate) fn ended_hint(fact: &SessionEnded, reply: Option<&str>) -> Result<Envelope> {
    let mut value = json!({"v":2,"type":"session.ended","id":format!("session_end_hint_{}",uuid::Uuid::new_v4().simple()),"ts":chrono::Utc::now(),"cid":fact.session.conversation_id,"sid":fact.session.id,"payload":ended_payload(fact)?});
    if let Some(reply) = reply {
        value["in_reply_to"] = json!(reply);
    }
    Envelope::from_value(value).map_err(|_| Error::storage())
}

pub(crate) fn record_ready_payload(fact: &RecordAvailability) -> Result<Value> {
    let RecordAvailability::Ready { uuid, revision, .. } = fact else {
        return Err(Error::storage());
    };
    Ok(json!({"vcon_handle":{"uuid":uuid,"revision":revision},"encrypted":false,"signed_by":[]}))
}
pub(crate) fn record_ready_hint(
    cid: &str,
    fact: &RecordAvailability,
    reply: Option<&str>,
) -> Result<Envelope> {
    let mut value = json!({"v":2,"type":"recording.vcon-ready","id":format!("record_hint_{}",uuid::Uuid::new_v4().simple()),"ts":chrono::Utc::now(),"cid":cid,"sid":fact.session_id(),"payload":record_ready_payload(fact)?});
    if let Some(reply) = reply {
        value["in_reply_to"] = json!(reply);
    }
    Envelope::from_value(value).map_err(|_| Error::storage())
}

pub(crate) fn participant_payload(data: &JournalData) -> Result<Value> {
    match data {
        JournalData::SessionParticipantJoined(v) => Ok(
            json!({"participant":{"participant_id":v.participant.participant_id,"identity_id":v.participant.identity_id,"kind":v.participant.kind,"role":v.participant.role,"display_name":v.participant.display_name,"joined_at":chrono::DateTime::from_timestamp(v.participant.joined_at,0).ok_or_else(Error::storage)?},"via_connection":v.via_connection}),
        ),
        JournalData::SessionParticipantLeft(v) => Ok(
            json!({"participant_id":v.participant_id,"left_at":chrono::DateTime::from_timestamp(v.left_at,0).ok_or_else(Error::storage)?,"reason":v.reason}),
        ),
        _ => Err(Error::storage()),
    }
}
pub(crate) fn participant_hint(data: &JournalData, reply: Option<&str>) -> Result<Envelope> {
    let (id, session, kind) = match data {
        JournalData::SessionParticipantJoined(v) => {
            (&v.fact_id, &v.session, "session.participant.joined")
        }
        JournalData::SessionParticipantLeft(v) => {
            (&v.fact_id, &v.session, "session.participant.left")
        }
        _ => return Err(Error::storage()),
    };
    let mut value = json!({"v":2,"type":kind,"id":format!("{}.{}",id,uuid::Uuid::new_v4().simple()),"ts":chrono::Utc::now(),"cid":session.conversation_id,"sid":session.id,"payload":participant_payload(data)?});
    if let Some(reply) = reply {
        value["in_reply_to"] = json!(reply);
    }
    Envelope::from_value(value).map_err(|_| Error::storage())
}
struct Changes {
    readers: Arc<interests::Interests>,
    facts: Arc<tokio::sync::Notify>,
    operations: tokio::sync::mpsc::Sender<connect_store::OperationStateChange>,
}
impl connect_store::StoreChangeSignal for Changes {
    fn changed(&self, change: &connect_store::StoreChange) {
        match change {
            connect_store::StoreChange::OperationLost(change) => self.readers.lost(change),
            connect_store::StoreChange::SessionLifecycle => self.facts.notify_one(),
            // No storage reads or blocking writer callbacks on congestion.
            // Retain a wake for each affected operation already being read.
            connect_store::StoreChange::Operation(change)
                if change.progress
                    || matches!(
                        change.state.as_str(),
                        "ready" | "committing" | "completed" | "failed" | "cancelled" | "unknown"
                    ) =>
            {
                self.readers.before_send(change);
                match self.operations.try_send(change.clone()) {
                    Ok(()) => {}
                    Err(tokio::sync::mpsc::error::TrySendError::Full(change)) => {
                        self.readers.retain(change)
                    }
                    Err(tokio::sync::mpsc::error::TrySendError::Closed(change)) => {
                        self.readers.lost(&change)
                    }
                }
            }
            _ => {}
        }
    }
}
/// Tell the operation's owner that its state moved. The result stays behind the
/// owner's own authorized `operation.get`.
pub(crate) fn operation_hint(change: &connect_store::OperationStateChange) -> Result<Envelope> {
    let mut value = json!({"v":2,"type":"operation.updated","id":format!("operation_hint_{}",uuid::Uuid::new_v4().simple()),"ts":chrono::Utc::now(),"operation_id":change.operation_id,"payload":{"operation_id":change.operation_id,"state":change.state,"revision":change.revision}});
    if let Some(cid) = &change.conversation_id {
        value["cid"] = json!(cid);
    }
    if let Some(sid) = &change.session_id {
        value["sid"] = json!(sid);
    }
    Envelope::from_value(value).map_err(|_| Error::storage())
}
async fn push_operation_state(
    runtime: &crate::back_reference::BackRef<Runtime>,
    routes: &rvoip_uctp::v2::reachability::ReachabilityRegistry,
    installation: &str,
    change: Arc<connect_store::OperationStateChange>,
    readers: &Arc<interests::Interests>,
    delivery: &Arc<crate::peer_authority::operation_delivery::Registry>,
) -> lanes::Sends {
    // One slow client must not hold back another's notification.
    let mut sends = lanes::Sends::new();
    let Some(targets) = readers.targets(&change) else {
        return sends;
    };
    let Ok(identity) = rvoip_uctp::v2::Identifier::try_from(change.owner_id.clone()) else {
        let _ = targets.select(&[], &change);
        return sends;
    };
    let owner = rvoip_auth_core::PrincipalOwnershipKey {
        issuer: Some("connect-local".into()),
        tenant: Some(installation.to_owned()),
        subject: identity.as_str().into(),
    };
    let Ok(handles) = routes.routes_for(&owner, &identity) else {
        let _ = targets.select(&[], &change);
        return sends;
    };
    let handles = targets.select(&handles, &change);
    for (handle, target) in handles {
        let (runtime, delivery) = (runtime.clone(), delivery.clone());
        sends.spawn(async move {
            while let Some((_room, change, listener)) = target.next().await {
                if let Err(phase) =
                    send_operation_state(&runtime, &handle, &change, listener, &delivery).await
                {
                    tracing::debug!(target: "connect_service::operation_delivery", phase,
                        revision = change.revision, "Operation hint could not be delivered");
                    target.lost();
                    return;
                }
                target.delivered(&change);
            }
        });
    }
    sends
}
/// A route writes this only between its own requests, and an offer or a move can
/// keep it busy for a while. Being busy is no loss: wait as long as one of its
/// requests may take. A retired route ends the wait at once, and the writer
/// checks the reader's current authority again just before the notice leaves.
/// If that authority was replaced in between, ask for it once more: losing the
/// notice would end the connection, and the call on it, for a change of roles.
async fn send_operation_state(
    runtime: &crate::back_reference::BackRef<Runtime>,
    route: &rvoip_uctp::v2::reachability::RouteHandle,
    change: &connect_store::OperationStateChange,
    listener: crate::peer_authority::operation_delivery::Listener,
    delivery: &Arc<crate::peer_authority::operation_delivery::Registry>,
) -> std::result::Result<(), &'static str> {
    let deadline = tokio::time::Instant::now() + MAX_DISPATCH_WAIT;
    loop {
        let runtime = runtime.upgrade().ok_or("stopped")?;
        let frame = operation_hint(change).map_err(|_| "frame")?;
        let flight = delivery
            .flight(&runtime, listener.clone(), route, &frame, change)
            .await
            .ok_or("flight")?;
        drop(runtime);
        let sent = route
            .submit(frame, tokio::time::Instant::now() + MAX_DISPATCH_WAIT)
            .await;
        if sent.is_ok() {
            return Ok(());
        }
        let outdated = !flight.current() && route.is_current();
        if !outdated || tokio::time::Instant::now() >= deadline {
            return Err("submit");
        }
    }
}
async fn push_session_state(
    routes: &rvoip_uctp::v2::reachability::ReachabilityRegistry,
    installation: &str,
    delivery: &Arc<DeliveryIndex>,
    event: Hint,
) {
    let mut pending = tokio::task::JoinSet::new();
    for recipient in &event.members {
        let Ok(identity) = rvoip_uctp::v2::Identifier::try_from(recipient.identity.clone()) else {
            continue;
        };
        let owner = rvoip_auth_core::PrincipalOwnershipKey {
            issuer: Some("connect-local".into()),
            tenant: Some(installation.into()),
            subject: identity.as_str().into(),
        };
        let Ok(handles) = routes.routes_for(&owner, &identity) else {
            continue;
        };
        for handle in handles {
            let frame = match &event.data {
                JournalData::SessionStarted(f) => started_hint(f, None),
                JournalData::SessionEnded(f) => ended_hint(f, None),
                other => participant_hint(other, None),
            };
            let Ok(frame) = frame else { continue };
            let Ok(flight) = delivery.flight(
                &recipient.identity,
                &frame,
                Visibility::Lifecycle(event.clone()),
            ) else {
                continue;
            };
            pending.spawn(async move {
                let _flight = flight;
                let _ = handle
                    .submit(frame, tokio::time::Instant::now() + Duration::from_secs(2))
                    .await;
            });
        }
    }
    while pending.join_next().await.is_some() {}
}

impl Runtime {
    /// One source-ordered metadata worker; no media or idle authority reader.
    pub(crate) fn install_session_lifecycle_worker(self: &Arc<Self>) -> Result<()> {
        let routes = self.routes.get().cloned().ok_or_else(Error::forbidden)?;
        let store = self.media.store.clone();
        let (announced, mut operations) = tokio::sync::mpsc::channel(256);
        let facts = Arc::new(tokio::sync::Notify::new());
        // Listen before reading the watermark, so no fact falls in between.
        let readers = self.operation_interests.clone();
        let operation_delivery = self.operation_delivery.clone();
        let signal: Arc<dyn connect_store::StoreChangeSignal> = Arc::new(Changes {
            readers: readers.clone(),
            facts: facts.clone(),
            operations: announced,
        });
        store.register_store_changes(&signal)?;
        let delivery = self.membership_writer()?.delivery.clone();
        let (announce, mut sessions) = tokio::sync::mpsc::channel(256);
        delivery.listen(announce).map_err(|_| Error::storage())?;
        let (decided, mut decisions) = tokio::sync::mpsc::channel(256);
        let missed = Arc::new(tokio::sync::Notify::new());
        delivery
            .relay_decisions(decided, missed.clone())
            .map_err(|_| Error::storage())?;
        let callers = Arc::downgrade(self);
        let mut cursor = store.record_ready_watermark()?;
        let installation = store.installation_id()?;
        let stop = self.stop.clone();
        let mut worker = self
            .session_lifecycle_worker
            .lock()
            .map_err(|_| Error::storage())?;
        if worker.is_some() {
            return Err(Error::new(
                "conflict",
                "Session lifecycle worker already installed",
            ));
        }
        let executor = tokio::runtime::Handle::try_current().map_err(|_| Error::storage())?;
        *worker = Some(executor.spawn(async move {
            // The Store holds signals weakly; they live as long as this worker.
            let _signal = signal;
            let mut pushes = tokio::task::JoinSet::new();
            pushes.spawn({
                let routes = routes.clone();
                let installation = installation.clone();
                let runtime = crate::back_reference::BackRef::from(callers.clone());
                async move {
                    // Keep slow recipients off the normal queue. Drain a bounded
                    // number of independent operations, sharing each operation
                    // across its routes. A backlog is work, never a timer.
                    let mut lanes = lanes::Lanes::default();
                    let mut backlog = Vec::new();
                    loop {
                        let space = lanes.space();
                        let change = tokio::select! {
                            _ = lanes.finished() => continue,
                            next = operations.recv(), if space => {
                                let Some(change) = next else { break };
                                Arc::new(change)
                            }
                            _ = readers.overflow(), if space && backlog.is_empty() => {
                                backlog = readers.take();
                                continue;
                            }
                            _ = std::future::ready(()), if space && !backlog.is_empty() => {
                                let Some(change) = backlog.pop() else {continue};
                                change
                            }
                        };
                        let routes = routes.clone();
                        let installation = installation.clone();
                        let readers = readers.clone();
                        let delivery = operation_delivery.clone();
                        let runtime = runtime.clone();
                        lanes.spawn(async move {
                            push_operation_state(
                                &runtime,
                                &routes,
                                &installation,
                                change,
                                &readers,
                                &delivery,
                            )
                            .await
                        });
                    }
                }
            });
            pushes.spawn(async move {
                // A slow caller delays neither the others nor the hints.
                let mut active = tokio::task::JoinSet::new();
                let mut backlog = Vec::new();
                loop {
                    let space = active.len() < 16;
                    let source = tokio::select! {
                        _ = active.join_next(), if !active.is_empty() => continue,
                        next = decisions.recv(), if space => {
                            let Some(source) = next else { break };
                            source
                        }
                        // More decisions than the queue holds: look up who
                        // still waits for one. A request hears each once.
                        _ = missed.notified(), if space && backlog.is_empty() => {
                            let Some(runtime) = callers.upgrade() else { break };
                            let Ok(mut waiting) = runtime.invitation_callers.lock() else { break };
                            backlog = waiting.unheard();
                            continue;
                        }
                        _ = std::future::ready(()), if space && !backlog.is_empty() => {
                            let Some(source) = backlog.pop() else { continue };
                            source
                        }
                    };
                    let Some(runtime) = callers.upgrade() else {
                        break;
                    };
                    active.spawn(async move {
                        let _ = runtime.relay_session_decision(&source).await;
                    });
                }
            });
            pushes.spawn({
                let routes = routes.clone();
                let installation = installation.clone();
                async move {
                    while let Some(event) = sessions.recv().await {
                        #[cfg(feature = "test-support")]
                        let _held = delivery.hints.lock().await;
                        push_session_state(&routes, &installation, &delivery, event).await;
                    }
                }
            });
            let mut next = Next::Commit;
            loop {
                tokio::select! {biased;
                    _=stop.cancelled()=>return,
                    _=next.wait(&facts)=>{},
                }
                let read = store.release_scope();
                let saved = store.clone();
                let attempt = read.clone();
                let loaded = crate::runtime_retention::spawn_blocking(
                    crate::runtime_retention::Kind::LifecycleScan,
                    move || attempt.enter(|| saved.record_ready_notices(cursor)),
                )
                .await;
                let Ok(Ok(page)) = loaded else {
                    next = Next::failed(&read);
                    continue;
                };
                next = Next::after(page.len());
                for (sequence, cid, data, targets) in page {
                    if stop.is_cancelled() {
                        return;
                    }
                    let frame = record_ready_hint(&cid, &data, None);
                    let Ok(template) = frame else {
                        next = Next::Retry(None);
                        break;
                    };
                    let mut pending = tokio::task::JoinSet::new();
                    for target in targets {
                        let Ok(identity) = rvoip_uctp::v2::Identifier::try_from(target) else {
                            continue;
                        };
                        let owner = rvoip_auth_core::PrincipalOwnershipKey {
                            issuer: Some("connect-local".into()),
                            tenant: Some(installation.clone()),
                            subject: identity.as_str().into(),
                        };
                        let Ok(handles) = routes.routes_for(&owner, &identity) else {
                            continue;
                        };
                        for handle in handles {
                            let frame = template.clone();
                            pending.spawn(async move {
                                let _ = handle
                                    .submit(
                                        frame,
                                        tokio::time::Instant::now() + Duration::from_secs(2),
                                    )
                                    .await;
                            });
                        }
                    }
                    while !pending.is_empty() {
                        tokio::select! {biased;_=stop.cancelled()=>return,_=pending.join_next()=>{}}
                    }
                    cursor = sequence;
                }
            }
        }));
        Ok(())
    }
}
