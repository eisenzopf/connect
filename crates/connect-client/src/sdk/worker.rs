//! One bounded owner multiplexes signed exchanges despite caller cancellation.
use super::*;
mod codecs;
mod controls;
mod data;
mod events;
mod media_admission;
pub(super) mod media_routes;
mod native_io;
#[cfg(test)]
mod native_retirement_tests;
#[cfg(test)]
mod operation_wait_tests;
mod reconciliations;
#[cfg(feature = "test-support")]
pub use reconciliations::ReconciliationAnswerProbe;
mod selections;
pub(super) mod session_end;
mod session_offers;
mod video_epochs;
use super::lifetime::Lifetime;
use crate::canonical::{exchange::ReadDeadline, CanonicalClient, CommandScope, ReplyBatch};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};
use tokio::sync::{mpsc, oneshot, Mutex, OwnedSemaphorePermit, Semaphore};
const REQUEST_CAPACITY: usize = 16;
const NATIVE_CONNECTION_CAPACITY: usize = 64;
struct NativeConnection {
    session: SessionId,
    conversation: ConversationId,
    selected: NativeNegotiation,
    ended: bool,
    known_revision: StreamRevision,
    participant: ParticipantId,
    wire_handles: std::collections::BTreeMap<StreamId, u16>,
    local_capabilities: Value,
    server_capabilities: Value,
    reserved_handles: std::collections::BTreeSet<u16>,
    generations: std::collections::BTreeMap<StreamId, u64>,
    prepared: Option<codecs::Prepared>,
    gates: std::collections::BTreeMap<StreamId, controls::LocalGate>,
    selectors: std::collections::VecDeque<reconciliations::Origin>,
    reconciliation: Option<NativeReconciliation>,
    routing_waiters: reconciliations::RoutingWaiters,
}
// Keep bounded retired metadata so a later offer cannot reuse a peer hop handle.
type NativeCache = std::collections::BTreeMap<ConnectionId, NativeConnection>;
pub(super) struct Shared {
    pub(super) authority_expires: chrono::DateTime<chrono::Utc>,
    /// The record origin pinned by the configuration; see `sdk/records.rs`.
    pub(super) records: crate::canonical::records::RecordDownload,
    pub(super) invitations: Arc<super::invitations::Inbox>,
    pub(super) operations: Arc<super::operation_hints::Hints>,
    requests: mpsc::Sender<Command>,
    stop: CancellationToken,
    pub(super) closed: Arc<Lifetime>,
    slots: Arc<Semaphore>,
    abandoned: Arc<tokio::sync::Notify>,
    native: Arc<std::sync::Mutex<NativeCache>>,
    offers: Arc<session_offers::Offers>,
    media: Arc<media::Inbox>,
    data: Arc<data::Inbox>,
    media_requests: mpsc::Sender<MediaCommand>,
    task: Mutex<Option<tokio::task::JoinHandle<crate::Result<()>>>>,
}
enum MediaSend {
    Packet(media_admission::Encoded),
    Keyframe {
        route: Arc<media_routes::Route>,
        target: media::feedback::KeyframeTarget,
    },
}
struct MediaCommand {
    packet: MediaSend,
    expires: tokio::time::Instant,
    signal: CancellationToken,
    reply: oneshot::Sender<Result<LocalMediaSubmission>>,
}
struct InFlight {
    observe_until: Option<tokio::time::Instant>,
    exchange: crate::canonical::exchange::Exchange,
    key: Option<OperationKey>,
    reply: Option<oneshot::Sender<Result<ReplyBatch>>>,
    native: Option<Box<session_offers::Offer>>,
    control: Option<(Value, u64)>,
    _slot: OwnedSemaphorePermit,
}
/// Expired requests surrender their caller at the original deadline. A live
/// media peer keeps the exact signed correlations solely for late observation.
fn expire_requests(
    active: &mut Vec<InFlight>,
    late: &mut Vec<InFlight>,
    peer: &CanonicalClient,
    routes: &media_routes::Routes,
    now: tokio::time::Instant,
) -> Result<()> {
    if late
        .iter()
        .any(|p| p.observe_until.is_some_and(|until| now >= until))
    {
        return Err(Error::local(ErrorKind::Authentication));
    }
    if active.iter().all(|p| now < p.exchange.deadline) {
        return Ok(());
    }
    if !routes.has_admitted_media()
        && active
            .iter()
            .any(|p| now >= p.exchange.deadline && !p.withdrawn())
    {
        return Err(Error::local(ErrorKind::Deadline));
    }
    let expires = peer
        .sdk_authority_expires()
        .map_err(|e| Error::transport(e, None))?;
    let authority_deadline = now + (expires - chrono::Utc::now()).to_std().unwrap_or_default();
    let mut index = 0;
    while index < active.len() {
        if now < active[index].exchange.deadline {
            index += 1;
            continue;
        }
        let mut expired = active.swap_remove(index);
        if let Some(reply) = expired.reply.take() {
            let _ = reply.send(Err(Error::request(
                ErrorKind::Deadline,
                expired.key.as_ref(),
                true,
            )));
        }
        // Acknowledgements never resubmit a request, extend a credential, or
        // answer a new negotiation. The original permit bounds this state.
        expired.observe_until = Some(authority_deadline);
        late.push(expired);
    }
    Ok(())
}
struct Command {
    events: Option<Arc<super::events::Inbox>>,
    native: Option<Box<session_offers::Offer>>,
    slot: OwnedSemaphorePermit,
    kind: String,
    payload: Value,
    scope: CommandScope,
    key: Option<OperationKey>,
    expires: tokio::time::Instant,
    signal: CancellationToken,
    reply: oneshot::Sender<Result<ReplyBatch>>,
}
impl Drop for Shared {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}
impl Shared {
    pub(super) fn has_native_journal_scope(
        &self,
        cid: &ConversationId,
        sid: &SessionId,
    ) -> Result<bool> {
        if self.closed.is_closed() {
            return Err(self.closed.error(None, false));
        }
        let cache = self
            .native
            .lock()
            .map_err(|_| Error::request(ErrorKind::Protocol, None, false))?;
        Ok(cache.values().any(|e| {
            !e.ended && &e.conversation == cid && &e.session == sid && !e.selectors.is_empty()
        }))
    }
    pub(super) fn start(mut peer: CanonicalClient) -> Result<Arc<Self>> {
        let authority_expires = peer
            .sdk_authority_expires()
            .map_err(|e| Error::transport(e, None))?;
        let records = peer.record_downloader();
        // Reserve the sole native reader BEFORE starting any new child owner.
        let io = peer
            .start_owned_native_io()
            .map_err(|e| Error::transport(e, None))?;
        let (media_requests, media_receiver) = mpsc::channel::<MediaCommand>(media::SEND_CAPACITY);
        let media = Arc::new(media::Inbox::default());
        let owned_media = media.clone();
        let invitations = Arc::new(super::invitations::Inbox::default());
        let owned_invitations = invitations.clone();
        let operations = Arc::new(super::operation_hints::Hints::default());
        let owned_operations = operations.clone();
        let data = Arc::new(data::Inbox::default());
        let owned_data = data.clone();
        let (requests, mut receiver) = mpsc::channel::<Command>(REQUEST_CAPACITY);
        let stop = CancellationToken::new();
        let stopping = stop.clone();
        let slots = Arc::new(Semaphore::new(REQUEST_CAPACITY));
        let owned_slots = slots.clone();
        let abandoned = Arc::new(tokio::sync::Notify::new());
        let owned_abandoned = abandoned.clone();
        let closed = Arc::new(Lifetime::default());
        let owned_closed = closed.clone();
        let native = Arc::new(std::sync::Mutex::new(NativeCache::new()));
        let owned_native = native.clone();
        let offers = Arc::new(session_offers::Offers::default());
        let owned_offers = offers.clone();
        let task = tokio::spawn(async move {
            let mut media_task = tokio::spawn(native_io::run(
                io,
                owned_media.clone(),
                media_receiver,
                stopping.clone(),
                owned_closed.clone(),
            ));
            let mut media_joined = false;
            let mut media_join_failed = false;
            let mut active: Vec<InFlight> = Vec::new();
            // Keep only the original signed correlations for late settlement.
            // Their existing permits bound active and late entries together.
            let mut late: Vec<InFlight> = Vec::new();
            // One request whose write stopped or failed: whether any byte was
            // sent. Like every other request it learns the one settled cause.
            let mut interrupted: Option<(
                Option<OperationKey>,
                oneshot::Sender<Result<ReplyBatch>>,
                bool,
            )> = None;
            let mut reconciliations = reconciliations::Driver::default();
            let mut events = events::Driver::default();
            let work = native_io::catch_work(async { loop {
                let tick = tokio::select! {biased;
                    _=stopping.cancelled()=>break ErrorKind::Cancelled,
                    result=reconciliations.tick(&mut peer,&owned_native,&owned_slots)=>result,
                };
                if let Err(error) = tick {
                    break error.kind;
                }
                let tick = tokio::select! {biased;_=stopping.cancelled()=>break ErrorKind::Cancelled,result=events.tick(&mut peer,&owned_slots)=>result};
                if let Err(error) = tick {
                    break error.kind;
                }
                let now = tokio::time::Instant::now();
                if stopping.is_cancelled() {
                    break ErrorKind::Cancelled;
                }
                if let Err(error)=expire_requests(&mut active,&mut late,&peer,&owned_media.routes,now) {
                    break error.kind;
                }
                let next_deadline = active.iter().chain(&late)
                    .map(|p| p.observe_until.unwrap_or(p.exchange.deadline)).min();
                // Fair selection keeps both packet directions and control live.
                tokio::select! {
                    _=stopping.cancelled()=>break ErrorKind::Cancelled,
                    result=&mut media_task=>{
                        media_joined=true;
                        match result {Ok(kind)=>break kind, Err(_)=>{media_join_failed=true;break ErrorKind::Protocol;}}
                    },
                    _=tokio::time::sleep_until(next_deadline.unwrap_or_else(||now+Duration::from_secs(60))), if next_deadline.is_some()=>continue,
                    _=reconciliations.wait(&owned_slots,&owned_abandoned)=>{},
                    _=events.wait(&owned_slots,&owned_abandoned)=>{},
                    frame=peer.receive_owned_frame()=> {
                        let frame = match frame { Ok(frame)=>frame, Err(error)=>break Error::transport(error,None).kind };
                        if matches!(frame.kind(), "auth.bye" | "identity.assurance-changed") {
                            break ErrorKind::Authentication;
                        }
                        let received_at=tokio::time::Instant::now();
                        if let Err(error)=expire_requests(&mut active,&mut late,&peer,&owned_media.routes,received_at) {
                            break error.kind;
                        }
                        match video_epochs::frame(&owned_native,&owned_media,&frame) {Ok(true)=>continue,Ok(false)=>(),Err(error)=>break error.kind}
                        if owned_invitations.frame(&frame) {continue;}
                        reconciliations.notice(&frame);
                        if owned_operations.frame(&frame) {continue;}
                        match events.frame(&mut peer,&frame) {Ok(true)=>continue,Ok(false)=>(),Err(error)=>break error.kind}
                        match owned_data.frame(&owned_native,&owned_media.routes,&frame) {Ok(true)=>continue,Ok(false)=>(),Err(error)=>break error.kind}
                        let reconciliation=tokio::select! {biased;_=stopping.cancelled()=>break ErrorKind::Cancelled,result=reconciliations.frame(&mut peer,&owned_native,&owned_media,&frame)=>result};
                        match reconciliation {Ok(true)=>continue,Ok(false)=>(),Err(error)=>break error.kind}
                        match reconciliations.hint(&owned_native,&frame) {Ok(true)=>continue,Ok(false)=>(),Err(error)=>break error.kind}
                        if frame.kind()=="connection.offer" {
                            // A delayed callback belongs to the exact original
                            // offer. Validate an expired initial negotiation
                            // before discarding it, without signing an answer
                            // or lending its callback to a retried request.
                            let original=frame.original()["payload"]["substrate_setup"]["offer_id"].as_str();
                            if let Some(index)=late.iter().position(|p|p.native.is_some() && original==Some(p.exchange.id.as_str())) {
                                if let Err(error)=late[index].native.as_ref().unwrap().setup.confirmation(&frame) {
                                    break error.kind;
                                }
                                late.swap_remove(index);
                                continue;
                            }
                            if let Some(index)=session_offers::callback_index(&active,original,&frame) {
                                let until=active[index].exchange.deadline;
                                let result=tokio::select! { biased;
                                    _=stopping.cancelled()=>break ErrorKind::Cancelled,
                                    result=tokio::time::timeout_at(until,session_offers::confirm(&mut peer,&active[index],&frame,&owned_native,&owned_media))=>result
                                };
                                let confirmation=match result {Ok(Ok(selected))=>selected,Ok(Err(error))=>break error.kind,Err(_)=>break ErrorKind::Deadline};
                                let pending=active.swap_remove(index);
                                if let Some(value)=confirmation {
                                    let offer=pending.native.as_ref().expect("native callback");
                                    if let Err(error)=offer.publish(&owned_native,&owned_media,value){break error.kind;}
                                }
                                continue;
                            }
                        }
                        if frame.kind()=="connection.offer" {
                            let is_reconfiguration=|p:&InFlight|p.control.as_ref().is_some_and(|(intent,_)|intent["action"]=="codec-renegotiate" || p.key.as_ref().is_some_and(|k|super::selections::is_command(&k.command))) && p.key.as_ref().is_some_and(|k|frame.scope(crate::canonical::Scope::Operation)==Some(k.operation_id.as_str()));
                            let exact=active.iter().position(|p|is_reconfiguration(p) && p.key.as_ref().and_then(|k|k.scope.connection_id.as_ref()).map(ConnectionId::as_str)==frame.scope(crate::canonical::Scope::Connection));
                            let index=exact.or_else(||{let mut ids=active.iter().enumerate().filter(|(_,p)|is_reconfiguration(p));let first=ids.next().map(|(i,_)|i);if ids.next().is_none(){first}else{None}});
                            if let Some(index)=index {
                                let pending=&active[index];let key=pending.key.as_ref().expect("codec key");let (intent,expected)=pending.control.as_ref().expect("codec intent");
                                let answer=match if super::selections::is_command(&key.command) {selections::prepare(&owned_native,key,intent,*expected,&pending.exchange.id,&frame)}else{codecs::prepare(&owned_native,key,intent,*expected,&pending.exchange.id,&frame)}{Ok(v)=>v,Err(e)=>break e.kind};
                                let root=key.scope.command(Some(&key.operation_id));let until=pending.exchange.deadline;
                                let result=tokio::select! {biased;_=stopping.cancelled()=>break ErrorKind::Cancelled,r=tokio::time::timeout_at(until,peer.answer_connection_offer(&frame,answer,&root))=>r};
                                match result {Ok(Ok(_))=>(),Ok(Err(error))=>break Error::transport(error,Some(key)).kind,Err(_)=>break ErrorKind::Deadline};
                                continue;
                            }
                        }
                        let reconciliation=tokio::select! {biased;_=stopping.cancelled()=>break ErrorKind::Cancelled,result=reconciliations.offer(&mut peer,&owned_native,&owned_slots,&frame)=>result};
                        match reconciliation {Ok(true)=>continue,Ok(false)=>(),Err(error)=>break error.kind}
                        let reply_id=crate::canonical::exchange::reply_to(&frame);
                        let pending_list = if late.iter().any(|pending|reply_id==Some(pending.exchange.id.as_str())) {
                            &mut late
                        } else { &mut active };
                        let index = pending_list.iter().position(|pending| reply_id == Some(pending.exchange.id.as_str()));
                        if let Some(index) = index {
                            let native_answer=pending_list[index].native.is_some() && frame.kind()=="connection.answer";
                            if native_answer {
                                let pending=&mut pending_list[index];
                                if let Err(error)=pending.native.as_mut().expect("native pending").setup.answer(&frame,&pending.exchange.id){break error.kind;}
                            }
                            let native_frame=native_answer.then(||frame.clone());
                            let ending = pending_list[index].key.as_ref()
                                .filter(|k| k.command=="connection.end" && frame.kind()=="operation.updated")
                                .map(|k| (k.clone(),frame.clone()));
                            let updating=pending_list[index].control.as_ref().zip(pending_list[index].key.as_ref())
                                .filter(|(_,key)|key.command!="session.end" && frame.kind()=="operation.updated")
                                .map(|((intent,expected),key)|(key.clone(),intent.clone(),*expected,frame.clone()));
                            let until=pending_list[index].observe_until;
                            let accepted=peer.accept_exchange_frame_at(&mut pending_list[index].exchange,frame,received_at,until);
                            if accepted.is_ok() {
                                if let Some((key,frame))=ending {
                                    if let Err(error)=observe_end(&owned_native,&owned_media,&key,&frame){break error.kind;}
                                }
                                if let Some((key,intent,expected,frame))=updating {
                                    let observed = if super::selections::is_command(&key.command) {
                                        selections::observe(&owned_native,&owned_media,&key,Some(expected),&frame)
                                    } else {
                                        controls::observe(&owned_native,&owned_media,&key,&intent,expected,&frame)
                                    };
                                    if let Err(error) = observed {break error.kind;}
                                }
                            }
                            match accepted {
                                Ok(true)=> {
                                    let pending=pending_list.swap_remove(index);
                                    pending.finish(&owned_native,&owned_media,&owned_data,&owned_offers);
                                }
                                Ok(false)=>{
                                    if let Some(frame)=native_frame {
                                        let pending=&mut pending_list[index];
                                        if let Some(reply)=pending.reply.take(){let _=reply.send(Ok(ReplyBatch{request_id:pending.exchange.id.clone(),frames:vec![frame]}));}
                                    }
                                },
                                Err(error)=>break Error::transport(error,None).kind,
                            }
                        } else if let Err(error)=peer.retain_unmatched_frame(frame) {
                            break Error::transport(error,None).kind;
                        }
                    }
                    command=receiver.recv()=> {
                        let command=match command {Some(command)=>command,None=>break ErrorKind::Cancelled};
                        // Cancellation/deadline while queued never becomes a write.
                        if command.reply.is_closed() || command.signal.is_cancelled()
                            || tokio::time::Instant::now() >= command.expires {
                            let kind=if tokio::time::Instant::now() >= command.expires {ErrorKind::Deadline}else{ErrorKind::Cancelled};
                            let _=command.reply.send(Err(Error::request(kind,command.key.as_ref(),false)));
                            continue;
                        }
                        if (command.kind=="connection.update" && command.payload["action"]=="codec-renegotiate") || super::selections::is_command(&command.kind) {
                            let busy=match owned_native.lock(){Ok(cache)=>command.key.as_ref().is_some_and(|key|key.scope.connection_id.as_ref().and_then(|id|cache.get(id)).and_then(|entry|entry.prepared.as_ref()).is_some_and(|p|!p.belongs_to(key))),Err(_)=>break ErrorKind::Protocol};
                            let busy=busy || command.key.as_ref().is_some_and(|key|reconciliations.busy(key));
                            if busy {let _=command.reply.send(Err(Error::request(ErrorKind::Conflict,command.key.as_ref(),false)));continue;}
                        }
                        let data_check=data::send_key(&command.kind,&command.scope,&command.payload).and_then(|key|match key {Some(key)=>data::check_send(&owned_native,&key,&command.payload),None=>Ok(())});
                        if let Err(error)=data_check {let _=command.reply.send(Err(Error::request(error.kind,command.key.as_ref(),false)));continue;}
                        if let Some(offer)=&command.native {
                            if offer.withdrawn() {
                                let _=command.reply.send(Err(Error::request(ErrorKind::Cancelled,command.key.as_ref(),false)));
                                continue;
                            }
                            let count=match owned_native.lock(){Ok(cache)=>cache.len(),Err(_)=>break ErrorKind::Protocol};
                            if count+active.iter().chain(&late).filter(|p|p.native.is_some()).count()>=NATIVE_CONNECTION_CAPACITY {
                                let _=command.reply.send(Err(Error::request(ErrorKind::Configuration,command.key.as_ref(),false)));
                                continue;
                            }
                        }
                        if let Some(inbox)=&command.events {if let Err(error)=events.can_start(inbox){let _=command.reply.send(Err(error));continue;}}
                        let control=if command.kind=="session.end" || super::selections::is_command(&command.kind) || command.kind=="connection.update" && (connect_protocol::native_gates::is_gate(&command.payload) || command.payload["action"]=="quality" || command.payload["action"]=="codec-renegotiate") {
                            command.scope.expected_revision.map(|revision|(command.payload.clone(),revision))
                        } else {None};
                        // A finite journal check has no live inbox, but cannot start
                        // writing after its original request deadline either.
                        let deadline = if command.events.is_some() {
                            Some(ReadDeadline::Lease(command.expires))
                        } else if command.kind == "conversation.subscribe" {
                            Some(ReadDeadline::Submit(command.expires))
                        } else {
                            None
                        };
                        // Only explicit close may interrupt a started write. Local caller
                        // cancellation leaves its correlation/limits/deadline owned here.
                        let mut sent=false;
                        let result=tokio::select! { biased;
                            _=stopping.cancelled()=>None,
                            result=peer.begin_exchange_until(&command.kind,command.payload,command.scope,&mut sent,deadline)=>Some(result)
                        };
                        let Some(result)=result else {
                            interrupted=Some((command.key,command.reply,sent));
                            break ErrorKind::Cancelled;
                        };
                        match result {
                            Ok(None)=> {
                                let _=command.reply.send(Err(Error::request(ErrorKind::Deadline,command.key.as_ref(),false)));
                            }
                            Ok(Some(exchange))=>{if let Some(inbox)=command.events {events.start(exchange,inbox,command.reply,command.slot);continue;}if let Some(key)=command.key.as_ref() {if let Err(error)=reconciliations::issued(&owned_native,key) {break error.kind;}}active.push(InFlight {observe_until:None,exchange,key:command.key,reply:Some(command.reply),native:command.native,control,_slot:command.slot})},
                            Err(error)=> {
                                interrupted=Some((command.key,command.reply,sent));
                                break Error::transport(error,None).kind;
                            }
                        }
                    }
                }
                tokio::task::consume_budget().await;
            }}).await;
            // Fence a definitive control failure immediately. The media reader
            // also cancels this token to interrupt a blocked write, so cancellation
            // alone cannot establish the failure retained for late waiters.
            let mut control_failure = work.as_ref().copied().unwrap_or(ErrorKind::Protocol);
            if matches!(
                control_failure,
                ErrorKind::TransportUncertain | ErrorKind::Deadline
            ) {
                // Any control path can see the close before the signed cause. A
                // request deadline never outlasts this peer's authority, so the
                // two can also expire together.
                let cause = peer
                    .with_owned_signaling_cause(crate::ClientError::Transport)
                    .await;
                let cause = Error::transport(cause, None).kind;
                if cause == ErrorKind::Authentication
                    || control_failure == ErrorKind::TransportUncertain
                {
                    control_failure = cause;
                }
            }
            if control_failure != ErrorKind::Cancelled {
                owned_closed.record(control_failure);
                owned_operations.end(control_failure);
            }
            // Every path, including a caught control panic, retains the SAME
            // child until its queue is settled and original handle joined.
            peer.close();
            stopping.cancel();
            let media_failure = if media_joined {
                None
            } else {
                match (&mut media_task).await {
                    Ok(kind) => Some(kind),
                    Err(_) => {
                        media_join_failed = true;
                        Some(ErrorKind::Protocol)
                    }
                }
            };
            let failure = if control_failure == ErrorKind::Cancelled {
                let cause = media_failure.unwrap_or(control_failure);
                owned_operations.end(cause);
                cause
            } else {
                control_failure
            };
            owned_closed.close(failure);
            owned_media.end();
            owned_data.end();
            owned_invitations.end(failure);
            events.end(failure);
            owned_slots.close();
            // Retire the physical peer on an incomplete exchange, preserving all
            // submitted logical IDs. Unwritten queued commands remain unsubmitted.
            peer.close();
            if let Some((key, reply, sent)) = interrupted {
                let _ = reply.send(Err(Error::ended(failure, key.as_ref(), sent)));
            }
            for pending in active {
                if let Some(reply) = pending.reply {
                    let _ = reply.send(Err(Error::ended(failure, pending.key.as_ref(), true)));
                }
            }
            receiver.close();
            while let Some(command) = receiver.recv().await {
                let _ = command
                    .reply
                    .send(Err(Error::ended(failure, command.key.as_ref(), false)));
            }
            let shutdown = peer.shutdown().await;
            if let Err(panic) = work {
                std::panic::resume_unwind(panic);
            }
            if media_join_failed {
                return Err(crate::ClientError::Transport);
            }
            shutdown
        });
        Ok(Arc::new(Self {
            authority_expires,
            records,
            invitations,
            operations,
            requests,
            stop,
            closed,
            slots,
            abandoned,
            native,
            offers,
            media,
            data,
            media_requests,
            task: Mutex::new(Some(task)),
        }))
    }
    pub(super) fn reconciliation(
        &self,
        id: &ConnectionId,
        sid: &SessionId,
        cid: &ConversationId,
    ) -> Result<Option<NativeReconciliation>> {
        let cache = self
            .native
            .lock()
            .map_err(|_| Error::local(ErrorKind::Protocol))?;
        match cache.get(id) {
            Some(entry) if &entry.session == sid && &entry.conversation == cid => Ok((!entry
                .ended)
                .then(|| entry.reconciliation.clone())
                .flatten()),
            Some(_) => Err(Error::local(ErrorKind::Protocol)),
            None => Ok(None),
        }
    }
    pub(super) fn observe_selector(
        &self,
        key: &OperationKey,
        frame: &crate::canonical::Envelope,
    ) -> Result<()> {
        selections::observe(&self.native, &self.media, key, None, frame)
    }
    pub(super) fn observe_reconciliation(&self, key: &OperationKey, p: &Value) -> Result<()> {
        reconciliations::observe(&self.native, &self.media, key, p)
    }
    pub(super) fn media_stats(&self) -> Result<MediaStats> {
        self.media.stats()
    }
    pub(super) async fn receive_media(
        &self,
        key: &streams::StreamKey,
        options: RequestOptions,
    ) -> Result<MediaPacket> {
        options.validate()?;
        if self.closed.is_closed() {
            return Err(self.closed.error(None, false));
        }
        let binding = self
            .media
            .routes
            .get_for_receive(key)
            .map_err(|e| Error::request(e.kind, None, false))?;
        if binding.binding.stream.stream_local_id.is_none()
            || !matches!(
                binding.binding.stream.direction,
                Direction::Recvonly | Direction::Sendrecv
            )
        {
            return Err(Error::request(ErrorKind::Unsupported, None, false));
        }
        let signal = options.signal.clone();
        let result = self.media.receive(key, options).await;
        self.closed.explain(result, signal.is_cancelled())
    }
    pub(super) async fn send_media(
        &self,
        key: streams::StreamKey,
        packet: MediaPacket,
        options: RequestOptions,
    ) -> Result<LocalMediaSubmission> {
        options.validate()?;
        if options.signal.is_cancelled() {
            return Err(Error::media(ErrorKind::Cancelled, false));
        }
        if self.closed.is_closed() {
            return Err(self.closed.media_error(false));
        }
        let expires = self.media_deadline(&options);
        // Encode ONCE under the exact current binding, before channel capacity
        // can wait. No queued command can adopt a later hop/generation/gate.
        let encoded = media_admission::Encoded::capture(&self.media.routes, &key, &packet)?;
        self.queue_media(MediaSend::Packet(encoded), options, expires)
            .await
    }
    pub(super) async fn request_keyframe(
        &self,
        key: streams::StreamKey,
        options: RequestOptions,
    ) -> Result<LocalMediaSubmission> {
        options.validate()?;
        if options.signal.is_cancelled() {
            return Err(Error::media(ErrorKind::Cancelled, false));
        }
        if self.closed.is_closed() {
            return Err(self.closed.media_error(false));
        }
        let expires = self.media_deadline(&options);
        let route = self.media.routes.get_for_packet_send(&key)?;
        let target = self.media.keyframe_target(&key)?;
        self.queue_media(MediaSend::Keyframe { route, target }, options, expires)
            .await
    }
    pub(super) async fn receive_video_feedback(
        &self,
        key: &streams::StreamKey,
        options: RequestOptions,
    ) -> Result<VideoKeyframeRequest> {
        options.validate()?;
        if self.closed.is_closed() {
            return Err(self.closed.media_error(false));
        }
        self.media.routes.get_for_receive(key)?;
        let signal = options.signal.clone();
        let result = self.media.receive_feedback(key, options).await;
        self.closed.explain(result, signal.is_cancelled())
    }
    pub(super) fn video_feedback_is_current(
        &self,
        key: &streams::StreamKey,
        request: &VideoKeyframeRequest,
    ) -> Result<bool> {
        if self.closed.is_closed() {
            return Ok(false);
        }
        let binding = match self.media.routes.get(key) {
            Ok(b) => b,
            Err(_) => return Ok(false),
        };
        if !matches!(
            binding.binding.stream.direction,
            Direction::Sendonly | Direction::Sendrecv
        ) {
            return Ok(false);
        }
        self.media.feedback_is_current(key, request)
    }
    fn media_deadline(&self, options: &RequestOptions) -> tokio::time::Instant {
        let now = tokio::time::Instant::now();
        let authority = (self.authority_expires - chrono::Utc::now())
            .to_std()
            .unwrap_or_default();
        now + options
            .timeout
            .min(Duration::from_millis(200))
            .min(authority)
    }
    async fn queue_media(
        &self,
        packet: MediaSend,
        options: RequestOptions,
        expires: tokio::time::Instant,
    ) -> Result<LocalMediaSubmission> {
        let permit = tokio::select! {biased;
            _=options.signal.cancelled()=>return Err(Error::media(ErrorKind::Cancelled,false)),
            result=tokio::time::timeout_at(expires,self.media_requests.reserve())=>result.map_err(|_|Error::media(ErrorKind::Deadline,false))?.map_err(|_|self.closed.media_error(false))?
        };
        let (reply, response) = oneshot::channel();
        permit.send(MediaCommand {
            packet,
            expires,
            signal: options.signal.clone(),
            reply,
        });
        tokio::select! {biased;
            _=options.signal.cancelled()=>Err(Error::media(ErrorKind::Cancelled,true)),
            result=tokio::time::timeout_at(expires,response)=>result.map_err(|_|Error::media(ErrorKind::Deadline,true))?.map_err(|_|self.closed.media_error(true))?
        }
    }
    pub(super) fn native_negotiation(
        &self,
        id: &ConnectionId,
        sid: &SessionId,
        cid: &ConversationId,
    ) -> Result<Option<NativeNegotiation>> {
        if self.closed.is_closed() {
            return Err(self.closed.media_error(false));
        }
        let cache = self
            .native
            .lock()
            .map_err(|_| Error::local(ErrorKind::Protocol))?;
        match cache.get(id) {
            Some(entry) if &entry.session == sid && &entry.conversation == cid => {
                Ok((!entry.ended).then(|| entry.selected.clone()))
            }
            Some(_) => Err(Error::local(ErrorKind::Protocol)),
            None => Ok(None),
        }
    }
    pub(super) fn retire_connection(&self, key: &OperationKey) -> Result<()> {
        retire_native(&self.native, &self.media, key)
    }
    pub(super) fn retire_transition(&self, key: &OperationKey, ids: &[ConnectionId]) -> Result<()> {
        let fail = || Error::request(ErrorKind::Protocol, Some(key), false);
        let cid = key.scope.conversation_id.as_ref().ok_or_else(fail)?;
        let sid = key.scope.session_id.as_ref().ok_or_else(fail)?;
        retire_scoped(
            &self.native,
            &self.media,
            ids.iter().map(|id| (cid, sid, id)),
        )
    }
    pub(super) fn retire_snapshot(&self, snapshot: &snapshot::Snapshot) -> Result<()> {
        let retired = snapshot
            .connections
            .values()
            .filter(|c| c.state == "retired")
            .map(|c| (&c.conversation_id, &c.session_id, &c.id));
        retire_scoped(&self.native, &self.media, retired)
    }
    pub(super) fn record_selection(
        &self,
        key: &OperationKey,
        out: &connect_protocol::native_streams::SelectionObservation,
    ) -> Result<()> {
        selections::record(&self.native, &self.media, key, out)
    }
    pub(super) fn record_connection_update(
        &self,
        key: &OperationKey,
        observed: &connection_updates::Observed,
    ) -> Result<()> {
        if observed.ice.is_some() {
            return Ok(());
        }
        controls::record(&self.native, &self.media, key, observed)
    }
    pub(super) fn fail_connection_update(&self, key: &OperationKey) -> Result<()> {
        codecs::failed(&self.native, key)
    }
    pub(super) async fn request(
        &self,
        kind: &str,
        payload: Value,
        scope: CommandScope,
        key: Option<&OperationKey>,
        options: RequestOptions,
    ) -> Result<ReplyBatch> {
        self.request_inner(false, None, kind, payload, scope, key, options)
            .await
    }
    pub(super) async fn native_offer(
        &self,
        payload: Value,
        scope: CommandScope,
        key: Option<&OperationKey>,
        options: RequestOptions,
    ) -> Result<ReplyBatch> {
        self.request_inner(true, None, "connection.offer", payload, scope, key, options)
            .await
    }
    async fn request_inner(
        &self,
        native: bool,
        events: Option<Arc<super::events::Inbox>>,
        kind: &str,
        payload: Value,
        scope: CommandScope,
        key: Option<&OperationKey>,
        options: RequestOptions,
    ) -> Result<ReplyBatch> {
        options.validate()?;
        if self.closed.is_closed() {
            return Err(self.closed.error(key, false));
        }
        if options.signal.is_cancelled() {
            return Err(Error::request(ErrorKind::Cancelled, key, false));
        }
        if let Some(stream) = data::send_key(kind, &scope, &payload)
            .map_err(|e| Error::request(e.kind, key, false))?
        {
            data::check_send(&self.native, &stream, &payload)
                .map_err(|e| Error::request(e.kind, key, false))?;
        }
        // Validate before queuing; optional extensions remain original payload data.
        let mut envelope = serde_json::json!({"v":2,"id":"sdk-validation","ts":chrono::Utc::now(),"type":kind,"payload":payload});
        for (field, value) in [
            ("cid", scope.conversation_id.as_ref()),
            ("sid", scope.session_id.as_ref()),
            ("connid", scope.connection_id.as_ref()),
            ("operation_id", scope.operation_id.as_ref()),
        ] {
            if let Some(value) = value {
                envelope[field] = serde_json::json!(value);
            }
        }
        if let Some(revision) = scope.expected_revision {
            envelope["expected_revision"] = serde_json::json!(revision);
        }
        crate::canonical::Envelope::from_value(envelope)
            .map_err(|_| Error::request(ErrorKind::Validation, key, false))?;
        let expires = tokio::time::Instant::now() + options.timeout;
        let pending = events::PendingSlot::new(&self.abandoned);
        let slot = tokio::select! {biased;
            _=options.signal.cancelled()=>return Err(Error::request(ErrorKind::Cancelled,key,false)),
            result=tokio::time::timeout_at(expires,self.slots.clone().acquire_owned())=>result.map_err(|_|Error::request(ErrorKind::Deadline,key,false))?.map_err(|_|self.closed.error(key,false))?
        };
        let permit = tokio::select! {biased;
            _=options.signal.cancelled()=>return Err(Error::request(ErrorKind::Cancelled,key,false)),
            result=tokio::time::timeout_at(expires,self.requests.reserve())=>result.map_err(|_|Error::request(ErrorKind::Deadline,key,false))?.map_err(|_|self.closed.error(key,false))?
        };
        let (reply, response) = oneshot::channel();
        let native = native
            .then(|| self.offers.register(key, payload.clone(), scope.clone()))
            .transpose()?;
        permit.send(Command {
            events,
            slot,
            native,
            kind: kind.to_owned(),
            payload,
            scope,
            key: key.cloned(),
            expires,
            signal: options.signal.clone(),
            reply,
        });
        pending.published();
        // Acceptance is conservatively uncertain once ownership entered the queue.
        tokio::select! { biased;
            _=options.signal.cancelled()=>Err(Error::request(ErrorKind::Cancelled,key,true)),
            result=tokio::time::timeout_at(expires,response)=>result.map_err(|_|Error::request(ErrorKind::Deadline,key,true))?.map_err(|_|self.closed.error(key,true))?
        }
    }
    pub(super) async fn close(&self, options: RequestOptions) -> Result<()> {
        options.validate()?;
        self.closed.close(ErrorKind::Cancelled);
        self.operations.end(ErrorKind::Cancelled);
        self.stop.cancel();
        let expires = tokio::time::Instant::now() + options.timeout;
        let mut task = tokio::select! { biased;
            _=options.signal.cancelled()=>return Err(Error::request(ErrorKind::CleanupIncomplete,None,false)),
            result=tokio::time::timeout_at(expires,self.task.lock())=>result.map_err(|_|Error::request(ErrorKind::CleanupIncomplete,None,false))?
        };
        if let Some(join) = task.as_mut() {
            // Borrow rather than take the join handle: timeout retains future joinability.
            let joined = tokio::select! {biased;
                _=options.signal.cancelled()=>return Err(Error::request(ErrorKind::CleanupIncomplete,None,false)),
                result=tokio::time::timeout_at(expires,join)=>result
            };
            match joined {
                Ok(result) => {
                    *task = None;
                    result
                        .map_err(|_| Error::request(ErrorKind::CleanupIncomplete, None, false))?
                        .map_err(|_| Error::request(ErrorKind::CleanupIncomplete, None, false))?;
                }
                Err(_) => return Err(Error::request(ErrorKind::CleanupIncomplete, None, false)),
            }
        }
        Ok(())
    }
}

fn observe_end(
    cache: &std::sync::Mutex<NativeCache>,
    media: &media::Inbox,
    key: &OperationKey,
    frame: &crate::canonical::Envelope,
) -> Result<()> {
    let fail = || Error::request(ErrorKind::Protocol, Some(key), true);
    let crate::canonical::Payload::OperationUpdated(update) = frame.payload() else {
        return Err(fail());
    };
    if update.operation_id.as_str() != key.operation_id.as_str()
        || update.revision > 9_007_199_254_740_991
    {
        return Err(fail());
    }
    if serde_json::to_value(update.state).map_err(|_| fail())? == serde_json::json!("completed") {
        connection_controls::validate_end(update.result.as_ref().ok_or_else(fail)?, key)?;
        retire_native(cache, media, key)?;
    }
    Ok(())
}
fn retire_native(
    cache: &std::sync::Mutex<NativeCache>,
    media: &media::Inbox,
    key: &OperationKey,
) -> Result<()> {
    let fail = || Error::request(ErrorKind::Protocol, Some(key), true);
    let cid = key.scope.conversation_id.as_ref().ok_or_else(fail)?;
    let sid = key.scope.session_id.as_ref().ok_or_else(fail)?;
    let conn = key.scope.connection_id.as_ref().ok_or_else(fail)?;
    retire_scoped(cache, media, std::iter::once((cid, sid, conn)))
        .map_err(|e| Error::request(e.kind, Some(key), true))
}

// Publication happens only on a verified terminal control transition. A held
// packet contains the old route and cannot acquire a replacement's authority.
fn retire_scoped<'a>(
    cache: &std::sync::Mutex<NativeCache>,
    media: &media::Inbox,
    retired: impl Iterator<Item = (&'a ConversationId, &'a SessionId, &'a ConnectionId)> + Clone,
) -> Result<()> {
    if retired.clone().next().is_none() {
        return Ok(());
    }
    let mut cache = cache
        .lock()
        .map_err(|_| Error::local(ErrorKind::Protocol))?;
    // Validate the whole observation before removing any local route.
    if retired.clone().any(|(cid, sid, id)| {
        cache
            .get(id)
            .is_some_and(|entry| &entry.session != sid || &entry.conversation != cid)
    }) {
        return Err(Error::local(ErrorKind::Protocol));
    }
    for (_, _, id) in retired {
        if let Some(entry) = cache.get_mut(id).filter(|entry| !entry.ended) {
            retire_entry(media, id, entry)?;
        }
    }
    Ok(())
}

fn retire_entry(
    media: &media::Inbox,
    id: &ConnectionId,
    entry: &mut NativeConnection,
) -> Result<()> {
    media.retire(&entry.conversation, &entry.session, id)?;
    entry.ended = true;
    entry.routing_waiters.changed();
    entry.prepared = None;
    media.routes.publish(id, entry);
    Ok(())
}
