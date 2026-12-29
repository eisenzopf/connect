//! Current opaque-memory authority covers every public provider audio frame.
use super::*;
use crate::private_vapi::{AudioQueue, Rights};
use connect_service::AssistantAudioRoute;
use futures_util::FutureExt;

/// The rights to everything this instance remembers, for as long as they last.
fn rights(
    service: &Arc<Service>,
    context: &AssistantProviderContext,
    applied: &Arc<AssistantProviderApplied>,
) -> Rights<AssistantAudioRoute> {
    let (service, context, applied) = (service.clone(), context.clone(), applied.clone());
    Rights::new(move |wait| service.install_assistant_audio(&context, &applied, wait))
}
/// Longest time for new content to leave the socket.
const FLUSH: Duration = Duration::from_secs(5);

/// True once everything given to the socket has left it. A large message can
/// need several round trips, and audio must not wait for them.
async fn flushed(socket: &mut Socket) -> Result<bool> {
    match tokio::time::timeout(Duration::from_millis(2), socket.flush()).await {
        Ok(Ok(())) => Ok(true),
        Ok(Err(_)) => Err(problem_error("provider-media-ended")),
        Err(_) => Ok(false),
    }
}

pub(super) async fn forward(
    service: &Arc<Service>,
    context: &AssistantProviderContext,
    applied: &Arc<AssistantProviderApplied>,
    socket: &mut Socket,
    native: &mut PublicNativeAudio,
    stop: &CancellationToken,
    renew: &CancellationToken,
    updates: &mut mpsc::Receiver<UpdateRequest>,
    status: &watch::Sender<AssistantVapiStatus>,
    ended: &mut bool,
    capture: &mut Option<crate::agent_observations::Capture>,
) -> Result<bool> {
    // Speech from before this call was not meant for it.
    while native
        .receive_pcmu()
        .now_or_never()
        .is_some_and(|packet| packet.is_ok())
    {}
    let mut queue = AudioQueue::default();
    // PCMU frame pacing only. Authority has its own event and exact deadline.
    let mut tick = tokio::time::interval(Duration::from_millis(20));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut rights = rights(service, context, applied);
    // One update at a time. Audio goes on beside it.
    let terminal = AtomicBool::new(false);
    let (wire, mut outbox) = mpsc::channel(1);
    let mut update = None;
    let mut sending: Option<updates::Sending> = None;
    let mut leaving: Option<tokio::time::Instant> = None;
    let result = async {
        loop {
            tokio::select! {biased;
                _=stop.cancelled()=>return Ok(false),
                // Somebody of this group can be heard only by a new call.
                _=renew.cancelled()=>return Err(problem_error(RENEWED)),
                answer=rights.answered()=>answer?,
                result=async{update.as_mut().expect("guarded").await}, if update.is_some()=>{
                    update=None;
                    sending=None;
                    result?;
                },
                request=updates.recv(), if update.is_none()=>match request {
                    Some(request)=>update=Some(Box::pin(updates::process(service,context,applied,&wire,stop,status,&terminal,request))),
                    None=>return Ok(false),
                },
                Some(mut next)=outbox.recv()=>{
                    // The installed route covers the new content since its export
                    // began, so the read ends here and storage can go on.
                    if let Some((message,read))=next.take() {
                        let fed=tokio::time::timeout(Duration::from_millis(100),socket.feed(message)).await;
                        drop(read);
                        if !matches!(fed,Ok(Ok(()))) {
                            next.finish(Err(problem_error("provider-context-unconfirmed")));
                        } else {
                            leaving=(!flushed(socket).await?).then(||tokio::time::Instant::now()+FLUSH);
                            sending=Some(next);
                        }
                    }
                },
                _=tick.tick()=>{
                    rights.keep();
                    // Audio from the provider leaves under the route it came in on.
                    let queued=queue.frame(tokio::time::Instant::now()).map(|(frame,_)|frame);
                    if queued.is_some() || rights.route().is_some() {
                        native.send_pcmu(&queued.unwrap_or([0xff;160]))
                            .map_err(|_|problem_error("assistant-native-ended"))?;
                    }
                    if let Some(until)=leaving {
                        if flushed(socket).await? {
                            leaving=None;
                        } else if tokio::time::Instant::now()>=until {
                            return Err(problem_error("provider-media-timeout"));
                        }
                    }
                },
                packet=native.receive_pcmu()=>{
                    let packet=match packet {
                        Ok(packet)=>packet,
                        Err(connect_client::ClientError::Timeout)=>continue,
                        Err(_)=>return Err(problem_error("assistant-native-ended")),
                    };
                    // Nothing here waits for storage, and storage does not wait for this
                    // send. Old audio is not kept behind content that is still leaving.
                    if leaving.is_none() && rights.route().is_some() {
                        tokio::time::timeout(Duration::from_millis(100),socket.send(Message::Binary(packet.into())))
                            .await.map_err(|_|problem_error("provider-media-timeout"))?
                            .map_err(|_|problem_error("provider-media-ended"))?;
                    }
                },
                frame=socket.next()=>match frame {
                    Some(Ok(Message::Binary(bytes)))=>{
                        if let Some(route)=rights.route() {
                            queue.push(&bytes,tokio::time::Instant::now(),route.clone());
                        }
                    },
                    Some(Ok(Message::Text(text)))=>{
                        let decoded=rvoip_vapi::decode_agent_event(&text,applied.provider_ref()).map_err(|_|problem_error("provider-event-invalid"))?;
                        if let Some(capture)=capture.as_mut(){capture.observe(&decoded);}
                        let answered=match sending.as_mut() {
                            Some(sending)=>sending.observe(&text)?,
                            None=>false,
                        };
                        if answered {sending=None;}
                        if decoded.is_terminal() {
                            if sending.is_none() {return Ok(true);}
                            terminal.store(true,Ordering::Release);
                            return Err(problem_error("provider-context-incomplete"));
                        }
                    },
                    Some(Ok(Message::Close(_)))|None if sending.is_some()=>return Err(problem_error("provider-context-incomplete")),
                    Some(Ok(Message::Close(_)))|None|Some(Err(_))=>return Err(problem_error("provider-media-ended")),
                    _=>{},
                }
            }
        }
    }
    .await;
    // The audio rights end first. An update still has to record its outcome.
    drop(queue);
    drop(rights);
    drop(outbox);
    if let Some(mut sending) = sending.take() {
        let error = result.as_ref().err().cloned();
        sending.finish(Err(error.unwrap_or_else(|| problem_error("cancelled"))));
    }
    let recorded = match update.take() {
        Some(update) => update.await,
        None => Ok(()),
    };
    *ended |= terminal.load(Ordering::Acquire);
    result.and_then(|end| recorded.map(|()| end))
}
