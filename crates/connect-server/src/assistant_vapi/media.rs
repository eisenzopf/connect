//! Current opaque-memory authority covers every public provider audio frame.
use super::*;
pub(super) async fn forward(
    service: &Arc<Service>,
    context: &AssistantProviderContext,
    applied: &Arc<AssistantProviderApplied>,
    socket: &mut Socket,
    native: &mut PublicNativeAudio,
    stop: &CancellationToken,
    updates: &mut mpsc::Receiver<UpdateRequest>,
    status: &watch::Sender<AssistantVapiStatus>,
    ended: &mut bool,
    capture: &mut Option<crate::agent_observations::Capture>,
) -> Result<bool> {
    let mut queue = crate::private_vapi::AudioQueue::default();
    // PCMU frame pacing only. Authority has its own event and exact deadline.
    let mut tick = tokio::time::interval(Duration::from_millis(20));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut guard = memory_read(service, context, applied).await?;
    loop {
        tokio::select! {biased;
            _=stop.cancelled()=>return Ok(false),
            _=guard.changed()=>{
                drop(guard);
                queue=crate::private_vapi::AudioQueue::default();
                guard=memory_read(service,context,applied).await?;
            },
            request=updates.recv()=>match request {
                Some(request)=>{
                    drop(guard);
                    queue=crate::private_vapi::AudioQueue::default();
                    updates::process(service,context,applied,socket,stop,status,ended,capture,request).await?;
                    guard=memory_read(service,context,applied).await?;
                },None=>return Ok(false)
            },
            _=tick.tick()=>{
                if guard.current() {
                    native.send_pcmu(&queue.frame(tokio::time::Instant::now()))
                        .map_err(|_|problem_error("assistant-native-ended"))?;
                }
            },
            packet=native.receive_pcmu()=>{
                let packet=match packet {
                    Ok(packet)=>packet,
                    Err(connect_client::ClientError::Timeout)=>continue,
                    Err(_)=>return Err(problem_error("assistant-native-ended")),
                };
                if guard.current() {
                    current_io(&guard,async {
                        tokio::time::timeout(Duration::from_millis(100),socket.send(Message::Binary(packet.into())))
                            .await.map_err(|_|problem_error("provider-media-timeout"))?
                            .map_err(|_|problem_error("provider-media-ended"))
                    }).await?;
                }
            },
            frame=socket.next()=>match frame {
                Some(Ok(Message::Binary(bytes)))=>{
                    if guard.current() {
                        queue.push(&bytes,tokio::time::Instant::now());
                    }
                },
                Some(Ok(Message::Text(text)))=>{
                    let decoded=rvoip_vapi::decode_agent_event(&text,applied.provider_ref()).map_err(|_|problem_error("provider-event-invalid"))?;
                    if let Some(capture)=capture.as_mut(){capture.observe(&decoded);}
                    if decoded.is_terminal() {return Ok(true);}
                },
                Some(Ok(Message::Close(_)))|None|Some(Err(_))=>return Err(problem_error("provider-media-ended")),
                _=>{},
            }
        }
    }
}
