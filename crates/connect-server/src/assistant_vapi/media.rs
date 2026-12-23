//! Current opaque-memory authority covers every public provider audio frame.
use super::*;
use crate::private_vapi::{AudioQueue, Rights};
use connect_service::AssistantAudioRoute;

/// The rights to everything this instance remembers, for as long as they last.
fn rights(
    service: &Arc<Service>,
    context: &AssistantProviderContext,
    applied: &Arc<AssistantProviderApplied>,
) -> Rights<AssistantAudioRoute> {
    let (service, context, applied) = (service.clone(), context.clone(), applied.clone());
    Rights::new(move |wait| service.install_assistant_audio(&context, &applied, wait))
}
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
    let mut queue = AudioQueue::default();
    // PCMU frame pacing only. Authority has its own event and exact deadline.
    let mut tick = tokio::time::interval(Duration::from_millis(20));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut rights = rights(service, context, applied);
    loop {
        tokio::select! {biased;
            _=stop.cancelled()=>return Ok(false),
            answer=rights.answered()=>answer?,
            request=updates.recv()=>match request {
                Some(request)=>{
                    drop(rights);
                    queue=AudioQueue::default();
                    updates::process(service,context,applied,socket,stop,status,ended,capture,request).await?;
                    rights=self::rights(service,context,applied);
                },None=>return Ok(false)
            },
            _=tick.tick()=>{
                rights.keep();
                // Audio from the provider leaves under the route it came in on.
                let queued=queue.frame(tokio::time::Instant::now()).map(|(frame,_)|frame);
                if queued.is_some() || rights.route().is_some() {
                    native.send_pcmu(&queued.unwrap_or([0xff;160]))
                        .map_err(|_|problem_error("assistant-native-ended"))?;
                }
            },
            packet=native.receive_pcmu()=>{
                let packet=match packet {
                    Ok(packet)=>packet,
                    Err(connect_client::ClientError::Timeout)=>continue,
                    Err(_)=>return Err(problem_error("assistant-native-ended")),
                };
                // Nothing here waits for storage, and storage does not wait for this send.
                if rights.route().is_some() {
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
                    if decoded.is_terminal() {return Ok(true);}
                },
                Some(Ok(Message::Close(_)))|None|Some(Err(_))=>return Err(problem_error("provider-media-ended")),
                _=>{},
            }
        }
    }
}
