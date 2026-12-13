//! Exact acknowledgment of an exported context (inline initialization,
//! post-creation export or update).
use super::*;
pub(super) async fn acknowledge(
    socket: &mut Socket,
    content: &str,
    provider_ref: &str,
    mut capture: Option<&mut crate::agent_observations::Capture>,
    truncated: &mut bool,
    ended: &mut bool,
    stop: &CancellationToken,
) -> Result<String> {
    loop {
        let frame = tokio::select! {biased;_=stop.cancelled()=>return Err(problem_error("cancelled")),frame=socket.next()=>frame};
        match frame {
            Some(Ok(Message::Text(text))) => {
                let decoded = rvoip_vapi::decode_agent_event(&text, provider_ref)
                    .map_err(|_| problem_error("provider-event-invalid"))?;
                if let Some(capture) = capture.as_deref_mut() {
                    capture.observe(&decoded);
                }
                let value: Value = serde_json::from_str(&text)
                    .map_err(|_| problem_error("provider-event-invalid"))?;
                if value["type"] == "conversation-update" {
                    for key in ["messagesOpenAIFormatted", "conversation", "messages"] {
                        for message in value[key].as_array().into_iter().flatten() {
                            if message["role"] != "system" {
                                continue;
                            }
                            if let Some(body) = message["content"].as_str() {
                                if body == content {
                                    return Ok(body.to_owned());
                                }
                                if !body.is_empty() && content.starts_with(body) {
                                    *truncated = true;
                                }
                            }
                        }
                    }
                }
                if decoded.is_terminal() {
                    *ended = true;
                    return Err(problem_error("provider-context-incomplete"));
                }
            }
            Some(Ok(Message::Close(_))) | None => {
                return Err(problem_error("provider-context-incomplete"))
            }
            Some(Err(_)) => return Err(problem_error("provider-context-unconfirmed")),
            _ => {}
        }
    }
}
