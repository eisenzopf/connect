//! Bounded per-binding reliable queues never hold up the single control reader.
mod receive;
use super::super::data as api;
use super::*;
use crate::canonical::{Envelope, Scope};
use std::collections::{BTreeMap, VecDeque};
use tokio::sync::Notify;
const PER_STREAM: usize = 32;
const TOTAL_MESSAGES: usize = 256;
const TOTAL_BYTES: usize = 1024 * 1024;
#[derive(Clone, PartialEq)]
struct Binding {
    codec: Value,
    generation: u64,
}
fn binding(cache: &NativeCache, key: &streams::StreamKey, send: bool) -> Result<Binding> {
    let bad = || Error::local(ErrorKind::Unsupported);
    let entry = cache
        .get(&key.connection_id)
        .filter(|e| {
            !e.ended && e.session == key.session_id && e.conversation == key.conversation_id
        })
        .ok_or_else(bad)?;
    let stream = entry
        .selected
        .streams
        .iter()
        .find(|s| s.id == key.stream_id && s.medium == Medium::Data)
        .ok_or_else(bad)?;
    let direction = entry
        .gates
        .get(&key.stream_id)
        .map_or(stream.direction, |g| g.direction(stream.direction));
    if if send {
        !matches!(direction, Direction::Sendonly | Direction::Sendrecv)
    } else {
        !matches!(direction, Direction::Recvonly | Direction::Sendrecv)
    } {
        return Err(bad());
    }
    if !matches!(
        stream.codec["name"].as_str(),
        Some("json" | "text" | "binary")
    ) {
        return Err(bad());
    }
    Ok(Binding {
        codec: stream.codec.clone(),
        generation: *entry.generations.get(&key.stream_id).ok_or_else(bad)?,
    })
}
pub(super) fn send_key(
    kind: &str,
    scope: &CommandScope,
    payload: &Value,
) -> Result<Option<streams::StreamKey>> {
    if kind != "message.send" || scope.session_id.is_none() && scope.connection_id.is_none() {
        return Ok(None);
    }
    let bad = || Error::local(ErrorKind::Validation);
    if scope.expected_revision.is_some() || scope.operation_id.is_none() {
        return Err(bad());
    }
    Ok(Some(streams::StreamKey {
        conversation_id: scope
            .conversation_id
            .as_deref()
            .ok_or_else(bad)?
            .parse()
            .map_err(|_| bad())?,
        session_id: scope
            .session_id
            .as_deref()
            .ok_or_else(bad)?
            .parse()
            .map_err(|_| bad())?,
        connection_id: scope
            .connection_id
            .as_deref()
            .ok_or_else(bad)?
            .parse()
            .map_err(|_| bad())?,
        stream_id: payload["label"]
            .as_str()
            .ok_or_else(bad)?
            .parse()
            .map_err(|_| bad())?,
    }))
}
pub(super) fn check_send(
    cache: &std::sync::Mutex<NativeCache>,
    key: &streams::StreamKey,
    payload: &Value,
) -> Result<()> {
    let original = {
        let cache = cache
            .lock()
            .map_err(|_| Error::local(ErrorKind::Protocol))?;
        binding(&cache, key, true)?
    };
    if payload.get("from").is_some()
        || payload.get("in_reply_to_msg").is_some()
        || payload.get("attachments").is_some()
        || payload["reliability"] != serde_json::json!({"mode":"reliable_ordered"})
    {
        return Err(Error::local(ErrorKind::Validation));
    }
    api::body(
        payload,
        original.codec["name"]
            .as_str()
            .ok_or_else(|| Error::local(ErrorKind::Protocol))?,
    )?;
    let current = cache
        .lock()
        .map_err(|_| Error::local(ErrorKind::Protocol))?;
    if binding(&current, key, true)? == original {
        Ok(())
    } else {
        Err(Error::local(ErrorKind::Unsupported))
    }
}
/// One interval of uninterrupted receive permission on this Stream. A gate
/// loss is permanent for old readers even when its next turn restores exactly
/// the same physical binding. Codec and generation checks remain independent.
#[derive(Default)]
pub(super) struct Signal {
    changed: Arc<Notify>,
    withdrawn: AtomicBool,
}
impl Signal {
    pub(super) fn reconfigured(&self, continuous: bool) {
        if !continuous {
            self.withdrawn.store(true, Ordering::Release);
        }
        self.changed.notify_waiters();
    }
    fn current(&self) -> bool {
        !self.withdrawn.load(Ordering::Acquire)
    }
    fn capture(
        routes: &media_routes::Routes,
        key: &streams::StreamKey,
        binding: &Binding,
    ) -> Result<Arc<Self>> {
        let route = routes.get(key)?;
        route
            .data
            .as_ref()
            .filter(|signal| {
                signal.current()
                    && route.generation.map(|(generation, _)| generation)
                        == Some(binding.generation)
                    && route.binding.stream.codec == binding.codec
            })
            .cloned()
            .ok_or_else(|| Error::request(ErrorKind::Unsupported, None, false))
    }
}

struct Queue {
    binding: Binding,
    items: VecDeque<(ReceivedData, usize)>,
    failed: bool,
    signal: Arc<Signal>,
}
#[derive(Default)]
struct State {
    queues: BTreeMap<streams::StreamKey, Queue>,
    messages: usize,
    bytes: usize,
    ended: bool,
    stats: DataStats,
}
#[derive(Default)]
pub(super) struct Inbox {
    state: std::sync::Mutex<State>,
}
fn prune(state: &mut State, cache: &NativeCache) {
    retain(state, |key, queue| {
        // A temporary local gate is not recovery from a reliable-data gap.
        // Keep the failed identity until its physical generation/format retires.
        if queue.failed
            && cache.get(&key.connection_id).is_some_and(|entry| {
                !entry.ended
                    && entry.conversation == key.conversation_id
                    && entry.session == key.session_id
                    && entry.generations.get(&key.stream_id) == Some(&queue.binding.generation)
                    && entry.selected.streams.iter().any(|stream| {
                        stream.id == key.stream_id
                            && stream.medium == Medium::Data
                            && stream.codec == queue.binding.codec
                    })
            })
        {
            return true;
        }
        queue.signal.current() && binding(cache, key, false).is_ok_and(|b| b == queue.binding)
    });
}

fn retain(state: &mut State, mut keep: impl FnMut(&streams::StreamKey, &Queue) -> bool) {
    state.queues.retain(|key, queue| {
        if keep(key, queue) {
            return true;
        }
        state.messages = state.messages.saturating_sub(queue.items.len());
        state.bytes = state
            .bytes
            .saturating_sub(queue.items.iter().map(|(_, n)| *n).sum::<usize>());
        state.stats.binding_change_drops = state
            .stats
            .binding_change_drops
            .saturating_add(queue.items.len() as u64);
        false
    });
}
impl Inbox {
    pub(super) fn frame(
        &self,
        cache: &std::sync::Mutex<NativeCache>,
        routes: &media_routes::Routes,
        frame: &Envelope,
    ) -> Result<bool> {
        self.frame_with_body(cache, routes, frame, api::body)
    }

    fn frame_with_body(
        &self,
        cache: &std::sync::Mutex<NativeCache>,
        routes: &media_routes::Routes,
        frame: &Envelope,
        body: impl FnOnce(&Value, &str) -> Result<(api::DataPayload, usize)>,
    ) -> Result<bool> {
        if frame.kind() != "message.send"
            || frame.scope(Scope::Connection).is_none()
            || frame.scope(Scope::Reply).is_some()
        {
            return Ok(false);
        }
        let decode = || -> Result<(streams::StreamKey, Binding, Arc<Signal>, ParticipantId, ReceivedData, usize)> {
            let bad = || Error::local(ErrorKind::Validation);
            if frame.scope(Scope::Reply).is_some() || frame.expected_revision().is_some() {
                return Err(bad());
            }
            let key = streams::StreamKey {
                conversation_id: frame.scope(Scope::Conversation).ok_or_else(bad)?.parse()?,
                session_id: frame.scope(Scope::Session).ok_or_else(bad)?.parse()?,
                connection_id: frame.scope(Scope::Connection).ok_or_else(bad)?.parse()?,
                stream_id: frame.original()["payload"]["label"]
                    .as_str()
                    .ok_or_else(bad)?
                    .parse()?,
            };
            let (binding, signal, local) = {
                let cache = cache
                    .lock()
                    .map_err(|_| Error::local(ErrorKind::Protocol))?;
                let selected = binding(&cache, &key, false)?;
                let local = cache.get(&key.connection_id).ok_or_else(bad)?.participant.clone();
                let signal = Signal::capture(routes, &key, &selected)?;
                (selected, signal, local)
            };
            let p = &frame.original()["payload"];
            if p.get("attachments")
                .is_some_and(|a| a.as_array().is_none_or(|a| !a.is_empty()))
                || p.get("in_reply_to_msg").is_some()
                || p.get("reliability")
                    .is_some_and(|r| *r != serde_json::json!({"mode":"reliable_ordered"}))
            {
                return Err(bad());
            }
            if p["to"] != "all"
                && !p["to"]
                    .as_array()
                    .is_some_and(|ids| ids.iter().any(|id| id.as_str() == Some(local.as_str())))
            {
                return Err(bad());
            }
            let (payload, size) = body(p, binding.codec["name"].as_str().ok_or_else(bad)?)?;
            let data = ReceivedData {
                message_id: p["msg_id"].as_str().ok_or_else(bad)?.parse()?,
                operation_id: frame.scope(Scope::Operation).ok_or_else(bad)?.parse()?,
                from: p["from"].as_str().ok_or_else(bad)?.parse()?,
                payload,
            };
            Ok((key, binding, signal, local, data, size))
        };
        // Reliable body decoding can allocate, parse JSON or verify base64.
        // Receive and send RTP owners share the cache and must be able to use
        // their own current binding while this Data frame is being decoded.
        let decoded = decode();
        let cache = cache
            .lock()
            .map_err(|_| Error::local(ErrorKind::Protocol))?;
        let mut state = self
            .state
            .lock()
            .map_err(|_| Error::local(ErrorKind::Protocol))?;
        state.stats.received_frames = state.stats.received_frames.saturating_add(1);
        if state.ended {
            return Ok(true);
        }
        prune(&mut state, &cache);
        let (key, original, signal, participant, data, size) = match decoded {
            Ok(value) => value,
            Err(error) => {
                if error.kind == ErrorKind::Unsupported {
                    state.stats.unowned_frames = state.stats.unowned_frames.saturating_add(1);
                } else {
                    state.stats.malformed_frames = state.stats.malformed_frames.saturating_add(1);
                }
                return Ok(true);
            }
        };
        if !signal.current()
            || !binding(&cache, &key, false).is_ok_and(|current| current == original)
            || !cache
                .get(&key.connection_id)
                .is_some_and(|entry| entry.participant == participant)
        {
            state.stats.unowned_frames = state.stats.unowned_frames.saturating_add(1);
            return Ok(true);
        }
        // There are at most64 owned Connections with32 negotiated Streams each.
        if state.queues.len() >= 2048 && !state.queues.contains_key(&key) {
            return Err(Error::local(ErrorKind::Protocol));
        }
        let full =
            state.messages >= TOTAL_MESSAGES || state.bytes.saturating_add(size) > TOTAL_BYTES;
        let queue = state
            .queues
            .entry(key)
            .or_insert_with(|| Queue::new(original, signal.clone()));
        if queue.failed || queue.items.len() >= PER_STREAM || full {
            queue.failed = true;
            let count = queue.items.len();
            let bytes = queue.items.iter().map(|(_, n)| *n).sum::<usize>();
            queue.items.clear();
            state.messages = state.messages.saturating_sub(count);
            state.bytes = state.bytes.saturating_sub(bytes);
            state.stats.overflow_drops =
                state.stats.overflow_drops.saturating_add(count as u64 + 1);
        } else {
            queue.items.push_back((data, size));
            state.messages += 1;
            state.bytes += size;
            state.stats.accepted_messages = state.stats.accepted_messages.saturating_add(1);
        }
        drop(state);
        drop(cache);
        signal.changed.notify_waiters();
        Ok(true)
    }
}
impl Shared {
    pub(in crate::sdk) async fn receive_data(
        &self,
        key: &streams::StreamKey,
        options: RequestOptions,
    ) -> Result<ReceivedData> {
        let signal = options.signal.clone();
        let result = self
            .data
            .receive(&self.native, &self.media.routes, key, options)
            .await;
        self.closed.explain(result, signal.is_cancelled())
    }
    pub(in crate::sdk) fn data_stats(&self) -> Result<DataStats> {
        let cache = self
            .native
            .lock()
            .map_err(|_| Error::local(ErrorKind::Protocol))?;
        let mut state = self
            .data
            .state
            .lock()
            .map_err(|_| Error::local(ErrorKind::Protocol))?;
        prune(&mut state, &cache);
        Ok(DataStats {
            queued_messages: state.messages,
            queued_bytes: state.bytes,
            ..state.stats
        })
    }
}

#[cfg(test)]
mod tests;
