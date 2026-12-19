//! Only committed native stream bindings are visible to public media IO.
use super::*;
use arc_swap::ArcSwap;
use std::collections::BTreeMap;

pub(in crate::sdk) struct Route {
    pub(super) binding: media::Binding,
    // Data has no packet handle. Its readers wait on this exact route instead.
    pub(super) data: Option<Arc<data::Signal>>,
    pub(super) generation: Option<(u64, Option<u64>)>,
    active: parking_lot::RwLock<bool>,
    /// Set before `active` clears when the whole connection ended, so a send
    /// that raced the retirement reports the same refusal as a fresh lookup.
    ended: std::sync::atomic::AtomicBool,
    /// Cancelled after `active` clears. A send parked on transport capacity
    /// wakes on it and reports the same refusal as a fresh delivery attempt.
    retired: CancellationToken,
}

impl Route {
    pub(super) fn retirement(&self) -> tokio_util::sync::WaitForCancellationFutureOwned {
        self.retired.clone().cancelled_owned()
    }
    /// The local transport enqueue is synchronous. A cut drains submissions
    /// that already entered this generation before declaring it retired.
    /// A send that loses the race with retirement is refused as
    /// `ResyncRequired`, exactly like a lookup after the connection ended; a
    /// replaced binding on a live connection stays a `Conflict`.
    pub(super) fn deliver<T>(&self, send: impl FnOnce() -> Result<T>) -> Result<T> {
        let current = self
            .active
            .try_read()
            .filter(|active| **active)
            .ok_or_else(|| {
                let ended = self.ended.load(std::sync::atomic::Ordering::Acquire);
                Error::media(
                    if ended {
                        ErrorKind::ResyncRequired
                    } else {
                        ErrorKind::Conflict
                    },
                    false,
                )
            })?;
        let result = send();
        drop(current);
        result
    }
}

struct ConnectionRoutes {
    conversation: ConversationId,
    session: SessionId,
    ended: bool,
    streams: BTreeMap<StreamId, Arc<Route>>,
}

#[derive(Default)]
pub(in crate::sdk) struct Routes {
    connections: ArcSwap<BTreeMap<ConnectionId, Arc<ConnectionRoutes>>>,
}

impl Routes {
    pub(super) fn has_admitted_media(&self) -> bool {
        self.connections.load().values().any(|connection| {
            connection
                .streams
                .values()
                .any(|route| route.binding.stream.stream_local_id.is_some())
        })
    }
    pub(super) fn get(&self, key: &streams::StreamKey) -> Result<Arc<Route>> {
        self.lookup(key, ErrorKind::Unsupported)
    }

    pub(super) fn get_for_packet_send(&self, key: &streams::StreamKey) -> Result<Arc<Route>> {
        self.lookup(key, ErrorKind::ResyncRequired)
    }

    pub(super) fn get_for_receive(&self, key: &streams::StreamKey) -> Result<Arc<Route>> {
        self.lookup(key, ErrorKind::ResyncRequired)
    }

    fn lookup(&self, key: &streams::StreamKey, ended: ErrorKind) -> Result<Arc<Route>> {
        let snapshot = self.connections.load();
        let connection = snapshot
            .get(&key.connection_id)
            .ok_or_else(|| Error::media(ErrorKind::Unsupported, false))?;
        if connection.session != key.session_id || connection.conversation != key.conversation_id {
            return Err(Error::media(ErrorKind::Validation, false));
        }
        if connection.ended {
            return Err(Error::media(ended, false));
        }
        connection
            .streams
            .get(&key.stream_id)
            .cloned()
            .ok_or_else(|| Error::media(ErrorKind::Unsupported, false))
    }

    // All control publishers for this SDK client own the same NativeCache
    // writer. Packet sends, receives and feedback never acquire that writer.
    pub(super) fn publish(&self, id: &ConnectionId, entry: &NativeConnection) {
        let before = self.connections.load();
        let previous = before.get(id);
        let mut streams = BTreeMap::new();
        if !entry.ended {
            for original in &entry.selected.streams {
                let gate = entry.gates.get(&original.id);
                let generation = entry
                    .generations
                    .get(&original.id)
                    .map(|n| (*n, gate.map(controls::LocalGate::stamp)));
                let mut stream = original.clone();
                if let Some(gate) = gate {
                    stream.direction = gate.direction(stream.direction);
                }
                let binding = media::Binding {
                    stream,
                    clock: entry.selected.source_clock,
                };
                let old = previous
                    .filter(|p| p.conversation == entry.conversation && p.session == entry.session)
                    .and_then(|p| p.streams.get(&original.id));
                let same = old.filter(|route| {
                    route.generation == generation
                        && media_admission::same_binding(&route.binding, &binding)
                });
                let route = same.cloned().unwrap_or_else(|| {
                    Arc::new(Route {
                        data: (original.medium == Medium::Data
                            && matches!(
                                binding.stream.direction,
                                Direction::Recvonly | Direction::Sendrecv
                            ))
                        .then(|| old.and_then(|r| r.data.clone()).unwrap_or_default()),
                        binding,
                        generation,
                        active: parking_lot::RwLock::new(true),
                        ended: std::sync::atomic::AtomicBool::new(false),
                        retired: CancellationToken::new(),
                    })
                });
                streams.insert(original.id.clone(), route);
            }
        }
        if let Some(old) = previous {
            for (stream, route) in &old.streams {
                if !streams
                    .get(stream)
                    .is_some_and(|new| Arc::ptr_eq(new, route))
                {
                    if entry.ended {
                        route
                            .ended
                            .store(true, std::sync::atomic::Ordering::Release);
                    }
                    *route.active.write() = false;
                    route.retired.cancel();
                    if let Some(signal) = &route.data {
                        let continuous = streams
                            .get(stream)
                            .and_then(|new| new.data.as_ref())
                            .is_some_and(|next| Arc::ptr_eq(signal, next));
                        signal.reconfigured(continuous);
                    }
                }
            }
        }
        let mut next = (**before).clone();
        next.insert(
            id.clone(),
            Arc::new(ConnectionRoutes {
                session: entry.session.clone(),
                conversation: entry.conversation.clone(),
                ended: entry.ended,
                streams,
            }),
        );
        self.connections.store(Arc::new(next));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::Ordering;

    fn route() -> Route {
        Route {
            binding: media::Binding {
                stream: NegotiatedStream {
                    id: "audio".parse().unwrap(),
                    medium: Medium::Audio,
                    direction: Direction::Sendrecv,
                    codec: serde_json::json!({"name":"PCMU"}),
                    stream_local_id: Some(1),
                },
                clock: false,
            },
            data: None,
            generation: None,
            active: parking_lot::RwLock::new(true),
            ended: std::sync::atomic::AtomicBool::new(false),
            retired: CancellationToken::new(),
        }
    }

    #[test]
    fn a_send_that_races_connection_end_matches_the_ended_lookup_refusal() {
        let live = route();
        assert_eq!(live.deliver(|| Ok(7)).unwrap(), 7);
        // Retirement: the connection ended while a sender held this route.
        let retired = route();
        retired.ended.store(true, Ordering::Release);
        *retired.active.write() = false;
        let error = retired
            .deliver(|| -> Result<()> { panic!("retired route reached enqueue") })
            .unwrap_err();
        assert_eq!(error.kind, ErrorKind::ResyncRequired);
        assert_eq!(error.certainty, Certainty::NotSubmitted);
        // The same refusal while the retirement still holds the write lock.
        let racing = route();
        racing.ended.store(true, Ordering::Release);
        let guard = racing.active.write();
        let error = racing
            .deliver(|| -> Result<()> { panic!("racing route reached enqueue") })
            .unwrap_err();
        assert_eq!(error.kind, ErrorKind::ResyncRequired);
        drop(guard);
        // A replaced binding on a live connection stays a conflict.
        let replaced = route();
        *replaced.active.write() = false;
        let error = replaced
            .deliver(|| -> Result<()> { panic!("replaced route reached enqueue") })
            .unwrap_err();
        assert_eq!(error.kind, ErrorKind::Conflict);
    }
}
