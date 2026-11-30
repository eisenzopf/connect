//! Only committed native stream bindings are visible to public media IO.
use super::*;
use arc_swap::ArcSwap;
use std::collections::BTreeMap;

pub(in crate::sdk) struct Route {
    pub(super) binding: media::Binding,
    pub(super) generation: Option<(u64, Option<u64>)>,
    active: parking_lot::RwLock<bool>,
}

impl Route {
    /// The local transport enqueue is synchronous. A cut drains submissions
    /// that already entered this generation before declaring it retired.
    pub(super) fn deliver<T>(&self, send: impl FnOnce() -> Result<T>) -> Result<T> {
        let current = self
            .active
            .try_read()
            .filter(|active| **active)
            .ok_or_else(|| Error::media(ErrorKind::Conflict, false))?;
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
                let same = previous
                    .and_then(|p| p.streams.get(&original.id))
                    .filter(|route| {
                        route.generation == generation
                            && media_admission::same_binding(&route.binding, &binding)
                    });
                let route = same.cloned().unwrap_or_else(|| {
                    Arc::new(Route {
                        binding,
                        generation,
                        active: parking_lot::RwLock::new(true),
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
                    *route.active.write() = false;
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
