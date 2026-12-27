//! Signaling publishes stream descriptions. Only media consumers touch packet queues.
use super::*;
use arc_swap::ArcSwap;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc, MutexGuard,
};

#[derive(Clone)]
struct Description {
    binding: Binding,
    video: Option<NativeVideoFeedback>,
    receiver_epoch: Option<Notice>,
    publisher_epoch: Option<Notice>,
    receiver_active: bool,
    publisher_active: bool,
    format_generation: u64,
    receive_reset: u64,
    feedback_reset: u64,
    feedback_open: Arc<parking_lot::RwLock<bool>>,
}

impl Description {
    fn new(stream: &NegotiatedStream, selected: &NativeNegotiation, generation: u64) -> Self {
        Self {
            binding: Binding {
                stream: stream.clone(),
                clock: selected.source_clock,
            },
            video: selected.video_feedback.get(&stream.id).cloned(),
            receiver_epoch: None,
            publisher_epoch: None,
            receiver_active: false,
            publisher_active: false,
            format_generation: generation,
            receive_reset: 0,
            feedback_reset: 0,
            feedback_open: Arc::new(parking_lot::RwLock::new(true)),
        }
    }
    fn direction(&mut self, direction: Direction, generation: u64) {
        self.binding.stream.direction = direction;
        if !matches!(direction, Direction::Recvonly | Direction::Sendrecv) {
            self.receiver_active = false;
            self.receive_reset = generation;
        }
        if !matches!(direction, Direction::Sendonly | Direction::Sendrecv) {
            self.publisher_active = false;
            self.feedback_reset = generation;
        }
    }
    fn queue(&self) -> Queue {
        Queue {
            binding: self.binding.clone(),
            video: self.video.clone(),
            receiver_epoch: self.receiver_epoch.clone(),
            receiver_epoch_active: self.receiver_active,
            publisher_epoch: self.publisher_epoch.clone(),
            feedback: feedback::FeedbackState::default(),
            items: VecDeque::new(),
            gap: 0,
        }
    }
}

#[derive(Default, Clone)]
pub(super) struct Directory {
    streams: BTreeMap<StreamKey, Arc<Description>>,
    pub(super) handles: BTreeMap<u16, StreamKey>,
    retired: std::collections::BTreeSet<StreamKey>,
    generation: u64,
    changed_streams: Vec<StreamKey>,
}

#[derive(Default)]
pub(super) struct Routing {
    writer: Mutex<()>,
    current: ArcSwap<Directory>,
    ended: AtomicBool,
    changed: Notify,
}

impl Inbox {
    #[cfg(test)]
    pub(in crate::sdk) fn hold_route_writer(&self) -> MutexGuard<'_, ()> {
        self.routing.writer.lock().unwrap()
    }

    fn change_routes(&self, change: impl FnOnce(&mut Directory) -> Result<()>) -> Result<()> {
        let _writer = self
            .routing
            .writer
            .lock()
            .map_err(|_| Error::local(ErrorKind::Protocol))?;
        let before = self.routing.current.load();
        let mut next = (**before).clone();
        next.generation = next
            .generation
            .checked_add(1)
            .ok_or_else(|| Error::local(ErrorKind::Protocol))?;
        change(&mut next)?;
        next.changed_streams.clear();
        next.changed_streams.extend(
            before
                .streams
                .keys()
                .filter(|key| !next.streams.contains_key(*key))
                .cloned(),
        );
        next.changed_streams
            .extend(next.streams.iter().filter_map(|(key, spec)| {
                (!before
                    .streams
                    .get(key)
                    .is_some_and(|old| Arc::ptr_eq(old, spec)))
                .then(|| key.clone())
            }));
        if next.changed_streams.is_empty() {
            return Ok(());
        }
        // Only a final feedback send already admitted to this changed route
        // can delay its own retirement. Unchanged streams retain their fence.
        for (key, old) in &before.streams {
            if !next
                .streams
                .get(key)
                .is_some_and(|new| Arc::ptr_eq(&new.feedback_open, &old.feedback_open))
            {
                *old.feedback_open.write() = false;
            }
        }
        self.routing.current.store(Arc::new(next));
        self.routing.changed.notify_one();
        self.changed.notify_waiters();
        Ok(())
    }

    pub(super) fn lock_media(&self) -> Result<MutexGuard<'_, State>> {
        let mut s = self
            .state
            .lock()
            .map_err(|_| Error::local(ErrorKind::Protocol))?;
        if self.routing.ended.load(Ordering::Acquire) {
            if !s.ended {
                s.ended = true;
                s.queues.clear();
                s.bytes = 0;
                s.packets = 0;
            }
            return Ok(s);
        }
        let current = self.routing.current.load();
        if Arc::ptr_eq(&s.applied, &current) {
            return Ok(s);
        }
        s.apply(&current);
        Ok(s)
    }

    pub fn install(
        &self,
        cid: &ConversationId,
        sid: &SessionId,
        conn: &ConnectionId,
        selected: &NativeNegotiation,
    ) -> Result<()> {
        self.change_routes(|d| {
            for stream in &selected.streams {
                let Some(handle) = stream.stream_local_id else {
                    continue;
                };
                let key = StreamKey {
                    conversation_id: cid.clone(),
                    session_id: sid.clone(),
                    connection_id: conn.clone(),
                    stream_id: stream.id.clone(),
                };
                if d.handles.contains_key(&handle) || d.streams.contains_key(&key) {
                    return Err(Error::local(ErrorKind::Protocol));
                }
                d.handles.insert(handle, key.clone());
                d.streams.insert(
                    key,
                    Arc::new(Description::new(stream, selected, d.generation)),
                );
            }
            Ok(())
        })
    }
    pub fn install_epoch(&self, notice: Notice) -> Result<()> {
        self.change_routes(|d| {
            let Some(existing) = d.streams.get_mut(&notice.key) else {
                return Ok(());
            };
            if existing.video.as_ref() != Some(&notice.allocation)
                || !notice.matches_stream(&existing.binding.stream)
            {
                return Ok(());
            }
            let receiver = notice.role == Role::Receiver;
            let previous = if receiver {
                &existing.receiver_epoch
            } else {
                &existing.publisher_epoch
            };
            if previous
                .as_ref()
                .is_some_and(|old| old.history.revision >= notice.history.revision)
            {
                return Ok(());
            }
            let spec = Arc::make_mut(existing);
            if receiver {
                spec.receiver_epoch = Some(notice);
                spec.receiver_active = true;
                spec.feedback_open = Arc::new(parking_lot::RwLock::new(true));
            } else {
                spec.publisher_epoch = Some(notice);
                spec.publisher_active = true;
            }
            Ok(())
        })
    }
    pub fn reconfigure(
        &self,
        cid: &ConversationId,
        sid: &SessionId,
        conn: &ConnectionId,
        selected: &NativeNegotiation,
        directions: &BTreeMap<StreamId, Direction>,
    ) -> Result<()> {
        self.change_routes(|d| {
            let key_for = |id: &StreamId| StreamKey {
                conversation_id: cid.clone(),
                session_id: sid.clone(),
                connection_id: conn.clone(),
                stream_id: id.clone(),
            };
            for stream in &selected.streams {
                if let Some(handle) = stream.stream_local_id {
                    if !directions.contains_key(&stream.id)
                        || d.handles
                            .get(&handle)
                            .is_some_and(|old| old != &key_for(&stream.id))
                    {
                        return Err(Error::local(ErrorKind::Protocol));
                    }
                }
            }
            d.streams.retain(|key, _| {
                &key.conversation_id != cid
                    || &key.session_id != sid
                    || &key.connection_id != conn
                    || selected
                        .streams
                        .iter()
                        .any(|s| s.id == key.stream_id && s.stream_local_id.is_some())
            });
            d.handles.retain(|_, key| {
                &key.conversation_id != cid || &key.session_id != sid || &key.connection_id != conn
            });
            for stream in &selected.streams {
                let Some(handle) = stream.stream_local_id else {
                    continue;
                };
                let key = key_for(&stream.id);
                let old = d.streams.get(&key);
                let same = old.filter(|s| {
                    s.binding.stream.stream_local_id == Some(handle)
                        && s.binding.stream.codec == stream.codec
                        && s.binding.clock == selected.source_clock
                        && s.video.as_ref() == selected.video_feedback.get(&stream.id)
                });
                let direction = directions[&stream.id];
                if same.is_none_or(|old| old.binding.stream.direction != direction) {
                    let mut spec = same
                        .map(|old| (**old).clone())
                        .unwrap_or_else(|| Description::new(stream, selected, d.generation));
                    spec.direction(direction, d.generation);
                    spec.feedback_open = Arc::new(parking_lot::RwLock::new(true));
                    d.streams.insert(key.clone(), Arc::new(spec));
                }
                if d.handles.insert(handle, key).is_some() {
                    return Err(Error::local(ErrorKind::Protocol));
                }
            }
            Ok(())
        })
    }
    pub fn apply_directions(&self, updates: &[(StreamKey, Direction)]) -> Result<()> {
        self.change_routes(|d| {
            for (key, direction) in updates {
                let old = d
                    .streams
                    .get_mut(key)
                    .ok_or_else(|| Error::local(ErrorKind::Protocol))?;
                if old.binding.stream.direction != *direction {
                    let spec = Arc::make_mut(old);
                    spec.direction(*direction, d.generation);
                    spec.feedback_open = Arc::new(parking_lot::RwLock::new(true));
                }
            }
            Ok(())
        })
    }
    pub fn retire(&self, cid: &ConversationId, sid: &SessionId, conn: &ConnectionId) -> Result<()> {
        self.change_routes(|d| {
            let keep = |k: &StreamKey| {
                &k.conversation_id != cid || &k.session_id != sid || &k.connection_id != conn
            };
            d.retired
                .extend(d.streams.keys().filter(|k| !keep(k)).cloned());
            d.streams.retain(|k, _| keep(k));
            d.handles.retain(|_, k| keep(k));
            Ok(())
        })
    }
    pub(in crate::sdk) async fn service_route_changes(&self) -> Result<()> {
        self.routing.changed.notified().await;
        drop(self.lock_media()?);
        Ok(())
    }

    pub fn end(&self) {
        // Called by the media owner at exit and by the parent after joining it.
        self.routing.ended.store(true, Ordering::Release);
        drop(self.lock_media());
        self.changed.notify_waiters();
    }
}
impl State {
    pub(super) fn receive_missing(&self, key: &StreamKey) -> ErrorKind {
        if self.applied.retired.contains(key) {
            ErrorKind::ResyncRequired
        } else {
            ErrorKind::Unsupported
        }
    }

    fn apply(&mut self, current: &Arc<Directory>) {
        let before = std::mem::replace(&mut self.applied, current.clone());
        if before.generation.checked_add(1) == Some(current.generation) {
            for key in &current.changed_streams {
                self.apply_route(key, &before, current);
            }
        } else {
            // The media worker can observe several publications in one turn.
            // The latest per-stream reset stamps retain intervening holds/cuts.
            for key in before
                .streams
                .keys()
                .filter(|k| !current.streams.contains_key(*k))
            {
                self.apply_route(key, &before, current);
            }
            for key in current.streams.keys() {
                self.apply_route(key, &before, current);
            }
        }
    }
    fn apply_route(&mut self, key: &StreamKey, before: &Directory, current: &Directory) {
        let previous = before.streams.get(key);
        let Some(spec) = current.streams.get(key) else {
            if let Some(queue) = self.queues.remove(key) {
                let packets = queue.items.len();
                self.packets -= packets;
                self.bytes -= queue.items.iter().map(|(_, bytes, _)| bytes).sum::<usize>();
                if !current.retired.contains(key) {
                    self.stats.binding_change_drops += packets as u64;
                }
            }
            return;
        };
        if previous.is_some_and(|p| Arc::ptr_eq(p, spec)) {
            return;
        }
        let queue = self
            .queues
            .entry(key.clone())
            .or_insert_with(|| spec.queue());
        let changed = previous.is_some_and(|p| p.format_generation != spec.format_generation);
        let reset = previous.is_some_and(|p| p.receive_reset != spec.receive_reset);
        if changed || reset {
            let packets = queue.items.len();
            self.packets -= packets;
            self.bytes -= queue
                .items
                .drain(..)
                .map(|(_, bytes, _)| bytes)
                .sum::<usize>();
            queue.gap = queue.gap.saturating_add(packets as u64);
            if changed {
                self.stats.binding_change_drops += packets as u64;
            } else {
                self.stats.control_drops += packets as u64;
            }
        }
        if changed {
            queue.feedback = Default::default();
        }
        if previous.is_some_and(|p| p.feedback_reset != spec.feedback_reset) {
            queue.feedback.disable_publisher();
        }
        queue.binding = spec.binding.clone();
        queue.video = spec.video.clone();
        queue.receiver_epoch = spec.receiver_epoch.clone();
        queue.receiver_epoch_active = spec.receiver_active;
        queue.publisher_epoch = spec.publisher_epoch.clone();
        if spec.publisher_active {
            queue.feedback.announce_publisher();
        }
    }
    pub(super) fn feedback_fence(&self, key: &StreamKey) -> Option<Arc<parking_lot::RwLock<bool>>> {
        self.applied
            .streams
            .get(key)
            .map(|s| s.feedback_open.clone())
    }
}
