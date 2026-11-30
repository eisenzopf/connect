//! The signed reader publishes only the fields used by its physical media owner.
use super::*;
use crate::sdk::{Direction, Medium};

pub(super) struct Epoch {
    pub notice: Notice,
    open: parking_lot::RwLock<bool>,
}

impl Epoch {
    fn matches(&self, n: &Notice) -> bool {
        let old = &self.notice;
        old.key == n.key
            && old.allocation == n.allocation
            && old.handle == n.handle
            && old.role == n.role
            && old.history == n.history
            && old.tag == n.tag
    }

    // Only the exact departing epoch drains a synchronous local QUIC enqueue.
    // A media owner that loses to a cut observes retirement immediately.
    pub fn while_current<T>(&self, f: impl FnOnce() -> T) -> Option<T> {
        let open = self.open.try_read()?;
        (*open).then(f)
    }
}

#[derive(Default)]
pub(super) struct Published {
    pub ended: bool,
    pub suspended: bool,
    pub selected: BTreeMap<u16, Direction>,
    pub notices: BTreeMap<(u16, bool), u128>,
    pub active: BTreeMap<(u16, bool), Arc<Epoch>>,
    pub version: u64,
}

impl Published {
    pub fn receives(&self, handle: u16) -> bool {
        self.selected
            .get(&handle)
            .is_some_and(|dir| matches!(dir, Direction::Recvonly | Direction::Sendrecv))
    }

    pub fn publishes(&self, handle: u16) -> bool {
        self.selected
            .get(&handle)
            .is_some_and(|dir| matches!(dir, Direction::Sendonly | Direction::Sendrecv))
    }
}

impl Shared {
    pub(super) fn is_retired(&self) -> bool {
        self.retired.load(std::sync::atomic::Ordering::Acquire)
    }

    pub(super) fn retire(&self) {
        let _drained = self.lifetime.write();
        if !self.retired.swap(true, std::sync::atomic::Ordering::AcqRel) {
            self.retirement.notify_waiters();
            self.changed.notify_waiters();
        }
    }

    pub(super) fn live(&self) -> Result<parking_lot::RwLockReadGuard<'_, ()>> {
        let guard = self.lifetime.try_read().ok_or(ClientError::Transport)?;
        if self.is_retired() {
            return Err(ClientError::Transport);
        }
        Ok(guard)
    }

    // Serialized by the existing signed-state writer. No packet takes that writer.
    pub(super) fn publish(&self, s: &State) {
        if s.ended && !self.is_retired() {
            self.retire();
        }
        let previous = self.published.load();
        let old = previous.as_ref();
        let selected = s
            .selected
            .iter()
            .flat_map(|s| {
                s.streams.iter().filter_map(|stream| {
                    (stream.medium == Medium::Video && s.video_feedback.contains_key(&stream.id))
                        .then_some((stream.stream_local_id?, stream.direction))
                })
            })
            .collect();
        let notices = s.notices.iter().map(|(key, n)| (*key, n.tag)).collect();
        let routable = !s.ended && !s.suspended;
        if old.is_some_and(|p| {
            p.ended == s.ended
                && p.suspended == s.suspended
                && p.version == s.version
                && p.selected == selected
                && p.notices == notices
                && p.active.len() == if routable { s.active.len() } else { 0 }
                && (!routable
                    || s.active
                        .iter()
                        .all(|(key, n)| p.active.get(key).is_some_and(|epoch| epoch.matches(n))))
        }) {
            return;
        }
        let mut active = BTreeMap::new();
        for (key, n) in s.active.iter().filter(|_| routable) {
            let retained = old
                .and_then(|p| p.active.get(key))
                .filter(|entry| entry.matches(n));
            let epoch = retained.cloned().unwrap_or_else(|| {
                Arc::new(Epoch {
                    notice: n.clone(),
                    open: parking_lot::RwLock::new(true),
                })
            });
            active.insert(*key, epoch);
        }
        if let Some(old) = old {
            for (key, epoch) in &old.active {
                if !active.get(key).is_some_and(|new| Arc::ptr_eq(epoch, new)) {
                    *epoch.open.write() = false;
                }
            }
        }
        self.published.store(Some(Arc::new(Published {
            ended: s.ended,
            suspended: s.suspended,
            version: s.version,
            selected,
            notices,
            active,
        })));
        self.changed.notify_waiters();
    }
}
