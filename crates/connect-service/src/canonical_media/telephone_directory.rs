//! Both views share the same weak registration and one publication lock.
//! A Session lookup clones its immutable bucket before upgrading any owner.
//! Dropping a last owner can therefore unregister without reentering a writer.
use super::{directory::Entries, published::Published, ConnectionId};
use connect_media::directory::Directory;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Weak,
};

pub(super) type Registry<T> = Arc<Published<Index<T>>>;
type Bucket<T> = Entries<Arc<Entry<T>>>;

struct Key {
    id: ConnectionId,
    session: Arc<str>,
    removed: AtomicBool,
}

struct Entry<T> {
    key: Arc<Key>,
    target: Weak<T>,
    #[cfg(test)]
    visits: std::sync::atomic::AtomicUsize,
}

impl<T> Entry<T> {
    fn current(&self) -> Option<Arc<T>> {
        #[cfg(test)]
        self.visits.fetch_add(1, Ordering::Relaxed);
        let owner = self.target.upgrade()?;
        (!self.key.removed.load(Ordering::Acquire)).then_some(owner)
    }
}

pub(super) struct Index<T> {
    by_id: Bucket<T>,
    sessions: Directory<Arc<str>, Bucket<T>>,
}

impl<T> Clone for Index<T> {
    fn clone(&self) -> Self {
        Self {
            by_id: self.by_id.clone(),
            sessions: self.sessions.clone(),
        }
    }
}

pub(super) fn new<T>() -> Registry<T> {
    Arc::new(Published::new(Index {
        by_id: Entries::by_name(ConnectionId::as_str),
        sessions: Directory::by_name(|id: &Arc<str>| id.as_ref()),
    }))
}

pub(super) struct Session<T>(Bucket<T>);
impl<T> Session<T> {
    pub(super) fn owners(&self) -> impl Iterator<Item = Arc<T>> + '_ {
        self.0.values().filter_map(|entry| entry.current())
    }
}

impl<T> Index<T> {
    pub(super) fn session(&self, session: &str) -> Session<T> {
        Session(
            self.sessions
                .get(&Arc::from(session))
                .cloned()
                .unwrap_or_default(),
        )
    }

    pub(super) fn target(&self, id: &ConnectionId) -> Option<Arc<T>> {
        self.by_id.get(id)?.current()
    }

    pub(super) fn occupied(&self, id: &ConnectionId) -> bool {
        self.by_id
            .get(id)
            .is_some_and(|e| e.target.strong_count() != 0)
    }

    pub(super) fn counts(&self) -> (usize, usize) {
        (
            self.by_id.len(),
            self.by_id
                .values()
                .filter(|e| e.target.strong_count() != 0)
                .count(),
        )
    }

    fn remove(&mut self, id: &ConnectionId) {
        let entry = self.by_id.remove(id).expect("registered telephone");
        let key = &entry.key;
        key.removed.store(true, Ordering::Release);
        let mut bucket = self
            .sessions
            .get(&key.session)
            .expect("registered Session")
            .clone();
        bucket.remove(id);
        if bucket.is_empty() {
            self.sessions.remove(&key.session);
        } else {
            self.sessions.insert(key.session.clone(), bucket);
        }
    }

    #[cfg(test)]
    pub(super) fn insert_expired(&mut self, id: ConnectionId) {
        self.insert(
            &Arc::new(Key {
                id,
                session: Arc::from("expired"),
                removed: AtomicBool::new(false),
            }),
            Weak::new(),
        );
    }

    fn insert(&mut self, key: &Arc<Key>, target: Weak<T>) {
        let mut bucket = self
            .sessions
            .get(&key.session)
            .cloned()
            .unwrap_or_else(|| Entries::by_name(ConnectionId::as_str));
        let entry = Arc::new(Entry {
            key: key.clone(),
            target,
            #[cfg(test)]
            visits: Default::default(),
        });
        bucket.insert(key.id.clone(), entry.clone());
        self.sessions.insert(key.session.clone(), bucket);
        self.by_id.insert(key.id.clone(), entry);
    }
}

trait Remove: Send + Sync {
    fn remove_exact(&self, key: &Arc<Key>) -> bool;
}
impl<T: Send + Sync> Remove for Published<Index<T>> {
    fn remove_exact(&self, key: &Arc<Key>) -> bool {
        let Ok(mut index) = self.lock() else {
            return false;
        };
        if !index
            .by_id
            .get(&key.id)
            .is_some_and(|entry| Arc::ptr_eq(&entry.key, key))
        {
            return false;
        }
        index.remove(&key.id);
        true
    }
}

/// An owner can close its exact registration or drop it on any aborted setup.
/// Retaining the ticket does not keep either the host or a media leg alive.
pub(crate) struct Registration {
    registry: Weak<dyn Remove>,
    key: Arc<Key>,
}

impl Registration {
    pub(super) fn remove(&self) -> bool {
        !self.key.removed.load(Ordering::Acquire)
            && self
                .registry
                .upgrade()
                .is_some_and(|registry| registry.remove_exact(&self.key))
    }
}

impl Drop for Registration {
    fn drop(&mut self) {
        self.remove();
    }
}

pub(super) fn register<T: Send + Sync + 'static>(
    registry: &Registry<T>,
    id: ConnectionId,
    session: &str,
    owner: &Arc<T>,
    capacity: usize,
) -> Option<Registration> {
    let mut index = registry.try_lock().ok()?;
    if index.occupied(&id) || session.is_empty() {
        return None;
    }
    // A new owner can beat the old destructor to this lock. It may replace
    // only an already dead target, never another live physical incarnation.
    if index.by_id.contains_key(&id) {
        index.remove(&id);
    }
    if index.by_id.len() >= capacity {
        return None;
    }
    let key = Arc::new(Key {
        id,
        session: Arc::from(session),
        removed: AtomicBool::new(false),
    });
    index.insert(&key, Arc::downgrade(owner));
    let owner: Arc<dyn Remove> = registry.clone();
    Some(Registration {
        registry: Arc::downgrade(&owner),
        key,
    })
}

#[cfg(test)]
mod tests;
