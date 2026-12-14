//! One published physical directory. The Session and public-name indexes
//! contain only physical IDs, never independent owners or permission grants.
//! Every scoped read resolves IDs against the very same immutable root.
use super::{directory::Entries, Connection, ConnectionId, Published};
use connect_media::directory::Directory;
use std::sync::Arc;

pub(super) trait Names {
    fn session_id(&self) -> &str;
    fn public_id(&self) -> &str;
}

impl Names for Arc<Connection> {
    fn session_id(&self) -> &str {
        self.origin.session_id()
    }

    fn public_id(&self) -> &str {
        self.origin.connection_id()
    }
}

// Public names are normally unique. Avoid a tree per individual alias.
// Multiple physical incarnations still sort by their full runtime ID.
#[derive(Clone)]
enum Members {
    One(Arc<ConnectionId>),
    Many(Directory<Arc<ConnectionId>, ()>),
}

#[derive(Clone)]
struct Index(Directory<Arc<str>, Members>);

impl Index {
    fn new() -> Self {
        Self(Directory::by_name(|name: &Arc<str>| name.as_ref()))
    }

    fn ids(&self, name: &str) -> impl Iterator<Item = &Arc<ConnectionId>> {
        let (one, many) = match self.0.get(&Arc::from(name)) {
            Some(Members::One(id)) => (Some(id), None),
            Some(Members::Many(ids)) => (None, Some(ids)),
            None => (None, None),
        };
        one.into_iter()
            .chain(many.into_iter().flat_map(Directory::keys))
    }

    fn insert(&mut self, name: &str, id: Arc<ConnectionId>) {
        let key: Arc<str> = Arc::from(name);
        let members = match self.0.get(&key) {
            None => Members::One(id),
            Some(previous) => {
                let mut ids = match previous {
                    Members::One(old) => {
                        let mut ids = Directory::by_name(|id: &Arc<ConnectionId>| id.as_str());
                        ids.insert(old.clone(), ());
                        ids
                    }
                    Members::Many(ids) => ids.clone(),
                };
                ids.insert(id, ());
                Members::Many(ids)
            }
        };
        self.0.insert(key, members);
    }

    fn remove(&mut self, name: &str, id: &Arc<ConnectionId>) {
        let key: Arc<str> = Arc::from(name);
        match self.0.get(&key).expect("published native name") {
            Members::One(last) => {
                debug_assert_eq!(last, id);
                self.0.remove(&key);
            }
            Members::Many(ids) => {
                let mut ids = ids.clone();
                ids.remove(id).expect("published native ID");
                let remaining = if ids.len() == 1 {
                    Members::One(ids.keys().next().unwrap().clone())
                } else {
                    Members::Many(ids)
                };
                self.0.insert(key, remaining);
            }
        }
    }
}

#[derive(Clone)]
pub(super) struct Roster<V> {
    by_id: Entries<V>,
    session: Index,
    public: Index,
}

pub(super) fn new<V: Names + Clone>() -> Published<Roster<V>> {
    Published::new(Roster {
        by_id: Entries::by_name(ConnectionId::as_str),
        session: Index::new(),
        public: Index::new(),
    })
}

impl<V: Names + Clone> Roster<V> {
    pub(super) fn len(&self) -> usize {
        self.by_id.len()
    }

    pub(super) fn get(&self, id: &ConnectionId) -> Option<&V> {
        self.by_id.get(id)
    }

    pub(super) fn contains_key(&self, id: &ConnectionId) -> bool {
        self.by_id.contains_key(id)
    }

    pub(super) fn values(&self) -> impl Iterator<Item = &V> {
        self.by_id.values()
    }

    pub(super) fn session(&self, id: &str) -> impl Iterator<Item = &V> {
        self.session
            .ids(id)
            .map(move |key| self.by_id.get(key).expect("published Session member"))
    }

    pub(super) fn public(&self, id: &str) -> impl Iterator<Item = &V> {
        self.public
            .ids(id)
            .map(move |key| self.by_id.get(key).expect("published native alias"))
    }

    pub(super) fn insert(&mut self, id: ConnectionId, value: V) -> Option<V> {
        let previous = if let Some(old) = self.by_id.get(&id) {
            if old.session_id() == value.session_id() && old.public_id() == value.public_id() {
                // Credential refresh replaces only the physical publication.
                return self.by_id.insert(id, value);
            }
            self.remove(&id)
        } else {
            None
        };
        let physical = Arc::new(id.clone());
        self.session.insert(value.session_id(), physical.clone());
        self.public.insert(value.public_id(), physical);
        self.by_id.insert(id, value);
        previous
    }

    pub(super) fn remove(&mut self, id: &ConnectionId) -> Option<V> {
        let old = self.by_id.remove(id)?;
        let key = Arc::new(id.clone());
        self.session.remove(old.session_id(), &key);
        self.public.remove(old.public_id(), &key);
        Some(old)
    }
}

// Removal callbacks may arrive after the same physical ID has been reused.
pub(super) fn same_incarnation<T>(live: Option<&Arc<T>>, expected: &Arc<T>) -> bool {
    live.is_some_and(|owner| Arc::ptr_eq(owner, expected))
}

#[cfg(test)]
mod tests;
