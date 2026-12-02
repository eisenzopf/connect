//! Session role projection coordinates native scene mutations at control boundaries.
use arc_swap::ArcSwap;
use connect_protocol::{Error, Result};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, Weak};
use tokio::sync::Mutex as AsyncMutex;

type Sessions = BTreeMap<String, Weak<AsyncMutex<()>>>;

pub(crate) struct RoleScopes {
    limit: usize,
    sessions: ArcSwap<Sessions>,
    idle_cache: Mutex<Vec<Arc<AsyncMutex<()>>>>,
}

impl RoleScopes {
    pub(super) fn new(limit: usize) -> Self {
        Self {
            limit,
            sessions: ArcSwap::from_pointee(Sessions::new()),
            idle_cache: Mutex::new(Vec::new()),
        }
    }

    // Waiters and outstanding native preparations hold strong references, so
    // the same live Core Session cannot acquire two different coordinators.
    pub(crate) fn session(&self, session: &str) -> Result<Arc<AsyncMutex<()>>> {
        if let Some(scope) = self.sessions.load().get(session).and_then(Weak::upgrade) {
            return Ok(scope);
        }
        let mut cached = self.idle_cache.lock().map_err(|_| Error::storage())?;
        let current = self.sessions.load();
        if let Some(scope) = current.get(session).and_then(Weak::upgrade) {
            return Ok(scope);
        }
        let mut scopes = (**current).clone();
        if scopes.len() >= self.limit {
            // Drop only cache pins. A waiter that won the race has its own
            // strong reference and keeps the same weak entry resolvable.
            cached.clear();
            scopes.retain(|_, scope| scope.strong_count() != 0);
            if scopes.len() >= self.limit {
                return Err(Error::new(
                    "capacity-exceeded",
                    "Native Session role scopes are full",
                ));
            }
        }
        let scope = Arc::new(AsyncMutex::new(()));
        scopes.insert(session.to_owned(), Arc::downgrade(&scope));
        cached.push(scope.clone());
        self.sessions.store(Arc::new(scopes));
        Ok(scope)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn existing_session_can_resolve_while_registry_creation_is_held() {
        let scopes = RoleScopes::new(1);
        let existing = scopes.session("a").unwrap();
        let weak = Arc::downgrade(&existing);
        drop(existing);
        let _creating = scopes.idle_cache.lock().unwrap();
        assert!(Arc::ptr_eq(
            &weak.upgrade().unwrap(),
            &scopes.session("a").unwrap()
        ));
    }

    #[tokio::test]
    async fn held_session_leaves_independent_role_projection_available() {
        let scopes = RoleScopes::new(2);
        let held = scopes.session("a").unwrap().lock_owned().await;
        assert!(scopes.session("a").unwrap().try_lock_owned().is_err());
        let independent = scopes.session("b").unwrap().try_lock_owned().unwrap();
        assert!(scopes.session("c").is_err());
        drop(independent);
        assert!(scopes.session("c").unwrap().try_lock_owned().is_ok());
        assert!(scopes.session("a").unwrap().try_lock_owned().is_err());
        drop(held);
        assert!(scopes.session("a").unwrap().try_lock_owned().is_ok());
    }
}
