//! Session role projection coordinates native scene mutations at control boundaries.
use arc_swap::ArcSwap;
use connect_protocol::{Error, Result};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, Weak};
use tokio::sync::{Mutex as AsyncMutex, Notify};

/// Wakes whoever found the registry full once this scope's last user is gone.
pub(crate) struct Occupied(Arc<Notify>);
impl Drop for Occupied {
    fn drop(&mut self) {
        self.0.notify_waiters();
    }
}
#[cfg(test)]
impl Occupied {
    pub(crate) fn for_test() -> Self {
        Self(Arc::new(Notify::new()))
    }
}
pub(crate) type Scope = AsyncMutex<Occupied>;
pub(crate) type RoleWake = std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>;
pub(crate) type Turn<'a> = tokio::sync::MutexGuard<'a, Occupied>;
type Sessions = BTreeMap<String, Weak<Scope>>;

pub(crate) struct RoleScopes {
    limit: usize,
    sessions: ArcSwap<Sessions>,
    idle_cache: Mutex<Vec<Arc<Scope>>>,
    vacated: Arc<Notify>,
}

impl RoleScopes {
    pub(super) fn new(limit: usize) -> Self {
        Self {
            limit,
            sessions: ArcSwap::from_pointee(Sessions::new()),
            idle_cache: Mutex::new(Vec::new()),
            vacated: Arc::new(Notify::new()),
        }
    }

    /// Register on this before an attempt that may find the registry full.
    pub(crate) fn vacated(&self) -> Arc<Notify> {
        self.vacated.clone()
    }

    /// Keep the physical owner responsive to stop and revocation while a
    /// projection turn is occupied. A wake grants no role or turn.
    pub(crate) fn try_projection(
        &self,
        session: &str,
        blocked: &mut Option<RoleWake>,
    ) -> Option<tokio::sync::OwnedMutexGuard<Occupied>> {
        let scope = match self.session(session) {
            Ok(scope) => scope,
            Err(error) if error.code == "capacity-exceeded" => {
                // A scope may have left between refusal and subscription.
                let mut left = Box::pin(self.vacated().notified_owned());
                left.as_mut().enable();
                match self.session(session) {
                    Ok(scope) => scope,
                    Err(error) if error.code == "capacity-exceeded" => {
                        *blocked = Some(left);
                        return None;
                    }
                    Err(_) => return None,
                }
            }
            Err(_) => return None,
        };
        match scope.clone().try_lock_owned() {
            Ok(held) => Some(held),
            Err(_) => {
                *blocked = Some(Box::pin(async move {
                    drop(scope.lock_owned().await);
                }));
                None
            }
        }
    }

    // Waiters and outstanding native preparations hold strong references, so
    // the same live Core Session cannot acquire two different coordinators.
    pub(crate) fn session(&self, session: &str) -> Result<Arc<Scope>> {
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
        let scope = Arc::new(AsyncMutex::new(Occupied(self.vacated.clone())));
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
    async fn a_full_registry_signals_when_the_last_user_of_a_scope_leaves() {
        let scopes = RoleScopes::new(1);
        let vacated = scopes.vacated();
        let mut users = vec![scopes.session("a").unwrap(), scopes.session("a").unwrap()];
        while let Some(user) = users.pop() {
            let left = vacated.notified();
            tokio::pin!(left);
            left.as_mut().enable();
            // This refusal also drops the idle pins.
            assert!(scopes.session("b").is_err());
            drop(user);
            if users.is_empty() {
                tokio::time::timeout(std::time::Duration::from_secs(1), left)
                    .await
                    .expect("the last user's departure");
                break;
            }
            tokio::select! { biased;
                _ = &mut left => panic!("a scope still in use was vacated"),
                _ = tokio::task::yield_now() => {}
            }
        }
        assert!(scopes.session("b").is_ok());
    }

    #[tokio::test(start_paused = true)]
    async fn projection_waits_for_its_blocker_and_retains_early_vacancy() {
        let scopes = RoleScopes::new(2);
        let held = scopes.session("a").unwrap().lock_owned().await;
        let other = scopes.session("b").unwrap().lock_owned().await;
        let mut blocked = None;
        assert!(scopes.try_projection("a", &mut blocked).is_none());
        let mut release = blocked.take().unwrap();
        let mut vacancy = None;
        assert!(scopes.try_projection("c", &mut vacancy).is_none());
        drop(other);
        let start = tokio::time::Instant::now();
        tokio::time::timeout(std::time::Duration::from_secs(1), vacancy.unwrap())
            .await
            .unwrap();
        tokio::select! {biased;
            _=&mut release=>panic!("another Session released this scope"),
            _=tokio::task::yield_now()=>{},
        }
        drop(held);
        tokio::time::timeout(std::time::Duration::from_secs(1), release)
            .await
            .unwrap();
        assert!(scopes.try_projection("a", &mut blocked).is_some());
        assert!(blocked.is_none());
        assert_eq!(start.elapsed(), std::time::Duration::ZERO);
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
