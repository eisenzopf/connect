//! Installed audio authority for one provider call.
//!
//! The rights are checked once, when they are installed. Every commit that can
//! take one of them away names a key of the route: it pauses the route before
//! the change can be seen, and checks it again before anyone else can write.
//! A packet only reads memory, so a held writer or SQL never pauses audio.
use super::established::{Key, Route};
use crate::{AuthorityScope, AuthorityWait, Store};
use arc_swap::ArcSwap;
use connect_protocol::{Error, Result};
use rusqlite::Connection;
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::Instant;

/// Rights as they are now.
pub(crate) struct Checked<L> {
    pub keys: BTreeSet<Key>,
    /// The live calls these rights need. A Session changes in memory first, so
    /// its end is read from here and not from a commit.
    pub live: L,
    pub scopes: Vec<AuthorityScope>,
    pub expires_at: i64,
}

pub(crate) trait Live: Send + Sync + 'static {
    fn current(&self) -> bool;
    /// These calls never come back.
    fn ended(&self) -> bool;
}

/// The original grant. Its rights are always read again from here.
pub(crate) trait Original: Send + Sync + 'static {
    type Live: Live;
    fn check(&self, store: &Store, c: &Connection) -> Result<Checked<Self::Live>>;
}

/// Dropping the last owner ends the route, also for audio still queued.
pub(crate) struct InstalledAudio<L> {
    route: Arc<Route>,
    live: Arc<ArcSwap<L>>,
    expires_at: Arc<AtomicI64>,
}

impl<L: Live> InstalledAudio<L> {
    /// Audio may pass now. False while a relevant change is being saved.
    pub(crate) fn current(&self) -> bool {
        self.route.epoch.current() && self.live.load().current() && crate::now() < self.expires_at()
    }
    /// This route never comes back. New audio needs a new installation.
    pub(crate) fn ended(&self) -> bool {
        self.route.epoch.is_terminal()
            || self.live.load().ended()
            || crate::now() >= self.expires_at()
    }
    pub(crate) fn live(&self) -> Arc<L> {
        self.live.load_full()
    }
    pub(crate) fn expires_at(&self) -> i64 {
        self.expires_at.load(Ordering::Acquire)
    }
}

impl Store {
    /// Check the original grant once and keep the answer installed. Audio that
    /// is already flowing does not wait for this.
    pub(crate) fn install_audio<O: Original>(
        &self,
        original: O,
        wait: &AuthorityWait,
    ) -> Result<InstalledAudio<O::Live>> {
        let scopes = {
            let c = self.connection()?;
            original.check(self, &c)?.scopes
        };
        let held = self.acquire_authority(&scopes, wait)?;
        let owner = self.require_runtime_owner()?;
        // Hold SQL until the route is in the index, so that no commit can fall
        // between the check and its first notice.
        let c = self.connection()?;
        let checked = original.check(self, &c)?;
        if !self.authority_covers(&held, &checked.scopes) {
            return Err(Error::new(
                "authority-busy",
                "Audio rights changed during installation",
            ));
        }
        let remaining = (chrono::DateTime::from_timestamp(checked.expires_at, 0)
            .ok_or_else(Error::forbidden)?
            - chrono::Utc::now())
        .to_std()
        .map_err(|_| Error::forbidden())?;
        let until = Instant::now()
            .checked_add(remaining)
            .ok_or_else(Error::forbidden)?;
        let registry = self.media_authorization_registry();
        let epoch = registry.established_epoch(until, owner.media_retirement_flag())?;
        let known = Mutex::new(checked.keys.clone());
        let live = Arc::new(ArcSwap::from_pointee(checked.live));
        let expires_at = Arc::new(AtomicI64::new(checked.expires_at));
        let (settled, deadline) = (live.clone(), expires_at.clone());
        let listed = Arc::new(OnceLock::<Weak<Route>>::new());
        let own = listed.clone();
        let route = Route::new(epoch, move |store, c, _| {
            let next = original.check(store, c)?;
            // A replaced device or a rotated credential brings new keys. The
            // writer still holds SQL here, so none of their changes is missed.
            let mut known = known.lock().map_err(|_| Error::storage())?;
            let added = next.keys.difference(&known).cloned().collect::<Vec<_>>();
            if !added.is_empty() {
                let route = own.get().and_then(Weak::upgrade);
                let route = route.ok_or_else(Error::forbidden)?;
                let registry = store.media_authorization_registry();
                registry.established.extend(added.iter().cloned(), &route)?;
                known.extend(added);
            }
            // A change can bring the end nearer. Only a new installation can
            // move it further away.
            deadline.fetch_min(next.expires_at, Ordering::AcqRel);
            settled.store(Arc::new(next.live));
            Ok(())
        });
        listed
            .set(Arc::downgrade(&route))
            .map_err(|_| Error::storage())?;
        registry.established.insert(checked.keys, &route)?;
        Ok(InstalledAudio {
            route,
            live,
            expires_at,
        })
    }
}
