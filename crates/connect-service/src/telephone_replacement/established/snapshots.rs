//! Bounded routing metadata only. Real IO authority belongs to the Store lease.
use super::*;
use crate::canonical_media::sip_installed::{self, Direction, PacketRoutes, Requested};
use crate::canonical_media::weak_identity::WeakIdentity;
use arc_swap::{ArcSwap, ArcSwapOption};
use connect_store::{TelephoneMediaSnapshot, TelephoneMediaSnapshotStamp};
use std::{collections::BTreeMap, sync::Mutex};
type Native = crate::canonical_media::Connection;
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Key {
    owner: usize,
    generation: u64,
    epoch: u64,
}
fn key(native: Option<&Arc<Native>>) -> Option<Key> {
    native.map(|n| Key {
        owner: Arc::as_ptr(n) as usize,
        generation: n.origin.generation(),
        epoch: n.origin.credential_epoch(),
    })
}
struct Owner {
    stamp: TelephoneMediaSnapshotStamp,
    owner: MediaOwner,
}
pub(super) struct Route {
    native: Option<WeakIdentity>,
    snapshot: TelephoneMediaSnapshot,
    owner: ArcSwapOption<Owner>,
}
impl Route {
    fn matches(&self, native: Option<&Arc<Native>>) -> bool {
        match (&self.native, native) {
            (None, None) => true,
            (Some(weak), Some(current)) => weak.matches(current),
            _ => false,
        }
    }
    fn live(&self) -> bool {
        self.native.as_ref().is_none_or(WeakIdentity::live)
    }
}
pub(super) struct Routes {
    published: ArcSwap<BTreeMap<Option<Key>, Arc<Route>>>,
    registration: Mutex<()>,
    installed: PacketRoutes,
}
impl Default for Routes {
    fn default() -> Self {
        Self {
            published: ArcSwap::from_pointee(BTreeMap::new()),
            registration: Mutex::new(()),
            installed: PacketRoutes::default(),
        }
    }
}
pub(super) struct Epoch(pub connect_store::TelephoneMediaSnapshotEpoch);
impl PacketEpoch for Epoch {
    fn current(&self) -> bool {
        self.0.current()
    }
}
fn error(e: connect_protocol::Error) -> StreamControlError {
    crate::canonical_media::packet_authority_error(e)
}
impl media::Policy {
    pub(crate) fn installed_routes(&self) -> ControlResult<&PacketRoutes> {
        Ok(&self
            .established
            .get()
            .ok_or(StreamControlError::NotReady)?
            .snapshots
            .installed)
    }

    pub(crate) fn uses_installed_rtp(&self) -> bool {
        self.established.get().is_some() && self.programme.load().is_none()
    }

    pub(crate) fn enroll_installed_rtp(
        &self,
        store: &connect_store::Store,
        requested: Requested<'_>,
    ) -> ControlResult<()> {
        let established = self.established.get().ok_or(StreamControlError::NotReady)?;
        let runtime = self
            .runtime
            .upgrade()
            .ok_or(StreamControlError::Cancelled)?;
        established
            .snapshots
            .installed
            .install(
                requested,
                runtime.stop.clone(),
                &self.principal()?,
                |peer, compose| {
                    store.try_install_replacement_sip_established(
                        established.origin.clone(),
                        peer,
                        |read, native| {
                            let owner = self
                                .established_owner(read)
                                .map_err(sip_installed::packet_prepare_error)?;
                            compose(owner, read.role(), native)
                        },
                    )
                },
            )
            .map_err(error)
    }

    pub(crate) fn installed_rtp(
        &self,
        direction: Direction,
        scope: &MediaScope<'_>,
        transport: rvoip_core::Transport,
        binding: &rvoip_core::stream_lifecycle::ReadyMediaBinding,
    ) -> ControlResult<Arc<dyn MediaAuthorityLease + Sync>> {
        if direction != Direction::OutOfSip {
            self.established_scope(scope)?;
        }
        self.established
            .get()
            .ok_or(StreamControlError::NotReady)?
            .snapshots
            .installed
            .admit(direction, scope, transport, binding)
    }

    /// Control-only liveness and role observation. Reuse the already enrolled
    /// original unary epoch while valid. A miss cannot prove revocation; the
    /// durable fallback distinguishes real loss from refreshed or busy metadata.
    pub(in crate::telephone_replacement) fn control_role_or(
        &self,
        fallback: impl FnOnce() -> connect_protocol::Result<Option<String>>,
    ) -> connect_protocol::Result<Option<String>> {
        if let Some(role) = self
            .established
            .get()
            .and_then(|established| established.snapshots.installed.current_publish_role())
        {
            return Ok(Some(role));
        }
        fallback()
    }

    #[cfg(feature = "test-support")]
    pub(crate) fn with_registration_writer_for_test(
        &self,
        hold: impl FnOnce(),
    ) -> connect_protocol::Result<()> {
        let established = self
            .established
            .get()
            .ok_or_else(connect_protocol::Error::forbidden)?;
        let _writer = established
            .snapshots
            .registration
            .lock()
            .map_err(|_| connect_protocol::Error::storage())?;
        // The production lifetime observer must resolve the same established
        // owner even when cold registration is held and no SQL fallback is available.
        self.control_role_or(|| Err(connect_protocol::Error::storage()))?
            .ok_or_else(connect_protocol::Error::forbidden)?;
        let leg = self
            .leg
            .upgrade()
            .ok_or_else(connect_protocol::Error::forbidden)?;
        if !leg.context.with_mapping_writer_for_test(hold) {
            return Err(connect_protocol::Error::forbidden());
        }
        Ok(())
    }

    pub(crate) fn enroll_snapshot_route(
        &self,
        store: &Arc<connect_store::Store>,
        native: Option<&Arc<Native>>,
    ) -> ControlResult<()> {
        let established = self.established.get().ok_or(StreamControlError::NotReady)?;
        let routes = &established.snapshots;
        let key = key(native);
        if routes
            .published
            .load()
            .get(&key)
            .is_some_and(|route| route.matches(native))
        {
            return self.require_published_route(native);
        }
        let _registration = routes.registration.try_lock().map_err(|e| match e {
            std::sync::TryLockError::WouldBlock => StreamControlError::NotReady,
            std::sync::TryLockError::Poisoned(_) => StreamControlError::Authority,
        })?;
        let current = routes.published.load_full();
        if current.get(&key).is_some_and(|route| route.matches(native)) {
            return self.require_published_route(native);
        }
        if current.values().filter(|route| route.live()).count() >= 1024 {
            return Err(StreamControlError::NotReady);
        }
        let snapshot = store
            .try_register_telephone_media_snapshot(
                established.origin.clone(),
                native.map(|n| n.origin.clone()),
            )
            .map_err(error)?;
        let mut next = (*current).clone();
        next.retain(|_, route| route.live());
        next.insert(
            key,
            Arc::new(Route {
                native: native.map(WeakIdentity::new),
                snapshot,
                owner: ArcSwapOption::empty(),
            }),
        );
        routes.published.store(Arc::new(next));
        drop(_registration);
        self.require_published_route(native)
    }

    /// A registration schedules the Store worker. Completion also needs an
    /// actual current epoch and the exact active physical owner.
    fn require_published_route(&self, native: Option<&Arc<Native>>) -> ControlResult<()> {
        let (route, read) = self.snapshot_read(native)?;
        self.snapshot_owner(&route, &read)?;
        Ok(())
    }

    pub(super) fn snapshot_read(
        &self,
        native: Option<&Arc<Native>>,
    ) -> ControlResult<(Arc<Route>, TelephoneMediaSnapshotLease)> {
        let established = self.established.get().ok_or(StreamControlError::NotReady)?;
        let route = established
            .snapshots
            .published
            .load()
            .get(&key(native))
            .filter(|route| route.matches(native))
            .cloned()
            .ok_or(StreamControlError::NotReady)?;
        let read = route.snapshot.admit().map_err(error)?;
        Ok((route, read))
    }
    pub(super) fn snapshot_owner(
        &self,
        route: &Route,
        read: &TelephoneMediaSnapshotLease,
    ) -> ControlResult<MediaOwner> {
        if !read.current()
            || !self.physical_current()
            || self.principal()?.is_expired_at(chrono::Utc::now())
        {
            return Err(StreamControlError::Authority);
        }
        let stamp = read.stamp();
        let cached = route.owner.load_full();
        let owner = match cached.filter(|cached| cached.stamp == stamp) {
            Some(cached) => cached.owner.clone(),
            None => {
                // Reconstruct only once per publication, never reuse facts from
                // an older role/permission/credential generation. Concurrent
                // misses may compute the same immutable facts independently.
                let owner = self.established_owner(read.telephone())?;
                route.owner.store(Some(Arc::new(Owner {
                    stamp,
                    owner: owner.clone(),
                })));
                owner
            }
        };
        self.established
            .get()
            .ok_or(StreamControlError::NotReady)?
            .proof
            .current(owner)
    }
}
