//! Bounded routing metadata only. Real IO authority belongs to the Store lease.
use super::*;
use crate::canonical_media::sip_installed::{self, Direction, PacketRoutes, Requested};
use crate::canonical_media::weak_identity::WeakIdentity;
use arc_swap::{ArcSwap, ArcSwapOption};
use connect_store::{
    InitialTelephoneMediaSnapshot, InitialTelephoneMediaSnapshotLease,
    InitialTelephoneMediaSnapshotStamp,
};
use rvoip_core::staged_streams::metadata_release::ReleaseMutex;
use std::collections::BTreeMap;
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
    stamp: InitialTelephoneMediaSnapshotStamp,
    owner: MediaOwner,
}
pub(super) struct Route {
    native: Option<WeakIdentity>,
    snapshot: InitialTelephoneMediaSnapshot,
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
pub(crate) struct Routes {
    published: ArcSwap<BTreeMap<Option<Key>, Arc<Route>>>,
    registration: ReleaseMutex<()>,
    installed: PacketRoutes,
}
impl Default for Routes {
    fn default() -> Self {
        Self {
            published: ArcSwap::from_pointee(BTreeMap::new()),
            registration: ReleaseMutex::new(()),
            installed: PacketRoutes::default(),
        }
    }
}
pub(super) struct Epoch(pub connect_store::InitialTelephoneMediaSnapshotEpoch);
impl PacketEpoch for Epoch {
    fn current(&self) -> bool {
        self.0.current()
    }
}
/// What the Session's start asks about this called phone. It holds no call:
/// a phone whose call is given up has no rights.
pub(crate) struct Rights {
    leg: Weak<Leg>,
}
impl Rights {
    pub(super) fn of(leg: &Arc<Leg>) -> Self {
        Self {
            leg: Arc::downgrade(leg),
        }
    }
}
impl connect_store::RuntimeTelephoneRights for Rights {
    fn current(&self) -> bool {
        self.leg.upgrade().is_some_and(|leg| {
            // The phone's own published grant, as each of its packets asks
            // it. Whoever saves a loss of its endpoint, route or membership
            // withdraws this publication before that save begins.
            !leg.cancel.is_cancelled()
                && leg
                    .snapshots
                    .published
                    .load()
                    .get(&None)
                    .is_some_and(|route| route.snapshot.admit().is_ok_and(|read| read.current()))
        })
    }
    fn changed(&self) -> Option<std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>> {
        self.leg.upgrade()?.snapshot_changes()
    }
}
fn error(e: connect_protocol::Error) -> StreamControlError {
    crate::canonical_media::packet_authority_error(e)
}
impl Leg {
    pub(crate) fn installed_routes(&self) -> &PacketRoutes {
        &self.snapshots.installed
    }

    pub(crate) fn uses_installed_rtp(&self) -> bool {
        !self.signal.origin().source().is_private_candidate()
    }

    pub(crate) fn enroll_installed_rtp(
        &self,
        store: &connect_store::Store,
        requested: Requested<'_>,
    ) -> ControlResult<()> {
        let origin = self.origin()?;
        self.snapshots
            .installed
            .install(
                requested,
                self.cancel.clone(),
                &self.target.principal,
                |peer, compose| {
                    store.try_install_initial_sip_established(origin, peer, |read, native| {
                        let owner = self
                            .owner(read)
                            .map_err(sip_installed::packet_prepare_error)?;
                        compose(owner, read.role(), native)
                    })
                },
            )
            .map_err(error)
    }

    pub(crate) fn installed_rtp(
        &self,
        direction: Direction,
        scope: &MediaScope<'_>,
        transport: rvoip_core::Transport,
        binding: &ReadyMediaBinding,
    ) -> ControlResult<Arc<dyn MediaAuthorityLease + Sync>> {
        if direction != Direction::OutOfSip {
            self.scope(scope)?;
        }
        self.snapshots
            .installed
            .admit(direction, scope, transport, binding)
    }

    #[cfg(feature = "test-support")]
    pub(crate) fn with_registration_writer_for_test(
        &self,
        hold: impl FnOnce(),
    ) -> connect_protocol::Result<()> {
        let _registration = self
            .snapshots
            .registration
            .lock()
            .map_err(|_| connect_protocol::Error::storage())?;
        let origin = self
            .origin()
            .map_err(|_| connect_protocol::Error::forbidden())?;
        if !self
            .ordinary_lifetime_is_current(&origin, || Err(connect_protocol::Error::storage()))?
        {
            return Err(connect_protocol::Error::forbidden());
        }
        let context = self
            .context
            .get()
            .and_then(Weak::upgrade)
            .ok_or_else(connect_protocol::Error::forbidden)?;
        if !context.with_mapping_writer_for_test(hold) {
            return Err(connect_protocol::Error::forbidden());
        }
        Ok(())
    }
    pub(crate) fn enroll_snapshot_route(
        &self,
        store: &Arc<connect_store::Store>,
        native: Option<&Arc<Native>>,
    ) -> ControlResult<()> {
        let routes = &self.snapshots;
        let key = key(native);
        if routes
            .published
            .load()
            .get(&key)
            .is_some_and(|route| route.matches(native))
        {
            return Ok(());
        }
        let _registration = routes.registration.try_lock().map_err(|e| match e {
            std::sync::TryLockError::WouldBlock => StreamControlError::MetadataBusy,
            std::sync::TryLockError::Poisoned(_) => StreamControlError::Authority,
        })?;
        let current = routes.published.load_full();
        if current.get(&key).is_some_and(|route| route.matches(native)) {
            return Ok(());
        }
        if current.values().filter(|route| route.live()).count() >= 1024 {
            return Err(StreamControlError::NotReady);
        }
        let snapshot = store
            .try_register_initial_telephone_media_snapshot(
                self.origin()?,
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
        Ok(())
    }

    /// Resolve when any receive route enrolled so far is published, refused
    /// or revoked after this call. `None` when there is none to wait for.
    pub(in crate::initial_telephone) fn snapshot_changes(
        &self,
    ) -> Option<std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>> {
        let mut listeners: Vec<_> = self
            .snapshots
            .published
            .load()
            .values()
            .filter(|route| route.live())
            .map(|route| route.snapshot.changes())
            .collect();
        (!listeners.is_empty()).then(|| {
            Box::pin(std::future::poll_fn(move |cx| {
                let changed = listeners.iter_mut().any(|listener| {
                    std::future::Future::poll(std::pin::Pin::new(listener), cx).is_ready()
                });
                if changed {
                    std::task::Poll::Ready(())
                } else {
                    std::task::Poll::Pending
                }
            })) as _
        })
    }

    /// The dialog watcher can use the same enrolled unary grant as the media
    /// writer. A missing or revoked grant needs an authoritative lifetime
    /// decision because the dialog may still carry a separately permitted signal.
    pub(in crate::initial_telephone) fn ordinary_lifetime_is_current(
        &self,
        origin: &InitialTelephoneMediaOrigin,
        fallback: impl FnOnce() -> connect_protocol::Result<bool>,
    ) -> connect_protocol::Result<bool> {
        if origin.record_id() == self.signal.origin().record_id()
            && self.snapshots.installed.current_publish_role().is_some()
        {
            return Ok(true);
        }
        fallback()
    }

    pub(super) fn snapshot_read(
        &self,
        native: Option<&Arc<Native>>,
    ) -> ControlResult<(Arc<Route>, InitialTelephoneMediaSnapshotLease)> {
        let route = self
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
        read: &InitialTelephoneMediaSnapshotLease,
    ) -> ControlResult<MediaOwner> {
        if !read.current() {
            return Err(StreamControlError::Authority);
        }
        self.validate_owner_read(read.phone())?;
        let stamp = read.stamp();
        let owner = match route.owner.load_full().filter(|owner| owner.stamp == stamp) {
            Some(owner) => owner.owner.clone(),
            None => {
                let owner = self.owner(read.phone())?;
                route.owner.store(Some(Arc::new(Owner {
                    stamp,
                    owner: owner.clone(),
                })));
                owner
            }
        };
        match self.proof.load_full().filter(|proof| proof.is_committed()) {
            Some(proof) => proof.current(owner),
            None => Ok(owner),
        }
    }
    pub(super) fn snapshot_current(
        &self,
        scope: &MediaScope<'_>,
    ) -> ControlResult<Box<dyn MediaAuthorityLease>> {
        let runtime = self.runtime()?;
        if let MediaPurpose::Receive { source } = scope.purpose {
            let native = runtime.media.entry(&source.connection)?;
            let (route, read) = self.snapshot_read(Some(&native))?;
            let current_native = read.native().ok_or(StreamControlError::Authority)?;
            if !read.current()
                || !read.phone().is_connected()
                || !read.phone().may_receive()
                || !connect_protocol::session_control::role_permits_rtp_source(
                    &current_native.target().presence_role,
                )
                || current_native.target().handoff_preparation
                || current_native.target().publication_suspended
            {
                return Err(StreamControlError::Authority);
            }
            crate::canonical_media::source_matches(source, &native, current_native.target())?;
            let mut owner = self.snapshot_owner(&route, &read)?;
            owner.may_route_source = true;
            return Ok(Box::new(PairLease { owner, _read: read }));
        }
        let (route, read) = self.snapshot_read(None)?;
        if !read.phone().is_connected() || read.phone().is_private_admission() {
            return Err(StreamControlError::Authority);
        }
        let owner = self.snapshot_owner(&route, &read)?;
        Ok(Box::new(PairLease { owner, _read: read }))
    }
}
