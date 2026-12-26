//! Per-route immutable authorization. Registration is a bounded route-change
//! operation; established delivery only loads a published handle and atomics.
use super::public_continuation::{Continuation, PublicationProgress};
use super::*;
use connect_store::{NativeMediaSnapshot, NativeReplacementActivation};

// A phase is an exact object identity, not its equal logical operation IDs.
// Stored weak owners prevent address reuse from borrowing a previous phase.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct PhaseKey {
    continuation: usize,
    activation: usize,
}
fn phase_key<C, A>(continuation: &Arc<C>, activation: &Arc<A>) -> PhaseKey {
    PhaseKey {
        continuation: Arc::as_ptr(continuation) as usize,
        activation: Arc::as_ptr(activation) as usize,
    }
}
// Connection origins are immutable. Exact Arc identity plus generation/epoch
// therefore already pins its runtime ID. The retained Weak below both prevents
// address reuse and verifies the actual owner; no per-packet String is needed.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct SourceKey {
    generation: u64,
    credential_epoch: u64,
    owner: usize,
}
fn source_key<T>(source: &Arc<T>, generation: u64, credential_epoch: u64) -> SourceKey {
    SourceKey {
        generation,
        credential_epoch,
        owner: Arc::as_ptr(source) as usize,
    }
}
fn same_source_owner<T>(
    registered: Option<&crate::back_reference::BackRef<T>>,
    current: Option<&Arc<T>>,
) -> bool {
    match (registered, current) {
        (None, None) => true,
        (Some(registered), Some(current)) => registered
            .upgrade()
            .is_some_and(|registered| Arc::ptr_eq(&registered, current)),
        _ => false,
    }
}
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct RouteKey {
    source: Option<SourceKey>,
    target_phase: Option<PhaseKey>,
    source_phase: Option<PhaseKey>,
}
pub(super) const MAX_ROUTE_SNAPSHOTS: usize = 1024;
#[derive(Clone)]
struct PhaseBinding {
    continuation: crate::back_reference::BackRef<Continuation>,
    activation: Weak<NativeReplacementActivation>,
    // Same original phase progress. These metadata allocations own no entry,
    // Root, Core ticket, Store reader or permission. Ordinary refresh must keep
    // working after the original operation owner/Continuation has gone away.
    publication: Arc<PublicationProgress>,
}
impl PhaseBinding {
    fn current_entry(current: &Continuation, entry: &Arc<Connection>) -> bool {
        Arc::ptr_eq(&current.entry, entry)
            && Arc::ptr_eq(current.metadata.origin(), &entry.origin)
            && !current.ordinary()
    }

    fn new(current: &Arc<Continuation>, entry: &Arc<Connection>) -> connect_protocol::Result<Self> {
        if !Self::current_entry(current, entry) {
            return Err(connect_protocol::Error::forbidden());
        }
        Ok(Self {
            continuation: Arc::downgrade(current).into(),
            activation: Arc::downgrade(&current.metadata),
            publication: current.publication.clone(),
        })
    }
    fn upgrade(&self, entry: &Arc<Connection>) -> connect_protocol::Result<Arc<Continuation>> {
        self.continuation
            .upgrade()
            .filter(|current| self.matches(current, entry))
            .ok_or_else(connect_protocol::Error::forbidden)
    }
    fn matches(&self, current: &Arc<Continuation>, entry: &Arc<Connection>) -> bool {
        self.continuation.is(current)
            && std::ptr::eq(self.activation.as_ptr(), Arc::as_ptr(&current.metadata))
            && Self::current_entry(current, entry)
    }
    fn live(&self) -> bool {
        if self
            .publication
            .ordinary
            .load(std::sync::atomic::Ordering::Acquire)
        {
            self.publication.committed.get().is_some() && self.activation.strong_count() > 0
        } else {
            self.continuation
                .upgrade()
                .is_some_and(|current| !current.ordinary())
                && self.activation.strong_count() > 0
        }
    }
    fn committed_ordinary(&self, entry: &Arc<Connection>) -> bool {
        self.publication
            .ordinary
            .load(std::sync::atomic::Ordering::Acquire)
            && self.publication.committed.get().is_some_and(|projection| {
                Arc::ptr_eq(projection.activation().origin(), &entry.origin)
                    && self
                        .activation
                        .ptr_eq(&Arc::downgrade(projection.activation()))
            })
    }
    fn resolve(&self, entry: &Arc<Connection>) -> connect_protocol::Result<ResolvedPhase> {
        if self
            .publication
            .ordinary
            .load(std::sync::atomic::Ordering::Acquire)
        {
            if !self.committed_ordinary(entry) {
                return Err(connect_protocol::Error::forbidden());
            }
            return Ok(ResolvedPhase {
                pending: None,
                committed: Some(self.publication.committed.get().ok_or_else(busy)?.clone()),
            });
        }
        Ok(ResolvedPhase {
            pending: Some(self.upgrade(entry)?),
            committed: self.publication.committed.get().cloned(),
        })
    }
}
struct ResolvedPhase {
    pending: Option<Arc<Continuation>>,
    committed: Option<Arc<connect_store::NativeCommittedSuccessorProjection>>,
}
impl ResolvedPhase {
    fn projection(&self) -> connect_store::NativeReplacementPacketProjection<'_> {
        match &self.committed {
            Some(projection) => {
                connect_store::NativeReplacementPacketProjection::Committed(projection)
            }
            None => connect_store::NativeReplacementPacketProjection::Pending(
                self.pending
                    .as_ref()
                    .expect("resolved pending phase")
                    .metadata
                    .as_ref(),
            ),
        }
    }
    fn require_before(&self, entry: &Arc<Connection>) -> connect_protocol::Result<()> {
        if let Some(current) = &self.pending {
            require_current_phase(current, entry)
        } else {
            let projection = self
                .committed
                .as_ref()
                .ok_or_else(connect_protocol::Error::forbidden)?;
            if !Arc::ptr_eq(projection.activation().origin(), &entry.origin) {
                return Err(connect_protocol::Error::forbidden());
            }
            // Metadata classification only. Actual fresh Store facts and
            // physical activation are checked below; no copied Ready grant.
            Ok(())
        }
    }
    fn require_after(
        &self,
        entry: &Arc<Connection>,
        view: &PeerConnectionProjection,
        receiving: bool,
    ) -> connect_protocol::Result<()> {
        let owner = entry
            .owner(view, &entry.principal, receiving)
            .map_err(phase_error)?;
        let owner = entry
            .activation()
            .map_err(phase_error)?
            .ok_or_else(busy)?
            .current(owner)
            .map_err(phase_error)?;
        if let Some(current) = &self.pending {
            drop(current.current(&owner).map_err(phase_error)?);
        }
        // Ordinary has exactly the same fresh physical activation as the
        // normal route. A completed operation's retired Root is not authority.
        Ok(())
    }
}
#[derive(Clone)]
pub(super) struct RouteSnapshot {
    source: Option<crate::back_reference::BackRef<Connection>>,
    target_phase: Option<PhaseBinding>,
    source_phase: Option<PhaseBinding>,
    snapshot: NativeMediaSnapshot,
    previous: Option<NativeMediaSnapshot>,
    #[cfg(feature = "test-support")]
    from_dormant_registration_for_test: bool,
}
impl RouteSnapshot {
    fn live(&self) -> bool {
        self.source
            .as_ref()
            .is_none_or(|source| source.strong_count() > 0)
            && self.target_phase.as_ref().is_none_or(PhaseBinding::live)
            && self.source_phase.as_ref().is_none_or(PhaseBinding::live)
    }
}
/// Root-owned cold metadata only. No packet-map entry exists before activation.
pub(super) struct DormantRoute {
    target: crate::back_reference::BackRef<Connection>,
    route: RouteKey,
    registered: RouteSnapshot,
}
/// An armed exact descriptor already published in the normal route map.
/// This temporary metadata handle exists only for off-map-lock fresh preparation.
pub(super) struct ActiveRoutePreparation {
    target: crate::back_reference::BackRef<Connection>,
    registered: RouteSnapshot,
}
impl RouteSnapshot {
    // Cold control checks only; ordinary packet lookup remains unchanged.
    fn require_current_phases(&self, target: &Arc<Connection>) -> connect_protocol::Result<()> {
        let source = self
            .source
            .as_ref()
            .map(|source| {
                source
                    .upgrade()
                    .ok_or_else(connect_protocol::Error::forbidden)
            })
            .transpose()?;
        if let Some(phase) = &self.target_phase {
            require_current_phase(&phase.upgrade(target)?, target)?;
        }
        if let Some(phase) = &self.source_phase {
            let source = source
                .as_ref()
                .ok_or_else(connect_protocol::Error::forbidden)?;
            require_current_phase(&phase.upgrade(source)?, source)?;
        }
        Ok(())
    }
}
impl DormantRoute {
    pub(super) fn is_unary(&self) -> bool {
        self.registered.source.is_none()
    }

    pub(super) fn activate_and_publish(
        &self,
        store: &Arc<Store>,
    ) -> connect_protocol::Result<(ActiveRoutePreparation, bool)> {
        let target = self
            .target
            .upgrade()
            .ok_or_else(connect_protocol::Error::forbidden)?;
        self.registered.require_current_phases(&target)?;
        // A Busy/unavailable activation leaves the packet map untouched.
        store.try_activate_dormant_native_media_snapshot(&self.registered.snapshot)?;
        self.registered.require_current_phases(&target)?;
        let mut routes = target.snapshots.try_lock().map_err(|error| match error {
            std::sync::TryLockError::WouldBlock => busy(),
            std::sync::TryLockError::Poisoned(_) => connect_protocol::Error::forbidden(),
        })?;
        if let Some(existing) = routes.get(&self.route).filter(|route| route.live()) {
            let registered = existing.clone();
            drop(routes);
            tracing::debug!(target:"connect_service::canonical_replacement",stage="pending-route-existing-live",
                target=target.origin.runtime_connection_id(),unary=self.registered.source.is_none(),
                "Existing same-phase registration kept for fresh preparation");
            return Ok((
                ActiveRoutePreparation {
                    target: self.target.clone(),
                    registered,
                },
                true,
            ));
        }
        if routes.values().filter(|route| route.live()).count() >= MAX_ROUTE_SNAPSHOTS {
            return Err(connect_protocol::Error::new(
                "capacity-exceeded",
                "Media authorization route capacity exceeded",
            ));
        }
        routes.retain(|_, route| route.live());
        // The job is already ARMED. Even if preparation later refuses, the
        // existing owned watcher can refresh it; this is never a dormant map placeholder.
        routes.insert(self.route, self.registered.clone());
        drop(routes);
        tracing::debug!(target:"connect_service::canonical_replacement",stage="pending-route-armed-published",
            target=target.origin.runtime_connection_id(),unary=self.registered.source.is_none(),
            "Armed route descriptor published; fresh authority is still required");
        Ok((
            ActiveRoutePreparation {
                target: self.target.clone(),
                registered: self.registered.clone(),
            },
            false,
        ))
    }
}
impl ActiveRoutePreparation {
    pub(super) fn is_unary(&self) -> bool {
        self.registered.source.is_none()
    }

    pub(super) fn prepare_current(&self, store: &Arc<Store>) -> connect_protocol::Result<()> {
        let target = self
            .target
            .upgrade()
            .ok_or_else(connect_protocol::Error::forbidden)?;
        self.registered.require_current_phases(&target)?;
        // No route-map or Core/role guard survives into this unchanged factory.
        store.try_prepare_native_media_snapshot(&self.registered.snapshot)?;
        self.registered.require_current_phases(&target)?;
        tracing::debug!(target:"connect_service::canonical_replacement",stage="pending-route-fresh-prepared",
            target=target.origin.runtime_connection_id(),unary=self.registered.source.is_none(),
            "Current route authority observed off media; no packet grant retained");
        Ok(())
    }
}

pub(super) type Routes = BTreeMap<RouteKey, RouteSnapshot>;
fn key(
    source: Option<&Arc<Connection>>,
    target_phase: Option<&Arc<Continuation>>,
    source_phase: Option<&Arc<Continuation>>,
) -> RouteKey {
    RouteKey {
        source: source.map(|source| {
            source_key(
                source,
                source.origin.generation(),
                source.origin.credential_epoch(),
            )
        }),
        target_phase: target_phase.map(|current| phase_key(current, &current.metadata)),
        source_phase: source_phase.map(|current| phase_key(current, &current.metadata)),
    }
}
// Use the same exact committed registration for packet lookup and eventual
// ordinary-route publication. The immutable map is ordered by physical source.
fn committed_ordinary_alias<'a>(
    routes: &'a Routes,
    ordinary: RouteKey,
    source: Option<&Arc<Connection>>,
    target: &Arc<Connection>,
) -> Option<(RouteKey, &'a RouteSnapshot)> {
    if ordinary.target_phase.is_some() || ordinary.source_phase.is_some() {
        return None;
    }
    routes
        .range(ordinary..)
        .take_while(|(key, _)| key.source == ordinary.source)
        .find_map(|(key, registered)| {
            if registered.target_phase.is_none() && registered.source_phase.is_none()
                || !same_source_owner(registered.source.as_ref(), source)
                || !registered
                    .target_phase
                    .as_ref()
                    .is_none_or(|phase| phase.committed_ordinary(target))
                || !registered.source_phase.as_ref().is_none_or(|phase| {
                    source.is_some_and(|source| phase.committed_ordinary(source))
                })
            {
                return None;
            }
            Some((*key, registered))
        })
}
fn busy() -> connect_protocol::Error {
    connect_protocol::Error::new(
        "authority-busy",
        "Media route authorization is being prepared",
    )
}
pub(super) fn phase_error(error: StreamControlError) -> connect_protocol::Error {
    match error {
        StreamControlError::MetadataBusy | StreamControlError::NotReady => busy(),
        _ => connect_protocol::Error::forbidden(),
    }
}
fn phase_matches(
    registered: Option<&PhaseBinding>,
    current: Option<&Arc<Continuation>>,
    entry: &Arc<Connection>,
) -> bool {
    match (registered, current) {
        (None, None) => true,
        (Some(registered), Some(current)) => registered.matches(current, entry),
        _ => false,
    }
}
// Classification only: metadata.target is never used as an IO permission. The
// actual Core activation/current managed route and delivery ticket must agree
// before enrollment. Release that local ticket before worker SQL acquisition.
fn require_current_phase(
    current: &Arc<Continuation>,
    entry: &Arc<Connection>,
) -> connect_protocol::Result<()> {
    PhaseBinding::new(current, entry)?;
    let policy = entry
        .domain
        .upgrade()
        .ok_or_else(connect_protocol::Error::forbidden)?;
    let target = policy
        .replacement_target(&ConnectionId::from_string(
            entry.origin.runtime_connection_id(),
        ))
        .map_err(phase_error)?
        .ok_or_else(connect_protocol::Error::forbidden)?;
    let installed = target
        .current_continuation()
        .map_err(phase_error)?
        .ok_or_else(busy)?;
    if !Arc::ptr_eq(&installed, current) {
        return Err(connect_protocol::Error::forbidden());
    }
    let owner = entry
        .owner(current.metadata.target(), &entry.principal, false)
        .map_err(phase_error)?;
    let owner = entry
        .activation()
        .map_err(phase_error)?
        .ok_or_else(busy)?
        .current(owner)
        .map_err(phase_error)?;
    drop(current.current(&owner).map_err(phase_error)?);
    Ok(())
}
fn defer_eager_enrollment(result: connect_protocol::Result<()>) -> connect_protocol::Result<()> {
    match result {
        Err(error) if error.code == "authority-busy" => Ok(()),
        result => result,
    }
}
impl Connection {
    /// Setup retains its original control owner when effect-free enrollment is
    /// busy. A later packet miss remains a refusal until a real snapshot exists.
    pub(super) fn prepare_snapshot_route(
        self: &Arc<Self>,
        store: &Arc<Store>,
        source: Option<&Arc<Connection>>,
    ) -> connect_protocol::Result<()> {
        defer_eager_enrollment(self.prepare_lifetime_snapshot(store))?;
        defer_eager_enrollment(self.register_snapshot_route(store, source))
    }
    pub(super) fn register_snapshot_route(
        self: &Arc<Self>,
        store: &Arc<Store>,
        source: Option<&Arc<Connection>>,
    ) -> connect_protocol::Result<()> {
        self.register_snapshot_route_for(store, source, None, None)
    }
    fn build_route_snapshot(
        self: &Arc<Self>,
        store: &Arc<Store>,
        source: Option<&Arc<Connection>>,
        target_phase: Option<PhaseBinding>,
        source_phase: Option<PhaseBinding>,
        dormant: bool,
    ) -> connect_protocol::Result<RouteSnapshot> {
        let weak_store = Arc::downgrade(store);
        let weak_target = Arc::downgrade(self);
        let weak_source = source.map(Arc::downgrade);
        let captured_source = weak_source.clone();
        let captured_target_phase = target_phase.clone();
        let captured_source_phase = source_phase.clone();
        let refresh = move || {
            let store = weak_store
                .upgrade()
                .ok_or_else(connect_protocol::Error::forbidden)?;
            let target = weak_target
                .upgrade()
                .ok_or_else(connect_protocol::Error::forbidden)?;
            let source = captured_source
                .as_ref()
                .map(|source| {
                    source
                        .upgrade()
                        .ok_or_else(connect_protocol::Error::forbidden)
                })
                .transpose()?;
            let target_phase = captured_target_phase
                .as_ref()
                .map(|phase| phase.resolve(&target))
                .transpose()?;
            let source_phase = captured_source_phase
                .as_ref()
                .map(|phase| {
                    phase.resolve(
                        source
                            .as_ref()
                            .ok_or_else(connect_protocol::Error::forbidden)?,
                    )
                })
                .transpose()?;
            if let Some(current) = &target_phase {
                current.require_before(&target)?;
            }
            if let Some(current) = &source_phase {
                current.require_before(
                    source
                        .as_ref()
                        .ok_or_else(connect_protocol::Error::forbidden)?,
                )?;
            }
            // SQL exists only in this bounded owned worker callback. No
            // ordinary fallback is allowed after an exact pending refusal.
            let read = if target_phase.is_some() || source_phase.is_some() {
                store.try_native_replacement_projection_media_read(
                    &target.origin,
                    target_phase.as_ref().map(|phase| phase.projection()),
                    source.as_ref().map(|source| {
                        (
                            source.origin.as_ref(),
                            source_phase.as_ref().map(|phase| phase.projection()),
                        )
                    }),
                    None,
                )?
            } else {
                store.try_native_media_read(
                    &target.origin,
                    source.as_ref().map(|source| source.origin.as_ref()),
                )?
            };
            // Fresh facts first, then the actual same physical activation.
            // A pending phase retains its actual Core publication ticket; an
            // ordinary phase never manufactures one from historical metadata.
            if let Some(current) = &target_phase {
                current.require_after(&target, read.target(), source.is_some())?;
            }
            if let Some(current) = &source_phase {
                current.require_after(
                    source
                        .as_ref()
                        .ok_or_else(connect_protocol::Error::forbidden)?,
                    read.source()
                        .ok_or_else(connect_protocol::Error::forbidden)?,
                    false,
                )?;
            }
            Ok(read)
        };
        let snapshot = if dormant {
            store.try_register_dormant_native_media_snapshot_for(
                &self.origin,
                source.map(|source| source.origin.as_ref()),
                refresh,
            )?
        } else {
            store.try_register_native_media_snapshot_for(
                &self.origin,
                source.map(|source| source.origin.as_ref()),
                refresh,
            )?
        };
        Ok(RouteSnapshot {
            source: weak_source.map(Into::into),
            target_phase,
            source_phase,
            snapshot,
            previous: None,
            #[cfg(feature = "test-support")]
            from_dormant_registration_for_test: dormant,
        })
    }

    #[cfg(feature = "test-support")]
    pub(super) fn verify_unregistered_packet_refusal_for_test(
        self: &Arc<Self>,
        phase: &Arc<Continuation>,
    ) -> connect_protocol::Result<()> {
        let route = key(None, Some(phase), None);
        let absent = || -> connect_protocol::Result<()> {
            let published = self
                .snapshots
                .snapshot()
                .map_err(|_| connect_protocol::Error::storage())?;
            if published.contains_key(&route) {
                return Err(connect_protocol::Error::new(
                    "conflict",
                    "Cold packet created a registration",
                ));
            }
            Ok(())
        };
        absent()?;
        if !self
            .snapshot_read_for(None, None, Some(phase), None)
            .is_err_and(|error| error.code == "authority-busy")
        {
            return Err(connect_protocol::Error::new(
                "conflict",
                "Unprepared packet route was not refused",
            ));
        }
        absent()
    }
    /// Observes only the exact prepared pending unary descriptor. No SQL,
    /// registration, watcher refresh or descriptor fabrication occurs here.
    #[cfg(feature = "test-support")]
    pub(super) fn prepared_dormant_unary_for_test(
        self: &Arc<Self>,
        current: &Arc<Continuation>,
    ) -> connect_protocol::Result<()> {
        let registered = {
            let routes = self.snapshots.try_lock().map_err(|_| busy())?;
            routes
                .get(&key(None, Some(current), None))
                .cloned()
                .ok_or_else(connect_protocol::Error::forbidden)?
        };
        // All phase/current publication checks are AFTER the map guard drops.
        if !registered.from_dormant_registration_for_test
            || registered.source.is_some()
            || registered.source_phase.is_some()
            || !registered
                .target_phase
                .as_ref()
                .is_some_and(|phase| phase.matches(current, self))
        {
            return Err(connect_protocol::Error::forbidden());
        }
        registered.require_current_phases(self)?;
        let read = registered.snapshot.admit()?;
        if !read.current() {
            return Err(connect_protocol::Error::forbidden());
        }
        drop(read);
        Ok(())
    }
    /// Cold identity-only descriptor; deliberately absent from packet routes.
    pub(super) fn stage_dormant_snapshot_route(
        self: &Arc<Self>,
        store: &Arc<Store>,
        source: Option<&Arc<Connection>>,
        target_continuation: Option<&Arc<Continuation>>,
        source_continuation: Option<&Arc<Continuation>>,
    ) -> connect_protocol::Result<DormantRoute> {
        if target_continuation.is_none() && source_continuation.is_none() {
            return Err(connect_protocol::Error::forbidden());
        }
        let target_phase = target_continuation
            .map(|current| PhaseBinding::new(current, self))
            .transpose()?;
        let source_phase = source_continuation
            .map(|current| {
                PhaseBinding::new(
                    current,
                    source.ok_or_else(connect_protocol::Error::forbidden)?,
                )
            })
            .transpose()?;
        let route = key(source, target_continuation, source_continuation);
        let registered =
            self.build_route_snapshot(store, source, target_phase, source_phase, true)?;
        Ok(DormantRoute {
            target: Arc::downgrade(self).into(),
            route,
            registered,
        })
    }

    pub(super) fn register_snapshot_route_for(
        self: &Arc<Self>,
        store: &Arc<Store>,
        source: Option<&Arc<Connection>>,
        target_continuation: Option<&Arc<Continuation>>,
        source_continuation: Option<&Arc<Continuation>>,
    ) -> connect_protocol::Result<()> {
        #[cfg(feature = "test-support")]
        Store::note_packet_registration_for_test();
        let route = key(source, target_continuation, source_continuation);
        if self
            .snapshots
            .snapshot()
            .map_err(|_| connect_protocol::Error::forbidden())?
            .get(&route)
            .is_some_and(RouteSnapshot::live)
        {
            return Ok(());
        }
        let target_phase = target_continuation
            .map(|current| PhaseBinding::new(current, self))
            .transpose()?;
        let source_phase = source_continuation
            .map(|current| {
                PhaseBinding::new(
                    current,
                    source.ok_or_else(connect_protocol::Error::forbidden)?,
                )
            })
            .transpose()?;
        // Actual committed Core continuation, not merely preallocated metadata.
        // No SQL and no ticket is retained beyond this classification check.
        if let Some(current) = target_continuation {
            require_current_phase(current, self)?;
        }
        if let Some(current) = source_continuation {
            require_current_phase(
                current,
                source.ok_or_else(connect_protocol::Error::forbidden)?,
            )?;
        }
        let mut routes = self.snapshots.try_lock().map_err(|error| match error {
            std::sync::TryLockError::WouldBlock => busy(),
            std::sync::TryLockError::Poisoned(_) => connect_protocol::Error::forbidden(),
        })?;
        if routes.get(&route).is_some_and(RouteSnapshot::live) {
            return Ok(());
        }
        // Inspect capacity without pruning: any subsequent authority-busy is
        // definite no effect, including no withdrawal of an existing epoch.
        let alias = committed_ordinary_alias(&routes, route, source, self)
            .map(|(old_key, registered)| (old_key, registered.snapshot.clone()));
        if alias.is_none()
            && routes.values().filter(|route| route.live()).count() >= MAX_ROUTE_SNAPSHOTS
        {
            return Err(connect_protocol::Error::new(
                "capacity-exceeded",
                "Media authorization route capacity exceeded",
            ));
        }
        let mut registered = self.build_route_snapshot(
            store,
            source,
            target_phase.clone(),
            source_phase.clone(),
            false,
        )?;
        let replaced_phase_key = if let Some((old_key, previous)) = alias {
            // The copied pending proof is commonly still current, but retains
            // the short preparation cutoff. Start a separate ordinary factory
            // while the old proof remains independently usable and revocable.
            store.try_stop_native_media_snapshot_refresh(&previous)?;
            registered.previous = Some(previous);
            Some(old_key)
        } else {
            None
        };
        // No fallible operation follows publication. Only after successful
        // enrollment may old dead/ordinary phase handles be withdrawn.
        routes.retain(|old_key, registered| {
            let live = Some(*old_key) != replaced_phase_key && registered.live();
            if !live {
                tracing::debug!(target: "connect_service::packet_refusal",
                    connection=self.origin.connection_id(),
                    old_target_phase=registered.target_phase.is_some(),
                    old_source_phase=registered.source_phase.is_some(),
                    new_target_phase=target_phase.is_some(), new_source_phase=source_phase.is_some(),
                    unary=registered.source.is_none(),
                    retained_for_ordinary_cut=replaced_phase_key == Some(*old_key),
                    "Retired phase snapshot handle withdrawn at route registration");
            }
            live
        });
        routes.insert(route, registered);
        Ok(())
    }
    /// Control-plane preparation only. All route-map guards are gone before
    /// the Store factory runs. The packet path continues using snapshot_read_for.
    pub(super) fn prepare_snapshot_route_current(
        self: &Arc<Self>,
        store: &Arc<Store>,
        source: Option<&Arc<Connection>>,
        target_continuation: Option<&Arc<Continuation>>,
        source_continuation: Option<&Arc<Continuation>>,
    ) -> connect_protocol::Result<()> {
        self.register_snapshot_route_for(store, source, target_continuation, source_continuation)?;
        let route = key(source, target_continuation, source_continuation);
        let snapshot = {
            let routes = self
                .snapshots
                .snapshot()
                .map_err(|_| connect_protocol::Error::forbidden())?;
            let registered = routes.get(&route).ok_or_else(busy)?;
            if !registered.live() || !same_source_owner(registered.source.as_ref(), source) {
                return Err(connect_protocol::Error::forbidden());
            }
            registered.snapshot.clone()
        };
        store.try_prepare_native_media_snapshot(&snapshot)?;
        if let Some(current) = target_continuation {
            require_current_phase(current, self)?;
        }
        if let Some(current) = source_continuation {
            require_current_phase(
                current,
                source.ok_or_else(connect_protocol::Error::forbidden)?,
            )?;
        }
        Ok(())
    }

    /// This connection's own ordinary publication, current now. Setup may have
    /// deferred it while busy, and established packets never ask for it again.
    pub(in crate::canonical_media) fn prepare_own_route(
        self: &Arc<Self>,
        store: &Arc<Store>,
    ) -> connect_protocol::Result<()> {
        self.prepare_lifetime_snapshot(store)?;
        self.prepare_snapshot_route_current(store, None, None, None)
    }

    pub(super) fn withdraw_inactive_ordinary_unary_route(&self) -> connect_protocol::Result<()> {
        self.withdraw_unary_route(None)
    }

    fn withdraw_unary_route(
        &self,
        phase: Option<&Arc<Continuation>>,
    ) -> connect_protocol::Result<()> {
        let withdrawn = self
            .snapshots
            .try_lock()
            .map_err(|_| busy())?
            .remove(&key(None, phase, None));
        drop(withdrawn);
        Ok(())
    }

    #[cfg(feature = "test-support")]
    pub(super) fn withdraw_unary_route_for_test(
        &self,
        phase: Option<&Arc<Continuation>>,
    ) -> connect_protocol::Result<()> {
        self.withdraw_unary_route(phase)
    }

    #[cfg(feature = "test-support")]
    pub(super) fn prepare_committed_unary_alias_for_test(
        self: &Arc<Self>,
        store: &Arc<Store>,
        old_phase: &Arc<Continuation>,
    ) -> connect_protocol::Result<()> {
        let routes = self
            .snapshots
            .snapshot()
            .map_err(|_| connect_protocol::Error::storage())?;
        if routes.contains_key(&key(None, None, None)) {
            return Err(connect_protocol::Error::forbidden());
        }
        let snapshot = routes
            .get(&key(None, Some(old_phase), None))
            .filter(|registered| registered.live())
            .filter(|registered| {
                registered
                    .target_phase
                    .as_ref()
                    .is_some_and(|phase| phase.committed_ordinary(self))
            })
            .ok_or_else(connect_protocol::Error::forbidden)?
            .snapshot
            .clone();
        drop(routes);
        store.try_prepare_native_media_snapshot(&snapshot)?;
        // A gap before normal preparation is meaningful only when the original
        // live registration already has authorized current ordinary facts.
        drop(snapshot.admit()?);
        Ok(())
    }

    /// The next publication, refusal or revocation of this Connection's own
    /// route. `None` while it has none; enroll it first.
    pub(crate) fn own_snapshot_changes(
        &self,
    ) -> Option<impl std::future::Future<Output = ()> + Send + 'static> {
        let routes = self.snapshots.snapshot().ok()?;
        let published = routes.get(&key(None, None, None))?;
        Some(published.snapshot.changes())
    }
    pub(super) fn snapshot_read_for(
        self: &Arc<Self>,
        source: Option<&Arc<Connection>>,
        original: Option<&NativeMediaRead>,
        target_continuation: Option<&Arc<Continuation>>,
        source_continuation: Option<&Arc<Continuation>>,
    ) -> connect_protocol::Result<NativeMediaRead> {
        let route = key(source, target_continuation, source_continuation);
        let routes = self
            .snapshots
            .snapshot()
            .map_err(|_| connect_protocol::Error::forbidden())?;
        let direct = routes.get(&route).filter(|registered| registered.live());
        let alias = if direct.is_none() {
            committed_ordinary_alias(&routes, route, source, self).map(|(_, registered)| registered)
        } else {
            None
        };
        let Some(published) = direct.or(alias) else {
            drop(routes);
            #[cfg(feature = "test-support")]
            if source.is_none() {
                if let Some(policy) = self.domain.upgrade() {
                    policy.observe_cold_unary_miss_for_test(self.origin.runtime_connection_id());
                }
            }
            return Err(busy());
        };
        if !same_source_owner(published.source.as_ref(), source) {
            return Err(connect_protocol::Error::forbidden());
        }
        if alias.is_none()
            && (!phase_matches(published.target_phase.as_ref(), target_continuation, self)
                || match source {
                    Some(source) => {
                        !phase_matches(published.source_phase.as_ref(), source_continuation, source)
                    }
                    None => source_continuation.is_some() || published.source_phase.is_some(),
                })
        {
            return Err(connect_protocol::Error::forbidden());
        }
        let original = original.map(|read| {
            (
                read,
                source.map_or(self.origin.as_ref(), |source| source.origin.as_ref()),
            )
        });
        if let Some(previous) = &published.previous {
            return published
                .snapshot
                .admit_after_replacement(previous, original);
        }
        // Before ordinary registration, the exact committed alias still
        // observes the original proof, including its immutable cutoff.
        let read = published.snapshot.admit()?;
        match original {
            Some((original, source)) => read.bound_to_original_source(original, source),
            None => Ok(read),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn route_source_key_requires_exact_owner_generation_and_credential_epoch() {
        let source = Arc::new("same-runtime-id");
        let other = Arc::new("same-runtime-id");
        let weak = crate::back_reference::BackRef::from(Arc::downgrade(&source));
        let original = source_key(&source, 2, 3);
        assert_eq!(original, source_key(&source.clone(), 2, 3));
        assert_ne!(original, source_key(&other, 2, 3));
        assert_ne!(original, source_key(&source, 4, 3));
        assert_ne!(original, source_key(&source, 2, 4));
        assert!(same_source_owner(Some(&weak), Some(&source)));
        assert!(!same_source_owner(Some(&weak), Some(&other)));
        assert!(!same_source_owner(Some(&weak), None));
        assert!(!same_source_owner(None, Some(&source)));
        assert!(same_source_owner::<&str>(None, None));
        assert_eq!(
            Arc::strong_count(&source),
            1,
            "key/validation must not pin the physical owner"
        );
    }
    #[test]
    fn dead_route_source_cannot_be_resurrected_by_equal_runtime_metadata() {
        let source = Arc::new("same-runtime-id");
        let weak = crate::back_reference::BackRef::from(Arc::downgrade(&source));
        let key = source_key(&source, 2, 3);
        drop(source);
        let successor = Arc::new("same-runtime-id");
        assert!(weak.upgrade().is_none());
        assert!(!same_source_owner(Some(&weak), Some(&successor)));
        assert_ne!(
            key,
            source_key(&successor, 2, 3),
            "retained Weak prevents allocation address reuse"
        );
        assert_eq!(Arc::strong_count(&successor), 1);
    }
    #[test]
    fn eager_enrollment_defers_only_effect_free_authority_busy() {
        assert!(defer_eager_enrollment(Ok(())).is_ok());
        assert!(defer_eager_enrollment(Err(busy())).is_ok());
        for code in [
            "forbidden",
            "storage-unavailable",
            "capacity-exceeded",
            "cancelled",
            "deadline-exceeded",
        ] {
            let error =
                defer_eager_enrollment(Err(connect_protocol::Error::new(code, "original refusal")))
                    .unwrap_err();
            assert_eq!(error.code, code);
            assert_eq!(error.message, "original refusal");
        }
        // Only the eager wrapper tolerates this. The actual route-miss result
        // itself remains a refusal and never claims a published admission.
        assert_eq!(busy().code, "authority-busy");
    }
    #[test]
    fn continuation_phase_key_never_borrows_ordinary_or_another_activation() {
        let continuation = Arc::new(());
        let activation = Arc::new(());
        let other_continuation = Arc::new(());
        let other_activation = Arc::new(());
        let phase = phase_key(&continuation, &activation);
        assert!(phase == phase_key(&continuation.clone(), &activation.clone()));
        assert!(phase != phase_key(&other_continuation, &activation));
        assert!(phase != phase_key(&continuation, &other_activation));
        let ordinary = RouteKey {
            source: None,
            target_phase: None,
            source_phase: None,
        };
        let target = RouteKey {
            target_phase: Some(phase),
            ..ordinary.clone()
        };
        let source = RouteKey {
            source_phase: Some(phase),
            ..ordinary.clone()
        };
        let both = RouteKey {
            source_phase: Some(phase),
            ..target.clone()
        };
        let set = BTreeSet::from([ordinary, target, source, both]);
        assert_eq!(
            set.len(),
            4,
            "target/source pending facts are separate from ordinary facts"
        );
    }
}
