//! Bind the signed ordinary Native QUIC route to its process-owned epoch.
use super::*;
use crate::media_authorization::established::{Key, Route};
use connect_protocol::provisioning::EndpointTransport;
use std::{collections::BTreeSet, time::Instant};

/// One installed native route. Retaining packet epochs never pins the SQL,
/// authority scopes or process lock that originally admitted this route.
pub struct NativeEstablishedMedia<T> {
    route: Arc<Route>,
    payload: T,
    expires_at: i64,
}
impl<T> NativeEstablishedMedia<T> {
    pub fn admit(&self) -> Result<&T> {
        if self.route.epoch.current() {
            Ok(&self.payload)
        } else {
            Err(Error::forbidden())
        }
    }
    pub fn packet_epoch(&self) -> NativeMediaSnapshotEpoch {
        NativeMediaSnapshotEpoch {
            route: self.route.epoch.clone(),
            source: None,
        }
    }
    pub fn expires_at(&self) -> i64 {
        self.expires_at
    }
    /// Retire the exact public binding before the physical route is closed or
    /// replaced. Previously queued holders observe the same final stop.
    pub fn retire(&self) {
        self.route.epoch.revoke();
    }
}

/// Immutable control-time facts without the scoped Read owner that validated them.
pub struct NativeEstablishedMediaFacts<'a> {
    target: &'a PeerConnectionProjection,
    source: Option<&'a PeerConnectionProjection>,
    expires_at: i64,
    may_subscribe: bool,
}
impl NativeEstablishedMediaFacts<'_> {
    pub fn target(&self) -> &PeerConnectionProjection {
        self.target
    }
    pub fn source(&self) -> Option<&PeerConnectionProjection> {
        self.source
    }
    pub fn expires_at(&self) -> i64 {
        self.expires_at
    }
    pub fn permits_subscriptions(&self) -> bool {
        self.may_subscribe
    }
}

#[derive(PartialEq)]
struct Rights {
    role: String,
    endpoint_address: String,
    endpoint_capabilities: Vec<String>,
    accepted_capabilities: serde_json::Value,
    offer: serde_json::Value,
}
impl Rights {
    fn covered_by(&self, current: &Self) -> bool {
        self.role == current.role
            && self.endpoint_address == current.endpoint_address
            && self
                .endpoint_capabilities
                .iter()
                .all(|original| current.endpoint_capabilities.contains(original))
            && self.accepted_capabilities == current.accepted_capabilities
            && self.offer == current.offer
    }
    fn capture(view: &PeerConnectionProjection) -> Result<Self> {
        if view.endpoint_transport != EndpointTransport::Quic
            || !matches!(view.connection.state.as_str(), "ready" | "active")
            || view.private_consultation.is_some()
            || view.handoff_preparation
            || view.publication_suspended
        {
            return Err(Error::forbidden());
        }
        let mut endpoint_capabilities = view.endpoint_capabilities.clone();
        endpoint_capabilities.sort_unstable();
        endpoint_capabilities.dedup();
        Ok(Self {
            role: view.presence_role.clone(),
            endpoint_address: view.endpoint_address.clone(),
            endpoint_capabilities,
            accepted_capabilities: view.accepted_capabilities.clone(),
            offer: view.offer.clone(),
        })
    }
}

fn ordinary_origin(store: &Store, c: &Connection, origin: &NativeMediaOrigin) -> Result<()> {
    if origin.attempt.current(c, store)?.is_some()
        || handoff_lifetime::current(store, c, origin)?.is_some()
        || crate::connection_control::private_consultation::private_partner(
            c,
            origin.connection_id(),
        )?
        .is_some()
    {
        return Err(Error::forbidden());
    }
    let alive: bool = c
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM native_connection_lifetimes life
                        JOIN connections route ON route.id=life.connection_id
                        WHERE life.operation_record_id=?1 AND life.connection_id=?2
                          AND life.generation=?3 AND life.runtime_epoch=?4 AND life.retired=0
                          AND route.generation=life.generation
                          AND route.observed_runtime_id=life.runtime_epoch
                          AND route.state IN ('ready','active'))",
            params![
                origin.offer_record_id(),
                origin.connection_id(),
                origin.generation(),
                store.runtime_epoch()
            ],
            |r| r.get(0),
        )
        .map_err(|_| Error::storage())?;
    if !alive {
        return Err(Error::forbidden());
    }
    Ok(())
}

fn attach_keys(
    c: &Connection,
    origin: &NativeMediaOrigin,
    view: &PeerConnectionProjection,
    keys: &mut BTreeSet<Key>,
) -> Result<()> {
    for (relation, id) in [
        ("identity", view.session.actor.identity_id.as_str()),
        ("signing-key", origin.binding.key_id.as_str()),
        ("device", origin.binding.device.id.as_str()),
        ("endpoint", origin.endpoint_id.as_str()),
        ("conversation", origin.conversation_id()),
        ("participant", origin.participant_id()),
        ("session", origin.session_id()),
        ("connection", origin.connection_id()),
        ("offer", origin.offer_record_id()),
    ] {
        keys.insert(Key::new(relation, id, None));
    }
    keys.insert(Key::new(
        "session-participant",
        origin.session_id(),
        Some(origin.participant_id()),
    ));
    for id in &origin.binding.credentials {
        keys.insert(Key::new("credential", id, None));
    }
    if !subscription_actor(c, origin)?.permits_recipient("*") {
        keys.insert(Key::new("session-audience", origin.session_id(), None));
    }
    Ok(())
}

struct Capture {
    target: Rights,
    source: Option<Rights>,
    expires_at: i64,
}
struct CheckedFacts {
    captured: Capture,
    target: PeerConnectionProjection,
    source: Option<PeerConnectionProjection>,
    scopes: Vec<AuthorityScope>,
    keys: BTreeSet<Key>,
    may_subscribe: bool,
}

impl Capture {
    fn checked(
        store: &Store,
        c: &Connection,
        target: &NativeMediaOrigin,
        source: Option<&NativeMediaOrigin>,
        owner: &Arc<InstallationOwnership>,
    ) -> Result<CheckedFacts> {
        ordinary_origin(store, c, target)?;
        let may_subscribe = subscription_permission(c, target)?;
        if let Some(source) = source {
            ordinary_origin(store, c, source)?;
            if !may_subscribe {
                return Err(Error::forbidden());
            }
        }
        let (target_view, source_view, scopes, expires_at) =
            views_for_with_runtime(store, c, target, source, ReadPurpose::Media, Some(owner))?;
        let mut keys = BTreeSet::new();
        attach_keys(c, target, &target_view, &mut keys)?;
        if let Some((source, view)) = source.zip(source_view.as_ref()) {
            attach_keys(c, source, view, &mut keys)?;
        }
        Ok(CheckedFacts {
            captured: Self {
                target: Rights::capture(&target_view)?,
                source: source_view.as_ref().map(Rights::capture).transpose()?,
                expires_at,
            },
            target: target_view,
            source: source_view,
            scopes,
            keys,
            may_subscribe,
        })
    }
}

pub(super) struct Seal {
    captured: Capture,
    target: NativeMediaOrigin,
    source: Option<NativeMediaOrigin>,
    keys: BTreeSet<Key>,
}
impl Seal {
    fn checked(
        store: &Store,
        c: &Connection,
        target: &NativeMediaOrigin,
        source: Option<&NativeMediaOrigin>,
        read: &NativeMediaRead,
    ) -> Result<Arc<Self>> {
        let CheckedFacts {
            captured,
            scopes,
            keys,
            ..
        } = Capture::checked(store, c, target, source, &read.owner)?;
        if !store.authority_covers(read.interval(), &scopes)
            || captured.target != Rights::capture(read.target())?
            || captured.source != read.source().map(Rights::capture).transpose()?
            || captured.expires_at < read.expires_at()
        {
            return Err(Error::forbidden());
        }
        Ok(Arc::new(Self {
            captured,
            target: target.clone(),
            source: source.cloned(),
            keys,
        }))
    }
    fn names(&self, target: &NativeMediaOrigin, source: Option<&NativeMediaOrigin>) -> bool {
        Arc::ptr_eq(&self.target.metadata, &target.metadata)
            && match (source, self.source.as_ref()) {
                (None, None) => true,
                (Some(source), Some(sealed)) => Arc::ptr_eq(&source.metadata, &sealed.metadata),
                _ => false,
            }
    }
    fn recheck(
        &self,
        store: &Store,
        c: &Connection,
        owner: &Arc<InstallationOwnership>,
    ) -> Result<()> {
        let CheckedFacts {
            captured: current,
            keys: current_keys,
            ..
        } = Capture::checked(store, c, &self.target, self.source.as_ref(), owner)?;
        if current_keys.is_subset(&self.keys)
            && self.captured.target.covered_by(&current.target)
            && match (&self.captured.source, &current.source) {
                (None, None) => true,
                (Some(original), Some(current)) => original.covered_by(current),
                _ => false,
            }
            && current.expires_at >= self.captured.expires_at
        {
            return Ok(());
        }
        Err(Error::forbidden())
    }
}

impl Store {
    /// Control-plane publication only. `install` receives exact immutable facts.
    /// A caller builds new resources on a new epoch after a relevant change.
    pub fn try_install_native_established_media<T: Send + Sync + 'static>(
        &self,
        target: &NativeMediaOrigin,
        source: Option<&NativeMediaOrigin>,
        install: impl FnOnce(&NativeEstablishedMediaFacts<'_>) -> Result<T>,
    ) -> Result<NativeEstablishedMedia<T>> {
        let read = self.try_native_media_read(target, source)?;
        let c = self.try_connection()?;
        let seal = Seal::checked(self, &c, target, source, &read)?;
        drop(c);
        self.publish_native_established(&read, seal, install)
    }

    /// Publish from the exact original signed preflight. Only that capture can
    /// supply the uncapped ordinary media expiry. This performs no SQL or file
    /// admission, and an ordinary temporary Read cannot become a stable grant.
    pub fn try_install_native_established_media_with_read<T: Send + Sync + 'static>(
        &self,
        target: &NativeMediaOrigin,
        source: Option<&NativeMediaOrigin>,
        read: &NativeMediaRead,
        install: impl FnOnce(&NativeEstablishedMediaFacts<'_>) -> Result<T>,
    ) -> Result<NativeEstablishedMedia<T>> {
        let seal = read
            .established
            .as_ref()
            .filter(|seal| seal.names(target, source))
            .ok_or_else(Error::forbidden)?;
        self.publish_native_established(read, seal.clone(), install)
    }

    pub(super) fn seal_native_establishment(
        &self,
        c: &Connection,
        target: &NativeMediaOrigin,
        source: Option<&NativeMediaOrigin>,
        read: &mut NativeMediaRead,
    ) -> Result<()> {
        match Seal::checked(self, c, target, source, read) {
            Ok(seal) => read.established = Some(seal),
            // Existing preparation, private and non-QUIC reads retain their
            // original temporary custody without obtaining this publication.
            Err(error) if error.code == "forbidden" => {}
            Err(error) => return Err(error),
        }
        Ok(())
    }

    fn publish_native_established<T: Send + Sync + 'static>(
        &self,
        read: &NativeMediaRead,
        seal: Arc<Seal>,
        install: impl FnOnce(&NativeEstablishedMediaFacts<'_>) -> Result<T>,
    ) -> Result<NativeEstablishedMedia<T>> {
        if !read.current()
            || read._live.is_some()
            || read._source_live.is_some()
            || !self.authority.owns(read.interval())
        {
            return Err(Error::forbidden());
        }
        let expires_at = seal.captured.expires_at;
        let payload = install(&NativeEstablishedMediaFacts {
            target: read.target(),
            source: read.source(),
            expires_at,
            may_subscribe: read.may_subscribe,
        })?;
        if !read.current() {
            return Err(Error::forbidden());
        }
        let route = self.build_established_route(seal, &read.owner, true)?;
        Ok(NativeEstablishedMedia {
            route,
            payload,
            expires_at,
        })
    }
    fn build_established_route(
        &self,
        seal: Arc<Seal>,
        owner: &Arc<InstallationOwnership>,
        active: bool,
    ) -> Result<Arc<Route>> {
        let expiry = chrono::DateTime::from_timestamp(seal.captured.expires_at, 0)
            .ok_or_else(Error::forbidden)?;
        let remaining = (expiry - chrono::Utc::now())
            .to_std()
            .map_err(|_| Error::forbidden())?;
        let until = Instant::now()
            .checked_add(remaining)
            .ok_or_else(Error::forbidden)?;
        let registry = self.media_authorization_registry();
        let recheck = seal.clone();
        let route = Route::new(
            registry.established_epoch(until, owner.media_retirement_flag())?,
            active,
            move |store, c, owner| recheck.recheck(store, c, owner),
        );
        registry.established.insert(seal.keys.clone(), &route)?;
        Ok(route)
    }

    pub(crate) fn stage_established_replacement_routes(
        &self,
        c: &Connection,
        held: &Arc<AuthorityGuardSet>,
        owner: &Arc<InstallationOwnership>,
        activation: &NativeReplacementActivation,
        committed: &Arc<NativeMediaOrigin>,
        requests: Vec<NativeEstablishedRouteRequest>,
    ) -> Result<(Vec<NativeEstablishedReplacementPermit>, Vec<Arc<Route>>)> {
        if requests.len() > self.limits.connections.saturating_mul(2).saturating_add(1) {
            return Err(Error::new(
                "capacity-exceeded",
                "Replacement media route capacity exceeded",
            ));
        }
        let candidate = activation.origin();
        let mut pairs = BTreeSet::new();
        let mut permits = Vec::with_capacity(requests.len());
        let mut routes = Vec::with_capacity(requests.len());
        for request in requests {
            let target_is_candidate = Arc::ptr_eq(candidate, &request.target);
            let source_is_candidate = request
                .source
                .as_ref()
                .is_some_and(|source| Arc::ptr_eq(candidate, source));
            if !target_is_candidate && !source_is_candidate {
                return Err(Error::forbidden());
            }
            let target = if target_is_candidate {
                committed.as_ref()
            } else {
                request.target.as_ref()
            };
            let source = if source_is_candidate {
                Some(committed.as_ref())
            } else {
                request.source.as_deref()
            };
            if !pairs.insert((
                target.runtime_connection_id().to_owned(),
                source.map(|source| source.runtime_connection_id().to_owned()),
            )) {
                return Err(Error::forbidden());
            }
            let CheckedFacts {
                captured,
                target: target_view,
                source: source_view,
                scopes,
                keys,
                may_subscribe,
            } = Capture::checked(self, c, target, source, owner)?;
            if !self.authority_covers(held, &scopes) {
                return Err(Error::forbidden());
            }
            let expires_at = captured.expires_at;
            let seal = Arc::new(Seal {
                captured,
                target: target.clone(),
                source: source.cloned(),
                keys,
            });
            let route = self.build_established_route(seal, owner, false)?;
            routes.push(route.clone());
            permits.push(NativeEstablishedReplacementPermit {
                route,
                target: target_view,
                source: source_view,
                expires_at,
                may_subscribe,
            });
        }
        Ok((permits, routes))
    }
}

/// One known physical route involving the exact installed replacement candidate.
pub struct NativeEstablishedRouteRequest {
    pub target: Arc<NativeMediaOrigin>,
    pub source: Option<Arc<NativeMediaOrigin>>,
}

/// The private Store publication issued for a staged Service route. Its epoch
/// stays closed through rollback and is enabled only after the owning commit.
pub struct NativeEstablishedReplacementPermit {
    route: Arc<Route>,
    target: PeerConnectionProjection,
    source: Option<PeerConnectionProjection>,
    expires_at: i64,
    may_subscribe: bool,
}
impl NativeEstablishedReplacementPermit {
    pub fn facts(&self) -> NativeEstablishedMediaFacts<'_> {
        NativeEstablishedMediaFacts {
            target: &self.target,
            source: self.source.as_ref(),
            expires_at: self.expires_at,
            may_subscribe: self.may_subscribe,
        }
    }
    pub fn into_binding<T: Send + Sync + 'static>(self, payload: T) -> NativeEstablishedMedia<T> {
        NativeEstablishedMedia {
            route: self.route,
            payload,
            expires_at: self.expires_at,
        }
    }
}
