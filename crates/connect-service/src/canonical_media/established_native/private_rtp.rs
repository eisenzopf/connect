//! Installed private duplex audio tied to the actual Core audience cut.
use super::*;
use crate::canonical_media::consultation::{AudienceInvocation, AudienceRead};
use connect_store::{NativeConsultationRead, NativePrivateConsultationSeal};
use rvoip_core::staged_streams::{audience::AudioAudiencePlan, PrivateAudioPublication};

mod sip;

type Pair = (ConnectionId, Option<ConnectionId>);
pub(in crate::canonical_media) type Restoration = Arc<ArcSwapOption<Exit>>;

pub(in crate::canonical_media) struct Exit {
    signal: PeerCutPublication,
    retained: BTreeSet<ConnectionId>,
}

impl Exit {
    pub(in crate::canonical_media) fn published(&self) -> bool {
        self.signal.is_published()
    }
}

pub(in crate::canonical_media) struct PrivateGroup {
    record: String,
    primary: ConnectionId,
    members: BTreeMap<ConnectionId, Arc<AtomicBool>>,
    cut: Arc<CutVisibility>,
    restoration: Restoration,
    routes: Published<BTreeMap<Pair, PrivateRoute>>,
    previous: std::sync::OnceLock<Arc<BTreeMap<Pair, PrivateRoute>>>,
    seal: Arc<NativePrivateConsultationSeal>,
    alive: Arc<AtomicBool>,
}

enum PrivateRoute {
    Signed(Route),
    Sip(sip::Route),
}

impl PrivateRoute {
    fn ready(&self) -> bool {
        match self {
            Self::Signed(route) => route.lease.epoch.store.current(),
            Self::Sip(route) => route.packet.ready(),
        }
    }

    fn retire(&self) {
        match self {
            Self::Signed(route) => route.authority.retire(),
            Self::Sip(route) => route.packet.retire(),
        }
    }
}

impl PrivateGroup {
    fn restored(&self) -> bool {
        self.restoration
            .load()
            .as_ref()
            .is_some_and(|exit| exit.published())
    }

    fn excludes_after_exit(&self, id: &ConnectionId) -> bool {
        self.restoration
            .load()
            .as_ref()
            .is_some_and(|exit| exit.published() && !exit.retained.contains(id))
    }

    fn retire(&self) {
        self.alive.store(false, Ordering::Release);
        if let Ok(routes) = self.routes.snapshot() {
            for route in routes.values() {
                route.retire();
            }
        }
        if let Some(previous) = self.previous.get() {
            for route in previous.values() {
                route.retire();
            }
        }
    }

    fn selected(&self) -> bool {
        self.cut.publication.is_published() && !self.restored()
    }

    fn admit(
        &self,
        scope: &MediaScope<'_>,
        source: Option<&MediaSource>,
        transport: Transport,
        binding: &ReadyMediaBinding,
    ) -> ControlResult<Arc<dyn MediaAuthorityLease + Sync>> {
        let routes = self.routes.snapshot().map_err(denied)?;
        let route = routes
            .iter()
            .find_map(|((receiver, publisher), route)| {
                (receiver == scope.connection
                    && publisher.as_ref() == source.map(|source| &source.connection))
                .then_some(route)
            })
            .ok_or(StreamControlError::Authority)?;
        match route {
            PrivateRoute::Signed(route) => {
                let packet = route
                    .authority
                    .admit()
                    .map_err(|_| StreamControlError::Authority)?;
                if !route.lease.epoch.current() || !packet.matches(transport, binding, source) {
                    return Err(StreamControlError::Authority);
                }
                Ok(route.lease.clone())
            }
            PrivateRoute::Sip(route) => route.packet.admit(scope, source, transport, binding),
        }
    }
}

enum Stage {
    Start {
        policy: Weak<Policy>,
    },
    Exit {
        policy: Weak<Policy>,
        exit: Arc<Exit>,
    },
}

struct Staged {
    group: Arc<PrivateGroup>,
    stage: Stage,
}

impl PrivateAudioPublication for Staged {
    fn publication(&self) -> PeerCutPublication {
        match &self.stage {
            Stage::Start { .. } => self.group.cut.publication.clone(),
            Stage::Exit { exit, .. } => exit.signal.clone(),
        }
    }

    fn current(&self) -> bool {
        match &self.stage {
            Stage::Start { .. } => self
                .group
                .routes
                .snapshot()
                .is_ok_and(|routes| routes.values().all(PrivateRoute::ready)),
            // Returning from a stopped private pair remains safe if the
            // original return owns the actual scene. Its use is rechecked by Core.
            Stage::Exit { .. } => {
                self.group.cut.publication.is_published() && !self.group.restored()
            }
        }
    }
}

impl Drop for Staged {
    fn drop(&mut self) {
        match &self.stage {
            Stage::Start { policy } if !self.group.cut.publication.is_published() => {
                self.group.cut.staged.store(false, Ordering::Release);
                if let Some(policy) = policy.upgrade() {
                    if let Ok(mut packets) = policy.private_rtp.try_lock() {
                        packets.retain(|_, value| !Arc::ptr_eq(value, &self.group));
                    }
                }
            }
            Stage::Exit { policy, exit } if exit.published() => {
                // Publish rejection for excluded physical incarnations before
                // removing both aliases of the private route. In-flight
                // packet readers holding the old group see the same Core bit.
                for (member, retired) in &self.group.members {
                    if !exit.retained.contains(member) {
                        retired.store(true, Ordering::Release);
                    }
                }
                self.group.retire();
                if let Some(policy) = policy.upgrade() {
                    let mut packets = policy.private_rtp.lock().unwrap_or_else(|e| e.into_inner());
                    packets.retain(|_, value| !Arc::ptr_eq(value, &self.group));
                }
            }
            Stage::Exit { exit, .. } => {
                self.group.restoration.rcu(|current| {
                    current
                        .as_ref()
                        .filter(|value| !Arc::ptr_eq(value, exit))
                        .cloned()
                });
            }
            Stage::Start { .. } => {}
        }
    }
}

impl Policy {
    pub(in crate::canonical_media) fn stage_private_rtp(
        &self,
        plan: &AudioAudiencePlan,
        edges: &[SelectedRtpEdge],
        held: &(dyn Any + Send + Sync),
    ) -> ControlResult<Option<Box<dyn PrivateAudioPublication>>> {
        let Some(invocation) = held.downcast_ref::<AudienceInvocation>() else {
            return Ok(None);
        };
        if !std::ptr::eq(self, Arc::as_ptr(&invocation.policy))
            || !invocation.plan.same_intent(plan)
            || !invocation.read.current()
            || invocation.cancel.is_cancelled()
        {
            return Err(StreamControlError::Authority);
        }
        let stage = match &invocation.read {
            AudienceRead::Consult(read, Some(seal)) => {
                self.stage_private_start(invocation, edges, read, seal)?
            }
            AudienceRead::Return(read) => {
                match invocation
                    .policy
                    .stage_private_restore(read.consultation_record_id())?
                {
                    Some(stage) => stage,
                    None => return Ok(None),
                }
            }
            AudienceRead::Consult(_, None) | AudienceRead::Handoff(_) => return Ok(None),
        };
        Ok(Some(Box::new(stage)))
    }

    fn stage_private_start(
        &self,
        invocation: &AudienceInvocation,
        edges: &[SelectedRtpEdge],
        read: &NativeConsultationRead,
        seal: &Arc<NativePrivateConsultationSeal>,
    ) -> ControlResult<Staged> {
        if edges.len() != 2 {
            return Err(StreamControlError::Authority);
        }
        let cut = Arc::new(CutVisibility {
            publication: PeerCutPublication::default(),
            staged: AtomicBool::new(true),
        });
        let restoration = Arc::new(ArcSwapOption::empty());
        let alive = Arc::new(AtomicBool::new(true));
        let (routes, members, primary) = if edges.iter().any(|edge| {
            edge.target.transport == Transport::Sip || edge.source.transport == Transport::Sip
        }) {
            sip::stage_mixed_routes(self, read, seal, edges, &alive, &cut, &restoration)?
        } else {
            let mut routes = BTreeMap::new();
            let mut members = BTreeMap::new();
            let mut primary = None;
            for edge in edges {
                let target = self.entry(&edge.target.connection)?;
                let source = self.entry(&edge.source.connection)?;
                if target.has_ordinary_established_rtp() {
                    if primary.replace(edge.target.connection.clone()).is_some() {
                        return Err(StreamControlError::Authority);
                    }
                }
                if members
                    .insert(
                        edge.target.connection.clone(),
                        target.private_audio_retired.clone(),
                    )
                    .is_some()
                    || edge.target.connection == edge.source.connection
                {
                    return Err(StreamControlError::Authority);
                }
                let route = build_private_route(
                    &self.store,
                    Some(read),
                    seal,
                    &target,
                    Some(&source),
                    RtpRouteSelection::Receive(vec![edge.clone()]),
                    &alive,
                    &cut,
                    &restoration,
                )
                .map_err(packet_authority_error)?;
                routes.insert(
                    (
                        edge.target.connection.clone(),
                        Some(edge.source.connection.clone()),
                    ),
                    PrivateRoute::Signed(route),
                );
                let unary = build_private_route(
                    &self.store,
                    Some(read),
                    seal,
                    &source,
                    None,
                    RtpRouteSelection::Publish(vec![edge.source.clone()]),
                    &alive,
                    &cut,
                    &restoration,
                )
                .map_err(packet_authority_error)?;
                routes.insert(
                    (edge.source.connection.clone(), None),
                    PrivateRoute::Signed(unary),
                );
            }
            let primary = primary.ok_or(StreamControlError::Authority)?;
            if edges
                .iter()
                .any(|edge| !members.contains_key(&edge.source.connection))
                || routes.len() != 4
            {
                return Err(StreamControlError::Authority);
            }
            (routes, members, primary)
        };
        let group = Arc::new(PrivateGroup {
            record: seal.record_id().into(),
            primary,
            members,
            cut,
            restoration,
            routes: Published::new(routes),
            previous: std::sync::OnceLock::new(),
            seal: seal.clone(),
            alive,
        });
        let mut registered = self.private_rtp.try_lock().map_err(metadata_contention)?;
        registered.retain(|_, group| group.cut.staged.load(Ordering::Acquire) && !group.restored());
        if registered.len() + group.members.len() > self.capacity
            || group
                .members
                .keys()
                .any(|member| registered.contains_key(member))
        {
            return Err(StreamControlError::Authority);
        }
        for member in group.members.keys() {
            registered.insert(member.clone(), group.clone());
        }
        Ok(Staged {
            group,
            stage: Stage::Start {
                policy: Arc::downgrade(&invocation.policy),
            },
        })
    }

    pub(crate) fn promote_active_private_routes(
        &self,
        record: &str,
    ) -> connect_protocol::Result<()> {
        let groups = self
            .private_rtp
            .snapshot()
            .map_err(|_| connect_protocol::Error::storage())?;
        let Some(group) = groups
            .values()
            .find(|group| group.record == record && group.selected())
        else {
            return Ok(());
        };
        if group.previous.get().is_some() {
            return Ok(());
        }
        let old = group
            .routes
            .snapshot()
            .map_err(|_| connect_protocol::Error::storage())?;
        let mut routes = BTreeMap::new();
        for ((target, source), route) in old.iter() {
            let renewed = match route {
                PrivateRoute::Signed(route) => {
                    let target = self.entry(target).map_err(established_preparation_error)?;
                    let source = source
                        .as_ref()
                        .map(|source| self.entry(source))
                        .transpose()
                        .map_err(established_preparation_error)?;
                    PrivateRoute::Signed(build_private_route(
                        &self.store,
                        None,
                        &group.seal,
                        &target,
                        source.as_deref(),
                        route.selection.as_ref().clone(),
                        &group.alive,
                        &group.cut,
                        &group.restoration,
                    )?)
                }
                PrivateRoute::Sip(route) => {
                    PrivateRoute::Sip(route.renew(&self.store, &group.seal)?)
                }
            };
            routes.insert((target.clone(), source.clone()), renewed);
        }
        if !group.selected() || !group.alive.load(Ordering::Acquire) {
            return Ok(());
        }
        let mut publication = group
            .routes
            .try_lock()
            .map_err(metadata_contention)
            .map_err(established_preparation_error)?;
        // The physical Ports and selected rights are unchanged. Preserve
        // original queued packet epochs through their existing horizon.
        if group.previous.set(old).is_ok() {
            *publication = routes;
        }
        Ok(())
    }

    fn private_group(&self, record: &str) -> ControlResult<Option<Arc<PrivateGroup>>> {
        Ok(self
            .private_rtp
            .snapshot()
            .map_err(denied)?
            .values()
            .find(|group| group.record == record && group.selected())
            .cloned())
    }

    fn stage_private_restore(self: &Arc<Self>, record: &str) -> ControlResult<Option<Staged>> {
        let Some(group) = self.private_group(record)? else {
            return Ok(None);
        };
        let retained = BTreeSet::from([group.primary.clone()]);
        self.stage_private_exit(group, retained).map(Some)
    }

    pub(crate) fn stage_private_handoff_exit(
        self: &Arc<Self>,
        invocation: &crate::canonical_media::handoff::HandoffInvocation,
    ) -> ControlResult<Option<Box<dyn PrivateAudioPublication>>> {
        let context = invocation.read.context();
        let Some(record) = context.consultation_record_id.as_deref() else {
            return Ok(None);
        };
        let Some(group) = self.private_group(record)? else {
            return Ok(None);
        };
        let request = invocation.plan.media().request();
        if !Arc::ptr_eq(self, &invocation.policy)
            || !invocation.read.current()
            || invocation.cancel.is_cancelled()
            || request.operation_id != context.operation_record_id
            || Some(self.entry(&request.old)?.origin.connection_id())
                != context.source_connection_id.as_deref()
            || Some(self.entry(&request.admitted)?.origin.connection_id())
                != context.target_connection_id.as_deref()
            || self.entry(&request.retained)?.origin.connection_id()
                != context.retained_connection_id
        {
            return Err(StreamControlError::Authority);
        }
        // The authenticated final scene can select a separately prepared
        // successor. None of the former private-only connections inherit a
        // new public role by membership or participant ID alone.
        let mut retained = BTreeSet::from([request.admitted.clone(), request.retained.clone()]);
        if matches!(
            request.old_disposition,
            rvoip_core::staged_streams::handoff::OldHandoffDisposition::Observer
        ) {
            retained.insert(request.old.clone());
        }
        Ok(Some(Box::new(self.stage_private_exit(group, retained)?)))
    }

    fn stage_private_exit(
        self: &Arc<Self>,
        group: Arc<PrivateGroup>,
        retained: BTreeSet<ConnectionId>,
    ) -> ControlResult<Staged> {
        let exit = Arc::new(Exit {
            signal: PeerCutPublication::default(),
            retained,
        });
        let original = group
            .restoration
            .compare_and_swap(&None::<Arc<Exit>>, Some(exit.clone()));
        if original.is_some() {
            return Err(StreamControlError::MetadataBusy);
        }
        Ok(Staged {
            group,
            stage: Stage::Exit {
                policy: Arc::downgrade(self),
                exit,
            },
        })
    }

    pub(in crate::canonical_media) fn remove_private_rtp_member(&self, id: &ConnectionId) {
        let mut groups = self.private_rtp.lock().unwrap_or_else(|e| e.into_inner());
        let Some(group) = groups.get(id).cloned() else {
            return;
        };
        group.retire();
        // One live member can still take an authorized Return. Once none
        // remains, no public successor or physical private route can exist.
        let registered = group.members.keys().any(|member| {
            self.entries
                .snapshot()
                .is_ok_and(|v| v.contains_key(member))
                || self.initial_target(member).ok().flatten().is_some()
                || self.telephone_target(member).ok().flatten().is_some()
        });
        if !registered {
            groups.retain(|_, existing| !Arc::ptr_eq(existing, &group));
        }
    }

    pub(crate) fn current_private_rtp_packet(
        &self,
        scope: &MediaScope<'_>,
        transport: Transport,
        binding: &ReadyMediaBinding,
    ) -> Option<ControlResult<Arc<dyn MediaAuthorityLease + Sync>>> {
        if binding.negotiated.requested.medium != Medium::Audio {
            return None;
        }
        let source = match scope.purpose {
            MediaPurpose::Publish => None,
            MediaPurpose::Receive { source } => Some(source),
            MediaPurpose::Control => return None,
        };
        let groups = match self.private_rtp.snapshot().map_err(denied) {
            Ok(groups) => groups,
            Err(error) => return Some(Err(error)),
        };
        let entries = match self.entries.snapshot().map_err(denied) {
            Ok(entries) => entries,
            Err(error) => return Some(Err(error)),
        };
        let excluded = |id: &ConnectionId| {
            groups
                .get(id)
                .is_some_and(|group| group.excludes_after_exit(id))
                || entries
                    .get(id)
                    .is_some_and(|entry| entry.private_audio_retired.load(Ordering::Acquire))
        };
        if excluded(scope.connection) || source.is_some_and(|source| excluded(&source.connection)) {
            return Some(Err(StreamControlError::Authority));
        }
        if let Some(group) = groups
            .get(scope.connection)
            .filter(|group| group.selected())
        {
            let current = match entries.get(scope.connection) {
                Some(entry) => self.scope(scope, entry),
                None if transport == Transport::Sip => Ok(()),
                None => Err(StreamControlError::Authority),
            };
            return Some(current.and_then(|()| group.admit(scope, source, transport, binding)));
        }
        source
            .and_then(|source| groups.get(&source.connection))
            .filter(|group| group.selected())
            .map(|_| Err(StreamControlError::Authority))
    }
}

fn build_private_route(
    store: &Store,
    read: Option<&NativeConsultationRead>,
    seal: &Arc<NativePrivateConsultationSeal>,
    target: &Connection,
    source: Option<&Connection>,
    selection: RtpRouteSelection,
    alive: &Arc<AtomicBool>,
    cut: &Arc<CutVisibility>,
    restoration: &Restoration,
) -> connect_protocol::Result<Route> {
    let footprint = selection.footprint()?;
    let install = |facts: &NativeEstablishedMediaFacts<'_>| {
        let owner = physical_owner(
            target,
            facts.target(),
            source.is_some(),
            &selection.ports(false),
            true,
        )?;
        if let Some(source) = source {
            physical_owner(
                source,
                facts
                    .source()
                    .ok_or_else(connect_protocol::Error::forbidden)?,
                false,
                &selection.ports(true),
                true,
            )?;
        }
        Ok(PacketBinding {
            owner: Arc::new(owner),
            source: source.map(|source| source.origin.clone()),
            may_publish: !facts.target().publication_suspended,
            selection: Arc::new(selection),
        })
    };
    let source_origin = source.map(|source| source.origin.as_ref());
    let authority = match read {
        Some(read) => store.stage_native_private_audio(
            &target.origin,
            source_origin,
            read,
            seal,
            &footprint,
            install,
        ),
        None => store.install_confirmed_native_private_audio(
            &target.origin,
            source_origin,
            seal,
            &footprint,
            install,
        ),
    }?;
    let expires_at = chrono::DateTime::from_timestamp(authority.expires_at(), 0)
        .ok_or_else(connect_protocol::Error::forbidden)?;
    let facts = authority.admit()?;
    let selection = facts.selection.clone();
    let lease = Arc::new(Lease {
        owner: facts.owner.clone(),
        epoch: Arc::new(Epoch {
            store: authority.packet_epoch(),
            target: alive.clone(),
            source: None,
            cut: Some(cut.clone()),
            restore: Some(restoration.clone()),
        }),
        expires_at,
    });
    Ok(Arc::new(InstalledRoute {
        authority,
        lease,
        selection,
    }))
}
