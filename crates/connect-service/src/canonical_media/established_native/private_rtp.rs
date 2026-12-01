//! Installed private duplex audio tied to the actual Core audience cut.
use super::*;
use crate::canonical_media::consultation::{AudienceInvocation, AudienceRead};
use connect_store::{NativeConsultationRead, NativePrivateConsultationSeal};
use rvoip_core::staged_streams::{audience::AudioAudiencePlan, PrivateAudioPublication};

type Pair = (ConnectionId, Option<ConnectionId>);
type Restoration = Arc<ArcSwapOption<PeerCutPublication>>;

pub(in crate::canonical_media) struct PrivateGroup {
    record: String,
    primary: ConnectionId,
    members: BTreeSet<ConnectionId>,
    cut: Arc<CutVisibility>,
    restoration: Restoration,
    routes: Published<BTreeMap<Pair, Route>>,
    previous: std::sync::OnceLock<Arc<BTreeMap<Pair, Route>>>,
    seal: Arc<NativePrivateConsultationSeal>,
    alive: Arc<AtomicBool>,
}

impl PrivateGroup {
    fn restored(&self) -> bool {
        self.restoration
            .load()
            .as_ref()
            .is_some_and(|signal| signal.is_published())
    }

    fn selected(&self) -> bool {
        self.cut.publication.is_published() && !self.restored()
    }

    fn admit(
        &self,
        target: &ConnectionId,
        source: Option<&MediaSource>,
        transport: Transport,
        binding: &ReadyMediaBinding,
    ) -> ControlResult<Arc<dyn MediaAuthorityLease + Sync>> {
        let routes = self.routes.snapshot().map_err(denied)?;
        let route = routes
            .iter()
            .find_map(|((receiver, publisher), route)| {
                (receiver == target
                    && publisher.as_ref() == source.map(|source| &source.connection))
                .then_some(route)
            })
            .ok_or(StreamControlError::Authority)?;
        let packet = route
            .authority
            .admit()
            .map_err(|_| StreamControlError::Authority)?;
        if !route.lease.epoch.current() || !packet.matches(transport, binding, source) {
            return Err(StreamControlError::Authority);
        }
        Ok(route.lease.clone())
    }
}

enum Stage {
    Start {
        policy: Weak<Policy>,
    },
    Restore {
        publication: Arc<PeerCutPublication>,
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
            Stage::Restore { publication } => publication.as_ref().clone(),
        }
    }

    fn current(&self) -> bool {
        match &self.stage {
            Stage::Start { .. } => self.group.routes.snapshot().is_ok_and(|routes| {
                routes
                    .values()
                    .all(|route| route.lease.epoch.store.current())
            }),
            // Returning from a stopped private pair remains safe if the
            // original return owns the actual scene. Its use is rechecked by Core.
            Stage::Restore { .. } => {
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
            Stage::Restore { publication } if publication.is_published() => {
                self.group.alive.store(false, Ordering::Release);
                if let Ok(routes) = self.group.routes.snapshot() {
                    for route in routes.values() {
                        route.authority.retire();
                    }
                }
            }
            Stage::Restore { publication } => {
                self.group.restoration.rcu(|current| {
                    current
                        .as_ref()
                        .filter(|value| !Arc::ptr_eq(value, publication))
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
                if edges.iter().any(|edge| {
                    edge.target.transport == Transport::Sip
                        || edge.source.transport == Transport::Sip
                }) {
                    // The separately owned SIP grant must stage both mixed
                    // peers before this shared cut can become installed.
                    return Ok(None);
                }
                self.stage_private_start(invocation, edges, read, seal)?
            }
            AudienceRead::Return(read) => {
                match self.stage_private_restore(read.consultation_record_id())? {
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
        let mut routes = BTreeMap::new();
        let mut members = BTreeSet::new();
        let mut primary = None;
        for edge in edges {
            let target = self.entry(&edge.target.connection)?;
            let source = self.entry(&edge.source.connection)?;
            if target.has_ordinary_established_rtp() {
                if primary.replace(edge.target.connection.clone()).is_some() {
                    return Err(StreamControlError::Authority);
                }
            }
            if !members.insert(edge.target.connection.clone())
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
                route,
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
            routes.insert((edge.source.connection.clone(), None), unary);
        }
        let primary = primary.ok_or(StreamControlError::Authority)?;
        if edges
            .iter()
            .any(|edge| !members.contains(&edge.source.connection))
            || routes.len() != 4
        {
            return Err(StreamControlError::Authority);
        }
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
                .iter()
                .any(|member| registered.contains_key(member))
        {
            return Err(StreamControlError::Authority);
        }
        for member in &group.members {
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
            let target = self.entry(target).map_err(established_preparation_error)?;
            let source = source
                .as_ref()
                .map(|source| self.entry(source))
                .transpose()
                .map_err(established_preparation_error)?;
            let renewed = build_private_route(
                &self.store,
                None,
                &group.seal,
                &target,
                source.as_deref(),
                route.selection.as_ref().clone(),
                &group.alive,
                &group.cut,
                &group.restoration,
            )?;
            routes.insert(
                (
                    ConnectionId::from_string(target.origin.runtime_connection_id()),
                    source.map(|source| {
                        ConnectionId::from_string(source.origin.runtime_connection_id())
                    }),
                ),
                renewed,
            );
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

    fn stage_private_restore(&self, record: &str) -> ControlResult<Option<Staged>> {
        let groups = self.private_rtp.snapshot().map_err(denied)?;
        let Some(group) = groups
            .values()
            .find(|group| group.record == record && group.selected())
        else {
            return Ok(None);
        };
        let publication = Arc::new(PeerCutPublication::default());
        let old = group
            .restoration
            .compare_and_swap(&None::<Arc<PeerCutPublication>>, Some(publication.clone()));
        if old.is_some() {
            return Err(StreamControlError::MetadataBusy);
        }
        Ok(Some(Staged {
            group: group.clone(),
            stage: Stage::Restore { publication },
        }))
    }

    pub(in crate::canonical_media) fn current_private_rtp_packet(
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
        let belongs_to_private = |id: &ConnectionId| {
            groups
                .get(id)
                .filter(|group| group.selected() || (group.restored() && id != &group.primary))
        };
        if let Some(group) = belongs_to_private(scope.connection) {
            let packet = group.admit(scope.connection, source, transport, binding);
            return Some(packet);
        }
        source
            .and_then(|source| belongs_to_private(&source.connection))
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
