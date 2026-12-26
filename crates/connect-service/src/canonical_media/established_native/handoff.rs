//! Public handoff routes staged beside the incumbent, on the same Core release.
use super::*;
use crate::canonical_media::sip_installed::{CutOwner, HandoffPath};

type RouteKey = (ConnectionId, Option<ConnectionId>, EstablishedRtpFootprint);

pub(crate) struct SelectedHandoffRoutes {
    grouped: BTreeMap<RouteKey, RtpRouteSelection>,
    requests: Vec<NativeEstablishedRouteRequest>,
    phones: Vec<HandoffPath>,
}

pub(crate) struct SealedHandoffRoutes {
    routes: Vec<(
        RouteKey,
        RtpRouteSelection,
        connect_store::NativeEstablishedReplacementPermit,
    )>,
    phones: Vec<(HandoffPath, connect_store::SipCutPermit)>,
}

impl Policy {
    pub(crate) fn select_public_handoff_routes(
        &self,
        entries: &BTreeMap<ConnectionId, Arc<Connection>>,
        edges: &[SelectedRtpEdge],
        publishers: &[SelectedRtpPort],
    ) -> connect_protocol::Result<SelectedHandoffRoutes> {
        let mut selections = Vec::new();
        let mut phones = Vec::new();
        for edge in edges {
            if let Some(path) = self.sip_handoff_path(entries, edge)? {
                phones.push(path);
                continue;
            }
            selections.push((
                edge.target.connection.clone(),
                Some(edge.source.connection.clone()),
                RtpRouteSelection::Receive(vec![edge.clone()]),
            ));
        }
        for port in publishers {
            if port.transport == rvoip_core::Transport::Sip {
                continue;
            }
            selections.push((
                port.connection.clone(),
                None,
                RtpRouteSelection::Publish(vec![port.clone()]),
            ));
        }
        if selections.is_empty()
            || selections.len() + phones.len() > super::super::native_snapshots::MAX_ROUTE_SNAPSHOTS
        {
            return Err(connect_protocol::Error::forbidden());
        }
        // Coalesce equivalent formats on distinct selected physical Ports.
        let mut grouped = BTreeMap::<
            (ConnectionId, Option<ConnectionId>, EstablishedRtpFootprint),
            RtpRouteSelection,
        >::new();
        for (target, source, selection) in selections {
            let key = (target, source, selection.footprint()?);
            if let Some(existing) = grouped.get_mut(&key) {
                match (existing, selection) {
                    (RtpRouteSelection::Publish(a), RtpRouteSelection::Publish(b)) => a.extend(b),
                    (RtpRouteSelection::Receive(a), RtpRouteSelection::Receive(b)) => a.extend(b),
                    _ => return Err(connect_protocol::Error::forbidden()),
                }
            } else {
                grouped.insert(key, selection);
            }
        }
        let requests = grouped
            .keys()
            .map(|(target, source, footprint)| {
                Ok(NativeEstablishedRouteRequest {
                    target: entries
                        .get(target)
                        .ok_or_else(connect_protocol::Error::forbidden)?
                        .origin
                        .clone(),
                    source: source
                        .as_ref()
                        .map(|source| {
                            entries
                                .get(source)
                                .map(|entry| entry.origin.clone())
                                .ok_or_else(connect_protocol::Error::forbidden)
                        })
                        .transpose()?,
                    footprint: footprint.clone(),
                })
            })
            .collect::<connect_protocol::Result<_>>()?;
        Ok(SelectedHandoffRoutes {
            grouped,
            requests,
            phones,
        })
    }
}

impl SelectedHandoffRoutes {
    /// The kept phone's own current resources, which this switch must leave
    /// as they are. Empty when every party is on a device.
    pub(crate) fn phones(&self) -> BTreeMap<ConnectionId, CutOwner> {
        self.phones
            .iter()
            .map(|path| (path.phone().clone(), path.owner.clone()))
            .collect()
    }

    // Seal the chosen physical ports inside the same Store worker that
    // acquired the original Writer. No Session role is held by that worker.
    pub(crate) fn seal(
        self,
        store: &connect_store::Store,
        attempt: &connect_store::NativeHandoffAdmission,
        read: &connect_store::NativeHandoffRead,
    ) -> connect_protocol::Result<SealedHandoffRoutes> {
        let permits = store.stage_native_handoff_rtp_cut(attempt, read, self.requests)?;
        let requests = self
            .phones
            .iter()
            .map(|path| path.request.clone())
            .collect::<Vec<_>>();
        let phones = store.stage_native_handoff_sip_cut(attempt, read, &requests)?;
        if self.grouped.len() != permits.len() || self.phones.len() != phones.len() {
            return Err(connect_protocol::Error::storage());
        }
        let routes = self
            .grouped
            .into_iter()
            .zip(permits)
            .map(|((key, selection), permit)| (key, selection, permit))
            .collect();
        Ok(SealedHandoffRoutes {
            routes,
            phones: self.phones.into_iter().zip(phones).collect(),
        })
    }
}

impl SealedHandoffRoutes {
    // The Session cut can only bind ports from the retained, sealed selection.
    // This side has no Store accessor.
    pub(crate) fn stage(
        self,
        entries: &BTreeMap<ConnectionId, Arc<Connection>>,
        publication: PeerCutPublication,
    ) -> connect_protocol::Result<NativeQuicCut> {
        let mut cut = NativeQuicCut {
            visibility: Arc::new(CutVisibility {
                publication: publication.clone(),
                staged: AtomicBool::new(true),
            }),
            routes: Vec::new(),
            sip: Vec::new(),
        };
        for ((target_id, source_id, _), selection, permit) in self.routes {
            let target_entry = entries
                .get(&target_id)
                .ok_or_else(connect_protocol::Error::forbidden)?;
            let target = target_entry
                .established_quic
                .as_ref()
                .ok_or_else(connect_protocol::Error::forbidden)?;
            let source = source_id
                .as_ref()
                .map(|id| {
                    let entry = entries
                        .get(id)
                        .ok_or_else(connect_protocol::Error::forbidden)?;
                    Ok((
                        entry.as_ref(),
                        entry
                            .established_quic
                            .as_ref()
                            .ok_or_else(connect_protocol::Error::forbidden)?,
                    ))
                })
                .transpose()?;
            let payload = target.prepare(target_entry, source, &permit.facts(), selection)?;
            let routes = target.bind_selected(
                permit.into_binding(payload),
                source.map(|(_, state)| state),
                Some(cut.visibility.clone()),
            )?;
            for route in routes {
                let ports = route
                    .selection
                    .ports(false)
                    .into_iter()
                    .map(|port| port.binding.transport_id.clone())
                    .collect::<BTreeSet<_>>();
                cut.routes.push(StagedRoute {
                    target: Arc::downgrade(target_entry).into(),
                    source: source_id.clone(),
                    ports: ports.clone(),
                    route: route.clone(),
                });
                for port in ports {
                    if !target.publish_selected(source_id.as_ref(), &port, &route)? {
                        return Err(connect_protocol::Error::forbidden());
                    }
                }
            }
            // Prepared/private entries become ordinary only on this release.
            // Unpublished retries leave the old route and this flag inactive.
            if !target.is_ordinary() {
                target.replacement_cut.store(Some(cut.visibility.clone()));
            }
        }
        for (path, permit) in self.phones {
            cut.stage_sip(path.stage(permit, publication.clone())?);
        }
        Ok(cut)
    }
}
