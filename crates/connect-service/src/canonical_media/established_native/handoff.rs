//! Public handoff routes staged beside the incumbent, on the same Core release.
use super::*;

type RouteKey = (ConnectionId, Option<ConnectionId>, EstablishedRtpFootprint);

pub(crate) struct SelectedHandoffRoutes {
    grouped: BTreeMap<RouteKey, RtpRouteSelection>,
    requests: Vec<NativeEstablishedRouteRequest>,
}

pub(crate) struct SealedHandoffRoutes {
    routes: Vec<(
        RouteKey,
        RtpRouteSelection,
        connect_store::NativeEstablishedReplacementPermit,
    )>,
}

impl Policy {
    pub(crate) fn select_public_handoff_routes(
        &self,
        entries: &BTreeMap<ConnectionId, Arc<Connection>>,
        edges: &[SelectedRtpEdge],
        publishers: &[SelectedRtpPort],
    ) -> connect_protocol::Result<SelectedHandoffRoutes> {
        let mut selections = Vec::new();
        for edge in edges {
            selections.push((
                edge.target.connection.clone(),
                Some(edge.source.connection.clone()),
                RtpRouteSelection::Receive(vec![edge.clone()]),
            ));
        }
        for port in publishers {
            selections.push((
                port.connection.clone(),
                None,
                RtpRouteSelection::Publish(vec![port.clone()]),
            ));
        }
        if selections.is_empty()
            || selections.len() > super::super::native_snapshots::MAX_ROUTE_SNAPSHOTS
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
        Ok(SelectedHandoffRoutes { grouped, requests })
    }
}

impl SelectedHandoffRoutes {
    // Seal the chosen physical ports inside the same Store worker that
    // acquired the original Writer. No Session role is held by that worker.
    pub(crate) fn seal(
        self,
        store: &connect_store::Store,
        attempt: &connect_store::NativeHandoffAdmission,
        read: &connect_store::NativeHandoffRead,
    ) -> connect_protocol::Result<SealedHandoffRoutes> {
        #[cfg(feature = "test-support")]
        let permits = if attempt.has_prepared_writer_scopes() {
            store.stage_native_handoff_rtp_cut_pilot(attempt, read, self.requests)?
        } else {
            store.stage_native_handoff_rtp_cut(attempt, read, self.requests)?
        };
        #[cfg(not(feature = "test-support"))]
        let permits = store.stage_native_handoff_rtp_cut(attempt, read, self.requests)?;
        if self.grouped.len() != permits.len() {
            return Err(connect_protocol::Error::storage());
        }
        let routes = self
            .grouped
            .into_iter()
            .zip(permits)
            .map(|((key, selection), permit)| (key, selection, permit))
            .collect();
        Ok(SealedHandoffRoutes { routes })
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
                publication,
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
                    target: Arc::downgrade(target_entry),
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
        Ok(cut)
    }
}
