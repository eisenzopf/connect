//! Stage selected RTP permission on both sides of one Core credential change.
use super::super::{credential_refresh::RtpCredentialOwner, sip_installed::StagedSipRoute};
use super::*;
use connect_store::{
    NativeCredentialRefreshAttempt, NativeCredentialRefreshPlan, PeerAuthorityGuard,
};
use rvoip_core::orchestrator::Orchestrator;

pub(crate) struct StagedCredentialRtp {
    policy: Arc<Policy>,
    owners: BTreeMap<ConnectionId, Arc<RtpCredentialOwner>>,
    routes: Vec<StagedOrdinaryRtp>,
    sip: Vec<StagedSipRoute>,
}

impl StagedCredentialRtp {
    pub(crate) fn finish(mut self) {
        for route in &mut self.routes {
            route.commit();
        }
    }

    pub(crate) fn is_ready(&self) -> bool {
        self.sip.iter().all(StagedSipRoute::ready)
            && self
                .routes
                .iter()
                .flat_map(|entry| &entry.inserted)
                .all(|(_, _, route)| {
                    route.lease.epoch.live()
                        && route.authority.selected_binding().is_ok()
                        && !route.selection.is_retired()
                })
    }
}

impl Drop for StagedCredentialRtp {
    fn drop(&mut self) {
        if let Ok(mut pending) = self.policy.credential_rtp.lock() {
            pending.retain(|id, owner| {
                self.owners
                    .get(id)
                    .is_none_or(|actual| !Arc::ptr_eq(actual, owner))
            });
        }
        // A failed install must also release the exact custodian waiting
        // between Core publication and the service registry swap.
        for (id, owner) in &self.owners {
            if owner.successor_current()
                && self
                    .policy
                    .entry(id)
                    .is_ok_and(|live| Arc::ptr_eq(&live, &owner.previous))
            {
                owner.previous.physical_retirement.changed.notify_waiters();
            }
        }
    }
}

impl Policy {
    #[cfg(feature = "test-support")]
    pub(crate) fn staged_publisher_credential_epochs_for_test(
        &self,
        connection: &str,
    ) -> connect_protocol::Result<(bool, bool)> {
        let owners = self
            .credential_rtp
            .snapshot()
            .map_err(|_| connect_protocol::Error::storage())?;
        let owner = owners
            .values()
            .find(|owner| owner.previous.origin.connection_id() == connection)
            .ok_or_else(connect_protocol::Error::forbidden)?;
        let active =
            |entry: &Connection| {
                entry.established_quic.as_ref().is_some_and(|state| {
                    state.routes.snapshot().is_ok_and(|routes| {
                        routes.selected_publish.values().flatten().any(|route| {
                            route.lease.epoch.current() && !route.selection.is_retired()
                        })
                    })
                })
            };
        Ok((active(&owner.previous), active(&owner.successor)))
    }

    pub(crate) fn prepare_credential_rtp_selection(
        &self,
        core: &Orchestrator,
        owners: &BTreeMap<ConnectionId, Arc<RtpCredentialOwner>>,
    ) -> connect_protocol::Result<BTreeSet<(SessionId, ConnectionId, Option<ConnectionId>)>> {
        let mut selected = BTreeSet::new();
        for (id, owner) in owners {
            let session = SessionId::from_string(owner.previous.origin.session_id());
            let hints = core
                .staged_media_route_preparation_hints(&session, id)
                .map_err(crate::canonical_runtime::participant_observation_error)?;
            selected.extend(
                hints
                    .into_iter()
                    .map(|(target, source)| (session.clone(), target, source)),
            );
            selected.insert((session, id.clone(), None));
        }
        // Do this before reserving a durable credential attempt. Already-cut
        // SIP programme edges stay on their original owner until ordinary
        // enrollment. No unrelated or merely prepared phone route defers it.
        for (session, target, source) in &selected {
            let Some(source) = source else { continue };
            let peer = match (owners.get(target), owners.get(source)) {
                (Some(_), None) => source,
                (None, Some(_)) => target,
                _ => continue,
            };
            if let Some(leg) = self
                .telephone_target(peer)
                .map_err(established_preparation_error)?
            {
                leg.require_no_programme_credential_overlap(|| {
                    core.try_selected_rtp_pair(session, target, source)
                        .map_err(crate::canonical_runtime::participant_observation_error)
                })?;
            }
        }
        Ok(selected)
    }

    pub(crate) fn stage_credential_rtp(
        self: &Arc<Self>,
        core: &Orchestrator,
        plan: &NativeCredentialRefreshPlan,
        attempt: &NativeCredentialRefreshAttempt,
        proof: &PeerAuthorityGuard,
        owners: &BTreeMap<ConnectionId, Arc<RtpCredentialOwner>>,
        selected: BTreeSet<(SessionId, ConnectionId, Option<ConnectionId>)>,
    ) -> connect_protocol::Result<StagedCredentialRtp> {
        let mut staged = StagedCredentialRtp {
            policy: self.clone(),
            owners: owners.clone(),
            routes: Vec::new(),
            sip: Vec::new(),
        };
        let mut phones = BTreeMap::new();
        for (id, owner) in owners {
            if let Some(phone) = owner.retained_telephone()? {
                phones.insert(phone, id);
            }
        }
        for (session, target, source) in selected {
            // The call of a moved phone is staged once, as a whole pair, by
            // the Session owner that holds it. No other peer may borrow this.
            let paired = |phone: &ConnectionId, native: &ConnectionId| {
                phones.get(phone).is_some_and(|owner| *owner == native)
            };
            if match &source {
                Some(source) => paired(&target, source) || paired(source, &target),
                None => phones.contains_key(&target) && !owners.contains_key(&target),
            } {
                continue;
            }
            if self.staged_with_private_phone(&target, source.as_ref())? {
                continue;
            }
            // Core also reports the remote publisher by itself when the
            // rotating native peer receives its audio. The SIP publisher
            // keeps its own signer. Its mixed edge is checked separately.
            if source.is_none()
                && !staged.owners.contains_key(&target)
                && (self
                    .initial_target(&target)
                    .map_err(established_preparation_error)?
                    .is_some_and(|leg| leg.uses_installed_rtp())
                    || self
                        .telephone_target(&target)
                        .map_err(established_preparation_error)?
                        .is_some_and(|leg| leg.uses_installed_rtp()))
            {
                continue;
            }
            if let Some(source) = source.as_ref() {
                let rotating = match (staged.owners.get(&target), staged.owners.get(source)) {
                    (Some(owner), None) => Some((owner, source)),
                    (None, Some(owner)) => Some((owner, &target)),
                    _ => None,
                };
                if let Some((owner, peer)) = rotating {
                    if let Some(routes) = self.stage_sip_credential_routes(
                        core, plan, attempt, proof, owner, &session, peer, &target, source,
                    )? {
                        // This selected edge belongs to the SIP adapter. Its
                        // phone has no entry in the native connection registry.
                        staged.sip.extend(routes);
                        continue;
                    }
                }
            }
            let Some(targets) = self.credential_rtp_versions(&staged.owners, &target)? else {
                continue;
            };
            let (sources, selections) = if let Some(source) = source {
                let Some(sources) = self.credential_rtp_versions(&staged.owners, &source)? else {
                    continue;
                };
                let edges = core
                    .try_selected_rtp_pair(&session, &target, &source)
                    .map_err(core_rtp_metadata_error)
                    .map_err(established_preparation_error)?;
                (
                    sources.into_iter().map(Some).collect::<Vec<_>>(),
                    edges
                        .into_iter()
                        .map(|edge| RtpRouteSelection::Receive(vec![edge]))
                        .collect::<Vec<_>>(),
                )
            } else {
                let ports = core
                    .try_selected_rtp_publishers(&session, &target)
                    .map_err(core_rtp_metadata_error)
                    .map_err(established_preparation_error)?;
                (
                    vec![None],
                    ports
                        .into_iter()
                        .map(|port| RtpRouteSelection::Publish(vec![port]))
                        .collect(),
                )
            };
            for target in &targets {
                let mut registration = StagedOrdinaryRtp {
                    target: target.entry.clone(),
                    inserted: Vec::new(),
                    committed: false,
                };
                for source in &sources {
                    for selection in &selections {
                        if let Some(route) = target.stage_selection(
                            &self.store,
                            plan,
                            attempt,
                            proof,
                            source.as_ref(),
                            selection,
                        )? {
                            registration.inserted.push(route);
                        }
                    }
                }
                staged.routes.push(registration);
            }
        }
        let mut pending = self
            .credential_rtp
            .try_lock()
            .map_err(|_| established_preparation_error(StreamControlError::MetadataBusy))?;
        if staged
            .owners
            .keys()
            .any(|connection| pending.contains_key(connection))
        {
            return Err(established_preparation_error(
                StreamControlError::MetadataBusy,
            ));
        }
        pending.extend(
            staged
                .owners
                .iter()
                .map(|(id, owner)| (id.clone(), owner.clone())),
        );
        drop(pending);
        Ok(staged)
    }

    fn credential_rtp_versions(
        &self,
        owners: &BTreeMap<ConnectionId, Arc<RtpCredentialOwner>>,
        id: &ConnectionId,
    ) -> connect_protocol::Result<Option<Vec<Version>>> {
        if let Some(owner) = owners.get(id) {
            if !owner.previous.has_ordinary_established_rtp() {
                return Ok(None);
            }
            return Ok(Some(vec![
                Version {
                    entry: owner.previous.clone(),
                    owner: Some(owner.clone()),
                    successor: false,
                },
                Version {
                    entry: owner.successor.clone(),
                    owner: Some(owner.clone()),
                    successor: true,
                },
            ]));
        }
        let entry = match self.entry(id) {
            Ok(entry) => entry,
            Err(StreamControlError::NotReady) => return Ok(None),
            Err(error) => return Err(established_preparation_error(error)),
        };
        if !entry.has_ordinary_established_rtp() {
            return Ok(None);
        }
        Ok(Some(vec![Version {
            entry,
            owner: None,
            successor: false,
        }]))
    }
}

struct Version {
    entry: Arc<Connection>,
    owner: Option<Arc<RtpCredentialOwner>>,
    successor: bool,
}

impl Version {
    fn fence(&self, lease: &Lease, source: bool) -> connect_protocol::Result<()> {
        if let Some(owner) = &self.owner {
            lease.epoch.credential.fence(
                source,
                owner
                    .epoch_for(&self.entry)
                    .map_err(established_preparation_error)?,
            );
        }
        Ok(())
    }

    fn stage_selection(
        &self,
        store: &Store,
        plan: &NativeCredentialRefreshPlan,
        attempt: &NativeCredentialRefreshAttempt,
        proof: &PeerAuthorityGuard,
        source: Option<&Self>,
        selection: &RtpRouteSelection,
    ) -> connect_protocol::Result<Option<(Option<ConnectionId>, StreamId, Route)>> {
        let target_state = self
            .entry
            .established_quic
            .as_ref()
            .ok_or_else(connect_protocol::Error::forbidden)?;
        let source_state = source
            .map(|version| {
                version
                    .entry
                    .established_quic
                    .as_ref()
                    .ok_or_else(connect_protocol::Error::forbidden)
            })
            .transpose()?;
        let source_id = source
            .map(|source| ConnectionId::from_string(source.entry.origin.runtime_connection_id()));
        let port = selection
            .target_port()
            .ok_or_else(connect_protocol::Error::forbidden)?
            .binding
            .transport_id
            .clone();
        if !self.successor && !source.is_some_and(|source| source.successor) {
            let current = target_state
                .routes
                .snapshot()
                .map_err(|_| connect_protocol::Error::storage())?;
            for route in current.selected(source_id.as_ref(), &port) {
                if route.selection.same_port(selection)
                    && same_source_lifetime(
                        route.lease.epoch.source.as_ref(),
                        source_state.map(|state| &state.alive),
                    )
                {
                    self.fence(&route.lease, false)?;
                    if let Some(source) = source {
                        source.fence(&route.lease, true)?;
                    }
                }
            }
            return Ok(None);
        }
        let footprint = selection.footprint()?;
        let authority = store.stage_native_credential_selected_rtp(
            plan,
            attempt,
            proof,
            &self.entry.origin,
            source.map(|source| &source.entry.origin),
            &footprint,
            |facts| {
                target_state.prepare(
                    &self.entry,
                    source
                        .zip(source_state)
                        .map(|(source, state)| (source.entry.as_ref(), state)),
                    facts,
                    selection.clone(),
                )
            },
        );
        // Store distinguishes exact credential scope reduction from an
        // ambiguous refusal while validating the original selected route.
        let Some(authority) = authority? else {
            return Ok(None);
        };
        let route = target_state.bind(authority, source_state, None)?;
        self.fence(&route.lease, false)?;
        if let Some(source) = source {
            source.fence(&route.lease, true)?;
        }
        if !target_state.publish_selected(source_id.as_ref(), &port, &route)? {
            return Err(connect_protocol::Error::forbidden());
        }
        Ok(Some((source_id, port, route)))
    }
}
