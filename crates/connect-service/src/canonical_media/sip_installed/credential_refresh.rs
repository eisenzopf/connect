//! Stage each retained mixed edge against the exact current SIP leg and shared
//! Core credential revision. Credentials change while the RTP ports stay put.
use super::*;
use crate::canonical_media::credential_refresh::RtpCredentialOwner;
use connect_store::{
    NativeCredentialRefreshAttempt, NativeCredentialRefreshPlan, PeerAuthorityGuard,
};
use rvoip_core::orchestrator::Orchestrator;

impl Installed {
    pub(in crate::canonical_media) fn fence_credential(
        &self,
        source: bool,
        epoch: Arc<dyn PacketEpoch>,
    ) {
        self.lease.epoch.credential.fence(source, epoch);
    }

    pub(in crate::canonical_media) fn fence_credential_dependency(
        &self,
        id: &str,
        epoch: Arc<dyn PacketEpoch>,
    ) -> ControlResult<()> {
        self.lease.epoch.credential.fence_dependency(id, epoch)
    }

    pub(in crate::canonical_media) fn credential_current(&self) -> bool {
        self.lease.epoch.credential.current()
    }
}

impl Policy {
    #[cfg(feature = "test-support")]
    pub(crate) fn staged_sip_credential_epochs_for_test(
        &self,
        native: &str,
        phone: &str,
    ) -> connect_protocol::Result<[(bool, bool); 2]> {
        let owners = self
            .credential_rtp
            .snapshot()
            .map_err(|_| connect_protocol::Error::storage())?;
        let (id, rotation) = owners
            .iter()
            .find(|(_, owner)| owner.previous.origin.connection_id() == native)
            .ok_or_else(connect_protocol::Error::forbidden)?;
        let phone = ConnectionId::from_string(phone);
        let initial;
        let established;
        let routes = if let Some(leg) = self.initial_target(&phone).map_err(packet_prepare_error)? {
            initial = leg;
            initial.installed_routes()
        } else {
            established = self
                .telephone_target(&phone)
                .map_err(packet_prepare_error)?
                .ok_or_else(connect_protocol::Error::forbidden)?;
            established
                .installed_routes()
                .map_err(packet_prepare_error)?
        };
        let paths = routes
            .paths
            .snapshot()
            .map_err(|_| connect_protocol::Error::storage())?;
        Ok([Direction::IntoSip, Direction::OutOfSip].map(|direction| {
            let active = |entry: &Arc<Connection>| {
                paths.routes(direction, Some(id)).iter().any(|route| {
                    route
                        .native
                        .as_ref()
                        .is_some_and(|captured| captured.is(entry))
                        && route.lease.epoch.current()
                })
            };
            (active(&rotation.previous), active(&rotation.successor))
        }))
    }

    /// Some means the exact installed SIP edge was handled, even when
    /// the successor lost receive permission and keeps no route. None
    /// leaves the ordinary native lookup and all its refusals intact.
    pub(in crate::canonical_media) fn stage_sip_credential_routes(
        &self,
        core: &Orchestrator,
        plan: &NativeCredentialRefreshPlan,
        attempt: &NativeCredentialRefreshAttempt,
        proof: &PeerAuthorityGuard,
        rotation: &RtpCredentialOwner,
        session: &SessionId,
        peer_id: &ConnectionId,
        target: &ConnectionId,
        source: &ConnectionId,
    ) -> connect_protocol::Result<Option<Vec<StagedSipRoute>>> {
        if !rotation.previous.has_ordinary_established_rtp() {
            return Ok(None);
        }
        let leg = match self.initial_target(peer_id).map_err(packet_prepare_error)? {
            Some(leg) if leg.uses_installed_rtp() => CutLeg::Initial(leg),
            Some(_) => return Ok(None),
            None => match self
                .telephone_target(peer_id)
                .map_err(packet_prepare_error)?
            {
                Some(leg) if leg.uses_installed_rtp() => CutLeg::Established(leg),
                _ => return Ok(None),
            },
        };
        let (routes, origin, principal) = match &leg {
            CutLeg::Initial(leg) => (
                leg.installed_routes(),
                connect_store::SipCutPeer::Initial(leg.origin().map_err(packet_prepare_error)?),
                leg.target.principal.clone(),
            ),
            CutLeg::Established(leg) => (
                leg.installed_routes().map_err(packet_prepare_error)?,
                connect_store::SipCutPeer::Established(
                    leg.established_origin()
                        .ok_or_else(connect_protocol::Error::forbidden)?,
                ),
                leg.principal().map_err(packet_prepare_error)?,
            ),
        };
        if routes.private_audio_is_retired() {
            return Ok(None);
        }
        let edges = core
            .try_selected_rtp_pair(session, target, source)
            .map_err(crate::canonical_runtime::participant_observation_error)?;
        if edges.is_empty() {
            return Ok(None);
        }
        let mut staged = Vec::new();
        for edge in edges {
            let old = Requested::pair(&rotation.previous, &edge);
            let next = Requested::pair(&rotation.successor, &edge);
            let physical_phone = match next.direction {
                Direction::IntoSip => &edge.target,
                Direction::OutOfSip => &edge.source,
                Direction::Publish => return Err(connect_protocol::Error::forbidden()),
            };
            if physical_phone.transport != Transport::Sip || physical_phone.connection != *peer_id {
                return Err(connect_protocol::Error::forbidden());
            }
            let paths = routes
                .paths
                .snapshot()
                .map_err(|_| connect_protocol::Error::storage())?;
            let incumbent = paths
                .routes(old.direction, old.key())
                .iter()
                .find(|route| route.matches_request(&old) && route.lease.epoch.selected())
                .ok_or_else(|| packet_prepare_error(StreamControlError::NotReady))?;
            let originals = incumbent.permit.admit()?;
            let phone = if next.direction == Direction::IntoSip {
                &originals.target
            } else {
                originals
                    .source
                    .as_ref()
                    .ok_or_else(connect_protocol::Error::forbidden)?
            };
            let sip = CutOwner {
                owner: phone.clone(),
                principal: principal.clone(),
                epoch: incumbent.lease.epoch.clone(),
            };
            let request = next.cut_request(origin.clone())?;
            let permit = self.store.stage_credential_sip_pair(
                plan,
                attempt,
                proof,
                &rotation.successor.origin,
                &request,
                next.direction == Direction::OutOfSip,
            )?;
            if let Some(permit) = permit {
                let visibility = Visibility::Credential(
                    rotation
                        .epoch_for(&rotation.successor)
                        .map_err(packet_prepare_error)?,
                );
                staged.push(routes.stage(next, &sip, permit, visibility)?);
            }
            // A successor can intentionally lose just this direction. The old
            // packet has its own custody and stops at the same physical cut.
            incumbent.fence_credential(
                old.direction == Direction::IntoSip,
                rotation
                    .epoch_for(&rotation.previous)
                    .map_err(packet_prepare_error)?,
            );
        }
        Ok(Some(staged))
    }
}
