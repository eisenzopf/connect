//! Audio between a kept phone and the devices of one handoff. These routes are
//! prepared beside the ones in use and stay silent until the same switch that
//! moves the devices.
use super::*;

pub(in crate::canonical_media) struct HandoffPath {
    leg: CutLeg,
    pub(in crate::canonical_media) owner: CutOwner,
    pub(in crate::canonical_media) request: connect_store::SipHandoffRequest,
    native: Arc<Connection>,
    edge: SelectedRtpEdge,
}

impl HandoffPath {
    pub(in crate::canonical_media) fn phone(&self) -> &ConnectionId {
        self.owner.owner.connection.connection()
    }

    pub(in crate::canonical_media) fn stage(
        &self,
        permit: connect_store::SipCutPermit,
        publication: PeerCutPublication,
    ) -> connect_protocol::Result<StagedSipRoute> {
        self.leg.routes()?.stage_beside(
            Requested::pair(&self.native, &self.edge),
            &self.owner,
            permit,
            Visibility::Managed(publication),
        )
    }
}

impl Policy {
    /// The phone's side of the selected edges, if an edge has one. The phone
    /// itself keeps its own route for speaking, which no handoff touches.
    pub(in crate::canonical_media) fn sip_handoff_path(
        &self,
        entries: &BTreeMap<ConnectionId, Arc<Connection>>,
        edge: &SelectedRtpEdge,
    ) -> connect_protocol::Result<Option<HandoffPath>> {
        let (phone, native, phone_receives) = match (edge.target.transport, edge.source.transport) {
            (Transport::Sip, Transport::Sip) => return Err(connect_protocol::Error::forbidden()),
            (Transport::Sip, _) => (&edge.target, &edge.source, true),
            (_, Transport::Sip) => (&edge.source, &edge.target, false),
            _ => return Ok(None),
        };
        let native = entries
            .get(&native.connection)
            .ok_or_else(connect_protocol::Error::forbidden)?;
        let (leg, owner, origin) = self
            .sip_cut_leg(&phone.connection)
            .map_err(packet_prepare_error)?;
        let requested = Requested::pair(native, edge).cut_request(origin)?;
        Ok(Some(HandoffPath {
            leg,
            owner,
            request: connect_store::SipHandoffRequest {
                phone: requested.phone,
                native: native.origin.clone(),
                native_audio: requested.native_audio,
                phone_receives,
            },
            native: native.clone(),
            edge: edge.clone(),
        }))
    }

    /// The call of this phone, whatever its routes do meanwhile.
    pub(crate) fn phone_call(&self, phone: &ConnectionId) -> ControlResult<PhoneCall> {
        let (leg, owner, _) = self.sip_cut_leg(phone)?;
        Ok(PhoneCall {
            leg,
            stop: owner.stop(),
        })
    }
}

pub(crate) struct PhoneCall {
    leg: CutLeg,
    stop: CancellationToken,
}

impl PhoneCall {
    /// True as soon as the phone hung up, before any record of it.
    pub(crate) fn ended(&self) -> bool {
        self.stop.is_cancelled()
            || !match &self.leg {
                CutLeg::Initial(leg) => leg.admitted_dialog_is_live(),
                CutLeg::Established(leg) => leg.physical_current(),
            }
    }
}
