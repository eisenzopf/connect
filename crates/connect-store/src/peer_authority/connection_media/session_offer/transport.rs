//! The one list of transports whose media connections the Session owner holds
//! from their first offer. Admission, setup and signed commands all ask here,
//! so none of them can disagree about who owns a connection.
use connect_protocol::provisioning::EndpointTransport;

/// Native apps and browsers. A phone call is never offered this way at all.
/// A connection never changes owner after its first offer.
pub(in crate::peer_authority) fn session_owned(transport: &EndpointTransport) -> bool {
    matches!(
        transport,
        EndpointTransport::Quic | EndpointTransport::Webtransport | EndpointTransport::Webrtc
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_signed_media_offer_is_owned_from_its_first_offer() {
        use EndpointTransport::*;
        for transport in [Quic, Webtransport, Webrtc] {
            assert!(session_owned(&transport), "{transport:?}");
        }
        for transport in [Sip, Telephone, Sms, VapiVoice, VapiChat, Connector] {
            assert!(!session_owned(&transport), "{transport:?}");
        }
    }
}
