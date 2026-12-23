//! The one list of transports whose media connections the Session owner holds
//! from their first offer. Admission, setup and signed commands all ask here,
//! so none of them can disagree about who owns a connection.
use connect_protocol::provisioning::EndpointTransport;

/// Browsers still offer through the ledger, and a phone call is never offered
/// this way at all. Adding a transport moves only its new connections to the
/// Session owner; a connection never changes owner afterwards.
pub(in crate::peer_authority) fn session_owned(transport: &EndpointTransport) -> bool {
    matches!(
        transport,
        EndpointTransport::Quic | EndpointTransport::Webtransport
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_native_media_is_owned_from_its_first_offer() {
        use EndpointTransport::*;
        for transport in [Quic, Webtransport] {
            assert!(session_owned(&transport), "{transport:?}");
        }
        for transport in [Webrtc, Sip, Telephone, Sms, VapiVoice, VapiChat, Connector] {
            assert!(!session_owned(&transport), "{transport:?}");
        }
    }
}
