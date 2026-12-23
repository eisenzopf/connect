//! The installed media engine of the one physical connection a signed control
//! names. The Session owner records both kinds of control in the same way;
//! only the exact peer check and the media effect differ.
use super::*;
use crate::canonical_media::streams::StreamInvocation;
use rvoip_core::staged_streams::StreamController;
use rvoip_uctp::v2::native::CanonicalNativeAdapter;
use rvoip_webrtc::canonical::CanonicalWebRtcAdapter;

pub(super) enum Engine {
    Native(Arc<CanonicalNativeAdapter>),
    Rtc(Arc<CanonicalWebRtcAdapter>),
}

impl Engine {
    pub(super) fn of(runtime: &Runtime, physical: &Physical) -> Result<Self> {
        match physical.binding.transport() {
            rvoip_core::Transport::WebSocket => runtime
                .webrtc
                .get()
                .map(|host| Self::Rtc(host.adapter()))
                .ok_or_else(Error::forbidden),
            transport => runtime.native_adapter(transport).map(Self::Native),
        }
    }

    pub(super) fn native(&self) -> Result<&Arc<CanonicalNativeAdapter>> {
        match self {
            Self::Native(native) => Ok(native),
            // A browser changes its media only with a complete new SDP offer.
            Self::Rtc(_) => Err(Error::forbidden()),
        }
    }

    pub(super) fn controller(&self, id: &ConnectionId) -> Result<Arc<StreamController>> {
        match self {
            Self::Native(native) => native.media_controller(id).ok(),
            Self::Rtc(rtc) => rtc.staged_controller(id),
        }
        .ok_or_else(Error::forbidden)
    }
}

impl Runtime {
    /// What a browser can do on this server at all. The answer does not
    /// depend on which part of the server owns its connection.
    pub(super) fn rtc_command_installed(a: &AuthorizedEnvelope) -> Result<()> {
        let wire = intent(a.envelope())?;
        match wire.command {
            Command::Subscribe | Command::Unsubscribe | Command::End => Ok(()),
            Command::Update if connect_protocol::native_gates::is_gate(&wire.payload) => Ok(()),
            _ => Err(Error::new(
                "unsupported-media-profile",
                "RTC stream command is not installed",
            )),
        }
    }

    /// The browser's own ports bound what it may ask for. Check that before
    /// the control reserves the connection or records an operation.
    pub(super) fn rtc_command_negotiated(
        &self,
        a: &AuthorizedEnvelope,
        prepared: &connect_store::PreparedControl,
    ) -> Result<()> {
        // A stale command gets its recorded conflict, like on any transport.
        if !prepared.revision_matches() {
            return Ok(());
        }
        let id = ConnectionId::from_string(prepared.origin().runtime_connection_id());
        match prepared.intent().command {
            Command::Subscribe | Command::Unsubscribe => {
                self.rtc_selection_request(a, &id).map(|_| ())
            }
            Command::Update => self
                .rtc_gate_plan(a, &id, prepared.stream_revision())
                .map(|_| ()),
            _ => Ok(()),
        }
    }

    /// One routing change on the browser's confirmed ports. Core reports the
    /// revision of the same commit the invocation's observer describes.
    pub(super) async fn rtc_select(
        &self,
        session: &str,
        id: &ConnectionId,
        plan: &rvoip_core::staged_streams::subscription_plan::MediaSubscriptionPlan,
        a: &AuthorizedEnvelope,
        invocation: &StreamInvocation,
        deadline: Instant,
    ) -> Result<u64> {
        self.core
            .change_staged_media_subscriptions(
                &rvoip_core::ids::SessionId::from_string(session),
                id,
                plan.expected_revision(),
                plan.routing().clone(),
                deadline,
                a.invocation_cancellation(),
                Some(invocation),
            )
            .await
            .map_err(crate::canonical_webrtc::rtc_engine_error)
    }
}
