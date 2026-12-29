//! Immutable target video mapping. A WebRTC preview A and public B belong
//! to the original accepted command. An offer can only echo that setup.
mod bridge;
pub(super) mod cleanup;
mod frozen;
pub(super) use frozen::same_offer;
mod phase;
mod preroll;
mod public;
mod ready;
mod release;
mod warm;
use super::owner_move::NativeMove;
use crate::{
    canonical_runtime::Runtime, canonical_webrtc::ReservedReplacementVideo,
    session_runtime::replace::ReplaceSubmit,
};
use connect_durable::VideoReservation;
use connect_protocol::{
    provisioning::EndpointTransport,
    replacement_video::{ReplacementVideo, ReplacementVideoStream},
    transitions::TransitionIntent,
    webrtc_public_video_bridge::OptIn,
    webrtc_video_receive_reservation::{Intent, PROFILE},
    Error, Result,
};
use rvoip_core::{
    ids::StreamId,
    staged_streams::device_replacement::{
        ReplacementVideoRequest, ReplacementVideoStream as Mapping,
    },
};
use std::sync::Arc;

pub(super) struct Video {
    pub(super) mapping: ReplacementVideoRequest,
    reserved: Option<Arc<VideoReservation>>,
    resources: preroll::Resources,
    public: public::Public,
    bridge: Option<Box<bridge::Bridge>>,
    cleanup: std::sync::OnceLock<Box<cleanup::Snapshot>>,
}

fn mapping(stream: &ReplacementVideoStream) -> Mapping {
    Mapping {
        previous: StreamId::from_string(&stream.previous),
        replacement: StreamId::from_string(&stream.replacement),
    }
}

/// The durable format's version fixes the wire role and phase. It cannot
/// supply a negotiated port or make either receiver ready.
pub(crate) fn wire(reservation: &VideoReservation) -> Intent {
    Intent {
        profile: PROFILE.into(),
        phase: "intent".into(),
        reservation_id: reservation.reservation_id.clone(),
        nonce: reservation.nonce.clone(),
        preview_stream_id: reservation.preview_stream_id.clone(),
        preview_role: "receive".into(),
        public_stream_id: reservation.public_stream_id.clone(),
    }
}

impl Video {
    pub(super) fn requires_public(&self) -> bool {
        self.reserved.is_some()
    }

    pub(super) fn capture(
        runtime: &Runtime,
        submit: &mut ReplaceSubmit,
        transport: &EndpointTransport,
    ) -> Result<Option<Box<Self>>> {
        let request = submit.scope.request.as_ref().ok_or_else(Error::forbidden)?;
        let bridge = OptIn::from_request(request)?.is_some();
        let TransitionIntent::Replace {
            video: Some(video), ..
        } = &request.intent
        else {
            return Ok(None);
        };
        let rtc = *transport == EndpointTransport::Webrtc;
        if bridge && !rtc {
            return Err(Error::forbidden());
        }
        let video = Self::new(video, rtc, bridge, || {
            let owner = connect_durable::PrincipalKey::new(
                connect_durable::TenantKey::new(submit.key.keys.tenant),
                submit.key.keys.principal,
            );
            let digest = hex::decode(&submit.digest)
                .ok()
                .and_then(|bytes| bytes.try_into().ok())
                .ok_or_else(Error::forbidden)?;
            runtime
                .durable
                .ids()
                .video_identifiers(owner, submit.key.operation.as_bytes(), &digest)
                .map_err(|_| Error::forbidden())
        })?;
        let authority = submit.authority.as_mut().ok_or_else(Error::forbidden)?;
        authority.video = video.reserved.clone();
        Ok(Some(Box::new(video)))
    }

    fn new(
        video: &ReplacementVideo,
        rtc: bool,
        bridge: bool,
        issue: impl FnOnce() -> Result<(String, String)>,
    ) -> Result<Self> {
        video.validate()?;
        let reserved = if rtc {
            let ([a], [b]) = (video.publications.as_slice(), video.receivers.as_slice()) else {
                return Err(Error::new(
                    "unsupported-media-profile",
                    "The original WebRTC move needs one preview and one public receiver",
                ));
            };
            let (reservation_id, nonce) = issue()?;
            let setup = VideoReservation {
                reservation_id,
                nonce,
                previous_publication: a.previous.clone(),
                preview_stream_id: a.replacement.clone(),
                previous_receiver: b.previous.clone(),
                public_stream_id: b.replacement.clone(),
                precut_bridge: bridge,
            };
            wire(&setup).validate_mapping(&a.replacement, &b.replacement)?;
            Some(Arc::new(setup))
        } else {
            None
        };
        Ok(Self {
            mapping: ReplacementVideoRequest {
                publications: video.publications.iter().map(mapping).collect(),
                receivers: video.receivers.iter().map(mapping).collect(),
            },
            reserved,
            resources: Default::default(),
            public: Default::default(),
            bridge: bridge.then(Default::default),
            cleanup: Default::default(),
        })
    }

    /// Only the private copy rewrites the receive port to preview A.
    /// The held final plan continues to require the untouched B mapping.
    /// Whether `stream` is one on which the new device is shown a picture
    /// before the switch. Its own camera is not, and neither is the stream
    /// that opens only with the switch.
    pub(super) fn shows(&self, stream: &StreamId) -> bool {
        let mut shown = self.private().receivers.into_iter();
        shown.any(|mapping| mapping.replacement == *stream)
    }

    pub(super) fn private(&self) -> ReplacementVideoRequest {
        let Some(setup) = &self.reserved else {
            return self.mapping.clone();
        };
        ReplacementVideoRequest {
            publications: vec![],
            receivers: vec![Mapping {
                previous: StreamId::from_string(&setup.previous_receiver),
                replacement: StreamId::from_string(&setup.preview_stream_id),
            }],
        }
    }
}

impl NativeMove {
    pub(crate) fn prepared_for(
        &self,
        record: &connect_protocol::transitions::OperationRecord,
    ) -> bool {
        record.operation_id == self.operation
            && record.connection_id.as_deref() == Some(self.source.origin.connection_id())
            && record.conversation_id.as_deref() == Some(self.source.origin.conversation_id())
            && record.session_id.as_deref() == Some(self.source.origin.session_id())
            && self.prepared.get().is_some_and(|handle| {
                handle.intent().operation_id == record.record_id
                    && handle.intent().replacement == self.candidate
                    && !handle.cancellation().is_cancelled()
                    && !handle.is_committed()
            })
            && self.current().is_ok()
    }

    pub(crate) fn video_setup(&self, record: &str) -> Result<Option<Intent>> {
        let handle = self.prepared.get().ok_or_else(Error::forbidden)?;
        if handle.intent().operation_id != record
            || handle.cancellation().is_cancelled()
            || handle.is_committed()
        {
            return Err(Error::forbidden());
        }
        Ok(self
            .video
            .as_ref()
            .and_then(|v| v.reserved.as_deref())
            .map(wire))
    }

    pub(super) fn negotiation(
        &self,
        record: &str,
        offer: &serde_json::Value,
    ) -> Result<Option<Arc<ReservedReplacementVideo>>> {
        bridge::require_echo(
            offer,
            self.video.as_ref().is_some_and(|v| v.bridge.is_some()),
        )?;
        if self
            .video
            .as_ref()
            .is_some_and(|video| video.reserved.is_some())
        {
            return ReservedReplacementVideo::from_session(self, record, offer).map(Some);
        }
        if offer.get("webrtc_video_receive_reservation").is_some() {
            return Err(Error::forbidden());
        }
        Ok(None)
    }
}

#[cfg(test)]
mod tests;

/// The reserved profile freezes audio plus distinct preview and public
/// video streams. Both live Get and cold replay must prove the same set
/// before using the historical observation. This never grants media access.
pub(crate) fn matches_reserved_streams(intent: &Intent, physical: &serde_json::Value) -> bool {
    let Some([a, b, c]) = physical["streams"].as_array().map(Vec::as_slice) else {
        return false;
    };
    let (Some(a), Some(b), Some(c)) = (a.as_str(), b.as_str(), c.as_str()) else {
        return false;
    };
    a != b
        && b != c
        && a != c
        && [a, b, c]
            .iter()
            .all(|id| connect_protocol::transitions::id(id).is_ok())
        && [a, b, c].contains(&intent.preview_stream_id.as_str())
        && [a, b, c].contains(&intent.public_stream_id.as_str())
}
