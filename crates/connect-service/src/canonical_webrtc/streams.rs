//! Signed routing commands on the original RTC owner. No native counteroffer.
use super::*;
use connect_store::NativeStreamProjection;
use rvoip_core::{
    ids::{ParticipantId, StreamId},
    orchestrator::participant_control::ParticipantControlError,
    staged_streams::{
        subscription_plan::{MediaSelection, MediaSelectionChange, MediaSubscriptionPlan},
        StreamControlError,
    },
    stream_lifecycle::Medium,
};
use rvoip_uctp::v2::payloads::Payload;
use std::collections::BTreeSet;

fn proof(a: &AuthorizedEnvelope) -> Result<&connect_store::PeerAuthorityGuard> {
    a.authority::<StoreInvocationAuthority>()
        .and_then(|h| h.peer_guard())
        .ok_or_else(Error::forbidden)
}
pub(crate) fn engine_error(error: ParticipantControlError) -> Error {
    tracing::debug!(target: "connect_service::canonical_webrtc", ?error, "RTC original stream engine outcome");
    use rvoip_core::stream_lifecycle::MediaTransitionError;
    match error {
        // Somebody else is changing the same Session's media right now. That
        // refuses nobody: the caller waits for that holder and plans again.
        ParticipantControlError::Media(
            StreamControlError::Backpressure | StreamControlError::MetadataBusy,
        ) => Error::new("authority-busy", "RTC subscription catalog is busy"),
        ParticipantControlError::Media(StreamControlError::Model(
            MediaTransitionError::Conflict,
        )) => Error::new("conflict", "RTC subscription revision conflicts"),
        ParticipantControlError::Media(StreamControlError::NotReady) => {
            Error::new("not-found", "RTC subscription source is unavailable")
        }
        ParticipantControlError::Unsupported
        | ParticipantControlError::Media(StreamControlError::Unsupported) => Error::new(
            "unsupported-media-profile",
            "RTC subscription requires another media profile",
        ),
        _ => Error::forbidden(),
    }
}
impl Runtime {
    pub(super) fn rtc_stream_source(
        &self,
        a: &AuthorizedEnvelope,
        physical: &Physical,
        credential: &str,
    ) -> Result<(ConnectionId, NativeStreamProjection)> {
        physical.validate(
            a,
            a.authority::<StoreInvocationAuthority>()
                .ok_or_else(Error::forbidden)?,
        )?;
        if self.stop.is_cancelled()
            || physical.lifetime.is_cancelled()
            || physical.binding.transport() != rvoip_core::Transport::WebSocket
        {
            return Err(Error::forbidden());
        }
        let source = self
            .media
            .store
            .project_native_stream_with_peer(credential, proof(a)?)?;
        let id = ConnectionId::from_string(source.connection.runtime_connection_id.clone());
        let peer = a.peer_admission().ok_or_else(Error::forbidden)?;
        let host = self.webrtc.get().ok_or_else(Error::forbidden)?;
        if source.connection.endpoint_transport != EndpointTransport::Webrtc
            || !host.adapter().is_peer_webrtc_preparation_current(&id, peer)
        {
            return Err(Error::forbidden());
        }
        Ok((id, source))
    }
    /// Read only this peer's confirmed ports. Asking for another medium is
    /// refused here, before a control reserves or records anything.
    pub(crate) fn rtc_selection_request(
        &self,
        a: &AuthorizedEnvelope,
        id: &ConnectionId,
    ) -> Result<MediaSelectionChange> {
        let member = proof(a)?.native_member().ok_or_else(Error::forbidden)?.0;
        let controller = self
            .webrtc
            .get()
            .ok_or_else(Error::forbidden)?
            .adapter()
            .staged_controller(id)
            .ok_or_else(Error::forbidden)?;
        let negotiated: BTreeSet<_> = controller
            .active_bindings()
            .iter()
            .map(|b| b.negotiated.requested.medium)
            .collect();
        if negotiated.is_empty()
            || negotiated
                .iter()
                .any(|m| !matches!(m, Medium::Audio | Medium::Video | Medium::Screen))
        {
            return Err(Error::new(
                "unsupported-media-profile",
                "RTC subscriptions require confirmed audio/VP8 ports",
            ));
        }
        // Select only media on the original confirmed ports. ParticipantAll
        // includes their actual negotiated kinds, never an implicit new port.
        Ok(match a.envelope().payload() {
            Payload::StreamSubscribe(input) => {
                if input
                    .by_participant
                    .as_ref()
                    .is_some_and(|p| p.as_str() != member)
                {
                    return Err(Error::forbidden());
                }
                let mut selections = Vec::new();
                for s in &input.subscriptions {
                    match (&s.strm_id, &s.from_participant, &s.kinds) {
                        (Some(id), None, None) => selections
                            .push(MediaSelection::Stream(StreamId::from_string(id.as_str()))),
                        (None, Some(id), kinds) => {
                            let media = match kinds {
                                Some(kinds) => kinds
                                    .iter()
                                    .map(|kind| match kind.as_str() {
                                        "audio" if negotiated.contains(&Medium::Audio) => {
                                            Ok(Medium::Audio)
                                        }
                                        "video" if negotiated.contains(&Medium::Video) => {
                                            Ok(Medium::Video)
                                        }
                                        "screen" if negotiated.contains(&Medium::Screen) => {
                                            Ok(Medium::Screen)
                                        }
                                        _ => Err(Error::new(
                                            "unsupported-media-profile",
                                            "RTC selector requires an unnegotiated medium",
                                        )),
                                    })
                                    .collect::<Result<BTreeSet<_>>>()?,
                                None => negotiated.clone(),
                            };
                            let participant = ParticipantId::from_string(id.as_str());
                            selections.push(if kinds.is_none() {
                                MediaSelection::ParticipantAll { participant, media }
                            } else {
                                MediaSelection::Participant { participant, media }
                            });
                        }
                        _ => {
                            return Err(Error::new(
                                "invalid-request",
                                "Invalid RTC subscription selector",
                            ))
                        }
                    }
                }
                MediaSelectionChange::Subscribe(selections)
            }
            Payload::StreamUnsubscribe(input) => MediaSelectionChange::Unsubscribe(
                input
                    .strm_ids
                    .iter()
                    .map(|id| StreamId::from_string(id.as_str()))
                    .collect(),
            ),
            _ => {
                return Err(Error::new(
                    "unsupported-media-profile",
                    "RTC stream command is not installed",
                ))
            }
        })
    }
    pub(crate) fn rtc_subscription_plan(
        &self,
        a: &AuthorizedEnvelope,
        id: &ConnectionId,
        session: &str,
        stream_revision: u64,
    ) -> Result<MediaSubscriptionPlan> {
        let input = self.rtc_selection_request(a, id)?;
        let expected = a
            .envelope()
            .expected_revision()
            .ok_or_else(Error::forbidden)?;
        if expected != stream_revision {
            return Err(Error::new(
                "conflict",
                "RTC durable stream revision conflicts",
            ));
        }
        let plan = self
            .core
            .plan_staged_media_selection_on_existing_ports(
                &SessionId::from_string(session),
                id,
                expected,
                &input,
            )
            .map_err(engine_error)?;
        let controller = self
            .webrtc
            .get()
            .ok_or_else(Error::forbidden)?
            .adapter()
            .staged_controller(id)
            .ok_or_else(Error::forbidden)?;
        let bindings = controller.active_bindings();
        if controller.revision() != expected {
            return Err(Error::new("conflict", "RTC media revision conflicts"));
        }
        if plan.requires_reconciliation()
            || plan.desired().len() != bindings.len()
            || plan.desired().iter().any(|s| {
                !matches!(s.medium, Medium::Audio | Medium::Video | Medium::Screen)
                    || !bindings.iter().any(|b| &b.negotiated.requested == s)
            })
        {
            return Err(Error::new(
                "unsupported-media-profile",
                "RTC subscription requires media renegotiation",
            ));
        }
        Ok(plan)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Two people choose what to receive at the same moment. Neither lost a
    /// right, so neither may be told so; a real refusal stays one.
    #[test]
    fn a_busy_catalog_is_told_as_busy_and_a_lost_right_as_forbidden() {
        let told = |error| engine_error(ParticipantControlError::Media(error)).code;
        assert_eq!(told(StreamControlError::MetadataBusy), "authority-busy");
        assert_eq!(told(StreamControlError::Backpressure), "authority-busy");
        assert_eq!(told(StreamControlError::Authority), "forbidden");
        assert_eq!(told(StreamControlError::NotReady), "not-found");
    }
}
