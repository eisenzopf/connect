//! Encode the actual committed gate and codec bindings.
use super::*;

pub(crate) fn gate_streams(
    streams: &[rvoip_core::stream_lifecycle::LogicalStream],
    connection_generation: u64,
) -> Result<Vec<connect_protocol::native_gates::GateStream>> {
    use rvoip_core::stream_lifecycle::{LogicalStreamState, Medium, StreamDirection};
    let direction = |d| {
        match d {
            StreamDirection::Send => "sendonly",
            StreamDirection::Receive => "recvonly",
            StreamDirection::Both => "sendrecv",
        }
        .to_owned()
    };
    streams
        .iter()
        .map(|stream| {
            let requested = &stream.negotiated.requested;
            Ok(connect_protocol::native_gates::GateStream {
                binding: connect_protocol::native_streams::CodecBinding {
                    stream_id: requested.logical_id.as_str().into(),
                    medium: match requested.medium {
                        Medium::Audio => "audio",
                        Medium::Video => "video",
                        Medium::Screen => "screen",
                        Medium::Data => "data",
                    }
                    .into(),
                    direction: direction(requested.direction),
                    codec: crate::peer_authority::native_stream_codec(&stream.negotiated.format)
                        .map_err(|_| Error::forbidden())?,
                    stream_local_id: stream.stream_local_id,
                    stream_generation: stream.generation,
                    connection_generation,
                },
                state: match stream.state {
                    LogicalStreamState::Active => "active",
                    LogicalStreamState::Paused => "paused",
                    LogicalStreamState::Ended => return Err(Error::forbidden()),
                }
                .into(),
                source_muted: stream.source_muted,
                held_direction: stream.hold_direction.map(direction),
            })
        })
        .collect()
}
pub(crate) fn codec_bindings(
    bindings: &[rvoip_core::stream_lifecycle::ReadyMediaBinding],
) -> Result<Vec<connect_protocol::native_streams::CodecBinding>> {
    use rvoip_core::stream_lifecycle::{Medium, StreamDirection};
    bindings
        .iter()
        .map(|b| {
            Ok(connect_protocol::native_streams::CodecBinding {
                stream_id: b.negotiated.requested.logical_id.as_str().into(),
                medium: match b.negotiated.requested.medium {
                    Medium::Audio => "audio",
                    Medium::Video => "video",
                    Medium::Screen => "screen",
                    Medium::Data => "data",
                }
                .into(),
                direction: match b.negotiated.requested.direction {
                    StreamDirection::Send => "sendonly",
                    StreamDirection::Receive => "recvonly",
                    StreamDirection::Both => "sendrecv",
                }
                .into(),
                codec: crate::peer_authority::native_stream_codec(&b.negotiated.format)
                    .map_err(|_| Error::forbidden())?,
                stream_local_id: b.stream_local_id,
                stream_generation: b.generation,
                connection_generation: b.connection_generation,
            })
        })
        .collect()
}
/// The bindings of exactly this operation's Core commit, which Core copied
/// while making it. No lock is taken: a concurrent reader or a later commit
/// cannot make them unavailable. None means there is no such commit to
/// describe, so the caller must not record a successful result.
pub(crate) fn committed_projection(
    observation: &rvoip_core::staged_streams::subscription_observation::SubscriptionCommitObservation,
    expected: u64,
    revision: u64,
) -> Option<Vec<connect_protocol::native_streams::CodecBinding>> {
    codec_bindings(observation.committed_bindings(expected, revision)?).ok()
}

#[cfg(test)]
mod tests {
    use super::committed_projection;
    use crate::canonical_media::test_owner::{owner, principal};
    use rvoip_core::staged_streams::subscription_observation::SubscriptionCommitObservation;
    use rvoip_core::{
        ids::{ConnectionId, ConversationId, SessionId},
        staged_streams::{
            ControlResult, MediaAuthorityLease, MediaOwner, MediaPolicy, MediaScope,
            PortPreparation, StagedMediaAdapter, StreamControlError, StreamController,
            StreamHandleAllocator,
        },
    };
    use std::sync::Arc;

    struct BoundController(MediaOwner);
    impl MediaAuthorityLease for BoundController {
        fn authority(&self) -> &MediaOwner {
            &self.0
        }
    }
    impl MediaPolicy for BoundController {
        fn current(&self, scope: &MediaScope<'_>) -> ControlResult<Box<dyn MediaAuthorityLease>> {
            if scope.connection != self.0.connection.connection()
                || scope.conversation != self.0.member.conversation()
                || scope.session != self.0.presence.session()
                || scope.principal.subject != self.0.member.identity().as_str()
            {
                return Err(StreamControlError::Authority);
            }
            Ok(Box::new(Self(self.0.clone())))
        }
    }

    struct NoMedia;

    #[async_trait::async_trait]
    impl StagedMediaAdapter for NoMedia {
        async fn prepare(
            &self,
            _: Vec<PortPreparation>,
            _: tokio::time::Instant,
            _: tokio_util::sync::CancellationToken,
        ) -> ControlResult<()> {
            Err(StreamControlError::Unsupported)
        }
    }

    #[tokio::test]
    async fn selection_projection_distinguishes_empty_from_retired_at_the_same_revision() {
        let cid = ConversationId::from_string("room");
        let sid = SessionId::from_string("call");
        let receiver = ConnectionId::from_string("receiver");
        let policy = BoundController(owner("observer", &cid, &sid, &receiver));
        let controller = StreamController::new(
            cid,
            sid,
            receiver,
            principal("observer"),
            Arc::new(policy),
            Arc::new(NoMedia),
            Arc::new(StreamHandleAllocator::default()),
            2,
        )
        .unwrap();
        let revision = controller.revision();
        let observed = SubscriptionCommitObservation::new(&controller, revision);
        let (current, bindings) = controller.try_subscription_metadata().unwrap();
        assert_eq!(current, revision);
        assert!(super::codec_bindings(&bindings).unwrap().is_empty());
        // Empty live metadata and a matching revision are not a committed result.
        assert!(committed_projection(&observed, revision, revision).is_none());
        assert!(committed_projection(&observed, revision, revision + 1).is_none());
        controller.retire();
        assert_eq!(controller.revision(), revision);
        assert!(controller.try_subscription_metadata().is_err());
        assert!(committed_projection(&observed, revision, revision).is_none());
    }
}
