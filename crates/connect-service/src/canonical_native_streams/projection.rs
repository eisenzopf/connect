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
