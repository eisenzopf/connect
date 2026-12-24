//! Historical descriptor changes captured by the actual atomic Core commit.
use connect_protocol::{
    native_audience::{AudienceMetadata, AudienceStreamState},
    Error, Result,
};
use rvoip_core::{
    ids::ConnectionId,
    staged_streams::audience::AudioAudienceCommit,
    stream_lifecycle::{LogicalStream, LogicalStreamState, Medium},
};

pub(crate) fn capture_audience_metadata(commit: &AudioAudienceCommit) -> Result<AudienceMetadata> {
    commit
        .connections()
        .map(|id| {
            let gates = commit.captured_gates(id).ok_or_else(Error::storage)?;
            if gates
                .iter()
                .any(|stream| stream.negotiated.requested.medium != Medium::Audio)
            {
                return Err(Error::new(
                    "invalid-observation",
                    "Unexpected non-audio audience gate",
                ));
            }
            Ok((id.as_str().into(), states(gates)))
        })
        .collect()
}

/// The streams of one receiver whose state this commit changed. A device
/// move can carry a camera's gate over together with the audio.
pub(crate) fn changed_gates(
    commit: &AudioAudienceCommit,
    id: &ConnectionId,
) -> Result<Vec<AudienceStreamState>> {
    commit
        .captured_gates(id)
        .map(states)
        .ok_or_else(Error::storage)
}

fn states(gates: &[LogicalStream]) -> Vec<AudienceStreamState> {
    gates
        .iter()
        .map(|stream| AudienceStreamState {
            stream_id: stream.negotiated.requested.logical_id.as_str().into(),
            stream_generation: stream.generation,
            state: match stream.state {
                LogicalStreamState::Active => "active",
                LogicalStreamState::Paused => "paused",
                LogicalStreamState::Ended => "ended",
            }
            .into(),
        })
        .collect()
}
