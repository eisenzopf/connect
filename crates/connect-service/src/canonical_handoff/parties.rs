//! The three connections one handoff needs until its switch is made.
use super::*;

struct Party {
    entry: Arc<crate::canonical_media::Connection>,
    /// A telephone leg is not carried by a native transport adapter.
    native: bool,
}

/// The candidate, the current agent and the caller. Each entry keeps its own
/// completion notice even if its custodian removes it from the registry.
pub(super) struct Parties([Party; 3]);

impl Parties {
    pub(super) fn capture(runtime: &Runtime, ids: [&ConnectionId; 3]) -> Result<Self> {
        let party = |id: &ConnectionId| {
            Ok(Party {
                entry: runtime.media.entry(id).map_err(denied)?,
                native: runtime.native_connection_live(id),
            })
        };
        let [candidate, agent, caller] = ids;
        Ok(Self([party(candidate)?, party(agent)?, party(caller)?]))
    }

    /// Any party's own peer has gone, whether or not that is recorded yet.
    pub(super) fn ended(&self) -> bool {
        self.0
            .iter()
            .any(|party| party.entry.physical_retirement.peer_ended())
    }

    /// The notice of one lost party's durable retirement, if it is not
    /// recorded yet. The end of any one party decides the handoff.
    pub(super) fn pending_retirement(
        &self,
        runtime: &Runtime,
    ) -> Option<tokio_util::sync::CancellationToken> {
        self.0
            .iter()
            .filter(|party| {
                let id = ConnectionId::from_string(
                    party.entry.origin.runtime_connection_id().to_owned(),
                );
                party.entry.physical_retirement.peer_ended()
                    || party.native && !runtime.native_connection_live(&id)
            })
            .find_map(|party| party.entry.physical_retirement.notice())
    }
}
