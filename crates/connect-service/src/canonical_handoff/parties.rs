//! The three connections one handoff needs until its switch is made.
use super::*;

enum Party {
    Device {
        entry: Arc<crate::canonical_media::Connection>,
        /// A leg that no native transport adapter carries is not looked up there.
        native: bool,
    },
    /// The caller's own phone call.
    Phone(crate::canonical_media::sip_installed::PhoneCall),
}

impl Party {
    fn ended(&self) -> bool {
        match self {
            Self::Device { entry, .. } => entry.physical_retirement.peer_ended(),
            Self::Phone(call) => call.ended(),
        }
    }
}

/// The candidate, the current agent and the caller. Each device keeps its own
/// completion notice even if its custodian removes it from the registry.
pub(super) struct Parties([Party; 3]);

impl Parties {
    pub(super) fn capture(
        runtime: &Runtime,
        ids: [&ConnectionId; 3],
        caller_on_phone: bool,
    ) -> Result<Self> {
        let device = |id: &ConnectionId| {
            Ok::<_, Error>(Party::Device {
                entry: runtime.media.entry(id).map_err(denied)?,
                native: runtime.native_connection_live(id),
            })
        };
        let [candidate, agent, caller] = ids;
        let kept = if caller_on_phone {
            Party::Phone(runtime.media.phone_call(caller).map_err(denied)?)
        } else {
            device(caller)?
        };
        Ok(Self([device(candidate)?, device(agent)?, kept]))
    }

    /// Keep the registration captured before publication, even if a
    /// disconnect has since removed it from the live registry.
    pub(super) fn candidate(&self, expected: &str) -> Option<&crate::canonical_media::Connection> {
        let Party::Device { entry, .. } = &self.0[0] else {
            return None;
        };
        (entry.origin.runtime_connection_id() == expected).then_some(entry.as_ref())
    }

    /// Any party's own peer has gone, whether or not that is recorded yet.
    pub(super) fn ended(&self) -> bool {
        self.0.iter().any(Party::ended)
    }

    /// The notice of one lost party's durable retirement, if it is not
    /// recorded yet. The end of any one party decides the handoff. Only a
    /// Session-owned handoff waits for it, and that one has three devices.
    pub(super) fn pending_retirement(
        &self,
        runtime: &Runtime,
    ) -> Option<tokio_util::sync::CancellationToken> {
        self.0.iter().find_map(|party| {
            let Party::Device { entry, native } = party else {
                return None;
            };
            let id = ConnectionId::from_string(entry.origin.runtime_connection_id().to_owned());
            let lost = party.ended() || *native && !runtime.native_connection_live(&id);
            lost.then(|| entry.physical_retirement.notice()).flatten()
        })
    }
}
