//! The two directed native selections are independent. An installation
//! with the same names after a regrant cannot inherit private media.
use crate::canonical_runtime::Runtime;
use connect_protocol::{Error, Result};
use connect_session_runtime::{ConnectionId, Session, SlotRef};

pub(super) struct Directions {
    old: ConnectionId,
    remote: ConnectionId,
    from_remote: Option<u64>,
    to_remote: Option<u64>,
}

impl Directions {
    pub(super) fn capture(
        runtime: &Runtime,
        slot: SlotRef,
        old: &ConnectionId,
        remote: &ConnectionId,
    ) -> Result<Self> {
        let sessions = runtime.session_owner.get().ok_or_else(Error::forbidden)?;
        sessions
            .read(slot, |s| Self {
                old: old.clone(),
                remote: remote.clone(),
                from_remote: s.directed_audio_generation(remote, old),
                to_remote: s.directed_audio_generation(old, remote),
            })
            .map_err(|_| Error::forbidden())
    }

    pub(super) fn current(
        &self,
        s: &Session,
        source: &ConnectionId,
        receiver: &ConnectionId,
    ) -> bool {
        if source == &self.remote {
            self.from_remote.is_some()
                && s.directed_audio_generation(&self.remote, &self.old) == self.from_remote
        } else if receiver == &self.remote {
            self.to_remote.is_some()
                && s.directed_audio_generation(&self.old, &self.remote) == self.to_remote
        } else {
            false
        }
    }
}
