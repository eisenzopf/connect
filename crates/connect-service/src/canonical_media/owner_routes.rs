//! The two directed native selections are independent. An installation
//! with the same names after a regrant cannot inherit private media.
use crate::canonical_runtime::Runtime;
use connect_protocol::{Error, Result};
use connect_session_runtime::{ConnectionId, DirectedAudioWitness, Session, SlotRef};

pub(super) struct Directions {
    old: ConnectionId,
    remote: ConnectionId,
    from_remote: Option<DirectedAudioWitness>,
    to_remote: Option<DirectedAudioWitness>,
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
                from_remote: s.directed_audio_witness(remote, old),
                to_remote: s.directed_audio_witness(old, remote),
            })
            .map_err(|_| Error::forbidden())
    }

    pub(super) fn remote_current(&self) -> bool {
        self.from_remote
            .as_ref()
            .is_some_and(DirectedAudioWitness::current)
    }

    pub(super) fn local_current(&self) -> bool {
        self.to_remote
            .as_ref()
            .is_some_and(DirectedAudioWitness::current)
    }

    pub(super) fn current(
        &self,
        s: &Session,
        source: &ConnectionId,
        receiver: &ConnectionId,
    ) -> bool {
        if source == &self.remote {
            self.from_remote.as_ref().is_some_and(|original| {
                original.current()
                    && s.directed_audio_generation(&self.remote, &self.old)
                        == Some(original.generation())
            })
        } else if receiver == &self.remote {
            self.to_remote.as_ref().is_some_and(|original| {
                original.current()
                    && s.directed_audio_generation(&self.old, &self.remote)
                        == Some(original.generation())
            })
        } else {
            false
        }
    }
}
