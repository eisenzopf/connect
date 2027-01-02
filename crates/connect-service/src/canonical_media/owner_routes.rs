//! Each directed selection has its own lifetime. Capturing an audio
//! permission must never grant video or resurrect a withdrawn receiver.
use super::{owner_move::NativeMove, owner_others::Others};
use crate::canonical_runtime::Runtime;
use connect_protocol::{Error, Result};
use connect_session_runtime::{ConnectionId, DirectedEdgeWitness, Session, SlotRef, TrackId};

pub(super) struct Directions {
    old: ConnectionId,
    remote: ConnectionId,
    from_remote: Selected,
    to_remote: Selected,
    /// The retained person could only listen when the move began.
    remote_listens: bool,
    // Everybody else, captured anew for each preparation and each plan.
    others: arc_swap::ArcSwap<Others>,
}

struct Selected {
    audio: Option<DirectedEdgeWitness>,
    video: Option<DirectedEdgeWitness>,
}

impl Selected {
    fn capture(session: &Session, source: &ConnectionId, receiver: &ConnectionId) -> Self {
        Self {
            audio: session.directed_audio_witness(source, receiver),
            video: TrackId::new("video")
                .ok()
                .and_then(|track| session.directed_witness(source, receiver, &track)),
        }
    }
    fn current(&self, track: &str) -> bool {
        self.witness(track)
            .is_some_and(DirectedEdgeWitness::current)
    }
    fn witness(&self, track: &str) -> Option<&DirectedEdgeWitness> {
        match track {
            "audio" => self.audio.as_ref(),
            "video" => self.video.as_ref(),
            _ => None,
        }
    }
}

impl Directions {
    pub(super) fn capture(
        runtime: &Runtime,
        slot: SlotRef,
        old: &ConnectionId,
        remote: &ConnectionId,
        video: bool,
    ) -> Result<Self> {
        let sessions = runtime.session_owner.get().ok_or_else(Error::forbidden)?;
        sessions
            .read(slot, |s| Self {
                old: old.clone(),
                remote: remote.clone(),
                from_remote: Selected::capture(s, remote, old),
                to_remote: Selected::capture(s, old, remote),
                remote_listens: s.attachment(remote).is_some_and(|a| {
                    s.listens_only(remote, &a.participant, a.membership_epoch)
                        .is_some()
                }),
                others: arc_swap::ArcSwap::from_pointee(Others::capture(s, old, remote, video)),
            })
            .map_err(|_| Error::forbidden())
    }

    /// The device that this move replaces.
    pub(super) fn replaced(&self) -> &ConnectionId {
        &self.old
    }
    pub(super) fn others(&self) -> std::sync::Arc<Others> {
        self.others.load_full()
    }
    pub(super) fn set_others(&self, others: Others) {
        self.others.store(std::sync::Arc::new(others));
    }

    pub(super) fn remote_current(&self) -> bool {
        self.from_remote.current("audio")
    }
    /// The role of the retained person gave them no voice when the move began.
    /// A speaker whose voice is missing is not such a person. Like
    /// [`Self::retained_hears`] this is a fact of the beginning and admits
    /// nothing: if they may speak since, the switch finds a voice that it did
    /// not expect and is refused.
    pub(super) fn remote_silent(&self) -> bool {
        self.remote_listens && self.from_remote.audio.is_none()
    }
    pub(super) fn local_current(&self) -> bool {
        self.to_remote.current("audio")
    }
    /// Whether the retained person heard, or watched, the replaced device when
    /// the move began. Somebody in a larger call may never have chosen to. This
    /// fact is captured once: losing the choice later ends its witness, which
    /// is not the same as never having made it.
    pub(super) fn retained_hears(&self) -> bool {
        self.to_remote.audio.is_some()
    }
    pub(super) fn retained_watches(&self) -> bool {
        self.to_remote.video.is_some()
    }
    pub(super) fn video_from_remote(&self) -> bool {
        self.from_remote.current("video")
    }

    pub(super) fn current(
        &self,
        s: &Session,
        source: &ConnectionId,
        receiver: &ConnectionId,
        track: &TrackId,
    ) -> bool {
        let (from, to, saved) = if source == &self.remote {
            (&self.remote, &self.old, &self.from_remote)
        } else if receiver == &self.remote {
            (&self.old, &self.remote, &self.to_remote)
        } else {
            return false;
        };
        saved.witness(track.as_str()).is_some_and(|original| {
            original.current()
                && s.directed_witness(from, to, track)
                    .is_some_and(|now| now.generation() == original.generation())
        })
    }
}

impl NativeMove {
    pub(super) fn receives_video(&self) -> bool {
        self.video
            .as_ref()
            .is_some_and(|v| !v.mapping.receivers.is_empty())
    }
    pub(super) fn publishes_video(&self) -> bool {
        self.video
            .as_ref()
            .is_some_and(|v| !v.mapping.publications.is_empty())
    }
    pub(super) fn video_selected(&self) -> bool {
        (!self.receives_video() || self.edges.video_from_remote())
            && (!self.publishes_video() || self.received("video"))
    }

    /// A public move between devices beside somebody who may only listen. Their
    /// voice is not selected, because there is none.
    pub(super) fn beside_silence(&self) -> bool {
        self.edges.remote_silent()
            && self.private.is_none()
            && self.sip.is_none()
            && self.source.phone().is_none()
            && !self.retained.is_phone()
            && self.endpoint.transport
                != connect_protocol::provisioning::EndpointTransport::Telephone
            && !self.receives_video()
    }

    /// The replaced device is heard: by the retained person whenever they had
    /// chosen to at the start, and otherwise by somebody else who comes along.
    pub(super) fn heard(&self) -> bool {
        self.received("audio")
    }

    fn received(&self, track: &str) -> bool {
        let to_remote = &self.edges.to_remote;
        if to_remote.witness(track).is_some() {
            return to_remote.current(track);
        }
        // A picture without the sound is not a pair that this move knows.
        (track == "video" || to_remote.video.is_none())
            && self.moves_others()
            && self.edges.others().received_from(&self.edges.old, track)
    }
}

impl NativeMove {
    /// Only the caller's frozen mapping can transport VP8. The temporary A
    /// receive role cannot appear on the installed public programme.
    pub(super) fn selected_ports(
        &self,
        edge: &rvoip_core::staged_streams::SelectedRtpEdge,
    ) -> bool {
        use rvoip_core::stream_lifecycle::Medium;
        let from = &edge.source.binding.negotiated.requested;
        let to = &edge.target.binding.negotiated.requested;
        if from.medium != to.medium {
            return false;
        }
        match from.medium {
            Medium::Audio => true,
            Medium::Video => self.video.as_ref().is_some_and(|video| {
                if edge.target.connection == self.candidate {
                    video
                        .mapping
                        .receivers
                        .iter()
                        .any(|m| m.replacement == to.logical_id)
                } else {
                    edge.source.connection == self.candidate
                        && video
                            .mapping
                            .publications
                            .iter()
                            .any(|m| m.replacement == from.logical_id)
                }
            }),
            _ => false,
        }
    }
}
