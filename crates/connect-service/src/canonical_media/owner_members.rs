//! The other people in a call that is being moved. Core asks for every
//! member's authority, not only the moved device's. Each member is answered
//! for from their own current owner and credential, never from the mover's.
use super::{owner_move::NativeMove, *};
use crate::canonical_runtime::Runtime;
use connect_session_runtime::{ConnectionId as Attachment, Floor, TrackId};
use rvoip_core::staged_streams::{reliable_data::same_credential, MediaParticipantSource};

/// The owner of an established connection, derived again at every call.
pub(super) fn active(entry: &Connection) -> ControlResult<MediaOwner> {
    let owner = entry.owner(&entry.original_view, &entry.principal, false)?;
    entry
        .activation()?
        .ok_or(StreamControlError::NotReady)?
        .current(owner)
}

/// The control scope names this owner's call and this credential.
pub(super) fn require_scope(
    scope: &MediaScope<'_>,
    owner: &MediaOwner,
    principal: &AuthenticatedPrincipal,
) -> ControlResult<()> {
    if scope.conversation != owner.member.conversation()
        || scope.session != owner.presence.session()
        || !same_credential(scope.principal, principal)
    {
        return Err(StreamControlError::Authority);
    }
    Ok(())
}

/// The medium of one stream that an established member publishes.
/// Registry metadata was captured during the offer. Readiness belongs to the
/// exact confirmed Core generation, so `ready` must be freshly derived.
pub(super) fn published_medium(
    source: &MediaSource,
    entry: &Connection,
    ready: &MediaOwner,
) -> ControlResult<Medium> {
    if entry.activation()?.and_then(|a| a.confirmed_generation())
        != Some(source.connection_generation)
    {
        return Err(StreamControlError::NotReady);
    }
    source_descriptor_matches(source, entry, &entry.original_view, ready)?;
    Ok(entry
        .plan
        .selected()
        .iter()
        .find(|s| s.requested.logical_id == source.logical_id)
        .ok_or(StreamControlError::Authority)?
        .requested
        .medium)
}

/// A participant selection must still name this exact member.
pub(super) fn require_participant(
    source: &MediaParticipantSource,
    origin: &MediaOwner,
) -> ControlResult<()> {
    if source.conversation != *origin.member.conversation()
        || source.session != *origin.presence.session()
        || source.participant != *origin.member.participant()
        || source.identity != *origin.member.identity()
        || source.membership_epoch != origin.member.epoch()
        || !matches!(source.medium, Medium::Audio | Medium::Video)
    {
        return Err(StreamControlError::Authority);
    }
    origin
        .member
        .revalidate_principal(&source.principal, chrono::Utc::now())
        .map(|_| ())
        .map_err(denied)
}

impl NativeMove {
    /// Only the candidate and its two incumbents can be addressed by the
    /// native replacement's media plan. A held controller is not a port.
    pub(super) fn native_media_member(&self, id: &ConnectionId) -> bool {
        id == &self.candidate || self.incumbent(id).is_ok()
    }

    /// The moved device or the person it is talking to.
    pub(super) fn incumbent(&self, id: &ConnectionId) -> ControlResult<&Arc<Connection>> {
        [&self.source, &self.retained]
            .into_iter()
            .find(|c| c.origin.runtime_connection_id() == id.as_str())
            .ok_or(StreamControlError::Authority)
    }

    /// Anyone connected to this exact call now. A member who left, was
    /// revoked or is talking privately is not answered for.
    pub(super) fn member(
        &self,
        runtime: &Runtime,
        id: &ConnectionId,
    ) -> ControlResult<Arc<Connection>> {
        let entry = runtime.media.entry(id)?;
        let moved = &self.source.origin;
        if entry.origin.conversation_id() != moved.conversation_id()
            || entry.origin.session_id() != moved.session_id()
            || runtime.media.in_private_audio(id)
        {
            return Err(StreamControlError::Authority);
        }
        self.current_member(runtime, &entry).map_err(denied)?;
        let attachment = Attachment::new(id.as_str()).map_err(denied)?;
        let open = runtime
            .session_owner
            .get()
            .ok_or(StreamControlError::Authority)?
            .read(self.slot, |s| {
                !matches!(s.floor(&attachment), Some(Floor::Private(_)))
            })
            .map_err(denied)?;
        if !open {
            return Err(StreamControlError::Authority);
        }
        Ok(entry)
    }

    /// The member `to` hears `from` at this moment. An edge of the moved
    /// device must be the one that the original move selected.
    pub(super) fn hears(
        &self,
        runtime: &Runtime,
        from: &ConnectionId,
        to: &ConnectionId,
        medium: Medium,
    ) -> ControlResult<()> {
        let pair = [from, to]
            .into_iter()
            .all(|id| id == &self.candidate || self.incumbent(id).is_ok());
        let from = Attachment::new(from.as_str()).map_err(denied)?;
        let to = Attachment::new(to.as_str()).map_err(denied)?;
        let track = TrackId::new(kind(medium)).map_err(denied)?;
        let current = runtime
            .session_owner
            .get()
            .ok_or(StreamControlError::Authority)?
            .read(self.slot, |s| {
                if pair {
                    let selected = self.edges.current(s, &from, &to, &track);
                    let permitted =
                        s.permits_replacement_receive(&self.original, &from, &to, &track);
                    if self.private.is_some() && !(selected && permitted) {
                        tracing::debug!(target: "connect_service::session_runtime::replacement",
                            selected, permitted, witness = self.edges.remote_current(),
                            phase = ?s.phase(&self.original),
                            "Private replacement direction refused");
                    }
                    selected && permitted
                } else {
                    s.directed_witness(&from, &to, &track)
                        .is_some_and(|edge| edge.current())
                }
            })
            .map_err(denied)?;
        current.then_some(()).ok_or(StreamControlError::Authority)
    }
}
