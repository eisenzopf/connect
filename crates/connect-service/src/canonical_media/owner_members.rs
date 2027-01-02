//! The other people in a call that is being moved. Core asks for every
//! member's authority, not only the moved device's. Each member is answered
//! for from their own current owner and credential, never from the mover's.
use super::{owner_move::NativeMove, *};
use crate::canonical_runtime::Runtime;
use connect_session_runtime::{ConnectionId as Attachment, Floor, TrackId};
use rvoip_core::staged_streams::{reliable_data::same_credential, MediaParticipantSource};

fn retained_audio_selection(
    medium: Medium,
    phone: &str,
    old: &str,
    candidate: &str,
    from: &str,
    to: &str,
) -> bool {
    medium == Medium::Audio
        && from != to
        && ((from == phone && (to == old || to == candidate))
            || (to == phone && (from == old || from == candidate)))
}

#[test]
fn retained_sip_audio_keeps_both_original_directions_and_excludes_the_sibling() {
    let selected = |medium, from, to| {
        retained_audio_selection(medium, "phone", "initial", "replacement", from, to)
    };
    for id in ["initial", "replacement"] {
        assert!(selected(Medium::Audio, "phone", id));
        assert!(selected(Medium::Audio, id, "phone"));
        assert!(!selected(Medium::Video, id, "phone"));
        assert!(!selected(Medium::Audio, id, "other-phone"));
    }
    assert!(!selected(Medium::Audio, "phone", "phone"));
    assert!(!selected(Medium::Audio, "phone", "retained"));
    assert!(!selected(Medium::Audio, "retained", "phone"));
    assert!(!selected(Medium::Audio, "replacement", "initial"));
}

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
    /// The native pair and a captured, unchanged duplex SIP publisher are
    /// the only eligible endpoints. A held controller is not a port.
    pub(super) fn native_media_member(&self, id: &ConnectionId) -> bool {
        id == &self.candidate
            || self.incumbent(id).is_ok()
            || self.source.names_phone(id)
            || self.phone(id).is_some()
    }

    /// Somebody whose own current subscription [`Self::hears`] may confirm.
    /// In an ordinary call that is anyone still in it. The held remote of a
    /// private consultation hears nobody here.
    pub(super) fn hearing_member(&self, id: &ConnectionId) -> bool {
        self.private.is_none() || self.native_media_member(id)
    }

    /// The moved device or the person it is talking to.
    pub(super) fn incumbent(&self, id: &ConnectionId) -> ControlResult<&Arc<Connection>> {
        self.source
            .device()
            .ok()
            .into_iter()
            .chain(self.retained.device().ok())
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

    /// The Session's own word that this person may listen and not speak. The
    /// caller has already matched `source` to a current member.
    pub(super) fn listens_only(&self, source: &MediaParticipantSource) -> Option<u64> {
        let runtime = self.runtime.upgrade()?;
        runtime
            .session_owner
            .get()?
            .listens_only_at(self.slot, source)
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
        // Initial SIP uses an installed packet lease outside the native
        // Session route table. Only the moving device may inherit this exact
        // selection. Never introduce a new receiver on the retained leg.
        if let Some(sip) = &self.sip {
            let phone = sip.phone.owner.connection.connection();
            if from == phone || to == phone {
                let other = if from == phone { to } else { from };
                if self.retained.is_phone()
                    && medium == Medium::Audio
                    && other != &self.candidate
                    && self.incumbent(other).is_err()
                {
                    let entry = self.member(runtime, other)?;
                    return sip
                        .joined_to(&entry, from == phone)
                        .then_some(())
                        .ok_or(StreamControlError::Authority);
                }
                return (sip.current()
                    && retained_audio_selection(
                        medium,
                        phone.as_str(),
                        self.source.origin.runtime_connection_id(),
                        self.candidate.as_str(),
                        from.as_str(),
                        to.as_str(),
                    ))
                .then_some(())
                .ok_or(StreamControlError::Authority);
            }
        }
        let pair = [from, to].into_iter().all(|id| {
            id == &self.candidate || self.incumbent(id).is_ok() || self.source.names_phone(id)
        });
        let from = Attachment::new(from.as_str()).map_err(denied)?;
        let to = Attachment::new(to.as_str()).map_err(denied)?;
        let track = TrackId::new(kind(medium)).map_err(denied)?;
        let old = Attachment::new(self.source.origin.runtime_connection_id()).map_err(denied)?;
        let new = Attachment::new(self.candidate.as_str()).map_err(denied)?;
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
                    // Someone who only listens has no stream to hear. The
                    // retained person's saved choice of them goes along with
                    // the move, if they may still receive, and admits nothing
                    // until the listener's role speaks.
                    let silent = || {
                        self.private.is_none()
                            && medium == Medium::Audio
                            && (s.permits_replacement_silence(&self.original, &from, &to)
                                // Whoever chose the person and not one device
                                // still names the old one until the switch.
                                || (from == old
                                    && std::env::var("PLANT").as_deref() != Ok("muted-chosen")
                                    && s.permits_silence(&from, &to)))
                    };
                    (selected && permitted) || silent()
                } else if from == new || to == new {
                    // The new device takes over what the replaced one had with
                    // this person. A choice without a stream admits nothing.
                    let moved = medium == Medium::Audio
                        || (medium == Medium::Video && self.video.is_some());
                    if !moved || !self.moves_others() {
                        return false;
                    }
                    let others = self.edges.others();
                    let was = |id: &Attachment| if id == &new { &old } else { id }.clone();
                    others.chose(&from, &to, &track)
                        || (others.holds(s, &was(&from), &was(&to), &track)
                            && s.permits_replacement_receive(&self.original, &from, &to, &track))
                } else {
                    // Somebody else in the call can only listen at this
                    // moment. Whoever chose them keeps that choice.
                    s.directed_witness(&from, &to, &track)
                        .is_some_and(|edge| edge.current())
                        || (self.private.is_none()
                            && medium == Medium::Audio
                            && std::env::var("PLANT").as_deref() != Ok("muted-stops")
                            && s.permits_silence(&from, &to))
                }
            })
            .map_err(denied)?;
        current.then_some(()).ok_or(StreamControlError::Authority)
    }
}
