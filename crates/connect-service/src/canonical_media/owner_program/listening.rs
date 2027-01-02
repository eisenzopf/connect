//! What the person who stayed may choose to hear from a phone that the other
//! one moved to. The move itself admitted this one direction. A choice adds
//! no permission: it can select only what that permission still admits now.
use super::{
    renewal::{selected_telephone, Sender},
    *,
};
use crate::canonical_media::owner_telephone::line::Line;
use connect_session_runtime::AttachmentState;
use rvoip_core::staged_streams::MediaParticipantSource;

/// Names the exact live line of one published move beside its retained device.
/// Every question reads the line, both people and the Session again.
#[derive(Clone)]
pub(in crate::canonical_media) struct Listening {
    line: Arc<Line>,
    sender: Sender,
    receiver: Arc<Connection>,
}

impl Policy {
    /// Follows the receiver's own programme to its line. A name in a request
    /// never leads to a phone, and nobody but the retained device has one.
    pub(in crate::canonical_media) fn moved_source(
        &self,
        receiver: &Arc<Connection>,
    ) -> Option<Listening> {
        if std::env::var("PLANT").is_ok_and(|v| v == "moved-voice-refused") { return None; }
 let line = selected_telephone(receiver)?;
        let sender = Sender::capture(&line, true)?;
        let source = Listening {
            line,
            sender,
            receiver: receiver.clone(),
        };
        source.current().then_some(source)
    }

    /// A phone that somebody moved to is heard by the person who stayed. No
    /// sound path leads from it to anybody else in the call.
    pub(in crate::canonical_media) fn moved_beside_others(
        &self,
        receiver: &Connection,
        source: &ConnectionId,
    ) -> bool {
        let origin = &receiver.origin;
        !self.in_private_audio(source)
            && !self.in_private_audio(&ConnectionId::from_string(origin.runtime_connection_id()))
            && self.published_lines(origin.session_id()).iter().any(|p| {
                p.line.connection() == source && p.conversation == origin.conversation_id()
            })
    }

    fn published_lines(
        &self,
        session: &str,
    ) -> Vec<crate::session_runtime::publications::PublishedTelephone> {
        self.session_owner
            .get()
            .and_then(crate::back_reference::BackRef::upgrade)
            .and_then(|owner| owner.published_telephones(session).ok())
            .unwrap_or_default()
    }
}

impl Listening {
    pub(in crate::canonical_media) fn connection(&self) -> &ConnectionId {
        self.line.connection()
    }

    pub(in crate::canonical_media) fn view(&self) -> Option<&Arc<PeerConnectionProjection>> {
        self.line.projection.get()
    }

    /// The line and both people of the move still stand, and neither is in a
    /// private talk. A phone that is muted for now can stay chosen, so that
    /// its sound returns with its role. Each packet still asks the move's own
    /// direction, which a muted phone does not have. This takes no lock of the
    /// Session, so Core may ask it during its own turn.
    pub(in crate::canonical_media) fn live(&self) -> bool {
        let kept = ConnectionId::from_string(self.receiver.origin.runtime_connection_id());
        self.sender.installed(&self.line)
            && self.sender.beside(&self.receiver)
            && (!std::env::var("PLANT").is_ok_and(|v| v == "mute-forgets") || self.sender.admits_now())
            && self.receiver.domain.upgrade().is_some_and(|policy| {
                !policy.in_private_audio(self.line.connection()) && !policy.in_private_audio(&kept)
            })
    }

    /// The move is saved, and the line, its route account and both people
    /// still stand in the public call. Never asked during a turn of Core.
    pub(in crate::canonical_media) fn current(&self) -> bool {
        let origin = &self.receiver.origin;
        let Some(policy) = self.receiver.domain.upgrade() else {
            return false;
        };
        let Some(view) = self.view() else {
            return false;
        };
        let member = &view.connection;
        let published = policy
            .published_lines(origin.session_id())
            .into_iter()
            .any(|p| {
                Arc::ptr_eq(&p.line, &self.line)
                    && p.conversation == origin.conversation_id()
                    && p.identity.as_ref() == view.session.actor.identity_id
                    && p.target.participant_id == member.participant_id
                    && p.target.membership_epoch == member.membership_epoch
                    && p.target.generation == self.line.generation
            });
        published && self.live() && self.together(&policy, member)
    }

    fn together(
        &self,
        policy: &Policy,
        member: &connect_protocol::connection_control::PreparedConnection,
    ) -> bool {
        let (Ok(from), Ok(to)) = (
            AttachmentId::new(self.line.connection().as_str()),
            AttachmentId::new(self.receiver.origin.runtime_connection_id()),
        ) else {
            return false;
        };
        let Some((slot, generation)) = self.receiver.session_attachment() else {
            return false;
        };
        let Some(owner) = policy
            .session_owner
            .get()
            .and_then(crate::back_reference::BackRef::upgrade)
        else {
            return false;
        };
        owner.read(slot, |s| {
            s.attachment(&from).is_some_and(|a| {
                self.line.in_slot(slot, a.stay)
                    && a.state == AttachmentState::Active
                    && a.participant.as_str() == member.participant_id
                    && a.membership_epoch == member.membership_epoch
                    && s.permit_of(&a.participant)
                        .is_some_and(|p| p.epoch == a.membership_epoch)
                    && !s.consults(&a.participant)
            }) && s.attachment(&to).is_some_and(|a| {
                a.generation == generation
                    && a.state == AttachmentState::Active
                    && s.permit_of(&a.participant)
                        .is_some_and(|p| p.epoch == a.membership_epoch && p.may_receive)
                    && !s.consults(&a.participant)
            }) && s.floor(&from).is_none()
                && s.floor(&to).is_none()
        }) == Ok(true)
    }

    pub(in crate::canonical_media) fn streams(&self, source: &MediaSource) -> bool {
        self.sender.matches_source(source)
    }

    pub(in crate::canonical_media) fn person(&self, source: &MediaParticipantSource) -> bool {
        self.view().is_some_and(|view| {
            let member = &view.connection;
            source.connection == *self.line.connection()
                && source.conversation.as_str() == member.conversation_id
                && source.session.as_str() == member.session_id
                && source.participant.as_str() == member.participant_id
                && source.membership_epoch == member.membership_epoch
                && source.identity.as_str() == view.session.actor.identity_id
                && same_credential(&source.principal, self.sender.principal())
        })
    }

    /// The selection may keep or drop the ports of the move. It cannot bring
    /// in another port, because the move's permission names these two only.
    pub(in crate::canonical_media) fn carries(&self, edge: &SelectedRtpEdge) -> bool {
        self.sender.carries(edge)
    }
}
