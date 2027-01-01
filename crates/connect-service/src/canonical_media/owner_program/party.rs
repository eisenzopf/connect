//! A person on a phone that their call moved to, as a party of one audience
//! change. The installed programme names the exact owner and the published
//! port. It admits no packet here: the closed audience does that by itself.
use super::*;
use crate::canonical_media::owner_members::{require_participant, require_scope};
use owner_telephone::line::Line;
use rvoip_core::staged_streams::MediaParticipantSource;

#[derive(Clone)]
pub(in crate::canonical_media) struct Party(Arc<Program>);

impl Party {
    /// The line must be on the call. Whether the other end of its programme is
    /// still there is not asked: the phone is given back without them too.
    pub(in crate::canonical_media) fn of(line: &Line) -> Option<Self> {
        let program = line.routes.0.snapshot().ok()?.visible().cloned()?;
        (line.published_present() && program.owner.connection.connection() == &line.connection)
            .then_some(Self(program))
    }

    /// The person, without any right to send somebody else's sound.
    pub(in crate::canonical_media) fn owner(&self) -> MediaOwner {
        let mut owner = self.0.owner.clone();
        owner.may_route_source = false;
        owner
    }

    pub(in crate::canonical_media) fn principal(&self) -> &AuthenticatedPrincipal {
        &self.0.principal
    }

    pub(in crate::canonical_media) fn scope(&self, scope: &MediaScope<'_>) -> ControlResult<()> {
        require_scope(scope, &self.0.owner, &self.0.principal)
    }

    pub(in crate::canonical_media) fn publishes(&self, source: &MediaSource) -> bool {
        Self::publishes_from(&self.0, source)
    }

    pub(super) fn publishes_from(program: &Program, source: &MediaSource) -> bool {
        let owner = &program.owner;
        source.conversation == *owner.member.conversation()
            && source.session == *owner.presence.session()
            && source.participant == *owner.member.participant()
            && source.membership_epoch == owner.member.epoch()
            && program
                .outgoing
                .iter()
                .any(|port| !port.is_retired() && port.matches_source(source))
    }

    pub(in crate::canonical_media) fn speaks(
        &self,
        source: &MediaParticipantSource,
    ) -> ControlResult<()> {
        if source.medium != Medium::Audio
            || source.connection != *self.0.owner.connection.connection()
            || !same_credential(&source.principal, &self.0.principal)
        {
            return Err(StreamControlError::Authority);
        }
        require_participant(source, &self.0.owner)
    }
}
