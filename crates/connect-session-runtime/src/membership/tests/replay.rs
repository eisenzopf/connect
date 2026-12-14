//! Model the last Session command independently from the hot receipt index.
use super::*;

#[derive(Clone)]
pub(super) struct SessionIssuer {
    index: usize,
    actor: Actor,
    member: Option<(ParticipantId, u64)>,
    invitation: Option<std::sync::Arc<InvitationSource>>,
}

impl SessionIssuer {
    pub(super) fn capture(m: &SessionMembership, index: usize, actor: &Actor, fact: Fact) -> Self {
        let invitation = match fact {
            Fact::InvitationAccepted { source, .. } | Fact::InvitationRejected { source, .. } => {
                Some(source)
            }
            _ => None,
        };
        let member = m
            .presences()
            .find(|(_, p)| p.identity == actor.identity)
            .map(|(id, p)| (id.clone(), p.epoch));
        Self {
            index,
            actor: actor.clone(),
            member,
            invitation,
        }
    }
}

impl World {
    pub(super) fn replay_last(&mut self) {
        let Some((o, revision, issuer)) = self.last.clone() else {
            return;
        };
        let Some(issuer) = issuer else {
            let before = self.conv.revision();
            let r = self.conv.leave(&o, &a(OWNER), 0);
            assert_eq!(r, Ok(Answer::Replay { revision }));
            assert_eq!(self.conv.revision(), before);
            return;
        };
        let l = &mut self.sessions[issuer.index];
        let before = l.membership.revision();
        let current = issuer.member.is_none_or(|(id, epoch)| {
            l.membership.closed_epoch(&id) < epoch
                && l.membership
                    .presence(&id)
                    .is_some_and(|p| p.epoch == epoch && p.identity == issuer.actor.identity)
        });
        let original = issuer.invitation.is_none_or(|source| {
            source.issuer_member.as_ref().is_none_or(|(id, epoch)| {
                l.membership.closed_epoch(id) < *epoch
                    && l.membership
                        .presence(id)
                        .is_some_and(|p| p.epoch == *epoch && p.identity == source.issuer)
            })
        });
        let expected = if current && original {
            Ok(Some(revision))
        } else {
            Err(Refusal::Forbidden)
        };
        assert_eq!(l.membership.replay(&o, &issuer.actor), expected);
        let other = admin("foreign-replay");
        assert_eq!(l.membership.replay(&o, &other), Err(Refusal::Forbidden));
        assert_eq!(
            l.membership.accept(&mut l.routes, &o, &other, None),
            Err(Refusal::Forbidden)
        );
        assert_eq!(l.membership.revision(), before);
    }
}
