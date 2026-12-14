//! A Session keeps the authenticated issuer alongside each bounded original.
//! The operation digest describes intent. It cannot prove who's asking now.
use super::*;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Verb {
    Open,
    Invite,
    Accept,
    Reject,
    Cancel,
    Leave,
    SetRole,
    Parameters,
    ConfirmTopology,
    End,
}

#[derive(Clone, Copy)]
pub(super) struct Command<'a> {
    pub original: &'a Original,
    pub actor: &'a Actor,
    pub verb: Verb,
    pub pending: Option<&'a PendingInvitation>,
    pub requires_manager: bool,
}

impl<'a> Command<'a> {
    pub fn new(original: &'a Original, actor: &'a Actor, verb: Verb) -> Self {
        Self {
            original,
            actor,
            verb,
            pending: None,
            requires_manager: matches!(
                verb,
                Verb::Invite | Verb::Cancel | Verb::SetRole | Verb::Parameters
            ),
        }
    }
}

#[derive(Clone)]
pub(super) struct Issuer {
    identity: IdentityId,
    member: Option<(ParticipantId, u64)>,
    manager: bool,
    verb: Verb,
    source: Option<Arc<InvitationSource>>,
}

impl Issuer {
    fn check_request(&self, request: Command<'_>) -> Result<(), Refusal> {
        if self.verb != request.verb {
            return Err(Refusal::Conflict);
        }
        if let Some(target) = request.pending {
            let (Some((id, epoch)), Some(source)) = (&self.member, &self.source) else {
                return Err(Refusal::Conflict);
            };
            if !target.matches(id, *epoch, source) {
                return Err(Refusal::Conflict);
            }
        }
        Ok(())
    }
}

impl SessionMembership {
    pub(super) fn issuer_member(&self, identity: &IdentityId) -> Option<(ParticipantId, u64)> {
        self.by_identity
            .get(identity)
            .map(|id| (id.clone(), self.presence[id].epoch))
    }

    pub(super) fn current_issuer(
        &self,
        identity: &IdentityId,
        member: &Option<(ParticipantId, u64)>,
    ) -> bool {
        member.as_ref().is_none_or(|(id, epoch)| {
            self.by_identity.get(identity) == Some(id)
                && self.closed_epoch(id) < *epoch
                && self
                    .presence
                    .get(id)
                    .is_some_and(|m| m.identity == *identity && m.epoch == *epoch)
        })
    }

    /// Lookup still checks the current issuer and the epoch that made the
    /// original decision, including after an ordinary departure or rejection.
    pub fn replay(&self, original: &Original, actor: &Actor) -> Result<Option<u64>, Refusal> {
        self.lookup(original, actor, None)
    }

    pub(super) fn replay_command(&self, command: Command<'_>) -> Result<Option<u64>, Refusal> {
        self.lookup(command.original, command.actor, Some(command))
    }

    fn lookup(
        &self,
        original: &Original,
        actor: &Actor,
        command: Option<Command<'_>>,
    ) -> Result<Option<u64>, Refusal> {
        self.originals.check_with(
            &self.operation_key(actor, original),
            &original.digest,
            |saved| {
                if actor.identity != saved.identity || (saved.manager && !self.is_manager(actor)) {
                    return Err(Refusal::Forbidden);
                }
                if !self.current_issuer(&saved.identity, &saved.member)
                    || saved.source.as_ref().is_some_and(|source| {
                        !self.current_issuer(&source.issuer, &source.issuer_member)
                    })
                {
                    return Err(Refusal::Forbidden);
                }
                if let Some(request) = command {
                    saved.check_request(request)?;
                }
                Ok(())
            },
        )
    }

    pub(super) fn record_command(&mut self, command: Command<'_>, fact: &Fact) {
        let identity = &command.actor.identity;
        // Unlike a live actor lookup, retain even a just-closed epoch. This
        // prevents a revocation racing a terminal join from erasing its fence.
        let member = self.issuer_member(identity);
        let source = match fact {
            Fact::InvitationAccepted { source, .. } | Fact::InvitationRejected { source, .. } => {
                Some(source.clone())
            }
            _ => None,
        };
        let issuer = Issuer {
            identity: identity.clone(),
            member,
            manager: command.requires_manager,
            verb: command.verb,
            source,
        };
        let original = command.original;
        let key = self.operation_key(command.actor, original);
        self.originals
            .record_with(&key, &original.digest, self.revision, issuer);
    }

    fn operation_key(
        &self,
        actor: &Actor,
        original: &Original,
    ) -> (Option<IdentityId>, OriginalId) {
        (
            self.scoped_originals.then(|| actor.identity.clone()),
            original.id.clone(),
        )
    }
}
