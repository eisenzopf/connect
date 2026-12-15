//! The conversation owner tracks exactly which Sessions can use an epoch.
//! Never hold that owner while waiting for a journal commit.
use super::*;
use connect_session_runtime::membership::{Fact as Change, Release};

pub(super) struct Grants {
    directory: Arc<Directory>,
    registered: Vec<Release>,
}

impl Grants {
    pub(super) fn acquire(
        directory: &Arc<Directory>,
        session: &SessionId,
        members: &[(ParticipantId, u64)],
    ) -> Result<Self, Refusal> {
        let mut held = Self {
            directory: directory.clone(),
            registered: Vec::with_capacity(members.len()),
        };
        // The guard drops before held, even on a partial registration error.
        let mut owner = directory.owner.lock().map_err(|_| Refusal::Unavailable)?;
        for (participant, epoch) in members {
            let authorized = owner.grant(session, participant)?;
            held.registered.push(Release {
                participant: participant.clone(),
                session: session.clone(),
                epoch: authorized.epoch,
            });
            if authorized.epoch != *epoch {
                return Err(Refusal::StaleEpoch);
            }
        }
        Ok(held)
    }

    pub(super) fn committed(mut self, releases: &[Release]) {
        self.registered.clear();
        if !releases.is_empty() {
            let mut owner = self
                .directory
                .owner
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            for release in releases {
                owner.release(release);
            }
        }
    }
}

impl Drop for Grants {
    fn drop(&mut self) {
        if self.registered.is_empty() {
            return;
        }
        let mut owner = self
            .directory
            .owner
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        for release in &self.registered {
            owner.release(release);
        }
    }
}

pub(super) fn introduced(fact: Change) -> Vec<(ParticipantId, u64)> {
    match fact {
        Change::SessionOpened {
            creator,
            creator_epoch,
            mut invited,
            ..
        } => {
            invited.push((creator, creator_epoch));
            invited
        }
        Change::ParticipantsInvited { invited } => invited,
        _ => Vec::new(),
    }
}

impl Directory {
    pub(super) fn live_actor(
        &self,
        admission: &Admission,
        request: &Request,
    ) -> Result<(), Refusal> {
        let actor = &admission.actor;
        let member = self.member(actor.identity.as_str())?;
        let owner = self.owner.lock().map_err(|_| Refusal::Unavailable)?;
        let participant = owner
            .participant_of(&actor.identity)
            .ok_or(Refusal::Forbidden)?;
        let allowed = if let Some(ticket) = &admission.closing {
            let scope = &ticket.plan().scope;
            let child = connect_session_runtime::membership::close::Child {
                session: SessionId::new(&request.session_id)
                    .map_err(|_| Refusal::InvalidRequest)?,
                generation: admission
                    .session_k
                    .try_into()
                    .map_err(|_| Refusal::WrongScope)?,
                operation: OriginalId::new(&request.operation_id)
                    .map_err(|_| Refusal::InvalidRequest)?,
            };
            !admission.initial
                && matches!(request.action, Action::End { .. })
                && self.tenant == scope.tenant
                && self.conversation == scope.conversation
                && request.conversation_id == self.conversation.as_str()
                && self.conversation_k == scope.conversation_key
                && member.epoch == scope.epoch
                && actor.identity == scope.actor
                && owner.joining_child(ticket, &child)
        } else {
            !owner.is_fenced()
        };
        if !allowed
            || participant.as_str() != member.participant
            || !owner.member(participant).is_some_and(|m| {
                m.active && m.epoch == member.epoch && m.identity == actor.identity
            })
        {
            return Err(Refusal::Forbidden);
        }
        Ok(())
    }
}
