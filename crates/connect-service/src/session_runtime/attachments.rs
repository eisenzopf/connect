//! A registry observation belongs to one exact Session incarnation and one
//! physical attachment. Neither identifier can be recovered from public names
//! on a late disconnect.
use super::*;
use connect_session_runtime::AttachmentState;

struct Registration<'a> {
    public: &'a str,
    identity: &'a str,
    role: &'a str,
}

impl SessionRuntime {
    #[cfg(test)]
    pub(crate) fn project_attach(
        &self,
        key: SessionKey,
        connection: ConnectionId,
        participant: ParticipantId,
        membership_epoch: u64,
        conversation: &str,
        topology_revision: u64,
    ) -> Result<SlotRef, ProjectError> {
        self.install_attachment(
            key,
            connection,
            participant,
            membership_epoch,
            conversation,
            topology_revision,
            None,
        )
        .map(|(slot, _)| slot)
    }

    pub(crate) fn project_attachment(
        &self,
        a: Attachment<'_>,
    ) -> Result<(SlotRef, u64), ProjectError> {
        self.install_attachment(
            a.key,
            a.connection,
            a.participant,
            a.membership_epoch,
            a.conversation,
            a.topology_revision,
            Some(Registration {
                public: a.public,
                identity: a.identity,
                role: a.role,
            }),
        )
    }

    fn install_attachment(
        &self,
        key: SessionKey,
        connection: ConnectionId,
        participant: ParticipantId,
        membership_epoch: u64,
        conversation: &str,
        topology_revision: u64,
        registration: Option<Registration<'_>>,
    ) -> Result<(SlotRef, u64), ProjectError> {
        let slot = match self.runtime.resolve(&key) {
            Ok(slot) => slot,
            Err(RuntimeError::UnknownSession) => match self.open(key.clone()) {
                Ok(slot) => slot,
                Err(RuntimeError::AlreadyOpen) => self.runtime.resolve(&key)?,
                Err(error) => return Err(error.into()),
            },
            Err(error) => return Err(error.into()),
        };
        self.turn(slot, |s| {
            let existing = if let Some(known) = s.attachment(&connection) {
                if known.participant != participant {
                    return (Err(MoveError::WrongParticipant), Vec::new());
                }
                if known.membership_epoch != membership_epoch
                    || known.state != AttachmentState::Active
                {
                    return (Err(MoveError::Conflict), Vec::new());
                }
                Some(known.generation)
            } else {
                None
            };
            let (accepted, effects) = Self::project_admission(
                s,
                &participant,
                membership_epoch,
                conversation,
                topology_revision,
            );
            if let Err(refused) = accepted {
                return (Err(refused), effects);
            }
            if let Some(generation) = existing {
                // An exact duplicate cannot overwrite the signed origin, or
                // replace a newer role with the initial attachment's role.
                return (Ok((slot, generation)), effects);
            }
            let attached = if s.has_membership_owner() {
                s.check_member_device(
                    &participant,
                    membership_epoch,
                    conversation,
                    topology_revision,
                    registration.as_ref().map(|r| r.identity),
                )
                .and_then(|_| s.attach_member(connection.clone(), &participant))
            } else {
                s.attach(connection.clone(), participant)
            };
            let generation = match attached {
                Ok(generation) => generation,
                Err(refused) => return (Err(refused), effects),
            };
            if let Some(r) = registration {
                self.project_owner(connection.clone(), r.public, r.identity, slot, conversation);
                self.project_role(connection, r.role);
            }
            (Ok((slot, generation)), effects)
        })?
        .map_err(ProjectError::Refused)
    }

    /// Internal owner events can detach a candidate for a named slot.
    pub(crate) fn project_detach(
        &self,
        slot: SlotRef,
        connection: &ConnectionId,
    ) -> Result<(), RuntimeError> {
        self.detach_current(slot, connection, None)
    }

    /// Registry callbacks require the generation originally returned by attach.
    pub(crate) fn project_disconnect(
        &self,
        slot: SlotRef,
        connection: &ConnectionId,
        generation: u64,
    ) -> Result<(), RuntimeError> {
        self.detach_current(slot, connection, Some(generation))
    }

    fn detach_current(
        &self,
        slot: SlotRef,
        connection: &ConnectionId,
        expected: Option<u64>,
    ) -> Result<(), RuntimeError> {
        self.turn(slot, |s| {
            if expected.is_some_and(|generation| {
                s.attachment(connection)
                    .is_none_or(|a| a.generation != generation)
            }) || !self
                .owners
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .remove(slot, connection)
            {
                return (Err(RuntimeError::Stale), Vec::new());
            }
            (Ok(()), s.detach_device(connection))
        })?
    }
}
