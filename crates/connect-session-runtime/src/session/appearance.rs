//! A membership permit or an allocated transport is never a public appearance.
//! Track the connections that supplied a verified public flow in this epoch.
use super::*;
use connect_orchestration::typed::{
    participant_appearance::{Event, GuardValues},
    presence::{appearance, Appearance, AppearanceChange},
};

#[derive(Default)]
pub(super) struct Appearances {
    connections: HashMap<ParticipantId, BTreeSet<ConnectionId>>,
    online: usize,
}

impl Session {
    /// A verified public flow of the exact attachment. Returns whether this
    /// observation opened an appearance. Another device or a duplicate does
    /// not cause a second journal entry.
    pub fn public_flow(
        &mut self,
        connection: &ConnectionId,
        participant: &ParticipantId,
        epoch: u64,
        generation: u64,
    ) -> Result<bool, MoveError> {
        let attachment = self
            .attachment(connection)
            .ok_or(MoveError::UnknownAttachment)?;
        let guards = GuardValues {
            event_custody_matches_fact_custody: &attachment.participant == participant
                && attachment.generation == generation,
            event_binding_matches_fact_binding: attachment.membership_epoch == epoch
                && self
                    .permit_of(participant)
                    .is_some_and(|p| p.epoch == epoch),
            fact_target_authorized: matches!(attachment.state, AttachmentState::Active)
                && !matches!(
                    self.floors.get(connection),
                    Some(Floor::Private(_) | Floor::Muted(_))
                )
                && !self.pending_detach.contains(connection)
                && (self.may_send(connection) || self.may_receive(connection)),
            ..Default::default()
        };
        let state = match self.appearances.connections.get(participant) {
            None => Appearance::Accepted,
            Some(ids) if ids.is_empty() => Appearance::Left,
            Some(_) => Appearance::Connected,
        };
        if state == Appearance::Connected {
            // An additional device is not another first-flow transition, but
            // it must independently prove the same current authorization.
            if !guards.event_binding_matches_fact_binding
                || !guards.event_custody_matches_fact_custody
                || !guards.fact_target_authorized
            {
                return Err(MoveError::NotPermitted);
            }
        } else {
            match appearance(state, Event::ConnectionFlowObserved, &guards) {
                Ok(AppearanceChange::Joined) => self.appearances.online += 1,
                _ => return Err(MoveError::NotPermitted),
            }
        }
        self.appearances
            .connections
            .entry(participant.clone())
            .or_default()
            .insert(connection.clone());
        Ok(state != Appearance::Connected)
    }

    pub fn public_devices(&self, participant: &ParticipantId) -> usize {
        self.appearances
            .connections
            .get(participant)
            .map_or(0, BTreeSet::len)
    }

    pub fn public_participants(&self) -> usize {
        self.appearances.online
    }

    /// Called under the current attachment's turn on a confirmed loss, never
    /// on packet silence. Unknown or already retired devices have no vote.
    pub(super) fn lose_flow(&mut self, connection: &ConnectionId) {
        let Some(attachment) = self.attachments.get(connection) else {
            return;
        };
        let Some(ids) = self
            .appearances
            .connections
            .get_mut(&attachment.participant)
        else {
            return;
        };
        if !ids.contains(connection) {
            return;
        }
        let guards = GuardValues {
            event_custody_matches_fact_custody: ids.contains(connection),
            event_binding_matches_fact_binding: self
                .permits
                .get(&attachment.participant)
                .is_some_and(|p| p.epoch == attachment.membership_epoch),
            fact_no_other_eligible_connection: ids.len() == 1,
            ..Default::default()
        };
        match appearance(Appearance::Connected, Event::ConnectionEnded, &guards) {
            Ok(AppearanceChange::Left) => self.appearances.online -= 1,
            Err(Refusal::GuardRejected("lastConnection")) => {}
            _ => return,
        }
        ids.remove(connection);
    }

    /// A revoked epoch loses every device, even if its physical cut is open.
    pub(super) fn forget_appearance(&mut self, participant: &ParticipantId) {
        if self
            .appearances
            .connections
            .remove(participant)
            .is_some_and(|ids| !ids.is_empty())
        {
            self.appearances.online -= 1;
        }
    }

    /// An attributed replacement of an already public device preserves its
    /// appearance. Preparing a candidate or draining the old receiver cannot.
    pub(super) fn replace_public_device(&mut self, old: &ConnectionId, new: &ConnectionId) {
        let Some(a) = self.attachments.get(old) else {
            return;
        };
        if let Some(ids) = self.appearances.connections.get_mut(&a.participant) {
            if ids.remove(old) {
                ids.insert(new.clone());
            }
        }
    }
}
