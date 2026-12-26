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
    /// Both the appearance and a post-start return during grace require
    /// this exact public attachment. Sampling it cannot publish a flow.
    pub(crate) fn public_flow_inputs(
        &self,
        connection: &ConnectionId,
        participant: &ParticipantId,
        epoch: u64,
        generation: u64,
    ) -> Result<GuardValues, MoveError> {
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
        Ok(guards)
    }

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
        let guards = self.public_flow_inputs(connection, participant, epoch, generation)?;
        let held = self.pending_appearance(participant);
        let state = match self.appearances.connections.get(participant) {
            None => Appearance::Accepted,
            Some(ids) if ids.is_empty() && !held => Appearance::Left,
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
            if self.public_devices(participant) == 0 {
                self.appearances.online += 1;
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

    /// A current claim can retain an earlier appearance while settlement is
    /// in flight. It cannot mint a join, count as a device or authorize IO.
    pub fn has_public_appearance(&self, participant: &ParticipantId) -> bool {
        self.public_devices(participant) > 0 || self.pending_appearance(participant)
    }

    /// The only person whom this Session connects in public, with their
    /// membership epoch. A private device never appears here, so the answer
    /// is the same with and without a private consultation.
    pub fn alone(&self) -> Option<(&ParticipantId, u64)> {
        let mut present = self.connected_in_public();
        let alone = present.next().filter(|_| present.next().is_none())?;
        Some((alone.0, alone.1?))
    }

    /// Everybody whom this Session connects in public, with their membership
    /// epoch. A reader's snapshot may show only some of them, so "alone" for
    /// that reader has to be counted over those the reader sees.
    pub fn connected_in_public(&self) -> impl Iterator<Item = (&ParticipantId, Option<u64>)> {
        let people = self.appearances.connections.keys();
        people
            .filter(|person| self.has_public_appearance(person))
            .map(|person| (person, self.permit_of(person).map(|permit| permit.epoch)))
    }

    fn pending_appearance(&self, participant: &ParticipantId) -> bool {
        self.pending_detach.iter().any(|id| {
            self.attachments
                .get(id)
                .is_some_and(|a| &a.participant == participant && self.current_claim(id))
        })
    }

    pub(crate) fn has_public_claim(&self) -> bool {
        self.pending_detach.iter().any(|id| self.current_claim(id))
    }

    pub(super) fn current_claim(&self, old: &ConnectionId) -> bool {
        let Some(m) = self.busy.get(old).and_then(|id| self.moves.get(id)) else {
            return false;
        };
        let Some(attempt) = m.plan.as_ref().map(|p| &p.attempt) else {
            return false;
        };
        let MoveVariant::ReplaceAttachment {
            participant,
            old: incumbent,
            new,
        } = &m.request.variant
        else {
            return false;
        };
        m.public_claim == Some(attempt.sequence)
            && incumbent == old
            && self.now < m.request.deadline
            && self.connection_authorized(old)
            && !self.pending_detach.contains(new)
            && (self.may_send(new) || self.may_receive(new))
            && self.permit_of(participant).is_some_and(|p| {
                self.attachments
                    .get(old)
                    .is_some_and(|a| a.membership_epoch == p.epoch)
            })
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
        if let Some(m) = self
            .busy
            .get(connection)
            .and_then(|id| self.moves.get_mut(id))
        {
            if matches!(&m.request.variant,MoveVariant::ReplaceAttachment{old,..} if old==connection)
            {
                m.public_claim = m.plan.as_ref().map(|p| p.attempt.sequence);
            }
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
    pub(super) fn replace_public_device(
        &mut self,
        old: &ConnectionId,
        new: &ConnectionId,
        held: bool,
    ) {
        let Some(a) = self.attachments.get(old) else {
            return;
        };
        if let Some(ids) = self.appearances.connections.get_mut(&a.participant) {
            let offline = ids.is_empty();
            if ids.remove(old) || held {
                ids.insert(new.clone());
                if offline {
                    self.appearances.online += 1;
                }
            }
        }
    }
}
