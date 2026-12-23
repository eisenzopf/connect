//! The one place where a Session decides its private consultations.
//!
//! The generated chart owns the states, the rows, the order of the guards and
//! the effects. This module supplies what only the live Session knows at the
//! moment of the decision: who is still here, on which connection and under
//! which epoch. It touches no route, no audio and no storage, and it assumes
//! nothing about what kind of device or phone a connection is.
//!
//! No caller uses it yet. Until the Store follows this decision, it proves
//! nothing about what the running server does.
//!
//! A decision grants nothing. The Store checks the rights when it appends the
//! operation, and again before the switch.
#![allow(dead_code)] // The Store follows this owner in a later change.
use super::*;

#[cfg(test)]
mod tests;

/// One of the three people of a consultation.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Party {
    participant: ParticipantId,
    epoch: u64,
    /// The exact connection and its generation. The consultant has none until
    /// their private device or call has been prepared.
    device: Option<(ConnectionId, u64)>,
}

impl Party {
    fn on(&self, connection: &ConnectionId) -> bool {
        self.device.as_ref().is_some_and(|(c, _)| c == connection)
    }
}

/// A new consultation. The admission layer has authenticated the actor and
/// reserved the finite capacity that it reports here.
#[derive(Clone, Debug)]
pub(crate) struct Consult {
    pub original: OriginalId,
    pub remote: ConnectionId,
    pub agent: ConnectionId,
    /// A person, because their device connects only after this was accepted.
    pub consultant: ParticipantId,
    pub revision: u64,
    pub deadline: u64,
    pub durable: bool,
    pub authorized: bool,
    pub capacity: bool,
}

/// A handoff out of an applied consultation.
#[derive(Clone, Debug)]
pub(crate) struct Commit {
    pub original: OriginalId,
    pub from: ParticipantId,
    pub to: ParticipantId,
    pub engagement: crate::SessionEngagement,
    pub revision: u64,
    pub deadline: u64,
    pub durable: bool,
    pub authorized: bool,
    pub overlap: bool,
    pub capacity: bool,
}

/// What happened to a consultation. An answer about a return or a handoff
/// carries the original of that return or handoff, never the consultation's.
#[derive(Clone, Debug)]
pub(crate) enum Report {
    Reserved,
    /// The writer proved that the reservation was never committed.
    ReservationAbsent,
    /// The consultant's muted device proved its tracks.
    Prepared {
        device: ConnectionId,
        generation: u64,
    },
    Applied,
    /// The switch may have happened. Its own answer decides, never a guess.
    Unknown,
    /// The adapter proved that nothing was switched.
    Refused,
    Deadline {
        at: u64,
    },
    Cancel {
        authorized: bool,
    },
    Return {
        original: OriginalId,
        revision: u64,
        authorized: bool,
    },
    ReturnApplied(OriginalId),
    ReturnUnknown(OriginalId),
    ReturnRefused(OriginalId),
    Handoff(Commit),
    HandoffPublished(OriginalId),
    HandoffUnpublished(OriginalId),
    /// The handoff switched, and its successor had lost its right by then.
    /// The Session still holds this handoff as a move at its cut.
    HandoffRevokedAtCut(OriginalId),
}

/// One chart row that ran. `state` is the source for the linked move that the
/// same row opens or closes; this owner keeps only the consultation's region.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct Decision {
    pub row: Step,
    pub state: State,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Absence {
    /// The connection ended and no device move covers it.
    Ended,
    /// Revoked, expired or removed.
    Fenced,
}

/// The return or the handoff that currently owns the consultation.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Follower {
    Return(OriginalId),
    Handoff(OriginalId),
}

pub(crate) struct Consultation {
    original: OriginalId,
    remote: Party,
    agent: Party,
    consultant: Party,
    deadline: u64,
    at: SessionConsultation,
    follower: Option<Follower>,
    remote_fenced: bool,
}

impl Consultation {
    pub(crate) fn at(&self) -> SessionConsultation {
        self.at
    }

    /// Whether this consultation still holds `connection`. An abandoned one
    /// holds nobody: only its late reservation is still to be answered.
    pub(crate) fn holds(&self, connection: &ConnectionId) -> bool {
        !matches!(
            self.at,
            SessionConsultation::Public | SessionConsultation::Abandoned
        ) && self.parties().iter().any(|p| p.on(connection))
    }

    fn parties(&self) -> [&Party; 3] {
        [&self.remote, &self.agent, &self.consultant]
    }

    fn run(
        &mut self,
        source: State,
        event: Event,
        guards: GuardValues,
    ) -> Result<Decision, Refusal> {
        let source = State {
            session_consultation: self.at,
            ..source
        };
        let (state, row) = chart_step(source, event, &guards)?;
        self.at = state.session_consultation;
        Ok(Decision { row, state })
    }

    /// A completed device move carries the person to the new connection.
    fn follow(&mut self, session: &Session) {
        for party in [&mut self.remote, &mut self.agent, &mut self.consultant] {
            while let Some((old, _)) = &party.device {
                let Some(new) = session.moved_to(old) else {
                    break;
                };
                party.device = Some(new);
            }
        }
    }

    /// The exact private audience still holds: the same three people on the
    /// same attachments under the same epochs.
    fn unchanged(&self, session: &Session) -> bool {
        self.parties().iter().all(|p| {
            session.absence(p).is_none()
                && session.epoch(&p.participant) == p.epoch
                && p.device.as_ref().is_none_or(|(c, generation)| {
                    session
                        .attachments
                        .get(c)
                        .is_some_and(|a| a.generation == *generation)
                })
        })
    }

    fn step(&mut self, session: &Session, report: Report) -> Result<Decision, Refusal> {
        use SessionConsultation as At;
        let mine = |follower: &Option<Follower>, named: Follower| *follower == Some(named);
        let plain = State::default();
        let answer = |correlated| GuardValues {
            event_custody_matches_fact_custody: correlated,
            ..GuardValues::default()
        };
        let applied = |correlated| GuardValues {
            event_applied_witness: true,
            ..answer(correlated)
        };
        let refused = |correlated| GuardValues {
            event_definitely_not_applied: true,
            ..answer(correlated)
        };
        match report {
            Report::Reserved => self.run(plain, Event::ConsultReserved, applied(true)),
            Report::ReservationAbsent => {
                self.run(plain, Event::ConsultReservationAbsent, refused(true))
            }
            Report::Prepared { device, generation } => {
                let ready = session.party(&device).filter(|p| {
                    p.participant == self.consultant.participant
                        && !session.busy.contains_key(&device)
                        && session.edges_of(&device).is_empty()
                });
                let guards = GuardValues {
                    event_binding_matches_fact_binding: ready
                        .as_ref()
                        .is_some_and(|p| p.device == Some((device, generation))),
                    fact_private_scope: ready.is_some() && self.unchanged(session),
                    event_now: Some(session.now),
                    fact_prepare_deadline: Some(self.deadline),
                    ..answer(true)
                };
                let done = self.run(plain, Event::ConsultPrepared, guards)?;
                self.consultant.device = ready.and_then(|p| p.device);
                Ok(done)
            }
            Report::Applied => self.run(plain, Event::ConsultApplied, applied(true)),
            Report::Unknown => self.run(plain, Event::ConsultUnknown, answer(true)),
            Report::Refused => self.run(plain, Event::ConsultRefused, refused(true)),
            Report::Deadline { at } => {
                let guards = GuardValues {
                    event_timer_matches_fact_prepare_timer: at == self.deadline,
                    event_now: Some(session.now),
                    fact_prepare_deadline: Some(self.deadline),
                    ..answer(true)
                };
                self.run(plain, Event::ConsultPrepareDeadline, guards)
            }
            Report::Cancel { authorized } => {
                let guards = GuardValues {
                    fact_current_authority: authorized,
                    ..answer(true)
                };
                self.run(plain, Event::ConsultCancel, guards)
            }
            Report::Return {
                original,
                revision,
                authorized,
            } => {
                let guards = GuardValues {
                    fact_current_authority: authorized,
                    event_revision: Some(revision),
                    fact_revision: Some(session.topology_revision()),
                    fact_private_scope: self.at == At::Private,
                    ..GuardValues::default()
                };
                let done = self.run(plain, Event::SessionConsultReturn, guards)?;
                self.follower = Some(Follower::Return(original));
                Ok(done)
            }
            Report::ReturnApplied(o) => {
                let mine = mine(&self.follower, Follower::Return(o));
                self.run(plain, Event::ReturnApplied, applied(mine))
            }
            Report::ReturnUnknown(o) => {
                let mine = mine(&self.follower, Follower::Return(o));
                self.run(plain, Event::ReturnUnknown, answer(mine))
            }
            Report::ReturnRefused(o) => {
                let mine = mine(&self.follower, Follower::Return(o));
                self.run(plain, Event::ReturnRefused, refused(mine))
            }
            Report::Handoff(commit) => self.commit(session, commit),
            Report::HandoffPublished(o) => {
                let mine = mine(&self.follower, Follower::Handoff(o));
                self.run(plain, Event::ConsultHandoffPublished, applied(mine))
            }
            Report::HandoffUnpublished(o) => {
                let mine = mine(&self.follower, Follower::Handoff(o));
                let event = if session.absence(&self.agent).is_some() {
                    Event::ConsultHandoffUnpublishedAgentFenced
                } else if session.absence(&self.consultant).is_some() {
                    Event::ConsultHandoffUnpublishedConsultantFenced
                } else {
                    Event::ConsultHandoffUnpublished
                };
                self.run(plain, event, refused(mine))
            }
            Report::HandoffRevokedAtCut(o) => {
                let source = session.moves.get(&o).map_or(plain, |m| m.flow.state());
                let guards = GuardValues {
                    event_binding_matches_fact_binding: true,
                    ..applied(mine(&self.follower, Follower::Handoff(o)))
                };
                let event = if session.absence(&self.remote).is_none() {
                    Event::ConsultHandoffRevokedAtCutRemoteLive
                } else {
                    Event::ConsultHandoffRevokedAtCut
                };
                self.run(source, event, guards)
            }
        }
    }

    fn commit(&mut self, session: &Session, commit: Commit) -> Result<Decision, Refusal> {
        let named =
            commit.from == self.agent.participant && commit.to == self.consultant.participant;
        let present = self.parties().iter().all(|p| session.absence(p).is_none());
        let guards = GuardValues {
            fact_current_authority: commit.authorized,
            event_revision: Some(commit.revision),
            fact_revision: Some(session.topology_revision()),
            fact_allowed_overlap: commit.overlap,
            fact_reserved_capacity: commit.capacity,
            event_now: Some(session.now),
            fact_prepare_deadline: Some(commit.deadline),
            fact_transfer_scope: named,
            fact_private_scope: named && present,
            ..GuardValues::default()
        };
        let source = State {
            session_engagement: commit.engagement,
            ..State::default()
        };
        let event = if commit.durable {
            Event::SessionHandoffLinked
        } else {
            Event::SessionHandoffLinkedEphemeral
        };
        let done = self.run(source, event, guards)?;
        self.follower = Some(Follower::Handoff(commit.original));
        Ok(done)
    }

    /// Ask the Session who is still here and run the row that this calls for.
    /// While a switch, a return or a handoff is on its way, only the remote's
    /// own fence runs. Its answer asks again.
    fn losses(&mut self, session: &Session) -> Vec<Decision> {
        use SessionConsultation as At;
        let bound = || GuardValues {
            event_custody_matches_fact_custody: true,
            event_binding_matches_fact_binding: true,
            ..GuardValues::default()
        };
        let mut done = Vec::new();
        match self.at {
            At::Reserving | At::Preparing => {
                let absent = self.parties().iter().find_map(|p| session.absence(p));
                let newer = self
                    .parties()
                    .iter()
                    .map(|p| (p.epoch, session.epoch(&p.participant)))
                    .find(|(known, now)| now > known);
                let (event, guards) = match (absent, newer) {
                    (Some(Absence::Ended), _) => (Event::ConsultConnectionEnded, bound()),
                    (Some(Absence::Fenced), _) => (Event::ConsultPartyFenced, bound()),
                    (None, Some((known, now))) => (
                        Event::ConsultWithdrawn,
                        GuardValues {
                            fact_epoch: Some(known),
                            event_epoch: Some(now),
                            ..bound()
                        },
                    ),
                    (None, None) => return done,
                };
                done.extend(self.run(State::default(), event, guards));
            }
            At::Private | At::Committing | At::Restoring => {
                if !self.remote_fenced && session.absence(&self.remote).is_some() {
                    let row = self.run(State::default(), Event::ConsultRemoteFenced, bound());
                    self.remote_fenced = row.is_ok();
                    done.extend(row);
                }
                if self.at == At::Private {
                    let event = if session.absence(&self.agent).is_some() {
                        Event::ConsultAgentFenced
                    } else if session.absence(&self.consultant).is_some() {
                        Event::ConsultConsultantFenced
                    } else {
                        return done;
                    };
                    done.extend(self.run(State::default(), event, bound()));
                }
            }
            At::Publishing | At::Uncertain | At::Public | At::Abandoned => {}
        }
        done
    }
}

/// The consultations of one Session. A finished one is dropped: the journal
/// answers a repeated command, not this list.
#[derive(Default)]
pub(crate) struct Consultations(BTreeMap<OriginalId, Consultation>);

impl Consultations {
    pub(crate) fn get(&self, original: &OriginalId) -> Option<&Consultation> {
        self.0.get(original)
    }

    pub(crate) fn len(&self) -> usize {
        self.0.len()
    }

    /// Decide a new consultation. The caller has already asked the journal
    /// whether this original was answered before.
    pub(crate) fn begin(
        &mut self,
        session: &Session,
        consult: Consult,
    ) -> Result<Decision, Refusal> {
        if self.0.contains_key(&consult.original) {
            return Err(Refusal::OutOfState);
        }
        let connections = [&consult.remote, &consult.agent];
        let [Some(remote), Some(agent)] = connections.map(|c| session.party(c)) else {
            return Err(Refusal::GuardRejected("privateScope"));
        };
        let consultant = Party {
            epoch: session.epoch(&consult.consultant),
            participant: consult.consultant,
            device: None,
        };
        let distinct = remote.participant != agent.participant
            && remote.participant != consultant.participant
            && agent.participant != consultant.participant;
        let free = connections.iter().all(|c| {
            !session.busy.contains_key(*c) && !self.0.values().any(|other| other.holds(c))
        });
        let guards = GuardValues {
            fact_current_authority: consult.authorized,
            event_revision: Some(consult.revision),
            fact_revision: Some(session.topology_revision()),
            fact_private_scope: distinct && free && session.now < consult.deadline,
            fact_reserved_capacity: consult.capacity,
            ..GuardValues::default()
        };
        let event = if consult.durable {
            Event::SessionConsultDurable
        } else {
            Event::SessionConsult
        };
        let mut new = Consultation {
            original: consult.original.clone(),
            remote,
            agent,
            consultant,
            deadline: consult.deadline,
            at: SessionConsultation::INITIAL,
            follower: None,
            remote_fenced: false,
        };
        let done = new.run(State::default(), event, guards)?;
        self.0.insert(consult.original, new);
        Ok(done)
    }

    /// One report about one consultation. Whoever was lost while its switch
    /// was on the way is dealt with in this same turn.
    pub(crate) fn report(
        &mut self,
        session: &Session,
        original: &OriginalId,
        report: Report,
    ) -> Result<Vec<Decision>, Refusal> {
        let own = self.0.get_mut(original).ok_or(Refusal::OutOfState)?;
        own.follow(session);
        let mut done = vec![own.step(session, report)?];
        done.extend(own.losses(session));
        self.forget(original);
        Ok(done)
    }

    /// Somebody's connection, right or device move changed.
    pub(crate) fn changed(&mut self, session: &Session) -> Vec<(OriginalId, Decision)> {
        let mut done = Vec::new();
        for own in self.0.values_mut() {
            own.follow(session);
            let rows = own.losses(session);
            done.extend(rows.into_iter().map(|row| (own.original.clone(), row)));
        }
        self.0
            .retain(|_, own| own.at != SessionConsultation::Public);
        done
    }

    fn forget(&mut self, original: &OriginalId) {
        if self
            .0
            .get(original)
            .is_some_and(|own| own.at == SessionConsultation::Public)
        {
            self.0.remove(original);
        }
    }
}

impl Session {
    fn party(&self, connection: &ConnectionId) -> Option<Party> {
        let a = self.attachments.get(connection)?;
        let party = Party {
            participant: a.participant.clone(),
            epoch: self.epoch(&a.participant),
            device: Some((connection.clone(), a.generation)),
        };
        (a.state == AttachmentState::Active && self.absence(&party).is_none()).then_some(party)
    }

    /// The device that a completed move put in this one's place.
    fn moved_to(&self, connection: &ConnectionId) -> Option<(ConnectionId, u64)> {
        self.moves.values().find_map(|m| match &m.request.variant {
            MoveVariant::ReplaceAttachment { old, new, .. }
                if old == connection
                    && matches!(
                        m.flow.phase(),
                        MovePhase::Draining { .. } | MovePhase::Alone { .. }
                    ) =>
            {
                Some((new.clone(), self.attachments.get(new)?.generation))
            }
            _ => None,
        })
    }

    /// Whether this person is gone, read now and never taken from a report.
    /// Someone who may still speak or still listen isn't gone. Someone without a
    /// device can't have lost it: only a newer epoch ends their part.
    fn absence(&self, party: &Party) -> Option<Absence> {
        let (connection, _) = party.device.as_ref()?;
        let withdrawn = self.withdrawn.get(&party.participant);
        let allowed = self.permits.get(&party.participant).is_some_and(|p| {
            (p.may_send && !withdrawn.is_some_and(|w| w.0))
                || (p.may_receive && !withdrawn.is_some_and(|w| w.1))
        });
        if !allowed || !self.connection_authorized(connection) {
            return Some(Absence::Fenced);
        }
        let live = !self.pending_detach.contains(connection)
            && self
                .attachments
                .get(connection)
                .is_some_and(|a| a.state != AttachmentState::Retired);
        // A device move keeps its person's place until its own deadline, and
        // not once nobody can tell whether it happened.
        let moving = || {
            self.moves.values().any(|m| {
                matches!(&m.request.variant, MoveVariant::ReplaceAttachment { old, .. }
                    if old == connection)
                    && matches!(
                        m.flow.phase(),
                        MovePhase::Reserving | MovePhase::Preparing | MovePhase::CutInFlight { .. }
                    )
                    && self.now < m.request.deadline
            })
        };
        (!live && !moving()).then_some(Absence::Ended)
    }
}
