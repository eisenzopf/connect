//! The one place where a Session decides its private consultations.
//!
//! The generated chart owns the states, the rows, the order of the guards and
//! the effects. This module supplies what only the live Session knows at the
//! moment of the decision: who is still here, on which connection and under
//! which epoch. It touches no route, no audio and no storage, and it assumes
//! nothing about what kind of device or phone a connection is.
//!
//! A decision grants nothing. The Store checks the rights when it appends the
//! operation, and again before the switch.
use super::*;

#[cfg(test)]
mod tests;

/// One of the three people of a consultation.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Party {
    participant: ParticipantId,
    /// Their last withdrawal in this Session. A newer one ends the waiting.
    epoch: u64,
    /// The exact connection and its generation. The consultant has none until
    /// their private device or call has been prepared.
    device: Option<(ConnectionId, u64)>,
    /// Their call, when this Session has no attachment for it.
    call: Option<ConnectionId>,
    /// That call has ended. It never comes back: a new one is a new consultation.
    hung_up: bool,
}

impl Party {
    fn on(&self, connection: &ConnectionId) -> bool {
        self.call.as_ref() == Some(connection)
            || self.device.as_ref().is_some_and(|(c, _)| c == connection)
    }
}

/// Where a person of a consultation is connected.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Leg {
    /// An attachment of this Session.
    Attached(ConnectionId),
    /// A telephone call. Some Sessions have no attachment for it. The Session
    /// then holds the person and the call, but cannot see the call end.
    Call {
        connection: ConnectionId,
        participant: ParticipantId,
    },
}

impl Leg {
    fn connection(&self) -> &ConnectionId {
        match self {
            Self::Attached(connection) | Self::Call { connection, .. } => connection,
        }
    }
}

/// A new consultation. The admission layer has authenticated the actor and
/// reserved the finite capacity that it reports here.
#[derive(Clone, Debug)]
pub struct Consult {
    pub original: OriginalId,
    pub remote: Leg,
    pub agent: Leg,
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
pub struct Commit {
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
    /// Connect has decoded private audio from the consultant at least once.
    pub heard: bool,
}

/// What happened to a consultation. An answer about a return or a handoff
/// carries the original of that return or handoff, never the consultation's.
#[derive(Clone, Debug)]
pub enum Report {
    Reserved,
    /// The Store refused the reservation, or proved that it never committed.
    ReservationAbsent,
    /// The consultant's muted device proved its tracks.
    Prepared {
        leg: Leg,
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
    /// Connect confirmed that the private device can neither hear nor speak.
    Isolated(Request),
    /// Core confirmed that the remote is off hold.
    HoldEnded(Request),
    /// Either of the two can't be confirmed. The Session ends, unless it is
    /// already ending.
    Failed {
        request: Request,
        engagement: crate::SessionEngagement,
    },
}

/// One request to shut off the private device or to end the hold. Its own
/// answer uses it up, so no answer is taken for another one or counted twice.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Request(u64);

/// One chart row that ran. `state` is the source for the linked move that the
/// same row opens or closes; this owner keeps only the consultation's region.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct Decision {
    pub row: Step,
    pub state: State,
    /// What the answer to this row's effect has to carry.
    pub request: Option<Request>,
}

impl Decision {
    fn effect(&self, original: &OriginalId) -> Effect {
        Effect::Consultation {
            original: original.clone(),
            row: self.row.id,
            effects: self.row.effects,
            request: self.request,
        }
    }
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
    /// The one open request of `closing` or `lifting`, and how many there were.
    request: Option<Request>,
    requests: u64,
    /// The hold has ended while a device move of the agent was still running.
    /// If that move loses them, the application is told.
    unsettled: bool,
}

/// Who is missing, asked once for every row of one turn.
#[derive(Default)]
struct Missing {
    remote: bool,
    agent: bool,
    consultant: bool,
    /// The agent is gone and the remote is not.
    alone: bool,
}

impl Missing {
    fn party(&self) -> bool {
        self.agent || self.consultant
    }

    fn facts(&self) -> GuardValues {
        GuardValues {
            fact_party_gone: self.party(),
            fact_parties_present: !self.party(),
            fact_anyone_gone: self.party() || self.remote,
            fact_consultant_gone: self.consultant,
            fact_consultant_present: !self.consultant,
            fact_remote_alone: self.alone,
            fact_not_remote_alone: !self.alone,
            ..GuardValues::default()
        }
    }
}

impl Consultation {
    pub(crate) fn at(&self) -> SessionConsultation {
        self.at
    }

    /// Whether this consultation still holds `connection`. An abandoned one
    /// holds nobody: only its late reservation is still to be answered.
    #[cfg(test)]
    pub(crate) fn holds(&self, connection: &ConnectionId) -> bool {
        self.holding() && self.parties().iter().any(|p| p.on(connection))
    }

    /// Whether `person` is in this consultation: talking, or on hold.
    fn involves(&self, person: &ParticipantId) -> bool {
        self.holding() && self.parties().iter().any(|p| p.participant == *person)
    }

    fn holding(&self) -> bool {
        !matches!(
            self.at,
            SessionConsultation::Public | SessionConsultation::Abandoned
        )
    }

    fn over(&self) -> bool {
        self.at == SessionConsultation::Public && !self.unsettled
    }

    fn missing(&self, session: &Session) -> Missing {
        let agent = session.gone(&self.agent);
        Missing {
            remote: session.gone(&self.remote),
            agent,
            consultant: session.gone(&self.consultant),
            alone: agent && session.reachable(&self.remote),
        }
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
        let moved = self.at != source.session_consultation;
        if moved {
            let asks = matches!(
                self.at,
                SessionConsultation::Closing | SessionConsultation::Lifting
            );
            self.requests += u64::from(asks);
            self.request = asks.then_some(Request(self.requests));
        } else if state.session_engagement != source.session_engagement {
            // The Session ends because this request failed. It fails once.
            self.request = None;
        }
        Ok(Decision {
            row,
            state,
            request: self.request.filter(|_| moved),
        })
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
            !session.gone(p)
                && session.epoch(&p.participant) == p.epoch
                && p.device.as_ref().is_none_or(|(c, generation)| {
                    session
                        .attachments
                        .get(c)
                        .is_some_and(|a| a.generation == *generation)
                })
        })
    }

    fn revoked_at_cut(
        &mut self,
        source: State,
        remote_gone: bool,
        guards: GuardValues,
    ) -> Result<Decision, Refusal> {
        let event = if remote_gone {
            Event::ConsultHandoffRevokedAtCut
        } else {
            Event::ConsultHandoffRevokedAtCutRemoteLive
        };
        self.run(source, event, guards)
    }

    fn step(&mut self, session: &Session, report: Report) -> Result<Decision, Refusal> {
        use SessionConsultation as At;
        let mine = |follower: &Option<Follower>, named: Follower| *follower == Some(named);
        let plain = State::default();
        let missing = self.missing(session);
        let party = missing.party();
        let answer = |correlated| GuardValues {
            event_custody_matches_fact_custody: correlated,
            ..missing.facts()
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
                let event = if self.at == At::Reserving {
                    Event::ConsultReserveRefused
                } else {
                    Event::ConsultReservationAbsent
                };
                self.run(plain, event, refused(true))
            }
            Report::Prepared { leg, generation } => {
                let device = leg.connection();
                let ready = session.party(&leg).filter(|p| {
                    p.participant == self.consultant.participant
                        && !session.busy.contains_key(device)
                        && session.edges_of(device).is_empty()
                });
                let guards = GuardValues {
                    event_binding_matches_fact_binding: ready
                        .as_ref()
                        .is_some_and(|p| p.device.as_ref().is_none_or(|(_, g)| *g == generation)),
                    fact_private_scope: ready.is_some() && self.unchanged(session),
                    event_now: Some(session.now),
                    fact_prepare_deadline: Some(self.deadline),
                    ..answer(true)
                };
                let done = self.run(plain, Event::ConsultPrepared, guards)?;
                if let Some(ready) = ready {
                    self.consultant.device = ready.device;
                    self.consultant.call = ready.call;
                }
                Ok(done)
            }
            Report::Applied => {
                let event = if party {
                    Event::ConsultAppliedPartyGone
                } else {
                    Event::ConsultAppliedPartiesPresent
                };
                self.run(plain, event, applied(true))
            }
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
                let event = match (missing.alone, missing.consultant) {
                    (false, false) => Event::ReturnAppliedWithAgent,
                    (false, true) => Event::ReturnAppliedWithAgentConsultantGone,
                    (true, false) => Event::ReturnAppliedRemoteAlone,
                    (true, true) => Event::ReturnAppliedRemoteAloneConsultantGone,
                };
                let done = self.run(plain, event, applied(mine))?;
                self.unsettled = !missing.alone && session.moving(&self.agent);
                Ok(done)
            }
            Report::ReturnUnknown(o) => {
                let mine = mine(&self.follower, Follower::Return(o));
                self.run(plain, Event::ReturnUnknown, answer(mine))
            }
            Report::ReturnRefused(o) => {
                let mine = mine(&self.follower, Follower::Return(o));
                let event = if party {
                    Event::ReturnRefusedPartyGone
                } else {
                    Event::ReturnRefusedPartiesPresent
                };
                self.run(plain, event, refused(mine))
            }
            Report::Handoff(commit) => self.commit(session, commit),
            Report::HandoffPublished(o) => {
                let mine = mine(&self.follower, Follower::Handoff(o));
                self.run(plain, Event::ConsultHandoffPublished, applied(mine))
            }
            Report::HandoffUnpublished(o) => {
                let mine = mine(&self.follower, Follower::Handoff(o));
                let event = if party {
                    Event::ConsultHandoffUnpublishedPartyGone
                } else {
                    Event::ConsultHandoffUnpublishedPartiesPresent
                };
                self.run(plain, event, refused(mine))
            }
            Report::HandoffRevokedAtCut(o) => {
                let source = session.moves.get(&o).map_or(plain, |m| m.flow.state());
                let guards = GuardValues {
                    event_binding_matches_fact_binding: true,
                    ..applied(mine(&self.follower, Follower::Handoff(o)))
                };
                self.revoked_at_cut(source, missing.remote, guards)
            }
            Report::Isolated(request) => {
                let mine = self.request == Some(request);
                self.run(plain, Event::ConsultCandidateIsolated, applied(mine))
            }
            Report::HoldEnded(request) => {
                let mine = self.request == Some(request);
                let event = if missing.alone {
                    Event::ConsultHoldEndedRemoteAlone
                } else {
                    Event::ConsultHoldEnded
                };
                let done = self.run(plain, event, applied(mine))?;
                self.unsettled = !missing.alone && session.moving(&self.agent);
                Ok(done)
            }
            Report::Failed {
                request,
                engagement,
            } => {
                let source = State {
                    session_engagement: engagement,
                    ..plain
                };
                let event = if self.at == At::Closing {
                    Event::ConsultCandidateIsolationFailed
                } else {
                    Event::ConsultHoldEndFailed
                };
                self.run(source, event, answer(self.request == Some(request)))
            }
        }
    }

    fn commit(&mut self, session: &Session, commit: Commit) -> Result<Decision, Refusal> {
        let named =
            commit.from == self.agent.participant && commit.to == self.consultant.participant;
        let present = !self.parties().iter().any(|p| session.gone(p));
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
            fact_private_audio_heard: commit.heard,
            ..GuardValues::default()
        };
        let source = State {
            session_engagement: commit.engagement,
            ..State::default()
        };
        let event = if commit.durable {
            Event::SessionHandoffLinkedHeard
        } else {
            Event::SessionHandoffLinkedEphemeralHeard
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
        // The Session fences every leg, including phones without a local
        // attachment. Its end owns the media. A pending invitation still
        // needs the chart's settlement, but a switch already in flight must
        // keep waiting for its own answer and there is no call to give back.
        let missing = if session.fenced_for_end() {
            if !matches!(self.at, At::Reserving | At::Preparing) {
                return Vec::new();
            }
            Missing {
                remote: true,
                agent: true,
                consultant: true,
                alone: false,
            }
        } else {
            self.missing(session)
        };
        let facts = || GuardValues {
            event_custody_matches_fact_custody: true,
            event_binding_matches_fact_binding: true,
            ..missing.facts()
        };
        let mut done = Vec::new();
        match self.at {
            At::Reserving | At::Preparing => {
                let newer = self
                    .parties()
                    .iter()
                    .map(|p| (p.epoch, session.epoch(&p.participant)))
                    .find(|(known, now)| now > known);
                let (event, guards) = match newer {
                    _ if missing.party() || missing.remote => {
                        (Event::ConsultPartyGoneBeforeSwitch, facts())
                    }
                    Some((known, now)) => (
                        Event::ConsultWithdrawn,
                        GuardValues {
                            fact_epoch: Some(known),
                            event_epoch: Some(now),
                            ..facts()
                        },
                    ),
                    None => return done,
                };
                done.extend(self.run(State::default(), event, guards));
            }
            At::Private | At::Committing | At::Restoring | At::Closing | At::Lifting => {
                if !self.remote_fenced && missing.remote {
                    let row = self.run(State::default(), Event::ConsultRemoteFenced, facts());
                    self.remote_fenced = row.is_ok();
                    done.extend(row);
                }
                if self.at == At::Private && missing.party() {
                    done.extend(self.run(State::default(), Event::ConsultPartyGone, facts()));
                }
            }
            At::Public if self.unsettled => {
                self.unsettled = !missing.alone && session.moving(&self.agent);
                if missing.alone {
                    let guards = GuardValues {
                        fact_hold_ended_here: true,
                        ..facts()
                    };
                    let event = Event::ConsultMoveSettledRemoteAlone;
                    done.extend(self.run(State::default(), event, guards));
                }
            }
            At::Publishing | At::Uncertain | At::Public | At::Abandoned => {}
        }
        done
    }
}

/// The consultations of one Session. A finished one is dropped, and kept only
/// while a device move of its agent can still leave the remote alone. The
/// journal answers a repeated command, not this list.
#[derive(Default)]
pub(crate) struct Consultations {
    live: BTreeMap<OriginalId, Consultation>,
}

impl Consultations {
    pub(crate) fn get(&self, original: &OriginalId) -> Option<&Consultation> {
        self.live.get(original)
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.live.len()
    }

    /// Decide a new consultation. The caller has already asked the journal
    /// whether this original was answered before.
    pub(crate) fn begin(
        &mut self,
        session: &Session,
        consult: Consult,
    ) -> Result<Decision, Refusal> {
        if self.live.contains_key(&consult.original) {
            return Err(Refusal::OutOfState);
        }
        let legs = [&consult.remote, &consult.agent];
        let connections = legs.map(Leg::connection);
        let [Some(remote), Some(agent)] = legs.map(|leg| session.party(leg)) else {
            return Err(Refusal::GuardRejected("privateScope"));
        };
        let consultant = Party {
            epoch: session.epoch(&consult.consultant),
            participant: consult.consultant,
            device: None,
            call: None,
            hung_up: false,
        };
        let distinct = remote.participant != agent.participant
            && remote.participant != consultant.participant
            && agent.participant != consultant.participant;
        let idle = connections.iter().all(|c| !session.busy.contains_key(*c));
        // On whatever device: somebody would hear one private talk while in
        // another, or leave the hold while they still talk privately.
        let free = [&remote, &agent, &consultant].iter().all(|person| {
            let open = |other: &Consultation| other.involves(&person.participant);
            !self.live.values().any(open)
        });
        let guards = GuardValues {
            fact_current_authority: consult.authorized,
            event_revision: Some(consult.revision),
            fact_revision: Some(session.topology_revision()),
            fact_private_scope: distinct && idle && free && session.now < consult.deadline,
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
            request: None,
            requests: 0,
            unsettled: false,
        };
        let done = new.run(State::default(), event, guards)?;
        self.live.insert(consult.original, new);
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
        let own = self.live.get_mut(original).ok_or(Refusal::OutOfState)?;
        own.follow(session);
        let reserved = matches!(report, Report::Reserved);
        let mut done = vec![own.step(session, report)?];
        if reserved && own.at == SessionConsultation::Preparing && session.now >= own.deadline {
            // The confirmation came before the timer did, but too late.
            let at = own.deadline;
            done.push(own.step(session, Report::Deadline { at })?);
        }
        done.extend(own.losses(session));
        self.forget(original);
        Ok(done)
    }

    /// A telephone call without an attachment has ended. `now` is where a
    /// finished move has put the same person instead.
    fn call_ended(&mut self, session: &Session, call: &ConnectionId, now: Option<&ConnectionId>) {
        for own in self.live.values_mut() {
            for party in [&mut own.remote, &mut own.agent, &mut own.consultant] {
                if party.call.as_ref() != Some(call) {
                    continue;
                }
                let Some(now) = now else {
                    party.hung_up = true;
                    continue;
                };
                party.device = session
                    .attachments
                    .get(now)
                    .map(|a| (now.clone(), a.generation));
                party.call = party.device.is_none().then(|| now.clone());
            }
        }
    }

    /// Somebody's connection, right or device move changed.
    pub(crate) fn changed(&mut self, session: &Session) -> Vec<(OriginalId, Decision)> {
        let mut done = Vec::new();
        for own in self.live.values_mut() {
            own.follow(session);
            let rows = own.losses(session);
            done.extend(rows.into_iter().map(|row| (own.original.clone(), row)));
        }
        self.live.retain(|_, own| !own.over());
        done
    }

    fn forget(&mut self, original: &OriginalId) {
        if self.live.get(original).is_some_and(Consultation::over) {
            self.live.remove(original);
        }
    }
}

impl Session {
    /// Decide a new consultation and hold its people. This reserves them and
    /// grants nothing. The caller has asked the journal about a repetition.
    pub fn begin_consultation(&mut self, consult: Consult) -> Result<Vec<Effect>, Refusal> {
        let (original, deadline) = (consult.original.clone(), consult.deadline);
        let mut book = self.take_consultations();
        let done = book.begin(self, consult);
        self.consultations = book;
        let done = done?;
        self.scheduled.push(DeadlineChange::Arm(
            original.clone(),
            deadline,
            TimerKind::Consultation,
        ));
        Ok(vec![done.effect(&original)])
    }

    /// Follow the private transfer already admitted and reserved by the
    /// journal owner. Only the linked-heard decision creates this follower.
    /// Reuse its proof for this exact pair, never for another operation.
    pub fn follow_consultation_transfer(
        &mut self,
        request: MoveRequest,
        consultation: &OriginalId,
        record: &OriginalId,
    ) -> Result<AdmitOutcome, MoveError> {
        let own = self
            .consultations
            .get(consultation)
            .ok_or(MoveError::NotPermitted)?;
        let MoveVariant::TransferResponsibility {
            from,
            from_connection,
            to,
            to_connection,
            ..
        } = &request.variant
        else {
            return Err(MoveError::InvalidRequest);
        };
        if request.durable
            || own.at != SessionConsultation::Committing
            || own.follower.as_ref() != Some(&Follower::Handoff(record.clone()))
            || from != &own.agent.participant
            || to != &own.consultant.participant
            || !own.agent.on(from_connection)
            || !own.consultant.on(to_connection)
            || !own.unchanged(self)
        {
            return Err(MoveError::NotPermitted);
        }
        let original = request.original.clone();
        let result = self.admit_move(request, Some((consultation, true)))?;
        if matches!(result, AdmitOutcome::Accepted(_)) {
            self.moves
                .get_mut(&original)
                .expect("just admitted")
                .linked_transfer = Some(Box::new((consultation.clone(), record.clone())));
        }
        Ok(result)
    }

    /// A physical publication was correlated and the selection row fenced
    /// the successor. Evaluate the consultation against the same pre-cut
    /// state before publishing changes to topology or roles.
    pub(super) fn revoked_transfer(
        &mut self,
        consultation: &OriginalId,
        record: OriginalId,
        source: State,
    ) -> Option<Effect> {
        let mut book = self.take_consultations();
        let result = book.live.get_mut(consultation).and_then(|own| {
            let missing = own.missing(self);
            let correlated = own.follower.as_ref() == Some(&Follower::Handoff(record));
            let guards = GuardValues {
                event_custody_matches_fact_custody: correlated,
                event_binding_matches_fact_binding: correlated,
                event_applied_witness: true,
                ..missing.facts()
            };
            own.revoked_at_cut(source, missing.remote, guards).ok()
        });
        book.forget(consultation);
        self.consultations = book;
        result.map(|decision| decision.effect(consultation))
    }

    /// One report about one consultation, from Core, the writer or a command.
    pub fn report_consultation(
        &mut self,
        original: &OriginalId,
        report: Report,
    ) -> Result<Vec<Effect>, Refusal> {
        let mut book = self.take_consultations();
        let done = book.report(self, original, report);
        self.consultations = book;
        Ok(done?.iter().map(|d| d.effect(original)).collect())
    }

    /// A telephone call has ended that this Session has no attachment for. After
    /// a finished move the same person is on `now`. Whoever is lost by this is
    /// found by `consultations_changed`.
    pub fn consultation_call_ended(&mut self, call: &ConnectionId, now: Option<&ConnectionId>) {
        let mut book = self.take_consultations();
        book.call_ended(self, call, now);
        self.consultations = book;
    }

    /// Somebody's connection, right or device move changed.
    pub fn consultations_changed(&mut self) -> Vec<Effect> {
        let mut book = self.take_consultations();
        let done = book.changed(self);
        self.consultations = book;
        done.iter().map(|(o, d)| d.effect(o)).collect()
    }

    /// Where a consultation stands now. `None` once it is over.
    pub fn consultation(&self, original: &OriginalId) -> Option<SessionConsultation> {
        self.consultations.get(original).map(Consultation::at)
    }

    /// Who is in it: the one on hold, the agent and the consultant.
    pub fn consultation_people(&self, original: &OriginalId) -> Option<[&ParticipantId; 3]> {
        let own = self.consultations.get(original)?;
        Some(own.parties().map(|p| &p.participant))
    }

    /// Whether this person is in a consultation now, talking or on hold.
    pub fn consults(&self, person: &ParticipantId) -> bool {
        self.consultations
            .live
            .values()
            .any(|own| own.involves(person))
    }

    /// Whether Core may still be asked for the switch that was decided: the
    /// confirmed record may have come too late, or for people who changed.
    pub fn consultation_may_switch(&self, original: &OriginalId) -> bool {
        self.consultations.get(original).is_some_and(|own| {
            own.at == SessionConsultation::Publishing
                && self.now < own.deadline
                && own.unchanged(self)
        })
    }

    pub(super) fn consultation_expired(&mut self, original: &OriginalId) -> Vec<Effect> {
        let Some(at) = self.consultations.get(original).map(|own| own.deadline) else {
            return Vec::new();
        };
        // A switch under way is ended by its own answer.
        self.report_consultation(original, Report::Deadline { at })
            .unwrap_or_default()
    }

    /// The book reads the Session while it runs a row, so it stands beside it.
    fn take_consultations(&mut self) -> Consultations {
        std::mem::take(&mut self.consultations)
    }

    fn party(&self, leg: &Leg) -> Option<Party> {
        let connection = leg.connection();
        let Some(a) = self.attachments.get(connection) else {
            let Leg::Call { participant, .. } = leg else {
                return None;
            };
            return Some(Party {
                participant: participant.clone(),
                epoch: self.epoch(participant),
                device: None,
                call: Some(connection.clone()),
                hung_up: false,
            });
        };
        if matches!(leg, Leg::Call { participant, .. } if *participant != a.participant) {
            return None;
        }
        let party = Party {
            participant: a.participant.clone(),
            epoch: self.epoch(&a.participant),
            device: Some((connection.clone(), a.generation)),
            call: None,
            hung_up: false,
        };
        (a.state == AttachmentState::Active && !self.gone(&party)).then_some(party)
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
    /// device can't have lost it: only the end of their call or a newer epoch
    /// ends their part.
    fn gone(&self, party: &Party) -> bool {
        // A device move keeps its person's place until its own deadline, and
        // not once nobody can tell whether it happened.
        let covered = |m: &Move| {
            matches!(
                m.flow.phase(),
                MovePhase::Reserving | MovePhase::Preparing | MovePhase::CutInFlight { .. }
            ) && self.now < m.request.deadline
        };
        if party.hung_up {
            return true;
        }
        party.device.is_some()
            && !(self.allowed(party) && (self.live(party) || self.moves_of(party).any(covered)))
    }

    /// Whether this person may still be on the call: also while nobody can
    /// tell whether their device move happened.
    fn reachable(&self, party: &Party) -> bool {
        if party.hung_up {
            return false;
        }
        party.call.is_some() || self.allowed(party) && (self.live(party) || self.moving(party))
    }

    /// A device move of this person that nothing has settled yet.
    fn moving(&self, party: &Party) -> bool {
        self.moves_of(party).any(|m| {
            matches!(
                m.flow.phase(),
                MovePhase::Reserving
                    | MovePhase::Preparing
                    | MovePhase::CutInFlight { .. }
                    | MovePhase::Uncertain { .. }
            )
        })
    }

    fn moves_of<'a>(&'a self, party: &'a Party) -> impl Iterator<Item = &'a Move> {
        self.moves.values().filter(|m| {
            matches!(&m.request.variant, MoveVariant::ReplaceAttachment { old, .. }
                if party.on(old))
        })
    }

    fn allowed(&self, party: &Party) -> bool {
        let withdrawn = self.withdrawn.get(&party.participant);
        self.permits.get(&party.participant).is_some_and(|p| {
            (p.may_send && !withdrawn.is_some_and(|w| w.0))
                || (p.may_receive && !withdrawn.is_some_and(|w| w.1))
        }) && party
            .device
            .as_ref()
            .is_some_and(|(c, _)| self.connection_authorized(c))
    }

    fn live(&self, party: &Party) -> bool {
        party.device.as_ref().is_some_and(|(c, _)| {
            !self.pending_detach.contains(c)
                && self
                    .attachments
                    .get(c)
                    .is_some_and(|a| a.state != AttachmentState::Retired)
        })
    }
}
