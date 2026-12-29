//! Scoped permission changes and Session termination.
use super::*;

impl Session {
    /// A policy owner withdrew a permission from `participant` and published
    /// `epoch`. Only that participant's routes and moves are affected.
    /// Revocation before the cut denies activation; a cut in flight is
    /// withdrawn in the turn that learns it published; a stale (older or equal)
    /// epoch changes nothing.
    pub fn withdraw(
        &mut self,
        participant: &ParticipantId,
        withdrawal: Withdrawal,
        epoch: u64,
    ) -> Vec<Effect> {
        if epoch <= self.epoch(participant) {
            return Vec::new();
        }
        {
            // Fail closed: the permission gate keeps this direction shut
            // until membership publishes a new epoch for the participant.
            let w = self.withdrawn.entry(participant.clone()).or_default();
            w.0 |= withdrawal.send();
            w.1 |= withdrawal.receive();
        }
        self.withdraw_inner(participant, withdrawal, epoch)
    }

    pub(super) fn withdraw_inner(
        &mut self,
        participant: &ParticipantId,
        withdrawal: Withdrawal,
        epoch: u64,
    ) -> Vec<Effect> {
        // A public policy event must already have passed the strict epoch
        // check. A local permit loss must also fence at a saturated epoch.
        debug_assert!(epoch > self.epoch(participant) || epoch == u64::MAX);
        let mut effects = Vec::new();
        let involved: Vec<OriginalId> = self
            .moves
            .iter()
            .filter(|(_, m)| !m.flow.phase().is_terminal())
            .filter(|(_, m)| m.expected.epochs.iter().any(|(p, _)| p == participant))
            .map(|(o, _)| o.clone())
            .collect();
        self.epochs.insert(participant.clone(), epoch);
        if withdrawal == Withdrawal::All {
            self.forget_appearance(participant);
        }
        for original in involved {
            let phase = self.moves[&original].flow.phase().clone();
            match phase {
                MovePhase::Reserving | MovePhase::Preparing => {
                    effects.extend(self.revoke_move(&original));
                }
                MovePhase::CutInFlight { .. } | MovePhase::Uncertain { .. } => {
                    let m = self.moves.get_mut(&original).expect("present");
                    let Some(plan) = &m.plan else { continue };
                    let guards = GuardValues {
                        event_custody_matches_fact_custody: m.request.original == original,
                        event_binding_matches_fact_binding: plan.attempt.original == original,
                        ..GuardValues::default()
                    };
                    let data = Witness {
                        route_generation: plan.attempt.route_generation,
                        ..Witness::default()
                    };
                    let Ok(step) = m
                        .flow
                        .advance(Event::MoveCutWithdrawalDeferred, guards, data)
                    else {
                        continue;
                    };
                    assert_eq!(step.effects, &[Command::AuthorityFenceCandidate]);
                    m.deferred.push((participant.clone(), withdrawal, epoch));
                    if withdrawal.send() {
                        let gated: Vec<ConnectionId> =
                            [m.request.variant.incumbent(), m.request.variant.successor()]
                                .into_iter()
                                .filter(|c| {
                                    self.attachments
                                        .get(*c)
                                        .is_some_and(|a| &a.participant == participant && a.sends)
                                })
                                .cloned()
                                .collect();
                        for c in &gated {
                            if let Some(a) = self.attachments.get_mut(c) {
                                a.sends = false;
                            }
                        }
                        for c in &gated {
                            self.retire_blocked_witnesses(c);
                        }
                        if !gated.is_empty() {
                            effects.push(Effect::FenceSenders { senders: gated });
                        }
                    }
                    if withdrawal.receive() {
                        // The participant stops receiving in this turn: its
                        // cut connections drop out of the published
                        // receivers (`receivers` reads the gate) and lose
                        // the routes into them now.
                        let m = &self.moves[&original];
                        let cut: Vec<ConnectionId> =
                            [m.request.variant.incumbent(), m.request.variant.successor()]
                                .into_iter()
                                .filter(|c| {
                                    self.attachments
                                        .get(*c)
                                        .is_some_and(|a| &a.participant == participant)
                                })
                                .cloned()
                                .collect();
                        for c in &cut {
                            effects.extend(self.fence_receive_in_cut(c));
                        }
                    }
                }
                MovePhase::Draining { .. } => {
                    let receiver_owner = self
                        .attachments
                        .get(self.moves[&original].request.variant.incumbent())
                        .map(|a| &a.participant);
                    if withdrawal.receive() && receiver_owner == Some(participant) {
                        effects.extend(self.retire(&original, RetireReason::Revoked));
                    }
                }
                _ => {}
            }
        }
        effects.extend(self.fence_participant(participant, withdrawal, None));
        effects
    }

    pub(super) fn fence_participant(
        &mut self,
        participant: &ParticipantId,
        withdrawal: Withdrawal,
        published_sender: Option<&ConnectionId>,
    ) -> Vec<Effect> {
        let connections: Vec<ConnectionId> = self
            .attachments
            .iter()
            .filter(|(c, a)| {
                &a.participant == participant
                    && a.state != AttachmentState::Retired
                    && !self.cut_in_flight(c)
            })
            .map(|(c, _)| c.clone())
            .collect();
        let mut removed = Vec::new();
        let mut senders = Vec::new();
        for c in &connections {
            for edge in self.edges_of(c) {
                let drop = (withdrawal.send() && &edge.source == c)
                    || (withdrawal.receive() && &edge.receiver == c);
                if drop && self.remove_edge(&edge) {
                    removed.push(edge);
                }
            }
            if withdrawal.send() {
                let g = self.generation();
                if let Some(a) = self.attachments.get_mut(c) {
                    // An in-flight withdrawal already closed the logical
                    // gate. The adapter also needs the new physical generation.
                    if a.sends || published_sender == Some(c) {
                        senders.push(c.clone());
                    }
                    a.sends = false;
                    a.generation = g;
                    if withdrawal.receive() {
                        a.stay = g;
                    }
                }
            }
        }
        if removed.is_empty() && senders.is_empty() {
            return Vec::new();
        }
        self.route_generation += 1;
        let route_generation = self.route_generation;
        let mut touched: BTreeSet<ConnectionId> = BTreeSet::new();
        for e in &removed {
            touched.insert(e.source.clone());
            touched.insert(e.receiver.clone());
        }
        vec![
            Effect::FenceRoutes {
                route_generation,
                removed,
                senders,
            },
            Effect::Hint {
                route_generation,
                participants: self.participants_of(&touched),
            },
        ]
    }

    /// An explicit end also holds the directory slot through the terminal
    /// journal commit. Late admissions cannot open a successor in this gap.
    pub fn can_release(&self) -> bool {
        !self.interrupted_end && self.terminal_commit.is_none() && self.physically_released()
    }

    /// The adapter has returned from these handoff cuts and cannot say what it
    /// published. Only the end of the whole Session settles them, so they do
    /// not keep that end waiting. A cut that is still in flight does.
    pub(crate) fn release_uncertain_handoffs(&mut self) {
        let moves = &self.moves;
        self.publishing.retain(|original| {
            !moves.get(original).is_some_and(|m| {
                matches!(m.flow.phase(), MovePhase::Uncertain { .. })
                    && matches!(
                        m.request.variant,
                        MoveVariant::TransferResponsibility { .. }
                    )
            })
        });
    }

    /// A crash between issue and receipt is not a join. The recovered
    /// roster is historical, and no route effects may escape this turn.
    pub(crate) fn hold_interrupted_end(&mut self) {
        self.interrupted_end = true;
        drop(self.end());
    }

    pub fn fenced_for_end(&self) -> bool {
        self.ended
    }

    pub fn awaiting_terminal_commit(&self) -> bool {
        self.terminal_commit.is_some() && self.physically_released()
    }

    fn physically_released(&self) -> bool {
        self.ended
            && self.publishing.is_empty()
            // A ready or negotiating device still owns its release ticket.
            // The book decrements this counter only for the exact attempt.
            && self.offers.as_ref().is_none_or(|book| book.stats().bound_attempts == 0)
    }

    /// End the Session: fence every route at once, then report cleanup work.
    /// Access stops in this turn; teardown confirmation is the caller's.
    pub fn end(&mut self) -> Vec<Effect> {
        if self.ended {
            return Vec::new();
        }
        self.ended = true;
        self.appearances = Default::default();
        self.cut_waiters.clear();
        let mut effects = Vec::new();
        let originals: Vec<OriginalId> = self.moves.keys().cloned().collect();
        for original in originals {
            match self.moves[&original].flow.phase() {
                MovePhase::Reserving | MovePhase::Preparing => {
                    effects.extend(self.abandon(&original, Event::MoveSessionEnded))
                }
                MovePhase::Draining { .. } => {
                    effects.extend(self.retire(&original, RetireReason::Ended))
                }
                _ => {}
            }
        }
        let removed: Vec<Edge> = self.edges.keys().cloned().collect();
        for edge in &removed {
            self.remove_edge(edge);
        }
        let senders: Vec<ConnectionId> = self
            .attachments
            .iter()
            .filter(|(_, a)| a.sends)
            .map(|(c, _)| c.clone())
            .collect();
        for a in self.attachments.values_mut() {
            a.sends = false;
            a.state = AttachmentState::Retired;
        }
        self.route_generation += 1;
        effects.push(Effect::FenceRoutes {
            route_generation: self.route_generation,
            removed,
            senders,
        });
        effects
    }
}
