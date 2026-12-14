//! Drain deadlines, takeover, pre-publication cancellation and terminal receipts.
use super::*;

impl Session {
    /// The successor presented media. Retires the draining receiver only if
    /// `presented` names exactly the move's required receive tracks.
    pub fn presented(&mut self, original: &OriginalId, presented: &[TrackKey]) -> Vec<Effect> {
        let Some(m) = self.moves.get(original) else {
            return Vec::new();
        };
        if m.flow.selection() != Selection::Draining {
            return Vec::new();
        }
        let required: BTreeSet<&TrackKey> = m
            .request
            .required
            .iter()
            .filter(|k| k.direction == Direction::Receive)
            .collect();
        let given: BTreeSet<&TrackKey> = presented.iter().collect();
        let exact = !required.is_empty() && given.len() == presented.len() && given == required;
        self.retire_with_tracks(original, RetireReason::Takeover, exact)
    }

    pub(super) fn retire(&mut self, original: &OriginalId, reason: RetireReason) -> Vec<Effect> {
        self.retire_with_tracks(original, reason, false)
    }

    fn retire_with_tracks(
        &mut self,
        original: &OriginalId,
        reason: RetireReason,
        exact: bool,
    ) -> Vec<Effect> {
        let Some(m) = self.moves.get(original) else {
            return Vec::new();
        };
        let MovePhase::Draining {
            route_generation,
            until,
        } = *m.flow.phase()
        else {
            return Vec::new();
        };
        let event = match reason {
            RetireReason::Takeover => Event::MovePresented,
            RetireReason::Deadline => Event::MoveDrainExpiry,
            RetireReason::Revoked => Event::MoveOldRevoked,
            RetireReason::Ended => Event::MoveSessionEnded,
            RetireReason::AtCut => return Vec::new(),
        };
        let guards = GuardValues {
            correlated: m.request.original == *original,
            drain_timer_matches: reason == RetireReason::Deadline,
            drain_expired: self.now >= until,
            current_binding: self.busy.get(m.request.variant.incumbent()) == Some(original),
            usable_tracks: exact,
            original_notice: self
                .receipts
                .get(original)
                .is_some_and(|r| r.state == ReceiptState::Published { route_generation }),
            target_authorized: self.may_receive(m.request.variant.successor()),
            ..GuardValues::default()
        };
        let m = self.moves.get_mut(original).expect("original held");
        let Ok(step) = m.flow.advance(
            event,
            guards,
            Witness {
                route_generation,
                retired: Some(reason),
                ..Witness::default()
            },
        ) else {
            return Vec::new();
        };
        assert_eq!(step.effects, &[Command::AdapterRetireOldReceiver]);
        self.scheduled.push(DeadlineChange::Disarm(
            original.clone(),
            until,
            TimerKind::Drain,
        ));
        let receiver = m.request.variant.incumbent().clone();
        let removed = self.edges_of(&receiver);
        for edge in &removed {
            self.remove_edge(edge);
        }
        let g = self.generation();
        self.set_attachment(&receiver, g, false, AttachmentState::Retired);
        self.busy.remove(&receiver);
        vec![Effect::RetireReceiver {
            original: original.clone(),
            receiver,
            reason,
            removed,
        }]
    }

    /// A typed deadline fired for this original. A timer of another kind,
    /// an early, late or repeated wakeup is a no-op.
    pub fn expire(&mut self, original: &OriginalId, timer: TimerKind, now: u64) -> Vec<Effect> {
        self.at(now);
        let Some(m) = self.moves.get(original) else {
            return Vec::new();
        };
        match timer {
            TimerKind::Preparation if m.flow.awaiting_reservation() => {
                self.abandon(original, Event::MoveReservationExpired)
            }
            TimerKind::Preparation => self.abandon(original, Event::MovePrepareDeadline),
            TimerKind::Drain => self.retire(original, RetireReason::Deadline),
        }
    }

    /// Cancel before the cut. A cut in flight or published cannot be cancelled.
    pub fn cancel(&mut self, original: &OriginalId) -> Result<Vec<Effect>, MoveError> {
        let m = self.moves.get(original).ok_or(MoveError::UnknownOriginal)?;
        if m.flow.phase() == &MovePhase::Cancelled {
            return Ok(Vec::new());
        }
        let old = m.flow.selection();
        let effects = self.abandon(original, Event::MoveCancel);
        if effects.is_empty() {
            return Err(match old {
                Selection::PublishPending | Selection::Uncertain => MoveError::NotPreparing,
                _ => MoveError::AlreadyPublished,
            });
        }
        Ok(effects)
    }

    pub(super) fn revoke_move(&mut self, original: &OriginalId) -> Vec<Effect> {
        let event = if self.moves[original].flow.awaiting_reservation() {
            Event::MoveReservationWithdrawn
        } else {
            Event::MoveTargetWithdrawn
        };
        self.abandon(original, event)
    }

    pub(super) fn abandon(&mut self, original: &OriginalId, event: Event) -> Vec<Effect> {
        let Some(m) = self.moves.get_mut(original) else {
            return Vec::new();
        };
        let was_terminal = m.flow.phase().is_terminal();
        let guards = GuardValues {
            correlated: m.request.original == *original,
            // Only a signed, admitted operation can request its cancellation.
            current_authority: self.busy.get(m.request.variant.incumbent()) == Some(original),
            current_binding: self.busy.get(m.request.variant.successor()) == Some(original),
            no_submission: m.flow.awaiting_reservation() && m.plan.is_none(),
            not_applied: event == Event::MovePrepareRefused,
            prepare_timer_matches: matches!(
                event,
                Event::MovePrepareDeadline | Event::MoveReservationExpired
            ),
            prepare_expired: self.now >= m.request.deadline,
            ..GuardValues::default()
        };
        let Ok(step) = m.flow.advance(event, guards, Witness::default()) else {
            return Vec::new();
        };
        // A refused answer to an already cancelled reservation is consumed,
        // never allowed to free the attachments of a subsequent original.
        if was_terminal {
            return Vec::new();
        }
        self.cleanup_move(original, step)
    }

    pub(super) fn cleanup_move(&mut self, original: &OriginalId, step: Step) -> Vec<Effect> {
        self.cut_waiters.remove(original);
        let m = &self.moves[original];
        self.scheduled.push(DeadlineChange::Disarm(
            original.clone(),
            m.request.deadline,
            TimerKind::Preparation,
        ));
        let state = match m.flow.phase() {
            MovePhase::Revoked => ReceiptState::Revoked,
            MovePhase::Expired => ReceiptState::Expired,
            MovePhase::Cancelled => ReceiptState::Cancelled,
            MovePhase::Refused if step.effects.is_empty() => ReceiptState::Refused("reservation"),
            MovePhase::Refused => ReceiptState::Refused("preparation"),
            _ => unreachable!("not an abandoned move"),
        };
        let incumbent = m.request.variant.incumbent().clone();
        let successor = m.request.variant.successor().clone();
        let replace = matches!(m.request.variant, MoveVariant::ReplaceAttachment { .. });
        self.busy.remove(&incumbent);
        self.busy.remove(&successor);
        if replace {
            if let Some(a) = self.attachments.get_mut(&successor) {
                if a.state == AttachmentState::Candidate(original.clone()) {
                    a.state = AttachmentState::Active;
                }
            }
        }
        self.receipts.set(original, state.clone());
        let mut effects = Vec::with_capacity(step.effects.len());
        for command in step.effects {
            match command {
                // The candidate was withdrawn above in this same turn.
                Command::AuthorityFenceCandidate => {}
                Command::AdapterDiscardCandidate => effects.push(Effect::Discard {
                    original: original.clone(),
                    candidate: successor.clone(),
                }),
                Command::ExecutorReleaseOriginalReservation => {
                    effects.push(Effect::ReleaseReservation {
                        original: original.clone(),
                    });
                    // Releasing an already accepted original also settles
                    // its result. Never finish a refused reservation.
                    if !step.effects.contains(&Command::JournalSettleOriginal) {
                        effects.push(Effect::Settle {
                            original: original.clone(),
                            state: state.clone(),
                        });
                    }
                }
                Command::JournalSettleOriginal => effects.push(Effect::Settle {
                    original: original.clone(),
                    state: state.clone(),
                }),
                _ => unreachable!("unbound abandonment effect"),
            }
        }
        effects
    }
}
