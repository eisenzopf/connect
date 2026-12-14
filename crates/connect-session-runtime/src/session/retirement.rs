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
            event_custody_matches_fact_custody: m.request.original == *original,
            event_timer_matches_fact_drain_timer: reason == RetireReason::Deadline,
            event_now: Some(self.now),
            fact_drain_deadline: Some(until),
            event_binding_matches_fact_binding: self.busy.get(m.request.variant.incumbent())
                == Some(original),
            fact_required_tracks_matches_event_ready_tracks: exact,
            event_publication_matches_fact_publication: self
                .receipts
                .get(original)
                .is_some_and(|r| r.state == ReceiptState::Published { route_generation }),
            fact_target_authorized: self.may_receive(m.request.variant.successor()),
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
            TimerKind::Preparation => self.abandon(original, Event::MovePreparationExpired),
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

    /// The exact private move lost a credential. A publication that has
    /// left the owner still requires its original physical outcome.
    pub fn revoke_preparation(&mut self, original: &OriginalId) -> Vec<Effect> {
        if !matches!(self.phase(original), Some(MovePhase::Preparing)) {
            return Vec::new();
        }
        self.revoke_move(original)
    }

    pub(super) fn revoke_move(&mut self, original: &OriginalId) -> Vec<Effect> {
        let event = if self.moves[original].flow.awaiting_reservation() {
            Event::MoveReservationWithdrawn
        } else {
            Event::MovePreparationWithdrawn
        };
        self.abandon(original, event)
    }

    pub(super) fn abandon(&mut self, original: &OriginalId, event: Event) -> Vec<Effect> {
        let Some(m) = self.moves.get_mut(original) else {
            return Vec::new();
        };
        let was_terminal = m.flow.phase().is_terminal();
        let guards = GuardValues {
            event_custody_matches_fact_custody: m.request.original == *original,
            // Only a signed, admitted operation can request its cancellation.
            fact_current_authority: self.busy.get(m.request.variant.incumbent()) == Some(original),
            event_binding_matches_fact_binding: self.busy.get(m.request.variant.successor())
                == Some(original),
            fact_no_submission: m.flow.awaiting_reservation() && m.plan.is_none(),
            event_definitely_not_applied: event == Event::MovePreparationRefused,
            event_timer_matches_fact_prepare_timer: matches!(
                event,
                Event::MovePreparationExpired | Event::MoveReservationExpired
            ),
            event_now: Some(self.now),
            fact_prepare_deadline: Some(m.request.deadline),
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
