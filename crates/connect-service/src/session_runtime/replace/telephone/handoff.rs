//! Send the one issued CutPlan back to the waiting private call. If the
//! worker or receiver disappears, return the original token to its owner.
use super::{super::*, Registration};
use connect_session_runtime::{Direction, MovePhase, ReadyOutcome};
use tokio::sync::oneshot;

pub(crate) struct Issued {
    owner: crate::back_reference::BackRef<SessionRuntime>,
    slot: SlotRef,
    registration: Registration,
    pub(super) plan: CutPlan,
    pub(super) possible: bool,
    pub(super) answered: bool,
}
impl Issued {
    pub(in crate::session_runtime::replace) fn mark_attempted(
        &mut self,
        stamp: &Registration,
    ) -> bool {
        if self.answered || self.possible || stamp != &self.registration {
            return false;
        }
        self.possible = true;
        true
    }

    pub(super) fn consumed(&self, stamp: &Registration) -> Option<&CutAttempt> {
        (self.possible
            && self.answered
            && stamp == &self.registration
            && stamp.slot == self.slot
            && stamp.original == self.plan.attempt.original)
            .then_some(&self.plan.attempt)
    }

    /// Core published but supplied no usable receipt. Consume just this
    /// in-flight plan and remove the matching successor in the same turn.
    /// Never downgrade publication to an opportunity to dial again.
    pub(in crate::session_runtime::replace) fn unobserved(&mut self, stamp: &Registration) -> bool {
        if self.answered
            || !self.possible
            || stamp != &self.registration
            || stamp.slot != self.slot
            || stamp.original != self.plan.attempt.original
        {
            return false;
        }
        let Some(owner) = self.owner.upgrade() else {
            return false;
        };
        let now = owner.now();
        self.answered = owner
            .turn(self.slot, |session| {
                // Only the exact attempted token may consume a late result.
                // A detach advances its generation, and End retires every
                // attachment before waiting for the physical answer.
                // Start keeps the stricter Registration::issued gate.
                use connect_session_runtime::AttachmentState;
                if !session.owns_cut(&self.plan)
                    || !session.attachment(&stamp.candidate).is_some_and(|a| {
                        a.generation >= stamp.generation
                            && match &a.state {
                                AttachmentState::Candidate(id) => id == &stamp.original,
                                AttachmentState::Retired => session.fenced_for_end(),
                                _ => false,
                            }
                    })
                {
                    return (false, vec![]);
                }
                let Ok(mut effects) =
                    session.complete_cut(&self.plan.attempt, CutOutcome::Published, now)
                else {
                    return (false, vec![]);
                };
                if session.attachment(&stamp.candidate).is_some_and(|a| {
                    matches!(a.state, connect_session_runtime::AttachmentState::Active)
                }) {
                    effects.extend(session.detach(&stamp.candidate));
                }
                (true, effects)
            })
            .unwrap_or(false);
        self.answered
    }
}
impl Drop for Issued {
    fn drop(&mut self) {
        if self.answered {
            return;
        }
        let Some(owner) = self.owner.upgrade() else {
            return;
        };
        let token = &self.plan.attempt;
        if self.possible {
            let _ = owner.complete_cut(self.slot, token, CutOutcome::Uncertain);
            return;
        }
        // No physical publication was attempted. Clear the exact token
        // and reject its now-abandoned preparation in the same turn.
        let now = owner.now();
        let _ = owner.turn(self.slot, |session| {
            let Ok(mut effects) = session.complete_cut(token, CutOutcome::Unpublished, now) else {
                return ((), vec![]);
            };
            effects.extend(session.prepare_refused(&token.original));
            ((), effects)
        });
    }
}
fn duplex(tracks: &[TrackKey]) -> bool {
    tracks.len() == 2
        && [Direction::Send, Direction::Receive]
            .into_iter()
            .all(|direction| {
                tracks
                    .iter()
                    .any(|t| t.track.as_str() == "audio" && t.direction == direction)
            })
}

impl<S: DurableSink, M: ReplaceMedia> Replacer<S, M> {
    /// Arm before reporting readiness. The last track can cause synchronous
    /// dispatch, including when the replacement has already been cancelled.
    pub(crate) fn telephone_ready(
        &self,
        stamp: &Registration,
    ) -> Option<oneshot::Receiver<Issued>> {
        let (tx, rx) = oneshot::channel();
        let tracks = self
            .owner
            .read(stamp.slot, |session| {
                let candidate = stamp.issued(session)?;
                if !matches!(session.phase(&stamp.original), Some(MovePhase::Preparing)) {
                    return None;
                }
                let mut index = self.carriers.lock();
                let entry = index.get_mut(&stamp.original)?;
                if !stamp.matches(entry)
                    || entry.participant != candidate.participant
                    || !entry.prepared
                    || entry.cancel_requested
                    || !duplex(&entry.required)
                {
                    return None;
                }
                let call = entry.telephone.as_mut()?;
                if call.running.as_ref() != Some(stamp)
                    || call.stop.is_cancelled()
                    || call.armed
                    || call.physical.is_some()
                    || !call.dial_confirmed()
                {
                    return None;
                }
                call.delivery = Some(tx);
                call.armed = true;
                Some(entry.required.clone())
            })
            .ok()??;
        for (index, track) in tracks.iter().enumerate() {
            let reported = self
                .owner
                .observe_ready(stamp.slot, &stamp.original, track, stamp.generation)
                .ok()?;
            if !matches!(
                (index, reported),
                (0, ReadyOutcome::Satisfied { remaining: 1 }) | (1, ReadyOutcome::AllReady)
            ) {
                return None;
            }
        }
        Some(rx)
    }

    /// False means another adapter owns this operation. A stale SIP
    /// delivery must never fall through and reject the current cut.
    pub(crate) fn deliver_telephone(&self, slot: SlotRef, plan: &CutPlan) -> bool {
        let original = &plan.attempt.original;
        let claimed = self.owner.read(slot, |session| {
            let mut index = self.carriers.lock();
            let entry = index.get_mut(original)?;
            let call = entry.telephone.as_mut()?;
            if entry.slot != slot
                || !entry.prepared
                || !session.owns_cut(plan)
                || call
                    .running
                    .as_ref()
                    .and_then(|stamp| stamp.issued(session))
                    .is_none()
            {
                return Some(None);
            }
            let registration = call.running.as_ref()?;
            Some(
                call.delivery
                    .take()
                    .map(|sender| (sender, registration.clone())),
            )
        });
        let Ok(Some(delivery)) = claimed else {
            return false;
        };
        if let Some((sender, registration)) = delivery {
            // Drop on send failure returns the exact token outside both locks.
            let _ = sender.send(Issued {
                owner: Arc::downgrade(&self.owner).into(),
                registration,
                slot,
                plan: plan.clone(),
                possible: false,
                answered: false,
            });
        }
        true
    }
}
