//! A credential withdrawal is scoped to the original replacement and its
//! exact candidate. Neither a controller loss nor a transport failure proves it.
use super::*;

impl Session {
    /// Fence only an admitted target whose exact original still owns its
    /// stay. A physical disconnect by itself does not establish revocation.
    pub fn withdraw_move_target(
        &mut self,
        original: &OriginalId,
        target: &ConnectionId,
    ) -> Vec<Effect> {
        let Some(m) = self.moves.get_mut(original) else {
            return Vec::new();
        };
        let Some(attachment) = self.attachments.get(target) else {
            return Vec::new();
        };
        let candidate = self.busy.get(target) == Some(original)
            && matches!(&attachment.state, AttachmentState::Candidate(id) if id == original);
        let published = |route_generation| {
            attachment.state == AttachmentState::Active
                && !self.busy.contains_key(target)
                && self
                    .receipts
                    .get(original)
                    .is_some_and(|r| r.state == ReceiptState::Published { route_generation })
        };
        let mut data = Witness::default();
        let binding = match *m.flow.phase() {
            MovePhase::Reserving | MovePhase::Preparing => candidate && m.plan.is_none(),
            MovePhase::CutInFlight { route_generation }
            | MovePhase::Uncertain { route_generation } => {
                data.route_generation = route_generation;
                candidate
                    && m.plan.as_ref().is_some_and(|p| {
                        p.attempt.original == *original
                            && p.attempt.route_generation == route_generation
                    })
            }
            MovePhase::Draining {
                route_generation,
                until,
            } => {
                data.route_generation = route_generation;
                data.drain_until = Some(until);
                published(route_generation)
            }
            MovePhase::Alone {
                route_generation,
                retired,
            } => {
                data.route_generation = route_generation;
                data.retired = Some(retired);
                published(route_generation)
            }
            _ => return Vec::new(),
        };
        let guards = GuardValues {
            event_custody_matches_fact_custody: m.request.original == *original,
            event_binding_matches_fact_binding: binding
                && !self.fenced.contains(target)
                && attachment.stay == m.target_stay
                && matches!(&m.request.variant, MoveVariant::ReplaceAttachment { new, .. } if new == target),
            ..GuardValues::default()
        };
        // D11, D3 and D12 replace the first three historical target
        // withdrawal rows. Only a published target still uses the original
        // event. The issued cut keeps its phase until the physical answer.
        let event = match m.flow.selection() {
            Selection::Reserving => Event::MoveReservationWithdrawn,
            Selection::Preparing => Event::MovePreparationWithdrawn,
            Selection::PublishPending | Selection::Uncertain => Event::MoveCutWithdrawalDeferred,
            Selection::Draining | Selection::Successor => Event::MoveTargetWithdrawn,
            _ => return Vec::new(),
        };
        let Ok(step) = m.flow.advance(event, guards, data) else {
            return Vec::new();
        };
        let mut effects = match step.effects {
            [Command::JournalSettleOriginal]
            | [Command::AuthorityFenceCandidate, Command::AdapterDiscardCandidate, Command::ExecutorReleaseOriginalReservation, Command::JournalSettleOriginal] => {
                self.cleanup_move(original, step)
            }
            [Command::AuthorityFenceCandidate] => Vec::new(),
            _ => unreachable!("unbound target withdrawal"),
        };
        effects.extend(self.fence_connection(target));
        effects
    }
}
