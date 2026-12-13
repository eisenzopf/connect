//! The media path as the owner's carriers call it.
#[cfg(doc)]
use crate::replace::effect::MediaReports;
use crate::replace::effect::{MediaEffect, OwnerEvent};
use crate::replace::live::ReplaceLive;
use connect_session_runtime::{CutPlan, Effect, SlotRef};

/// Media and notification work carried by the rvoip adapter, as
/// `RvoipReplaceMedia` implements it. Every method enqueues and returns the
/// effects known at once; later ones go through [`MediaReports`]. A refusal
/// is reported as no effect plus the owner's own deadline, never a retry.
pub trait ReplaceMedia: Send + Sync + 'static {
    /// Prepare, discard, drain, retire and fence effects.
    fn media(&self, slot: SlotRef, effect: Effect, live: &ReplaceLive) -> Vec<MediaEffect>;
    /// Send the signed takeover and apply this exact plan; the physical
    /// result arrives through [`MediaReports`] and `Replacer::complete_cut`.
    fn cut(&self, slot: SlotRef, plan: CutPlan, live: &ReplaceLive) -> Vec<MediaEffect>;
    fn notice(&self, slot: SlotRef, effect: Effect, live: &ReplaceLive) -> Vec<MediaEffect>;
    /// React to an owner event (readiness, role, cut result, target lost).
    /// The only way a path learns of these: there is no polling.
    fn event(&self, slot: SlotRef, event: OwnerEvent, live: &ReplaceLive) -> Vec<MediaEffect>;
    /// The owner settled the replace (cancelled, expired, revoked, ...).
    /// `None`: the owner's finish is written as decided. `Some(effects)`:
    /// this path writes the finish itself, among `effects` or later, because
    /// something it began must end first (a telephone leg tears its dialed
    /// call down, then finishes). The default leaves every finish to the
    /// owner.
    fn settle(
        &self,
        _slot: SlotRef,
        _state: &connect_session_runtime::ReceiptState,
        _live: &ReplaceLive,
    ) -> Option<Vec<MediaEffect>> {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::replace::effect::OwnerEvents;
    use connect_session_runtime::{CutOutcome, CutPlan, Effect, SlotRef};
    use std::sync::Mutex;

    /// A path that reacts to the cut result only when it arrives.
    struct Waits;
    impl ReplaceMedia for Waits {
        fn media(&self, _: SlotRef, _: Effect, _: &ReplaceLive) -> Vec<MediaEffect> {
            Vec::new()
        }
        fn cut(&self, _: SlotRef, _: CutPlan, _: &ReplaceLive) -> Vec<MediaEffect> {
            Vec::new()
        }
        fn notice(&self, _: SlotRef, _: Effect, _: &ReplaceLive) -> Vec<MediaEffect> {
            Vec::new()
        }
        fn event(&self, _: SlotRef, event: OwnerEvent, _: &ReplaceLive) -> Vec<MediaEffect> {
            match event {
                OwnerEvent::CutResult {
                    original,
                    outcome: CutOutcome::Unpublished,
                    ..
                } => vec![MediaEffect::CommitNotSubmitted { original }],
                OwnerEvent::TargetLost { original, .. } => {
                    vec![MediaEffect::StartUncertain { original }]
                }
                _ => Vec::new(),
            }
        }
    }

    /// The adapter side: events are queued as delivered, never polled for.
    #[derive(Default)]
    struct Queue(Mutex<Vec<OwnerEvent>>);
    impl OwnerEvents for Queue {
        fn deliver(&self, _: SlotRef, event: OwnerEvent) {
            self.0.lock().unwrap_or_else(|p| p.into_inner()).push(event);
        }
    }

    #[test]
    fn a_path_learns_the_cut_result_and_target_loss_only_from_events() {
        let queue = Queue::default();
        let runtime = connect_session_runtime::Runtime::new(1, 8);
        let slot = runtime
            .open(connect_session_runtime::SessionKey {
                tenant: connect_session_runtime::TenantId::new("t1").expect("tenant"),
                session: connect_session_runtime::SessionId::new("s1").expect("session"),
            })
            .expect("slot");
        queue.deliver(
            slot,
            OwnerEvent::CutResult {
                original: "op-1".into(),
                route_generation: 2,
                outcome: CutOutcome::Unpublished,
            },
        );
        queue.deliver(
            slot,
            OwnerEvent::TargetLost {
                original: "op-1".into(),
                connection: "phone".into(),
            },
        );
        let live = ReplaceLive::default();
        let effects: Vec<MediaEffect> = queue
            .0
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .drain(..)
            .flat_map(|event| Waits.event(slot, event, &live))
            .collect();
        assert_eq!(
            effects,
            vec![
                MediaEffect::CommitNotSubmitted {
                    original: "op-1".into()
                },
                MediaEffect::StartUncertain {
                    original: "op-1".into()
                },
            ]
        );
    }
}
