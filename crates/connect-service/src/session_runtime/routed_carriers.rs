//! One owner, two carrier sets during the transition (boundary entry 2):
//! every effect or cut that names an original the replace path admitted goes
//! to [`ReplaceCarriers`]; everything else (shadow handoff, route views) keeps
//! the observation-only [`ShadowCarriers`]. Fences name no original: they go
//! to both, because a revoked credential must fence a runtime-owned replace
//! as well as the shadow views.
use super::durable_sink::DurableSink;
use super::replace::{ReplaceCarriers, ReplaceMedia};
use super::{Carriers, DurableOutcome, ShadowCarriers};
use crate::canonical_consultation::live::{Decided, LiveConsultations};
use connect_session_runtime::{CutPlan, Effect, OriginalId, SlotRef};
use std::sync::Arc;

/// The original an effect names, if any.
pub(crate) fn original_of(effect: &Effect) -> Option<&OriginalId> {
    match effect {
        Effect::RecordIntent { original, .. }
        | Effect::Prepare { original, .. }
        | Effect::Runnable { original }
        | Effect::Schedule { original, .. }
        | Effect::ReleaseReservation { original }
        | Effect::Settle { original, .. }
        | Effect::Discard { original, .. }
        | Effect::ArmDrain { original, .. }
        | Effect::RetireReceiver { original, .. } => Some(original),
        Effect::Reconcile { attempt } => Some(&attempt.original),
        // The Session's own consultation, which no move carrier owns.
        Effect::Consultation { .. } => None,
        Effect::FenceSenders { .. } | Effect::FenceRoutes { .. } | Effect::Hint { .. } => None,
    }
}

pub(crate) struct RoutedCarriers<S: DurableSink, M: ReplaceMedia> {
    pub(crate) replace: Arc<ReplaceCarriers<S, M>>,
    pub(crate) shadow: Arc<ShadowCarriers>,
    pub(crate) consultations: LiveConsultations,
}

impl<S: DurableSink, M: ReplaceMedia> RoutedCarriers<S, M> {
    fn routed(&self, effect: &Effect) -> Option<bool> {
        original_of(effect).map(|original| self.replace.owns(original))
    }
}

impl<S: DurableSink, M: ReplaceMedia> Carriers for RoutedCarriers<S, M> {
    fn resume_finish(&self, original: OriginalId, accepted: super::durable_sink::AcceptedRef) {
        Carriers::resume_finish(self.replace.as_ref(), original, accepted);
    }

    fn progress(&self) -> Option<Arc<connect_durable::WriteProgress>> {
        self.replace.progress()
    }

    fn media(&self, slot: SlotRef, effect: Effect) {
        if let Effect::Consultation {
            original,
            row,
            effects,
            request,
        } = &effect
        {
            return self.consultations.carry(Decided {
                slot,
                original,
                row,
                effects,
                request: *request,
            });
        }
        match self.routed(&effect) {
            Some(true) => self.replace.media(slot, effect),
            Some(false) => self.shadow.media(slot, effect),
            None => {
                self.shadow.media(slot, effect.clone());
                self.replace.media(slot, effect);
            }
        }
    }

    fn cut(&self, slot: SlotRef, plan: CutPlan) {
        if self.replace.owns(&plan.attempt.original) {
            self.replace.cut(slot, plan);
        } else {
            self.shadow.cut(slot, plan);
        }
    }

    fn durable(
        &self,
        slot: SlotRef,
        effect: &Effect,
        ticket: &mut Option<super::terminal::Ticket>,
    ) -> DurableOutcome {
        match self.routed(effect) {
            Some(true) => self.replace.durable(slot, effect, ticket),
            _ => self.shadow.durable(slot, effect, ticket),
        }
    }

    fn notice(&self, slot: SlotRef, effect: Effect) {
        match self.routed(&effect) {
            Some(true) => self.replace.notice(slot, effect),
            Some(false) => self.shadow.notice(slot, effect),
            None => {
                self.shadow.notice(slot, effect.clone());
                self.replace.notice(slot, effect);
            }
        }
    }
}
