//! Hand the owner's exact preparation to Core without holding either the
//! Session shard or the index of accepted originals across external work.
use super::*;
use crate::session_runtime::replace_wiring::ServiceReplacer;

impl ServiceReplacer {
    pub(crate) fn native_plan(
        &self,
        record: &str,
    ) -> Option<Arc<crate::canonical_media::owner_move::NativeMove>> {
        let live = self.carriers.lock();
        let (_, entry) = live.target(record)?;
        if !entry.prepared {
            return None;
        }
        entry.scope.native.clone()
    }
}

#[derive(Default)]
pub(crate) struct ServiceMedia(OnceLock<Weak<ServiceReplacer>>);

impl ServiceMedia {
    pub(crate) fn install(&self, owner: &Arc<ServiceReplacer>) {
        assert!(self.0.set(Arc::downgrade(owner)).is_ok());
    }

    fn replacer(&self) -> Option<Arc<ServiceReplacer>> {
        self.0.get()?.upgrade()
    }

    fn refuse(owner: &ServiceReplacer, slot: SlotRef, original: &OriginalId) {
        let _ = owner
            .owner
            .turn(slot, |s| ((), s.prepare_refused(original)));
    }

    fn prepare(
        &self,
        slot: SlotRef,
        original: OriginalId,
        candidate: ConnectionId,
        generation: u64,
        live: &ReplaceLive,
    ) {
        let Some(owner) = self.replacer() else { return };
        let request = {
            let index = owner.carriers.lock();
            index.get(&original).and_then(|entry| {
                let membership = live.membership.as_ref()?;
                let plan = entry.scope.native.as_ref()?;
                if entry.slot != slot
                    || entry.new != candidate
                    || entry.prepared
                    || entry.cancel_requested
                    || entry.finished.is_some()
                    || entry.replayed.is_some()
                    || plan.original != original
                    || plan.slot != slot
                    || !membership.present
                    || !membership.current
                    || membership.membership_epoch != plan.source.origin.membership_epoch()
                {
                    return None;
                }
                Some((
                    plan.clone(),
                    entry.accepted.as_ref()?.clone(),
                    membership.role.clone(),
                ))
            })
        };
        let Some((plan, record, role)) = request else {
            return Self::refuse(&owner, slot, &original);
        };
        let runtime = owner.carriers.runtime.clone();
        runtime.spawn_blocking(move || {
            let viable = || {
                owner.owner.read(slot, |s| {
                    matches!(
                        s.phase(&original),
                        Some(connect_session_runtime::MovePhase::Preparing)
                    ) && s
                        .attachment(&candidate)
                        .is_some_and(|a| a.generation == generation)
                }) == Ok(true)
            };
            if viable() && plan.reserve(&record.record_id, &role).is_ok() && viable() {
                let mut index = owner.carriers.lock();
                if let Some(entry) = index.get_mut(&original).filter(|entry| {
                    entry.slot == slot
                        && entry.accepted.as_ref() == Some(&record)
                        && entry
                            .scope
                            .native
                            .as_ref()
                            .is_some_and(|p| Arc::ptr_eq(p, &plan))
                        && !entry.cancel_requested
                        && entry.finished.is_none()
                        && !plan.cancel.is_cancelled()
                }) {
                    entry.revision += 1;
                    entry.prepared = true;
                    return;
                }
            }
            plan.discard();
            Self::refuse(&owner, slot, &original);
        });
    }
}

impl ReplaceMedia for ServiceMedia {
    fn media(&self, slot: SlotRef, effect: Effect, live: &ReplaceLive) -> Vec<MediaEffect> {
        match effect {
            Effect::Prepare {
                original,
                candidate,
                generation,
                ..
            } => self.prepare(slot, original, candidate, generation, live),
            Effect::Discard {
                original,
                candidate,
            } => {
                let plan = self.replacer().and_then(|owner| {
                    owner
                        .carriers
                        .lock()
                        .get(&original)
                        .filter(|entry| entry.slot == slot && entry.new == candidate)
                        .and_then(|entry| entry.scope.native.clone())
                });
                if let Some(plan) = plan {
                    plan.discard();
                }
            }
            _ => {}
        }
        Vec::new()
    }

    fn cut(&self, slot: SlotRef, plan: CutPlan, _: &ReplaceLive) -> Vec<MediaEffect> {
        // No physical publication can be reported without a confirmed takeover.
        if let Some(owner) = self.replacer() {
            owner.complete_cut(slot, &plan.attempt, CutOutcome::Unpublished);
        }
        Vec::new()
    }
    fn notice(&self, _: SlotRef, _: Effect, _: &ReplaceLive) -> Vec<MediaEffect> {
        Vec::new()
    }
    fn event(&self, _: SlotRef, _: OwnerEvent, _: &ReplaceLive) -> Vec<MediaEffect> {
        Vec::new()
    }
}
