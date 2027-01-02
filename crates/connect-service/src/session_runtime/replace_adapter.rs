//! Hand the owner's exact preparation to Core without holding either the
//! Session shard or the index of accepted originals across external work.
use super::*;
#[path = "replace_setup.rs"]
mod setup;
use crate::session_runtime::replace_wiring::ServiceReplacer;
use connect_durable::movement_ledger::{Step, Ticket};

impl ServiceReplacer {
    pub(crate) async fn begin_native(
        self: &Arc<Self>,
        plan: &Arc<crate::canonical_media::owner_move::NativeMove>,
        stamp: &CutAttempt,
    ) -> Option<(AcceptedRef, ExternalAttempt)> {
        let (accepted, credential, fresh) = {
            let live = self.carriers.lock();
            let entry = live.get(&stamp.original)?;
            if entry.slot != plan.slot
                || !entry.prepared
                || entry.finished.is_some()
                || entry.replayed.is_some()
                || !Arc::ptr_eq(entry.scope.native.as_ref()?, plan)
            {
                return None;
            }
            (
                entry.accepted.clone()?,
                entry.credential.clone(),
                entry.fresh_at_switch,
            )
        };
        let attempt = ExternalAttempt::takeover(stamp);
        let sink = self.carriers.sink.clone();
        let authority = self.carriers.fresh.clone();
        let current = plan.clone();
        self.carriers
            .runtime
            .spawn_blocking(move || {
                if fresh && !authority.still_authorized(&credential) {
                    tracing::warn!(stage = "fresh-authority", "Replacement cut refused");
                    return None;
                }
                if current.current().is_err() {
                    tracing::warn!(stage = "live-grants", "Replacement cut refused");
                    return None;
                }
                if sink.begin_external(&accepted, &attempt).is_err() {
                    tracing::warn!(stage = "durable-begin", "Replacement cut refused");
                    return None;
                }
                sink.announce_replacement(
                    &accepted,
                    connect_protocol::transitions::OperationState::Committing,
                );
                Some((accepted, attempt))
            })
            .await
            .ok()
            .flatten()
    }

    /// The destination already belongs to this original before its
    /// reservation reply supplies a public record ID.
    pub(crate) fn holds_native_binding(
        &self,
        plan: &Arc<crate::canonical_media::owner_move::NativeMove>,
    ) -> bool {
        self.carriers
            .lock()
            .get(&plan.original)
            .is_some_and(|entry| {
                entry.slot == plan.slot
                    && entry.new.as_str() == plan.candidate.as_str()
                    && entry.accept_refused.is_none()
                    && entry.replayed.is_none()
                    && !entry.cancel_requested
                    && entry
                        .scope
                        .native
                        .as_ref()
                        .is_some_and(|current| Arc::ptr_eq(current, plan))
            })
    }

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

    /// The same plan for a status answer only. It grants nothing and, unlike
    /// `native_plan`, stays readable while the result is being saved.
    pub(crate) fn reported_plan(
        &self,
        record: &str,
    ) -> Option<Arc<crate::canonical_media::owner_move::NativeMove>> {
        self.carriers.lock().reported(record)?.scope.native.clone()
    }

    /// No receipt changes for private decoder progress. Wake only the
    /// readers of the same admitted attempt, after its fact is visible.
    pub(crate) fn announce_video_progress(
        &self,
        plan: &crate::canonical_media::owner_move::NativeMove,
        stage: &'static str,
    ) {
        let Some(handle) = plan.prepared.get() else {
            return;
        };
        let accepted = {
            let live = self.carriers.lock();
            let Some((original, entry)) = live.target(&handle.intent().operation_id) else {
                return;
            };
            if original != &plan.original
                || entry.slot != plan.slot
                || !entry.prepared
                || !entry
                    .scope
                    .native
                    .as_ref()
                    .is_some_and(|p| std::ptr::eq(p.as_ref(), plan))
                || plan.cancel.is_cancelled()
                || handle.cancellation().is_cancelled()
                || handle.is_committed()
            {
                return;
            }
            entry.accepted.clone()
        };
        if let Some(accepted) = accepted {
            tracing::debug!(target: "connect_service::session_runtime::replacement",
                stage, "Replacement video progress");
            self.carriers.sink.announce_replacement(
                &accepted,
                connect_protocol::transitions::OperationState::Preparing,
            );
        }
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

    fn refuse(
        owner: &ServiceReplacer,
        slot: SlotRef,
        original: &OriginalId,
        candidate: &ConnectionId,
        generation: u64,
    ) {
        let _ = owner.owner.turn(slot, |s| {
            if s.attachment(candidate)
                .is_some_and(|a| a.generation == generation)
            {
                ((), s.prepare_refused(original))
            } else {
                ((), Vec::new())
            }
        });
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
        let telephone = owner
            .carriers
            .lock()
            .get(&original)
            .is_some_and(|entry| entry.scope.telephone.is_some());
        if telephone {
            if let Some(call) =
                super::telephone::Call::register(owner, slot, &original, &candidate, generation)
            {
                call.launch();
            }
            return;
        }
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
            return Self::refuse(&owner, slot, &original, &candidate, generation);
        };
        let runtime = owner.carriers.runtime.clone();
        let asynchronous = plan.native_setup() || plan.provisional.is_some();
        let pending = {
            let plan = plan.clone();
            let owner = owner.clone();
            let record = record.clone();
            async move {
                let ticket = if plan.native_setup() {
                    plan.bind_setup(&record)?;
                    plan.check_setup_generation(generation)?;
                    let setup =
                        plan.setup_request(Step::Prepare, &record.record_id, generation, None)?;
                    let ticket = owner
                        .begin_native_setup(&plan, &record.record_id, setup)
                        .await?;
                    plan.check_setup_generation(generation)?;
                    Some(ticket)
                } else {
                    None
                };
                if plan.provisional.is_some() {
                    plan.retire_candidate(&record).await?;
                }
                Ok::<_, connect_protocol::Error>(ticket)
            }
        };
        let reserve = move |joined: connect_protocol::Result<Option<Ticket>>| {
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
            let prepared = joined.and_then(|ticket| {
                let observed = owner
                    .carriers
                    .runtime
                    .block_on(plan.observe_participants())
                    .and_then(|revision| {
                        viable()
                            .then_some(revision)
                            .ok_or_else(connect_protocol::Error::forbidden)
                    });
                let revision = match (observed, ticket.as_ref()) {
                    (Ok(revision), _) => revision,
                    // Core was asked for nothing yet. Say so, or the move
                    // would end as one whose result nobody knows.
                    (Err(error), Some(_)) => {
                        owner.abandon_native_setup(ticket.expect("a begun setup"))?;
                        return Err(error);
                    }
                    (Err(error), None) => return Err(error),
                };
                plan.reserve(&record.record_id, &role, revision)?;
                if let Some(ticket) = ticket {
                    owner.record_native_setup(ticket)?;
                    plan.check_setup_generation(generation)?;
                }
                Ok(())
            });
            if prepared.is_ok() && viable() {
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
                    drop(index);
                    owner.carriers.sink.announce_replacement(
                        &record,
                        connect_protocol::transitions::OperationState::Preparing,
                    );
                    plan.authority_prepared();
                    return;
                }
            }
            plan.discard();
            // A refused stale worker must not fail its successor by name.
            let still_owned = owner.carriers.lock().get(&original).is_some_and(|entry| {
                entry.slot == slot
                    && entry.accepted.as_ref() == Some(&record)
                    && entry
                        .scope
                        .native
                        .as_ref()
                        .is_some_and(|p| Arc::ptr_eq(p, &plan))
            });
            if still_owned {
                Self::refuse(&owner, slot, &original, &candidate, generation);
            }
        };
        if asynchronous {
            runtime.spawn(async move {
                let joined = pending.await;
                tokio::task::spawn_blocking(move || reserve(joined));
            });
        } else {
            runtime.spawn_blocking(move || reserve(Ok(None)));
        }
    }
}

impl ReplaceMedia for ServiceMedia {
    fn media(&self, slot: SlotRef, effect: Effect, live: &ReplaceLive) -> Vec<MediaEffect> {
        #[cfg(feature = "test-support")]
        if let Some(owner) = self.replacer() {
            owner.observe_stop_media(live, &effect);
        }
        match effect {
            Effect::Prepare {
                original,
                candidate,
                generation,
                ..
            } => self.prepare(slot, original, candidate, generation, live),
            Effect::RetireReceiver {
                original, receiver, ..
            } => {
                let native = self.replacer().and_then(|owner| {
                    owner
                        .carriers
                        .lock()
                        .get(&original)
                        .filter(|entry| entry.slot == slot && entry.old == receiver)
                        .and_then(|entry| entry.scope.source_pair().cloned())
                });
                if let Some(native) = native {
                    native.source_retirement_granted();
                }
            }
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
                        .and_then(|entry| {
                            entry.request_discard(slot, &candidate);
                            entry.scope.native.clone()
                        })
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
        let Some(owner) = self.replacer() else {
            return Vec::new();
        };
        if owner.deliver_telephone(slot, &plan) {
            return Vec::new();
        }
        let native = owner
            .carriers
            .lock()
            .get(&plan.attempt.original)
            .filter(|entry| entry.slot == slot && entry.prepared)
            .and_then(|entry| entry.scope.native.clone());
        if let Some(native) = native {
            native.dispatch_cut(owner, plan);
        } else {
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
