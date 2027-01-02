//! Route owner commands and return observed media events.
use super::*;

impl ExternalAttempt {
    pub(crate) fn takeover(stamp: &CutAttempt) -> Self {
        let original = &stamp.original;
        Self {
            // Unlike the private idempotency key, this exact attempt ID is
            // transmitted as handoff.published.effect_id. UCTP IDs exclude ':'.
            id: format!(
                "{}.takeover.{}.{}",
                original, stamp.route_generation, stamp.sequence
            ),
            provider: "device-takeover",
            idempotency_key: format!("{}:{}:{}", original, stamp.route_generation, stamp.sequence),
        }
    }
}

impl<S: DurableSink, M: ReplaceMedia> Carriers for ReplaceCarriers<S, M> {
    fn media(&self, slot: SlotRef, effect: Effect) {
        let original = crate::session_runtime::routed_carriers::original_of(&effect).cloned();
        let live = self.snapshot(original.as_ref());
        let effects = self.media.media(slot, effect, &live);
        self.take_effects(slot, original.as_ref(), effects);
    }

    fn cut(&self, slot: SlotRef, plan: CutPlan) {
        // Committing and the takeover attempt are durable before anything is
        // sent; the fresh check, when needed, runs in the same blocking step.
        let original = plan.attempt.original.clone();
        let (accepted, credential, fresh, native) = {
            let mut live = self.lock();
            let Some(entry) = live.get_mut(&original).filter(|entry| entry.slot == slot) else {
                return;
            };
            entry.cut_issued = true;
            (
                entry.accepted.clone(),
                entry.credential.clone(),
                entry.fresh_at_switch,
                entry.scope.native.is_some() || entry.telephone.is_some(),
            )
        };
        let snapshot = self.snapshot(Some(&original));
        let me = self.me.clone();
        let sink = self.sink.clone();
        let media = self.media.clone();
        let authority = self.fresh.clone();
        let owner = self.owner.get().cloned();
        if native {
            // A managed adapter records its own exact native or SIP begin
            // immediately before its final Core turn.
            let _entered = self.runtime.enter();
            let effects = media.cut(slot, plan, &snapshot);
            self.take_effects(slot, Some(&original), effects);
            return;
        }
        let attempt = ExternalAttempt::takeover(&plan.attempt);
        let send = move || {
            let allowed = !fresh || authority.still_authorized(&credential);
            let recorded = accepted.filter(|a| allowed && sink.begin_external(a, &attempt).is_ok());
            if let Some(accepted) = recorded {
                sink.announce_replacement(
                    &accepted,
                    connect_protocol::transitions::OperationState::Committing,
                );
                let effects = media.cut(slot, plan, &snapshot);
                if let Some(me) = me.upgrade() {
                    me.take_effects(slot, Some(&original), effects);
                }
            } else if let Some(owner) = owner.and_then(|w| w.upgrade()) {
                // Not sent: definitely unpublished. A revoked grant ends the
                // move; an unrecorded attempt leaves it to its deadline.
                let completed = owner.complete_cut(slot, &plan.attempt, CutOutcome::Unpublished);
                if !allowed && matches!(completed, Ok(Ok(()))) {
                    let _ = owner.turn(slot, |s| ((), s.cancel(&original).unwrap_or_default()));
                }
            }
        };
        // Off the calling thread always: the send re-checks authority and
        // may write.
        self.runtime.spawn_blocking(send);
    }

    fn progress(&self) -> Option<Arc<connect_durable::WriteProgress>> {
        self.sink.progress()
    }

    fn resume_finish(&self, original: OriginalId, accepted: AcceptedRef) {
        self.retry_finish(original, accepted);
    }

    fn durable(
        &self,
        slot: SlotRef,
        effect: &Effect,
        ticket: &mut Option<crate::session_runtime::terminal::Ticket>,
    ) -> DurableOutcome {
        match effect {
            Effect::RecordIntent { original, digest } => {
                let Some((record, reservation)) = self.lock().get(original).and_then(|entry| {
                    if entry.slot != slot || entry.record.digest != *digest {
                        return None;
                    }
                    Some((entry.record.clone(), entry.reservation.clone()?))
                }) else {
                    return DurableOutcome::Refused;
                };
                match self.sink.reserve(&record, &reservation) {
                    Ok(Accept::New(accepted)) => self.lock().accept(original, accepted),
                    Ok(Accept::Replay(existing)) => {
                        self.capacity().release(original);
                        if let Some(entry) = self.lock().get_mut(original) {
                            entry.created_at = existing.created_at;
                            entry.record.expires_at =
                                existing.expires_at.map(|s| s.saturating_mul(1000));
                            entry.replayed = Some(existing);
                            entry.settle_accept(None);
                        }
                        self.release_terminal(original);
                        DurableOutcome::Refused
                    }
                    Ok(reason @ (Accept::Conflict | Accept::Capacity)) => {
                        self.capacity().release(original);
                        if let Some(entry) = self.lock().get_mut(original) {
                            entry.settle_accept(Some(if reason == Accept::Capacity {
                                ReplaceRefusal::Capacity
                            } else {
                                ReplaceRefusal::Conflict
                            }));
                        }
                        self.release_terminal(original);
                        DurableOutcome::Refused
                    }
                    Err(
                        error
                        @ (DurableError::Refused | DurableError::NotOpen | DurableError::Gone),
                    ) => {
                        self.capacity().release(original);
                        if let Some(entry) = self.lock().get_mut(original) {
                            entry.settle_accept(Some(if error == DurableError::Gone {
                                ReplaceRefusal::Gone
                            } else {
                                ReplaceRefusal::Stopped
                            }));
                        }
                        self.release_terminal(original);
                        DurableOutcome::Refused
                    }
                    // The worker retries the same write; waiters stay.
                    Err(DurableError::Unknown) => DurableOutcome::Unknown,
                }
            }
            Effect::Settle { original, .. }
            | Effect::Reconcile {
                attempt: CutAttempt { original, .. },
            } => {
                let decision = {
                    let mut live = self.lock();
                    let Some(entry) = live.get_mut(original) else {
                        return DurableOutcome::Refused;
                    };
                    // Turns release the shard before enqueuing effects.
                    // Cancellation/expiry can therefore be delivered first.
                    if !entry.accept_settled && matches!(effect, Effect::Settle { .. }) {
                        if entry.slot != slot
                            || entry.reservation.is_none()
                            || ticket.as_ref().is_none_or(|t| !t.covers(slot, original))
                        {
                            return DurableOutcome::Refused;
                        }
                        return DurableOutcome::AwaitingIntent;
                    }
                    let finish = match effect {
                        Effect::Settle {
                            state: connect_session_runtime::ReceiptState::Cancelled,
                            ..
                        } if entry.cut_issued => Finish::Failed {
                            // A cancelled preparation after issue has a
                            // definitive negative answer. Published and
                            // uncertain outcomes never select this branch.
                            problem: connect_media::replace::FinishProblem::NotPublished,
                        },
                        // The deadline row leaves preparation only, and an
                        // issued cut returns there only once it was answered
                        // as not made, or was never sent. So nothing was
                        // switched. A dialled phone still waits for its own
                        // teardown.
                        Effect::Settle {
                            state: connect_session_runtime::ReceiptState::Expired,
                            ..
                        } if entry.cut_issued && entry.telephone.is_none() => {
                            Finish::ExpiredAfterTeardown
                        }
                        Effect::Settle { state, .. } => {
                            finish_for(state, entry.result_json.get().cloned())
                        }
                        _ => Finish::Unknown,
                    };
                    let decision = entry.decide(slot, original, effect, finish, ticket);
                    if decision.is_ok()
                        && entry.telephone.is_none()
                        && entry.settlement_ticket.is_none()
                        && entry.finished.is_none()
                        && entry.replayed.is_none()
                        && entry.accepted.is_some()
                        && ticket.as_ref().is_some_and(|t| t.covers(slot, original))
                    {
                        entry.settlement_ticket = ticket.take();
                    }
                    decision
                };
                match decision {
                    Ok(finish) => self.finish(original, finish),
                    Err(outcome) => outcome,
                }
            }
            // The finish carries every outcome; a reservation has nothing
            // else to release.
            _ => DurableOutcome::Committed,
        }
    }

    fn notice(&self, slot: SlotRef, effect: Effect) {
        let original = crate::session_runtime::routed_carriers::original_of(&effect).cloned();
        let live = self.snapshot(original.as_ref());
        let effects = self.media.notice(slot, effect, &live);
        self.take_effects(slot, original.as_ref(), effects);
    }
}

/// Owner events from rvoip callbacks (readiness, role, cut result, target
/// lost): handed to the media path in place of any polling.
impl<S: DurableSink, M: ReplaceMedia> OwnerEvents for ReplaceCarriers<S, M> {
    fn deliver(&self, slot: SlotRef, event: OwnerEvent) {
        if let OwnerEvent::CutResult { attempt, outcome } = &event {
            let Some(owner) = self
                .owner
                .get()
                .and_then(crate::back_reference::BackRef::upgrade)
            else {
                return;
            };
            if !matches!(owner.complete_cut(slot, attempt, *outcome), Ok(Ok(()))) {
                // Never forward a stale result to a leg handling a retry.
                return;
            }
        }
        let original = OriginalId::new(event.original()).ok();
        let live = self.snapshot(original.as_ref());
        let effects = self.media.event(slot, event, &live);
        self.take_effects(slot, original.as_ref(), effects);
    }
}

#[cfg(test)]
#[test]
fn native_takeover_effect_is_a_stable_bounded_wire_identifier() {
    let original = crate::session_runtime::durable_sink::replacement_id(1, 2, "handoff").unwrap();
    let mut attempt = CutAttempt {
        original,
        route_generation: u64::MAX,
        sequence: u64::MAX,
    };
    let first = ExternalAttempt::takeover(&attempt);
    assert!(rvoip_uctp::v2::Identifier::try_from(first.id.clone()).is_ok());
    assert_eq!(ExternalAttempt::takeover(&attempt), first);
    attempt.sequence -= 1;
    assert_ne!(ExternalAttempt::takeover(&attempt).id, first.id);
    attempt.sequence += 1;
    attempt.route_generation -= 1;
    assert_ne!(ExternalAttempt::takeover(&attempt).id, first.id);
}
