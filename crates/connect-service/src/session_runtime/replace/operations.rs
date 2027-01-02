//! Resolve operation status, accepted views and durable receipts.
use super::*;
use connect_protocol::transitions::OperationState;

/// Only the confirmed physical retirement path can seal a stopped cut.
/// Revocation can preserve that history but never turn a live observation
/// into a completed activation.
#[derive(Clone)]
pub(super) enum SealedResult {
    Published(String, Option<super::super::durable_sink::PublicationPin>),
    Stopped(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ProjectionResult {
    Sealed,
    /// The exact Session attempt consumed a physical publication. The
    /// successor cannot be certified, e.g. revocation won before sealing.
    AppliedWithoutSeal,
    /// The owner still holds the original issued cut. No activation or
    /// settlement has escaped and the exact physical owner must stop.
    CustodyLost,
    Unobserved,
}

impl<S: DurableSink, M: ReplaceMedia> Replacer<S, M> {
    /// Core published but the successor could not be installed. Consume only
    /// that attempt, fence the uninstalled candidate in the same turn and
    /// withhold the result. A revoked gate stays revoked, otherwise the
    /// publication is Unknown until a historical result is established.
    pub(crate) fn unobserved_publication(
        &self,
        slot: SlotRef,
        plan: &CutPlan,
        successor: &ConnectionId,
    ) {
        // End retires every attachment, including the candidate. Preserve
        // the exact admitted target before entering the shard.
        let original_target = self
            .carriers
            .lock()
            .get(&plan.attempt.original)
            .is_some_and(|entry| entry.slot == slot && &entry.new == successor);
        self.retire_uninstalled(slot, plan, successor, original_target, |_| true);
    }

    /// Set once the finish of this accepted move is saved as completed.
    pub(crate) fn saved_move(
        &self,
        original: &OriginalId,
    ) -> Option<Arc<std::sync::atomic::AtomicBool>> {
        self.carriers.lock().get(original).map(|e| e.saved.clone())
    }

    /// Physical publication and confirmed absence are separate facts. Only
    /// their original attempt can settle a known movement as stopped.
    pub(crate) fn stopped_publication(
        &self,
        slot: SlotRef,
        plan: &CutPlan,
        successor: &ConnectionId,
        result_json: String,
        project: impl FnOnce(&connect_session_runtime::Session) -> bool,
    ) -> bool {
        // Check the historical disposition before entering the owner turn.
        // The exact physical join is verified by the adapter, and project
        // verifies the original attachment and retirement in that turn.
        if !serde_json::from_str::<serde_json::Value>(&result_json).is_ok_and(|value| {
            value["activation_state"] == "stopped"
                && value
                    .get("readiness")
                    .is_some_and(serde_json::Value::is_null)
                && value["physical_readiness"].is_object()
        }) {
            return false;
        }
        let Some(result) = self
            .carriers
            .lock()
            .get(&plan.attempt.original)
            .filter(|e| {
                e.slot == slot
                    && &e.new == successor
                    && e.accepted.is_some()
                    && e.finished.is_none()
            })
            .map(|e| e.result_json.clone())
        else {
            return false;
        };
        self.retire_uninstalled(slot, plan, successor, true, |session| {
            result.get().is_none()
                && project(session)
                && result.set(SealedResult::Stopped(result_json)).is_ok()
        })
    }

    fn retire_uninstalled(
        &self,
        slot: SlotRef,
        plan: &CutPlan,
        successor: &ConnectionId,
        original_target: bool,
        record: impl FnOnce(&connect_session_runtime::Session) -> bool,
    ) -> bool {
        use connect_session_runtime::AttachmentState;
        let now = self.owner.now();
        self.owner
            .turn(slot, |session| {
                if !session.owns_cut(plan)
                    || !session.attachment(successor).is_some_and(|a| {
                        match &a.state {
                            AttachmentState::Candidate(id) => id == &plan.attempt.original,
                            // The issued cut survives End. Its exact physical
                            // answer must still release the terminal join.
                            AttachmentState::Retired => original_target && session.fenced_for_end(),
                            _ => false,
                        }
                    })
                {
                    return (false, Vec::new());
                }
                let Ok(mut effects) =
                    session.complete_cut(&plan.attempt, CutOutcome::Published, now)
                else {
                    return (false, Vec::new());
                };
                effects.extend(session.detach(successor));
                (record(session), effects)
            })
            .unwrap_or(false)
    }

    /// Only the holder of the physical answer can supersede a denied
    /// publication. The journal has already proved that Ready did not commit.
    /// Do not run the physical cut or its owner transition a second time.
    pub(crate) fn settle_unpublished_target(
        &self,
        slot: SlotRef,
        original: &OriginalId,
        accepted: &AcceptedRef,
        target: &ConnectionId,
        registration: Option<&crate::session_runtime::NativeAttachment>,
        stopped: Option<String>,
    ) -> bool {
        let sid = {
            let live = self.carriers.lock();
            let Some(entry) = live.get(original).filter(|e| {
                e.slot == slot
                    && &e.new == target
                    && e.accepted.as_ref() == Some(accepted)
                    && e.finished.is_none()
                    && e.finishing
                    && e.owed.is_some()
                    && matches!(
                        e.result_json.get(),
                        Some(SealedResult::Published(_, Some(_)))
                    )
            }) else {
                return false;
            };
            entry.record.session.clone()
        };
        let recorded = stopped.is_some()
            && registration
                .and_then(|binding| binding.publication_generation(slot, original))
                .is_some_and(|generation| {
                    self.owner.publications.stopped_after_seal(
                        slot,
                        &sid,
                        &accepted.record_id,
                        target,
                        generation,
                    )
                });
        let mut live = self.carriers.lock();
        let Some(entry) = live.get_mut(original).filter(|e| {
            e.accepted.as_ref() == Some(accepted)
                && e.slot == slot
                && e.finishing
                && e.finished.is_none()
        }) else {
            return false;
        };
        entry.owed = Some(if let Some(result_json) = stopped.filter(|_| recorded) {
            entry.result_json =
                Arc::new(OnceLock::from(SealedResult::Stopped(result_json.clone())));
            Finish::Completed { result_json }
        } else {
            entry.result_json = Arc::default();
            Finish::Unknown
        });
        entry.finishing = false;
        entry.finish_hint = None;
        drop(live);
        self.owner.resume_finish(original.clone(), accepted.clone());
        recorded
    }

    /// Never infer publication from a missing slot. A terminal Session may
    /// have been released while its exact, accepted finish is queued, being
    /// written, or awaiting a retry. All three are positive evidence.
    fn progress<T>(
        &self,
        slot: SlotRef,
        original: &OriginalId,
        read: impl FnOnce(&Live, OperationState) -> T,
    ) -> Option<T> {
        let receipt = self
            .owner
            .receipt(slot, original)
            .ok()
            .flatten()
            .map(|r| r.state);
        let waiting = receipt.is_none() && self.owner.settlement_pending(slot, original);
        let live = self.carriers.lock();
        let entry = live.get(original)?;
        if entry.slot != slot || entry.accept_refused.is_some() {
            return None;
        }
        Some(read(
            entry,
            Self::progress_state(entry, receipt.as_ref(), waiting),
        ))
    }

    fn progress_state(
        entry: &Live,
        receipt: Option<&ReceiptState>,
        waiting: bool,
    ) -> OperationState {
        if entry.cut_issued {
            return OperationState::Committing;
        }
        match receipt {
            None if entry.accepted.is_some()
                && (waiting || entry.finishing || entry.owed.is_some()) =>
            {
                OperationState::Committing
            }
            None if entry
                .replayed
                .as_ref()
                .is_some_and(|d| d.state == DurableState::Committing) =>
            {
                OperationState::Committing
            }
            Some(ReceiptState::Preparing) if entry.prepared => OperationState::Preparing,
            Some(ReceiptState::Accepted | ReceiptState::Preparing) | None => {
                OperationState::Accepted
            }
            Some(_) => OperationState::Committing,
        }
    }

    /// The writer cannot wait on a Session shard, a settlement ticket or
    /// the replacement index. A released slot or missing receipt no longer
    /// witnesses a live cancellation, even if an ordinary status read can
    /// still explain the pending settlement. `None` when a lock was in use.
    pub(super) fn still_observed(
        &self,
        slot: SlotRef,
        original: &OriginalId,
        record: &str,
        revision: u64,
        expected: OperationState,
        pending: bool,
    ) -> Option<bool> {
        self.owner
            .runtime
            .try_check_receipt(slot, original, |receipt| {
                let live = match self.carriers.live.try_lock() {
                    Ok(live) => live,
                    Err(std::sync::TryLockError::WouldBlock) => return None,
                    Err(std::sync::TryLockError::Poisoned(_)) => return Some(false),
                };
                Some(live.get(original).is_some_and(|entry| {
                    entry.slot == slot
                        && entry.accept_refused.is_none()
                        && entry.finished.is_none()
                        && entry.replayed.is_none()
                        && entry.accepted.as_ref().is_some_and(|accepted| {
                            accepted.record_id == record && accepted.accepted_revision == revision
                        })
                        && entry.cancel_requested == pending
                        && Self::progress_state(entry, Some(receipt), false) == expected
                }))
            })
    }

    /// Bind cancellation to the same acceptance that supplied the grant.
    /// No intervening settlement or new incarnation may redirect it.
    /// The Session turn routes effects only after both locks have gone.
    pub(super) fn cancel_record(
        &self,
        slot: SlotRef,
        original: &OriginalId,
        record: &str,
        revision: u64,
    ) -> bool {
        self.owner
            .turn(slot, |session| {
                let mut index = self.carriers.lock();
                let Some(entry) = index.get_mut(original) else {
                    return (false, Vec::new());
                };
                let accepted = entry
                    .accepted
                    .as_ref()
                    .or_else(|| entry.replayed.as_ref().map(|r| &r.accepted));
                if entry.slot != slot
                    || accepted
                        .is_none_or(|a| a.record_id != record || a.accepted_revision != revision)
                {
                    return (false, Vec::new());
                }
                if entry.finished.is_some()
                    || entry.replayed.is_some()
                    || entry.cancel_requested
                    || entry.finishing
                    || entry.owed.is_some()
                {
                    return (true, Vec::new());
                }
                match session.request_cancel(original) {
                    // A deferred request must not hide the exact native
                    // binding from revocation while the cut is outstanding.
                    Ok(effects) if session.issued_cut(original).is_some() => {
                        entry.cut_issued = true;
                        (true, effects)
                    }
                    Ok(effects) => {
                        entry.cancel_requested = true;
                        let _ = self.carriers.capacity().cancel_requested(original);
                        (true, effects)
                    }
                    // The cut may already be in flight. Its finish is authoritative.
                    Err(_) => (true, Vec::new()),
                }
            })
            .unwrap_or(false)
    }

    #[cfg(test)]
    pub(crate) fn cancel(&self, slot: SlotRef, original: &OriginalId) -> ReplaceStatus {
        let accepted = self.carriers.lock().get(original).and_then(|entry| {
            let accepted = entry.acceptance().ok();
            // A real cancel names the saved move. Without one this helper
            // would do nothing, and the test would depend on the disk.
            assert!(
                accepted.is_some() || entry.finished.is_some(),
                "the test cancels a move whose acceptance is not saved yet"
            );
            accepted
        });
        if let Some(accepted) = accepted {
            self.cancel_record(
                slot,
                original,
                &accepted.record_id,
                accepted.accepted_revision,
            );
        }
        self.status(slot, original)
    }

    /// The public record also requires a successful view of the same original.
    pub(crate) fn status(&self, slot: SlotRef, original: &OriginalId) -> ReplaceStatus {
        self.progress(slot, original, Self::status_of)
            .unwrap_or(ReplaceStatus::Accepted)
    }

    fn status_of(entry: &Live, state: OperationState) -> ReplaceStatus {
        if let Some(done) = entry.finished.as_ref().or(entry.replayed.as_ref()) {
            return if done.state.is_final() {
                ReplaceStatus::Finished(done.clone())
            } else if done.state == DurableState::Committing {
                ReplaceStatus::Committing
            } else {
                ReplaceStatus::Accepted
            };
        }
        if entry.cancel_requested {
            return ReplaceStatus::CancelRequested;
        }
        match state {
            OperationState::Committing => ReplaceStatus::Committing,
            OperationState::Preparing => ReplaceStatus::Preparing,
            _ => ReplaceStatus::Accepted,
        }
    }

    #[cfg(test)]
    pub(crate) async fn accepted(
        &self,
        slot: SlotRef,
        original: &OriginalId,
    ) -> Result<AcceptView, ReplaceRefusal> {
        let digest = self
            .carriers
            .lock()
            .get(original)
            .map(|entry| entry.record.digest.clone())
            .ok_or(ReplaceRefusal::Stopped)?;
        self.accepted_status(slot, original, &digest)
            .await
            .map(|(view, _)| view)
    }

    /// Wait for the accepted record of a submitted replace: woken by the
    /// durable worker when the write ends. The replayed record of a command
    /// accepted before (for example before a restart) answers as accepted.
    pub(crate) async fn accepted_status(
        &self,
        slot: SlotRef,
        original: &OriginalId,
        digest: &str,
    ) -> Result<(AcceptView, ReplaceStatus), ReplaceRefusal> {
        let reply = |result: Result<AcceptedRef, ReplaceRefusal>| {
            self.matching_status(slot, original, Some(&result?))
                .ok_or(ReplaceRefusal::Stopped)
        };
        let mut waiting = {
            let mut live = self.carriers.lock();
            let entry = live
                .get_mut(original)
                .filter(|e| e.slot == slot)
                .ok_or(ReplaceRefusal::Stopped)?;
            if entry.record.digest != digest {
                return Err(ReplaceRefusal::Conflict);
            }
            if entry.accept_settled {
                let result = entry.acceptance();
                drop(live);
                return reply(result);
            }
            entry
                .accept_waiters
                .get_or_insert_with(|| tokio::sync::watch::channel(Err(ReplaceRefusal::Stopped)).0)
                .subscribe()
        };
        match tokio::time::timeout(ACCEPT_WAIT, waiting.changed()).await {
            Ok(Ok(())) => {
                let result = waiting.borrow().clone();
                reply(result)
            }
            _ => Err(ReplaceRefusal::Stopped),
        }
    }

    /// The record view of an accepted live replace, if it is accepted.
    pub(crate) fn view(&self, slot: SlotRef, original: &OriginalId) -> Option<AcceptView> {
        self.view_status(slot, original).map(|(view, _)| view)
    }

    /// The record ID and the reported status must be from the same
    /// original, even if a later completion evicts it during this request.
    pub(crate) fn view_status(
        &self,
        slot: SlotRef,
        original: &OriginalId,
    ) -> Option<(AcceptView, ReplaceStatus)> {
        self.matching_status(slot, original, None)
    }

    fn matching_status(
        &self,
        slot: SlotRef,
        original: &OriginalId,
        expected: Option<&AcceptedRef>,
    ) -> Option<(AcceptView, ReplaceStatus)> {
        self.progress(slot, original, |entry, underlying| {
            let accepted = entry
                .accepted
                .as_ref()
                .or_else(|| entry.replayed.as_ref().map(|r| &r.accepted))?;
            if expected.is_some_and(|first| first != accepted) {
                return None;
            }
            Some((
                AcceptView {
                    record_id: accepted.record_id.clone(),
                    created_at: entry.created_at,
                    expires_at: entry.record.expires_at.map(|ms| ms / 1000),
                    underlying,
                },
                Self::status_of(entry, underlying),
            ))
        })?
    }

    /// Resolve the original under its exact tenant, principal and public ID.
    pub(crate) fn find(
        &self,
        key: &OperationKey,
    ) -> Option<(
        OriginalId,
        SlotRef,
        crate::session_runtime::replace_submit::Named,
    )> {
        let original = key.replacement_id()?;
        let live = self.carriers.lock();
        let entry = live.get(&original)?;
        (&entry.record.key == key).then(|| (original, entry.slot, entry.named.clone()))
    }

    #[cfg(test)]
    pub(crate) fn stored(&self, key: &OperationKey) -> Result<Option<DurableRecord>, DurableError> {
        self.carriers.sink.stored(key)
    }

    #[cfg(test)]
    pub(crate) fn receipt_state_for_test(
        &self,
        slot: SlotRef,
        original: &OriginalId,
    ) -> Option<ReceiptState> {
        self.owner
            .receipt(slot, original)
            .ok()
            .flatten()
            .map(|r| r.state)
    }

    /// Couple a verified physical observation to the exact owner cut. A
    /// stale report cannot install data for a newer attempt. The result is
    /// visible to the finish worker before the owner releases its effects.
    #[cfg(test)]
    pub(crate) fn published(
        &self,
        slot: SlotRef,
        attempt: &CutAttempt,
        result_json: String,
        seal: impl FnOnce(&connect_session_runtime::Session) -> bool,
    ) -> bool {
        self.publish_while_current(slot, attempt, result_json, || true, seal)
            == ProjectionResult::Sealed
    }

    pub(crate) fn publish_while_current(
        &self,
        slot: SlotRef,
        attempt: &CutAttempt,
        result_json: String,
        current: impl FnOnce() -> bool,
        seal: impl FnOnce(&connect_session_runtime::Session) -> bool,
    ) -> ProjectionResult {
        self.publish_installed(slot, attempt, result_json, None, current, seal)
    }

    pub(crate) fn publish_installed(
        &self,
        slot: SlotRef,
        attempt: &CutAttempt,
        result_json: String,
        pin: Option<super::super::durable_sink::PublicationPin>,
        current: impl FnOnce() -> bool,
        seal: impl FnOnce(&connect_session_runtime::Session) -> bool,
    ) -> ProjectionResult {
        let Some(result) = self
            .carriers
            .lock()
            .get(&attempt.original)
            .filter(|e| e.slot == slot && e.accepted.is_some() && e.finished.is_none())
            .map(|e| e.result_json.clone())
        else {
            return ProjectionResult::Unobserved;
        };
        let structured = serde_json::from_str::<serde_json::Value>(&result_json)
            .is_ok_and(|v| v.as_object().is_some_and(|o| !o.is_empty()));
        let now = self.owner.now();
        self.owner
            .turn(slot, |s| {
                if s.issued_cut(&attempt.original) != Some(attempt) {
                    return (ProjectionResult::Unobserved, Vec::new());
                }
                // The final negative fence and the cut share the owner turn.
                // Never consume the attempt if physical retirement must be
                // observed first. No await or IO is permitted in this check.
                if !current() {
                    return (ProjectionResult::CustodyLost, Vec::new());
                }
                let Ok(effects) = s.complete_cut(attempt, CutOutcome::Published, now) else {
                    return (ProjectionResult::Unobserved, Vec::new());
                };
                // The chart can settle Revoked even with a fresh physical
                // observation. Never stage a live projection for that cut.
                let recorded = structured
                    && result.get().is_none()
                    && s.receipt(&attempt.original)
                        .is_some_and(|r| matches!(r.state, ReceiptState::Published { .. }))
                    && seal(s)
                    && result
                        .set(SealedResult::Published(result_json, pin))
                        .is_ok();
                let projection = if recorded {
                    ProjectionResult::Sealed
                } else {
                    ProjectionResult::AppliedWithoutSeal
                };
                (projection, effects)
            })
            .unwrap_or(ProjectionResult::Unobserved)
    }
}
