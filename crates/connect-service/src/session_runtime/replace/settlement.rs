//! Finish the accepted operation and retry an unresolved durable handoff.
use super::*;
use tokio::sync::oneshot;

impl Live {
    // The journal and local projection are final. Release the Session turn
    // before exposing that fact, even if the observer has yet to start.
    // The live result and settlement ticket still belong to publish_finish.
    pub(super) fn record_completed_cut(&mut self) {
        if let Some(call) = self.telephone.as_mut() {
            call.turn = None;
        }
        self.owed = None;
        self.finish_hint = None;
        self.saved.store(true, std::sync::atomic::Ordering::Release);
    }

    pub(super) fn resume_finish(&mut self) {
        if let Some(tx) = self.finish_hint.take() {
            let _ = tx.send(());
        }
    }
}

enum Request {
    Decide(Finish),
    Resume(AcceptedRef),
}

impl<S: DurableSink, M: ReplaceMedia> ReplaceCarriers<S, M> {
    pub(super) fn finish(&self, original: &OriginalId, outcome: Finish) -> DurableOutcome {
        self.write_finish(original, Request::Decide(outcome))
    }

    pub(super) fn retry_finish(&self, original: OriginalId, accepted: AcceptedRef) {
        self.write_finish(&original, Request::Resume(accepted));
    }

    fn write_finish(&self, original: &OriginalId, request: Request) -> DurableOutcome {
        let (accepted, recipients, outcome, resume, cut_session, pin) = {
            let mut live = self.lock();
            let Some(entry) = live.get_mut(original) else {
                return DurableOutcome::Committed;
            };
            if entry.finished.is_some() || entry.replayed.is_some() {
                return DurableOutcome::Committed;
            }
            let Some(accepted) = entry.accepted.clone() else {
                // Never accepted: nothing durable to finish.
                return DurableOutcome::Committed;
            };
            // A second media callback never supplies a replacement answer
            // or grants a retry. Only the one waiter for this acceptance can.
            if entry.finishing {
                return DurableOutcome::Deferred;
            }
            let outcome = match (request, &entry.owed) {
                (Request::Decide(result), None) => result,
                (Request::Resume(expected), Some(owed)) if expected == accepted => owed.clone(),
                _ => return DurableOutcome::Deferred,
            };
            if entry
                .telephone
                .as_ref()
                .is_some_and(|call| !call.permits_finish(&outcome))
            {
                // Media callbacks cannot bypass the owner's settlement gate.
                return DurableOutcome::Deferred;
            }
            // The signed cancel and candidate fence are already effective.
            // Do not close the original ahead of its in-flight Start receipt:
            // the ledger correctly treats an unobserved attempt as Unknown.
            if outcome == Finish::Cancelled && entry.cancel_requested && !entry.cut_issued {
                if let Some(observation) = entry
                    .scope
                    .native
                    .as_ref()
                    .and_then(|plan| plan.pending_cancelled_start())
                {
                    let Some(owner) = self.owner() else {
                        return DurableOutcome::Refused;
                    };
                    entry.owed = Some(outcome);
                    drop(live);
                    // Keep the exact settlement ticket in the index. Free the
                    // ordered writer for other Sessions and resume it once.
                    let original = original.clone();
                    let stop = owner.stop.clone();
                    let owner = Arc::downgrade(&owner);
                    self.runtime.spawn(async move {
                        tokio::select! {
                            biased;
                            _ = stop.cancelled() => {}
                            _ = observation => {
                                if let Some(owner) = owner.upgrade() {
                                    owner.resume_finish(original, accepted);
                                }
                            }
                        }
                    });
                    return DurableOutcome::Deferred;
                }
            }
            // A grant can arrive before the write returns. Install the next
            // listener in the same critical section on every attempt.
            let (wake, resume) = oneshot::channel();
            entry.finish_hint = Some(wake);
            entry.finishing = true;
            let cut_session = matches!(outcome, Finish::Completed { .. } | Finish::UnknownAfterCut)
                .then(|| entry.record.session.clone());
            (
                accepted,
                entry.recipients.clone(),
                outcome,
                resume,
                cut_session,
                match entry.result_json.get() {
                    Some(operations::SealedResult::Published(_, pin)) => pin.clone(),
                    _ => None,
                },
            )
        };
        // Invalidate queued snapshots before submitting the settlement.
        // Never wait on the receipt writer from this ordered durable lane.
        if let (Some(sid), Some(owner)) = (cut_session.as_deref(), self.owner()) {
            if let Some(writer) = owner.membership.get() {
                writer.delivery.invalidate_before_cut_receipt(sid);
            }
        }
        // The result belongs to the operation once. Every delivery shares
        // a compact note, independent of the size of the result.
        let body: Arc<str> = match outcome.code() {
            Some(code) => serde_json::json!({ "code": code }).to_string().into(),
            None => "{}".into(),
        };
        let journal: Vec<JournalNote> = recipients
            .into_iter()
            .map(|recipient| JournalNote {
                recipient,
                kind: "operation_updated",
                body_json: body.clone(),
                membership: None,
            })
            .collect();
        // Durable::write already waits for queue capacity. Sample the
        // commit counter first so a commit racing the failure is latched.
        // An empty group or our own rollback cannot advance this counter.
        let progress = self.sink.progress().map(|writer| {
            let before = writer.generation();
            (writer, before)
        });
        let mut telephone = None;
        let written = match pin.clone() {
            Some(pin) if matches!(outcome, Finish::Completed { .. }) => self
                .sink
                .finish_installed(&accepted, &outcome, &journal, pin),
            _ => self.sink.finish_published(&accepted, &outcome, &journal),
        }
        .map(|(record, publication)| {
            if record.state.is_final() && record.accepted == accepted {
                if let (Some(owner), Some(sid)) = (
                    self.owner
                        .get()
                        .and_then(crate::back_reference::BackRef::upgrade),
                    record.session_id.as_deref(),
                ) {
                    let id = &record.accepted.record_id;
                    #[cfg(feature = "test-support")]
                    owner.publications.held_for_test();
                    if record.state == DurableState::Completed {
                        if let Some(confirmed) = publication {
                            owner.publications.activate(sid, id, confirmed);
                        }
                    }
                    if record.applied_cut() {
                        if let Some(writer) = owner.membership.get() {
                            if let Err(error) = writer.publish_replacement(&record) {
                                tracing::error!(
                                    ?error,
                                    "Applied replacement could not advance Session membership"
                                );
                            }
                        }
                    }
                    if record.state == DurableState::Completed {
                        // Release this record even when local projection failed.
                        // The signed finish is final. Its cut remains visible
                        // here and is replayed on cold membership activation.
                        telephone = owner.publications.committed(sid, id);
                    } else {
                        owner.publications.discard(sid, id);
                    }
                }
            }
            record
        });
        let mut live = self.lock();
        let entry = live.get_mut(original);
        match written {
            Ok(record) => {
                if let Some(pin) = &pin {
                    if record.accepted == accepted && record.state == DurableState::Completed {
                        pin.answer(true);
                    } else {
                        // A terminal ledger answer cannot be replaced by a
                        // fresh stopped receipt from the physical owner.
                        pin.abandon();
                    }
                }
                if record.accepted == accepted && record.state == DurableState::Completed {
                    if let Some(entry) = entry {
                        entry.record_completed_cut();
                    }
                }
                if let Some(starting) = telephone.filter(|t| !t.is_cancelled()) {
                    drop(live);
                    // The append and physical handoff are final. Keep only this
                    // live original in Committing until its source is listening,
                    // refused, retired, or out of time. Never block the writer.
                    let original = original.clone();
                    let carriers = self.me.clone();
                    // The observer's own metadata budget is two seconds.
                    // Allow a scheduling margin if the route has yet to run.
                    let until = tokio::time::Instant::now() + std::time::Duration::from_secs(3);
                    self.runtime.spawn(async move {
                        if tokio::time::timeout_at(until, starting.cancelled())
                            .await
                            .is_err()
                        {
                            tracing::warn!(
                                "Moved telephone signal registration reached its deadline"
                            );
                        }
                        if let Some(carriers) = carriers.upgrade() {
                            let live = carriers.lock();
                            if live.get(&original).is_some_and(|entry| {
                                entry.finishing && entry.accepted.as_ref() == Some(&accepted)
                            }) {
                                carriers.publish_finish(live, &original, accepted, record);
                            }
                        }
                    });
                } else {
                    self.publish_finish(live, original, accepted, record);
                }
                DurableOutcome::Committed
            }
            Err(error) => {
                let Some(entry) = entry else {
                    if let Some(pin) = pin {
                        pin.abandon();
                    }
                    return DurableOutcome::Refused;
                };
                entry.owed = Some(outcome);
                let mut refused = None;
                if let Some(pin) = &pin {
                    use super::super::durable_sink::Denial;
                    match pin.take_denial() {
                        Some(Denial::Busy(blocked))
                            if tokio::time::Instant::now() < pin.deadline =>
                        {
                            refused = Some((blocked, pin.deadline));
                        }
                        Some(_) if matches!(error, DurableError::Refused) => {
                            // A proven non-commit parks only this original.
                            // Its physical owner must prove absence first.
                            pin.answer(false);
                            return DurableOutcome::Deferred;
                        }
                        _ => {}
                    }
                }
                entry.finishing = false;
                let abandon = move || {
                    if let Some(pin) = &pin {
                        pin.abandon();
                    }
                };
                // A stale or retired record cannot be made current by an
                // unrelated commit. Preserve its evidence for recovery.
                if matches!(error, DurableError::NotOpen | DurableError::Gone) {
                    if let Some(call) = entry.telephone.as_mut() {
                        call.turn = None;
                    }
                    entry.finish_hint = None;
                    abandon();
                    return DurableOutcome::Refused;
                }
                drop(live);
                if let Some(owner) = self.owner() {
                    let original = original.clone();
                    let stop = owner.stop.clone();
                    let owner = Arc::downgrade(&owner);
                    self.runtime.spawn(async move {
                        tokio::select! {
                            biased;
                            _ = stop.cancelled() => return abandon(),
                            result = resume => if result.is_err() { return abandon() },
                            _ = async {
                                if let Some((blocked, until)) = refused {
                                    let _ = tokio::time::timeout_at(until, blocked.released()).await;
                                } else if let Some((writer, before)) = progress {
                                    writer.after(before).await;
                                } else {
                                    std::future::pending::<()>().await;
                                }
                            } => {}
                        }
                        // The same ordered lane serializes and joins the
                        // write, including a retry racing shutdown.
                        if let Some(owner) = owner.upgrade().filter(|_| !stop.is_cancelled()) {
                            owner.resume_finish(original, accepted);
                        } else {
                            abandon();
                        }
                    });
                } else {
                    abandon();
                }
                // Only this waiter can resume the finish. The ordered
                // lane must remain free to process unrelated Sessions.
                DurableOutcome::Deferred
            }
        }
    }

    /// Only the live acceptance that wrote this result may become visible.
    fn publish_finish(
        &self,
        mut live: std::sync::MutexGuard<'_, index::Index>,
        original: &OriginalId,
        accepted: AcceptedRef,
        record: DurableRecord,
    ) {
        let entry = live.get_mut(original);
        let state = crate::session_runtime::replace_submit::state_of(&record.state);
        let announce = record.accepted == accepted
            && (state.terminal() || record.state == DurableState::Unknown);
        if record.state == DurableState::Unknown {
            let _ = self.capacity().uncertain(original);
        } else {
            self.capacity().release(original);
        }
        if let Some(entry) = entry {
            entry.finishing = false;
            entry.owed = None;
            entry.finish_hint = None;
            entry.finished = Some(record);
            entry.telephone = None;
            entry.settlement_ticket = None;
        }
        drop(live);
        if announce {
            self.sink.announce_replacement(&accepted, state);
        }
        self.release_terminal(original);
    }
}

/// The problem of an owner refusal code. A code with no problem of its own
/// is a plain refusal.
fn refused_problem(code: &str) -> connect_media::replace::FinishProblem {
    use connect_media::replace::FinishProblem as P;
    P::from_code(code).unwrap_or_else(|| match code {
        "forbidden" | "not_permitted" => P::Forbidden,
        "conflict" => P::Conflict,
        "invalid" | "invalid_request" => P::Invalid,
        "target_lost" | "detached" => P::TargetLost,
        _ => P::Refused,
    })
}

pub(super) fn finish_for(state: &ReceiptState, result: Option<operations::SealedResult>) -> Finish {
    use operations::SealedResult;
    // ORCH-NOTIFY/after-cut-revoked fences the successor and omits the
    // activation notice. A separately witnessed physical cut and retirement
    // still settle the original movement as historical, with no live grant.
    match state {
        ReceiptState::Published { .. } => match result {
            Some(SealedResult::Published(result_json, _) | SealedResult::Stopped(result_json)) => {
                Finish::Completed { result_json }
            }
            None => Finish::Unknown,
        },
        ReceiptState::Cancelled => Finish::Cancelled,
        ReceiptState::Expired => Finish::expired(),
        ReceiptState::Revoked => match result {
            Some(SealedResult::Stopped(result_json)) => Finish::Completed { result_json },
            _ => Finish::Failed {
                problem: connect_media::replace::FinishProblem::CredentialRevoked,
            },
        },
        ReceiptState::Refused(code) => Finish::Failed {
            problem: refused_problem(code),
        },
        ReceiptState::Uncertain => Finish::Unknown,
        ReceiptState::Accepted | ReceiptState::Preparing | ReceiptState::Publishing => {
            Finish::Unknown
        }
    }
}
