//! Finish the accepted operation and retry an unresolved durable handoff.
use super::*;

impl<S: DurableSink, M: ReplaceMedia> ReplaceCarriers<S, M> {
    pub(super) fn finish(&self, original: &OriginalId, outcome: Finish) -> DurableOutcome {
        let (accepted, recipients, outcome) = {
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
            if entry
                .telephone
                .as_ref()
                .is_some_and(|call| !call.permits_finish(&outcome))
            {
                // Media callbacks cannot bypass the owner's settlement gate.
                return DurableOutcome::Deferred;
            }
            if entry.finishing {
                return DurableOutcome::Unknown;
            }
            entry.finishing = true;
            // The first decided outcome is the one retried.
            let outcome = entry.owed.clone().unwrap_or(outcome);
            (accepted, entry.recipients.clone(), outcome)
        };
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
        let written = self
            .sink
            .finish_published(&accepted, &outcome, &journal)
            .map(|(record, publication)| {
                if record.state == DurableState::Completed && record.accepted == accepted {
                    if let (Some(owner), Some(sid)) = (
                        self.owner.get().and_then(Weak::upgrade),
                        record.session_id.as_deref(),
                    ) {
                        if let Some(confirmed) = publication {
                            owner
                                .publications
                                .activate(sid, &record.accepted.record_id, confirmed);
                        }
                        owner
                            .publications
                            .committed(sid, &record.accepted.record_id);
                    }
                }
                record
            });
        let mut live = self.lock();
        let entry = live.get_mut(original);
        match written {
            Ok(record) => {
                let state = crate::session_runtime::replace_submit::state_of(&record.state);
                // An unresolved physical outcome is observable immediately. It
                // keeps its reservation and may still be reconciled later.
                let announce = record.accepted == accepted
                    && (state.terminal() || record.state == DurableState::Unknown);
                // The terminal facts are written: an unknown outcome keeps its
                // reduced reservation until reconciliation, others release.
                if record.state == DurableState::Unknown {
                    let _ = self.capacity().uncertain(original);
                } else {
                    self.capacity().release(original);
                }
                if let Some(entry) = entry {
                    entry.finishing = false;
                    entry.owed = None;
                    entry.finished = Some(record);
                    // Release the original settlement ticket only after commit.
                    entry.telephone = None;
                }
                drop(live);
                if announce {
                    self.sink.announce_replacement(&accepted, state);
                }
                self.release_terminal(original);
                DurableOutcome::Committed
            }
            Err(error) => {
                // Keep the handle and the decided outcome; retry the same
                // finish until the writer recovers.
                if let Some(entry) = entry {
                    entry.finishing = false;
                    entry.owed = Some(outcome);
                    if !entry.retrying {
                        entry.retrying = self.retry_later(original.clone());
                    }
                }
                match error {
                    DurableError::Unknown => DurableOutcome::Unknown,
                    _ => DurableOutcome::Refused,
                }
            }
        }
    }

    /// Start the retry of an owed finish on the service runtime.
    fn retry_later(&self, original: OriginalId) -> bool {
        let me = self.me.clone();
        self.runtime.spawn(async move {
            let mut delay = FINISH_RETRY_FIRST;
            loop {
                tokio::time::sleep(delay).await;
                delay = (delay * 2).min(FINISH_RETRY_MAX);
                let Some(carriers) = me.upgrade() else { return };
                let owed = carriers
                    .lock()
                    .get(&original)
                    .and_then(|entry| entry.owed.clone());
                let Some(outcome) = owed else {
                    if let Some(entry) = carriers.lock().get_mut(&original) {
                        entry.retrying = false;
                    }
                    return;
                };
                let attempt = original.clone();
                let written =
                    tokio::task::spawn_blocking(move || carriers.finish(&attempt, outcome)).await;
                if matches!(written, Ok(DurableOutcome::Committed)) {
                    if let Some(carriers) = me.upgrade() {
                        if let Some(entry) = carriers.lock().get_mut(&original) {
                            entry.retrying = false;
                        }
                    }
                    return;
                }
            }
        });
        true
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

pub(super) fn finish_for(state: &ReceiptState, result_json: Option<String>) -> Finish {
    match state {
        ReceiptState::Published { .. } => match result_json {
            Some(result_json) => Finish::Completed { result_json },
            None => Finish::Unknown,
        },
        ReceiptState::Cancelled => Finish::Cancelled,
        ReceiptState::Expired => Finish::expired(),
        ReceiptState::Revoked => Finish::Failed {
            problem: connect_media::replace::FinishProblem::CredentialRevoked,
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
