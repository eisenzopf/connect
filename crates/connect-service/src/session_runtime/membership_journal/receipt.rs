//! Complete on the ordered worker. Only a lost commit result needs a
//! second job. Never block the writer waiting for its own read.
use super::*;
use connect_durable::Done;
use std::sync::{OnceLock, Weak};
use tokio::runtime::Handle;

type ResultReply = Result<Outcome, Refusal>;

struct Receipt<P> {
    runtime: Arc<Runtime>,
    clock: Instant,
    stamp: MembershipStamp,
    slot: SlotRef,
    /// A positive sequence proves COMMIT was possible. Keep the exact
    /// owner refusal if precommit was attempted but denied.
    precommit: Arc<OnceLock<Result<i64, Refusal>>>,
    facts: Arc<Vec<Fact>>,
    parent: usize,
    publish: Option<P>,
    /// Taken unless the change was shown, or was certainly not saved.
    loss: Option<Arc<host::Loss>>,
    reply: Option<oneshot::Sender<ResultReply>>,
}

// The request future only owns a receiver. Queue rejection, worker loss
// and runtime shutdown cannot silently release a submitted command.
impl<P> Receipt<P> {
    fn sequence(&self) -> i64 {
        self.precommit
            .get()
            .copied()
            .and_then(Result::ok)
            .unwrap_or(0)
    }

    /// The writer may have saved this change, and nobody was told.
    fn lost(&mut self) {
        if self.sequence() > 0 {
            if let Some(loss) = self.loss.take() {
                // The views were not advanced, whatever the journal holds.
                loss.silence(false);
            }
        }
    }
}

impl<P> Drop for Receipt<P> {
    fn drop(&mut self) {
        if self.reply.is_some() {
            let _ = self.runtime.finish_membership(
                &self.stamp,
                tick(self.clock),
                MembershipWrite::Unknown,
            );
            self.lost();
        }
    }
}

impl<P: FnOnce(SlotRef, Decision, i64) -> Result<(), Refusal> + Send + 'static> Receipt<P> {
    fn finish(mut self, disposition: MembershipWrite, outcome: ResultReply) {
        let result = self
            .runtime
            .finish_membership(&self.stamp, tick(self.clock), disposition);
        if disposition == MembershipWrite::Unknown
            || (disposition == MembershipWrite::Committed && !matches!(result, Ok(Some(_))))
        {
            self.lost();
        }
        let Some(reply) = self.reply.take() else {
            return;
        };
        let answer = match (outcome, result) {
            (Ok(receipt), Ok(Some(decision))) => match self.publish.take() {
                Some(publish) => publish(self.slot, decision, self.sequence()).map(|_| receipt),
                None => Err(Refusal::Unavailable),
            },
            (Err(error), _) | (_, Err(error)) => Err(error),
            _ => Err(Refusal::Unavailable),
        };
        let _ = reply.send(answer);
    }

    fn committed(self, seq: i64, cost: Cost) {
        if seq <= 0 || seq != self.sequence() {
            self.finish(MembershipWrite::Unknown, Err(Refusal::Unavailable));
            return;
        }
        let revision = self.facts[self.parent].revision.unwrap_or_default() as u64;
        self.finish(
            MembershipWrite::Committed,
            Ok(Outcome::Applied {
                seq,
                revision,
                cost,
            }),
        );
    }

    fn observe(
        self,
        outcome: connect_durable::Result<Done<i64>>,
        journal: Weak<Durable>,
        handle: Handle,
    ) {
        match outcome {
            Ok(done) => {
                #[cfg(feature = "fault-injection")]
                if let (Some(loss), Phase::Immediate { mutation_id, .. }) =
                    (&self.loss, &self.facts[self.parent].phase)
                {
                    loss.hold_saved_for_test(mutation_id);
                }
                self.committed(done.value, done.cost)
            }
            Err(Storage::Storage | Storage::Closed) if self.sequence() > 0 => {
                // This call runs on the dedicated writer thread. Retain a weak
                // handle here so dropping the last Durable cannot join itself.
                // A cancelled request does not cancel this bounded lookup.
                handle.spawn(self.resolve(journal));
            }
            Err(Storage::Storage | Storage::Closed) => {
                // Failure of the outer rollback is not a proven denial. Only
                // the owner can distinguish an unsubmitted proposal from a
                // reserved job on the retired writer.
                self.finish(MembershipWrite::Unknown, Err(Refusal::Unavailable));
            }
            Err(error) => {
                let refusal = match self.precommit.get() {
                    Some(Err(refusal)) => *refusal,
                    _ => match error {
                        Storage::Forbidden(_) => Refusal::Forbidden,
                        Storage::Conflict(_) => Refusal::Conflict,
                        _ => Refusal::Unavailable,
                    },
                };
                self.finish(MembershipWrite::RolledBack, Err(refusal));
            }
        }
    }

    async fn resolve(self, journal: Weak<Durable>) {
        let seq = self.sequence();
        let Some(journal) = journal.upgrade() else {
            self.finish(MembershipWrite::Unknown, Err(Refusal::Unavailable));
            return;
        };
        let expected = self.facts.clone();
        let parent = self.parent;
        let observed = journal
            .read(move |read| {
                // Resolve the operation first. A missing prefix after
                // a committed terminal result is never a rollback.
                for offset in (parent..expected.len()).chain(0..parent) {
                    let fact = &expected[offset];
                    let saved = match &fact.phase {
                        Phase::Immediate { mutation_id, .. }
                        | Phase::Admission { mutation_id, .. } =>
                            read.session_original(fact.tenant_k, fact.actor_k, mutation_id)?,
                        Phase::Settlement { original_seq, attempt_seq, terminal: true }
                            if fact.subject_kind == SUBJECT_SESSION && offset == parent => {
                            let body: Body = serde_json::from_slice(&fact.body)
                                .map_err(|_| Storage::Storage)?;
                            let last = read.session_result(
                                fact.tenant_k, fact.actor_k, &body.request.operation_id,
                            )?.ok_or(Storage::Storage)?;
                            if last.seq == *attempt_seq
                                && matches!(last.fact.phase, Phase::Attempt { original_seq: first } if first == *original_seq) {
                                return Ok(false);
                            }
                            Some(last)
                        }
                        _ => return Err(Storage::Storage),
                    };
                    let Some(entry) = saved else {
                        return if offset == parent {
                            Ok(false)
                        } else {
                            Err(Storage::Storage)
                        };
                    };
                    if Some(entry.seq) != seq.checked_add(offset as i64 - parent as i64) || entry.fact != *fact {
                        return Err(Storage::Storage);
                    }
                }
                Ok(true)
            })
            .await;
        match observed {
            // The failed write supplied no meter receipt. Report the actual
            // recovery read cost only, never a synthetic successful write.
            Ok(done) if done.value => self.committed(seq, done.cost),
            Ok(_) => self.finish(MembershipWrite::RolledBack, Err(Refusal::Unavailable)),
            Err(_) => self.finish(MembershipWrite::Unknown, Err(Refusal::Unavailable)),
        }
    }
}

pub(super) async fn submit(
    writer: &Writer,
    slot: SlotRef,
    stamp: MembershipStamp,
    mut fact: Fact,
    aggregate: Option<Fact>,
    mut batch: Vec<Fact>,
    loss: Arc<host::Loss>,
    admission: Option<connect_durable::SessionCharge>,
    current: impl Fn() -> bool + Send + 'static,
    publish: impl FnOnce(SlotRef, Decision, i64) -> Result<(), Refusal> + Send + 'static,
) -> ResultReply {
    fact.deliveries
        .sort_unstable_by_key(|delivery| delivery.recipient_k);
    batch.push(fact);
    batch.extend(aggregate);
    submit_group(
        writer, slot, stamp, batch, None, loss, admission, current, publish,
    )
    .await
}

pub(super) async fn submit_group(
    writer: &Writer,
    slot: SlotRef,
    stamp: MembershipStamp,
    batch: Vec<Fact>,
    join_witness: Option<[u8; 32]>,
    loss: Arc<host::Loss>,
    admission: Option<connect_durable::SessionCharge>,
    current: impl Fn() -> bool + Send + 'static,
    publish: impl FnOnce(SlotRef, Decision, i64) -> Result<(), Refusal> + Send + 'static,
) -> ResultReply {
    let (reply, wait) = oneshot::channel();
    // Both an installed Settlement and a standalone immediate End
    // follow the paired Left rows. Only the Session fact proves release.
    let parent = batch
        .iter()
        .take_while(|f| f.subject_kind == delivery::SUBJECT_LIFECYCLE)
        .count();
    let facts = Arc::new(batch);
    let precommit = Arc::new(OnceLock::new());
    let clock = writer.clock;
    let owner = writer.runtime.clone();
    let receipt = Receipt {
        runtime: owner.clone(),
        clock,
        stamp: stamp.clone(),
        slot,
        precommit: precommit.clone(),
        facts: facts.clone(),
        parent,
        publish: Some(publish),
        loss: Some(loss),
        reply: Some(reply),
    };
    let journal = Arc::downgrade(&writer.journal);
    let handle = Handle::try_current().map_err(|_| Refusal::Unavailable)?;
    writer
        .journal
        .try_write_observed(
            move |tx| {
                // A new invitation asks the installation for room for itself,
                // its answers and its end, before anything is appended.
                if let Some(mut charge) = admission {
                    charge.rows = facts.iter().map(|f| f.deliveries.len() as u64).sum();
                    tx.charge_session(charge).inspect_err(|error| {
                        if matches!(error, Storage::Busy) {
                            let _ = precommit.set(Err(Refusal::Capacity));
                        }
                    })?;
                }
                let appended = if let Some(witness) = join_witness {
                    tx.append_consultation_join(&facts, &witness)?
                } else if facts.get(parent + 1).is_some_and(|f| {
                    f.subject_kind == connect_durable::session_journal::SUBJECT_TASK_EFFECT
                }) {
                    tx.append_task_session(&facts).inspect_err(|error| {
                        // Busy at the task debit is a proven capacity refusal.
                        // A full submission queue still reports unavailable.
                        if matches!(error, Storage::Busy) {
                            let _ = precommit.set(Err(Refusal::Capacity));
                        }
                    })?
                } else {
                    tx.append_session_facts(&facts)?
                };
                let seq = appended.get(parent).copied().ok_or(Storage::Storage)?;
                // Reserve before the final group boundary. Waiting for the
                // Session shard or a later job cannot age a positive check.
                let check = owner
                    .reserve_membership_commit(&stamp, tick(clock))
                    .map_err(|error| {
                        let _ = precommit.set(Err(error));
                        Storage::Forbidden("withdrawn membership")
                    })?;
                tx.guard_session_commit(move || {
                    let authorized = current();
                    let gate = check(tick(clock), authorized).map(|()| seq);
                    precommit.set(gate).is_ok() && gate.is_ok()
                })?;
                Ok(seq)
            },
            move |outcome| receipt.observe(outcome, journal, handle),
        )
        .map_err(|_| Refusal::Unavailable)?;
    wait.await.map_err(|_| Refusal::Unavailable)?
}

/// Feed an uncertain completion to the production resolver after an actual
/// append or rollback. A zero sequence models a job never admitted to COMMIT.
#[cfg(test)]
pub(super) async fn lost_result(
    writer: &Writer,
    slot: SlotRef,
    stamp: MembershipStamp,
    fact: Fact,
    sequence: i64,
    publish: impl FnOnce(SlotRef, Decision) + Send + 'static,
) -> ResultReply {
    let (reply, wait) = oneshot::channel();
    let receipt = Receipt {
        runtime: writer.runtime.clone(),
        clock: writer.clock,
        stamp,
        slot,
        precommit: Arc::new(if sequence > 0 {
            OnceLock::from(Ok(sequence))
        } else {
            OnceLock::new()
        }),
        facts: Arc::new(vec![fact]),
        parent: 0,
        publish: Some(move |slot, decision, _seq| {
            publish(slot, decision);
            Ok(())
        }),
        loss: Some(host::Loss::new(&writer.host, "call", None)),
        reply: Some(reply),
    };
    receipt.observe(
        Err(Storage::Storage),
        Arc::downgrade(&writer.journal),
        Handle::current(),
    );
    wait.await.map_err(|_| Refusal::Unavailable)?
}
