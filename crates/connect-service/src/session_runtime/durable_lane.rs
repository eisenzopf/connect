//! The ordered Store worker. An uncertain reservation must keep custody of
//! the same original without stopping another Session's writes. Park that
//! exact job and its settlement together, never a second admission.
use super::*;
use connect_durable::WriteProgress;
use std::collections::{BTreeMap, HashMap};

type Name = (SlotRef, OriginalId);

struct Job {
    item: StoreWork,
    settlement: Option<StoreWork>,
    early_decision: bool,
}

impl Job {
    fn first(item: StoreWork) -> Self {
        Self {
            item,
            settlement: None,
            early_decision: false,
        }
    }
}

#[derive(Default)]
struct Waiting {
    // A single progress subscription covers the whole lane. Queue order is
    // also sample order because the lane executes one reservation at a time.
    next_id: u64,
    order: BTreeMap<u64, (Name, u64)>,
    pending: HashMap<Name, (u64, Job)>,
    // At most one terminal decision per reserved Live that has not
    // delivered its intent yet. No timer or background scan.
    early: HashMap<Name, StoreWork>,
}

impl Waiting {
    fn park(&mut self, job: Job, observed: u64) {
        let StoreWork::Effect(slot, Effect::RecordIntent { original, .. }, _) = &job.item else {
            unreachable!("only a reservation is parked")
        };
        let name = (*slot, original.clone());
        self.next_id += 1;
        self.order.insert(self.next_id, (name.clone(), observed));
        self.pending.insert(name, (self.next_id, job));
    }

    fn take(&mut self, name: &Name) -> Option<Job> {
        let (id, job) = self.pending.remove(name)?;
        self.order.remove(&id);
        Some(job)
    }

    async fn next(
        &mut self,
        rx: &mut UnboundedReceiver<StoreWork>,
        depths: &Depths,
        stop: &CancellationToken,
        progress: Option<&WriteProgress>,
    ) -> Option<Job> {
        loop {
            if stop.is_cancelled() {
                return None;
            }
            let before = self.order.first_key_value().map(|(_, (_, n))| *n);
            let item = if let Some((writer, observed)) = progress.zip(before) {
                // Wait for a commit newer than the oldest attempt. This
                // includes a lost reply, even when it raced registration.
                // A rollback cannot wake itself. Rotate with fresh work.
                tokio::select! {
                    _ = stop.cancelled() => return None,
                    _ = writer.after(observed) => {
                        let (_, (name, _)) = self.order.first_key_value()?;
                        let name = name.clone();
                        return self.take(&name);
                    }
                    item = rx.recv() => item?,
                }
            } else {
                tokio::select! {
                    biased;
                    _ = stop.cancelled() => return None,
                    item = rx.recv() => item?,
                }
            };
            if let StoreWork::Wake(slot, original) = item {
                let name = (slot, original);
                depths
                    .waking
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .remove(&name);
                if let Some(job) = self.take(&name) {
                    return Some(job);
                }
                continue;
            }
            depths.store.fetch_sub(1, Ordering::Relaxed);
            if matches!(item, StoreWork::Resume(..)) {
                return Some(Job::first(item));
            }
            let StoreWork::Effect(slot, effect, _) = &item else {
                unreachable!()
            };
            match effect {
                Effect::RecordIntent { original, .. } => {
                    let name = (*slot, original.clone());
                    if self.pending.contains_key(&name) {
                        continue;
                    }
                    let settlement = self.early.remove(&name);
                    return Some(Job {
                        item,
                        early_decision: settlement.is_some(),
                        settlement,
                    });
                }
                Effect::Settle { original, .. } => {
                    let name = (*slot, original.clone());
                    if let Some((_, earlier)) = self.pending.get_mut(&name) {
                        // Cancellation or expiry is a one-shot reason to
                        // resolve an uncertain intent, even while idle. Keep
                        // the original ticket through another lost reply.
                        if earlier.settlement.is_some() {
                            continue;
                        }
                        earlier.settlement = Some(item);
                        return self.take(&name);
                    }
                }
                _ => {}
            }
            return Some(Job::first(item));
        }
    }
}

pub(super) async fn store_worker(
    owner: crate::back_reference::BackRef<SessionRuntime>,
    mut rx: UnboundedReceiver<StoreWork>,
    carriers: Arc<dyn Carriers>,
    depths: Arc<Depths>,
    stop: CancellationToken,
) {
    let progress = carriers.progress();
    let mut waiting = Waiting::default();
    let mut follow_up: Option<Job> = None;
    loop {
        let job = match follow_up.take() {
            Some(item) => item,
            None => {
                let Some(job) = waiting
                    .next(&mut rx, &depths, &stop, progress.as_deref())
                    .await
                else {
                    return;
                };
                job
            }
        };
        if stop.is_cancelled() {
            return;
        }
        if let StoreWork::Resume(original, accepted) = job.item {
            let carrier = carriers.clone();
            let stopped = stop.clone();
            if tokio::task::spawn_blocking(move || {
                if !stopped.is_cancelled() {
                    carrier.resume_finish(original, *accepted);
                }
            })
            .await
            .is_err()
            {
                return;
            }
            continue;
        }
        let StoreWork::Effect(slot, effect, mut ticket) = job.item else {
            unreachable!("a wake never creates a job")
        };
        let reservation = matches!(effect, Effect::RecordIntent { .. });
        let observed = progress.as_ref().map_or(0, |p| p.generation());
        let carrier = carriers.clone();
        let written = tokio::task::spawn_blocking(move || {
            let outcome = carrier.durable(slot, &effect, &mut ticket);
            (effect, outcome, ticket)
        })
        .await;
        let Ok((effect, outcome, ticket)) = written else {
            return;
        };
        // Finish owns its own exact pending ticket and readiness signal.
        // Only a missing admission reply is parked on this lane.
        if outcome == DurableOutcome::AwaitingIntent {
            if let Effect::Settle { original, .. } = &effect {
                waiting
                    .early
                    .entry((slot, original.clone()))
                    .or_insert(StoreWork::Effect(slot, effect, ticket));
            }
            continue;
        }
        if reservation && outcome == DurableOutcome::Unknown {
            let unresolved = Job {
                item: StoreWork::Effect(slot, effect, ticket),
                settlement: job.settlement,
                early_decision: false,
            };
            if job.early_decision {
                // The withdrawal already arrived before the reservation.
                // Consume it once, just like Settle arriving after parking.
                follow_up = Some(unresolved);
            } else {
                waiting.park(unresolved, observed);
            }
            continue;
        }
        let Some(owner) = owner.upgrade() else { return };
        owner.durable_done(slot, &effect, outcome);
        // A refused reservation created no obligation to settle. Dropping
        // the ticket here cannot forward a stale cancel to a later owner.
        if outcome == DurableOutcome::Committed {
            follow_up = job.settlement.map(Job::first);
        }
    }
}
