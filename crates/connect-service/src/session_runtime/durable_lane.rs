//! The ordered Store worker. An uncertain reservation must keep custody of
//! the same original without stopping another Session's writes. Park that
//! exact job and its settlement together, never a second admission.
use super::*;
use std::collections::{BTreeMap, HashMap};
use tokio::time::{Duration, Instant};

type Name = (SlotRef, OriginalId);

struct Job {
    item: StoreWork,
    attempts: u32,
    settlement: Option<StoreWork>,
}

impl Job {
    fn first(item: StoreWork) -> Self {
        Self {
            item,
            attempts: 0,
            settlement: None,
        }
    }
}

#[derive(Default)]
struct Waiting {
    due: BTreeMap<Instant, Vec<Name>>,
    pending: HashMap<Name, Job>,
    // At most one terminal decision per reserved Live that has not
    // delivered its intent yet. No timer or background scan.
    early: HashMap<Name, StoreWork>,
}

impl Waiting {
    fn park(&mut self, mut job: Job) {
        let StoreWork::Effect(slot, Effect::RecordIntent { original, .. }, _) = &job.item else {
            unreachable!("only a reservation is parked")
        };
        let name = (*slot, original.clone());
        // Retry the same write quickly, then back off while storage is
        // unavailable. No timer when the owner has no uncertain originals.
        let shift = job.attempts.saturating_sub(DURABLE_UNKNOWN_RETRIES).min(8);
        let delay = (DURABLE_RETRY_DELAY * (1 << shift)).min(Duration::from_secs(5));
        job.attempts = job.attempts.saturating_add(1);
        self.due
            .entry(Instant::now() + delay)
            .or_default()
            .push(name.clone());
        self.pending.insert(name, job);
    }

    async fn next(
        &mut self,
        rx: &mut UnboundedReceiver<StoreWork>,
        depths: &Depths,
        stop: &CancellationToken,
    ) -> Option<Job> {
        loop {
            if stop.is_cancelled() {
                return None;
            }
            let deadline = self.due.first_key_value().map(|(at, _)| *at);
            let item = if let Some(at) = deadline {
                // Rotate priority between ready retries and fresh work.
                // An unavailable backlog must not starve another Session.
                tokio::select! {
                    _ = stop.cancelled() => return None,
                    _ = tokio::time::sleep_until(at) => {
                        let mut first = self.due.first_entry()?;
                        let name = first.get_mut().pop()?;
                        if first.get().is_empty() {
                            first.remove();
                        }
                        return self.pending.remove(&name);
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
            depths.store.fetch_sub(1, Ordering::Relaxed);
            let StoreWork::Effect(slot, effect, _) = &item;
            match effect {
                Effect::RecordIntent { original, .. } => {
                    let name = (*slot, original.clone());
                    if self.pending.contains_key(&name) {
                        continue;
                    }
                    let settlement = self.early.remove(&name);
                    return Some(Job {
                        item,
                        attempts: 0,
                        settlement,
                    });
                }
                Effect::Settle { original, .. } => {
                    if let Some(earlier) = self.pending.get_mut(&(*slot, original.clone())) {
                        // Cancellation/expiry while waiting on the original.
                        // Keep its settlement ticket live and ordered after
                        // the accept, even if the Session slot closes.
                        earlier.settlement.get_or_insert(item);
                        continue;
                    }
                }
                _ => {}
            }
            return Some(Job::first(item));
        }
    }
}

pub(super) async fn store_worker(
    owner: std::sync::Weak<SessionRuntime>,
    mut rx: UnboundedReceiver<StoreWork>,
    carriers: Arc<dyn Carriers>,
    depths: Arc<Depths>,
    stop: CancellationToken,
) {
    let mut waiting = Waiting::default();
    let mut settlement = None;
    loop {
        let job = match settlement.take() {
            Some(item) => Job::first(item),
            None => {
                let Some(job) = waiting.next(&mut rx, &depths, &stop).await else {
                    return;
                };
                job
            }
        };
        if stop.is_cancelled() {
            return;
        }
        let StoreWork::Effect(slot, mut effect, mut ticket) = job.item;
        let reservation = matches!(effect, Effect::RecordIntent { .. });
        let mut attempt = 0;
        let outcome = loop {
            let carrier = carriers.clone();
            let written = tokio::task::spawn_blocking(move || {
                let outcome = carrier.durable(slot, &effect, &mut ticket);
                (effect, outcome, ticket)
            })
            .await;
            let Ok((written, outcome, returned)) = written else {
                return;
            };
            effect = written;
            ticket = returned;
            if outcome != DurableOutcome::Unknown
                || reservation
                || attempt >= DURABLE_UNKNOWN_RETRIES
            {
                break outcome;
            }
            attempt += 1;
            tokio::select! { biased;
                _ = stop.cancelled() => return,
                _ = tokio::time::sleep(DURABLE_RETRY_DELAY) => {}
            }
        };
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
            waiting.park(Job {
                item: StoreWork::Effect(slot, effect, ticket),
                attempts: job.attempts,
                settlement: job.settlement,
            });
            continue;
        }
        let Some(owner) = owner.upgrade() else { return };
        owner.durable_done(slot, &effect, outcome);
        // A refused reservation created no obligation to settle. Dropping
        // the ticket here cannot forward a stale cancel to a later owner.
        if outcome == DurableOutcome::Committed {
            settlement = job.settlement;
        }
    }
}
