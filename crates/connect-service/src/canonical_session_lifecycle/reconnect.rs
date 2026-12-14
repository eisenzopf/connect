//! Register before recovery, then sleep until a relevant commit, exact deadline
//! or failed-turn retry. Never sweep active Sessions just because time passed.
mod agenda;
mod inputs;
mod resident;
#[cfg(test)]
mod tests;

use crate::canonical_runtime::Runtime;
use crate::runtime_retention::{spawn_blocking, Kind};
use agenda::{Agenda, Job};
use connect_protocol::{Error, Result};
use connect_store::{Reconnect, Store, StoreChangeSignal};
use inputs::Inputs;
use std::collections::{BTreeSet, HashSet};
use std::sync::{Arc, Weak};
use std::time::Duration;
use tokio_util::sync::CancellationToken;

impl Runtime {
    pub(crate) fn install_session_reconnect_worker(self: &Arc<Self>) -> Result<()> {
        let mut worker = self
            .session_reconnect_worker
            .lock()
            .map_err(|_| Error::storage())?;
        if worker.is_some() {
            return Err(Error::new(
                "conflict",
                "Session reconnect worker already installed",
            ));
        }
        let store = self.media.store.clone();
        let (inputs, rx) = Inputs::new(4096);
        let signal: Arc<dyn StoreChangeSignal> = inputs.clone();
        store.register_store_changes(&signal)?;
        let mut worker_state = Worker {
            store,
            inputs,
            rx,
            stop: self.stop.clone(),
            runtime: Arc::downgrade(self),
            agenda: Agenda::default(),
            claims: HashSet::new(),
            cursor: String::new(),
            resident: Default::default(),
            recover_again: false,
            #[cfg(test)]
            trace: None,
        };
        let executor = tokio::runtime::Handle::try_current().map_err(|_| Error::storage())?;
        *worker = Some(executor.spawn(async move {
            worker_state.run().await;
        }));
        Ok(())
    }
}

fn now() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

struct Worker {
    store: Arc<Store>,
    inputs: Arc<Inputs>,
    rx: tokio::sync::mpsc::Receiver<String>,
    stop: CancellationToken,
    runtime: Weak<Runtime>,
    agenda: Agenda,
    claims: HashSet<String>,
    cursor: String,
    resident: resident::Sweep,
    recover_again: bool,
    #[cfg(test)]
    trace: Option<tokio::sync::mpsc::UnboundedSender<Job>>,
}

impl Worker {
    async fn run(&mut self) {
        self.agenda.arm(Job::Seed, now());
        loop {
            if self.stop.is_cancelled() {
                return;
            }
            if self.inputs.recover() {
                // Active-only startup recovery cannot find already-ended
                // owners whose precise terminal notification was dropped.
                if self.resident.request() {
                    self.agenda.arm(Job::ResidentRecovery, now());
                }
                if self.cursor.is_empty() {
                    self.agenda.arm(Job::Seed, now());
                } else {
                    self.recover_again = true;
                }
            }
            let mut ready = BTreeSet::new();
            // Only unexpired claims can preserve an otherwise absent peer.
            if self.inputs.authority() {
                ready.extend(self.claims.iter().cloned());
            }
            for _ in 0..128 {
                let Ok(sid) = self.rx.try_recv() else {
                    break;
                };
                ready.insert(sid);
            }
            let at = now();
            for _ in 0..128 {
                let Some(job) = self.agenda.due(at) else {
                    break;
                };
                match job {
                    Job::Recheck(id) => {
                        ready.insert(id);
                    }
                    Job::Cleanup(id) => self.cleanup(id).await,
                    Job::ResidentRecovery => {
                        self.recover_residents(&mut ready).await;
                        break;
                    }
                    Job::Seed => {
                        self.seed(&mut ready).await;
                        break;
                    }
                }
            }
            if !ready.is_empty() {
                for sid in ready {
                    if self.stop.is_cancelled() {
                        return;
                    }
                    self.recheck(sid).await;
                }
                continue;
            }
            let delay = self.agenda.delay(now());
            tokio::select! {
                biased;
                _=self.stop.cancelled()=>return,
                _=self.inputs.wake.notified()=>{},
                _=async { if let Some(wait)=delay {tokio::time::sleep(wait).await;} else {std::future::pending::<()>().await;} }=>{},
            }
        }
    }

    async fn seed(&mut self, ready: &mut BTreeSet<String>) {
        #[cfg(test)]
        if let Some(trace) = &self.trace {
            let _ = trace.send(Job::Seed);
        }
        let store = self.store.clone();
        let after = self.cursor.clone();
        let Ok(Ok(ids)) =
            spawn_blocking(Kind::ReconnectScan, move || store.reconnect_seed(&after)).await
        else {
            self.agenda.arm(Job::Seed, now() + 1000);
            return;
        };
        if let Some(id) = ids.last() {
            self.cursor = id.clone();
            ready.extend(ids);
            self.agenda.arm(Job::Seed, now());
        } else {
            self.cursor.clear();
            if std::mem::take(&mut self.recover_again) {
                self.agenda.arm(Job::Seed, now());
            }
        }
    }

    async fn recheck(&mut self, sid: String) {
        let job = Job::Recheck(sid.clone());
        #[cfg(test)]
        if let Some(trace) = &self.trace {
            let _ = trace.send(job.clone());
        }
        self.agenda.cancel(&job);
        self.claims.remove(&sid);
        let store = self.store.clone();
        let id = sid.clone();
        match spawn_blocking(Kind::ReconnectReconcile, move || {
            store.reconnect_observation(&id)
        })
        .await
        {
            Ok(Ok((Reconnect::Idle, closed))) => {
                if let (Some(conversation), Some(runtime)) = (closed, self.runtime.upgrade()) {
                    runtime.terminal_session(&conversation, &sid);
                }
            }
            Ok(Ok((Reconnect::At { millis, claim }, _))) => {
                if claim {
                    self.claims.insert(sid);
                }
                self.agenda.arm(job, millis);
            }
            Ok(Ok((Reconnect::Ended { conversation }, _))) => {
                if let Some(runtime) = self.runtime.upgrade() {
                    runtime.terminal_session(&conversation, &sid);
                }
                self.cleanup(sid).await
            }
            _ => self.agenda.arm(job, now() + 250),
        }
    }

    async fn cleanup(&mut self, sid: String) {
        let Some(runtime) = self.runtime.upgrade() else {
            return;
        };
        if let Ok(mut audiences) = runtime.consultation_audiences.lock() {
            audiences.retain(|_, a| a.session != sid);
        }
        let id = rvoip_core::ids::SessionId::from_string(sid.clone());
        if runtime.core.session(&id).is_some() {
            let ended = tokio::select! {
                biased;
                _=self.stop.cancelled()=>return,
                result=tokio::time::timeout(Duration::from_secs(2),runtime.core.end_session(id,rvoip_core::adapter::EndReason::Normal))=>result,
            };
            if !matches!(ended, Ok(Ok(()))) {
                self.agenda.arm(Job::Cleanup(sid), now() + 1000);
            }
        }
    }
}
