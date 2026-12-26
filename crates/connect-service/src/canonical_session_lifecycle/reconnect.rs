//! Register before recovery, then sleep until a relevant commit, exact deadline
//! or failed-turn retry. Never sweep active Sessions just because time passed.
mod agenda;
mod inputs;
mod resident;
#[cfg(test)]
mod tests;

use crate::canonical_runtime::Runtime;
use agenda::{Agenda, Job};
use connect_protocol::{Error, Result};
use connect_store::{Store, StoreChangeSignal};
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
            runtime: Arc::downgrade(self).into(),
            agenda: Agenda::default(),
            claims: HashSet::new(),
            cursor: String::new(),
            resident: Default::default(),
            recover_again: false,
            #[cfg(test)]
            trace: None,
        };
        let executor = tokio::runtime::Handle::try_current().map_err(|_| Error::storage())?;
        self.ensure_session_owner();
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
    runtime: crate::back_reference::BackRef<Runtime>,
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
        // Capture the event queue, never a strong Runtime reference, while idle.
        let _subscription = &self.store;
        let delivery = self
            .runtime
            .upgrade()
            .and_then(|runtime| runtime.membership_writer().ok().map(|w| w.delivery.clone()));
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
                session=async{
                    if let Some(owner)=&delivery {owner.next_session().await}
                    else {std::future::pending::<Option<String>>().await}
                }=>{
                    if let Some(session)=session {self.agenda.arm(Job::Recheck(session),now());}
                    else {return}
                },
                _=async { if let Some(wait)=delay {tokio::time::sleep(wait).await;} else {std::future::pending::<()>().await;} }=>{},
            }
        }
    }

    async fn seed(&mut self, ready: &mut BTreeSet<String>) {
        #[cfg(test)]
        if let Some(trace) = &self.trace {
            let _ = trace.send(Job::Seed);
        }
        let Some(runtime) = self.runtime.upgrade() else {
            return;
        };
        if let Err(error) = runtime.activate_memberships().await {
            tracing::error!(target:"connect_service::membership",code=%error.code,"Session activation did not establish a complete journal replay");
            self.stop.cancel();
            return;
        }
        if self.resident.request() {
            self.agenda.arm(Job::ResidentRecovery, now());
        }
        ready.extend(self.claims.iter().cloned());
    }

    async fn recheck(&mut self, sid: String) {
        let job = Job::Recheck(sid.clone());
        #[cfg(test)]
        if let Some(trace) = &self.trace {
            let _ = trace.send(job.clone());
        }
        self.agenda.cancel(&job);
        self.claims.remove(&sid);
        let Some(runtime) = self.runtime.upgrade() else {
            return;
        };
        let Ok(writer) = runtime.membership_writer() else {
            return;
        };
        if writer.delivery.directory(&sid).is_none() {
            return;
        }
        match writer.reconcile_session(&runtime, &sid).await {
            Ok(()) => {
                if writer.delivery.deadline(&sid).is_some() {
                    self.claims.insert(sid.clone());
                }
                if writer.views.session(&sid).is_some_and(|s| {
                    matches!(
                        s.state.as_str(),
                        "ended" | "cancelled" | "failed" | "rejected"
                    )
                }) {
                    self.cleanup(sid).await;
                }
            }
            Err(error) => {
                tracing::warn!(target:"connect_service::membership",code=error.code(),"Session lifecycle event refused");
            }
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
