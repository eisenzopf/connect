//! Local experiment for the single-cut native Session owner. Both modes send
//! the same recipient-local invalidation. The journal remains authoritative.
//! Registration and reliable physical submission run on the control plane.
use crate::Service;
use arc_swap::ArcSwap;
use connect_protocol::{Error, Result};
use std::{
    collections::BTreeMap,
    sync::{
        atomic::{AtomicU64, AtomicUsize, Ordering},
        Arc, Mutex,
    },
};
use tokio::sync::mpsc;

const MAX_PILOT_RECIPIENTS: usize = 32;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SessionUpdateMode {
    Broad,
    Selective,
}

#[derive(Clone)]
struct Listener {
    epoch: u64,
    sender: mpsc::Sender<u64>,
}

/// One signed, current physical subscriber per original participant in this
/// experiment. A slow control reader can queue at most the single owner cut.
pub(crate) struct SessionUpdateReceiver(mpsc::Receiver<u64>);

impl SessionUpdateReceiver {
    pub(crate) async fn changed(&mut self) -> Option<u64> {
        self.0.recv().await
    }
    pub(crate) fn try_changed(&mut self) -> Option<u64> {
        self.0.try_recv().ok()
    }
}

#[derive(Debug, serde::Serialize)]
pub struct SessionUpdateStats {
    pub registered: usize,
    pub considered: usize,
    pub enqueued: usize,
    pub closed: usize,
    pub full: usize,
}

pub struct SessionUpdatePilot {
    conversation: String,
    session: String,
    mode: SessionUpdateMode,
    listeners: ArcSwap<BTreeMap<String, Listener>>,
    registration: Mutex<()>,
    published_revision: AtomicU64,
    considered: AtomicUsize,
    enqueued: AtomicUsize,
    closed: AtomicUsize,
    full: AtomicUsize,
    written: Mutex<BTreeMap<String, u64>>,
    writer_progress: tokio::sync::Notify,
}

impl SessionUpdatePilot {
    fn new(conversation: &str, session: &str, mode: SessionUpdateMode) -> Self {
        Self {
            conversation: conversation.into(),
            session: session.into(),
            mode,
            listeners: ArcSwap::from_pointee(BTreeMap::new()),
            registration: Mutex::new(()),
            published_revision: AtomicU64::new(0),
            considered: AtomicUsize::new(0),
            enqueued: AtomicUsize::new(0),
            closed: AtomicUsize::new(0),
            full: AtomicUsize::new(0),
            written: Mutex::new(BTreeMap::new()),
            writer_progress: tokio::sync::Notify::new(),
        }
    }

    /// Called only after the physical subscription has an accepted, signed
    /// Session membership. No authentication grant is retained in the index.
    pub(crate) fn subscribe(&self, participant: &str, epoch: u64) -> Result<SessionUpdateReceiver> {
        let _writer = self.registration.lock().map_err(|_| Error::storage())?;
        let mut listeners = (**self.listeners.load()).clone();
        listeners.retain(|_, listener| !listener.sender.is_closed());
        if listeners.contains_key(participant) {
            return Err(Error::new(
                "conflict",
                "Session member already has a pilot subscription",
            ));
        }
        if listeners.len() >= MAX_PILOT_RECIPIENTS {
            return Err(Error::new(
                "capacity-exceeded",
                "Session pilot listener capacity reached",
            ));
        }
        let (sender, receiver) = mpsc::channel(1);
        listeners.insert(participant.into(), Listener { epoch, sender });
        self.listeners.store(Arc::new(listeners));
        Ok(SessionUpdateReceiver(receiver))
    }

    /// Invoked after the Session role projection has committed and all SQL and
    /// Core guards are released. Index reads and enqueue never wait for IO,
    /// registrations or another recipient. The payload contains no identities.
    pub(crate) fn committed(
        &self,
        conversation: &str,
        session: &str,
        revision: u64,
        changed_members: [(&str, u64); 3],
    ) {
        if self.conversation != conversation || self.session != session || revision == 0 {
            return;
        }
        if self
            .published_revision
            .fetch_max(revision, Ordering::AcqRel)
            >= revision
        {
            return;
        }
        let listeners = self.listeners.load();
        let enqueue = |listener: &Listener| {
            match listener.sender.try_send(revision) {
                Ok(()) => &self.enqueued,
                Err(mpsc::error::TrySendError::Closed(_)) => &self.closed,
                Err(mpsc::error::TrySendError::Full(_)) => &self.full,
            }
            .fetch_add(1, Ordering::Relaxed);
        };
        match self.mode {
            SessionUpdateMode::Broad => {
                for listener in listeners.values() {
                    self.considered.fetch_add(1, Ordering::Relaxed);
                    enqueue(listener);
                }
            }
            SessionUpdateMode::Selective => {
                for (participant, epoch) in changed_members {
                    self.considered.fetch_add(1, Ordering::Relaxed);
                    if let Some(listener) = listeners.get(participant).filter(|l| l.epoch == epoch)
                    {
                        enqueue(listener);
                    }
                }
            }
        }
    }

    /// Counts current physical registrations and index probes, distinct from
    /// writer acknowledgments and client-observed application payload bytes.
    pub fn stats(&self) -> SessionUpdateStats {
        SessionUpdateStats {
            registered: self
                .listeners
                .load()
                .values()
                .filter(|l| !l.sender.is_closed())
                .count(),
            considered: self.considered.load(Ordering::Relaxed),
            enqueued: self.enqueued.load(Ordering::Relaxed),
            closed: self.closed.load(Ordering::Relaxed),
            full: self.full.load(Ordering::Relaxed),
        }
    }

    pub(crate) fn record_written(&self, participant: &str, revision: u64) {
        let mut written = self.written.lock().unwrap_or_else(|p| p.into_inner());
        let before = written.len();
        written
            .entry(participant.into())
            .and_modify(|last| *last = (*last).max(revision))
            .or_insert(revision);
        if written.len() != before {
            drop(written);
            self.writer_progress.notify_waiters();
        }
    }

    /// Wait for distinct physical recipients. Subscribe before checking
    /// so a completion between the count and the await cannot be lost.
    pub async fn wait_for_writes(&self, recipients: usize) -> BTreeMap<String, u64> {
        loop {
            let ready = self.writer_progress.notified();
            tokio::pin!(ready);
            ready.as_mut().enable();
            {
                let written = self.written.lock().unwrap_or_else(|p| p.into_inner());
                if written.len() >= recipients {
                    return written.clone();
                }
            }
            ready.await;
        }
    }

    pub fn written_revisions(&self) -> BTreeMap<String, u64> {
        self.written
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }
}

impl Service {
    pub fn install_session_updates_pilot(
        &self,
        conversation: &str,
        session: &str,
        mode: SessionUpdateMode,
    ) -> Result<Arc<SessionUpdatePilot>> {
        let runtime = self.canonical_runtime.get().ok_or_else(Error::forbidden)?;
        let pilot = Arc::new(SessionUpdatePilot::new(conversation, session, mode));
        runtime
            .session_update_pilot
            .set(pilot.clone())
            .map_err(|_| Error::new("conflict", "A Session update pilot is already installed"))?;
        Ok(pilot)
    }

    pub(crate) fn session_update_pilot_for_test(
        &self,
        conversation: &str,
        session: &str,
    ) -> Result<Arc<SessionUpdatePilot>> {
        self.canonical_runtime
            .get()
            .and_then(|r| r.session_update_pilot.get())
            .filter(|p| p.conversation == conversation && p.session == session)
            .cloned()
            .ok_or_else(Error::forbidden)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn physical_completion_wait_handles_early_duplicate_and_late_writes() {
        let pilot = SessionUpdatePilot::new("c", "s", SessionUpdateMode::Selective);
        pilot.record_written("first", 7);
        pilot.record_written("first", 6);
        assert_eq!(pilot.wait_for_writes(1).await["first"], 7);
        let wait = pilot.wait_for_writes(2);
        tokio::pin!(wait);
        tokio::select! {
            biased;
            _ = &mut wait => panic!("duplicate writer counted twice"),
            _ = std::future::ready(()) => {}
        }
        pilot.record_written("first", 8);
        pilot.record_written("second", 7);
        let written = tokio::time::timeout(std::time::Duration::from_secs(1), wait)
            .await
            .expect("completion did not wake the reader");
        assert_eq!((written["first"], written["second"]), (8, 7));
    }

    #[test]
    fn signed_owner_pilot_indexes_only_changed_members_and_preserves_scope_epoch_and_replay() {
        for mode in [SessionUpdateMode::Broad, SessionUpdateMode::Selective] {
            let pilot = SessionUpdatePilot::new("c", "s", mode);
            let mut outgoing = pilot.subscribe("outgoing", 1).unwrap();
            let mut incoming = pilot.subscribe("incoming", 1).unwrap();
            let mut readmitted = pilot.subscribe("retained", 2).unwrap();
            let mut unrelated = pilot.subscribe("unrelated", 1).unwrap();
            let changed = [("outgoing", 1), ("incoming", 1), ("retained", 1)];
            pilot.committed("foreign", "s", 8, changed);
            pilot.committed("c", "foreign", 8, changed);
            pilot.committed("c", "s", 0, changed);
            assert_eq!(pilot.stats().considered, 0);
            pilot.committed("c", "s", 8, changed);
            pilot.committed("c", "s", 8, changed);
            assert_eq!(outgoing.try_changed(), Some(8));
            assert_eq!(incoming.try_changed(), Some(8));
            let all = mode == SessionUpdateMode::Broad;
            assert_eq!(readmitted.try_changed(), all.then_some(8));
            assert_eq!(unrelated.try_changed(), all.then_some(8));
            assert_eq!(pilot.stats().considered, if all { 4 } else { 3 });
            assert_eq!(pilot.stats().full, 0);
        }
    }

    #[test]
    fn signed_owner_pilot_bounds_idle_readers_and_queue_without_delaying_healthy_peer() {
        let pilot = SessionUpdatePilot::new("c", "s", SessionUpdateMode::Broad);
        let slow = pilot.subscribe("member0", 1).unwrap();
        let mut fast = pilot.subscribe("member1", 1).unwrap();
        let others: Vec<_> = (2..MAX_PILOT_RECIPIENTS)
            .map(|i| pilot.subscribe(&format!("member{i}"), 1).unwrap())
            .collect();
        assert!(pilot.subscribe("overflow", 1).is_err());
        assert!(pilot.subscribe("member0", 1).is_err());
        let members = [("member0", 1), ("member1", 1), ("member2", 1)];
        pilot.committed("c", "s", 8, members);
        assert_eq!(fast.try_changed(), Some(8));
        pilot.committed("c", "s", 9, members);
        assert_eq!(fast.try_changed(), Some(9));
        assert_eq!(pilot.stats().full, MAX_PILOT_RECIPIENTS - 1);
        drop(slow);
        drop(others);
        assert!(pilot.subscribe("member0", 2).is_ok());
    }
}
