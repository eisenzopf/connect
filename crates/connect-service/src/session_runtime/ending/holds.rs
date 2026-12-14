//! A committed DeviceSignal can lose its outcome before Core can even be
//! read. Admission stays closed from that commit through terminal publication.
//! Dropping the worker cannot declare success or transfer the obligation.
use super::UnresolvedEnds;
use connect_durable::{self as durable, OpKey};
use connect_protocol::{Error, Result};
use connect_session_runtime::{Runtime, RuntimeError, SessionId, SessionKey, SlotRef};
use std::{
    collections::{hash_map::Entry, HashMap},
    hash::{BuildHasher, RandomState},
    sync::{Arc, Mutex},
};

type Shard = Mutex<HashMap<SessionId, OpKey>>;

#[derive(Default)]
pub(crate) struct EndHolds {
    recovered: Arc<UnresolvedEnds>,
    hash: RandomState,
    live: [Shard; 32],
}

/// Only the accepting worker can complete this hold. It is never restored
/// from an operation ID or handed to a retry.
pub(super) struct Issued {
    owner: Arc<EndHolds>,
    session: SessionId,
    op: OpKey,
    ticket: Arc<durable::Accepted>,
}

impl EndHolds {
    pub(crate) fn new(recovered: Arc<UnresolvedEnds>) -> Arc<Self> {
        Arc::new(Self {
            recovered,
            ..Self::default()
        })
    }

    fn shard(&self, session: &SessionId) -> &Shard {
        &self.live[self.hash.hash_one(session) as usize % self.live.len()]
    }

    pub(super) fn blocks(&self, session: &SessionId) -> Result<bool> {
        Ok(self.recovered.contains(session)
            || self
                .shard(session)
                .lock()
                .map_err(|_| Error::storage())?
                .contains_key(session))
    }

    /// Serialize slot creation with issue. Neither path runs a carrier,
    /// awaits an effect or reads the Store while holding this lock.
    pub(crate) fn open(
        &self,
        runtime: &Runtime,
        key: SessionKey,
    ) -> std::result::Result<SlotRef, RuntimeError> {
        let live = self
            .shard(&key.session)
            .lock()
            .map_err(|_| RuntimeError::Poisoned)?;
        if self.recovered.contains(&key.session) || live.contains_key(&key.session) {
            return Err(RuntimeError::Stale);
        }
        runtime.open(key)
    }

    /// Keep both cold activation and fresh enrollment behind the same
    /// pending-end fence as ordinary attachment installation. No journal
    /// call or asynchronous work may run inside this short publication.
    pub(crate) fn publish_membership(
        &self,
        session: &SessionId,
        publish: &mut dyn FnMut() -> std::result::Result<
            SlotRef,
            connect_session_runtime::membership::Refusal,
        >,
    ) -> std::result::Result<SlotRef, connect_session_runtime::membership::Refusal> {
        use connect_session_runtime::membership::Refusal;
        let live = self
            .shard(session)
            .lock()
            .map_err(|_| Refusal::Unavailable)?;
        if self.recovered.contains(session) || live.contains_key(session) {
            return Err(Refusal::Ended);
        }
        publish()
    }

    /// Stage the hold inside the accepting job. The result can be dropped
    /// by the writer itself if its original future disappears before wake.
    pub(super) fn prepare(
        self: &Arc<Self>,
        grant: &connect_store::RuntimeSessionEnd,
        handle: durable::Accepted,
    ) -> durable::Result<(Arc<durable::Accepted>, Issued)> {
        grant.verify_original(&handle)?;
        let handle = Arc::new(handle);
        let issued = self
            .issue(&grant.session().id, handle.clone())
            .map_err(|_| durable::Error::Conflict("Session end hold unavailable"))?;
        Ok((handle, issued))
    }

    fn issue(self: &Arc<Self>, sid: &str, ticket: Arc<durable::Accepted>) -> Result<Issued> {
        let op = ticket.op();
        let session = SessionId::new(sid).map_err(|_| Error::forbidden())?;
        let mut live = self.shard(&session).lock().map_err(|_| Error::storage())?;
        if self.recovered.contains(&session) {
            return Err(Error::forbidden());
        }
        let Entry::Vacant(cell) = live.entry(session.clone()) else {
            return Err(Error::new("conflict", "Session end already issued"));
        };
        cell.insert(op);
        Ok(Issued {
            owner: self.clone(),
            session,
            op,
            ticket,
        })
    }
}

impl Issued {
    pub(super) fn matches(&self, owner: &Arc<EndHolds>, sid: &str, op: OpKey) -> bool {
        self.ticket.session_end_committed()
            && self.op == op
            && self.session.as_str() == sid
            && Arc::ptr_eq(owner, &self.owner)
    }

    pub(super) fn release(self, op: OpKey) -> Result<()> {
        if !self.ticket.session_end_committed() {
            return Err(Error::forbidden());
        }
        self.remove(op)
    }

    fn remove(&self, op: OpKey) -> Result<()> {
        let mut live = self
            .owner
            .shard(&self.session)
            .lock()
            .map_err(|_| Error::storage())?;
        if self.op != op || live.get(&self.session) != Some(&op) {
            return Err(Error::forbidden());
        }
        live.remove(&self.session);
        Ok(())
    }
}

impl Drop for Issued {
    fn drop(&mut self) {
        // A committed attempt remains blocked even when no receiver ever
        // observes the writer's wake. Only terminal proof can release it.
        if !self.ticket.session_end_committed() {
            let _ = self.remove(self.op);
        }
    }
}
