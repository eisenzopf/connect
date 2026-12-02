//! Finite capacities from the reviewed local orchestration profile. Scope
//! permits travel with an effect through execution and receipt consumption.
use super::OwnerError;
use std::sync::Arc;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

pub(super) const PROCESS_OWNERS: usize = 256;
pub(super) const TENANT_OWNERS: usize = 64;
pub(super) const MAILBOX: usize = 128;
const RESTRICTIVE_HEADROOM: usize = 4;

#[derive(Debug)]
pub(super) struct Budget {
    total: Arc<Semaphore>,
    ordinary: Arc<Semaphore>,
    outbox: Arc<Semaphore>,
    bulk: Arc<Semaphore>,
    maximum: usize,
}
impl Budget {
    fn new(effects: usize, outbox: usize, bulk: usize) -> Self {
        Self {
            total: Arc::new(Semaphore::new(effects)),
            ordinary: Arc::new(Semaphore::new(effects.saturating_sub(RESTRICTIVE_HEADROOM))),
            outbox: Arc::new(Semaphore::new(outbox)),
            bulk: Arc::new(Semaphore::new(bulk)),
            maximum: effects,
        }
    }
    pub(super) fn process() -> Self {
        Self::new(256, 128, 2)
    }
    pub(super) fn tenant() -> Self {
        Self::new(64, 32, 1)
    }
    pub(super) fn owner() -> Self {
        Self::new(32, 16, 2)
    }
    pub(super) fn idle(&self) -> bool {
        self.total.available_permits() == self.maximum
    }
    pub(super) fn effect(
        &self,
        restrictive: bool,
        held: &mut Vec<OwnedSemaphorePermit>,
    ) -> Result<(), OwnerError> {
        let acquire = |s: &Arc<Semaphore>| {
            s.clone()
                .try_acquire_owned()
                .map_err(|_| OwnerError::Capacity)
        };
        held.push(acquire(&self.total)?);
        if !restrictive {
            held.push(acquire(&self.ordinary)?);
        }

        Ok(())
    }
    pub(super) fn bulk_workers(&self) -> Arc<Semaphore> {
        self.bulk.clone()
    }
    pub(super) fn notice(&self) -> Result<OwnedSemaphorePermit, OwnerError> {
        self.outbox
            .clone()
            .try_acquire_owned()
            .map_err(|_| OwnerError::Capacity)
    }
}

#[derive(Debug)]
pub(super) struct Tenant {
    pub owners: Arc<Semaphore>,
    pub budget: Budget,
}
impl Tenant {
    pub(super) fn new() -> Self {
        Self {
            owners: Arc::new(Semaphore::new(TENANT_OWNERS)),
            budget: Budget::tenant(),
        }
    }
}
