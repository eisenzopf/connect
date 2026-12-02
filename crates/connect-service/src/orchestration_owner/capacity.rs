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

/// Shared across Service installations in this OS process. The weak registry
/// list is for releasing unused slots under quota pressure; owner lookup and
/// operation, worker and drain state stay private to each installation.
#[derive(Debug)]
pub(super) struct Pool {
    pub(super) owners: Arc<Semaphore>,
    pub(super) budget: Budget,
    bulk_pending: Arc<Semaphore>,
    bulk_cleanup: Arc<Semaphore>,
    hash: std::hash::RandomState,
    tenants: Vec<std::sync::Mutex<std::collections::HashMap<String, Arc<Tenant>>>>,
    installations: std::sync::Mutex<Vec<std::sync::Weak<Vec<super::OwnerTable>>>>,
}
impl Pool {
    pub(super) fn new(max_owners: usize) -> Self {
        Self {
            owners: Arc::new(Semaphore::new(max_owners)),
            budget: Budget::process(),
            bulk_pending: Arc::new(Semaphore::new(6)),
            bulk_cleanup: Arc::new(Semaphore::new(2)),
            hash: std::hash::RandomState::new(),
            tenants: (0..super::SHARDS)
                .map(|_| std::sync::Mutex::new(std::collections::HashMap::new()))
                .collect(),
            installations: std::sync::Mutex::new(Vec::new()),
        }
    }
    pub(super) fn production() -> Arc<Self> {
        static PROCESS: std::sync::OnceLock<Arc<Pool>> = std::sync::OnceLock::new();
        PROCESS
            .get_or_init(|| Arc::new(Self::new(PROCESS_OWNERS)))
            .clone()
    }
    pub(super) fn bulk_admission(
        &self,
        restrictive: bool,
    ) -> Result<OwnedSemaphorePermit, OwnerError> {
        let slots = if restrictive {
            &self.bulk_cleanup
        } else {
            &self.bulk_pending
        };
        slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| OwnerError::Capacity)
    }
    pub(super) fn register(&self, shards: &Arc<Vec<super::OwnerTable>>) {
        let mut tables = self.installations.lock().expect("quota registry poisoned");
        tables.retain(|table| table.strong_count() > 0);
        tables.push(Arc::downgrade(shards));
    }
    pub(super) fn reclaim_idle(&self) {
        let installations: Vec<_> = self
            .installations
            .lock()
            .expect("quota registry poisoned")
            .iter()
            .filter_map(std::sync::Weak::upgrade)
            .collect();
        for installation in installations {
            for shard in installation.iter() {
                shard
                    .lock()
                    .expect("owner registry poisoned")
                    .retain(|_, owner| {
                        Arc::strong_count(owner) > 1
                            || owner.active.load(std::sync::atomic::Ordering::Acquire) != 0
                            || !owner.budget.idle()
                    });
            }
        }
    }
    pub(super) fn tenant(&self, id: &str) -> Arc<Tenant> {
        use std::hash::BuildHasher;
        let mut entries = self.tenants[self.hash.hash_one(id) as usize % super::SHARDS]
            .lock()
            .expect("tenant budget registry poisoned");
        if let Some(tenant) = entries.get(id) {
            return tenant.clone();
        }
        // A blocking worker or retained completion may survive the registry
        // that issued it. Keep its tenant's original permits accounted for.
        entries.retain(|_, t| {
            Arc::strong_count(t) > 1
                || !t.budget.idle()
                || t.owners.available_permits() != TENANT_OWNERS
        });
        let tenant = Arc::new(Tenant::new());
        entries.insert(id.to_owned(), tenant.clone());
        tenant
    }
}
