//! Control-plane index for established routes. Packet owners retain the epoch,
//! not an entry in this index or a read guard from the initial authorization.
use super::{Epoch, MAX_PUBLICATIONS};
use crate::{InstallationOwnership, Store};
use connect_protocol::{Error, Result};
use rusqlite::Connection;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex, Weak,
};

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Key {
    relation: String,
    id: String,
    subject: Option<String>,
}
impl Key {
    pub(crate) fn new(relation: &str, id: &str, subject: Option<&str>) -> Self {
        Self {
            relation: relation.into(),
            id: id.into(),
            subject: subject.map(str::to_owned),
        }
    }
}

type Recheck = dyn Fn(&Store, &Connection, &Arc<InstallationOwnership>) -> Result<()> + Send + Sync;

pub(crate) struct Route {
    pub(crate) epoch: Epoch,
    active: AtomicBool,
    recheck: Box<Recheck>,
}
impl Route {
    pub(crate) fn new(
        epoch: Epoch,
        active: bool,
        recheck: impl Fn(&Store, &Connection, &Arc<InstallationOwnership>) -> Result<()>
            + Send
            + Sync
            + 'static,
    ) -> Arc<Self> {
        if !active {
            epoch.suspend();
        }
        Arc::new(Self {
            epoch,
            active: AtomicBool::new(active),
            recheck: Box::new(recheck),
        })
    }
    pub(crate) fn can_activate(&self) -> bool {
        self.epoch.lifetime_current() && !self.epoch.is_revoked()
    }
    pub(crate) fn activate_committed(&self) {
        self.active.store(true, Ordering::Release);
        self.epoch.resume();
    }
    pub(crate) fn reconcile(
        &self,
        store: &Store,
        connection: &Connection,
        owner: &Arc<InstallationOwnership>,
    ) {
        match (self.recheck)(store, connection, owner) {
            Ok(()) => self.epoch.resume(),
            Err(_) => self.epoch.revoke(),
        }
    }
}
impl Drop for Route {
    fn drop(&mut self) {
        self.epoch.revoke();
    }
}
#[derive(Default)]
struct Entries {
    routes: Vec<Weak<Route>>,
    by_key: BTreeMap<Key, Vec<Weak<Route>>>,
}
#[derive(Default)]
pub(crate) struct Index(Mutex<Entries>);
impl Index {
    pub(crate) fn insert(&self, keys: BTreeSet<Key>, route: &Arc<Route>) -> Result<()> {
        let mut entries = self.0.lock().map_err(|_| Error::storage())?;
        entries.routes.retain(|route| route.strong_count() > 0);
        if entries.routes.len() >= MAX_PUBLICATIONS {
            return Err(Error::new(
                "capacity-exceeded",
                "Established media capacity exceeded",
            ));
        }
        // Run cleanup at the existing route capacity, off packet execution.
        if entries.by_key.len() >= MAX_PUBLICATIONS * 8 {
            entries.by_key.retain(|_, routes| {
                routes.retain(|route| route.strong_count() > 0);
                !routes.is_empty()
            });
        }
        let route = Arc::downgrade(route);
        entries.routes.push(route.clone());
        for key in keys {
            let registered = entries.by_key.entry(key).or_default();
            registered.retain(|route| route.strong_count() > 0);
            registered.push(route.clone());
        }
        Ok(())
    }
    pub(crate) fn suspend(
        &self,
        keys: &BTreeSet<Key>,
        suspended: &mut Vec<Arc<Route>>,
    ) -> Result<()> {
        let entries = self.0.lock().map_err(|_| Error::storage())?;
        let mut seen = BTreeSet::new();
        for key in keys {
            for route in entries
                .by_key
                .get(key)
                .into_iter()
                .flatten()
                .filter_map(Weak::upgrade)
            {
                if route.active.load(Ordering::Acquire)
                    && seen.insert(Arc::as_ptr(&route) as usize)
                    && route.epoch.suspend()
                {
                    suspended.push(route);
                }
            }
        }
        Ok(())
    }
}
