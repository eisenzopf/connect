//! Control-plane index for established routes. Packet owners retain the epoch,
//! not an entry in this index or a read guard from the initial authorization.
use super::{Epoch, MAX_PUBLICATIONS};
use crate::{InstallationOwnership, Store};
use connect_protocol::{Error, Result};
use rusqlite::Connection;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, Weak};

#[derive(Clone, Debug, Hash, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Key {
    relation: String,
    id: String,
    subject: Option<String>,
    format: Option<(String, Option<String>)>,
}
impl Key {
    pub(crate) fn membership_session(&self) -> Option<&str> {
        matches!(
            self.relation.as_str(),
            "session" | "session-participant" | "session-audience" | "session-view"
        )
        .then_some(&self.id)
    }
    pub(crate) fn observed_session(&self) -> Option<&str> {
        (self.relation == "session-observation").then_some(&self.id)
    }
    pub(crate) fn enrollment_session(&self) -> Option<&str> {
        matches!(
            self.relation.as_str(),
            "owner-session" | "native-enrollment"
        )
        .then_some(&self.id)
    }
    pub(crate) fn endpoint_id(&self) -> Option<&str> {
        (self.relation == "endpoint").then_some(&self.id)
    }

    /// Endpoint, transport, device and the device's tenant and identity.
    pub(crate) fn native_endpoint(&self) -> Result<Option<(&str, &str, String, (String, String))>> {
        let Some(transport) = self.relation.strip_prefix("native-endpoint:") else {
            return Ok(None);
        };
        let (device, tenant, identity) =
            serde_json::from_str(self.subject.as_deref().unwrap_or_default())
                .map_err(|_| Error::storage())?;
        Ok(Some((&self.id, transport, device, (tenant, identity))))
    }

    pub(crate) fn telephone_credential(id: &str) -> Self {
        Self::new("sip-route-credential", id, None)
    }

    pub(crate) fn affected_telephone_credential(&self) -> Option<Self> {
        (self.relation == "credential").then(|| Self::telephone_credential(&self.id))
    }

    pub(crate) fn native_physical_credential(id: &str) -> Self {
        Self::new("native-physical-credential", id, None)
    }

    pub(crate) fn native_media_credential(id: &str) -> Self {
        Self::new("native-media-credential", id, None)
    }

    pub(crate) fn affected_native_physical(&self) -> Option<Self> {
        (self.relation == "credential").then(|| Self::native_physical_credential(&self.id))
    }

    /// Preserve ordinary invalidation for every command. A direct listener
    /// may retain custody and a signal-only edit can also keep media.
    /// A second, broader loss in the same transaction always wins.
    pub(crate) fn normalize_credentials(
        changes: &mut BTreeSet<Self>,
    ) -> (BTreeSet<Self>, BTreeSet<Self>) {
        let markers = changes
            .extract_if(.., |k| {
                k.relation == "credential"
                    && matches!(
                        k.subject.as_deref(),
                        Some(
                            "dtmf-only"
                                | "dtmf-and-native"
                                | "native-operations"
                                | "native-signals"
                        )
                    )
            })
            .collect::<Vec<_>>();
        let (mut sip, mut native) = (BTreeSet::new(), BTreeSet::new());
        for mut key in markers {
            let marker = key.subject.take();
            // The media witness also holds the physical pin. A wider edit
            // that leaves the listener in place must still end media.
            if marker.as_deref() == Some("native-operations") {
                changes.insert(Self::native_media_credential(&key.id));
            }
            if !changes.insert(key.clone()) {
                sip.remove(&key);
                native.remove(&key);
                continue;
            }
            if matches!(marker.as_deref(), Some("dtmf-only" | "dtmf-and-native")) {
                sip.insert(key.clone());
            }
            if matches!(
                marker.as_deref(),
                Some("native-operations" | "dtmf-and-native" | "native-signals")
            ) {
                native.insert(key);
            }
        }
        (sip, native)
    }

    /// Facts a signed peer's credential binding is derived from.
    pub(crate) fn peer_binding(&self) -> bool {
        matches!(
            self.relation.as_str(),
            "identity" | "credential" | "enrollment" | "signing-key" | "device"
        )
    }

    pub(crate) fn movement_session(&self) -> Option<&str> {
        (self.relation == "owner-move").then_some(&self.id)
    }

    pub(crate) fn owner_move(&self, session: &str) -> Option<&str> {
        (self.relation == "owner-move" && self.id == session)
            .then_some(self.subject.as_deref())
            .flatten()
    }

    /// Access to content that was already given to a model.
    pub(crate) fn given_content(cid: &str) -> Self {
        Self::new("given-content", cid, None)
    }

    /// One public assistant instance and every update it received.
    pub(crate) fn assistant_context(instance: &str) -> Self {
        Self::new("assistant-context", instance, None)
    }

    /// The same as `given_content`, for a journal fact that names its Conversation by row key.
    /// Without one it concerns every Conversation.
    pub(crate) fn room_content(room: Option<i64>) -> Self {
        let id = room.map_or_else(|| "*".to_owned(), |room| room.to_string());
        Self::new("room-content", &id, None)
    }

    pub(crate) fn new(relation: &str, id: &str, subject: Option<&str>) -> Self {
        Self {
            relation: relation.into(),
            id: id.into(),
            subject: subject.map(str::to_owned),
            format: None,
        }
    }
    pub(crate) fn rtp(
        relation: &str,
        id: &str,
        subject: Option<&str>,
        medium: &str,
        codec: Option<&str>,
    ) -> Self {
        Self {
            format: Some((medium.to_owned(), codec.map(str::to_owned))),
            ..Self::new(relation, id, subject)
        }
    }
}

type Recheck = dyn Fn(&Store, &Connection, &Arc<InstallationOwnership>) -> Result<()> + Send + Sync;

pub(crate) struct Route {
    pub(crate) epoch: Epoch,
    recheck: Box<Recheck>,
}
impl Route {
    pub(crate) fn new(
        epoch: Epoch,
        recheck: impl Fn(&Store, &Connection, &Arc<InstallationOwnership>) -> Result<()>
            + Send
            + Sync
            + 'static,
    ) -> Arc<Self> {
        Arc::new(Self {
            epoch,
            recheck: Box::new(recheck),
        })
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
impl Entries {
    fn list(&mut self, keys: impl IntoIterator<Item = Key>, route: &Weak<Route>) {
        for key in keys {
            let registered = self.by_key.entry(key).or_default();
            registered.retain(retains_authority);
            registered.push(route.clone());
        }
    }
}
#[derive(Default)]
pub(crate) struct Index(Mutex<Entries>);
fn retains_authority(route: &Weak<Route>) -> bool {
    route
        .upgrade()
        .is_some_and(|route| !route.epoch.is_terminal())
}

impl Index {
    pub(crate) fn insert(&self, keys: BTreeSet<Key>, route: &Arc<Route>) -> Result<()> {
        let mut entries = self.0.lock().map_err(|_| Error::storage())?;
        entries.routes.retain(retains_authority);
        if entries.routes.len() >= MAX_PUBLICATIONS {
            return Err(Error::new(
                "capacity-exceeded",
                "Established media capacity exceeded",
            ));
        }
        // Run cleanup at the existing route capacity, off packet execution.
        if entries.by_key.len() >= MAX_PUBLICATIONS * 8 {
            entries.by_key.retain(|_, routes| {
                routes.retain(retains_authority);
                !routes.is_empty()
            });
        }
        let route = Arc::downgrade(route);
        entries.routes.push(route.clone());
        entries.list(keys, &route);
        Ok(())
    }

    /// An installed route now also depends on these keys.
    pub(crate) fn extend(
        &self,
        keys: impl IntoIterator<Item = Key>,
        route: &Arc<Route>,
    ) -> Result<()> {
        let mut entries = self.0.lock().map_err(|_| Error::storage())?;
        entries.list(keys, &Arc::downgrade(route));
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
                if seen.insert(Arc::as_ptr(&route) as usize) && route.epoch.suspend() {
                    suspended.push(route);
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::media_authorization::{
        AtomicU64, AtomicU8, Availability, Instant, AVAILABLE, OPEN_EPOCH,
    };
    use std::time::Duration;

    #[test]
    fn route_index_prunes_retired_rcu_entries_without_erasing_suspended_authority() {
        let index = Index::default();
        let key = Key::new("connection", "same-route", None);
        let new_route = || {
            Route::new(
                Epoch {
                    state: Arc::new(AtomicU64::new(OPEN_EPOCH)),
                    owner_retired: None,
                    availability: Arc::new(Availability(AtomicU8::new(AVAILABLE))),
                    until: Instant::now() + Duration::from_secs(60),
                    first_revocation: Arc::new(Default::default()),
                },
                |_, _, _| Ok(()),
            )
        };
        let retired = new_route();
        let suspended = new_route();
        for route in [&retired, &suspended] {
            index.insert(BTreeSet::from([key.clone()]), route).unwrap();
        }
        retired.epoch.revoke();
        assert!(suspended.epoch.suspend());
        let replacement = new_route();
        index
            .insert(BTreeSet::from([key.clone()]), &replacement)
            .unwrap();
        let entries = index.0.lock().unwrap();
        assert_eq!(entries.routes.len(), 2);
        let registered = &entries.by_key[&key];
        assert_eq!(registered.len(), 2);
        assert!(registered
            .iter()
            .any(|route| route.ptr_eq(&Arc::downgrade(&suspended))));
        assert!(!registered
            .iter()
            .any(|route| route.ptr_eq(&Arc::downgrade(&retired))));
    }
}
