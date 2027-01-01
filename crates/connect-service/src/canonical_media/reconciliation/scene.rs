//! Physical sources for the retained selector. Ordinary Session peers use
//! the same bounded roster and exact publisher grants as an explicit change.
use super::*;

type Scene = BTreeMap<ConnectionId, StreamSource>;

impl Policy {
    pub(super) fn reconciliation_scene(
        &self,
        entry: &Arc<Connection>,
        source: &Source,
    ) -> Result<Scene, DispatchError> {
        let selected = match source {
            Source::Subscription(read) if read.session_owned() => {
                Some(read.session_sources(&self.store, &entry.origin))
            }
            Source::Codec(read) => Some(read.session_sources(&self.store, &entry.origin)),
            _ => None,
        };
        let mut sources = match selected {
            Some(read) => {
                let authorized = read.map_err(|e| match e.code.as_str() {
                    "authority-busy" | "storage-unavailable" => DispatchError::StorageUnavailable,
                    _ => DispatchError::Authority,
                })?;
                let entries = self
                    .entries
                    .snapshot()
                    .map_err(|_| DispatchError::Authority)?;
                let mut native = Scene::new();
                for (origin, media) in authorized {
                    let id = ConnectionId::from_string(origin.runtime_connection_id());
                    let peer = entries
                        .get(&id)
                        .filter(|e| Arc::ptr_eq(&e.origin, &origin))
                        .ok_or(DispatchError::Authority)?;
                    native.insert(id, StreamSource::Native(peer.clone(), Arc::new(media)));
                }
                native
            }
            _ => self.legacy_reconciliation_peers(entry)?,
        };
        for phone in self
            .telephone_sources(entry)
            .map_err(|_| DispatchError::Authority)?
        {
            let origin = phone.established_origin().ok_or(DispatchError::Authority)?;
            let id = ConnectionId::from_string(origin.snapshot().runtime_connection_id.clone());
            match self
                .store
                .try_telephone_native_media_read(origin, entry.origin.clone())
            {
                Ok(read) => {
                    sources.insert(id, StreamSource::Telephone(phone, Arc::new(read)));
                }
                Err(error) if error.code == "forbidden" => (),
                Err(error)
                    if matches!(
                        error.code.as_str(),
                        "authority-busy" | "storage-unavailable"
                    ) =>
                {
                    return Err(DispatchError::StorageUnavailable)
                }
                Err(_) => return Err(DispatchError::Authority),
            }
        }
        for phone in self
            .initial_sources(entry)
            .map_err(|_| DispatchError::Authority)?
        {
            let origin = phone.origin().map_err(|_| DispatchError::Authority)?;
            match self
                .store
                .try_initial_telephone_native_read(origin, entry.origin.clone())
            {
                Ok(read) => {
                    sources.insert(
                        phone.connection(),
                        StreamSource::Initial(phone, Arc::new(read)),
                    );
                }
                Err(error) if error.code == "forbidden" => (),
                Err(error)
                    if matches!(
                        error.code.as_str(),
                        "authority-busy" | "storage-unavailable"
                    ) =>
                {
                    return Err(DispatchError::StorageUnavailable)
                }
                Err(_) => return Err(DispatchError::Authority),
            }
        }
        if let Some(phone) = self.moved_source(entry) {
            match self.store.try_native_media_read(&entry.origin, None) {
                Ok(read) => {
                    sources.insert(
                        phone.connection().clone(),
                        StreamSource::Moved(phone, Arc::new(read)),
                    );
                }
                Err(error) if error.code == "forbidden" => (),
                Err(error)
                    if matches!(
                        error.code.as_str(),
                        "authority-busy" | "storage-unavailable"
                    ) =>
                {
                    return Err(DispatchError::StorageUnavailable)
                }
                Err(_) => return Err(DispatchError::Authority),
            }
        }
        Ok(sources)
    }

    fn legacy_reconciliation_peers(&self, entry: &Arc<Connection>) -> Result<Scene, DispatchError> {
        let entries = self
            .entries
            .try_lock()
            .map_err(|error| match error {
                std::sync::TryLockError::WouldBlock => DispatchError::StorageUnavailable,
                std::sync::TryLockError::Poisoned(_) => DispatchError::Authority,
            })?
            .session(entry.origin.session_id())
            .filter(|e| {
                e.origin.session_id() == entry.origin.session_id()
                    && e.origin.conversation_id() == entry.origin.conversation_id()
            })
            .cloned()
            .collect::<Vec<_>>();
        let mut sources = BTreeMap::new();
        for e in entries {
            match self
                .store
                .try_native_media_read_for_selected_rtp(&entry.origin, Some(&e.origin))
            {
                Ok(read) => {
                    sources.insert(
                        ConnectionId::from_string(e.origin.runtime_connection_id().to_owned()),
                        StreamSource::Native(e, Arc::new(read)),
                    );
                }
                Err(e) if e.code == "forbidden" => (),
                Err(error)
                    if matches!(
                        error.code.as_str(),
                        "authority-busy" | "storage-unavailable"
                    ) =>
                {
                    return Err(DispatchError::StorageUnavailable)
                }
                Err(_) => return Err(DispatchError::Authority),
            }
        }
        Ok(sources)
    }
}
