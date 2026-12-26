//! Purpose-bound input and generated audio while an exact candidate is preparing.
use crate::media_authorization::{Epoch, Handle, Lease, Prepared, SnapshotFacts};
use crate::{
    AuthorityGuardSet, NativeReplacementMediaOrigin, NativeReplacementMediaRead, Store,
    TelephoneReplacementMediaRead, TelephoneReplacementResourcesCapture,
};
use connect_protocol::{Error, Result};
use std::sync::Arc;

enum Facts {
    Native(NativeReplacementMediaRead),
    Telephone(TelephoneReplacementMediaRead),
}
impl SnapshotFacts for Facts {
    fn watch(&self, watch: &mut crate::media_authorization::Watch) {
        match self {
            Self::Native(read) => read.source().watch_media(watch),
            Self::Telephone(read) => read.source().watch_media(watch),
        }
    }
    fn current(&self) -> bool {
        match self {
            Self::Native(read) => read.current(),
            Self::Telephone(read) => read.current(),
        }
    }
}
impl Facts {
    fn interval(&self) -> &Arc<AuthorityGuardSet> {
        match self {
            Self::Native(read) => read.preparation_interval(),
            Self::Telephone(read) => read.preparation_interval(),
        }
    }
    fn expires_at(&self) -> i64 {
        match self {
            Self::Native(read) => read.source().expires_at(),
            Self::Telephone(read) => read.expires_at(),
        }
    }
}

pub struct ReplacementPreparationSnapshot(Handle<Facts>);
pub struct ReplacementPreparationLease(Lease<Facts>);
pub struct ReplacementPreparationEpoch(Epoch);

impl ReplacementPreparationSnapshot {
    pub fn admit(&self) -> Result<ReplacementPreparationLease> {
        self.0.observe().map(ReplacementPreparationLease)
    }
}
impl ReplacementPreparationLease {
    pub fn native(&self) -> Option<&NativeReplacementMediaRead> {
        match self.0.facts() {
            Facts::Native(read) => Some(read),
            _ => None,
        }
    }
    pub fn telephone(&self) -> Option<&TelephoneReplacementMediaRead> {
        match self.0.facts() {
            Facts::Telephone(read) => Some(read),
            _ => None,
        }
    }
    pub fn expires_at(&self) -> i64 {
        self.0.facts().expires_at()
    }
    pub fn packet_epoch(&self) -> ReplacementPreparationEpoch {
        ReplacementPreparationEpoch(self.0.packet_epoch())
    }
}
impl ReplacementPreparationEpoch {
    pub fn current(&self) -> bool {
        self.0.current()
    }
}

impl Store {
    pub fn try_register_native_preparation_snapshot(
        self: &Arc<Self>,
        origin: Arc<NativeReplacementMediaOrigin>,
    ) -> Result<ReplacementPreparationSnapshot> {
        self.register_replacement_preparation(move |store| {
            store
                .try_native_replacement_media_read(&origin)
                .map(Facts::Native)
        })
    }

    pub fn try_register_telephone_preparation_snapshot(
        self: &Arc<Self>,
        resources: Arc<TelephoneReplacementResourcesCapture>,
    ) -> Result<ReplacementPreparationSnapshot> {
        self.register_replacement_preparation(move |store| {
            store
                .try_telephone_replacement_private_read(resources.clone())
                .map(Facts::Telephone)
        })
    }

    fn register_replacement_preparation(
        self: &Arc<Self>,
        read: impl Fn(&Store) -> Result<Facts> + Send + Sync + 'static,
    ) -> Result<ReplacementPreparationSnapshot> {
        let weak = Arc::downgrade(self);
        let registry = self.media_authorization_registry();
        let handle = registry.try_register_with_hints(&[], move || {
            let store = weak.upgrade().ok_or_else(Error::forbidden)?;
            let facts = read(&store)?;
            let guards = facts.interval().clone();
            if !store.authority.owns(&guards) || !facts.current() {
                return Err(Error::forbidden());
            }
            let remaining = (chrono::DateTime::from_timestamp(facts.expires_at(), 0)
                .ok_or_else(Error::forbidden)?
                - chrono::Utc::now())
            .to_std()
            .map_err(|_| Error::forbidden())?;
            let until = std::time::Instant::now()
                .checked_add(remaining)
                .ok_or_else(Error::forbidden)?;
            Prepared::new(Arc::new(facts), guards, until)
        })?;
        Ok(ReplacementPreparationSnapshot(handle))
    }
    /// Once-only original control preparation can run the same refresh as the watcher.
    pub fn try_prepare_replacement_preparation(
        &self,
        snapshot: &ReplacementPreparationSnapshot,
    ) -> Result<()> {
        let _sql = crate::sql_scope("replace.prepare_snapshot");
        self.media_authorization_registry()
            .try_prepare_current(&snapshot.0)
    }
}
