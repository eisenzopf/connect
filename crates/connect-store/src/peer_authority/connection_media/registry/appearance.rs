//! Overlapping physical devices for the same participant epoch share the
//! same appearance. After its last device leaves, a fresh route starts with
//! no claim on that appearance, even if its retirement wake is still queued.
use super::*;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    OnceLock,
};

#[derive(Default)]
pub(in crate::peer_authority::connection_media) struct Appearance {
    id: OnceLock<String>,
    joined: AtomicBool,
}
impl Appearance {
    pub(in crate::peer_authority::connection_media) fn id(&self) -> &str {
        self.id
            .get_or_init(|| format!("spf_{}", uuid::Uuid::new_v4().simple()))
    }
    pub(in crate::peer_authority::connection_media) fn joined(&self) -> bool {
        self.joined.load(Ordering::Acquire)
    }
    pub(in crate::peer_authority::connection_media) fn committed(&self) {
        self.joined.store(true, Ordering::Release);
    }
}

pub(super) struct Route {
    // Only the opening physical lease can retire this entry, including
    // after a credential successor was dropped by the service registry.
    pub(super) lease: Weak<NativeMediaOrigin>,
    pub(super) origin: Weak<NativeMediaOrigin>,
    pub(super) appearance: Arc<Appearance>,
}

impl Session {
    pub(super) fn route(&self, origin: &Arc<NativeMediaOrigin>) -> Route {
        let appearance = self
            .members
            .values()
            .find_map(|route| {
                let prior = route.origin.upgrade()?;
                (prior.participant_id() == origin.participant_id()
                    && prior.membership_epoch() == origin.membership_epoch()
                    && prior.session_offer_live() == Some(true))
                .then(|| route.appearance.clone())
            })
            .unwrap_or_default();
        // A published successor may preserve an existing appearance. It
        // cannot issue a new join or supply an original flow observation.
        if matches!(&origin.attempt, NativeMediaAdmission::Runtime(_)) {
            appearance.committed();
        }
        Route {
            lease: Arc::downgrade(origin),
            origin: Arc::downgrade(origin),
            appearance,
        }
    }
}

impl Registry {
    pub(in crate::peer_authority::connection_media) fn appearance(
        &self,
        origin: &NativeMediaOrigin,
    ) -> Result<Arc<Appearance>> {
        let lane = self
            .lane(origin.session_id())
            .lock()
            .map_err(|_| Error::storage())?;
        let route = lane
            .get(origin.session_id())
            .and_then(|session| session.members.get(origin.connection_id()))
            .filter(|route| std::ptr::eq(route.origin.as_ptr(), origin))
            .ok_or_else(Error::forbidden)?;
        Ok(route.appearance.clone())
    }
}
