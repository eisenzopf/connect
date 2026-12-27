//! A legacy role interval may start before its first Session origin exists.
//! Share one absence observation across concurrent readers and release its
//! slot with the last reader. Only a verified physical scene may request it.
use super::*;

pub(in crate::peer_authority::connection_media) enum RoleRoster {
    Published(Generation),
    Vacant(Arc<Vacancy>),
}
impl RoleRoster {
    pub(in crate::peer_authority::connection_media) fn current(&self) -> bool {
        match self {
            Self::Published(generation) => generation.current(),
            Self::Vacant(lease) => lease.stamp.current(),
        }
    }
}

pub(in crate::peer_authority::connection_media) struct Vacancy {
    owner: Weak<InstallationOwnership>,
    session: String,
    stamp: Generation,
}
impl Drop for Vacancy {
    fn drop(&mut self) {
        let Some(owner) = self.owner.upgrade() else {
            return;
        };
        let mut lane = owner
            .session_offers
            .lane(&self.session)
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        if lane.get(&self.session).is_some_and(|entry| {
            entry.members.is_empty()
                && entry.private_moves.is_empty()
                && std::ptr::eq(self, entry.vacancy.as_ptr())
        }) {
            lane.remove(&self.session);
        }
    }
}

impl Registry {
    pub(in crate::peer_authority::connection_media) fn watch_empty(
        &self,
        owner: &Arc<InstallationOwnership>,
        cid: &str,
        sid: &str,
    ) -> Result<Option<RoleRoster>> {
        let mut lane = self.lane(sid).lock().map_err(|_| Error::storage())?;
        let entry = lane
            .entry(sid.to_owned())
            .or_insert_with(|| Session::new(cid));
        if entry.conversation != cid {
            return Err(Error::forbidden());
        }
        if !entry.members.is_empty() {
            return Ok(None);
        }
        let lease = entry.vacancy.upgrade().unwrap_or_else(|| {
            let lease = Arc::new(Vacancy {
                owner: Arc::downgrade(owner),
                session: sid.into(),
                stamp: entry.generation.clone(),
            });
            entry.vacancy = Arc::downgrade(&lease);
            lease
        });
        Ok(Some(RoleRoster::Vacant(lease)))
    }
}
