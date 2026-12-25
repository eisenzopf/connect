//! Offers whose completion is being recorded while their connection is not
//! listed yet. The commit that announces an offer cannot also list its
//! connection, and listing it earlier would show one that may never be
//! recorded. A reader of the current state therefore waits for this short
//! step. Nothing here grants authority, and no writer or media path waits.
use super::*;
use crate::peer_authority::connection_media::session_offer::Active;
use connect_protocol::membership::MemberView;

pub(crate) const UNLISTED: &str = "offer-publication-pending";

struct Announced {
    active: Weak<Active>,
    outcome: connect_durable::OfferPublication,
}

pub(super) struct Announcements {
    // By conversation. A lease removes its own entry when it is listed or
    // retired, so this holds only negotiations in progress.
    pending: [Mutex<HashMap<String, Vec<Announced>>>; 64],
    listed: Arc<crate::wake::Signal>,
}

impl Default for Announcements {
    fn default() -> Self {
        Self {
            pending: std::array::from_fn(|_| Mutex::default()),
            listed: crate::wake::Signal::new(),
        }
    }
}

impl Registry {
    fn announcements(&self, cid: &str) -> &Mutex<HashMap<String, Vec<Announced>>> {
        let pending = &self.announced.pending;
        &pending[self.hash.hash_one(cid) as usize % pending.len()]
    }

    /// Before the negotiation of an admitted offer can complete.
    pub(in crate::peer_authority::connection_media) fn expect(
        &self,
        cid: &str,
        active: &Arc<Active>,
        outcome: connect_durable::OfferPublication,
    ) -> Result<()> {
        let mut pending = self
            .announcements(cid)
            .lock()
            .map_err(|_| Error::storage())?;
        pending.entry(cid.to_owned()).or_default().push(Announced {
            active: Arc::downgrade(active),
            outcome,
        });
        Ok(())
    }

    /// This offer is listed, or it ended and never will be. Call it after
    /// its phase changed, under no other lock.
    pub(in crate::peer_authority::connection_media) fn announced(
        &self,
        cid: &str,
        active: &Arc<Active>,
    ) {
        let this = Arc::downgrade(active);
        let mut pending = self
            .announcements(cid)
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(offers) = pending.get_mut(cid) {
            offers.retain(|offer| !offer.active.ptr_eq(&this));
            if offers.is_empty() {
                pending.remove(cid);
            }
        }
        drop(pending);
        self.announced.listed.notify();
    }

    /// Refuse a capture that would show a completed offer to its reader
    /// without the connection. Ask before reading the published ones.
    pub(crate) fn require_listed(&self, cid: &str, member: &MemberView) -> Result<()> {
        let pending = self
            .announcements(cid)
            .lock()
            .map_err(|_| Error::storage())?;
        let unlisted = pending.get(cid).is_some_and(|offers| {
            offers.iter().any(|offer| {
                offer.outcome.completing()
                    && offer
                        .active
                        .upgrade()
                        .is_some_and(|active| active.unlisted(member))
            })
        });
        if unlisted {
            return Err(Error::new(UNLISTED, "A completed offer is not listed yet"));
        }
        Ok(())
    }
}

impl Store {
    /// Repeat one read each time an offer was listed or ended, until it no
    /// longer meets an unlisted completed offer. The reader holds no database
    /// transaction and no installation lock while it waits.
    pub(crate) fn after_listing<T>(
        &self,
        wait: &crate::AuthorityWait,
        read: impl Fn() -> Result<T>,
    ) -> Result<T> {
        let Some(owner) = self.runtime_ownership.permit(&self.path)? else {
            return read();
        };
        let listed = &owner.session_offers.announced.listed;
        loop {
            let seen = listed.seen();
            match read() {
                Err(error) if error.code == UNLISTED => wait.block(listed, seen)?,
                result => return result,
            }
        }
    }
}
