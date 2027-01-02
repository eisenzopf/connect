//! Offers whose completion is being recorded while their connection is not
//! listed yet. The commit that announces an offer cannot also list its
//! connection, and listing it earlier would show one that may never be
//! recorded. A reader of the current state therefore waits for this short
//! step. It holds no authority, transaction or lock meanwhile, so neither a
//! writer nor a revocation waits for it. Nothing here grants authority, and
//! no media path waits.
use super::*;
use crate::peer_authority::connection_media::session_offer::Active;
use connect_protocol::membership::MemberView;

const UNLISTED: &str = "offer-publication-pending";

struct Announced {
    active: Weak<Active>,
    outcome: connect_durable::OfferPublication,
}

/// The negotiations of one conversation and the signal of its readers.
struct Room {
    offers: Vec<Announced>,
    listed: Arc<crate::wake::Signal>,
}

impl Room {
    fn new() -> Self {
        Self {
            offers: Vec::new(),
            listed: crate::wake::Signal::new(),
        }
    }
}

pub(super) struct Announcements {
    // By conversation. A lease removes its own entry when it is listed or
    // retired, so this holds only negotiations in progress.
    pending: [Mutex<HashMap<String, Room>>; 64],
}

impl Default for Announcements {
    fn default() -> Self {
        Self {
            pending: std::array::from_fn(|_| Mutex::default()),
        }
    }
}

impl Registry {
    fn announcements(&self, cid: &str) -> &Mutex<HashMap<String, Room>> {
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
        let room = pending.entry(cid.to_owned()).or_insert_with(Room::new);
        room.offers.push(Announced {
            active: Arc::downgrade(active),
            outcome,
        });
        Ok(())
    }

    /// This offer is listed, or it ended and never will be. Call it after
    /// its phase changed, under no other lock. Only readers of the same
    /// conversation try again, and only the first time.
    pub(in crate::peer_authority::connection_media) fn announced(
        &self,
        cid: &str,
        active: &Arc<Active>,
    ) {
        drop(self.settle(cid, active));
    }

    fn settle(&self, cid: &str, active: &Arc<Active>) -> Option<Announced> {
        let this = Arc::downgrade(active);
        let mut pending = self
            .announcements(cid)
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let room = pending.get_mut(cid)?;
        let at = room.offers.iter().position(|o| o.active.ptr_eq(&this))?;
        let settled = room.offers.swap_remove(at);
        let listed = room.listed.clone();
        if room.offers.is_empty() {
            pending.remove(cid);
        }
        drop(pending);
        listed.notify();
        Some(settled)
    }

    /// Admit and settle this offer in other conversations. Its own readers
    /// keep waiting for it.
    #[cfg(test)]
    pub(in crate::peer_authority::connection_media) fn settle_elsewhere_for_test(
        &self,
        cid: &str,
        others: &[String],
        active: &Arc<Active>,
    ) {
        let take = |cid: &str| {
            let mut pending = self.announcements(cid).lock().unwrap();
            pending.get_mut(cid).unwrap().offers.pop().unwrap()
        };
        let give = |cid: &str, offer: Announced| {
            let mut pending = self.announcements(cid).lock().unwrap();
            let room = pending.entry(cid.to_owned()).or_insert_with(Room::new);
            room.offers.push(offer);
        };
        let mut offer = take(cid);
        for other in others {
            give(other, offer);
            offer = self.settle(other, active).unwrap();
        }
        give(cid, offer);
    }

    /// Whether an offer of this conversation is still being negotiated.
    pub(crate) fn negotiating(&self, cid: &str) -> Result<bool> {
        Ok(self.listing(cid)?.is_some())
    }

    /// What wakes a reader of this conversation, and its state before a read.
    fn listing(&self, cid: &str) -> Result<Option<(Arc<crate::wake::Signal>, u64)>> {
        let pending = self
            .announcements(cid)
            .lock()
            .map_err(|_| Error::storage())?;
        Ok(pending
            .get(cid)
            .map(|room| (room.listed.clone(), room.listed.seen())))
    }

    /// Refuse a capture that would show a completed offer to its reader
    /// without the connection. Ask before reading the published ones.
    pub(crate) fn require_listed(&self, cid: &str, member: &MemberView) -> Result<()> {
        let pending = self
            .announcements(cid)
            .lock()
            .map_err(|_| Error::storage())?;
        let unlisted = pending.get(cid).is_some_and(|room| {
            room.offers.iter().any(|offer| {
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
    /// For a reader that holds its caller's authority and so cannot wait.
    pub(crate) fn unlisted_is_busy(error: Error) -> Error {
        if error.code == UNLISTED {
            return Error::new("authority-busy", crate::events::admission::UNLISTED);
        }
        error
    }

    /// Resolves once an offer of this conversation was listed or ended after
    /// this call, and at once when none is being negotiated. A read that
    /// holds its caller's authority calls this before its try, waits for it
    /// when the try met an unlisted completed offer, and is taken again.
    pub fn offer_listing_changes(
        &self,
        cid: &str,
    ) -> impl std::future::Future<Output = ()> + Send + 'static {
        let listing = self
            .runtime_ownership
            .permit(&self.path)
            .ok()
            .flatten()
            .and_then(|owner| owner.session_offers.listing(cid).ok().flatten());
        async move {
            let Some((listed, seen)) = listing else {
                return;
            };
            loop {
                let changed = listed.listen();
                if listed.seen() != seen {
                    return;
                }
                changed.await;
            }
        }
    }

    /// Repeat one read each time an offer of its conversation was listed or
    /// ended, until it no longer meets an unlisted completed offer. The read
    /// must release everything it took before it returns this refusal.
    pub(crate) fn after_listing<T>(
        &self,
        cid: &str,
        wait: &crate::AuthorityWait,
        read: impl Fn() -> Result<T>,
    ) -> Result<T> {
        let Some(owner) = self.runtime_ownership.permit(&self.path)? else {
            return read();
        };
        loop {
            // A signal that was replaced meanwhile has been notified.
            let listing = owner.session_offers.listing(cid)?;
            match (read(), listing) {
                (Err(error), Some((listed, seen))) if error.code == UNLISTED => {
                    wait.block(&listed, seen)?;
                }
                // The offer was admitted during this read. Look again.
                (Err(error), None) if error.code == UNLISTED => wait.check()?,
                (result, _) => return result,
            }
        }
    }
}
