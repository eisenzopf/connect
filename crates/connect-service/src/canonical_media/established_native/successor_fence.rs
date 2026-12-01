//! A retained Port keeps its old grant until Core publishes its exact successor.
//! Readers use one immutable pointer and the shared publication atomic.
use super::CutVisibility;
use arc_swap::ArcSwapOption;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};

#[derive(Default)]
pub(super) struct SuccessorFence {
    next: ArcSwapOption<CutVisibility>,
    retired: AtomicBool,
}

impl SuccessorFence {
    pub(super) fn retire(&self) {
        self.retired.store(true, Ordering::Release);
    }

    pub(super) fn current(&self) -> bool {
        !self.retired.load(Ordering::Acquire)
            && self
                .next
                .load()
                .as_ref()
                .is_none_or(|cut| !cut.publication.is_published())
    }

    /// Called only under this physical route directory's mutation owner.
    /// A canceled attempt can be replaced; a competing live cut cannot.
    pub(super) fn stage(&self, cut: &Arc<CutVisibility>) -> connect_protocol::Result<()> {
        if self.retired.load(Ordering::Acquire)
            || !cut.staged.load(Ordering::Acquire)
            || cut.publication.is_published()
        {
            return Err(connect_protocol::Error::forbidden());
        }
        let prior = self.next.load();
        if let Some(prior) = prior.as_ref() {
            if Arc::ptr_eq(prior, cut) {
                return Ok(());
            }
            if prior.publication.is_published() {
                return Err(connect_protocol::Error::forbidden());
            }
            if prior.staged.load(Ordering::Acquire) {
                return Err(connect_protocol::Error::new(
                    "authority-busy",
                    "Native QUIC binding is not ready",
                ));
            }
        }
        self.next.store(Some(cut.clone()));
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rvoip_core_traits::peer_switch::PeerCutPublication;
    use rvoip_core_traits::peer_switch::{PeerRouteGuardSet, PeerRouteTicket};

    fn cut() -> Arc<CutVisibility> {
        Arc::new(CutVisibility {
            publication: PeerCutPublication::default(),
            staged: AtomicBool::new(true),
        })
    }

    #[test]
    fn retained_packet_grant_switches_on_the_actual_compound_core_release() {
        let old = SuccessorFence::default();
        let unrelated = SuccessorFence::default();
        let next = cut();
        let tickets = [PeerRouteTicket::initial(), PeerRouteTicket::initial()];
        let successors = tickets.each_ref().map(|old| old.stage().unwrap());
        old.stage(&next).unwrap();
        assert!(old.current());
        assert!(!next.publication.is_published());
        {
            let mut held = PeerRouteGuardSet::try_acquire(&tickets).unwrap();
            held.try_quiesce(&tickets).unwrap();
            for (candidate, incumbent) in successors.iter().zip(&tickets) {
                assert!(held.commit_from(candidate, incumbent));
            }
            held.publish_on_drop(next.publication.clone());
            // The actual Core owner has not released its compound cut yet.
            assert!(old.current());
            assert!(!next.publication.is_published());
        }
        assert!(next.publication.is_published());
        assert!(
            !old.current(),
            "queued incumbent grants cannot survive the cut"
        );
        assert!(unrelated.current());
        assert!(successors.iter().all(PeerRouteTicket::is_active));
        assert!(
            old.stage(&cut()).is_err(),
            "a retired epoch cannot be revived"
        );
    }

    #[test]
    fn canceled_staging_preserves_incumbent_and_conflicting_cut_is_refused() {
        let old = SuccessorFence::default();
        let first = cut();
        let next = cut();
        old.stage(&first).unwrap();
        old.stage(&first).unwrap();
        assert_eq!(old.stage(&next).unwrap_err().code, "authority-busy");
        assert!(old.current());
        first.staged.store(false, Ordering::Release);
        assert!(old.current());
        assert!(old.stage(&first).is_err());
        old.stage(&next).unwrap();
        assert!(old.current());
        assert!(!next.publication.is_published());
    }
    #[test]
    fn retiring_one_physical_port_never_retires_its_sibling_or_shared_cut() {
        let first = SuccessorFence::default();
        let sibling = SuccessorFence::default();
        let shared = cut();
        first.stage(&shared).unwrap();
        sibling.stage(&shared).unwrap();
        first.retire();
        assert!(!first.current());
        assert!(sibling.current());
        assert!(shared.staged.load(Ordering::Acquire));
        assert!(!shared.publication.is_published());
        assert!(first.stage(&cut()).is_err());
        shared.staged.store(false, Ordering::Release);
        assert!(!first.current());
        assert!(sibling.current());
    }
}
