//! A negative fence for the interval between phases of a private target.
//! An immutable signed offer can supply origin metadata. It carries no
//! domain grants, owner custody or authority to activate a route.
use super::{Generation, PeerAuthorityGuard, PeerCommand};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};

#[derive(Clone)]
pub struct RuntimeSessionWitness {
    pub(in crate::peer_authority) successor:
        Arc<crate::peer_authority::connection_media::SignedSuccessor>,
    pub(in crate::peer_authority) generation: Generation,
    retired: Arc<AtomicBool>,
    expires_at: i64,
}

impl RuntimeSessionWitness {
    /// The particular Session generation observed on the signed target is
    /// still current. Credential, endpoint and route checks are independent.
    pub fn current(&self) -> bool {
        !self.retired.load(Ordering::Acquire)
            && crate::now() < self.expires_at
            && self.generation.current()
    }
}

impl PeerAuthorityGuard {
    /// Only a current signed target with an admitted runtime record and an
    /// exact native participant can observe its Session across offer phases.
    pub fn runtime_session_witness(&self) -> Option<RuntimeSessionWitness> {
        if !matches!(self.request.command, PeerCommand::NativeConnectionOffer(_))
            || self.replacement_record.is_none()
            || self.native_member.is_none()
            || !self.current()
        {
            return None;
        }
        Some(RuntimeSessionWitness {
            successor: self.successor.clone()?,
            generation: self.membership.clone()?,
            retired: self._owner.media_retirement_flag(),
            expires_at: self.expires_at,
        })
    }
}
