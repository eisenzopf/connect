//! A signed ordinary offer can lose its original member, endpoint or
//! credential while waiting on SDP and ICE. No reader spans this wait.
use super::{Instant, NativeMediaOrigin};

pub(crate) fn current(origin: &NativeMediaOrigin, deadline: Instant) -> bool {
    Instant::now() < deadline && origin.session_offer_live() != Some(false)
}

/// The surrounding select also carries the original (nonrenewable) deadline.
/// Always subscribe before reading the generation. A wake alone is not a veto.
pub(crate) async fn withdrawn(origin: &NativeMediaOrigin) {
    loop {
        let Some((_, changed)) = origin.session_offer_lifetime() else {
            // Only a journaled native preparation has no Session signal.
            return std::future::pending().await;
        };
        if origin.session_offer_live() == Some(false) {
            return;
        }
        changed.await;
    }
}
