//! A signed ordinary offer can lose its original member, endpoint or
//! credential while waiting on SDP and ICE. No reader spans this wait.
use super::{ConnectionId, Instant, NativeMediaOrigin};
use crate::canonical_media::{Connection, Policy};
use rvoip_core::staged_streams::metadata_release;
use std::sync::Arc;

pub(crate) fn current(origin: &NativeMediaOrigin, deadline: Instant) -> bool {
    Instant::now() < deadline && origin.session_offer_live() != Some(false)
}

/// The surrounding select also carries the original (nonrenewable) deadline.
/// Always subscribe before reading the generation. A wake alone is not a veto.
pub(crate) async fn withdrawn(origin: &NativeMediaOrigin) {
    loop {
        let Some((_, changed)) = origin.session_offer_lifetime() else {
            // A journaled offer has no Session signal. See `revoked`.
            return std::future::pending().await;
        };
        if origin.session_offer_live() == Some(false) {
            return;
        }
        changed.await;
    }
}

/// Return once this pending offer has lost its member, endpoint or credential.
/// A Session offer carries its own signal. A journaled offer listens to the
/// lifetime snapshot that its registration enrolled, so a revocation frees its
/// slot at once instead of at the offer deadline. Every wake reads again.
pub(super) async fn revoked(media: &Policy, entry: &Arc<Connection>) {
    if entry.origin.session_offer_lifetime().is_some() {
        return withdrawn(&entry.origin).await;
    }
    let id = ConnectionId::from_string(entry.origin.runtime_connection_id());
    let retirement = &entry.physical_retirement;
    loop {
        // Arm first. A credential successor keeps this physical retirement and
        // replaces the entry.
        let replaced = retirement.changed.notified();
        tokio::pin!(replaced);
        replaced.as_mut().enable();
        let Ok(installed) = media.entry(&id) else {
            return;
        };
        if !Arc::ptr_eq(&installed.physical_retirement, retirement) {
            return;
        }
        let ((changed, current), refused) = metadata_release::recording(|| {
            (
                installed.lifetime_changes(),
                media.connection_lifetime_generation(&installed.origin, None),
            )
        });
        if matches!(&current, Err(error) if error.code == "forbidden")
            && !media.credential_install_pending(&id, &installed)
            && media
                .entry(&id)
                .is_ok_and(|latest| Arc::ptr_eq(&latest, &installed))
        {
            return;
        }
        let Some(changed) = changed else {
            // This read enrolled the snapshot, or the named lock refused it.
            if installed.lifetime_changes().is_none() {
                tokio::select! {
                    _ = replaced => {}
                    _ = refused.released() => {}
                }
            }
            continue;
        };
        drop(installed);
        tokio::select! {
            _ = replaced => {}
            _ = changed => {}
        }
    }
}
