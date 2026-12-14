//! Installation policy is frozen by the Session opening receipt. Grace
//! timers and the last public appearance live on the same Session owner.
use crate::Store;
use connect_protocol::{Error, Result};
use std::sync::atomic::Ordering;
mod chart;
mod wake;
pub use wake::Reconnect;

pub(crate) fn expired(deadline: i64) -> bool {
    !chart::in_time(chrono::Utc::now().timestamp_millis(), deadline)
}

impl Store {
    pub fn configure_session_reconnect_grace(&self, seconds: u32) -> Result<()> {
        if seconds > 300 {
            return Err(Error::new(
                "invalid",
                "Session reconnect grace exceeds 300 seconds",
            ));
        }
        self.require_runtime_owner()?
            .session_grace_seconds
            .store(seconds, Ordering::Release);
        Ok(())
    }
    pub fn session_reconnect_grace_ms(&self) -> Result<u64> {
        Ok(u64::from(
            self.require_runtime_owner()?
                .session_grace_seconds
                .load(Ordering::Acquire),
        ) * 1000)
    }
}

#[cfg(test)]
pub(crate) fn permit_offer(c: &rusqlite::Connection, _store: &Store, sid: &str) -> Result<()> {
    let session = crate::runtime_membership::adapters::live(c, sid)?;
    crate::runtime_membership::adapters::permit_offer(c, &session.session.conversation_id, sid)
}
#[cfg(test)]
pub(crate) fn connected_now(_c: &rusqlite::Connection, store: &Store, sid: &str) -> Result<bool> {
    Ok(store
        .session_media()?
        .status(sid)
        .is_some_and(|v| v.connected))
}
#[cfg(test)]
pub(crate) fn observe_loss(
    _c: &rusqlite::Connection,
    store: &Store,
    sid: &str,
    _at: i64,
) -> Result<()> {
    store.authority_writer_boundary.schedule_session(sid)
}
