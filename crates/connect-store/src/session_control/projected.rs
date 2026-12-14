//! Confirmed Session state from the installation owner.
use connect_protocol::{session_control::SessionView, Error, Result};
use rusqlite::Connection;
#[derive(Clone)]
pub(crate) struct SessionProjection {
    pub session: SessionView,
    pub initiator_identity: String,
    pub conversation_k: i64,
    pub conversation_revision: u64,
    pub(crate) closed: bool,
}
impl SessionProjection {
    pub(crate) fn is_open(&self) -> bool {
        !self.closed
    }
    pub(crate) fn open(self) -> Result<Self> {
        if self.closed {
            Err(Error::forbidden())
        } else {
            Ok(self)
        }
    }
}

pub(crate) fn projection(c: &Connection, cid: &str, sid: &str) -> Result<SessionProjection> {
    crate::authority_facts::active_owner(c)
        .ok_or_else(Error::forbidden)?
        .memberships
        .projected(cid, sid)
}
