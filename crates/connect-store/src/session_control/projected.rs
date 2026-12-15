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
    /// The live Conversation may be closing while a Session still owns
    /// resources. Its roster alone must not authorize new work.
    pub(crate) authority: Option<std::sync::Weak<dyn crate::RuntimeSessionMedia>>,
}
impl SessionProjection {
    pub(crate) fn is_open(&self) -> bool {
        !self.closed
            && self.authority.as_ref().is_none_or(|host| {
                host.upgrade().is_some_and(|h| {
                    matches!(
                        h.conversation_close(&self.session.conversation_id),
                        Ok(None)
                    )
                })
            })
    }
    pub(crate) fn open(self) -> Result<Self> {
        if !self.is_open() {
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
