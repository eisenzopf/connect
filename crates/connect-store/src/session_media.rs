//! Synchronous installation-local observation bridge. The service holds the
//! only strong reference to its owner. SQL cannot mint a connection or a
//! Session appearance. The adapter supplies its sealed physical observation.
use super::Store;
use connect_protocol::{events::SessionActiveConnection, Error, Result};
use std::sync::{Arc, Weak};

pub struct RuntimeTelephoneFlow {
    pub runtime_connection_id: String,
    pub generation: u64,
    pub replaces: Option<String>,
    pub connection: SessionActiveConnection,
    pub membership_epoch: u64,
    pub capabilities: serde_json::Value,
    pub observed_ms: i64,
    pub expires: i64,
}

pub struct RuntimeSessionStatus {
    pub conversation: String,
    pub connected: bool,
    pub terminal: bool,
    pub deadline: Option<i64>,
}

/// Admission fences cover both states. Only a committed receipt can be
/// projected into history or returned to a caller as closure.
#[derive(Clone, Debug)]
pub enum RuntimeConversationClose {
    Closing,
    Closed {
        sequence: i64,
        revision: u64,
        event: connect_protocol::events::ConversationClosed,
    },
}

/// Explicit closure adds one revision without changing provisioning.
/// Later withdrawals still advance the public revision monotonically.
pub(crate) fn closed_revision(base: u64, at: u64) -> Result<u64> {
    base.checked_add(1)
        .filter(|v| *v >= at)
        .ok_or_else(Error::storage)
}

pub(crate) fn conversation_close(
    c: &rusqlite::Connection,
    cid: &str,
) -> Result<Option<RuntimeConversationClose>> {
    crate::authority_facts::used_process_state();
    let Some(owner) = crate::authority_facts::active_owner(c) else {
        return Ok(None);
    };
    let Some(media) = owner.session_media.get() else {
        return Ok(None);
    };
    media
        .upgrade()
        .ok_or_else(Error::storage)?
        .conversation_close(cid)
}

pub(crate) fn fenced(c: &rusqlite::Connection, cid: &str) -> Result<bool> {
    Ok(conversation_close(c, cid)?.is_some())
}

pub trait RuntimeSessionMedia: Send + Sync {
    /// A retained controller may only issue under a nonblocking open check.
    fn conversation_can_issue(&self, cid: &str) -> bool {
        matches!(self.conversation_close(cid), Ok(None))
    }
    fn conversation_close(&self, _cid: &str) -> Result<Option<RuntimeConversationClose>> {
        Ok(None)
    }

    /// A snapshot must never seal an already committed Session entry into
    /// its cursor while the owner has yet to publish that entry.
    fn snapshot_ready(&self, conversation: &str) -> bool;
    /// Decode an original selected by the caller's exact durable delivery
    /// and epoch. An unpublished receipt is retryable, never a skipped row.
    fn journal(
        &self,
        subject: i64,
        seq: i64,
        body: &[u8],
        actor: &crate::Actor,
        participant: &str,
        epoch: u64,
    ) -> Result<
        Option<(
            String,
            connect_protocol::events::JournalData,
            Option<String>,
        )>,
    >;

    fn event(
        &self,
        sid: &str,
        id: &str,
    ) -> Option<(
        connect_protocol::events::JournalData,
        Vec<connect_protocol::membership::MemberView>,
    )>;
    fn status(&self, sid: &str) -> Option<RuntimeSessionStatus>;
    fn subjects(&self, after: &str, limit: usize) -> Vec<String>;
    fn wake(&self, sid: &str);
    fn connected(&self, sid: &str, flow: RuntimeTelephoneFlow) -> Result<()>;
    fn retired(&self, sid: &str, runtime_connection_id: &str, generation: u64);
    fn joined(&self, sid: &str, pid: &str, epoch: u64) -> bool;
}

impl Store {
    pub fn install_runtime_media(&self, observer: Weak<dyn RuntimeSessionMedia>) -> Result<()> {
        let owner = self.require_runtime_owner()?;
        let held = owner.session_media.get_or_init(|| observer.clone());
        if !held.ptr_eq(&observer) {
            return Err(Error::forbidden());
        }
        Ok(())
    }
    pub(crate) fn session_media(&self) -> Result<Arc<dyn RuntimeSessionMedia>> {
        self.require_runtime_owner()?
            .session_media
            .get()
            .and_then(Weak::upgrade)
            .ok_or_else(Error::forbidden)
    }
}

impl RuntimeTelephoneFlow {
    pub(crate) fn from_ready(
        runtime: &str,
        generation: u64,
        ready: crate::session_lifecycle::ReadyConnection,
    ) -> Self {
        Self {
            runtime_connection_id: runtime.into(),
            generation,
            replaces: None,
            connection: ready.connection,
            membership_epoch: ready.epoch,
            capabilities: ready.capabilities,
            observed_ms: ready.observed_at_millis,
            expires: ready.expires_at,
        }
    }
}

pub(crate) fn event(
    c: &rusqlite::Connection,
    cid: &str,
    sid: &str,
    id: &str,
) -> Result<(
    connect_protocol::events::JournalData,
    Vec<connect_protocol::membership::MemberView>,
)> {
    let owner = crate::authority_facts::active_owner(c).ok_or_else(Error::forbidden)?;
    let media = owner
        .session_media
        .get()
        .and_then(Weak::upgrade)
        .ok_or_else(Error::forbidden)?;
    let (fact, members) = media.event(sid, id).ok_or_else(Error::forbidden)?;
    if members.iter().any(|m| m.conversation_id != cid) {
        return Err(Error::forbidden());
    }
    Ok((fact, members))
}
