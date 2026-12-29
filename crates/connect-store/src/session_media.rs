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
    /// Asked by the Session's start itself. A phone that the server did not
    /// dial as a called phone carries none.
    pub rights: Option<Arc<dyn RuntimeTelephoneRights>>,
}

/// Whether a called phone still holds every right its connection was admitted
/// with: its endpoint and route credentials, its endpoint and its membership.
/// Both answers come from memory. Neither reads storage, takes a lock that a
/// writer can hold, or changes anything.
pub trait RuntimeTelephoneRights: Send + Sync {
    /// True only while the phone's published rights stand. A save that takes
    /// one of them away withdraws the publication before it begins.
    fn current(&self) -> bool;
    /// Resolves at the next publication, refusal or withdrawal after this
    /// call. `None` when there is nothing left to wait for.
    fn changed(&self) -> Option<std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>>;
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
    if let Some(index) = crate::membership::journal::index(c) {
        if crate::membership::journal::address_key(&index, cid)?.is_some()
            && crate::membership::journal::room(c, cid)?.closed
        {
            return Ok(true);
        }
    }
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
    /// Everybody whom the live Session connects in public, with their
    /// membership epoch. The Session answers from its own state each time.
    fn connected_in_public(&self, _sid: &str) -> Vec<(String, u64)> {
        Vec::new()
    }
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
            rights: None,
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

/// Only the installed Session host can submit a replacement. Store must hand
/// off before acquiring a writer or any transition authority. The operation's
/// acceptance may itself need the durable writer on another thread.
pub trait RuntimeReplacementAdmission: Send + Sync {
    fn admit(
        &self,
        metadata: &crate::CredentialMetadata,
        command: connect_protocol::transitions::TransitionCommand,
        expires_at: Option<i64>,
        proof: Option<&crate::PeerAuthorityGuard>,
    ) -> Result<connect_protocol::transitions::OperationRecord>;
}
impl crate::InstallationOwnership {
    // A standalone preparation captured before mounting cannot be converted
    // into a second issuer. Retain the activation lock only for its local
    // admission or reservation transaction, never for external work.
    pub(crate) fn standalone_replacement(&self) -> Result<std::sync::MutexGuard<'_, ()>> {
        let guard = self.session_activation.try_lock().map_err(|e| match e {
            std::sync::TryLockError::WouldBlock => {
                Error::new("authority-busy", "Session owner activation is in progress")
            }
            std::sync::TryLockError::Poisoned(_) => Error::storage(),
        })?;
        if self.session_writer.get().is_some() || self.replacement_admission.get().is_some() {
            return Err(Error::forbidden());
        }
        Ok(guard)
    }
}

impl Store {
    pub fn install_replacement_admission(
        &self,
        route: Arc<dyn RuntimeReplacementAdmission>,
    ) -> Result<()> {
        self.install_replacement_route(route, || {})
    }

    pub(crate) fn install_replacement_route(
        &self,
        route: Arc<dyn RuntimeReplacementAdmission>,
        on_contention: impl FnOnce(),
    ) -> Result<()> {
        let owner = self.require_runtime_owner()?;
        let _activation = match owner.session_activation.try_lock() {
            Ok(guard) => guard,
            Err(std::sync::TryLockError::WouldBlock) => {
                on_contention();
                owner
                    .session_activation
                    .lock()
                    .map_err(|_| Error::storage())?
            }
            Err(std::sync::TryLockError::Poisoned(_)) => return Err(Error::storage()),
        };
        if !owner.current() {
            return Err(Error::forbidden());
        }
        owner
            .replacement_admission
            .set(route)
            .map_err(|_| Error::forbidden())?;
        self.media_authorization_registry().owner_changed();
        Ok(())
    }
    pub(crate) fn replacement_route(&self) -> Result<Option<Arc<dyn RuntimeReplacementAdmission>>> {
        let Some(owner) = self.runtime_ownership.permit(&self.path)? else {
            return Ok(None);
        };
        if let Some(route) = owner.replacement_admission.get() {
            return Ok(Some(route.clone()));
        }
        // Writer recovery precedes mounting the host. Never create a second
        // operation in this interval, including on a sibling Store handle.
        if owner.session_writer.get().is_some() {
            return Err(Error::new(
                "unavailable",
                "Session replacement owner is not mounted",
            ));
        }
        Ok(None)
    }
    pub(crate) fn route_replacement(
        &self,
        route: Arc<dyn RuntimeReplacementAdmission>,
        credential: &str,
        command: connect_protocol::transitions::TransitionCommand,
        expires_at: Option<i64>,
        proof: Option<&crate::PeerAuthorityGuard>,
    ) -> Result<connect_protocol::transitions::OperationRecord> {
        if let Some(proof) = proof {
            let record = proof.controller_record(credential, &command)?;
            if !proof.current()
                || proof
                    .runtime_controller_witness()
                    .is_none_or(|p| !p.current_in(self))
                || record.is_some() == proof.replacement_pair().is_some()
            {
                return Err(Error::forbidden());
            }
        }
        // Public proof metadata is only a view. The Store resolves the actual
        // credential under the current installation, including delegated IDs.
        let metadata = self.credential_metadata(credential)?;
        metadata.actor.require("connection.replace")?;
        let answer = route.admit(&metadata, command, expires_at, proof)?;
        if proof.is_some_and(|p| !p.current()) {
            return Err(Error::forbidden());
        }
        Ok(answer)
    }
}

#[cfg(test)]
mod replacement_tests {
    #![allow(clippy::unwrap_used)]
    use super::*;
    use connect_protocol::transitions::{OperationRecord, TransitionCommand, TransitionIntent};
    struct Mounted(std::sync::Mutex<Vec<Option<i64>>>);
    impl RuntimeReplacementAdmission for Mounted {
        fn admit(
            &self,
            meta: &crate::CredentialMetadata,
            command: TransitionCommand,
            expires_at: Option<i64>,
            proof: Option<&crate::PeerAuthorityGuard>,
        ) -> Result<OperationRecord> {
            assert!(meta.actor.permits("connection.replace"));
            assert_eq!(command.connection_id.as_deref(), Some("live-source"));
            assert!(proof.is_none());
            self.0.lock().unwrap().push(expires_at);
            Err(Error::new(
                "authority-busy",
                "No retry on the legacy writer",
            ))
        }
    }
    #[test]
    fn recovered_writer_without_a_mounted_replacer_cannot_issue_to_standalone_storage() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::initialize(
            &dir.path().join("state.sqlite3"),
            connect_protocol::Limits::default(),
        )
        .unwrap();
        let writer = Arc::new(
            connect_durable::Durable::open(
                store.path(),
                connect_durable::Config {
                    installation_id: [1; 16],
                    id_secret: [2; 32],
                    transition_journal: Some(
                        store
                            .session_capacity(crate::runtime_transition_journal())
                            .unwrap(),
                    ),
                    ..Default::default()
                },
            )
            .unwrap(),
        );
        assert!(store.replacement_route().unwrap().is_none());
        store.bind_session_writer(&writer).unwrap();
        assert!(store
            .replacement_route()
            .is_err_and(|e| e.code == "unavailable"));
        let owner = store.require_runtime_owner().unwrap();
        assert!(owner
            .standalone_replacement()
            .is_err_and(|e| e.code == "forbidden"));
        store
            .install_replacement_admission(Arc::new(Mounted(Default::default())))
            .unwrap();
        assert!(store.replacement_route().unwrap().is_some());
    }

    #[test]
    fn mounted_replace_dispatches_before_legacy_parent_reads_and_never_falls_through() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::initialize(
            &dir.path().join("state.sqlite3"),
            connect_protocol::Limits::default(),
        )
        .unwrap();
        let alice = store.create_identity("alice").unwrap().id;
        let credential = store
            .issue(&alice, crate::Scope::operator(), crate::now() + 600)
            .unwrap()
            .id;
        let limited = store
            .issue(&alice, crate::Scope::messaging(vec![]), crate::now() + 600)
            .unwrap()
            .id;
        let host = Arc::new(Mounted(std::sync::Mutex::new(Vec::new())));
        store.install_replacement_admission(host.clone()).unwrap();
        assert!(store.install_replacement_admission(host.clone()).is_err());
        let command = TransitionCommand {
            operation_id: "replacement".into(),
            session_id: "session".into(),
            conversation_id: "room".into(),
            connection_id: Some("live-source".into()),
            expected_revision: 1,
            payload_extensions: Default::default(),
            intent: TransitionIntent::Replace {
                retained_connid: "retained".into(),
                endpoint_id: Some("new-device".into()),
                candidate_connid: None,
                video: None,
            },
        };
        let until = crate::now() + 22;
        assert!(store
            .admit_transition_command(&limited, command.clone())
            .is_err());
        let mut crossed = command.clone();
        crossed.connection_id = Some("retained".into());
        assert!(store
            .admit_transition_command(&credential, crossed)
            .is_err());
        assert!(store
            .admit_transition(&credential, command.with_expiry(until))
            .is_err_and(|e| e.code == "authority-busy"));
        assert!(store
            .admit_transition_command(&credential, command)
            .is_err_and(|e| e.code == "authority-busy"));
        assert_eq!(*host.0.lock().unwrap(), vec![Some(until), None]);
        let count: i64 = store
            .connection()
            .unwrap()
            .query_row(
                "SELECT count(*) FROM main.operations WHERE operation_id='replacement'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(count, 0);
    }
}
