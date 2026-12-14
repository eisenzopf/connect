//! Enforce the coordinated writer protocol at the SQL mutation boundary.
//!
//! The registered function does not authorize an operation. Existing Store
//! methods still check the principal, intent and fresh rows. It requires an
//! actual same-Store Write proof, pinned by this exact SQL unit, for the row
//! footprint supplied by persistent schema triggers. The private phase ledger
//! permit is a narrower exact-transaction exception for gain-only phase metadata.
//! A separate sealed scoped-handoff permit additionally pins real Connection and
//! Record Writers plus complete current Readers for exact native move/retirement
//! row deltas. It never converts a Connection proof into a Conversation Writer.
//! A separate captured Data-control permit pins full current Readers and the
//! exact operation Record Writer, consuming complete typed row deltas once. Its
//! descriptor recovery is nongrant metadata; it never changes AV permissions.
//! These permits acquire no fences and read no SQL inside SQLite callbacks.
use crate::media_authorization::established;
use crate::{AuthorityGuardSet, AuthorityMode, AuthorityScope, InstallationOwnership, Store};
use connect_protocol::{Error, Result};
use rusqlite::{functions::FunctionFlags, Connection};
use std::collections::BTreeSet;
use std::sync::{Arc, Mutex, Weak};

pub(crate) mod history_retention;
pub(crate) mod phase_ledger;
mod route_changes;
pub(crate) use route_changes::{install_endpoint_triggers, signed_metadata_change};
mod session_owner_changes;
mod session_owner_commit;
pub(crate) use session_owner_changes::install_session_owner_triggers;
pub(crate) mod schema;
mod sip_route_changes;
mod store_changes;
pub(crate) use store_changes::install_store_change_triggers;
pub use store_changes::{OperationStateChange, StoreChange, StoreChangeSignal};

pub(crate) const FUNCTION: &str = "connect_store_writer_guard_v1";
pub(crate) const MESSAGE_BIRTH_FUNCTION: &str = "connect_store_message_birth_v1";

pub(crate) const PARENT_BIRTH_FUNCTION: &str = "connect_store_parent_birth_v1";

#[derive(Clone, Copy, PartialEq, Eq)]
enum BirthKind {
    Message,
    Artifact,
    ArtifactUpload,
    Call,
    SipLeg,
    InvitedSession,
}
struct BirthKey {
    kind: BirthKind,
    id: String,
    conversation: String,
    nonce: u64,
}

#[derive(Default)]
struct Slot {
    active: bool,
    failed: bool,
    proofs: Vec<Arc<AuthorityGuardSet>>,
    // Identity of the actual primary Connection borrowed by this Unit. This
    // tag is compared only; it is never dereferenced or an authorization grant.
    connection: usize,
    /// Rows that connection had changed when this Unit began.
    changes_before: u64,
    next_birth_nonce: u64,
    birth: Option<BirthKey>,
    phase_ledger: Option<phase_ledger::Active>,
    history: Option<history_retention::Batch>,
    owner: Option<Arc<InstallationOwnership>>,
    established_changes: BTreeSet<established::Key>,
    established_insert_changes: BTreeSet<established::Key>,
    pending_changes: store_changes::Pending,
    /// Changes a commit in this Unit made. Kept across a later rollback in the
    /// same Unit: a spurious wake is harmless, a lost one not.
    committed_changes: Vec<StoreChange>,
    /// This Unit changed an authority fact; caching resumes when it ends.
    facts_change: Option<crate::authority_facts::Change>,
    /// This Unit reached COMMIT; state facts are kept again when it ends.
    state_change: Option<crate::authority_facts::Change>,
    endpoint_changes: crate::endpoint_directory::Suspended,
    membership_changes: crate::runtime_membership::Suspended,
    established_suspended: Vec<Arc<established::Route>>,
    owner_suspended: Vec<Arc<crate::NativeSessionOwner>>,
    owner_tokens: std::collections::BTreeMap<established::Key, i64>,
}

/// One state for the sole primary SQL connection, never packet observers.
pub(crate) struct State {
    slot: Mutex<Slot>,
    registry: Weak<crate::media_authorization::Registry>,
}

impl State {
    /// Called on the same connection after COMMIT, while the original
    /// writer still holds the SQL Unit. Never attach to a newer ticket
    /// obtained by another handle for the same installation.
    pub(crate) fn committed_invitation(
        &self,
        receipt: Box<crate::session_invitations::publication::Publication>,
    ) {
        if let Ok(slot) = self.slot.lock() {
            if slot.active && !slot.failed {
                if let Some(ticket) = slot.membership_changes.get(receipt.session()) {
                    ticket.bind_invitation(receipt);
                }
            }
        }
    }

    pub(crate) fn new(registry: &Arc<crate::media_authorization::Registry>) -> Arc<Self> {
        Arc::new(Self {
            slot: Mutex::new(Slot::default()),
            registry: Arc::downgrade(registry),
        })
    }

    pub(crate) fn require_healthy(&self) -> Result<()> {
        let slot = self.slot.lock().map_err(|_| Error::storage())?;
        if slot.failed {
            Err(Error::storage())
        } else {
            Ok(())
        }
    }

    pub(crate) fn register(self: &Arc<Self>, connection: &Connection) -> Result<()> {
        let state = self.clone();
        connection
            .create_scalar_function(FUNCTION, 2, FunctionFlags::SQLITE_UTF8, move |context| {
                let kind = context.get::<String>(0)?;
                let id = context.get::<Option<String>>(1)?;
                if kind == "owned-record-reservation" {
                    return Ok(i64::from(state.permits("record", id.as_deref())));
                }
                if !state.permits(&kind, id.as_deref()) {
                    return Err(rusqlite::Error::UserFunctionError(Box::new(
                        std::io::Error::new(
                            std::io::ErrorKind::PermissionDenied,
                            "Coordinated Store mutation required",
                        ),
                    )));
                }
                Ok(1_i64)
            })
            .map_err(|_| Error::storage())?;
        let state = self.clone();
        connection
            .create_scalar_function(
                MESSAGE_BIRTH_FUNCTION,
                2,
                FunctionFlags::SQLITE_UTF8,
                move |context| {
                    let message = context.get::<String>(0)?;
                    let conversation = context.get::<String>(1)?;
                    Ok(i64::from(
                        state.message_birth_matches(&message, &conversation),
                    ))
                },
            )
            .map_err(|_| Error::storage())?;
        let state = self.clone();
        connection
            .create_scalar_function(
                PARENT_BIRTH_FUNCTION,
                3,
                FunctionFlags::SQLITE_UTF8,
                move |context| {
                    let kind = context.get::<String>(0)?;
                    let id = context.get::<String>(1)?;
                    let conversation = context.get::<String>(2)?;
                    let kind = match kind.as_str() {
                        "artifact" => Some(BirthKind::Artifact),
                        "artifact-upload" => Some(BirthKind::ArtifactUpload),
                        "call" => Some(BirthKind::Call),
                        "sip-leg" => Some(BirthKind::SipLeg),
                        "invited-session" => Some(BirthKind::InvitedSession),
                        _ => None,
                    };
                    Ok(i64::from(kind.is_some_and(|kind| {
                        state.birth_matches(kind, &id, &conversation)
                    })))
                },
            )
            .map_err(|_| Error::storage())?;
        self.register_phase_ledger(connection)?;
        self.register_history_retention(connection)?;
        self.register_established_changes(connection)?;
        self.register_owner_receipts(connection)?;
        self.register_store_changes(connection)?;
        let state = self.clone();
        crate::authority_facts::register(connection, move || {
            state.slot.lock().is_ok_and(|mut slot| {
                if slot.facts_change.is_none() {
                    let owner = slot.owner.clone();
                    slot.facts_change = Some(crate::authority_facts::Change::begin(
                        owner,
                        crate::authority_facts::Kind::Authority,
                    ));
                }
                true
            })
        })?;
        // Even crate-private SQL can issue COMMIT/ROLLBACK explicitly. Never
        // allow a namespace permit to survive a successful transaction boundary.
        let state = self.clone();
        connection.commit_hook(Some(move || state.before_commit()));
        let state = self.clone();
        connection.rollback_hook(Some(move || {
            crate::authority_facts::footprint::undone();
            let previous = if let Ok(mut slot) = state.slot.lock() {
                slot.birth = None;
                slot.history = None;
                slot.established_changes.clear();
                slot.established_insert_changes.clear();
                slot.pending_changes.clear();
                slot.phase_ledger.take()
            } else {
                if let Some(registry) = state.registry.upgrade() {
                    registry.invalidate_all();
                }
                None
            };
            drop(previous);
        }));
        Ok(())
    }

    fn message_birth_matches(&self, message: &str, conversation: &str) -> bool {
        self.birth_matches(BirthKind::Message, message, conversation)
    }
    fn birth_matches(&self, kind: BirthKind, id: &str, conversation: &str) -> bool {
        self.slot.lock().is_ok_and(|slot| {
            slot.active
                && !slot.failed
                && slot.birth.as_ref().is_some_and(|birth| {
                    birth.kind == kind && birth.id == id && birth.conversation == conversation
                })
        })
    }
    pub(crate) fn new_message_birth<'a>(
        self: &Arc<Self>,
        connection: &'a Connection,
        id: &str,
        conversation: &str,
    ) -> Result<NamespaceBirth<'a>> {
        self.new_birth(connection, BirthKind::Message, id, conversation)
    }
    pub(crate) fn new_artifact_birth<'a>(
        self: &Arc<Self>,
        connection: &'a Connection,
        id: &str,
        conversation: &str,
    ) -> Result<NamespaceBirth<'a>> {
        self.new_birth(connection, BirthKind::Artifact, id, conversation)
    }
    pub(crate) fn artifact_upload<'a>(
        self: &Arc<Self>,
        connection: &'a Connection,
        id: &str,
        conversation: &str,
    ) -> Result<NamespaceBirth<'a>> {
        self.new_birth(connection, BirthKind::ArtifactUpload, id, conversation)
    }
    pub(crate) fn new_call_birth<'a>(
        self: &Arc<Self>,
        connection: &'a Connection,
        id: &str,
        conversation: &str,
    ) -> Result<NamespaceBirth<'a>> {
        self.new_birth(connection, BirthKind::Call, id, conversation)
    }
    pub(crate) fn new_sip_leg_birth<'a>(
        self: &Arc<Self>,
        connection: &'a Connection,
        id: &str,
        conversation: &str,
    ) -> Result<NamespaceBirth<'a>> {
        self.new_birth(connection, BirthKind::SipLeg, id, conversation)
    }
    pub(crate) fn new_invited_session_birth<'a>(
        self: &Arc<Self>,
        connection: &'a Connection,
        id: &str,
        conversation: &str,
    ) -> Result<NamespaceBirth<'a>> {
        self.new_birth(connection, BirthKind::InvitedSession, id, conversation)
    }
    /// Fixed namespace kinds only. The same actual-Unit/write-transaction,
    /// commit/rollback hook and nonce rules apply to every newly born parent.
    fn new_birth<'a>(
        self: &Arc<Self>,
        connection: &'a Connection,
        kind: BirthKind,
        id: &str,
        conversation: &str,
    ) -> Result<NamespaceBirth<'a>> {
        let connection_tag = connection as *const Connection as usize;
        // SQLite does not call commit_hook for a read-only transaction. The
        // actual main database must already own its write transaction, as every
        // production message writer does with BEGIN IMMEDIATE.
        if connection
            .transaction_state(Some(rusqlite::DatabaseName::Main))
            .map_err(|_| Error::storage())?
            != rusqlite::TransactionState::Write
        {
            return Err(Error::storage());
        }
        {
            let slot = self.slot.lock().map_err(|_| Error::storage())?;
            if !slot.active
                || slot.failed
                || slot.connection != connection_tag
                || slot.birth.is_some()
                || slot.phase_ledger.is_some()
                || slot.history.is_some()
                || connection.is_autocommit()
            {
                return Err(Error::storage());
            }
        }
        let exists: bool = connection
            .query_row(
                match kind {
                    BirthKind::Message => "SELECT EXISTS(SELECT 1 FROM messages WHERE id=?1)",
                    BirthKind::Artifact => "SELECT EXISTS(SELECT 1 FROM artifacts WHERE id=?1)",
                    BirthKind::ArtifactUpload => {
                        "SELECT EXISTS(SELECT 1 FROM artifacts WHERE id=?1 AND state='uploading')"
                    }
                    BirthKind::Call => "SELECT EXISTS(SELECT 1 FROM voice_calls WHERE id=?1)",
                    BirthKind::SipLeg => "SELECT EXISTS(SELECT 1 FROM sip_legs WHERE id=?1)",
                    BirthKind::InvitedSession => {
                        "SELECT EXISTS(SELECT 1 FROM sessions WHERE id=?1)"
                    }
                },
                [id],
                |row| row.get(0),
            )
            .map_err(|_| Error::storage())?;
        if exists != (kind == BirthKind::ArtifactUpload) {
            return Err(Error::new(
                "conflict",
                match kind {
                    BirthKind::Artifact => "Artifact identity is unavailable",
                    BirthKind::ArtifactUpload => "Artifact is not accepting uploads",
                    BirthKind::Message => "Message identity is unavailable",
                    BirthKind::Call => "Call identity is unavailable",
                    BirthKind::SipLeg => "SIP leg identity is unavailable",
                    BirthKind::InvitedSession => "Session identity is unavailable",
                },
            ));
        }
        let mut slot = self.slot.lock().map_err(|_| Error::storage())?;
        if !slot.active
            || slot.failed
            || slot.connection != connection_tag
            || slot.birth.is_some()
            || slot.phase_ledger.is_some()
            || slot.history.is_some()
            || connection.is_autocommit()
        {
            return Err(Error::storage());
        }
        let nonce = slot
            .next_birth_nonce
            .checked_add(1)
            .ok_or_else(Error::storage)?;
        slot.next_birth_nonce = nonce;
        slot.birth = Some(BirthKey {
            kind,
            id: id.into(),
            conversation: conversation.into(),
            nonce,
        });
        Ok(NamespaceBirth {
            state: self.clone(),
            nonce,
            _connection: std::marker::PhantomData,
        })
    }

    fn permits(&self, kind: &str, id: Option<&str>) -> bool {
        let Ok(slot) = self.slot.lock() else {
            return false;
        };
        if !slot.active || slot.failed {
            return false;
        }
        // Explicit schema-classified bookkeeping still requires this registered
        // Store SQL unit. It cannot be used for an authority-bearing row.
        if kind == "bookkeeping" {
            return id.is_none();
        }
        let Some(id) = id else {
            return false;
        };
        let scope = match kind {
            "identity" => AuthorityScope::identity(id, AuthorityMode::Write),
            "conversation" => AuthorityScope::conversation(id, AuthorityMode::Write),
            "record" => AuthorityScope::record(id, AuthorityMode::Write),
            _ => return false,
        };
        scope.is_ok_and(|scope| {
            slot.proofs
                .iter()
                .any(|proof| proof.covers(&[scope.clone()]))
        })
    }

    /// Called only after the primary SQL mutex is owned. No permit survives a
    /// connection unit or can be inherited by its next caller.
    pub(crate) fn enter(
        self: &Arc<Self>,
        connection: &Connection,
        owner: Option<&Arc<InstallationOwnership>>,
    ) -> Result<Unit> {
        let mut slot = self.slot.lock().map_err(|_| Error::storage())?;
        if slot.active
            || slot.failed
            || !connection.is_autocommit()
            || !slot.proofs.is_empty()
            || slot.birth.is_some()
            || slot.phase_ledger.is_some()
            || slot.history.is_some()
        {
            slot.failed = true;
            return Err(Error::storage());
        }
        slot.active = true;
        slot.owner = owner.cloned();
        slot.connection = connection as *const Connection as usize;
        slot.changes_before = connection.total_changes();
        crate::authority_facts::footprint::unit_begins();
        Ok(Unit {
            state: self.clone(),
        })
    }
}

/// A stack-bound permit, never returned by the public Store API. A rollback
/// invalidates its nonce; a stale Drop cannot clear a later transaction's permit.
pub(crate) struct NamespaceBirth<'a> {
    state: Arc<State>,
    nonce: u64,
    _connection: std::marker::PhantomData<&'a Connection>,
}
impl Drop for NamespaceBirth<'_> {
    fn drop(&mut self) {
        if let Ok(mut slot) = self.state.slot.lock() {
            if slot
                .birth
                .as_ref()
                .is_some_and(|birth| birth.nonce == self.nonce)
            {
                slot.birth = None;
            }
        } else if let Some(registry) = self.state.registry.upgrade() {
            registry.invalidate_all();
        }
    }
}

pub(crate) struct Unit {
    state: Arc<State>,
}

impl Unit {
    pub(crate) fn bind(
        &self,
        store: &Store,
        proof: &Arc<AuthorityGuardSet>,
        required: &[AuthorityScope],
    ) -> Result<()> {
        // `required` is freshly derived by the same mutator before DML. A
        // reader, foreign Store or insufficient writer cannot be converted.
        if !Arc::ptr_eq(&self.state, &store.authority_writer_boundary)
            || required.is_empty()
            || required.iter().any(|scope| scope.write_scope() != *scope)
            || !store.authority_covers(proof, required)
        {
            return Err(Error::forbidden());
        }
        let mut slot = self.state.slot.lock().map_err(|_| Error::storage())?;
        if !slot.active || slot.failed {
            return Err(Error::storage());
        }
        if slot.owner.is_none() {
            // Do not acquire a physical installation lock from a SQLite callback.
            drop(slot);
            let owner = InstallationOwnership::for_store(store.path())?;
            slot = self.state.slot.lock().map_err(|_| Error::storage())?;
            if !slot.active || slot.failed {
                return Err(Error::storage());
            }
            slot.owner = Some(owner);
        }
        if !slot.proofs.iter().any(|old| Arc::ptr_eq(old, proof)) {
            if slot.proofs.len() >= 32 {
                return Err(Error::new(
                    "capacity-exceeded",
                    "SQL mutation proof capacity exceeded",
                ));
            }
            slot.proofs.push(proof.clone());
        }
        Ok(())
    }

    /// The SQL mutex is still held. Complete or roll back SQL before dropping
    /// pinned Write guards and their publication-exclusion notices.
    pub(crate) fn finish(&self, store: &Store, connection: &Connection) {
        let statements = crate::authority_facts::footprint::unit_ends();
        let clean = connection.is_autocommit()
            || (connection.execute_batch("ROLLBACK").is_ok() && connection.is_autocommit());
        if !clean {
            if let Some(registry) = self.state.registry.upgrade() {
                registry.invalidate_all();
            }
        }
        let (
            proofs,
            phase,
            owner,
            established,
            endpoints,
            memberships,
            owners,
            tokens,
            changes,
            mut facts,
        ) = if let Ok(mut slot) = self.state.slot.lock() {
            if let Some(owner) = &slot.owner {
                let rows = connection
                    .total_changes()
                    .saturating_sub(slot.changes_before);
                crate::authority_facts::rows_changed(owner, rows);
            }
            slot.failed |= !clean
                || slot.birth.is_some()
                || slot.phase_ledger.is_some()
                || slot.history.is_some();
            slot.birth = None;
            slot.history = None;
            let phase = slot.phase_ledger.take();
            let owner = slot.owner.take();
            slot.established_changes.clear();
            slot.established_insert_changes.clear();
            let established = std::mem::take(&mut slot.established_suspended);
            slot.connection = 0;
            slot.active = false;
            (
                std::mem::take(&mut slot.proofs),
                phase,
                owner,
                established,
                std::mem::take(&mut slot.endpoint_changes),
                std::mem::take(&mut slot.membership_changes),
                std::mem::take(&mut slot.owner_suspended),
                std::mem::take(&mut slot.owner_tokens),
                std::mem::take(&mut slot.committed_changes),
                (slot.facts_change.take(), slot.state_change.take()),
            )
        } else {
            (
                Vec::new(),
                None,
                None,
                Vec::new(),
                Default::default(),
                Default::default(),
                Vec::new(),
                Default::default(),
                Vec::new(),
                (None, None),
            )
        };
        // SQL has committed or rolled back, and nobody else can write yet.
        let committed = facts.1.is_some();
        let known = owner.as_ref().map(|owner| owner.facts().known());
        let read = crate::authority_facts::settle(
            known.filter(|_| clean && committed),
            connection,
            statements.as_ref(),
        );
        if let (Some(change), Some(owner), Some(statements)) = (&mut facts.1, &owner, &statements) {
            let known = owner.facts().known();
            change.wrote(
                clean
                    .then(|| {
                        crate::authority_facts::footprint::written(known, connection, statements)
                    })
                    .flatten(),
            );
            change.read(read);
        }
        drop(facts);
        if !tokens.is_empty() || !owners.is_empty() {
            let committed = clean
                .then(|| session_owner_commit::take_committed(connection, &tokens))
                .and_then(Result::ok);
            for session in owners {
                session.resolve_writer(committed.as_ref());
            }
        }
        // Reconcile exact facts while the original writer and sole SQL Unit
        // still own custody. No callback runs on a packet executor.
        if let Some(owner) = owner.as_ref().filter(|_| !memberships.is_empty()) {
            owner
                .memberships
                .settle(connection, memberships, clean && owner.current());
        }
        if !endpoints.is_empty() {
            store
                .media_authorization
                .endpoints
                .settle(connection, endpoints, clean);
        }
        for route in established {
            if let Some(owner) = owner.as_ref().filter(|owner| clean && owner.current()) {
                route.reconcile(store, connection, owner);
            } else {
                route.epoch.revoke();
            }
        }
        if let Some(owner) = &owner {
            owner.store_changed(&changes, committed, &proofs);
        }
        drop(phase);
        drop(proofs);
        drop(owner);
    }
}

#[cfg(test)]
mod tests;
