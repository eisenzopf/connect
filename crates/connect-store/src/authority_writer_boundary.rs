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
pub(crate) mod occupancy;
pub(crate) mod phase_ledger;
mod route_changes;
pub(crate) use route_changes::install_endpoint_triggers;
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

/// Give a private, unpublished copy of the database its own name. Nothing else
/// can hold its file yet, so the whole installation is exclusively ours.
pub(crate) fn rename_offline_copy(copy: &Connection, schema: u32) -> Result<()> {
    own_offline(copy)?;
    // The new copy takes no incoming calls until an operator says so.
    let sql = if schema >= 165 {
        "UPDATE installation SET copy_id=lower(hex(randomblob(16))),
         provider_account_copy='',provider_account_at=0"
    } else {
        "UPDATE installation SET copy_id=lower(hex(randomblob(16)))"
    };
    let named = copy.execute(sql, []).map_err(|_| Error::storage())?;
    if named != 1 {
        return Err(Error::storage());
    }
    Ok(())
}
/// The caller holds the whole stopped installation. Let this connection write
/// the installation row and no other guarded one.
pub(crate) fn own_offline(copy: &Connection) -> Result<()> {
    copy.create_scalar_function(
        FUNCTION,
        2,
        FunctionFlags::SQLITE_UTF8,
        |context| match context.get::<String>(0)?.as_str() {
            "bookkeeping" | "exclusive-installation" => Ok(1_i64),
            _ => Err(rusqlite::Error::InvalidQuery),
        },
    )
    .map_err(|_| Error::storage())
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum BirthKind {
    Message,
    Artifact,
    ArtifactUpload,
    Call,
    SipLeg,
}
struct BirthKey {
    kind: BirthKind,
    id: String,
    conversation: String,
    nonce: u64,
    sip: Option<SipAudience>,
}
struct SipAudience {
    session: String,
    epochs: Vec<(String, u64)>,
}

#[derive(Default)]
struct Slot {
    active: bool,
    failed: bool,
    proofs: Vec<Arc<AuthorityGuardSet>>,
    // Identity of the actual primary Connection borrowed by this Unit. This
    // tag is compared only; it is never dereferenced or an authorization grant.
    connection: usize,
    next_birth_nonce: u64,
    birth: Option<BirthKey>,
    phase_ledger: Option<phase_ledger::Active>,
    history: Option<history_retention::Batch>,
    owner: Option<Arc<InstallationOwnership>>,
    established_changes: BTreeSet<established::Key>,
    established_insert_changes: BTreeSet<established::Key>,
    pending_changes: store_changes::Pending,
    occupancy: occupancy::Changes,
    /// Changes a commit in this Unit made. Kept across a later rollback in the
    /// same Unit: a spurious wake is harmless, a lost one not.
    committed_changes: Vec<StoreChange>,
    /// Brackets COMMIT until this writer releases the SQL unit.
    state_change: Option<crate::authority_facts::Change>,
    endpoint_changes: crate::endpoint_directory::Suspended,
    membership_changes: crate::runtime_membership::Suspended,
    established_suspended: Vec<Arc<established::Route>>,
    owner_suspended: Vec<Arc<crate::NativeSessionOwner>>,
    owner_tokens: std::collections::BTreeMap<established::Key, i64>,
    journal_owner_changes: JournalOwnerChanges,
    /// Where the journal stood when this Unit got its owner.
    journal_growth: Option<u64>,
}

/// One SQL unit can own several transactions. Keep a later transaction's
/// rollback from undoing a withdrawal that already became visible.
#[derive(Default)]
struct JournalOwnerChanges {
    staged: BTreeSet<established::Key>,
    proposed: BTreeSet<established::Key>,
    confirmed: BTreeSet<established::Key>,
    appended: bool,
}

impl JournalOwnerChanges {
    // Reaching another transaction means SQLite accepted the last proposal.
    // A veto would have run rollback_hook before returning to the caller.
    fn next_transaction(&mut self) {
        self.confirmed.append(&mut self.proposed);
    }

    fn propose(&mut self) {
        // A later *empty* rollback has no intervening write to signal a new
        // transaction. A real MovementTransaction fences the installation on
        // any COMMIT failure, so never reopen an append-backed withdrawal in
        // that ambiguous case. Other proposals can still be vetoed cleanly.
        if std::mem::take(&mut self.appended) {
            self.confirmed.append(&mut self.staged);
        } else {
            self.proposed = std::mem::take(&mut self.staged);
        }
    }

    fn rollback(&mut self) {
        self.staged.clear();
        self.proposed.clear();
        self.appended = false;
    }

    fn finish(&mut self) -> BTreeSet<established::Key> {
        self.next_transaction();
        std::mem::take(self).confirmed
    }
}

impl Slot {
    fn journal_order(&self) -> Option<&connect_durable::JournalOrder> {
        Some(&self.owner.as_ref()?.session_writer.get()?.journal_order)
    }
}

/// One state for the sole primary SQL connection, never packet observers.
pub(crate) struct State {
    slot: Mutex<Slot>,
    registry: Weak<crate::media_authorization::Registry>,
}

impl State {
    pub(crate) fn new(registry: &Arc<crate::media_authorization::Registry>) -> Arc<Self> {
        Arc::new(Self {
            slot: Mutex::new(Slot::default()),
            registry: Arc::downgrade(registry),
        })
    }

    /// Only the current writer can identify its own precommit suspension.
    pub(crate) fn movement_ticket(
        &self,
        session: &str,
    ) -> Result<Arc<crate::runtime_membership::Ticket>> {
        let slot = self.slot.lock().map_err(|_| Error::storage())?;
        slot.membership_changes
            .get(session)
            .cloned()
            .ok_or_else(Error::storage)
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
                        _ => None,
                    };
                    Ok(i64::from(kind.is_some_and(|kind| {
                        state.birth_matches(kind, &id, &conversation)
                    })))
                },
            )
            .map_err(|_| Error::storage())?;
        // Five arguments identify one frozen SIP audience row. The
        // three-argument parent test alone cannot authorize a recipient.
        let state = self.clone();
        connection
            .create_scalar_function(
                PARENT_BIRTH_FUNCTION,
                5,
                FunctionFlags::SQLITE_UTF8,
                move |context| {
                    let id = context.get::<String>(0)?;
                    let conversation = context.get::<String>(1)?;
                    let session = context.get::<String>(2)?;
                    let recipient = (context.get::<String>(3)?, context.get::<u64>(4)?);
                    Ok(i64::from(state.slot.lock().is_ok_and(|slot| {
                        slot.active
                            && !slot.failed
                            && slot.owner.as_ref().is_some_and(|owner| owner.current())
                            && slot.birth.as_ref().is_some_and(|birth| {
                                birth.kind == BirthKind::SipLeg
                                    && birth.id == id
                                    && birth.conversation == conversation
                                    && birth.sip.as_ref().is_some_and(|audience| {
                                        audience.session == session
                                            && audience.epochs.binary_search(&recipient).is_ok()
                                    })
                            })
                    })))
                },
            )
            .map_err(|_| Error::storage())?;
        self.register_phase_ledger(connection)?;
        self.register_history_retention(connection)?;
        self.register_established_changes(connection)?;
        self.register_owner_receipts(connection)?;
        self.register_store_changes(connection)?;
        self.register_occupancy(connection)?;
        // Even crate-private SQL can issue COMMIT/ROLLBACK explicitly. Never
        // allow a namespace permit to survive a successful transaction boundary.
        let state = self.clone();
        connection.commit_hook(Some(move || state.before_commit()));
        let state = self.clone();
        connection.rollback_hook(Some(move || {
            let previous = if let Ok(mut slot) = state.slot.lock() {
                slot.birth = None;
                slot.history = None;
                slot.established_changes.clear();
                slot.journal_owner_changes.rollback();
                slot.established_insert_changes.clear();
                let slot = &mut *slot;
                slot.rollback_debit();
                if let Some(order) = slot.journal_order() {
                    order.rollback(slot.connection);
                }
                slot.pending_changes.rollback(&mut slot.committed_changes);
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
            sip: None,
        });
        Ok(NamespaceBirth {
            state: self.clone(),
            nonce,
            connection,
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
        slot.occupancy = Default::default();
        slot.journal_growth = owner.and_then(|owner| owner.journal_growth());
        slot.owner = owner.cloned();
        slot.connection = connection as *const Connection as usize;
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
    connection: &'a Connection,
}
impl NamespaceBirth<'_> {
    /// Capture only the original Session appearances. No SQLite callback
    /// reads the roster or takes its locks. A rollback or stale nonce
    /// invalidates the audience along with the parent permit.
    pub(crate) fn sip_audience(&self, conversation: &str, session: &str) -> Result<String> {
        let owner = crate::audience::session_runtime(self.connection)?;
        let epochs = owner.memberships.original_epochs(conversation, session)?;
        let encoded = serde_json::to_string(&epochs).map_err(|_| Error::storage())?;
        let mut slot = self.state.slot.lock().map_err(|_| Error::storage())?;
        if !slot.active || slot.failed || !owner.current() {
            return Err(Error::forbidden());
        }
        let birth = slot
            .birth
            .as_mut()
            .filter(|birth| {
                birth.nonce == self.nonce
                    && birth.kind == BirthKind::SipLeg
                    && birth.conversation == conversation
                    && birth.sip.is_none()
            })
            .ok_or_else(Error::forbidden)?;
        birth.sip = Some(SipAudience {
            session: session.to_owned(),
            epochs,
        });
        Ok(encoded)
    }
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
            slot.journal_growth = owner.journal_growth();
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
        let clean = connection.is_autocommit()
            || (connection.execute_batch("ROLLBACK").is_ok() && connection.is_autocommit());
        #[cfg(test)]
        if clean {
            let owner = self.state.slot.lock().ok().and_then(|s| s.owner.clone());
            if let Some(owner) = owner {
                owner.facts().session_budget().audit(connection);
            }
        }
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
            journal_owner_changes,
            mut changes,
            uncertain_operations,
            change,
            growth,
        ) = if let Ok(mut slot) = self.state.slot.lock() {
            slot.failed |= !clean
                || slot.birth.is_some()
                || slot.phase_ledger.is_some()
                || slot.history.is_some();
            slot.birth = None;
            slot.history = None;
            let phase = slot.phase_ledger.take();
            if !clean {
                slot.invalidate_disputed_physical();
                if let Some(owner) = &slot.owner {
                    owner.facts().session_budget().invalidate_occupancy();
                }
            }
            if let Some(order) = slot.journal_order() {
                order.finish(connection, clean);
            }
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
                slot.journal_owner_changes.finish(),
                std::mem::take(&mut slot.committed_changes),
                slot.pending_changes.finish(),
                slot.state_change.take(),
                slot.journal_growth.take(),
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
                BTreeSet::new(),
                Vec::new(),
                Default::default(),
                None,
                None,
            )
        };
        // SQL has committed or rolled back, and nobody else can write yet.
        let committed = change.is_some();
        drop(change);
        if !tokens.is_empty() || !owners.is_empty() {
            let committed = clean
                .then(|| {
                    if tokens.is_empty() {
                        Ok(BTreeSet::new())
                    } else {
                        session_owner_commit::take_committed(connection, &tokens)
                    }
                })
                .and_then(Result::ok)
                .map(|mut keys| {
                    keys.extend(journal_owner_changes);
                    keys
                });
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
            uncertain_operations.resolve(clean.then_some(connection), &mut changes);
            owner.store_changed(&changes, committed, &proofs);
        }
        drop(phase);
        drop(proofs);
        if let Some(owner) = &owner {
            owner.announce_journal(growth);
        }
        drop(owner);
    }
}

#[cfg(test)]
mod tests;
