//! The Store still owns the transaction containing a confirmed physical
//! change. It borrows the ordered writer's next Session number under the
//! same BEGIN IMMEDIATE fence. Keep the original installation order relative
//! to ordinary events in the transaction. Never queue work on a writer
//! while holding that writer's SQLite file lock.
pub(crate) mod history;
mod order;
pub use order::{JournalCut, JournalMark, JournalOrder};
pub(crate) mod store_originals;
use crate::originals::{Name, Originals, Owner};
use crate::session_journal::{append, Fact, Phase, SUBJECT_TASK_EFFECT, SUBJECT_TOPOLOGY_PROGRESS};
use crate::session_journal::{SUBJECT_INCOMING_CONTACT, SUBJECT_PROVIDER_EFFECT};
use crate::{Durable, Error, Result};
use history::History;
use rusqlite::{DatabaseName, Transaction, TransactionState};
use std::sync::{Arc, Mutex, MutexGuard};

/// The Store verifies the sealed body and its exact scope at restoration.
/// Reject invalid outer facts before recording a command name or a delivery.
pub(crate) fn sealed_application(f: &Fact) -> bool {
    use sha2::{Digest, Sha256};
    let Phase::Immediate {
        mutation_id,
        digest,
    } = &f.phase
    else {
        return false;
    };
    f.session_k.is_none()
        && f.revision.is_some_and(|v| v > 0)
        && f.body.len() > 28
        && <[u8; 32]>::from(Sha256::digest(&f.body)) == *digest
        && match f.subject_kind {
            crate::session_journal::SUBJECT_ROUTING => {
                matches!(f.revision, Some(1 | 2))
                    && f.deliveries.is_empty()
                    && (f.actor_k > 0 || (f.actor_k == 0 && f.conversation_k.is_none()))
            }
            crate::session_journal::SUBJECT_TELEPHONE => {
                f.conversation_k.is_some()
                    && f.actor_k > 0
                    && f.deliveries.len() <= 256
                    && !mutation_id.is_empty()
                    && f.deliveries
                        .iter()
                        .all(|d| d.projection == 1 && d.membership_epoch.is_some())
            }
            _ => false,
        }
}

fn frees_a_dial(fact: &Fact) -> bool {
    fact.subject_kind == crate::session_journal::SUBJECT_PRIVATE_CONSULTATION
        && fact.session_k.is_none()
        && fact.conversation_k.is_some()
        && fact.revision.is_some_and(|revision| revision > 1)
        && matches!(&fact.phase, Phase::Immediate { mutation_id, .. }
            if mutation_id.starts_with("private_exec_sip_"))
        && matches!(fact.deliveries.as_slice(), [one] if one.recipient_k == fact.actor_k)
        && serde_json::from_slice::<serde_json::Value>(&fact.body)
            .is_ok_and(|body| body["sip"]["action"]["free"].is_object())
}

/// Account custody has no Conversation delivery, even when it names a call.
/// Only an explicit decision or an automatic binding consumes a receipt.
pub(crate) fn private_contact(f: &Fact) -> bool {
    use sha2::{Digest, Sha256};
    let Phase::Immediate {
        mutation_id,
        digest,
    } = &f.phase
    else {
        return false;
    };
    let body_digest = Sha256::digest(&f.body);
    f.subject_kind == SUBJECT_INCOMING_CONTACT
        && f.session_k.is_none()
        && f.conversation_k.is_none()
        && f.deliveries.is_empty()
        && f.body.len() > 28
        && <[u8; 32]>::from(body_digest) == *digest
        && match f.revision {
            Some(1) => ["voice_capture_", "sms_capture_"]
                .iter()
                .any(|prefix| *mutation_id == format!("{prefix}{body_digest:x}")),
            Some(2) => !mutation_id.is_empty(),
            _ => false,
        }
}

#[derive(Default)]
struct Head {
    operations: crate::movement_ledger::Committed,
    high: i64,
    ordinary: bool,
    order: Option<Arc<JournalOrder>>,
    store: Option<Arc<Mutex<store_originals::StoreOriginals>>>,
    // The ordered worker incorporates these claims before the next job.
    names: Vec<Name>,
    bindings: Vec<crate::provisioning::Assignment>,
    fenced: bool,
}

#[derive(Default)]
pub(crate) struct Sequence(Mutex<Head>);

impl Sequence {
    pub(crate) fn install_operations(
        &self,
        ledger: &crate::movement_ledger::Ledger,
        originals: &Originals,
    ) -> Result<()> {
        self.head()?.operations = crate::movement_ledger::Committed::restored(ledger, originals);
        Ok(())
    }

    pub(crate) fn operation(&self, id: Name) -> Result<crate::movement_ledger::SessionLookup> {
        let answer = self.head()?.operations.select(id);
        Ok(answer())
    }

    pub(crate) fn initialize(&self, high: i64, ordinary: bool) {
        let mut head = self.0.lock().expect("private Session sequence at open");
        head.high = high;
        head.ordinary = ordinary;
    }

    pub(crate) fn fence(&self) {
        self.0.lock().unwrap_or_else(|e| e.into_inner()).fenced = true;
    }

    pub(crate) fn ensure_current(&self) -> Result<()> {
        self.head().map(drop)
    }

    fn head(&self) -> Result<MutexGuard<'_, Head>> {
        let head = self.0.lock().map_err(|_| Error::Storage)?;
        if head.fenced {
            return Err(Error::Closed);
        }
        Ok(head)
    }

    // Both entry points take this short lock only inside a SQLite writer
    // transaction. No room, queue or publication callback is entered here.
    pub(crate) fn adopt(
        &self,
        keys: &mut crate::keys::Keys,
        originals: &mut Originals,
    ) -> Result<()> {
        let mut head = self.head()?;
        if keys.session_seq.checked_add(head.names.len() as i64) != Some(head.high) {
            head.fenced = true;
            return Err(Error::Storage);
        }
        while let Some(name) = head.names.pop() {
            if let Err(e) = originals.restore(name, Owner::Journal) {
                head.fenced = true;
                return Err(e);
            }
        }
        // The store allocates keys in the same signed commit as the alias.
        // Adopt only committed assignments, before validating the next job.
        for assignment in std::mem::take(&mut head.bindings) {
            if let Err(e) = crate::provisioning::adopt(keys, originals, assignment) {
                head.fenced = true;
                return Err(e);
            }
        }
        keys.session_seq = head.high;
        Ok(())
    }

    /// Unlike adoption for a pure read, this runs only under BEGIN IMMEDIATE.
    pub(crate) fn begin_order(
        &self,
        keys: &mut crate::keys::Keys,
        db: &rusqlite::Connection,
    ) -> Result<()> {
        keys.ordinary_high = self
            .head()?
            .order
            .as_ref()
            .map(|order| order.writer_high(db))
            .transpose()?;
        Ok(())
    }

    pub(crate) fn commit_group(
        &self,
        before: i64,
        after: i64,
        ordinary_high: Option<i64>,
        runs: &[(i64, i64)],
        db: &rusqlite::Connection,
        changes: &mut Vec<store_originals::Change>,
        commit: impl FnOnce(&mut crate::movement_ledger::Committed) -> Result<()>,
    ) -> Result<()> {
        // Hold through COMMIT, including the outcome check. A second Store
        // writer must not see an old boundary after SQLite releases it.
        let mut guard = self.head()?;
        let head = &mut *guard;
        if head.high != before || after < before {
            head.fenced = true;
            return Err(Error::Storage);
        }
        let mut store = if changes.is_empty() {
            None
        } else {
            Some(
                head.store
                    .as_ref()
                    .ok_or(Error::Storage)?
                    .lock()
                    .map_err(|_| Error::Storage)?,
            )
        };
        if let Err(e) = commit(&mut head.operations) {
            drop(store);
            // An active transaction still owns the SQLite writer lock and
            // the worker can attempt an explicit rollback. Otherwise the
            // acknowledgement is ambiguous until installation recovery.
            head.fenced = db.is_autocommit();
            return Err(e);
        }
        if let Some(index) = store.as_mut() {
            index.publish(changes);
        }
        drop(store);
        if let Some(order) = &head.order {
            order.publish(order::tag(db), runs, ordinary_high);
        }
        head.high = after;
        Ok(())
    }
}

struct Claim {
    wake: crate::worker::MovementWake,
    sequence: Arc<Sequence>,
    seq: i64,
    anchor: Option<i64>,
    binding: Option<crate::provisioning::Assignment>,
    names: Vec<Name>,
}

/// Retain ownership of the exact Store transaction. A claim cannot be moved
/// to a new transaction on the same connection. Any earlier error drops the
/// transaction without publishing either its fact or its reservation.
#[must_use]
pub struct MovementTransaction<'c> {
    tx: Transaction<'c>,
    claim: std::cell::OnceCell<Claim>,
    attempted: std::cell::Cell<bool>,
}

impl<'c> std::ops::Deref for MovementTransaction<'c> {
    type Target = Transaction<'c>;
    fn deref(&self) -> &Self::Target {
        &self.tx
    }
}

impl<'c> MovementTransaction<'c> {
    pub fn new(mut tx: Transaction<'c>) -> Self {
        // The commit hook is the only possible publication boundary.
        tx.set_drop_behavior(rusqlite::DropBehavior::Rollback);
        Self {
            tx,
            claim: Default::default(),
            attempted: Default::default(),
        }
    }

    /// A precommit caller needs positive evidence of non-application before
    /// disposing a staged chart transition. A commit attempt consumes the
    /// same transaction, so an uncertain commit can never take this path.
    pub fn rollback(self) -> Result<()> {
        self.tx.rollback().map_err(|_| Error::Storage)
    }

    pub fn commit(self) -> Result<i64> {
        self.commit_with_veto(|| {})
    }

    /// Observe only an explicit SQLite commit-hook veto of this transaction.
    /// The caller may then discard its provisional reservation. An IO error,
    /// an unrelated constraint or a missing acknowledgement proves nothing.
    /// Every failed COMMIT still fences the writer until recovery.
    pub fn commit_with_veto(self, vetoed: impl FnOnce()) -> Result<i64> {
        let claim = self
            .claim
            .into_inner()
            .ok_or(Error::Invalid("unstaged movement"))?;
        let mut head = claim.sequence.head()?;
        if head.high.checked_add(1) != Some(claim.seq) {
            return Err(Error::Conflict("stale Session movement"));
        }
        let mut store = match (claim.binding.as_ref(), &head.store) {
            (Some(_), Some(index)) => Some(index.lock().map_err(|_| Error::Storage)?),
            _ => None,
        };
        let connection = order::tag(&self.tx);
        if let Err(error) = self.tx.commit() {
            drop(store);
            head.fenced = true;
            drop(head);
            claim.wake.fence();
            if commit_veto(&error) {
                vetoed();
            }
            return Err(Error::Storage);
        }
        if let (Some(index), Some(binding)) = (store.as_mut(), claim.binding.as_ref()) {
            index.publish_binding(binding);
        }
        drop(store);
        if let (Some(order), Some(anchor)) = (&head.order, claim.anchor) {
            order.publish(connection, &[(claim.seq, anchor)], None);
        }
        head.high = claim.seq + (claim.names.len() - 1) as i64;
        head.names.extend(claim.names);
        head.bindings.extend(claim.binding);
        Ok(claim.seq)
    }
}

impl Durable {
    /// The authorized publication owns the physical result and holds its
    /// Store writer until it consumes the staged transaction or rolls back.
    pub fn append_confirmed_movement(
        &self,
        tx: &MovementTransaction<'_>,
        fact: &Fact,
    ) -> Result<()> {
        self.append_confirmed_movement_group(tx, std::slice::from_ref(fact))
    }

    /// One public Session receipt followed by that original's addressed
    /// progress. Allocate and adopt all names together, returning the Session
    /// sequence for publication even when its operation has two revisions.
    pub fn append_confirmed_movement_group(
        &self,
        tx: &MovementTransaction<'_>,
        facts: &[Fact],
    ) -> Result<()> {
        self.append_store_group(tx, facts, false)
    }

    /// One application mutation can be part of an authorized task transaction.
    /// Borrow the same guarded sequence and publish its name with that commit.
    pub fn append_application(&self, tx: &MovementTransaction<'_>, fact: &Fact) -> Result<()> {
        self.append_application_group(tx, std::slice::from_ref(fact))
    }

    /// Position for an application payload that authenticates its own
    /// sequence. Read only inside the Store's write transaction, before
    /// staging its single group. The writer fence excludes any intervening
    /// commit. This neither consumes a number nor enters the ordered worker.
    pub fn next_application_sequence(&self, tx: &rusqlite::Connection) -> Result<i64> {
        self.require_store_writer(tx)?;
        self.sequence()
            .head()?
            .high
            .checked_add(1)
            .ok_or(Error::Storage)
    }

    pub fn append_application_group(
        &self,
        tx: &MovementTransaction<'_>,
        facts: &[Fact],
    ) -> Result<()> {
        let fact = facts
            .first()
            .ok_or(Error::Invalid("empty application receipt"))?;
        use crate::session_journal::SUBJECT_PROVISIONING;
        use crate::session_journal::{
            SUBJECT_ARTIFACT, SUBJECT_ARTIFACT_RANGE, SUBJECT_MEMBERSHIP, SUBJECT_MESSAGE,
            SUBJECT_RECEIPT_STATE, SUBJECT_WORK,
        };
        if !matches!(
            fact.subject_kind,
            crate::session_journal::SUBJECT_NATIVE_CONTROL
                | crate::session_journal::SUBJECT_NATIVE_COMMAND
                | crate::session_journal::SUBJECT_NATIVE_DATA_WRITE
                | crate::session_journal::SUBJECT_ROUTING
                | crate::session_journal::SUBJECT_TELEPHONE
                | crate::session_journal::SUBJECT_ASSISTANT_LIFECYCLE
                | SUBJECT_INCOMING_CONTACT
                | crate::session_journal::SUBJECT_PROVIDER_EFFECT
                | crate::session_journal::SUBJECT_RELEASE_CUSTODY
                | crate::session_journal::SUBJECT_CREDENTIAL_GRANT
                | crate::session_journal::SUBJECT_CONNECTION_PREPARATION
                | crate::session_journal::SUBJECT_NATIVE_ATTEMPT
                | crate::session_journal::SUBJECT_PROVIDER_JOB
                | crate::session_journal::SUBJECT_TASK_REPLY
                | crate::session_journal::SUBJECT_TASK_GRANT
                | crate::session_journal::SUBJECT_PROTECTED_PARENT
                | crate::session_journal::SUBJECT_PRIVATE_CONSULTATION
                | crate::session_journal::SUBJECT_RECORD_OBJECT
                | crate::session_journal::SUBJECT_RECORD
                | SUBJECT_PROVISIONING
                | SUBJECT_MEMBERSHIP
                | SUBJECT_TASK_EFFECT
                | SUBJECT_WORK
                | SUBJECT_MESSAGE
                | SUBJECT_RECEIPT_STATE
                | SUBJECT_ARTIFACT
                | SUBJECT_ARTIFACT_RANGE
        ) || fact.session_k.is_some()
            || (fact.subject_kind != crate::session_journal::SUBJECT_ROUTING
                && fact.conversation_k.is_none()
                    != (matches!(
                        fact.subject_kind,
                        SUBJECT_PROVISIONING
                            | SUBJECT_INCOMING_CONTACT
                            | crate::session_journal::SUBJECT_CREDENTIAL_GRANT
                    ) || fact.is_record_policy()
                        || fact.is_private_decision()))
            || (matches!(
                fact.subject_kind,
                SUBJECT_PROVISIONING
                    | crate::session_journal::SUBJECT_CREDENTIAL_GRANT
                    | crate::session_journal::SUBJECT_RELEASE_CUSTODY
                    | SUBJECT_TASK_EFFECT
                    | crate::session_journal::SUBJECT_TASK_GRANT
                    | crate::session_journal::SUBJECT_PROTECTED_PARENT
                    | SUBJECT_WORK
            ) && !fact.deliveries.is_empty())
            || (fact.subject_kind == SUBJECT_INCOMING_CONTACT && !private_contact(fact))
            || (matches!(
                fact.subject_kind,
                crate::session_journal::SUBJECT_ROUTING | crate::session_journal::SUBJECT_TELEPHONE
            ) && !sealed_application(fact))
            || (fact.subject_kind == crate::session_journal::SUBJECT_NATIVE_DATA_WRITE
                && (!matches!(&fact.phase,Phase::Immediate{mutation_id,..} if mutation_id.starts_with("native_write_"))
                    || !matches!(fact.deliveries.as_slice(), [] | [_])
                    || fact
                        .deliveries
                        .iter()
                        .any(|d| d.recipient_k != fact.actor_k)))
            || (fact.subject_kind == crate::session_journal::SUBJECT_ASSISTANT_LIFECYCLE
                && (fact.deliveries.len() > 256
                    || !matches!(&fact.phase,Phase::Immediate{mutation_id,..} if mutation_id.starts_with("assistant_effect_"))))
            || (fact.subject_kind == crate::session_journal::SUBJECT_PROVIDER_EFFECT
                && fact.deliveries.len() > 256)
            || (fact.subject_kind == crate::session_journal::SUBJECT_CONNECTION_PREPARATION
                && (fact.deliveries.len() > 256
                    || (fact.deliveries.is_empty()
                        && serde_json::from_slice::<serde_json::Value>(&fact.body)
                            .map_err(|_| Error::Invalid("malformed native preparation"))?
                            ["decision"]["problem"]
                            .is_null())))
            || (fact.subject_kind == crate::session_journal::SUBJECT_NATIVE_CONTROL
                && !fact.is_private_decision()
                && !fact.is_terminal_evidence()
                && (fact.deliveries.len() != 1 || fact.deliveries[0].recipient_k != fact.actor_k))
            || (fact.subject_kind == crate::session_journal::SUBJECT_NATIVE_ATTEMPT
                && (fact.deliveries.len() != 1
                    || fact.deliveries[0].recipient_k != fact.actor_k
                    || !matches!(&fact.phase, Phase::Immediate { mutation_id, .. } if mutation_id.starts_with("native_attempt_"))))
            || (fact.subject_kind == crate::session_journal::SUBJECT_PROTECTED_PARENT
                && (fact.revision != Some(1)
                    || !matches!(&fact.phase,Phase::Immediate{mutation_id,..} if mutation_id.starts_with("custody_"))))
            || (fact.subject_kind == crate::session_journal::SUBJECT_PRIVATE_CONSULTATION
                && (!matches!(&fact.phase,Phase::Immediate{mutation_id,..} if mutation_id.starts_with("private_exec_"))
                    || match &fact.phase {
                        Phase::Immediate { mutation_id, .. }
                            if mutation_id.starts_with("private_exec_sip_")
                                && (2..=256).contains(&fact.deliveries.len()) =>
                        {
                            let v: serde_json::Value = serde_json::from_slice(&fact.body)
                                .map_err(|_| Error::Invalid("private SIP delivery"))?;
                            let sip = &v["sip"];
                            !(sip["action"]["ready"].is_string()
                                || sip["action"]["retire"].is_string())
                                || (sip["notice"]["private"] == true && fact.deliveries.len() != 2)
                                || !sip["notice"]["audience"].as_array().is_some_and(|a| {
                                    a.len() == fact.deliveries.len()
                                        && fact.deliveries.iter().all(|d| {
                                            a.iter().any(|m| {
                                                m[0].as_i64() == Some(d.recipient_k)
                                                    && m[3].as_i64() == d.membership_epoch
                                            })
                                        })
                                })
                        }
                        _ => {
                            fact.deliveries.len() > 1
                                || fact
                                    .deliveries
                                    .iter()
                                    .any(|d| d.recipient_k != fact.actor_k)
                        }
                    }))
            || (fact.subject_kind == SUBJECT_TASK_EFFECT
                && !matches!(&fact.phase,Phase::Immediate{mutation_id,..} if mutation_id.starts_with("task_effect_")))
            || !fact.revision.is_some_and(|rev| rev > 0)
            || (fact.subject_kind == SUBJECT_ARTIFACT_RANGE && !fact.deliveries.is_empty())
            || fact
                .deliveries
                .iter()
                .any(|d| d.projection != 1 || d.membership_epoch.is_none())
        {
            return Err(Error::Invalid("invalid application receipt"));
        }
        self.append_store_group(tx, facts, true)
    }

    fn require_store_writer(&self, tx: &rusqlite::Connection) -> Result<()> {
        let database = self.journal_database.as_ref().ok_or(Error::Storage)?;
        if tx
            .transaction_state(Some(DatabaseName::Main))
            .map_err(crate::check::storage)?
            != TransactionState::Write
        {
            return Err(Error::Invalid(
                "expected one movement in a write transaction",
            ));
        }
        // memdb reports an empty filename. The Store additionally binds
        // the exact installed writer Arc, including its private VFS name.
        let memory = database
            .to_str()
            .is_some_and(|s| s.starts_with("file:/connect-") && s.ends_with("?vfs=memdb"));
        if tx.path().is_none_or(|path| {
            if path.is_empty() {
                !memory
            } else {
                std::path::Path::new(path) != database.as_path()
            }
        }) {
            return Err(Error::Invalid("unbound Session movement"));
        }
        Ok(())
    }

    fn append_store_group(
        &self,
        tx: &MovementTransaction<'_>,
        facts: &[Fact],
        application: bool,
    ) -> Result<()> {
        if tx.attempted.replace(true) {
            return Err(Error::Invalid(
                "expected one movement in a write transaction",
            ));
        }
        self.require_store_writer(tx)?;
        let Some((fact, notices)) = facts.split_first() else {
            return Err(Error::Invalid("empty movement"));
        };
        let Phase::Immediate { mutation_id, .. } = &fact.phase else {
            return Err(Error::Invalid("missing Session movement original"));
        };
        if !application
            && (fact.subject_kind != 7
                || fact.session_k != Some(fact.subject_k)
                || !mutation_id.starts_with("topology_"))
        {
            return Err(Error::Invalid("unbound Session movement"));
        }
        let mut names = vec![Name::new(
            fact.tenant_k,
            fact.actor_k,
            mutation_id.as_bytes(),
        )];
        if fact.is_idle_close() {
            if !notices.is_empty() {
                return Err(Error::Invalid("idle close must stand alone"));
            }
            // Seat the private actor-zero name like every other original.
            // The sequence owner advances once per name, including system work.
        }
        let progress = notices
            .iter()
            .take_while(|f| f.subject_kind == SUBJECT_TOPOLOGY_PROGRESS)
            .count();
        // A native replacement may carry exactly one private custody
        // envelope behind its topology receipt, without any new delivery.
        let custody = (!application
            || matches!(
                fact.subject_kind,
                crate::session_journal::SUBJECT_NATIVE_COMMAND
                    | crate::session_journal::SUBJECT_CONNECTION_PREPARATION
            ))
            && notices.len() == 1
            && notices[0].subject_kind == crate::session_journal::SUBJECT_PROTECTED_PARENT;
        let roles = notices.len() - progress - usize::from(custody);
        // An approved return may retire its separately owned, still open
        // parent. This is the sole exception to an identical actor across
        // the group. Verify the frozen authorization and exact final slot.
        let cancellation = !application
            && roles == 0
            && (2..=3).contains(&progress)
            && matches!(&notices[progress - 1].phase, Phase::Immediate { mutation_id, .. }
                if mutation_id.starts_with("topology_progress_") && mutation_id.ends_with("_cancelled"));
        if cancellation {
            let parse = |bytes: &[u8]| {
                serde_json::from_slice::<serde_json::Value>(bytes)
                    .map_err(|_| Error::Invalid("malformed return cancellation"))
            };
            let root = parse(&fact.body)?;
            let control = &root["effect"]["control"];
            let parent = &notices[progress - 1];
            let decision = parse(&parent.body)?;
            let returned = parse(&notices[progress - 2].body)?;
            if control["action"] != "session.consult.return"
                || control["cancellation"]["principal"].as_i64() != Some(parent.actor_k)
                || control["cancellation"]["progress"] != decision
                || decision["state"] != "cancelled"
                || decision["command"] != "session.consult"
                || returned["command"] != "session.consult.return"
                || returned["state"] != "completed"
                || returned["record"] != root["effect"]["record"]
                || decision["cancelled_by"][0] != returned["record"]
                || decision["record"] != returned["result"]["consultation_record_id"]
            {
                return Err(Error::Invalid("crossed return cancellation"));
            }
        }
        let history = History::required(fact)?;
        History::verify(None, fact)?;
        let native_message = if let Some(history) = history.as_ref() {
            let [message] = notices else {
                return Err(Error::Invalid("missing native history"));
            };
            History::verify(Some(history), message)?
        } else {
            false
        };
        let paired_effect = application
            && matches!(
                fact.subject_kind,
                crate::session_journal::SUBJECT_ARTIFACT
                    | crate::session_journal::SUBJECT_ARTIFACT_RANGE
                    | crate::session_journal::SUBJECT_TELEPHONE
                    | crate::session_journal::SUBJECT_ROUTING
                    | crate::session_journal::SUBJECT_MESSAGE
            )
            && notices.len() == 1
            && notices[0].subject_kind == SUBJECT_TASK_EFFECT;
        // Enrollment reserves both caller-selected names together. These
        // private sibling facts have one issuer, intent and enrollment.
        let enrollment = application
            && fact.subject_kind == crate::session_journal::SUBJECT_PROVISIONING
            && fact.revision == Some(1)
            && notices.len() == 1
            && notices[0].subject_kind == fact.subject_kind
            && notices[0].revision == Some(1)
            && notices[0].deliveries.is_empty()
            && fact.body.starts_with(b"{\"enrollment\":")
            && notices[0].body.starts_with(b"{\"enrollment\":");
        // Keep the original provider prefix scope intact. Private contacts
        // form a suffix with their own account-scoped names. They must never
        // escape as notices, or follow a different tenant's provider scan.
        let split = if application
            && matches!(
                fact.subject_kind,
                SUBJECT_PROVIDER_EFFECT
                    | SUBJECT_INCOMING_CONTACT
                    | crate::session_journal::SUBJECT_MESSAGE
            ) {
            notices
                .iter()
                .position(|n| n.subject_kind == SUBJECT_INCOMING_CONTACT)
                .unwrap_or(notices.len())
        } else {
            notices.len()
        };
        let (notices, contacts) = notices.split_at(split);
        let prefix = &facts[..split + 1];
        // A routed SMS publishes exactly one addressed Send, then either
        // the private decision alone or its fresh capture and decision.
        // The account operator can differ from the message sender.
        if fact.subject_kind == crate::session_journal::SUBJECT_MESSAGE
            && application
            && !contacts.is_empty()
        {
            if !mutation_id.starts_with("sms_delivery_")
                || !notices.is_empty()
                || fact.revision != Some(1)
                || fact.deliveries.is_empty()
                || !matches!(contacts.len(), 1 | 2)
                || contacts.last().is_none_or(|c| c.revision != Some(2))
                || (contacts.len() == 2
                    && (contacts[0].revision != Some(1)
                        || contacts[0].actor_k != contacts[1].actor_k
                        || contacts[0].subject_k != contacts[1].subject_k
                        || !matches!(&contacts[0].phase, Phase::Immediate {mutation_id, ..} if mutation_id.starts_with("sms_capture_"))))
                || serde_json::from_slice::<serde_json::Value>(&fact.body)
                    .map_err(|_| Error::Invalid("invalid incoming SMS envelope"))?["change"]
                    ["incoming"]["sms_contact"]
                    != true
            {
                return Err(Error::Invalid("unbound incoming SMS decision"));
            }
        }
        if !contacts.is_empty() {
            if fact.subject_kind == SUBJECT_PROVIDER_EFFECT
                && (!mutation_id.starts_with("voice_pvoice_")
                    || (!fact.deliveries.is_empty() && fact.revision != Some(1))
                    || (fact.deliveries.is_empty()
                        && (!mutation_id.starts_with("voice_pvoice_route_")
                            || !notices.is_empty())))
            {
                return Err(Error::Invalid("unbound provider contacts"));
            }
            if fact.subject_kind == SUBJECT_INCOMING_CONTACT && !notices.is_empty() {
                return Err(Error::Invalid("interleaved provider contacts"));
            }
        }
        // One authenticated incoming provider scan may observe several
        // resources in the same room. No caller, timestamp or room mixing.
        let imports = application
            && fact.subject_kind == crate::session_journal::SUBJECT_PROVIDER_EFFECT
            && fact.revision == Some(1)
            && mutation_id.starts_with("voice_pvoice_")
            && !fact.deliveries.is_empty()
            && facts.len() <= crate::session_journal::MAX_FACTS
            && prefix
                .iter()
                .map(|entry| entry.subject_k)
                .collect::<std::collections::BTreeSet<_>>()
                .len()
                == prefix.len();
        // Dials that nobody answered before a crash, freed at one moment by the
        // server. Each keeps its own caller, room and original chain.
        let freed = application
            && (2..=crate::session_journal::MAX_FACTS).contains(&facts.len())
            && facts.iter().all(frees_a_dial)
            && facts
                .iter()
                .map(|entry| entry.subject_k)
                .collect::<std::collections::BTreeSet<_>>()
                .len()
                == facts.len();
        if application {
            if !imports
                && !freed
                && !enrollment
                && !custody
                && !paired_effect
                && !native_message
                && !notices.is_empty()
                && fact.subject_kind != crate::session_journal::SUBJECT_MEMBERSHIP
            {
                return Err(Error::Invalid("unexpected application notices"));
            }
        } else if progress > 2 + usize::from(cancellation)
            || (roles != 0 && (roles != 2 || progress == 0))
        {
            return Err(Error::Invalid("movement progress overflow"));
        }
        for (index, notice) in notices.iter().enumerate() {
            let Phase::Immediate {
                mutation_id: id, ..
            } = &notice.phase
            else {
                return Err(Error::Invalid("missing progress original"));
            };
            if custody {
                if !id.starts_with("custody_")
                    || notice.tenant_k != fact.tenant_k
                    || notice.actor_k != fact.actor_k
                    || notice.conversation_k != fact.conversation_k
                    || notice.revision != Some(1)
                    || notice.session_k.is_some()
                    || !notice.deliveries.is_empty()
                {
                    return Err(Error::Invalid("crossed native custody"));
                }
                names.push(Name::new(notice.tenant_k, notice.actor_k, id.as_bytes()));
                continue;
            }
            let scope = if native_message || freed {
                true
            } else if imports {
                notice.subject_kind == fact.subject_kind
                    && notice.revision == Some(1)
                    && id.starts_with("voice_pvoice_")
                    && !notice.deliveries.is_empty()
                    && notice.deliveries.len() <= 256
            } else if enrollment {
                id != mutation_id
                    && matches!((&fact.phase,&notice.phase),
                    (Phase::Immediate{digest:a,..},Phase::Immediate{digest:b,..}) if a==b)
            } else if paired_effect {
                id.starts_with("task_effect_")
                    && notice.deliveries.is_empty()
                    && notice.revision == Some(1)
            } else if application {
                notice.subject_kind == crate::session_journal::SUBJECT_HISTORY_SOURCE
                    && id.starts_with("share_source_")
                    && !notice.deliveries.is_empty()
                    && notice.deliveries == notices[0].deliveries
                    && notice.revision == fact.revision
                    && notice
                        .deliveries
                        .iter()
                        .all(|target| fact.deliveries.contains(target))
            } else if index < progress {
                id.starts_with("topology_progress_")
                    && notice.deliveries.len() == 1
                    && notice.deliveries[0].recipient_k == notice.actor_k
                    && id.ends_with("_cancelled") == (cancellation && index + 1 == progress)
            } else {
                notice.subject_kind == crate::session_journal::SUBJECT_ROLE_CHANGE
                    && id.starts_with("topology_role_")
                    && !notice.deliveries.is_empty()
                    && notice.deliveries == notices[progress].deliveries
                    && notice.revision == notices[progress].revision
            };
            if !scope
                || (!imports && !freed && notice.subject_k != fact.subject_k)
                || notice.session_k != fact.session_k
                || notice.tenant_k != fact.tenant_k
                || (notice.actor_k != fact.actor_k
                    && !freed
                    && !(cancellation && index + 1 == progress))
                || (notice.conversation_k != fact.conversation_k && !freed)
                || notice.occurred_ms != fact.occurred_ms
                || notice
                    .deliveries
                    .iter()
                    .any(|d| d.membership_epoch.is_none() || d.projection != 1)
            {
                return Err(Error::Invalid("unbound movement progress"));
            }
            names.push(Name::new(fact.tenant_k, notice.actor_k, id.as_bytes()));
        }
        for contact in contacts {
            if !private_contact(contact) || contact.tenant_k != fact.tenant_k {
                return Err(Error::Invalid("crossed private contact"));
            }
            let Phase::Immediate { mutation_id, .. } = &contact.phase else {
                return Err(Error::Invalid("missing private contact name"));
            };
            names.push(Name::new(
                contact.tenant_k,
                contact.actor_k,
                mutation_id.as_bytes(),
            ));
        }
        let wake = self.movement_wake()?;
        let sequence = self.sequence().clone();
        let binding = crate::provisioning::assignment(fact)?;
        let (high, ordinary, mixed, anchor) = {
            let head = sequence.head()?;
            if let Some(index) = &head.store {
                index.lock().map_err(|_| Error::Storage)?.external(
                    facts,
                    binding.as_ref(),
                    &names,
                )?;
            }
            (
                head.high,
                head.ordinary,
                head.store.is_none(),
                head.order
                    .as_ref()
                    .map(|order| order.writer_high(tx))
                    .transpose()?,
            )
        };
        let (seq, _) = append(tx, high, facts, mixed, ordinary, anchor)?;
        if let Some(order) = &sequence.head()?.order {
            order.note_lost(order::tag(tx), facts)?;
        }
        tx.claim
            .set(Claim {
                wake,
                sequence,
                seq: seq[0],
                anchor,
                binding,
                names,
            })
            .map_err(|_| Error::Invalid("reused movement transaction"))
    }
}

fn commit_veto(error: &rusqlite::Error) -> bool {
    matches!(error, rusqlite::Error::SqliteFailure(code, _)
        if code.extended_code == rusqlite::ffi::SQLITE_CONSTRAINT_COMMITHOOK)
}

#[cfg(test)]
mod tests {
    use super::commit_veto;
    use rusqlite::ffi;

    #[test]
    fn only_the_exact_commit_hook_refusal_proves_a_veto() {
        let veto = |code| commit_veto(&rusqlite::Error::SqliteFailure(ffi::Error::new(code), None));
        assert!(veto(ffi::SQLITE_CONSTRAINT_COMMITHOOK));
        assert!(!veto(ffi::SQLITE_CONSTRAINT));
        assert!(!veto(ffi::SQLITE_CONSTRAINT_TRIGGER));
        assert!(!veto(ffi::SQLITE_IOERR));
        assert!(!veto(ffi::SQLITE_BUSY));
    }
}
