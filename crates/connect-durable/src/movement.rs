//! The Store still owns the transaction containing a confirmed physical
//! change. It borrows the ordered writer's next Session number under the
//! same BEGIN IMMEDIATE fence. Keep the original installation order relative
//! to ordinary events in the transaction. Never queue work on a writer
//! while holding that writer's SQLite file lock.
use crate::originals::{Name, Originals, Owner};
use crate::session_journal::{append, Fact, Phase};
use crate::{Durable, Error, Result};
use rusqlite::{DatabaseName, Transaction, TransactionState};
use std::sync::{Arc, Mutex, MutexGuard};

#[derive(Default)]
struct Head {
    high: i64,
    ordinary: bool,
    // The ordered worker incorporates these claims before the next job.
    names: Vec<Name>,
    fenced: bool,
}

#[derive(Default)]
pub(crate) struct Sequence(Mutex<Head>);

impl Sequence {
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
    pub(crate) fn adopt(&self, high: &mut i64, originals: &mut Originals) -> Result<()> {
        let mut head = self.head()?;
        if high.checked_add(head.names.len() as i64) != Some(head.high) {
            head.fenced = true;
            return Err(Error::Storage);
        }
        while let Some(name) = head.names.pop() {
            if let Err(e) = originals.restore(name, Owner::Journal) {
                head.fenced = true;
                return Err(e);
            }
        }
        *high = head.high;
        Ok(())
    }

    pub(crate) fn commit_group(
        &self,
        before: i64,
        after: i64,
        db: &rusqlite::Connection,
        commit: impl FnOnce() -> Result<()>,
    ) -> Result<()> {
        // Hold through COMMIT, including the outcome check. A second Store
        // writer must not see an old boundary after SQLite releases it.
        let mut head = self.head()?;
        if head.high != before || after < before {
            head.fenced = true;
            return Err(Error::Storage);
        }
        if let Err(e) = commit() {
            // An active transaction still owns the SQLite writer lock and
            // the worker can attempt an explicit rollback. Otherwise the
            // acknowledgement is ambiguous until installation recovery.
            head.fenced = db.is_autocommit();
            return Err(e);
        }
        head.high = after;
        Ok(())
    }
}

struct Claim {
    wake: crate::worker::MovementWake,
    sequence: Arc<Sequence>,
    seq: i64,
    name: Name,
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

    pub fn commit(self) -> Result<i64> {
        let claim = self
            .claim
            .into_inner()
            .ok_or(Error::Invalid("unstaged movement"))?;
        let mut head = claim.sequence.head()?;
        if head.high.checked_add(1) != Some(claim.seq) {
            return Err(Error::Conflict("stale Session movement"));
        }
        if self.tx.commit().is_err() {
            head.fenced = true;
            drop(head);
            claim.wake.fence();
            return Err(Error::Storage);
        }
        head.high = claim.seq;
        head.names.push(claim.name);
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
        let database = self.journal_database.as_ref().ok_or(Error::Storage)?;
        if tx.attempted.replace(true)
            || tx
                .transaction_state(Some(DatabaseName::Main))
                .map_err(crate::check::storage)?
                != TransactionState::Write
        {
            return Err(Error::Invalid(
                "expected one movement in a write transaction",
            ));
        }
        let Phase::Immediate { mutation_id, .. } = &fact.phase else {
            return Err(Error::Invalid("missing Session movement original"));
        };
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
        }) || fact.subject_kind != 7
            || fact.session_k != Some(fact.subject_k)
            || !mutation_id.starts_with("topology_")
        {
            return Err(Error::Invalid("unbound Session movement"));
        }
        let wake = self.movement_wake()?;
        let sequence = self.sequence().clone();
        let (high, ordinary) = {
            let head = sequence.head()?;
            (head.high, head.ordinary)
        };
        // STORE_DISJOINT in the fact INSERT checks both operation owners.
        let (seq, _) = append(tx, high, std::slice::from_ref(fact), true, ordinary)?;
        tx.claim
            .set(Claim {
                wake,
                sequence,
                seq: seq[0],
                name: Name::new(fact.tenant_k, fact.actor_k, mutation_id.as_bytes()),
            })
            .map_err(|_| Error::Invalid("reused movement transaction"))
    }
}
