//! Reserve terminal fan-out at the original accept, before issuing a
//! physical signal. The installation owns the quotas while the old journal
//! is shared. A savepoint or group rollback drops its provisional charges.
//! After commit only the original operation's terminal commit releases them.
use crate::{Command, OpKey, OperationRecord, OperationSource, Result, TransitionJournal, Tx};
use rusqlite::Connection;
use std::sync::Arc;

pub trait TransitionCapacity: Send + Sync {
    fn reserve_end(
        &self,
        db: &Connection,
        op: OpKey,
        source: &OperationSource,
        receipts: i64,
    ) -> Result<()>;
    fn append(&self, db: &Connection, rows: usize, finishing: &[OperationRecord]) -> Result<()>;
    fn release(&self, op: OpKey);
}

impl TransitionJournal {
    pub fn with_capacity(mut self, capacity: Arc<dyn TransitionCapacity>) -> Self {
        self.capacity = Some(capacity);
        self
    }
}

pub(crate) struct Charge {
    budget: Arc<dyn TransitionCapacity>,
    op: OpKey,
    committed: bool,
}

impl Drop for Charge {
    fn drop(&mut self) {
        if !self.committed {
            self.budget.release(self.op);
        }
    }
}

impl TransitionJournal {
    pub(crate) fn committed(&self, charges: &mut [Charge], finished: &[OperationRecord]) {
        if let Some(capacity) = &self.capacity {
            for charge in charges {
                charge.committed = true;
            }
            for row in finished
                .iter()
                .filter(|row| row.command == Command::SessionEnd)
            {
                capacity.release(row.op);
            }
        }
    }
}

impl Tx<'_> {
    pub(crate) fn reserve_terminal(
        &mut self,
        command: Command,
        op: i64,
        source: Option<&OperationSource>,
    ) -> Result<()> {
        if command != Command::SessionEnd {
            return Ok(());
        }
        let Some(budget) = self.transition.and_then(|j| j.capacity.as_ref()) else {
            return Ok(());
        };
        let source = source.ok_or(crate::Error::Invalid("Session end scope"))?;
        let op = OpKey(op);
        let count = self.tally.counters(self.keys).live_operations;
        if let Err(error) = budget.reserve_end(self.sql, op, source, count) {
            return self.poison(error);
        }
        self.charges.push(Charge {
            budget: budget.clone(),
            op,
            committed: false,
        });
        Ok(())
    }
}
