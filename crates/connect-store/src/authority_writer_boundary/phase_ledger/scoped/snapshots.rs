//! Row snapshots remembered for one write transaction.
//!
//! A writer that holds an immediate transaction is the only writer of the
//! file until it ends, so a row it read stays the same until this same
//! connection writes. Any write, a trigger's included, raises the
//! connection's change count and forgets every remembered row. The memory
//! lives only while its guard does; the guard ends with the transaction.

use super::{Row, Table};
use rusqlite::{types::Value, Connection};
use std::cell::RefCell;

struct Memo {
    connection: usize,
    changes: u64,
    rows: Vec<(Table, Vec<Value>, Option<Row>)>,
}

thread_local! {
    static ACTIVE: RefCell<Vec<Memo>> = const { RefCell::new(Vec::new()) };
}

/// Remember row snapshots on this connection until the guard drops. Begin
/// it only inside an immediate (write-locked) transaction.
pub(crate) struct Guard {
    connection: usize,
}

pub(crate) fn begin(c: &Connection) -> Guard {
    let connection = c as *const Connection as usize;
    ACTIVE.with(|active| {
        active.borrow_mut().push(Memo {
            connection,
            changes: c.total_changes(),
            rows: Vec::new(),
        })
    });
    Guard { connection }
}

impl Drop for Guard {
    fn drop(&mut self) {
        let _ = ACTIVE.try_with(|active| {
            let mut active = active.borrow_mut();
            if let Some(i) = active.iter().rposition(|m| m.connection == self.connection) {
                active.remove(i);
            }
        });
    }
}

fn with_memo<T>(c: &Connection, f: impl FnOnce(&mut Memo) -> T) -> Option<T> {
    if c.is_autocommit() {
        return None;
    }
    let connection = c as *const Connection as usize;
    ACTIVE
        .try_with(|active| {
            let mut active = active.borrow_mut();
            let memo = active
                .iter_mut()
                .rev()
                .find(|m| m.connection == connection)?;
            let changes = c.total_changes();
            if memo.changes != changes {
                memo.changes = changes;
                memo.rows.clear();
            }
            Some(f(memo))
        })
        .ok()
        .flatten()
}

pub(super) fn recall(c: &Connection, table: Table, keys: &[Value]) -> Option<Option<Row>> {
    with_memo(c, |memo| {
        memo.rows
            .iter()
            .find(|(t, k, _)| *t == table && k.as_slice() == keys)
            .map(|(_, _, row)| row.clone())
    })
    .flatten()
}

pub(super) fn keep(c: &Connection, table: Table, keys: &[Value], row: &Option<Row>) {
    with_memo(c, |memo| {
        memo.rows.push((table, keys.to_vec(), row.clone()));
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_remembered_row_is_forgotten_after_any_write_and_outside_the_guard() {
        let mut c = Connection::open_in_memory().unwrap();
        c.execute("CREATE TABLE t(x)", []).unwrap();
        let keys = [Value::Text("a".into())];
        // Outside a transaction nothing is remembered.
        keep(&c, Table::Connections, &keys, &None);
        assert!(recall(&c, Table::Connections, &keys).is_none());
        let tx = c
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .unwrap();
        // Without a guard nothing is remembered either.
        keep(&tx, Table::Connections, &keys, &None);
        assert!(recall(&tx, Table::Connections, &keys).is_none());
        let guard = begin(&tx);
        keep(&tx, Table::Connections, &keys, &None);
        assert!(matches!(recall(&tx, Table::Connections, &keys), Some(None)));
        assert!(recall(&tx, Table::Offers, &keys).is_none());
        tx.execute("INSERT INTO t VALUES(1)", []).unwrap();
        assert!(recall(&tx, Table::Connections, &keys).is_none());
        keep(&tx, Table::Connections, &keys, &None);
        drop(guard);
        assert!(recall(&tx, Table::Connections, &keys).is_none());
    }
}
