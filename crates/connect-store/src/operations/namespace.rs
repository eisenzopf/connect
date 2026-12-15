//! A principal cannot spend the same logical ID on a Store mutation and
//! a Session runtime command. All originals are in one database. Each writer
//! checks the other inside its own INSERT, under SQLite's single write lock.
use connect_protocol::{Error, Result};
use rusqlite::{Connection, Params};

// The Store can open before Durable creates its tables. A successful
// prepare proves the shared schema is installed. Never retain absence:
// the very next transaction on this connection may be a shared one.
// Preparing these statements does not execute a SQL read.
fn shared(c: &Connection) -> Result<bool> {
    let absent = |e: &rusqlite::Error, expected: &str| matches!(e, rusqlite::Error::SqliteFailure(_, Some(msg)) if msg == expected);
    let mut standalone = false;
    let present = match c.prepare_cached("SELECT 1 FROM main.durable_operations") {
        Ok(_) => true,
        Err(e) => {
            standalone = absent(&e, "no such table: main.durable_operations")
                && c.prepare("SELECT 1 FROM main.durable_schema")
                    .is_err_and(|e| absent(&e, "no such table: main.durable_schema"));
            false
        }
    };
    if !present && !standalone {
        return Err(Error::storage());
    }
    Ok(present)
}

pub(crate) fn execute(
    c: &Connection,
    local: &'static str,
    guarded: &'static str,
    values: impl Params,
    on_error: fn(rusqlite::Error) -> Error,
) -> Result<()> {
    let sql = if shared(c)? { guarded } else { local };
    let inserted = c
        .prepare_cached(sql)
        .and_then(|mut s| s.execute(values))
        .map_err(on_error)?;
    if inserted != 1 {
        return Err(Error::new(
            "conflict",
            "Logical operation ID already in use",
        ));
    }
    Ok(())
}

// Keep the common columns and their parameter numbers fixed. Only the new
// ID is cast. The durable (operation_id, owner_k) index remains usable.
macro_rules! insert {
    ($db:expr, $columns:literal, $values:literal, $args:expr $(,)?) => {
        $crate::operations::namespace::insert!($db, $columns, $values, $args, |_| {
            connect_protocol::Error::storage()
        })
    };
    ($db:expr, $columns:literal, $values:literal, $args:expr, $on_error:expr $(,)?) => {{
        macro_rules! sql {
            ($tail:literal) => {
                concat!(
                    "INSERT INTO operations(record_id,tenant_id,owner_id,operation_id,",
                    $columns,
                    ") SELECT ?1,?2,?3,?4,",
                    $values,
                    $tail
                )
            };
        }
        $crate::operations::namespace::execute(
            &$db,
            sql!(""),
            sql!(
                " WHERE NOT EXISTS (
                SELECT 1 FROM main.durable_operations o
                 WHERE o.operation_id=CAST(?4 AS BLOB)
                   AND o.owner_k=(SELECT p.principal_k FROM main.durable_principals p
                       JOIN main.durable_tenants t ON t.tenant_k=p.tenant_k
                       WHERE t.tenant_id=?2 AND p.principal_id=?3))
                   AND NOT EXISTS (
                SELECT 1 FROM main.durable_principals p
                  JOIN main.durable_tenants t ON t.tenant_k=p.tenant_k
                  JOIN main.durable_journal_facts f
                    ON f.tenant_k=t.tenant_k AND f.actor_k=p.principal_k
                   AND f.mutation_id=?4
                 WHERE t.tenant_id=?2 AND p.principal_id=?3)"
            ),
            $args,
            $on_error,
        )
    }};
}
pub(crate) use insert;
