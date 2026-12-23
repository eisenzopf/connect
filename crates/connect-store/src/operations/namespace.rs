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
    // The statement returns the new row's own promises for the budget.
    crate::authority_writer_boundary::occupancy::insert_operation(c, sql, values)
        .map_err(on_error)?
        .unwrap_or_else(|| {
            Err(Error::new(
                "conflict",
                "Logical operation ID already in use",
            ))
        })
}

// The installed directory authenticates rev3 bindings, including parents
// that still have NULL keys in main.identities. Resolve just this owner,
// never the SQL view over every identity. Both namespaces are exact seeks
// inside the INSERT. Preserve the original parameter numbers and cast only
// the supplied operation ID for the older BLOB namespace.
//
// Before activation a physical principal is still authoritative. If it is
// absent, allow a fresh standalone owner only when no binding awaits replay.
// Walk tenant prefixes in journal_subject and inspect provisioning entries
// only. An unsigned body can block that owner pending activation, never
// supply keys or confer authority. CASE keeps this off the mounted path.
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
                    $tail,
                    " RETURNING state,ledger_version=1,cancel_requested,0,0"
                )
            };
        }
        $crate::operations::namespace::execute(
            &$db,
            sql!(""),
            sql!(
                " WHERE (
                   SELECT CASE
                     WHEN k.tenant_id<>?2 THEN 0
                     WHEN k.principal_k IS NULL AND k.mounted=0 THEN NOT EXISTS (
                       WITH RECURSIVE tenants(t) AS (
                         SELECT min(tenant_k) FROM main.durable_journal_facts
                           INDEXED BY journal_subject WHERE subject_kind<>16
                         UNION ALL
                         SELECT (SELECT min(tenant_k) FROM main.durable_journal_facts
                                   INDEXED BY journal_subject
                                 WHERE subject_kind<>16 AND tenant_k>tenants.t)
                         FROM tenants WHERE t IS NOT NULL
                       )
                       SELECT 1 FROM tenants
                       CROSS JOIN main.durable_journal_facts f INDEXED BY journal_subject
                       WHERE f.tenant_k=tenants.t AND f.subject_kind<>16
                         AND f.subject_kind=28 AND f.revision=3
                         AND json_extract(CAST(f.body AS TEXT),'$.decision.tenant')=?2
                         AND json_extract(CAST(f.body AS TEXT),'$.decision.person.id')=?3)
                     WHEN k.tenant_k IS NULL OR k.principal_k IS NULL THEN 0
                     ELSE NOT EXISTS (
                       SELECT 1 FROM main.durable_operations o
                       WHERE o.operation_id=CAST(?4 AS BLOB) AND o.owner_k=k.principal_k)
                       AND NOT EXISTS (
                       SELECT 1 FROM main.durable_journal_facts f INDEXED BY journal_original
                       WHERE f.tenant_k=k.tenant_k AND f.actor_k=k.principal_k
                         AND f.mutation_id IS NOT NULL AND f.mutation_id=?4)
                   END FROM (
                     SELECT 1 AS mounted, connect_identity_column_v1(?3,3) AS tenant_id,
                            connect_identity_column_v1(?3,8) AS tenant_k,
                            connect_identity_column_v1(?3,9) AS principal_k
                     WHERE connect_identity_ready_v1()
                     UNION ALL
                     SELECT 0,?2,t.tenant_k,p.principal_k
                     FROM (SELECT 1 WHERE NOT connect_identity_ready_v1())
                     LEFT JOIN main.durable_tenants t ON t.tenant_id=?2
                     LEFT JOIN main.durable_principals p
                       ON p.tenant_k=t.tenant_k AND p.principal_id=?3
                   ) k)"
            ),
            $args,
            $on_error,
        )
    }};
}
pub(crate) use insert;

#[cfg(test)]
mod tests;
