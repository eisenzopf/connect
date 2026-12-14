//! The crate's own migrations, recorded in `durable_schema` (the only writer
//! of that table). `PRAGMA user_version` belongs to connect-store while the
//! two share a file, so it is never read or written here.
use crate::check::{now_ms, storage};
use crate::{Error, Result};
use rusqlite::{Connection, OptionalExtension};

const MIGRATIONS: &[(i64, &str)] = &[
    (1, include_str!("../migrations/001_durable.sql")),
    (
        3,
        include_str!("../migrations/003_journal_conversation_key.sql"),
    ),
    (4, include_str!("../migrations/004_operation_source.sql")),
];

/// Every table this crate owns. Each has exactly one writer module.
/// Per-period journal tables are named by [`PERIOD_TABLES`] plus the
/// period number and are not listed here.
pub const TABLES: &[&str] = &[
    "durable_schema",
    "durable_key_blocks",
    "durable_tenants",
    "durable_principals",
    "durable_sessions",
    "durable_conversations",
    "durable_members",
    "durable_invitations",
    "durable_operations",
    "durable_operation_outcomes",
    "durable_operation_purges",
    "durable_tenant_purges",
    "durable_journal_periods",
    "durable_tenant_period_totals",
    "durable_external_effects",
    "durable_call_answers",
    "durable_call_ends",
];

/// Prefixes of the per-period journal tables (`<prefix><period>`), owned
/// by `journal.rs` and dropped whole.
pub const PERIOD_TABLES: &[&str] = &["durable_journal_events_p", "durable_journal_deliveries_p"];

/// Bring the schema to the latest version and refuse a file whose durable
/// tables carry a trigger or view: their rules belong to the Rust writers.
pub(crate) fn migrate(connection: &mut Connection) -> Result<()> {
    let present: Option<i64> = connection
        .query_row(
            "SELECT 1 FROM sqlite_schema WHERE type='table' AND name='durable_schema'",
            [],
            |r| r.get(0),
        )
        .optional()
        .map_err(storage)?;
    let current: i64 = if present.is_some() {
        connection
            .query_row(
                "SELECT COALESCE(MAX(version),0) FROM durable_schema",
                [],
                |r| r.get(0),
            )
            .map_err(storage)?
    } else {
        0
    };
    let latest = MIGRATIONS.last().map_or(0, |m| m.0);
    // Version 2 used an outbox in a different schema. Opening it as a
    // fresh journal could strand outstanding client entries. No downgrade
    // or implicit conversion of pre-alpha state.
    if current == 2 {
        return Err(Error::Invalid("incompatible durable journal schema"));
    }
    if current > latest {
        return Err(Error::Invalid("durable schema is newer than this build"));
    }
    for (version, sql) in MIGRATIONS.iter().filter(|m| m.0 > current) {
        let tx = connection.transaction().map_err(storage)?;
        tx.execute_batch(sql).map_err(storage)?;
        tx.execute(
            "INSERT INTO durable_schema(version,applied_at) VALUES(?1,?2)",
            rusqlite::params![version, now_ms()],
        )
        .map_err(storage)?;
        tx.commit().map_err(storage)?;
    }
    refuse_sql_rules(connection)
}

/// Rule S1: no trigger or view names a durable table.
fn refuse_sql_rules(connection: &Connection) -> Result<()> {
    let found: i64 = connection
        .query_row(
            "SELECT COUNT(*) FROM sqlite_schema WHERE (type='trigger' AND tbl_name LIKE 'durable\\_%' ESCAPE '\\') OR (type='view' AND (name LIKE 'durable\\_%' ESCAPE '\\' OR sql LIKE '%durable\\_%' ESCAPE '\\'))",
            [],
            |r| r.get(0),
        )
        .map_err(storage)?;
    if found != 0 {
        return Err(Error::Invalid(
            "durable tables carry SQL rules; their writers own every rule",
        ));
    }
    Ok(())
}
