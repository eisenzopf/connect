//! The crate's own migrations, recorded in `durable_schema` (the only writer
//! of that table). `PRAGMA user_version` belongs to connect-store while the
//! two share a file, so it is never read or written here.
use crate::check::{now_ms, storage};
use crate::{Error, Result};
use rusqlite::Connection;
use sha2::{Digest, Sha256};

const MIGRATIONS: &[(i64, &str)] = &[
    (1, include_str!("../migrations/001_durable.sql")),
    (
        3,
        include_str!("../migrations/003_journal_conversation_key.sql"),
    ),
    (4, include_str!("../migrations/004_operation_source.sql")),
    (
        5,
        include_str!("../migrations/005_installation_fingerprint.sql"),
    ),
    (
        6,
        include_str!("../migrations/006_replacement_authority.sql"),
    ),
    (
        7,
        include_str!("../migrations/007_published_replacements.sql"),
    ),
    (8, include_str!("../migrations/008_video_reservation.sql")),
    (
        9,
        include_str!("../migrations/009_replacement_transport.sql"),
    ),
    (10, include_str!("../migrations/010_offer_name.sql")),
    (11, include_str!("../migrations/011_session_invitees.sql")),
    (12, include_str!("../migrations/012_media_reservation.sql")),
    (13, include_str!("../migrations/013_session_journal.sql")),
    (14, include_str!("../migrations/014_installation_order.sql")),
    (
        15,
        include_str!("../migrations/015_retire_purge_ledgers.sql"),
    ),
    (16, include_str!("../migrations/016_receipt_indexes.sql")),
    (17, include_str!("../migrations/017_retire_membership.sql")),
];

const RETIRED_MEMBERSHIP: &[&str] = &[
    "durable_sessions",
    "durable_session_invitees",
    "durable_conversations",
    "durable_members",
    "durable_invitations",
];

/// Every table this crate owns. Each has exactly one writer module.
/// Per-period journal tables are named by [`PERIOD_TABLES`] plus the
/// period number and are not listed here.
pub const TABLES: &[&str] = &[
    "durable_schema",
    "durable_key_blocks",
    "durable_tenants",
    "durable_principals",
    "durable_operations",
    "durable_operation_outcomes",
    "durable_journal_periods",
    "durable_journal_facts",
    "durable_journal_deliveries",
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
pub(crate) fn migrate(connection: &mut Connection, config: &crate::Config) -> Result<()> {
    let mut digest = Sha256::new();
    digest.update(config.installation_id);
    digest.update(config.id_secret);
    let expected: [u8; 32] = digest.finalize().into();
    let current = version(connection)?;
    let latest = MIGRATIONS.last().map_or(0, |m| m.0);
    if current != 0 && fingerprint(connection, current)? != expected {
        return Err(Error::Invalid("installation does not match durable state"));
    }
    if current < latest {
        // Publish the schema and its installation fingerprint atomically.
        let tx = connection.transaction().map_err(storage)?;
        for &(version, sql) in MIGRATIONS.iter().filter(|m| m.0 > current) {
            if version == 17 {
                // Old snapshots do not prove historical membership epochs.
                // Refuse the entire migration before discarding any rows.
                for table in RETIRED_MEMBERSHIP {
                    let occupied: bool = tx
                        .query_row(&format!("SELECT EXISTS(SELECT 1 FROM {table})"), [], |r| {
                            r.get(0)
                        })
                        .map_err(storage)?;
                    if occupied {
                        return Err(Error::Invalid("legacy membership requires offline export"));
                    }
                }
            }
            if version == 15 {
                // Recheck in the migration transaction before either DROP.
                verify_empty_ledgers(&tx)?;
            }
            // SQLite reparses unrelated Store views on RENAME COLUMN. Only
            // Store readers have the installed Session audience functions.
            // When 008 and 012 share this transaction, create the final slot
            // directly. Both version records and existing v8–11 upgrades stay intact.
            match version {
                8 => tx.execute_batch(
                    "ALTER TABLE durable_operations ADD COLUMN media_reservation BLOB",
                ),
                12 if current < 8 => Ok(()),
                _ => tx.execute_batch(sql),
            }
            .map_err(storage)?;
            tx.execute(
                "INSERT INTO durable_schema(version,applied_at) VALUES(?1,?2)",
                rusqlite::params![version, now_ms()],
            )
            .map_err(storage)?;
            if version == 5 {
                tx.execute(
                    "UPDATE durable_schema SET installation_fingerprint=?1 WHERE version=5",
                    [&expected[..]],
                )
                .map_err(storage)?;
            }
        }
        tx.commit().map_err(storage)?;
    }
    Ok(())
}

/// Neither the installation nor a backup may forget a retired original.
/// A populated legacy ledger has no owner, logical ID or digest to replay.
fn verify_empty_ledgers(connection: &Connection) -> Result<()> {
    let populated: bool = connection
        .query_row(
            "SELECT EXISTS(SELECT ledger,high_op_k,purged_total,purged_at FROM durable_operation_purges)
                  OR EXISTS(SELECT tenant_k,operations FROM durable_tenant_purges)",
            [],
            |row| row.get(0),
        )
        .map_err(storage)?;
    if populated {
        return Err(Error::Invalid("legacy purge lacks digest witnesses"));
    }
    Ok(())
}

/// An orphaned schema is a failed recovery. A missing version table alone
/// cannot establish that this file is fresh enough to mint installation IDs.
fn version(connection: &Connection) -> Result<i64> {
    refuse_sql_rules(connection)?;
    let mut tables = connection
        .prepare("SELECT name FROM sqlite_schema WHERE type='table' AND name GLOB 'durable_*'")
        .map_err(storage)?
        .query_map([], |r| r.get::<_, String>(0))
        .map_err(storage)?
        .collect::<rusqlite::Result<std::collections::HashSet<_>>>()
        .map_err(storage)?;
    if tables.is_empty() {
        return Ok(0);
    }
    if !tables.contains("durable_schema") {
        return Err(Error::Invalid("incomplete durable schema"));
    }
    let mut history = connection
        .prepare("SELECT version FROM durable_schema ORDER BY version")
        .map_err(storage)?;
    let mut current = 0;
    let mut expected = MIGRATIONS.iter().map(|m| m.0);
    for version in history
        .query_map([], |r| r.get::<_, i64>(0))
        .map_err(storage)?
    {
        let version = version.map_err(storage)?;
        // Version 2 used an incompatible outbox. Never strand its entries.
        if version == 2 {
            return Err(Error::Invalid("incompatible durable journal schema"));
        }
        if version > MIGRATIONS.last().map_or(0, |m| m.0) {
            return Err(Error::Invalid("durable schema is newer than this build"));
        }
        if Some(version) != expected.next() {
            return Err(Error::Invalid("incomplete durable schema"));
        }
        current = version;
    }
    if current < 17 {
        for &table in RETIRED_MEMBERSHIP {
            let required = table != "durable_session_invitees" || current >= 11;
            if tables.remove(table) != required {
                return Err(Error::Invalid("incomplete durable schema"));
            }
        }
    }
    for &table in TABLES {
        let required = match table {
            "durable_journal_facts" | "durable_journal_deliveries" => current >= 13,
            _ => true,
        };
        if tables.remove(table) != required {
            return Err(Error::Invalid("incomplete durable schema"));
        }
    }
    if current < 15 {
        if !tables.remove("durable_operation_purges") || !tables.remove("durable_tenant_purges") {
            return Err(Error::Invalid("incomplete durable schema"));
        }
        verify_empty_ledgers(connection)?;
    }
    // A retained period must still own both tables, even after newer
    // periods have opened. Dropped periods retain only their catalog row.
    let mut periods = connection
        .prepare("SELECT period FROM durable_journal_periods WHERE dropped_at IS NULL")
        .map_err(storage)?;
    for period in periods
        .query_map([], |r| r.get::<_, i64>(0))
        .map_err(storage)?
    {
        let period = period.map_err(storage)?;
        if period <= 0
            || !PERIOD_TABLES
                .iter()
                .all(|prefix| tables.remove(&format!("{prefix}{period}")))
        {
            return Err(Error::Invalid("incomplete durable journal period"));
        }
    }
    if current == 0 || !tables.is_empty() {
        return Err(Error::Invalid("incomplete durable schema"));
    }
    if current >= 8 {
        let shape = if current >= 12 {
            "SELECT media_reservation FROM durable_operations"
        } else {
            "SELECT video_reservation FROM durable_operations"
        };
        connection
            .prepare(shape)
            .map_err(|_| Error::Invalid("incomplete durable media reservation schema"))?;
    }
    if (11..17).contains(&current) {
        // Reject a torn installation before accepting a writer or backup.
        // Prepare only; startup must not scan existing Sessions.
        connection
            .prepare(
                "SELECT s.invitation_revision,s.invitation_terminal_op_k,
                    i.issue_op_k,i.principal_k,i.session_k,i.participant_id,i.epoch,
                    i.issued_revision,i.invitation_id,i.resolved_op_k
             FROM durable_sessions s JOIN durable_session_invitees i ON i.session_k=s.session_k",
            )
            .map_err(|_| Error::Invalid("incomplete durable Session invitation schema"))?;
    }
    if current >= 13 {
        crate::session_journal::verify_schema(connection, current)?;
    }
    // Check before migrating or certifying a backup. A current membership
    // cannot supply the epoch of an earlier replacement.
    if current == 5 && crate::operations::has_replacements(connection)? {
        return Err(Error::Invalid("missing original replacement authority"));
    }
    Ok(current)
}

fn fingerprint(connection: &Connection, version: i64) -> Result<[u8; 32]> {
    if version < 5 {
        return Err(Error::Invalid(
            "durable schema has no installation fingerprint",
        ));
    }
    connection
        .query_row(
            "SELECT installation_fingerprint FROM durable_schema WHERE version=5",
            [],
            |row| row.get(0),
        )
        .map_err(storage)
}

/// Read the binding for a backup without installing schema, creating a
/// database, or adopting a writer. None means no durable installation yet.
pub fn installation_fingerprint(path: &std::path::Path) -> Result<Option<[u8; 32]>> {
    let mut database =
        Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .map_err(storage)?;
    // Keep the period catalog and schema in the same read snapshot even
    // if a live online-backup source closes or drops a period in between.
    let connection = database.transaction().map_err(storage)?;
    let current = version(&connection)?;
    if current == 0 {
        return Ok(None);
    }
    fingerprint(&connection, current).map(Some)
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

/// Authenticates signed Store evidence without opening an execution owner.
/// The private key never leaves this object.
pub struct InstallationVerifier {
    ids: crate::IdCodec,
    installation: [u8; 16],
}
impl InstallationVerifier {
    pub fn verify(&self, body: &[u8], witness: &[u8; 32]) -> bool {
        self.ids
            .verify_close_witness(&self.installation, body, witness)
    }
}

/// Resolve the same private installation file as the writer. Verify its
/// fingerprint against the current read transaction before using any grant.
pub fn installation_verifier(c: &Connection) -> Result<InstallationVerifier> {
    use std::io::Read;
    let expected = fingerprint(c, version(c)?)?;
    let mut path =
        std::path::PathBuf::from(c.path().filter(|s| !s.is_empty()).ok_or(Error::Storage)?)
            .into_os_string();
    path.push(".durable-installation");
    let info = std::fs::symlink_metadata(&path).map_err(|_| Error::Storage)?;
    if !info.is_file() || info.len() != 48 {
        return Err(Error::Storage);
    }
    let file = std::fs::File::open(&path).map_err(|_| Error::Storage)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let opened = file.metadata().map_err(|_| Error::Storage)?;
        if opened.mode() & 0o077 != 0 || (opened.dev(), opened.ino()) != (info.dev(), info.ino()) {
            return Err(Error::Storage);
        }
    }
    let mut bytes = Vec::with_capacity(48);
    file.take(49)
        .read_to_end(&mut bytes)
        .map_err(|_| Error::Storage)?;
    if bytes.len() != 48 || <[u8; 32]>::from(Sha256::digest(&bytes)) != expected {
        return Err(Error::Storage);
    }
    Ok(InstallationVerifier {
        ids: crate::IdCodec::new(bytes[16..].try_into().map_err(|_| Error::Storage)?)?,
        installation: bytes[..16].try_into().map_err(|_| Error::Storage)?,
    })
}
