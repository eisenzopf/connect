//! Consistent SQLite snapshots and explicit, backup-gated schema transitions.
mod durable;
#[cfg(feature = "test-support")]
pub mod schema_fixture;
use crate::{Store, SCHEMA_VERSION};
use connect_protocol::{Error, Result};
use rusqlite::{Connection, OpenFlags};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{path::Path, time::Duration};

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Snapshot {
    pub installation_id: String,
    pub schema: u32,
    /// Logical database digest; includes credential verifiers and cursor key,
    /// never plaintext credentials. Do not log row contents.
    pub digest: String,
}

/// One external blob referenced by a current-schema snapshot at its capture time.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SnapshotBlob {
    pub name: String,
    pub size: u64,
    pub sha256: String,
}

impl Store {
    /// Read recovery metadata without adopting a runtime or mutating the snapshot.
    /// Expiry is evaluated at the recorded capture time, never at a later
    /// verification/restore time. Live reads retain their current expiry checks.
    pub fn snapshot_blobs(database: &Path, captured_at: i64) -> Result<Vec<SnapshotBlob>> {
        let connection = Connection::open_with_flags(database, OpenFlags::SQLITE_OPEN_READ_ONLY)
            .map_err(|_| Error::storage())?;
        let schema: u32 = connection
            .pragma_query_value(None, "user_version", |row| row.get(0))
            .map_err(|_| Error::storage())?;
        if schema != SCHEMA_VERSION {
            return Err(Error::new(
                "unsupported-schema",
                "Snapshot blob inventory requires the current schema",
            ));
        }
        // A fresh standalone Store can be backed up before the first writer
        // binds. Only an entirely absent journal has an empty inventory.
        // Partial schemas and orphaned durable keys must still fail closed.
        let has_directory: bool = connection
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name GLOB 'durable_*')",
                [],
                |r| r.get(0),
            )
            .map_err(|_| Error::storage())?;
        if !has_directory {
            durable::verify_bindings(&connection)?;
            return Ok(Vec::new());
        }
        let mut blobs = crate::artifacts::inventory(&connection, captured_at)?;
        blobs.extend(crate::records::objects::inventory(&connection)?);
        blobs.sort_by(|a, b| a.name.cmp(&b.name));
        let mut names = std::collections::BTreeSet::new();
        for blob in &blobs {
            if !crate::artifacts::valid_blob_name(&blob.name)
                || blob.size == 0
                || blob.sha256.len() != 64
                || !blob.sha256.bytes().all(|b| b.is_ascii_hexdigit())
                || !names.insert(blob.name.clone())
            {
                return Err(Error::storage());
            }
        }
        Ok(blobs)
    }
}

pub(crate) fn create_private_file(path: &Path) -> Result<()> {
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    options
        .open(path)
        .map_err(|_| Error::new("conflict", "Destination must be a new writable file"))?;
    Ok(())
}

fn inspect(connection: &Connection) -> Result<Snapshot> {
    let schema: u32 = connection
        .pragma_query_value(None, "user_version", |r| r.get(0))
        .map_err(|_| Error::storage())?;
    if !(1..=SCHEMA_VERSION).contains(&schema) {
        return Err(Error::new(
            "unsupported-schema",
            "Unsupported schema; use its matching binary and snapshot",
        ));
    }
    let integrity: String = connection
        .query_row("PRAGMA integrity_check", [], |r| r.get(0))
        .map_err(|_| Error::storage())?;
    if integrity != "ok" {
        return Err(Error::storage());
    }
    let installation_id = crate::authority_facts::one(
        connection,
        "SELECT id FROM installation WHERE singleton=1",
        rusqlite::params![],
        |r| r.get(0),
    )?;
    let mut digest = Sha256::new();
    digest.update(schema.to_be_bytes());
    // Every copy has its own copy_id, so it is no part of the captured state.
    digest.update(b"installation");
    digest_rows(
        &mut connection
            .prepare("SELECT singleton,id,cursor_key FROM installation ORDER BY 1,2")
            .map_err(|_| Error::storage())?,
        &mut digest,
    )?;
    let mut tables = vec!["identities", "credentials"];
    if schema >= 140 {
        tables.push("external_effects");
    }
    if schema >= 134 {
        tables.push("telephone_route_publications");
    }
    if schema >= 106 {
        tables.push("initial_telephone_private_acceptances");
    }
    if schema >= 102 {
        tables.push("native_dtmf_established_gateways");
    }
    if schema >= 101 {
        tables.extend(["received_dtmf_sources", "received_dtmf_recipients"]);
    }
    if schema >= 100 {
        tables.extend([
            "native_dtmf_sources",
            "native_dtmf_recipients",
            "native_dtmf_gateways",
        ]);
    }
    if schema >= 85 {
        tables.push("user_delegations");
    }
    if schema >= 80 {
        tables.push("tenant_record_readers");
    }
    if schema >= 79 {
        tables.extend([
            "record_retention_settings",
            "session_record_retention",
            "record_retention_jobs",
        ]);
    }
    if schema >= 78 {
        tables.push("session_record_mutation_authority");
    }
    if schema >= 76 {
        tables.extend(["session_record_intents", "session_record_audiences"]);
    }
    if schema >= 75 {
        tables.extend(["session_records", "session_record_mutations"]);
    }
    if schema >= 72 {
        tables.extend([
            "incoming_contact_resources",
            "incoming_contact_holds",
            "incoming_contact_receipts",
            "incoming_contact_deliveries",
            "incoming_contact_rejections",
            "incoming_contact_audit",
        ]);
    }
    if schema >= 71 {
        tables.push("provider_message_endpoints");
    }
    if schema >= 70 {
        tables.push("provider_voice_quarantine_resolutions");
    }
    if schema >= 69 {
        tables.push("provider_voice_ingress");
    }
    if schema >= 67 {
        tables.push("provider_session_voice");
    }
    if schema >= 66 {
        tables.push("initial_telephone_receive_projections");
        tables.push("initial_telephone_answers");
    }
    if schema >= 65 {
        tables.push("initial_telephone_operations");
    }
    if schema >= 63 {
        tables.extend([
            "native_assistant_initializations",
            "native_assistant_context_updates",
        ]);
    }
    if schema >= 62 {
        tables.push("native_assistant_providers");
    }
    if schema >= 61 {
        tables.extend([
            "telephone_replacement_commits",
            "telephone_connection_lifetimes",
        ]);
    }
    if schema >= 60 {
        tables.push("telephone_replacement_phases");
    }
    if schema >= 59 {
        tables.push("telephone_replacement_resources");
    }
    if schema >= 58 {
        tables.push("native_replacement_audiences");
    }
    if schema >= 57 {
        tables.push("native_replacement_lifetimes");
    }
    if schema >= 56 {
        tables.push("native_replacement_media_steps");
    }
    if schema >= 55 {
        tables.extend(["native_replacements", "native_replacement_steps"]);
    }
    if schema >= 115 {
        tables.push("client_enrollments");
    }
    if schema >= 116 {
        tables.extend(["native_webrtc_ice_state", "native_webrtc_ice_operations"]);
    }
    if schema >= 114 {
        tables.push("native_replacement_candidates");
    }
    if schema >= 42 {
        tables.extend(["native_data_messages", "native_data_recipients"]);
    }
    if schema >= 43 {
        tables.push("native_data_writes");
    }
    if schema >= 40 {
        tables.push("native_stream_operations");
    }
    if schema >= 39 {
        tables.push("native_connection_lifetimes");
    }
    if schema >= 38 {
        tables.push("native_offer_rejections");
    }
    if schema >= 37 {
        tables.push("native_offer_operations");
    }
    if schema >= 36 {
        tables.push("connection_offers");
    }
    if schema >= 31 {
        tables.push("provider_dispatch");
    }
    if schema >= 2 {
        tables.extend(["conversations", "participants", "messages", "journal"]);
    }
    if schema < 32 {
        tables.push("requests");
    } else {
        tables.push("operation_control_receipts");
    }
    if schema >= 3 {
        tables.extend([
            "connector_routes",
            "provider_jobs",
            "provider_events",
            "provider_context",
        ]);
    }
    if schema >= 4 {
        tables.extend(["voice_routes", "voice_calls"]);
    }
    if schema >= 5 {
        tables.push("voice_ingress");
    }
    if schema >= 7 {
        tables.extend(["availability", "artifacts", "context_deliveries"]);
    }
    if schema >= 9 {
        tables.push("sip_legs");
    }
    if schema >= 10 {
        tables.extend([
            "sms_authorities",
            "sms_grants",
            "sms_controls",
            "sms_control_events",
        ]);
    }
    if schema >= 11 {
        tables.extend([
            "tasks",
            "task_events",
            "task_requests",
            "task_bindings",
            "task_grants",
            "task_replies",
            "task_effects",
            "task_claims",
        ]);
    }
    if schema >= 12 {
        tables.extend(["task_effect_authority", "task_effect_links"]);
    }
    if schema >= 14 {
        tables.extend(["media_end_intents", "media_start_admissions"]);
    }
    if schema >= 16 {
        tables.push("vapi_session_setups");
    }
    if schema >= 17 {
        tables.extend(["contact_pairings", "connector_manifests"]);
    }
    if schema >= 18 {
        tables.extend([
            "connector_observations",
            "connector_receipt_events",
            "connector_incoming",
            "connector_voice_observations",
        ]);
    }
    if schema >= 19 {
        tables.extend([
            "tenants",
            "identity_subjects",
            "devices",
            "endpoints",
            "message_audiences",
            "message_attachments",
            "message_receipts",
            "artifact_audiences",
            "connections",
            "operations",
            "operation_resources",
            "operation_effects",
            "operation_observations",
        ]);
    }
    if schema >= 21 {
        tables.extend([
            "membership_invitations",
            "audience_resources",
            "resource_audiences",
            "history_shares",
            "history_share_items",
        ]);
    }
    if schema >= 24 {
        tables.push("receipt_preferences");
    }
    if schema >= 25 {
        tables.extend([
            "operation_members",
            "operation_connections",
            "operation_endpoints",
            "operation_decisions",
            "operation_evidence",
        ]);
    }
    if schema >= 26 {
        tables.push("journal_retention");
    }
    if schema >= 27 {
        tables.push("journal_context");
    }
    if schema >= 28 {
        tables.extend(["peer_signing_keys", "credential_signing_keys"]);
    }
    for table in tables {
        digest.update(table.as_bytes());
        // Names are a fixed allowlist, never user-controlled SQL.
        let mut statement = connection
            .prepare(&format!("SELECT * FROM {table} ORDER BY 1,2"))
            .map_err(|_| Error::storage())?;
        digest_rows(&mut statement, &mut digest)?;
    }
    if schema >= 147 {
        durable::extend_digest(connection, &mut digest)?;
    }
    Ok(Snapshot {
        installation_id,
        schema,
        digest: hex::encode(digest.finalize()),
    })
}

fn digest_rows(statement: &mut rusqlite::Statement<'_>, digest: &mut Sha256) -> Result<()> {
    let columns = statement.column_count();
    let mut rows = statement.query([]).map_err(|_| Error::storage())?;
    while let Some(row) = rows.next().map_err(|_| Error::storage())? {
        for index in 0..columns {
            use rusqlite::types::ValueRef;
            let value = row.get_ref(index).map_err(|_| Error::storage())?;
            let bytes = match value {
                ValueRef::Null => b"null".to_vec(),
                ValueRef::Integer(v) => format!("i:{v}").into_bytes(),
                ValueRef::Real(v) => format!("f:{v}").into_bytes(),
                ValueRef::Text(v) => [b"t:", v].concat(),
                ValueRef::Blob(v) => [b"b:", v].concat(),
            };
            digest.update((bytes.len() as u64).to_be_bytes());
            digest.update(bytes);
        }
    }
    Ok(())
}

impl Store {
    /// Online backup includes committed WAL contents through SQLite's backup API.
    /// Destination creation is exclusive. A failure leaves an incomplete file,
    /// never a verified backup manifest.
    pub fn backup(&self, destination: &Path) -> Result<Snapshot> {
        if self.is_ephemeral() {
            return Err(Error::new(
                "unsupported-operation",
                "Ephemeral runtime state cannot be backed up",
            ));
        }
        let _pin = crate::artifacts::verification::pin_snapshot(self.path())?;
        let source = self.connection()?;
        let snapshot = backup_connection(&source, destination)?;
        if let Some(writer) = self
            .runtime_ownership
            .permit(&self.path)?
            .as_ref()
            .and_then(|owner| owner.session_writer.get())
        {
            writer.sdp.copy_snapshot(destination)?;
        } else {
            Store::protected_sdp_snapshot(destination, None, None)?;
        }
        drop(source);
        crate::artifacts::verification::copy_snapshot(self, destination)?;
        Ok(snapshot)
    }

    /// Backup a supported previous schema without upgrading it. This remains a
    /// recovery operation, not an application-service compatibility promise.
    pub fn backup_database(source: &Path, destination: &Path) -> Result<Snapshot> {
        let source = Connection::open_with_flags(source, OpenFlags::SQLITE_OPEN_READ_ONLY)
            .map_err(|_| Error::storage())?;
        backup_connection(&source, destination)
    }

    pub fn authorize_recovery(path: &Path, token: &str) -> Result<()> {
        Self::authenticate_file(path, token)?.require("admin")
    }

    /// Read-only compatibility / integrity inspection, including previous schema.
    pub fn inspect_snapshot(path: &Path) -> Result<Snapshot> {
        let mut c = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)
            .map_err(|_| Error::storage())?;
        let tx = c.transaction().map_err(|_| Error::storage())?;
        let snapshot = inspect(&tx)?;
        tx.commit().map_err(|_| Error::storage())?;
        Ok(snapshot)
    }

    /// Gate 6 has a deliberate incompatible schema boundary. Retain the API
    /// only to return an actionable refusal to the operator's migration command.
    /// No historical conversion or mutation is attempted.
    pub fn migrate(_path: &Path, _backup: &Path, _expected: &Snapshot) -> Result<Snapshot> {
        Err(Error::new(
            "unsupported-schema",
            "Gate 6 does not convert historical state. Preserve a verified backup with its matching binary, then explicitly initialize a new state path",
        ))
    }
}

/// The copy gets its own `copy_id` before the destination name exists. An
/// interrupted backup can leave only a private temporary file behind.
fn backup_connection(source: &Connection, destination: &Path) -> Result<Snapshot> {
    let exists = || Error::new("conflict", "Destination must be a new writable file");
    if std::fs::symlink_metadata(destination).is_ok() {
        return Err(exists());
    }
    let parent = destination
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    // Mode 0600, removed on every failure below.
    let file = tempfile::Builder::new()
        .prefix(".connect-incomplete-backup-")
        .tempfile_in(parent)
        .map_err(|_| exists())?;
    let mut target = Connection::open_with_flags(file.path(), OpenFlags::SQLITE_OPEN_READ_WRITE)
        .map_err(|_| Error::storage())?;
    {
        let backup =
            rusqlite::backup::Backup::new(source, &mut target).map_err(|_| Error::storage())?;
        backup
            .run_to_completion(128, Duration::from_millis(5), None)
            .map_err(|_| Error::storage())?;
    }
    target
        .execute_batch("PRAGMA journal_mode=DELETE; PRAGMA synchronous=FULL;")
        .map_err(|_| Error::storage())?;
    let schema: u32 = target
        .pragma_query_value(None, "user_version", |r| r.get(0))
        .map_err(|_| Error::storage())?;
    // Earlier state has no such name. This binary copies it but never opens it.
    if schema >= 164 {
        crate::authority_writer_boundary::rename_offline_copy(&target, schema)?;
    }
    let info = inspect(&target)?;
    target.close().map_err(|_| Error::storage())?;
    file.as_file().sync_all().map_err(|_| Error::storage())?;
    file.persist_noclobber(destination).map_err(|_| exists())?;
    std::fs::File::open(parent)
        .and_then(|f| f.sync_all())
        .map_err(|_| Error::storage())?;
    Ok(info)
}
