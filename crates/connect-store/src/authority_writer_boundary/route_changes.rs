//! Exact candidate stop notifications on coordinated Store writes.
use super::*;

const CHANGE: &str = "connect_store_established_route_change_v1";
const MAX_CHANGES: usize = 16_384;

impl State {
    pub(super) fn register_established_changes(
        self: &Arc<Self>,
        connection: &Connection,
    ) -> Result<()> {
        let state = self.clone();
        connection
            .create_scalar_function(CHANGE, 3, FunctionFlags::SQLITE_UTF8, move |context| {
                let relation: String = context.get(0)?;
                let id: String = context.get(1)?;
                let subject: Option<String> = context.get(2)?;
                let accepted = state.slot.lock().is_ok_and(|mut slot| {
                    if !slot.active || slot.failed || slot.owner.is_none() {
                        return false;
                    }
                    let key = established::Key::new(&relation, &id, subject.as_deref());
                    if slot.established_changes.len() >= MAX_CHANGES
                        && !slot.established_changes.contains(&key)
                    {
                        return false;
                    }
                    slot.established_changes.insert(key);
                    true
                });
                if accepted {
                    return Ok(1_i64);
                }
                Err(rusqlite::Error::UserFunctionError(Box::new(
                    std::io::Error::new(
                        std::io::ErrorKind::PermissionDenied,
                        "Current installation owner is required for authority changes",
                    ),
                )))
            })
            .map_err(|_| Error::storage())?;
        Ok(())
    }
    pub(super) fn before_commit(&self) -> bool {
        let Ok(mut slot) = self.slot.lock() else {
            return true;
        };
        if slot.birth.is_some() || slot.phase_ledger.is_some() || slot.history.is_some() {
            return true;
        }
        let changes = std::mem::take(&mut slot.established_changes);
        if changes.is_empty() {
            return false;
        }
        let Some(registry) = self.registry.upgrade() else {
            return true;
        };
        // No SQL, file admission, or route revalidation runs from commit_hook.
        // A failed or uncertain commit leaves exact affected epochs suspended
        // until the still-owned SQL Unit resolves the actual state on exit.
        registry
            .established
            .suspend(&changes, &mut slot.established_suspended)
            .is_err()
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum MediaCeiling {
    Legacy,
    Session,
    Rtp,
}

const RTP_MEDIA: &str = "('audio','video','screen')";

type Fact = (
    &'static str,
    &'static str,
    Option<&'static str>,
    &'static [&'static str],
);
fn fact(table: &str, media_ceiling: MediaCeiling) -> Option<Fact> {
    Some(match table {
        "identities" => (
            "identity",
            "id",
            None,
            &["id", "tenant_id", "kind", "revoked"],
        ),
        "credentials" => (
            "credential",
            "id",
            None,
            &[
                "id",
                "identity_id",
                "operations",
                "recipients",
                "expires_at",
                "issued_at",
                "verifier",
                "revoked",
            ],
        ),
        "credential_signing_keys" => (
            "credential",
            "credential_id",
            None,
            &["credential_id", "key_id"],
        ),
        "user_delegations" => (
            "credential",
            "credential_id",
            None,
            &["credential_id", "issuer_credential_id", "user_identity_id"],
        ),
        "client_enrollments" => (
            "enrollment",
            "id",
            None,
            &[
                "id",
                "credential_id",
                "key_id",
                "device_id",
                "endpoint_id",
                "request_json",
                "intent_digest",
                "state",
                "issued_at",
            ],
        ),
        "peer_signing_keys" => (
            "signing-key",
            "key_id",
            None,
            &[
                "key_id",
                "identity_id",
                "tenant_id",
                "device_id",
                "algorithm",
                "public_key",
                "not_before",
                "expires_at",
                "revoked",
            ],
        ),
        "devices" => (
            "device",
            "id",
            None,
            &[
                "id",
                "identity_id",
                "tenant_id",
                "kind",
                "platform",
                "revoked",
            ],
        ),
        "endpoints" => (
            "endpoint",
            "id",
            None,
            &[
                "id",
                "identity_id",
                "tenant_id",
                "device_id",
                "transport",
                "address",
                "capabilities_json",
                "verification_state",
            ],
        ),
        "conversations" => ("conversation", "id", None, &["id", "tenant_id", "closed"]),
        "participants" => (
            "participant",
            "participant_id",
            None,
            &[
                "conversation_id",
                "identity_id",
                "participant_id",
                "tenant_id",
                "kind",
                "role",
                "membership_epoch",
                "active",
            ],
        ),
        "sessions" => (
            "session",
            "id",
            None,
            &[
                "id",
                "conversation_id",
                "initiator_id",
                "participant_id",
                "state",
                "media",
                "audience_mode",
            ],
        ),
        "session_control" if media_ceiling != MediaCeiling::Legacy => (
            "session",
            "session_id",
            None,
            &["session_id", "capabilities_json"],
        ),
        "session_participants" => (
            "session-participant",
            "session_id",
            Some("participant_id"),
            &[
                "session_id",
                "participant_id",
                "membership_epoch",
                "state",
                "role",
            ],
        ),
        "session_presence_capabilities" => (
            "session-participant",
            "session_id",
            Some("participant_id"),
            &[
                "session_id",
                "participant_id",
                "membership_epoch",
                "capabilities_json",
            ],
        ),
        "resource_audiences" => (
            "session-participant",
            "id",
            Some("participant_id"),
            &["kind", "id", "participant_id", "membership_epoch"],
        ),
        "connections" => (
            "connection",
            "id",
            None,
            &[
                "id",
                "session_id",
                "participant_id",
                "identity_id",
                "endpoint_id",
                "membership_epoch",
                "generation",
                "state",
                "observed_runtime_id",
                "replaces",
            ],
        ),
        "connection_offers" => (
            "connection",
            "connection_id",
            None,
            &[
                "connection_id",
                "runtime_connection_id",
                "operation_id",
                "credential_id",
                "offer_json",
            ],
        ),
        "native_private_content_floors" => (
            "connection",
            "connection_id",
            None,
            &["connection_id", "operation_record_id", "is_candidate"],
        ),
        "native_connection_lifetimes" => (
            "offer",
            "operation_record_id",
            None,
            &[
                "operation_record_id",
                "connection_id",
                "runtime_epoch",
                "generation",
                "retired",
            ],
        ),
        "native_offer_operations" => (
            "offer",
            "operation_record_id",
            None,
            &[
                "operation_record_id",
                "effect_started",
                "effect_id",
                "attempt_id",
                "attempt_runtime",
                "generation",
            ],
        ),
        "native_media_credential_bindings" => (
            "offer",
            "parent_record_id",
            None,
            &[
                "parent_record_id",
                "runtime_epoch",
                "epoch",
                "credential_id",
                "key_id",
                "device_id",
                "source_expires_at",
                "state",
            ],
        ),
        "operations" => (
            "offer",
            "record_id",
            None,
            &[
                "record_id",
                "connection_id",
                "state",
                "cancel_requested",
                "tombstoned",
                "expires_at",
            ],
        ),
        "operation_effects" => (
            "offer",
            "operation_record_id",
            None,
            &["id", "operation_record_id", "state"],
        ),
        _ => return None,
    })
}

fn row_relevant(table: &str, row: &str) -> String {
    match table {
        "operations" => format!("{row}.command_type IN ('connection.offer','enrollment.complete')"),
        "operation_effects" => format!("{row}.provider='native-media'"),
        "resource_audiences" => format!("{row}.kind='session'"),
        "native_media_credential_bindings" => format!("{row}.state IN ('applied','uncertain')"),
        _ => "1".into(),
    }
}

// A new absent canonical row cannot change established authority. These are
// the three fresh physical-cut projection births. A colliding INSERT still
// reaches the existing-row notification below, and a stopped publication
// still announces its retired lifetime/update before committing.
fn ordinary_insert_is_relevant(table: &str) -> &'static str {
    match table {
        "connections" | "connection_offers" => "0",
        "native_connection_lifetimes" => "NEW.retired!=0",
        _ => "1",
    }
}

fn loses_values(field: &str, wildcard: bool, rtp_only: bool) -> String {
    let wildcard = if wildcard {
        " OR replacement.value='*'"
    } else {
        ""
    };
    let media = if rtp_only {
        format!("original.value IN {RTP_MEDIA} AND ")
    } else {
        String::new()
    };
    format!(
        "EXISTS(SELECT 1 FROM json_each(OLD.{field}) original WHERE {media}NOT EXISTS(SELECT 1 FROM json_each(NEW.{field}) replacement WHERE replacement.value IS original.value{wildcard}))"
    )
}
fn loses_codec(field: &str, rtp_only: bool) -> String {
    let normalized = |value: &str| {
        format!(
        "CASE lower({value}) WHEN 'pcmu' THEN 'g.711-mu' WHEN 'pcma' THEN 'g.711-a' ELSE lower({value}) END"
    )
    };
    let media = if rtp_only {
        format!("original_medium.key IN {RTP_MEDIA} AND ")
    } else {
        String::new()
    };
    format!(
        "EXISTS(SELECT 1 FROM json_each(OLD.{field}) original_medium
           JOIN json_each(CASE WHEN original_medium.type='array' THEN original_medium.value ELSE '[]' END) original
           WHERE {media}original.type='text' AND NOT EXISTS(
             SELECT 1 FROM json_each(NEW.{field}) desired_medium
             JOIN json_each(CASE WHEN desired_medium.type='array' THEN desired_medium.value ELSE '[]' END) desired
             WHERE desired_medium.key IS original_medium.key AND desired.type='text'
               AND {desired} IS {original}))",
        desired = normalized("desired.value"),
        original = normalized("original.value"),
    )
}

fn update_changes(table: &str, fields: &[&str], media_ceiling: MediaCeiling) -> String {
    let rtp_only = media_ceiling == MediaCeiling::Rtp;
    fields.iter().map(|field| match (table, *field) {
        ("credentials", "operations" | "recipients") => loses_values(field, true, false),
        ("endpoints", "capabilities_json") => loses_values(field, false, rtp_only),
        ("sessions", "media") if media_ceiling != MediaCeiling::Legacy => loses_values(field, false, rtp_only),
        ("session_control" | "session_presence_capabilities", "capabilities_json") if media_ceiling != MediaCeiling::Legacy => loses_codec(field, rtp_only),
        ("credentials" | "peer_signing_keys", "expires_at") => "NEW.expires_at<OLD.expires_at".into(),
        ("peer_signing_keys", "not_before") => "NEW.not_before>OLD.not_before".into(),
        ("connections", "state") => "OLD.state IS NOT NEW.state AND NOT (OLD.state IN ('ready','active') AND NEW.state IN ('ready','active'))".into(),
        ("sessions", "state") => "OLD.state IS NOT NEW.state AND NOT (OLD.state IN ('accepted','ready','active') AND NEW.state IN ('accepted','ready','active'))".into(),
        _ => format!("OLD.{field} IS NOT NEW.{field}"),
    }).map(|expression| format!("({expression})")).collect::<Vec<_>>().join(" OR ")
}

/// This is appended after the existing footprint checks. No-op UPDATE and
/// ordinary metadata columns cannot announce an established-route change.
pub(super) fn sql(
    table: &str,
    action: &str,
    collision_rows: Option<&str>,
    media_ceiling: MediaCeiling,
) -> String {
    let Some((relation, id, subject, fields)) = fact(table, media_ceiling) else {
        return String::new();
    };
    let record = |row: &str| {
        let subject = subject.map_or_else(|| "NULL".into(), |field| format!("{row}.{field}"));
        format!("{CHANGE}('{relation}',{row}.{id},{subject})")
    };
    let changes = update_changes(table, fields, media_ceiling);
    let mut result = match action {
        "insert" => {
            let extra = ordinary_insert_is_relevant(table);
            let relevant = row_relevant(table, "NEW");
            if extra == "1" {
                format!("SELECT {} WHERE {relevant};", record("NEW"))
            } else {
                format!("SELECT {} WHERE ({relevant}) AND ({extra});", record("NEW"))
            }
        }
        "delete" => format!(
            "SELECT {} WHERE {};",
            record("OLD"),
            row_relevant(table, "OLD")
        ),
        "update" => format!(
            "SELECT {} WHERE ({changes}) AND {};SELECT {} WHERE ({changes}) AND {};",
            record("OLD"),
            row_relevant(table, "OLD"),
            record("NEW"),
            row_relevant(table, "NEW")
        ),
        _ => return String::new(),
    };
    if table == "resource_audiences" {
        // Restricted recipient ceilings also depend on new Session members.
        // An unrestricted already-authorized peer has no such dependency.
        for row in match action {
            "insert" => &["NEW"][..],
            "delete" => &["OLD"][..],
            _ => &["OLD", "NEW"][..],
        } {
            let changed = if action == "update" {
                format!(" AND ({changes})")
            } else {
                String::new()
            };
            result.push_str(&format!(
                "SELECT {CHANGE}('session-audience',{row}.id,NULL) WHERE {}{changed};",
                row_relevant(table, row)
            ));
        }
    }
    if let Some(collisions) = collision_rows {
        result.push_str(&format!(
            "SELECT {} FROM \"{table}\" existing WHERE ({collisions}) AND {};",
            record("existing"),
            row_relevant(table, "existing")
        ));
    }
    result
}
