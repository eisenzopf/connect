//! Additional exact keys for ordinary SIP routes. No plain Writer intent or
//! bookkeeping-only receipt event retires an unrelated packet epoch.
use super::route_changes::CHANGE;

pub(super) fn sql(table: &str, action: &str, collisions: Option<&str>) -> String {
    let (relation, key, fields) = match table {
        "endpoints" => (
            "sip-endpoint",
            "id",
            &["revision", "route_owner_id", "secret_ref"][..],
        ),
        "connections" => ("sip-connection", "id", &["readiness_json"][..]),
        "initial_telephone_operations" => (
            "sip-record",
            "operation_record_id",
            &[
                "operation_record_id",
                "attempt_runtime",
                "effect_id",
                "runtime_connection_id",
                "sip_call_id",
                "signaling_started",
            ][..],
        ),
        "initial_telephone_answers" => (
            "sip-record",
            "operation_record_id",
            &[
                "operation_record_id",
                "observation_json",
                "accepted",
                "connected_at",
                "retired_at",
            ][..],
        ),
        "telephone_connection_lifetimes" => (
            "sip-record",
            "operation_record_id",
            &[
                "operation_record_id",
                "connection_id",
                "runtime_epoch",
                "generation",
                "retired",
            ][..],
        ),
        "telephone_replacement_commits" => (
            "sip-record",
            "operation_record_id",
            &[
                "operation_record_id",
                "runtime_epoch",
                "effect_id",
                "observation_json",
            ][..],
        ),
        "telephone_route_publications" => (
            "sip-record",
            "operation_record_id",
            &["operation_record_id", "result_json"][..],
        ),
        "native_replacements" => (
            "sip-record",
            "operation_record_id",
            &[
                "operation_record_id",
                "runtime_epoch",
                "generation",
                "candidate_connection_id",
                "candidate_runtime_id",
            ][..],
        ),
        "operations" => (
            "sip-record",
            "record_id",
            &[
                "record_id",
                "connection_id",
                "state",
                "cancel_requested",
                "tombstoned",
            ][..],
        ),
        "operation_effects" => (
            "sip-record",
            "operation_record_id",
            &[
                "id",
                "operation_record_id",
                "provider",
                "state",
                "observation_json",
            ][..],
        ),
        _ => return String::new(),
    };
    let relevant = |row: &str| -> String {
        match table {
            "endpoints" => format!("{row}.transport='telephone'"),
            "connections" => format!("EXISTS(SELECT 1 FROM endpoints WHERE id={row}.endpoint_id AND transport='telephone')"),
            "operations" => format!("EXISTS(SELECT 1 FROM initial_telephone_operations i WHERE i.operation_record_id={row}.record_id UNION ALL SELECT 1 FROM telephone_replacement_commits t WHERE t.operation_record_id={row}.record_id)"),
            "operation_effects" => format!("EXISTS(SELECT 1 FROM initial_telephone_operations i WHERE i.effect_id={row}.id UNION ALL SELECT 1 FROM telephone_replacement_commits t WHERE t.effect_id={row}.id)"),
            "native_replacements" => format!("EXISTS(SELECT 1 FROM telephone_replacement_commits t WHERE t.operation_record_id={row}.operation_record_id)"),
            _ => "1".to_owned(),
        }
    };
    let record = |row: &str| format!("{CHANGE}('{relation}',{row}.{key},NULL)");
    let mut body = match action {
        "insert" => String::new(),
        "delete" => format!("SELECT {} WHERE {};", record("OLD"), relevant("OLD")),
        "update" => {
            let changes = fields.iter().map(|column| match (table, *column) {
                ("connections", "readiness_json") => "(OLD.readiness_json IS NULL)!=(NEW.readiness_json IS NULL)".into(),
                ("operations", "state") => "OLD.state IS NOT NEW.state AND NOT (OLD.state IN ('committing','unknown','completed') AND NEW.state IN ('committing','unknown','completed') AND EXISTS(SELECT 1 FROM telephone_route_publications p WHERE p.operation_record_id=OLD.record_id))".into(),
                _ => format!("OLD.{column} IS NOT NEW.{column}"),
            }).map(|change| format!("({change})")).collect::<Vec<_>>().join(" OR ");
            ["OLD", "NEW"]
                .into_iter()
                .map(|row| {
                    format!(
                        "SELECT {} WHERE ({changes}) AND {};",
                        record(row),
                        relevant(row)
                    )
                })
                .collect::<String>()
        }
        _ => return String::new(),
    };
    if let Some(collisions) = collisions {
        body.push_str(&format!(
            "SELECT {} FROM \"{table}\" existing WHERE ({collisions}) AND {};",
            record("existing"),
            relevant("existing")
        ));
    }
    body
}

/// The private installed grant also reads the exact kind and connected scene
/// recorded by the acknowledged SIP answer. Stream revision-only changes do
/// not touch these fields. Reservations and their signed acceptance are
/// immutable at the database layer.
pub(super) fn mixed_private_sql(table: &str, action: &str, collisions: Option<&str>) -> String {
    if table != "initial_telephone_answers" || action != "update" {
        return String::new();
    }
    let mut sql = format!(
        "SELECT {CHANGE}('sip-record', OLD.operation_record_id, NULL)
          WHERE OLD.acceptance_kind='private-connection'
            AND (OLD.acceptance_kind IS NOT NEW.acceptance_kind
              OR OLD.acceptance_record_id IS NOT NEW.acceptance_record_id
              OR OLD.codec IS NOT NEW.codec OR OLD.connected_json IS NOT NEW.connected_json);"
    );
    if let Some(collisions) = collisions {
        sql.push_str(&format!(
            "SELECT {CHANGE}('sip-record', existing.operation_record_id, NULL)
              FROM initial_telephone_answers existing WHERE ({collisions})
                AND existing.acceptance_kind='private-connection';"
        ));
    }
    sql
}
