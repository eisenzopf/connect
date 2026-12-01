//! Invalidate only actual changes to permitted private media scope.
use super::CHANGE;

pub(super) fn sql(table: &str, action: &str) -> String {
    let write = |record: &str, condition: &str| {
        format!("SELECT {CHANGE}('private-consultation',{record},NULL) WHERE {condition};")
    };
    match (table, action) {
        ("operations", "update") => write(
            "OLD.record_id",
            "EXISTS(SELECT 1 FROM native_consultation_attempts n WHERE n.operation_record_id=OLD.record_id)
             AND (OLD.record_id IS NOT NEW.record_id OR OLD.cancel_requested<NEW.cancel_requested
               OR (OLD.state IN ('preparing','ready','committing','completed')
                 AND NEW.state NOT IN ('preparing','ready','committing','completed')))",
        ),
        ("operation_effects", "update") => format!(
            "SELECT {CHANGE}('private-consultation',n.operation_record_id,NULL)
             FROM native_consultation_attempts n WHERE n.effect_id=OLD.id
               AND (OLD.id IS NOT NEW.id OR OLD.operation_record_id IS NOT NEW.operation_record_id
                OR OLD.provider IS NOT NEW.provider OR OLD.attempt IS NOT NEW.attempt
                OR OLD.submission_generation IS NOT NEW.submission_generation
                OR (OLD.state IN ('submitting','confirmed') AND NEW.state NOT IN ('submitting','confirmed')));"
        ),
        ("operations", "delete") => write(
            "OLD.record_id",
            "EXISTS(SELECT 1 FROM native_consultation_attempts n WHERE n.operation_record_id=OLD.record_id)",
        ),
        ("operation_effects", "delete") => format!(
            "SELECT {CHANGE}('private-consultation',n.operation_record_id,NULL)
             FROM native_consultation_attempts n WHERE n.effect_id=OLD.id;"
        ),
        ("native_consultation_attempts", "update") => write(
            "OLD.operation_record_id",
            "OLD.operation_record_id IS NOT NEW.operation_record_id
             OR OLD.runtime_epoch IS NOT NEW.runtime_epoch OR OLD.attempt_id IS NOT NEW.attempt_id
             OR OLD.effect_id IS NOT NEW.effect_id OR OLD.plan_digest IS NOT NEW.plan_digest
             OR OLD.selection_json IS NOT NEW.selection_json OR OLD.started!=NEW.started
             OR (OLD.media_failure IS NULL AND NEW.media_failure IS NOT NULL)",
        ),
        ("consultation_candidate_bindings", "update") => write(
            "OLD.operation_record_id",
            "OLD.operation_record_id IS NOT NEW.operation_record_id
             OR OLD.connection_id IS NOT NEW.connection_id
             OR OLD.candidate_kind IS NOT NEW.candidate_kind
             OR OLD.primary_connection_id IS NOT NEW.primary_connection_id
             OR OLD.runtime_epoch IS NOT NEW.runtime_epoch
             OR OLD.audience_json IS NOT NEW.audience_json
             OR OLD.credential_id IS NOT NEW.credential_id
             OR OLD.original_digest IS NOT NEW.original_digest",
        ),
        ("native_private_lifetimes", "update") => write(
            "OLD.operation_record_id",
            "OLD.operation_record_id IS NOT NEW.operation_record_id
             OR OLD.runtime_epoch IS NOT NEW.runtime_epoch
             OR OLD.selection_json IS NOT NEW.selection_json
             OR OLD.audience_json IS NOT NEW.audience_json
             OR (OLD.restored_at IS NULL AND NEW.restored_at IS NOT NULL)",
        ),
        ("native_consultation_returns", "update") => write(
            "NEW.consultation_record_id",
            "OLD.applied_json IS NULL AND NEW.applied_json IS NOT NULL",
        ),
        ("native_handoffs", "update") => format!(
            "SELECT {CHANGE}('private-consultation',json_extract(o.intent_json,'$.payload_extensions.consultation_record_id'),NULL)
             FROM operations o WHERE o.record_id=NEW.operation_record_id
               AND OLD.applied_json IS NULL AND NEW.applied_json IS NOT NULL
               AND json_type(o.intent_json,'$.payload_extensions.consultation_record_id')='text';"
        ),
        ("private_provider_contexts", "update") => write(
            "OLD.operation_record_id",
            "OLD.closed_at IS NULL AND (
                NEW.closed_at IS NOT NULL OR (
                    (NEW.uncertain=1 OR NEW.export_uncertain=1) AND NEW.delivered_at IS NULL
                    AND NOT ((OLD.uncertain=1 OR OLD.export_uncertain=1) AND OLD.delivered_at IS NULL)
                )
             )",
        ),
        (
            "native_consultation_attempts" | "consultation_candidate_bindings"
            | "native_private_lifetimes" | "private_provider_contexts", "delete",
        ) => write("OLD.operation_record_id", "1"),
        _ => String::new(),
    }
}
