//! Invalidate only actual changes to permitted private media scope.
use super::CHANGE;

pub(super) fn sql(table: &str, action: &str) -> String {
    let write = |record: &str, condition: &str| {
        format!("SELECT {CHANGE}('private-consultation',{record},NULL) WHERE {condition};")
    };
    // These triggers are installed in main. SQLite cannot resolve a TEMP
    // projection from a persistent trigger, even for a non-consultation
    // update. Address the installed attempt by immutable parent ID. Effects
    // from the private journal never mutate main.operation_effects.
    let consultation = "(EXISTS(SELECT 1 FROM native_consultation_attempts n WHERE n.operation_record_id=OLD.record_id)
             OR (OLD.command_type='session.consult' AND connect_private_execution_v1(OLD.record_id,'version') IS NOT NULL))";
    match (table, action) {
        ("operations", "update") => write(
            "OLD.record_id",
            &format!("{consultation}
             AND (OLD.record_id IS NOT NEW.record_id OR OLD.cancel_requested<NEW.cancel_requested
               OR (OLD.state IS NOT NEW.state AND NEW.state NOT IN ('preparing','ready','committing','completed')
                 AND (OLD.state IN ('preparing','ready','committing','completed')
                   OR (OLD.state='accepted' AND connect_private_execution_v1(OLD.record_id,'state')='preparing'))))"),
        ),
        ("operation_effects", "update") => format!(
            "SELECT {CHANGE}('private-consultation',n.operation_record_id,NULL)
             FROM native_consultation_attempts n WHERE n.effect_id=OLD.id
               AND (OLD.id IS NOT NEW.id OR OLD.operation_record_id IS NOT NEW.operation_record_id
                OR OLD.provider IS NOT NEW.provider OR OLD.attempt IS NOT NEW.attempt
                OR OLD.submission_generation IS NOT NEW.submission_generation
                OR (OLD.state IN ('submitting','confirmed') AND NEW.state NOT IN ('submitting','confirmed')));"
        ),
        ("operations", "delete") => write("OLD.record_id", consultation),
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

#[cfg(test)]
mod tests {
    use super::*;
    use rusqlite::{functions::FunctionFlags, Connection};
    use std::sync::{Arc, Mutex};

    #[test]
    fn persistent_route_triggers_resolve_both_private_origins_without_temporary_views() {
        let db = Connection::open_in_memory().unwrap();
        db.execute_batch(
            "CREATE TABLE operations(record_id PRIMARY KEY, command_type, state, cancel_requested, intent_json);
             CREATE TABLE operation_effects(id, operation_record_id, state, provider, attempt, submission_generation);
             CREATE TABLE native_handoffs(operation_record_id, applied_json);
             CREATE TABLE native_consultation_attempts(operation_record_id, effect_id);
             INSERT INTO operations VALUES
               ('live','session.consult','accepted',0,NULL),
               ('old','session.consult','preparing',0,NULL),
               ('offer','connection.offer','accepted',0,NULL);
             INSERT INTO native_consultation_attempts VALUES('old','e');
             INSERT INTO operation_effects VALUES('e','old','submitting','native-consultation',1,1);",
        )
        .unwrap();
        let calls = Arc::new(Mutex::new(Vec::new()));
        let sink = calls.clone();
        db.create_scalar_function(CHANGE, 3, FunctionFlags::SQLITE_UTF8, move |ctx| {
            sink.lock().unwrap().push(ctx.get::<String>(1)?);
            Ok(1_i64)
        })
        .unwrap();
        db.create_scalar_function(
            "connect_private_execution_v1",
            2,
            FunctionFlags::SQLITE_UTF8,
            |ctx| {
                Ok(
                    match (
                        ctx.get::<String>(0)?.as_str(),
                        ctx.get::<String>(1)?.as_str(),
                    ) {
                        ("live", "version") => Some("1".to_owned()),
                        ("live", "state") => Some("preparing".to_owned()),
                        _ => None,
                    },
                )
            },
        )
        .unwrap();
        for (table, action) in [
            ("operations", "update"),
            ("operations", "delete"),
            ("operation_effects", "update"),
            ("operation_effects", "delete"),
            ("native_handoffs", "update"),
        ] {
            db.execute_batch(&format!(
                "CREATE TRIGGER {table}_{action} BEFORE {action} ON {table} BEGIN {} END",
                sql(table, action)
            ))
            .unwrap();
        }
        db.execute_batch(
            "UPDATE operations SET state='preparing' WHERE record_id='offer';
             UPDATE operations SET state=state;
             UPDATE native_handoffs SET applied_json=NULL;",
        )
        .unwrap();
        assert!(calls.lock().unwrap().is_empty());
        db.execute_batch(
            "UPDATE operations SET state='unknown' WHERE record_id='live';
             UPDATE operations SET cancel_requested=1 WHERE record_id='live';
             UPDATE operation_effects SET state='unknown';
             DELETE FROM operation_effects;
             DELETE FROM operations WHERE record_id='live';",
        )
        .unwrap();
        assert_eq!(
            *calls.lock().unwrap(),
            ["live", "live", "old", "old", "live"]
        );
    }
}
