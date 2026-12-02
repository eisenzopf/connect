//! Persistent per-row enforcement, compiled from the audited fact dependencies.
//! Every current table has a registered-Unit guard. Authority-bearing rows also
//! require exact old/new and unique-collision footprints. Unknown schema fails.
use super::*;
use rusqlite::OptionalExtension;
use serde::Deserialize;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Deserialize)]
struct Map {
    tables: Vec<Table>,
    all_tables: BTreeMap<String, Columns>,
}
#[derive(Deserialize)]
struct Columns {
    columns: Vec<String>,
}
#[derive(Deserialize)]
struct Table {
    table: String,
    scope_queries_for_each_row: Vec<ScopeQuery>,
    must_resolve_base_scope: bool,
}
#[derive(Deserialize)]
struct ScopeQuery {
    kind: String,
    id_sql: String,
    role: String,
}

fn identifier(value: &str) -> Result<String> {
    if value.is_empty()
        || value.len() > 128
        || !value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_')
    {
        return Err(Error::storage());
    }
    Ok(format!("\"{value}\""))
}
fn guard(kind: &str, id: &str) -> String {
    format!("{FUNCTION}('{kind}',{id})")
}
/// Evaluate the exact mutation exception once, then visit every required
/// subject of every row. Arithmetic (not AND/OR) keeps later guards mandatory;
/// each delegated-subject aggregate visits every matching ID and maps no rows
/// to zero. Collision victims use their own unskipped one-row footprint below.
fn footprint_many(table: &Table, rows: &[&str], skip: &str) -> Result<String> {
    let mut checks = Vec::new();
    for row in rows {
        if table.table == "installation" {
            checks.push(guard("exclusive-installation", "NULL"));
            continue;
        }
        let bases = table
            .scope_queries_for_each_row
            .iter()
            .filter(|q| q.role == "base" || q.role == "non-conversation-owner-fallback")
            .map(|q| q.id_sql.replace("{row}", row))
            .collect::<Vec<_>>();
        if table.must_resolve_base_scope {
            if bases.is_empty() {
                return Err(Error::storage());
            }
            checks.push(format!(
                "CASE WHEN NOT EXISTS({}) THEN {} ELSE 1 END",
                bases.join(" UNION ALL "),
                guard("unresolved-row", "NULL")
            ));
        }
        for query in &table.scope_queries_for_each_row {
            let kind = match query.kind.as_str() {
                "Identity" => "identity",
                "Conversation" => "conversation",
                "Record" => "record",
                _ => return Err(Error::storage()),
            };
            let ids = query.id_sql.replace("{row}", row);
            checks.push(format!(
                "(SELECT COALESCE(sum({}),0) FROM ({ids}))",
                guard(kind, "id")
            ));
        }
    }
    if checks.is_empty() {
        return Err(Error::storage());
    }
    let checks = checks
        .into_iter()
        .map(|check| format!("({check})"))
        .collect::<Vec<_>>()
        .join(" + ");
    // Installation never accepts the dormant/scoped row exception.
    Ok(if table.table == "installation" {
        format!("SELECT {checks};")
    } else {
        format!("SELECT CASE WHEN ({skip}) THEN 1 ELSE {checks} END;")
    })
}
/// Payload expiry makes two narrowly scoped changes. The existing revision
/// trigger completes the second UPDATE after the body has been cleared.
fn artifact_retention(columns: &BTreeSet<String>) -> Result<String> {
    let unchanged_except = |excluded: &str| {
        columns
            .iter()
            .filter(|column| column.as_str() != excluded)
            .map(|column| identifier(column).map(|name| format!("NEW.{name} IS OLD.{name}")))
            .collect::<Result<Vec<_>>>()
            .map(|checks| checks.join(" AND "))
    };
    let payload = unchanged_except("content")?;
    let revision = unchanged_except("state_revision")?;
    let function = super::history_retention::FUNCTION;
    Ok(format!(
        "CASE WHEN OLD.expires_at IS NOT NULL AND length(OLD.content)>0 AND NEW.content IS X'' AND {payload}
            THEN {function}('artifact-payload',OLD.id)
          WHEN OLD.expires_at IS NOT NULL AND OLD.content IS X'' AND NEW.state_revision=OLD.state_revision+1 AND {revision}
            THEN {function}('artifact-revision',OLD.id)
          ELSE 0 END"
    ))
}
fn footprint(table: &Table, row: &str, skip: &str) -> Result<String> {
    footprint_many(table, &[row], skip)
}
fn collision_predicate(connection: &Connection, table: &str) -> Result<String> {
    let quoted = identifier(table)?;
    let mut keys = Vec::<Vec<String>>::new();
    let mut primary = connection
        .prepare(&format!("PRAGMA table_info({quoted})"))
        .map_err(|_| Error::storage())?
        .query_map([], |r| Ok((r.get::<_, i64>(5)?, r.get::<_, String>(1)?)))
        .map_err(|_| Error::storage())?
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(|_| Error::storage())?;
    primary.retain(|(order, _)| *order > 0);
    primary.sort_by_key(|(order, _)| *order);
    if !primary.is_empty() {
        keys.push(primary.into_iter().map(|(_, name)| name).collect());
    }
    let indexes = connection
        .prepare(&format!("PRAGMA index_list({quoted})"))
        .map_err(|_| Error::storage())?
        .query_map([], |r| Ok((r.get::<_, String>(1)?, r.get::<_, bool>(2)?)))
        .map_err(|_| Error::storage())?
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(|_| Error::storage())?;
    let mut predicates = Vec::new();
    for (index, unique) in indexes {
        if !unique {
            continue;
        }
        let columns = connection
            .prepare(&format!("PRAGMA index_info({})", identifier(&index)?))
            .map_err(|_| Error::storage())?
            .query_map([], |r| r.get::<_, Option<String>>(2))
            .map_err(|_| Error::storage())?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(|_| Error::storage())?;
        if columns.iter().all(Option::is_some) {
            keys.push(columns.into_iter().flatten().collect());
        } else if table == "endpoints" && index == "endpoints_address_claim" {
            // Ignore the partial-index WHERE conservatively: every possible
            // unique replacement is covered, including an inactive old row.
            predicates.push("existing.tenant_id=NEW.tenant_id AND existing.transport=NEW.transport AND lower(existing.address)=lower(NEW.address)".to_owned());
        } else {
            return Err(Error::storage());
        }
    }
    for key in keys {
        if key.is_empty() {
            return Err(Error::storage());
        }
        let parts = key
            .iter()
            .map(|column| {
                let column = identifier(column)?;
                Ok(format!("existing.{column}=NEW.{column}"))
            })
            .collect::<Result<Vec<_>>>()?;
        predicates.push(parts.join(" AND "));
    }
    predicates.sort();
    predicates.dedup();
    Ok(if predicates.is_empty() {
        "0".into()
    } else {
        predicates
            .into_iter()
            .map(|p| format!("({p})"))
            .collect::<Vec<_>>()
            .join(" OR ")
    })
}
fn same_original_key(connection: &Connection, table: &str) -> Result<String> {
    let columns = connection
        .prepare(&format!("PRAGMA table_info({})", identifier(table)?))
        .map_err(|_| Error::storage())?
        .query_map([], |r| Ok((r.get::<_, i64>(5)?, r.get::<_, String>(1)?)))
        .map_err(|_| Error::storage())?
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(|_| Error::storage())?;
    let keys = columns
        .into_iter()
        .filter(|(order, _)| *order > 0)
        .map(|(_, column)| {
            let column = identifier(&column)?;
            Ok(format!("existing.{column} IS OLD.{column}"))
        })
        .collect::<Result<Vec<_>>>()?;
    if keys.is_empty() {
        return Err(Error::storage());
    }
    Ok(keys.join(" AND "))
}
fn initial_slot(record: &str) -> String {
    format!(
        "EXISTS(SELECT 1 FROM operations birth_op JOIN connections birth_conn ON birth_conn.id=birth_op.connection_id WHERE birth_op.record_id={record} AND birth_op.command_type='connection.offer' AND birth_conn.state='preparing' AND birth_conn.generation=1 AND birth_conn.revision=0 AND birth_conn.observed_runtime_id IS NULL AND birth_conn.readiness_json IS NULL AND NOT EXISTS(SELECT 1 FROM native_connection_lifetimes prior WHERE prior.connection_id=birth_conn.id) AND NOT EXISTS(SELECT 1 FROM telephone_connection_lifetimes prior WHERE prior.connection_id=birth_conn.id))"
    )
}

/// A separate unstarted native control namespace supplies no earlier grant.
/// Its original parent, credential and physical generation stay immutable; the
/// existing native_stream_binding trigger validates those facts at insertion.
fn native_stream_namespace(record: &str) -> String {
    format!(
        "EXISTS(SELECT 1 FROM operations sub JOIN native_stream_operations ns ON ns.operation_record_id=sub.record_id JOIN native_admission_sources parent ON parent.operation_record_id=ns.parent_record_id WHERE sub.record_id={record} AND sub.command_type IN ('stream.subscribe','stream.unsubscribe','connection.end','message.send','stream.reconcile','connection.update','capability.advertise','dtmf.send') AND sub.ledger_version=0 AND sub.owner_id=parent.owner_id AND sub.tenant_id=parent.tenant_id AND sub.conversation_id=parent.conversation_id AND sub.session_id=parent.session_id AND sub.connection_id=parent.connection_id AND ns.generation=parent.generation AND ns.participant_id=parent.participant_id AND ns.membership_epoch=parent.membership_epoch)"
    )
}
fn native_stream_birth(record: &str) -> String {
    format!(
        "{} AND EXISTS(SELECT 1 FROM operations sub JOIN native_stream_operations ns ON ns.operation_record_id=sub.record_id WHERE sub.record_id={record} AND sub.state='accepted' AND sub.revision=0 AND sub.cancel_requested=0 AND sub.tombstoned=0 AND ns.effect_started=0 AND ns.closed=0 AND ns.effect_id IS NULL AND ns.attempt_id IS NULL AND ns.attempt_runtime IS NULL)",
        native_stream_namespace(record)
    )
}
fn same_columns(columns: &[&str]) -> String {
    columns
        .iter()
        .map(|column| format!("OLD.{column} IS NEW.{column}"))
        .collect::<Vec<_>>()
        .join(" AND ")
}
fn native_stream_begin_update() -> String {
    let immutable = same_columns(&[
        "record_id",
        "tenant_id",
        "owner_id",
        "operation_id",
        "digest",
        "command_type",
        "conversation_id",
        "session_id",
        "connection_id",
        "expected_revision",
        "intent_json",
        "result_json",
        "tombstoned",
        "created_at",
        "expires_at",
        "ledger_version",
        "worker_cleanup",
        "cancel_requested",
    ]);
    let same_worker = same_columns(&[
        "worker_generation",
        "lease_owner",
        "lease_expires_at",
        "worker_runtime",
    ]);
    // This original Accepted namespace has never authorized a stream attempt.
    // Permit only its one worker birth and transition into Preparing. Later
    // effect/outcome, cancellation and observation writes retain actual Write.
    let birth = format!(
        "OLD.state='accepted' AND NEW.cancel_requested=0 AND NEW.tombstoned=0 AND OLD.problem_json IS NEW.problem_json AND NEW.worker_generation=1 AND OLD.worker_generation IN (0,1) AND ((NEW.state='accepted' AND NEW.revision=OLD.revision) OR (NEW.state='preparing' AND NEW.revision=OLD.revision+1)) AND NEW.lease_expires_at IS NEW.expires_at AND EXISTS(SELECT 1 FROM native_stream_operations ns JOIN operation_effects e ON e.id=ns.effect_id AND e.operation_record_id=ns.operation_record_id WHERE ns.operation_record_id=NEW.record_id AND ns.effect_started=1 AND ns.closed=0 AND NEW.lease_owner IS ns.attempt_id AND NEW.worker_runtime IS ns.attempt_runtime AND e.state='submitting' AND e.provider='native-stream' AND e.attempt=1 AND e.submission_generation=1)"
    );
    // A definitive pre-effect refusal also cannot withdraw an earlier grant:
    // no effect/attempt has existed, and no positive stream lease can name it.
    let refusal = format!(
        "{} AND ({same_worker}) AND ((NEW.state='accepted' AND NEW.revision=OLD.revision) OR (NEW.state='failed' AND NEW.revision=OLD.revision+1)) AND (OLD.problem_json IS NEW.problem_json OR OLD.problem_json IS NULL)",
        native_stream_birth("OLD.record_id")
    );
    format!(
        "COALESCE((({immutable}) AND {} AND (({birth}) OR ({refusal}))),0)",
        native_stream_namespace("OLD.record_id")
    )
}

// The immutable rejection marker is installed only after the exact original
// preparation failed. Its sole attributed member is historical, and can never
// name a physical native slot, attempt, effect or media permission.
fn rejected_native_member_birth() -> &'static str {
    "EXISTS(SELECT 1 FROM native_offer_rejections rejected JOIN operations wire ON wire.record_id=rejected.operation_record_id JOIN operations preparation ON preparation.record_id=rejected.preparation_record_id JOIN operation_control_receipts receipt ON receipt.operation_record_id=preparation.record_id WHERE wire.record_id=NEW.operation_record_id AND wire.ledger_version=0 AND wire.command_type='connection.offer' AND wire.state='failed' AND wire.connection_id IS NULL AND wire.result_json IS NULL AND wire.problem_json IS NOT NULL AND preparation.command_type='connection.prepare' AND preparation.state='failed' AND preparation.result_json IS NULL AND preparation.problem_json=wire.problem_json AND wire.owner_id=preparation.owner_id AND wire.tenant_id=preparation.tenant_id AND wire.conversation_id=preparation.conversation_id AND wire.session_id=preparation.session_id AND receipt.actor_authority='member' AND NEW.participant_id=receipt.actor_participant_id AND NEW.membership_epoch=receipt.actor_membership_epoch AND NEW.identity_id=wire.owner_id AND NOT EXISTS(SELECT 1 FROM native_offer_operations n WHERE n.operation_record_id=wire.record_id) AND NOT EXISTS(SELECT 1 FROM operation_effects effect WHERE effect.operation_record_id=wire.record_id))"
}

// The private Unit key authorizes only these fixed positive ledger transitions.
// Arbitrary row states or a registered Read alone never bypass row Write guards.
fn fresh_reservation_root() -> String {
    let function = phase_ledger::FUNCTION;
    let immutable = same_columns(&[
        "record_id",
        "tenant_id",
        "owner_id",
        "operation_id",
        "digest",
        "command_type",
        "conversation_id",
        "session_id",
        "connection_id",
        "expected_revision",
        "intent_json",
        "revision",
        "result_json",
        "problem_json",
        "tombstoned",
        "created_at",
        "updated_at",
        "expires_at",
        "ledger_version",
        "cancel_requested",
    ]);
    format!(
        "({immutable}) AND OLD.command_type='connection.replace' AND OLD.state='accepted' AND NEW.state='preparing' AND OLD.lease_owner IS NULL AND OLD.lease_expires_at IS NULL AND OLD.cancel_requested=0 AND OLD.tombstoned=0 AND NEW.worker_generation=OLD.worker_generation+1 AND NEW.worker_cleanup=0 AND {function}('reserve-root',NEW.record_id,NULL,'reserve',json_array(NEW.worker_runtime,NEW.lease_owner,NEW.lease_expires_at),NULL,NULL)"
    )
}
fn fresh_reservation_row() -> String {
    let function = phase_ledger::FUNCTION;
    format!(
        "{function}('reserve-row',NEW.operation_record_id,NULL,'reserve',json_array(NEW.credential_id,NEW.runtime_epoch,NEW.original_digest,NEW.reservation_id,NEW.candidate_connection_id,NEW.candidate_runtime_id,NEW.generation,NEW.plan_json,NEW.selection_json,NEW.plan_digest,NEW.expires_at),NULL,NULL)"
    )
}
fn fresh_reservation_step() -> String {
    let function = phase_ledger::FUNCTION;
    format!(
        "NEW.phase='prepare' AND NEW.started=0 AND NEW.observation_json IS NULL AND {function}('reserve-step',NEW.operation_record_id,NEW.effect_id,'reserve',NULL,NEW.attempt_id,NULL)"
    )
}
fn phase_ledger_effect_insert() -> String {
    let function = phase_ledger::FUNCTION;
    let scene = format!(
        "NEW.provider IN ('native-replacement-attach','native-replacement-activate','native-replacement-readiness') AND NEW.correlation_key=NEW.id AND NEW.idempotency_mode='none' AND NEW.state='prepared' AND NEW.attempt=0 AND NEW.submission_generation=0 AND NEW.provider_ref IS NULL AND NEW.compensates_effect_id IS NULL AND {function}('effect-birth',NEW.operation_record_id,NEW.id,substr(NEW.provider,20),NEW.observation_json,NULL,NULL)"
    );
    let reserve = format!(
        "NEW.provider='native-replacement-prepare' AND NEW.correlation_key=NEW.operation_record_id AND NEW.idempotency_mode='none' AND NEW.state='prepared' AND NEW.attempt=0 AND NEW.submission_generation=0 AND NEW.provider_ref IS NULL AND NEW.observation_json IS NULL AND NEW.compensates_effect_id IS NULL AND {function}('reserve-effect',NEW.operation_record_id,NEW.id,'reserve',NULL,NULL,NULL)"
    );
    let resource = format!(
        "NEW.provider IN ('native-replacement-allocate','native-replacement-start') AND NEW.correlation_key=NEW.id AND NEW.idempotency_mode='none' AND NEW.state='prepared' AND NEW.attempt=0 AND NEW.submission_generation=0 AND NEW.provider_ref IS NULL AND NEW.observation_json IS NOT NULL AND NEW.compensates_effect_id IS NULL AND {function}('effect-birth',NEW.operation_record_id,NEW.id,substr(NEW.provider,20),NEW.observation_json,NULL,NULL)"
    );
    format!("({scene}) OR ({reserve}) OR ({resource})")
}
fn resource_step_birth() -> String {
    let function = phase_ledger::FUNCTION;
    format!(
        "NEW.phase IN ('allocate','start') AND NEW.started=0 AND NEW.observation_json IS NULL AND EXISTS(SELECT 1 FROM operation_effects e WHERE e.id=NEW.effect_id AND e.operation_record_id=NEW.operation_record_id AND e.provider='native-replacement-'||NEW.phase AND e.correlation_key=e.id AND e.idempotency_mode='none' AND e.state='prepared' AND e.attempt=0 AND e.submission_generation=0 AND e.provider_ref IS NULL AND e.compensates_effect_id IS NULL AND {function}('resource-step-birth',NEW.operation_record_id,NEW.effect_id,NEW.phase,e.observation_json,NEW.attempt_id,NULL))"
    )
}
fn resource_step_start() -> String {
    let function = phase_ledger::FUNCTION;
    let immutable = same_columns(&[
        "operation_record_id",
        "phase",
        "attempt_id",
        "effect_id",
        "observation_json",
    ]);
    format!(
        "({immutable}) AND NEW.phase IN ('allocate','start') AND OLD.started=0 AND NEW.started=1 AND NEW.observation_json IS NULL AND EXISTS(SELECT 1 FROM operation_effects e WHERE e.id=NEW.effect_id AND e.operation_record_id=NEW.operation_record_id AND e.provider='native-replacement-'||NEW.phase AND e.correlation_key=e.id AND e.idempotency_mode='none' AND e.state='prepared' AND e.attempt=0 AND e.submission_generation=0 AND {function}('resource-step-start',NEW.operation_record_id,NEW.effect_id,NEW.phase,e.observation_json,NEW.attempt_id,NULL))"
    )
}
fn phase_ledger_effect_update() -> String {
    let function = phase_ledger::FUNCTION;
    let immutable = same_columns(&[
        "id",
        "operation_record_id",
        "provider",
        "correlation_key",
        "idempotency_mode",
        "provider_ref",
        "observation_json",
        "compensates_effect_id",
    ]);
    let submit = format!(
        "OLD.state='prepared' AND NEW.state='submitting' AND OLD.attempt=0 AND NEW.attempt=1 AND OLD.submission_generation=0 AND NEW.submission_generation=1 AND s.observation_json IS NULL AND {function}('effect-submit',NEW.operation_record_id,NEW.id,s.phase,NEW.observation_json,s.attempt_id,NULL)"
    );
    let confirm = format!(
        "OLD.state='submitting' AND NEW.state='confirmed' AND OLD.attempt=1 AND NEW.attempt=1 AND OLD.submission_generation=1 AND NEW.submission_generation=1 AND s.observation_json=NEW.observation_json AND {function}('effect-confirm',NEW.operation_record_id,NEW.id,s.phase,NEW.observation_json,s.attempt_id,NULL)"
    );
    let scene = format!(
        "NEW.provider IN ('native-replacement-attach','native-replacement-activate','native-replacement-readiness') AND NEW.correlation_key=NEW.id AND EXISTS(SELECT 1 FROM native_replacement_media_steps s WHERE s.operation_record_id=NEW.operation_record_id AND s.effect_id=NEW.id AND s.phase IN ('attach','activate','readiness') AND NEW.provider='native-replacement-'||s.phase AND s.started=1 AND (({submit}) OR ({confirm})))"
    );
    let prepare = format!(
        "NEW.provider='native-replacement-prepare' AND NEW.correlation_key=NEW.operation_record_id AND NEW.observation_json IS NULL AND OLD.state='prepared' AND NEW.state='submitting' AND OLD.attempt=0 AND NEW.attempt=1 AND OLD.submission_generation=0 AND NEW.submission_generation=1 AND EXISTS(SELECT 1 FROM native_replacement_steps s WHERE s.operation_record_id=NEW.operation_record_id AND s.effect_id=NEW.id AND s.phase='prepare' AND s.started=1 AND s.observation_json IS NULL AND {function}('prepare-effect-submit',NEW.operation_record_id,NEW.id,s.phase,'',s.attempt_id,NULL))"
    );
    let resource = format!(
        "NEW.provider IN ('native-replacement-prepare','native-replacement-allocate','native-replacement-start') AND NEW.correlation_key=CASE NEW.provider WHEN 'native-replacement-prepare' THEN NEW.operation_record_id ELSE NEW.id END AND OLD.state='submitting' AND NEW.state='confirmed' AND OLD.attempt=1 AND NEW.attempt=1 AND OLD.submission_generation=1 AND NEW.submission_generation=1 AND EXISTS(SELECT 1 FROM native_replacement_steps s WHERE s.operation_record_id=NEW.operation_record_id AND s.effect_id=NEW.id AND s.phase IN ('prepare','allocate','start') AND NEW.provider='native-replacement-'||s.phase AND s.started=1 AND s.observation_json IS NOT NULL AND {function}('resource-effect-confirm',NEW.operation_record_id,NEW.id,s.phase,s.observation_json,s.attempt_id,NULL))"
    );
    let resource_begin = format!(
        "NEW.provider IN ('native-replacement-allocate','native-replacement-start') AND NEW.correlation_key=NEW.id AND OLD.state='prepared' AND NEW.state='submitting' AND OLD.attempt=0 AND NEW.attempt=1 AND OLD.submission_generation=0 AND NEW.submission_generation=1 AND EXISTS(SELECT 1 FROM native_replacement_steps s WHERE s.operation_record_id=NEW.operation_record_id AND s.effect_id=NEW.id AND s.phase IN ('allocate','start') AND NEW.provider='native-replacement-'||s.phase AND s.started=1 AND s.observation_json IS NULL AND {function}('effect-submit',NEW.operation_record_id,NEW.id,s.phase,NEW.observation_json,s.attempt_id,NULL))"
    );
    let commit = format!(
        "NEW.provider='native-replacement-commit' AND NEW.correlation_key=NEW.id AND OLD.state='submitting' AND NEW.state='confirmed' AND OLD.attempt=1 AND NEW.attempt=1 AND OLD.submission_generation=1 AND NEW.submission_generation=1 AND EXISTS(SELECT 1 FROM native_replacement_steps s WHERE s.operation_record_id=NEW.operation_record_id AND s.effect_id=NEW.id AND s.phase='commit' AND s.started=1 AND s.observation_json IS NOT NULL AND {function}('commit-effect-confirm',NEW.operation_record_id,NEW.id,s.phase,s.observation_json,s.attempt_id,NULL))"
    );
    format!(
        "({immutable}) AND NEW.idempotency_mode='none' AND NEW.provider_ref IS NULL AND NEW.compensates_effect_id IS NULL AND (({scene}) OR ({prepare}) OR ({resource}) OR ({resource_begin}) OR ({commit}))"
    )
}
fn resource_step_confirm() -> String {
    let function = phase_ledger::FUNCTION;
    let immutable = same_columns(&[
        "operation_record_id",
        "phase",
        "attempt_id",
        "effect_id",
        "started",
    ]);
    format!(
        "({immutable}) AND NEW.phase IN ('prepare','allocate','start') AND NEW.started=1 AND OLD.observation_json IS NULL AND NEW.observation_json IS NOT NULL AND {function}('resource-step-confirm',NEW.operation_record_id,NEW.effect_id,NEW.phase,NEW.observation_json,NEW.attempt_id,NULL) AND EXISTS(SELECT 1 FROM operation_effects e WHERE e.id=NEW.effect_id AND e.operation_record_id=NEW.operation_record_id AND e.provider='native-replacement-'||NEW.phase AND e.state='submitting' AND e.attempt=1 AND e.submission_generation=1)"
    )
}
fn commit_step_confirm() -> String {
    let immutable = same_columns(&[
        "operation_record_id",
        "phase",
        "attempt_id",
        "effect_id",
        "started",
    ]);
    let f = phase_ledger::FUNCTION;
    format!(
        "({immutable}) AND NEW.phase='commit' AND NEW.started=1 AND OLD.observation_json IS NULL AND NEW.observation_json IS NOT NULL AND {f}('commit-step-confirm',NEW.operation_record_id,NEW.effect_id,NEW.phase,NEW.observation_json,NEW.attempt_id,NULL) AND EXISTS(SELECT 1 FROM operation_effects e WHERE e.id=NEW.effect_id AND e.operation_record_id=NEW.operation_record_id AND e.provider='native-replacement-commit' AND e.state='submitting' AND e.attempt=1 AND e.submission_generation=1)"
    )
}
fn commit_connection_revision() -> String {
    let immutable = same_columns(&[
        "id",
        "session_id",
        "participant_id",
        "membership_epoch",
        "identity_id",
        "tenant_id",
        "endpoint_id",
        "generation",
        "replaces",
        "state",
        "revision",
        "observed_runtime_id",
        "observed_at",
    ]);
    let f = phase_ledger::FUNCTION;
    // json_set preserves an ephemeral SQLite JSON subtype in NEW. The permit
    // pins exact stored TEXT bytes, not JSON semantic equality; concatenating
    // an empty string erases only that subtype without rewriting either value.
    format!(
        "({immutable}) AND OLD.state IN ('ready','active') AND EXISTS(SELECT 1 FROM native_replacement_audiences a WHERE a.phase='commit' AND a.runtime_epoch=OLD.observed_runtime_id AND {f}('commit-connection-revision',a.operation_record_id,a.effect_id,a.phase,json_array(OLD.id,OLD.generation,OLD.observed_runtime_id,OLD.readiness_json || '',NEW.readiness_json || ''),NULL,NULL))"
    )
}
fn preparation_step_start() -> String {
    let function = phase_ledger::FUNCTION;
    let immutable = same_columns(&[
        "operation_record_id",
        "phase",
        "attempt_id",
        "effect_id",
        "observation_json",
    ]);
    format!(
        "({immutable}) AND NEW.phase='prepare' AND OLD.started=0 AND NEW.started=1 AND NEW.observation_json IS NULL AND {function}('prepare-step-start',NEW.operation_record_id,NEW.effect_id,NEW.phase,'',NEW.attempt_id,NULL) AND EXISTS(SELECT 1 FROM operation_effects e WHERE e.id=NEW.effect_id AND e.operation_record_id=NEW.operation_record_id AND e.provider='native-replacement-prepare' AND e.state='prepared' AND e.attempt=0 AND e.submission_generation=0)"
    )
}
fn phase_ledger_touch() -> String {
    let function = phase_ledger::FUNCTION;
    let immutable = same_columns(&[
        "record_id",
        "tenant_id",
        "owner_id",
        "operation_id",
        "digest",
        "command_type",
        "conversation_id",
        "session_id",
        "connection_id",
        "expected_revision",
        "intent_json",
        "state",
        "result_json",
        "problem_json",
        "tombstoned",
        "worker_generation",
        "lease_owner",
        "lease_expires_at",
        "created_at",
        "expires_at",
        "ledger_version",
        "worker_runtime",
        "worker_cleanup",
        "cancel_requested",
    ]);
    let scene = format!(
        "EXISTS(SELECT 1 FROM native_replacement_media_steps s JOIN operation_effects e ON e.id=s.effect_id AND e.operation_record_id=s.operation_record_id WHERE s.operation_record_id=NEW.record_id AND s.phase IN ('attach','activate','readiness') AND s.started=1 AND e.provider='native-replacement-'||s.phase AND e.state IN ('submitting','confirmed') AND e.attempt=1 AND e.submission_generation=1 AND ((e.state='submitting' AND s.observation_json IS NULL) OR (e.state='confirmed' AND s.observation_json=e.observation_json)) AND {function}(CASE e.state WHEN 'submitting' THEN 'root-touch-begin' ELSE 'root-touch-confirm' END,NEW.record_id,s.effect_id,s.phase,e.observation_json,s.attempt_id,NEW.revision))"
    );
    let prepare = format!(
        "EXISTS(SELECT 1 FROM native_replacement_steps s JOIN operation_effects e ON e.id=s.effect_id AND e.operation_record_id=s.operation_record_id WHERE s.operation_record_id=NEW.record_id AND s.phase='prepare' AND s.started=1 AND s.observation_json IS NULL AND e.provider='native-replacement-prepare' AND e.correlation_key=NEW.record_id AND e.state='submitting' AND e.attempt=1 AND e.submission_generation=1 AND e.observation_json IS NULL AND {function}('root-touch-begin',NEW.record_id,s.effect_id,s.phase,'',s.attempt_id,NEW.revision))"
    );
    let resource = format!(
        "EXISTS(SELECT 1 FROM native_replacement_steps s JOIN operation_effects e ON e.id=s.effect_id AND e.operation_record_id=s.operation_record_id WHERE s.operation_record_id=NEW.record_id AND s.phase IN ('prepare','allocate','start') AND s.started=1 AND s.observation_json IS NOT NULL AND e.provider='native-replacement-'||s.phase AND e.correlation_key=CASE s.phase WHEN 'prepare' THEN s.operation_record_id ELSE e.id END AND e.state='confirmed' AND e.attempt=1 AND e.submission_generation=1 AND {function}('resource-root-touch',NEW.record_id,s.effect_id,s.phase,s.observation_json,s.attempt_id,NEW.revision))"
    );
    let reserve = format!(
        "EXISTS(SELECT 1 FROM native_replacement_steps s JOIN operation_effects e ON e.id=s.effect_id AND e.operation_record_id=s.operation_record_id WHERE s.operation_record_id=NEW.record_id AND s.phase='prepare' AND s.started=0 AND s.observation_json IS NULL AND e.provider='native-replacement-prepare' AND e.state='prepared' AND e.attempt=0 AND e.submission_generation=0 AND {function}('reserve-touch',NEW.record_id,s.effect_id,'reserve',NULL,s.attempt_id,NEW.revision))"
    );
    let resource_begin = format!(
        "EXISTS(SELECT 1 FROM native_replacement_steps s JOIN operation_effects e ON e.id=s.effect_id AND e.operation_record_id=s.operation_record_id WHERE s.operation_record_id=NEW.record_id AND s.phase IN ('allocate','start') AND s.started=1 AND s.observation_json IS NULL AND e.provider='native-replacement-'||s.phase AND e.correlation_key=e.id AND e.state='submitting' AND e.attempt=1 AND e.submission_generation=1 AND {function}('root-touch-begin',NEW.record_id,s.effect_id,s.phase,e.observation_json,s.attempt_id,NEW.revision))"
    );
    let commit = format!(
        "EXISTS(SELECT 1 FROM native_replacement_steps s JOIN operation_effects e ON e.id=s.effect_id AND e.operation_record_id=s.operation_record_id WHERE s.operation_record_id=NEW.record_id AND s.phase='commit' AND s.started=1 AND s.observation_json IS NOT NULL AND e.provider='native-replacement-commit' AND e.correlation_key=e.id AND e.state='confirmed' AND e.attempt=1 AND e.submission_generation=1 AND {function}('commit-root-touch',NEW.record_id,s.effect_id,s.phase,json_array(s.observation_json,NEW.updated_at),s.attempt_id,NEW.revision))"
    );
    format!(
        "({immutable}) AND OLD.state='preparing' AND NEW.cancel_requested=0 AND NEW.tombstoned=0 AND OLD.revision<9007199254740990 AND NEW.revision=OLD.revision+1 AND (({scene}) OR ({prepare}) OR ({resource}) OR ({reserve}) OR ({resource_begin}) OR ({commit}))"
    )
}

fn queued_effect_confirm() -> String {
    let immutable = same_columns(&[
        "id",
        "operation_record_id",
        "provider",
        "correlation_key",
        "idempotency_mode",
        "attempt",
        "submission_generation",
        "provider_ref",
        "observation_json",
        "compensates_effect_id",
    ]);
    let f = phase_ledger::FUNCTION;
    format!(
        "({immutable}) AND OLD.state='submitting' AND NEW.state='confirmed' AND NEW.provider='native-stream' AND NEW.correlation_key=NEW.operation_record_id AND NEW.idempotency_mode='none' AND NEW.attempt=1 AND NEW.submission_generation=1 AND NEW.provider_ref IS NULL AND NEW.observation_json IS NULL AND NEW.compensates_effect_id IS NULL AND EXISTS(SELECT 1 FROM native_stream_operations n JOIN operations o ON o.record_id=n.operation_record_id JOIN native_data_messages d ON d.operation_record_id=o.record_id WHERE n.operation_record_id=NEW.operation_record_id AND n.effect_id=NEW.id AND n.closed=0 AND n.effect_started=1 AND o.command_type='message.send' AND o.state='preparing' AND o.cancel_requested=0 AND o.tombstoned=0 AND {f}('queued-effect-confirm',o.record_id,NEW.id,'data-queued',NULL,n.attempt_id,NULL))"
    )
}

fn queued_operation_update() -> String {
    let immutable = same_columns(&[
        "record_id",
        "tenant_id",
        "owner_id",
        "operation_id",
        "digest",
        "command_type",
        "conversation_id",
        "session_id",
        "connection_id",
        "expected_revision",
        "intent_json",
        "problem_json",
        "tombstoned",
        "created_at",
        "expires_at",
        "ledger_version",
        "worker_cleanup",
        "cancel_requested",
    ]);
    let lease_same = same_columns(&[
        "worker_generation",
        "lease_owner",
        "lease_expires_at",
        "worker_runtime",
    ]);
    let f = phase_ledger::FUNCTION;
    format!(
        "({immutable}) AND NEW.command_type='message.send' AND NEW.ledger_version=0 AND NEW.problem_json IS NULL AND NEW.cancel_requested=0 AND NEW.tombstoned=0 AND EXISTS(SELECT 1 FROM native_stream_operations n JOIN operation_effects e ON e.id=n.effect_id AND e.operation_record_id=n.operation_record_id JOIN native_data_messages d ON d.operation_record_id=n.operation_record_id WHERE n.operation_record_id=NEW.record_id AND n.effect_started=1 AND e.provider='native-stream' AND e.state='confirmed' AND e.attempt=1 AND e.submission_generation=1 AND ((n.closed=0 AND ({lease_same}) AND OLD.worker_generation=1 AND NEW.lease_owner=n.attempt_id AND NEW.worker_runtime=n.attempt_runtime AND NEW.lease_expires_at=NEW.expires_at AND ((OLD.state='preparing' AND NEW.state='committing' AND OLD.result_json IS NULL AND NEW.result_json IS NULL AND {f}('queued-root-committing',NEW.record_id,e.id,'data-queued',NULL,n.attempt_id,NEW.revision)) OR (OLD.state='committing' AND NEW.state='completed' AND OLD.result_json IS NULL AND {f}('queued-root-completed',NEW.record_id,e.id,'data-queued',NEW.result_json,n.attempt_id,NEW.revision)))) OR (n.closed=1 AND OLD.state='completed' AND NEW.state='completed' AND OLD.revision=NEW.revision AND OLD.result_json IS NEW.result_json AND OLD.updated_at=NEW.updated_at AND OLD.worker_generation=1 AND NEW.worker_generation=2 AND OLD.lease_owner=n.attempt_id AND OLD.worker_runtime=n.attempt_runtime AND OLD.lease_expires_at=OLD.expires_at AND NEW.lease_owner IS NULL AND NEW.lease_expires_at IS NULL AND NEW.worker_runtime IS NULL AND {f}('queued-root-invalidate',NEW.record_id,e.id,'data-queued',NEW.result_json,n.attempt_id,NEW.revision))))"
    )
}

fn intent_birth_root() -> String {
    let f = phase_ledger::FUNCTION;
    format!(
        "EXISTS(SELECT 1 FROM operations root WHERE root.record_id=NEW.operation_record_id AND root.command_type='connection.replace' AND root.ledger_version=1 AND root.state='accepted' AND root.revision=0 AND root.worker_generation=0 AND root.cancel_requested=0 AND root.tombstoned=0 AND root.result_json IS NULL AND root.problem_json IS NULL AND root.lease_owner IS NULL AND root.lease_expires_at IS NULL AND root.worker_runtime IS NULL AND root.worker_cleanup=0 AND {f}('intent-root',root.record_id,NULL,'intent-birth',json_array(root.record_id,root.tenant_id,root.owner_id,root.operation_id,root.digest,root.conversation_id,root.session_id,root.connection_id,root.expected_revision,root.intent_json,root.expires_at),NULL,NULL))"
    )
}

// A newly queued SIP leg grants no wire/media authority. Its immutable
// audience is copied only from the same accepted Session while the exact
// primary-Unit new-ID permit is live. Later dispatch still reauthorizes.
fn pending_sip_birth() -> String {
    format!(
        "{PARENT_BIRTH_FUNCTION}('sip-leg',NEW.id,NEW.conversation_id) AND EXISTS(SELECT 1 FROM sip_legs born JOIN sessions parent ON parent.id=born.session_id AND parent.conversation_id=born.conversation_id JOIN credentials credential ON credential.id=born.credential_id WHERE born.id=NEW.id AND born.conversation_id=NEW.conversation_id AND born.state='pending' AND born.state_revision=0 AND born.connection_id IS NULL AND born.ended_reason IS NULL AND born.end_requested=0 AND born.created_at=born.updated_at AND credential.identity_id=born.actor_id AND parent.initiator_id=born.actor_id AND parent.state IN ('accepted','ready','active') AND json_array_length(parent.media)=1 AND json_extract(parent.media,'$[0]')='audio')"
    )
}

fn artifact_upload_update() -> String {
    // The exact uploading Artifact, published bytes and revision may change.
    // Audience, ownership, expiry and erasure still need Conversation Write.
    let same = [
        "id",
        "conversation_id",
        "owner_id",
        "name",
        "media_type",
        "expected_size",
        "expected_sha256",
        "created_at",
        "expires_at",
        "audience_mode",
    ]
    .iter()
    .map(|column| format!("OLD.{column} IS NEW.{column}"))
    .collect::<Vec<_>>()
    .join(" AND ");
    let same_payload = "NEW.content IS OLD.content AND NEW.blob_name IS OLD.blob_name AND NEW.finalized_at IS OLD.finalized_at AND NEW.state IS OLD.state";
    let appended = "NEW.state='uploading' AND NEW.blob_name IS OLD.blob_name AND NEW.finalized_at IS OLD.finalized_at AND length(NEW.content)>length(OLD.content) AND length(NEW.content)<=OLD.expected_size AND substr(NEW.content,1,length(OLD.content)) IS OLD.content";
    let finished = "NEW.state='ready' AND NEW.blob_name=OLD.id||'.blob' AND OLD.blob_name IS NULL AND OLD.finalized_at IS NULL AND NEW.finalized_at IS NOT NULL AND length(OLD.content)=OLD.expected_size AND (NEW.content IS OLD.content OR NEW.content IS X'')";
    format!("({same}) AND {PARENT_BIRTH_FUNCTION}('artifact-upload',OLD.id,OLD.conversation_id) AND ((OLD.state='uploading' AND NEW.state_revision=OLD.state_revision AND (({appended}) OR ({finished}))) OR (({same_payload}) AND NEW.state_revision=OLD.state_revision+1))")
}

fn dormant(table: &str, action: &str, collisions: &str) -> String {
    if action == "insert" {
        let no_collision =
            format!("NOT EXISTS(SELECT 1 FROM \"{table}\" existing WHERE {collisions})");
        let condition = match table {
            // No earlier positive grant can name a nonexistent unique namespace
            // or operation. This creates no reusable new-ID permit after commit.
            "identities" | "conversations" | "operations" | "credentials" => "1".to_owned(),
            // A fresh pending approval has no credential and cannot be named by
            // an earlier authenticated enrollment/media grant. Reserving a key
            // that already exists is not birth; all unique victims stay guarded.
            "client_enrollments" => "NEW.state='pending' AND NEW.attempts=0 AND NEW.credential_id IS NULL AND NEW.issued_at IS NULL AND NOT EXISTS(SELECT 1 FROM peer_signing_keys key WHERE key.key_id=NEW.key_id)".into(),
            // The private permit is bound to this exact primary Unit and live
            // transaction; COMMIT refuses it and rollback invalidates its nonce.
            "messages" => format!("{MESSAGE_BIRTH_FUNCTION}(NEW.id,NEW.conversation_id)"),
            "message_audiences" | "message_attachments" => format!("{MESSAGE_BIRTH_FUNCTION}(NEW.message_id,NEW.conversation_id) AND EXISTS(SELECT 1 FROM messages message WHERE message.id=NEW.message_id AND message.conversation_id=NEW.conversation_id)"),
            "artifacts" => format!("{PARENT_BIRTH_FUNCTION}('artifact',NEW.id,NEW.conversation_id) AND NEW.state='uploading' AND NEW.audience_mode='explicit' AND NEW.state_revision=0 AND NEW.content IS X'' AND NEW.blob_name IS NULL AND NEW.finalized_at IS NULL"),
            "artifact_audiences" => format!("{PARENT_BIRTH_FUNCTION}('artifact',NEW.artifact_id,NEW.conversation_id) AND EXISTS(SELECT 1 FROM artifacts born JOIN participants viewer ON viewer.conversation_id=born.conversation_id WHERE born.id=NEW.artifact_id AND born.conversation_id=NEW.conversation_id AND born.state='uploading' AND born.state_revision=0 AND viewer.participant_id=NEW.participant_id AND viewer.membership_epoch=NEW.membership_epoch AND viewer.active=1)"),
            "audience_resources" => format!("(NEW.kind='artifact' AND {PARENT_BIRTH_FUNCTION}('artifact',NEW.id,NEW.conversation_id) AND EXISTS(SELECT 1 FROM artifacts born WHERE born.id=NEW.id AND born.conversation_id=NEW.conversation_id AND born.owner_id=NEW.owner_id AND born.state='uploading' AND born.state_revision=0)) OR (NEW.kind='message' AND {MESSAGE_BIRTH_FUNCTION}(NEW.id,NEW.conversation_id) AND EXISTS(SELECT 1 FROM messages message WHERE message.id=NEW.id AND message.conversation_id=NEW.conversation_id AND message.sender=NEW.owner_id)) OR (NEW.kind='call' AND {PARENT_BIRTH_FUNCTION}('call',NEW.id,NEW.conversation_id) AND EXISTS(SELECT 1 FROM voice_calls born JOIN credentials credential ON credential.id=born.credential_id WHERE born.id=NEW.id AND born.conversation_id=NEW.conversation_id AND born.state='pending' AND born.state_revision=0 AND born.provider_id IS NULL AND born.control_url IS NULL AND born.ended_reason IS NULL AND born.end_requested=0 AND credential.identity_id=NEW.owner_id)) OR (NEW.kind='session' AND {PARENT_BIRTH_FUNCTION}('invited-session',NEW.id,NEW.conversation_id) AND EXISTS(SELECT 1 FROM sessions born WHERE born.id=NEW.id AND born.conversation_id=NEW.conversation_id AND born.state='invited' AND born.state_revision=0 AND born.initiator_id=NEW.owner_id)) OR (NEW.kind='sip_leg' AND {sip_birth} AND EXISTS(SELECT 1 FROM sip_legs born WHERE born.id=NEW.id AND born.conversation_id=NEW.conversation_id AND born.actor_id=NEW.owner_id))", sip_birth=pending_sip_birth()),
            "resource_audiences" => format!("(NEW.kind='call' AND {PARENT_BIRTH_FUNCTION}('call',NEW.id,NEW.conversation_id) AND EXISTS(SELECT 1 FROM voice_calls born JOIN participants viewer ON viewer.conversation_id=born.conversation_id WHERE born.id=NEW.id AND born.conversation_id=NEW.conversation_id AND born.state='pending' AND born.state_revision=0 AND born.provider_id IS NULL AND born.control_url IS NULL AND born.ended_reason IS NULL AND born.end_requested=0 AND viewer.participant_id=NEW.participant_id AND viewer.membership_epoch=NEW.membership_epoch AND viewer.active=1)) OR (NEW.kind='session' AND {PARENT_BIRTH_FUNCTION}('invited-session',NEW.id,NEW.conversation_id) AND EXISTS(SELECT 1 FROM sessions born JOIN participants viewer ON viewer.conversation_id=born.conversation_id WHERE born.id=NEW.id AND born.conversation_id=NEW.conversation_id AND born.state='invited' AND born.state_revision=0 AND viewer.identity_id IN (born.initiator_id,born.participant_id) AND viewer.participant_id=NEW.participant_id AND viewer.membership_epoch=NEW.membership_epoch AND viewer.active=1)) OR (NEW.kind='sip_leg' AND {sip_birth} AND EXISTS(SELECT 1 FROM sip_legs born JOIN resource_audiences original ON original.kind='session' AND original.id=born.session_id AND original.conversation_id=born.conversation_id WHERE born.id=NEW.id AND born.conversation_id=NEW.conversation_id AND original.participant_id=NEW.participant_id AND original.membership_epoch=NEW.membership_epoch))", sip_birth=pending_sip_birth()),
            "sessions" => format!("{PARENT_BIRTH_FUNCTION}('invited-session',NEW.id,NEW.conversation_id) AND NEW.state='invited' AND NEW.state_revision=0 AND NEW.topology_revision=0 AND NEW.audience_mode='participants' AND NEW.ended_reason IS NULL AND NEW.terminal_reason_code IS NULL"),
            "session_participants" => format!("{PARENT_BIRTH_FUNCTION}('invited-session',NEW.session_id,NEW.conversation_id) AND NEW.role='participant' AND EXISTS(SELECT 1 FROM sessions born JOIN participants viewer ON viewer.conversation_id=born.conversation_id WHERE born.id=NEW.session_id AND born.conversation_id=NEW.conversation_id AND born.state='invited' AND born.state_revision=0 AND viewer.identity_id IN (born.initiator_id,born.participant_id) AND viewer.participant_id=NEW.participant_id AND viewer.membership_epoch=NEW.membership_epoch AND viewer.tenant_id=NEW.tenant_id AND viewer.active=1 AND NEW.state=CASE WHEN viewer.identity_id=born.initiator_id THEN 'present' ELSE 'invited' END)"),
            "connections" => "NEW.state='preparing' AND NEW.generation=1 AND NEW.revision=0 AND NEW.observed_runtime_id IS NULL AND NEW.readiness_json IS NULL".into(),
            "connection_offers" => "EXISTS(SELECT 1 FROM connections c WHERE c.id=NEW.connection_id AND c.state='preparing' AND c.generation=1 AND c.revision=0 AND c.observed_runtime_id IS NULL AND c.readiness_json IS NULL)".into(),
            "native_offer_operations" => format!("NEW.effect_started=0 AND {}", initial_slot("NEW.operation_record_id")),
            "operation_members" => format!("({} AND EXISTS(SELECT 1 FROM native_offer_operations n WHERE n.operation_record_id=NEW.operation_record_id AND n.effect_started=0)) OR ({}) OR ({} AND EXISTS(SELECT 1 FROM native_stream_operations ns JOIN operations sub ON sub.record_id=ns.operation_record_id WHERE sub.record_id=NEW.operation_record_id AND NEW.participant_id=ns.participant_id AND NEW.identity_id=sub.owner_id AND NEW.membership_epoch=ns.membership_epoch)) OR ({root} AND {function}('intent-member-birth',NEW.operation_record_id,NULL,'intent-birth',json_array(NEW.operation_record_id,NEW.participant_id,NEW.identity_id,NEW.membership_epoch),NULL,NULL))", initial_slot("NEW.operation_record_id"), rejected_native_member_birth(), native_stream_birth("NEW.operation_record_id"), function=phase_ledger::FUNCTION, root=intent_birth_root()),
            "operation_effects" => format!("({} AND EXISTS(SELECT 1 FROM native_offer_operations n WHERE n.operation_record_id=NEW.operation_record_id AND n.effect_started=0)) OR ({} AND NEW.provider='native-stream' AND NEW.correlation_key=NEW.operation_record_id AND NEW.idempotency_mode='none' AND NEW.state='submitting' AND NEW.attempt=1 AND NEW.submission_generation=1 AND NEW.provider_ref IS NULL AND NEW.observation_json IS NULL AND NEW.compensates_effect_id IS NULL AND NOT EXISTS(SELECT 1 FROM operation_effects prior WHERE prior.operation_record_id=NEW.operation_record_id)) OR ({})", initial_slot("NEW.operation_record_id"), native_stream_birth("NEW.operation_record_id"), phase_ledger_effect_insert()),
            "native_replacement_audiences" => format!("((NEW.phase='activate' AND json_extract(NEW.capture_json,'$.candidate_only')=1 AND {function}('candidate-activation-audience',NEW.operation_record_id,NEW.effect_id,NEW.phase,NEW.capture_json,NULL,NULL)) OR (NEW.phase='commit' AND {function}('commit-audience',NEW.operation_record_id,NEW.effect_id,NEW.phase,NEW.capture_json,NULL,NULL))) AND EXISTS(SELECT 1 FROM native_replacements n WHERE n.operation_record_id=NEW.operation_record_id AND n.runtime_epoch=NEW.runtime_epoch)", function=phase_ledger::FUNCTION),
            "native_replacements" => fresh_reservation_row(),
            "native_replacement_steps" => format!("({}) OR ({})", fresh_reservation_step(), resource_step_birth()),
            "operation_endpoints" => format!("({} AND EXISTS(SELECT 1 FROM native_offer_operations n WHERE n.operation_record_id=NEW.operation_record_id AND n.effect_started=0)) OR ({root} AND {function}('intent-endpoint-birth',NEW.operation_record_id,NULL,'intent-birth',json_array(NEW.operation_record_id,NEW.endpoint_id,NEW.revision),NULL,NULL))", initial_slot("NEW.operation_record_id"), function=phase_ledger::FUNCTION, root=intent_birth_root()),
            // The receipt and its unique original operation are created in one
            // SQL transaction before any native invocation can be constructed.
            "operation_control_receipts" => "NOT EXISTS(SELECT 1 FROM native_offer_operations n WHERE n.preparation_record_id=NEW.operation_record_id)".into(),
            _ => "0".into(),
        };
        return format!("({no_collision}) AND ({condition})");
    }
    if action == "update" && table == "artifacts" {
        return artifact_upload_update();
    }
    if action == "update" && table == "operation_effects" {
        return format!(
            "({}) OR ({})",
            phase_ledger_effect_update(),
            queued_effect_confirm()
        );
    }
    if action == "update" && table == "native_replacement_steps" {
        return format!(
            "({}) OR ({}) OR ({}) OR ({})",
            preparation_step_start(),
            resource_step_confirm(),
            resource_step_start(),
            commit_step_confirm()
        );
    }
    if action == "update" && table == "connections" {
        return commit_connection_revision();
    }
    if action == "update" && table == "messages" {
        // explicit_message_metadata performs a same-value UPDATE after INSERT.
        // The production writer already supplied both metadata fields. Permit
        // only that exact no-op while the original new-message permit is live.
        let same = same_columns(&[
            "sequence",
            "id",
            "conversation_id",
            "sender",
            "body",
            "sender_participant_id",
            "content_type",
            "body_encoding",
            "label",
            "in_reply_to_msg_id",
            "accepted_at",
            "audience_mode",
        ]);
        return format!("({same}) AND {MESSAGE_BIRTH_FUNCTION}(OLD.id,OLD.conversation_id)");
    }
    if action == "update" && table == "sessions" {
        // Actual flow observations change the UI phase/revision, not native IO
        // permissions. All native public/private/continuation facts accept the
        // same three live states. Exported metadata is the saved journal prefix.
        // Every owner, audience, codec/topology or terminal mutation stays Write.
        let same = [
            "id",
            "conversation_id",
            "initiator_id",
            "participant_id",
            "media",
            "created_at",
            "ended_reason",
            "topology_revision",
            "audience_mode",
            "terminal_reason_code",
        ]
        .iter()
        .map(|column| format!("OLD.{column} IS NEW.{column}"))
        .collect::<Vec<_>>()
        .join(" AND ");
        return format!(
            "({same}) AND OLD.state IN ('accepted','ready','active') AND (NEW.state IS OLD.state OR (OLD.state IN ('accepted','ready') AND NEW.state='active')) AND NEW.state_revision IN (OLD.state_revision,OLD.state_revision+1)"
        );
    }
    if action == "update" && table == "journal" {
        // Existing SQL insert triggers fill epochs/time/fact metadata. Such a
        // row is outside every saved export prefix; no new-ID permission is
        // retained across commit, and identity/sequence cannot be rewritten.
        return "OLD.sequence IS NEW.sequence AND OLD.id IS NEW.id AND OLD.conversation_id IS NEW.conversation_id AND OLD.sequence>(SELECT COALESCE(MAX(watermark),0) FROM context_deliveries)".into();
    }
    if action == "update" && table == "operations" {
        let immutable = [
            "record_id",
            "tenant_id",
            "owner_id",
            "operation_id",
            "digest",
            "command_type",
            "conversation_id",
            "session_id",
            "connection_id",
            "expected_revision",
            "intent_json",
            "result_json",
            "problem_json",
            "tombstoned",
            "created_at",
            "expires_at",
            "ledger_version",
            "worker_cleanup",
            "cancel_requested",
        ]
        .iter()
        .map(|column| format!("OLD.{column} IS NEW.{column}"))
        .collect::<Vec<_>>()
        .join(" AND ");
        // The original Accepted offer has never satisfied current(): that
        // requires Preparing plus the exact submitting effect/worker lease.
        // Permit only that one birth, never a later Preparing mutation.
        let initial_offer = format!(
            "({immutable}) AND OLD.command_type='connection.offer' AND OLD.state='accepted' AND NEW.cancel_requested=0 AND NEW.worker_generation=1 AND OLD.worker_generation IN (0,1) AND ((NEW.state='accepted' AND NEW.revision=OLD.revision) OR (NEW.state='preparing' AND NEW.revision=OLD.revision+1)) AND NEW.lease_expires_at IS NEW.expires_at AND {} AND EXISTS(SELECT 1 FROM native_offer_operations n JOIN operation_effects e ON e.id=n.effect_id AND e.operation_record_id=n.operation_record_id WHERE n.operation_record_id=NEW.record_id AND n.effect_started=1 AND e.state='submitting' AND NEW.lease_owner IS n.attempt_id AND NEW.worker_runtime IS n.attempt_runtime)",
            initial_slot("NEW.record_id")
        );
        return format!(
            "({initial_offer}) OR ({}) OR ({}) OR ({}) OR ({})",
            native_stream_begin_update(),
            phase_ledger_touch(),
            fresh_reservation_root(),
            queued_operation_update()
        );
    }
    if action == "update" && table == "native_offer_operations" {
        // Exactly the initial one-way effect birth. Every OLD=1 mutation, even
        // during uncertain preparation, remains under the exact row writer.
        return format!(
            "OLD.effect_started=0 AND NEW.effect_started=1 AND OLD.operation_record_id IS NEW.operation_record_id AND OLD.preparation_record_id IS NEW.preparation_record_id AND OLD.credential_id IS NEW.credential_id AND OLD.key_id IS NEW.key_id AND OLD.device_id IS NEW.device_id AND OLD.endpoint_id IS NEW.endpoint_id AND OLD.participant_id IS NEW.participant_id AND OLD.membership_epoch IS NEW.membership_epoch AND OLD.generation IS NEW.generation AND OLD.resources_json IS NEW.resources_json AND OLD.source_expires_at IS NEW.source_expires_at AND OLD.terminal_reserve IS NEW.terminal_reserve AND OLD.attempt_id IS NULL AND OLD.effect_id IS NULL AND OLD.attempt_runtime IS NULL AND NEW.attempt_id IS NOT NULL AND NEW.effect_id IS NOT NULL AND NEW.attempt_runtime IS NOT NULL AND {} AND EXISTS(SELECT 1 FROM operation_effects e WHERE e.id=NEW.effect_id AND e.operation_record_id=NEW.operation_record_id AND e.state='submitting')",
            initial_slot("NEW.operation_record_id")
        );
    }
    "0".into()
}
/// Exact original-Unit row deltas; no Connection=>Conversation implication.
fn scoped_handoff(table: &str, action: &str) -> Option<String> {
    use phase_ledger::scoped::{trigger_tuple, Table as ScopedTable};
    let tuple = |alias| match ScopedTable::from_name(table) {
        Some(kind) => Some(trigger_tuple(kind, alias)),
        None => phase_ledger::data_control::Table::from_name(table)
            .map(|kind| phase_ledger::data_control::trigger_tuple(kind, alias)),
    };
    tuple("OLD")?;
    if !matches!(action, "insert" | "update") {
        return None;
    }
    let old = if action == "update" {
        tuple("OLD")?
    } else {
        "NULL".into()
    };
    let new = tuple("NEW")?;
    // Ordinary writes never materialize the typed row tuple. The cheap active
    // probe is only a hint to evaluate the mandatory exact comparison below.
    Some(format!(
        "CASE WHEN {f}('scoped-row-active','{table}','{action}','scoped-handoff',NULL,NULL,NULL) THEN {f}('scoped-row','{table}','{action}','scoped-handoff',json_array({old},{new}),NULL,NULL) ELSE 0 END",
        f = phase_ledger::FUNCTION
    ))
}
#[derive(Clone, Copy, PartialEq, Eq)]
enum WriterPrograms {
    Legacy,
    EstablishedRoutes,
    RecordRetention,
    SessionCeiling,
    RtpCeiling,
    SelectedRtp,
    SelectedSip,
    PrivateRtp,
    PriorCredentialEpochs,
    Current,
}

fn definitions(
    connection: &Connection,
    programs: WriterPrograms,
) -> Result<Vec<(String, String, String)>> {
    let map: Map =
        serde_json::from_str(include_str!("footprints.json")).map_err(|_| Error::storage())?;
    let actual = connection.prepare("SELECT name FROM sqlite_schema WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name").map_err(|_| Error::storage())?
        .query_map([], |r| r.get::<_, String>(0)).map_err(|_| Error::storage())?
        .collect::<rusqlite::Result<Vec<_>>>().map_err(|_| Error::storage())?;
    if actual != map.all_tables.keys().cloned().collect::<Vec<_>>() {
        return Err(Error::storage());
    }
    let mut definitions = Vec::new();
    for table in actual {
        let quoted = identifier(&table)?;
        let columns = connection
            .prepare(&format!("PRAGMA table_info({quoted})"))
            .map_err(|_| Error::storage())?
            .query_map([], |r| r.get::<_, String>(1))
            .map_err(|_| Error::storage())?
            .collect::<rusqlite::Result<BTreeSet<_>>>()
            .map_err(|_| Error::storage())?;
        if columns != map.all_tables[&table].columns.iter().cloned().collect() {
            return Err(Error::storage());
        }
        if let Some(encoded) = phase_ledger::scoped::Table::from_name(&table) {
            // A newly added column may not escape the exact OLD/NEW capture.
            let encoded: BTreeSet<_> = encoded.columns().iter().map(|c| c.to_string()).collect();
            if encoded != columns {
                return Err(Error::storage());
            }
        }
        if let Some(encoded) = phase_ledger::data_control::Table::from_name(&table) {
            let encoded: BTreeSet<_> = encoded.columns().iter().map(|c| c.to_string()).collect();
            if encoded != columns {
                return Err(Error::storage());
            }
        }
        let policy = map.tables.iter().find(|policy| policy.table == table);
        let collisions = if policy.is_some() {
            collision_predicate(connection, &table)?
        } else {
            "0".into()
        };
        for action in ["insert", "update", "delete"] {
            let name = format!("connect_writer_{table}_{action}");
            let mut body = format!("SELECT {};", guard("bookkeeping", "NULL"));
            let mut replacement_victims = None;
            if let Some(policy) = policy {
                let skip = if table == "journal" && action == "insert" {
                    "1".into()
                } else if table == "journal" && action == "delete" {
                    format!(
                        "{}('journal',OLD.sequence)",
                        super::history_retention::FUNCTION
                    )
                } else {
                    let mut ordinary = dormant(&table, action, &collisions);
                    if matches!(
                        programs,
                        WriterPrograms::RecordRetention
                            | WriterPrograms::SessionCeiling
                            | WriterPrograms::RtpCeiling
                            | WriterPrograms::SelectedRtp
                            | WriterPrograms::SelectedSip
                            | WriterPrograms::PrivateRtp
                            | WriterPrograms::PriorCredentialEpochs
                            | WriterPrograms::Current
                    ) && table == "session_records"
                        && action == "update"
                    {
                        // A frozen expiry worker owns the exact Record Write.
                        // Birth, another record and ownership changes still
                        // require the original Conversation mutation proof.
                        let reservation = guard("owned-record-reservation", "OLD.uuid");
                        ordinary = format!(
                            "({ordinary}) OR (OLD.uuid IS NEW.uuid
                             AND OLD.tenant_id IS NEW.tenant_id
                             AND OLD.conversation_id IS NEW.conversation_id
                             AND OLD.session_id IS NEW.session_id
                             AND OLD.location IS NEW.location
                             AND EXISTS(SELECT 1 FROM record_retention_jobs j
                               WHERE j.uuid=OLD.uuid AND j.state='pending'
                                 AND ((j.expected_revision=OLD.revision AND NEW.revision=OLD.revision+1)
                                  OR (j.expected_revision=OLD.revision-1 AND NEW.revision=OLD.revision
                                    AND OLD.body IS NEW.body AND OLD.manifest IS NEW.manifest
                                    AND OLD.body_hash IS NEW.body_hash AND OLD.manifest_hash IS NEW.manifest_hash
                                    AND OLD.deleted IS NEW.deleted)))
                             AND {reservation})"
                        );
                    }
                    if table == "artifacts" && action == "update" {
                        ordinary = format!("({ordinary}) OR ({})", artifact_retention(&columns)?);
                    }
                    if table == "operations" && action == "update" {
                        let unchanged = columns
                            .iter()
                            .filter(|column| {
                                !matches!(
                                    column.as_str(),
                                    "intent_json" | "result_json" | "problem_json" | "tombstoned"
                                )
                            })
                            .map(|column| {
                                identifier(column).map(|name| format!("NEW.{name} IS OLD.{name}"))
                            })
                            .collect::<Result<Vec<_>>>()?
                            .join(" AND ");
                        // The capability is one-time and carries only eligible
                        // record IDs. This trigger enforces the complete delta.
                        let function = super::history_retention::FUNCTION;
                        ordinary = format!(
                            "({ordinary}) OR (CASE WHEN OLD.tombstoned=0 AND NEW.tombstoned=1
                              AND NEW.intent_json IS NULL AND NEW.result_json IS NULL
                              AND NEW.problem_json IS NULL AND {unchanged}
                              THEN {function}('operation',OLD.record_id) ELSE 0 END)"
                        );
                    }
                    if let Some(exact) = scoped_handoff(&table, action) {
                        if phase_ledger::data_control::Table::from_name(&table).is_some() {
                            // A closed Data permit consumes each actual row once.
                            // Dormant exceptions cannot skip that consumption.
                            format!("(CASE WHEN {f}('data-control-active','',NULL,'data-control',NULL,NULL,NULL) THEN 0 ELSE ({ordinary}) END) OR ({exact})", f=phase_ledger::FUNCTION)
                        } else {
                            format!("({ordinary}) OR ({exact})")
                        }
                    } else {
                        ordinary
                    }
                };
                let rows: &[&str] = if action == "update" {
                    &["OLD", "NEW"]
                } else if action == "insert" {
                    &["NEW"]
                } else {
                    &["OLD"]
                };
                body.push_str(&footprint_many(policy, rows, &skip)?);
                if action == "insert" || action == "update" {
                    let collision_rows = if action == "update" {
                        format!(
                            "({collisions}) AND NOT ({})",
                            same_original_key(connection, &table)?
                        )
                    } else {
                        collisions.clone()
                    };
                    // Correlated scalar aggregates visit every old collision's
                    // entire dependency footprint, before REPLACE can erase it.
                    let old = footprint(policy, "existing", "0")?;
                    replacement_victims = Some(collision_rows.clone());
                    for statement in old.split(';').filter(|s| !s.is_empty()) {
                        body.push_str(&format!(
                            "SELECT ({statement}) FROM {quoted} existing WHERE {collision_rows};"
                        ));
                    }
                }
            }
            if policy.is_none()
                && matches!(
                    table.as_str(),
                    "native_stream_operations" | "native_stream_snapshots"
                )
            {
                // These remain ordinary registered-Unit bookkeeping outside the
                // closed Data capture. During it, even bookkeeping must match
                // its complete immutable OLD/NEW tuple; DELETE is never allowed.
                let exact = scoped_handoff(&table, action).unwrap_or_else(|| "0".into());
                body.push_str(&format!("SELECT CASE WHEN {f}('data-control-active','',NULL,'data-control',NULL,NULL,NULL) THEN CASE WHEN ({exact}) THEN 1 ELSE RAISE(ABORT,'Captured Data control row mismatch') END ELSE 1 END;",f=phase_ledger::FUNCTION));
            }
            if table == "native_replacement_media_steps" && action == "insert" {
                // Retained phase rows cannot be implicitly deleted by REPLACE,
                // including SQL connections with recursive triggers disabled.
                // This table is otherwise registered-Unit bookkeeping.
                let collisions = collision_predicate(connection, &table)?;
                body.push_str(&format!("SELECT RAISE(ABORT,'native replacement media phase binding conflicts') FROM {quoted} existing WHERE {collisions};"));
            }
            if programs != WriterPrograms::Legacy {
                body.push_str(&super::route_changes::sql(
                    &table,
                    action,
                    replacement_victims.as_deref(),
                    match programs {
                        WriterPrograms::Current => {
                            super::route_changes::MediaCeiling::CredentialRtp
                        }
                        WriterPrograms::PriorCredentialEpochs | WriterPrograms::PrivateRtp => {
                            super::route_changes::MediaCeiling::PrivateRtp
                        }
                        WriterPrograms::SelectedRtp | WriterPrograms::SelectedSip => {
                            super::route_changes::MediaCeiling::SelectedRtp
                        }
                        WriterPrograms::RtpCeiling => super::route_changes::MediaCeiling::Rtp,
                        WriterPrograms::SessionCeiling => {
                            super::route_changes::MediaCeiling::Session
                        }
                        _ => super::route_changes::MediaCeiling::Legacy,
                    },
                ));
            }
            if matches!(
                programs,
                WriterPrograms::Current
                    | WriterPrograms::PriorCredentialEpochs
                    | WriterPrograms::SelectedSip
            ) {
                body.push_str(&super::sip_route_changes::sql(
                    &table,
                    action,
                    replacement_victims.as_deref(),
                ));
            }
            if matches!(
                programs,
                WriterPrograms::Current | WriterPrograms::PriorCredentialEpochs
            ) {
                body.push_str(&super::sip_route_changes::mixed_private_sql(
                    &table,
                    action,
                    replacement_victims.as_deref(),
                ));
                body.push_str(&super::sip_route_changes::programme_sql(
                    &table,
                    action,
                    replacement_victims.as_deref(),
                ));
            }
            let sql = format!(
                "CREATE TRIGGER {} BEFORE {} ON {quoted} BEGIN {body} END",
                identifier(&name)?,
                action.to_ascii_uppercase()
            );
            definitions.push((name, table.clone(), sql));
        }
        if matches!(
            programs,
            WriterPrograms::Current
                | WriterPrograms::PriorCredentialEpochs
                | WriterPrograms::PrivateRtp
                | WriterPrograms::SelectedSip
                | WriterPrograms::SelectedRtp
        ) {
            if let Some(body) = super::route_changes::selected_insert_completion(
                &table,
                programs == WriterPrograms::Current,
            ) {
                let name = format!("connect_writer_{table}_selected_rtp_inserted");
                let sql = format!(
                    "CREATE TRIGGER {} AFTER INSERT ON {quoted} BEGIN {body} END",
                    identifier(&name)?
                );
                definitions.push((name, table.clone(), sql));
            }
        }
        if table == "journal" {
            let name = "connect_writer_journal_append".to_owned();
            // BEFORE enforces registered original SQL custody and every unique
            // collision. AFTER validates the actual assigned sequence: implicit
            // NEW.rowid before insertion is not a reliable append witness.
            let safe = "NEW.sequence>(SELECT COALESCE(MAX(sequence),0) FROM journal WHERE id!=NEW.id) AND NEW.sequence>(SELECT COALESCE(MAX(watermark),0) FROM context_deliveries)";
            let body = format!(
                "SELECT CASE WHEN {safe} THEN {} ELSE {} END;",
                guard("bookkeeping", "NULL"),
                guard("conversation", "NEW.conversation_id")
            );
            definitions.push((
                name.clone(),
                table.clone(),
                format!(
                    "CREATE TRIGGER {} AFTER INSERT ON {quoted} BEGIN {body} END",
                    identifier(&name)?
                ),
            ));
        }
    }
    Ok(definitions)
}
pub(crate) fn install(connection: &Connection) -> Result<()> {
    for (_, _, sql) in definitions(connection, WriterPrograms::Current)? {
        connection
            .execute_batch(&sql)
            .map_err(|_| Error::storage())?;
    }
    validate(connection)
}
pub(crate) fn validate(connection: &Connection) -> Result<()> {
    validate_programs(
        connection,
        &definitions(connection, WriterPrograms::Current)?,
    )
}
fn validate_programs(connection: &Connection, programs: &[(String, String, String)]) -> Result<()> {
    let count: usize = connection
        .query_row(
            "SELECT COUNT(*) FROM sqlite_schema WHERE type='trigger' AND name GLOB 'connect_writer_*'",
            [],
            |row| row.get(0),
        )
        .map_err(|_| Error::storage())?;
    if count != programs.len() {
        return Err(Error::storage());
    }
    for (name, table, expected) in programs {
        let actual: Option<String> = connection
            .query_row(
                "SELECT sql FROM sqlite_schema WHERE type='trigger' AND name=?1 AND tbl_name=?2",
                [name, table],
                |r| r.get(0),
            )
            .optional()
            .map_err(|_| Error::storage())?;
        if actual.as_deref() != Some(expected.as_str()) {
            return Err(Error::storage());
        }
    }
    Ok(())
}

/// Existing or restored databases may bear the previous exact writer programs.
/// Only the actual installation owner can change that boundary. New media is
/// published after the complete new programs are installed and verified.
pub(crate) fn validate_or_upgrade(
    connection: &Connection,
    acquire_owner: impl FnOnce() -> Result<Arc<InstallationOwnership>>,
) -> Result<()> {
    let current = definitions(connection, WriterPrograms::Current)?;
    if validate_programs(connection, &current).is_ok() {
        return Ok(());
    }
    let previous = recognized_previous(connection)?;
    let owner = acquire_owner()?;
    if !owner.current() {
        return Err(Error::forbidden());
    }
    let tx =
        rusqlite::Transaction::new_unchecked(connection, rusqlite::TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
    // Another connection of this owner can finish the bounded upgrade while
    // this connection takes SQLite. Verify the exact winner before proceeding.
    if validate_programs(&tx, &current).is_err() {
        validate_programs(&tx, &previous)?;
        replace_changed(&tx, &previous, &current)?;
        validate_programs(&tx, &current)?;
    }
    tx.commit().map_err(|_| Error::storage())
}
fn recognized_previous(connection: &Connection) -> Result<Vec<(String, String, String)>> {
    for programs in [
        WriterPrograms::PriorCredentialEpochs,
        WriterPrograms::SelectedSip,
        WriterPrograms::PrivateRtp,
        WriterPrograms::SelectedRtp,
        WriterPrograms::RtpCeiling,
        WriterPrograms::SessionCeiling,
        WriterPrograms::RecordRetention,
        WriterPrograms::EstablishedRoutes,
        WriterPrograms::Legacy,
    ] {
        let previous = definitions(connection, programs)?;
        if validate_programs(connection, &previous).is_ok() {
            return Ok(previous);
        }
    }
    Err(Error::storage())
}

fn replace_changed(
    connection: &Connection,
    previous: &[(String, String, String)],
    current: &[(String, String, String)],
) -> Result<()> {
    let mut previous = previous
        .iter()
        .map(|(name, table, sql)| (name, (table, sql)))
        .collect::<std::collections::BTreeMap<_, _>>();
    for (name, table, sql) in current {
        match previous.remove(name) {
            Some((old_table, _)) if old_table != table => return Err(Error::storage()),
            Some((_, old_sql)) if old_sql == sql => {}
            Some(_) => connection
                .execute_batch(&format!("DROP TRIGGER {}; {sql}", identifier(name)?))
                .map_err(|_| Error::storage())?,
            None => connection
                .execute_batch(sql)
                .map_err(|_| Error::storage())?,
        }
    }
    for (name, _) in previous {
        connection
            .execute_batch(&format!("DROP TRIGGER {}", identifier(name)?))
            .map_err(|_| Error::storage())?;
    }
    Ok(())
}

#[cfg(test)]
mod established_upgrade_tests;
#[cfg(test)]
mod footprint_tests;
