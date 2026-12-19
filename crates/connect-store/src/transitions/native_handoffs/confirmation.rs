//! Only a standalone Store may prove the leg from historical SQL records.
use super::*;

pub(super) fn standalone_leg(
    tx: &Connection,
    runtime: &str,
    source: &serde_json::Value,
    id: &str,
    leaving: bool,
) -> Result<bool> {
    super::super::private_execution::require_standalone(tx)?;
    let exact:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM current_native_connections c JOIN current_native_offers o ON o.connection_id=c.id WHERE c.id=?1 AND c.generation=?2 AND c.participant_id=?3 AND c.membership_epoch=?4 AND c.observed_runtime_id=?5 AND o.runtime_connection_id=?6 AND (?7=0 OR (c.state IN ('ready','active') AND EXISTS(SELECT 1 FROM current_native_lifetimes l WHERE l.connection_id=c.id AND l.generation=c.generation AND l.runtime_epoch=c.observed_runtime_id AND l.retired=0))))",params![id,source["generation"].as_u64().ok_or_else(Error::storage)?,source["participant_id"].as_str().ok_or_else(Error::storage)?,source["membership_epoch"].as_u64().ok_or_else(Error::storage)?,runtime,source["runtime_connection_id"].as_str().ok_or_else(Error::storage)?,!leaving],|r|r.get(0)).map_err(|_|Error::storage())?;
    // Core leave closes the outgoing physical port before the Store
    // can project its captured role fact. Its exact native retirement
    // may therefore win this race and advance the tombstone generation.
    // This is recording-only evidence, never permission for another IO
    // attempt or a reason to adopt a newer/healthy physical generation.
    if exact || !leaving {
        return Ok(exact);
    }
    tx.query_row("SELECT EXISTS(SELECT 1 FROM current_native_connections c
        JOIN current_native_offers m ON m.connection_id=c.id
        JOIN current_native_lifetimes l ON l.connection_id=c.id AND l.generation=?2 AND l.runtime_epoch=?5 AND l.retired=1
        JOIN current_native_sources n ON n.operation_record_id=l.operation_record_id AND n.generation=l.generation AND n.attempt_runtime=l.runtime_epoch
        JOIN current_native_operations original ON original.record_id=n.operation_record_id AND original.state='completed'
        JOIN current_native_effects e ON e.id=n.effect_id AND e.state='confirmed'
        WHERE c.id=?1 AND c.generation=?2+1 AND c.participant_id=?3 AND c.membership_epoch=?4
          AND m.runtime_connection_id=?6 AND c.state='retired' AND c.observed_runtime_id IS NULL AND c.readiness_json IS NULL
          AND c.endpoint_id=?7 AND n.credential_id=?8 AND n.key_id=?9 AND n.device_id=?10)",
        params![id, source["generation"].as_u64().ok_or_else(Error::storage)?, source["participant_id"].as_str().ok_or_else(Error::storage)?,
            source["membership_epoch"].as_u64().ok_or_else(Error::storage)?, runtime,
            source["runtime_connection_id"].as_str().ok_or_else(Error::storage)?, source["endpoint_id"].as_str().ok_or_else(Error::storage)?,
            source["credential_id"].as_str().ok_or_else(Error::storage)?, source["key_id"].as_str().ok_or_else(Error::storage)?,
            source["device_id"].as_str().ok_or_else(Error::storage)?], |r| r.get::<_,bool>(0)).map_err(|_|Error::storage())
}
