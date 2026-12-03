//! Durable identity of the statechart that admitted a Rust Session-owned original.
//! All checks here run on the control path. Media never opens this observation.
use crate::{Error, Result};
use connect_orchestration::compiler::{
    MODEL_HASH, MODEL_VERSION, supports_native_handoff_recovery,
};
use rusqlite::{Connection, functions::FunctionFlags};
use serde::Deserialize;
use sha2::{Digest, Sha256};

pub(super) fn admission(incarnation: &str) -> serde_json::Value {
    serde_json::json!({
        "incarnation": incarnation, "model_version": MODEL_VERSION,
        "model_sha256": MODEL_HASH, "store_schema_version": crate::SCHEMA_VERSION
    })
}

#[derive(Deserialize)]
struct Admission<'a> {
    incarnation: &'a str,
    model_version: u32,
    model_sha256: &'a str,
    store_schema_version: u32,
}

pub(super) fn incarnation<'a>(digest: &str, data: &'a str) -> Option<&'a str> {
    let binding: Admission<'a> = serde_json::from_str(data).ok()?;
    (!binding.incarnation.is_empty()
        && binding.store_schema_version == crate::SCHEMA_VERSION
        && supports_native_handoff_recovery(binding.model_version, binding.model_sha256)
        && hex::encode(Sha256::digest(data.as_bytes())) == digest)
        .then_some(binding.incarnation)
}

pub(super) fn unsupported() -> Error {
    Error::new(
        connect_protocol::transitions::UNSUPPORTED_ORCHESTRATION_MODEL,
        "This server cannot recover the orchestration model recorded on this handoff",
    )
}

// Use the same identity check before recovery's bounded LIMIT, so unrelated
// supported originals behind quarantined entries can still make progress.
pub(crate) fn register(connection: &Connection) -> Result<()> {
    // The observation is append-only for every writable Store handle, including
    // administrative ones. A removed pin could otherwise look like a SQL original.
    connection.execute_batch("
        CREATE TEMP TRIGGER original_model_no_update BEFORE UPDATE ON main.operation_observations
        WHEN OLD.source='native-session-owner-admission' OR NEW.source='native-session-owner-admission'
        BEGIN SELECT RAISE(ABORT,'immutable Session owner admission'); END;
        CREATE TEMP TRIGGER original_model_no_delete BEFORE DELETE ON main.operation_observations
        WHEN OLD.source='native-session-owner-admission'
        BEGIN SELECT RAISE(ABORT,'immutable Session owner admission'); END;
        CREATE TEMP TRIGGER original_model_no_replace BEFORE INSERT ON main.operation_observations
        WHEN EXISTS(SELECT 1 FROM operation_observations WHERE id=NEW.id AND source='native-session-owner-admission')
          OR (NEW.source='native-session-owner-admission' AND EXISTS(
            SELECT 1 FROM operation_observations WHERE source=NEW.source AND source_event_id=NEW.source_event_id))
        BEGIN SELECT RAISE(ABORT,'immutable Session owner admission'); END;
    ").map_err(|_| Error::storage())?;
    connection
        .create_scalar_function(
            "connect_handoff_model_supported",
            2,
            FunctionFlags::SQLITE_UTF8
                | FunctionFlags::SQLITE_DETERMINISTIC
                | FunctionFlags::SQLITE_DIRECTONLY,
            |ctx| {
                let digest = ctx.get_raw(0).as_str().ok();
                let data = ctx.get_raw(1).as_str().ok();
                Ok(digest
                    .zip(data)
                    .is_some_and(|(digest, data)| incarnation(digest, data).is_some()))
            },
        )
        .map_err(|_| Error::storage())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn owner_binding_requires_exact_model_schema_and_observation_digest() {
        let binding = admission("owned-epoch");
        let (hash, data) = crate::transitions::digest(&binding).unwrap();
        assert_eq!(incarnation(&hash, &data), Some("owned-epoch"));
        assert_eq!(incarnation("invalid", &data), None);
        for (key, value) in [
            ("model_version", serde_json::json!(u32::MAX)),
            ("model_sha256", serde_json::json!("0".repeat(64))),
            ("store_schema_version", serde_json::json!(0)),
            ("incarnation", serde_json::json!("")),
        ] {
            let mut wrong = binding.clone();
            wrong[key] = value;
            let (hash, data) = crate::transitions::digest(&wrong).unwrap();
            assert_eq!(incarnation(&hash, &data), None, "{key}");
        }
        let (hash, data) =
            crate::transitions::digest(&serde_json::json!({"incarnation":"old"})).unwrap();
        assert_eq!(incarnation(&hash, &data), None);
    }
}
