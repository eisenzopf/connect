//! Classify an exact operation loss in an existing coordinated credential
//! update. No new SQL statement or lookup of other credentials is needed.
use super::*;
use std::collections::HashSet;

const LOSS: &str = "connect_store_credential_loss_v1";

/// Also invalidate the exact control metadata on widening. An extension
/// never withdraws a valid physical media grant. These expressions join
/// the existing authority-fact UPDATE callback on the same connection.
pub(crate) fn signed_metadata_change(table: &str) -> String {
    let (relation, id, changed) = match table {
        "credentials" => (
            "signed-credential",
            "id",
            "OLD.operations IS NOT NEW.operations OR OLD.recipients IS NOT NEW.recipients
                OR OLD.expires_at IS NOT NEW.expires_at",
        ),
        "peer_signing_keys" => (
            "signed-key",
            "key_id",
            "OLD.not_before IS NOT NEW.not_before OR OLD.expires_at IS NOT NEW.expires_at",
        ),
        "identities" => (
            "signed-principal",
            "id",
            "OLD.durable_tenant_k IS NOT NEW.durable_tenant_k
                OR OLD.durable_principal_k IS NOT NEW.durable_principal_k",
        ),
        _ => return String::new(),
    };
    format!(", CASE WHEN {changed} THEN {CHANGE}('{relation}', OLD.{id}, NULL) END")
}

pub(super) fn register(connection: &Connection) -> Result<()> {
    connection
        .create_scalar_function(
            LOSS,
            2,
            FunctionFlags::SQLITE_UTF8 | FunctionFlags::SQLITE_DETERMINISTIC,
            |context| {
                let old: String = context.get(0)?;
                let new: String = context.get(1)?;
                Ok(dtmf_only(&old, &new).then_some("dtmf-only"))
            },
        )
        .map_err(|_| Error::storage())
}

pub(super) fn subject(fields: &[&str]) -> String {
    let unchanged = fields
        .iter()
        .filter(|field| **field != "operations")
        .map(|field| format!("OLD.{field} IS NEW.{field}"))
        .collect::<Vec<_>>()
        .join(" AND ");
    format!("CASE WHEN {unchanged} AND OLD.operations IS NOT NEW.operations THEN {LOSS}(OLD.operations, NEW.operations) END")
}

fn dtmf_only(old: &str, new: &str) -> bool {
    let parse = serde_json::from_str::<HashSet<String>>;
    let (Ok(old), Ok(new)) = (parse(old), parse(new)) else {
        return false;
    };
    new.contains("sip_dial")
        && new.len() < old.len()
        && new.is_subset(&old)
        && old
            .difference(&new)
            .all(|op| matches!(op.as_str(), "dtmf.send" | "dtmf.receive"))
}

#[cfg(test)]
mod tests {
    use super::dtmf_only;

    #[test]
    fn only_exact_named_dtmf_loss_is_narrow() {
        let dial = r#"["sip_dial"]"#;
        let dtmf = r#"["sip_dial","dtmf.send"]"#;
        assert!(dtmf_only(dtmf, dial));
        for old in [
            dial,
            r#"["*","sip_dial","dtmf.send"]"#,
            r#"["sip_dial","dtmf"]"#,
            r#"["sip_dial","dtmf.receive","sip_status"]"#,
            r#"["sip_dial",false]"#,
            "{}",
            "not-json",
        ] {
            assert!(!dtmf_only(old, dial));
        }
        for new in [dtmf, r#"["sip_dial","dtmf.receive"]"#, "[]", "not-json"] {
            assert!(!dtmf_only(dtmf, new));
        }
    }
}
