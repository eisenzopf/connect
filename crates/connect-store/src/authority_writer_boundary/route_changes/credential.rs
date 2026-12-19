//! Classify an exact operation loss in an existing coordinated credential
//! update. No new SQL statement or lookup of other credentials is needed.
use super::*;
use std::collections::HashSet;

const LOSS: &str = "connect_store_credential_loss_v1";

/// Keep signed metadata current even for permission extensions. These
/// notifications retire direct grants before changes become visible.
pub(super) fn install_signed_metadata(connection: &Connection) -> Result<()> {
    connection
        .execute_batch(&format!(
            "CREATE TEMP TRIGGER IF NOT EXISTS connect_signed_credential_update
         AFTER UPDATE OF operations,recipients,expires_at ON main.credentials
         WHEN OLD.operations IS NOT NEW.operations OR OLD.recipients IS NOT NEW.recipients
              OR OLD.expires_at IS NOT NEW.expires_at
         BEGIN SELECT {CHANGE}('signed-credential', OLD.id, NULL); END;
         CREATE TEMP TRIGGER IF NOT EXISTS connect_direct_issuer_enrollment
         AFTER INSERT ON main.client_enrollments WHEN NEW.credential_id IS NOT NULL
         BEGIN SELECT {CHANGE}('signed-credential', NEW.credential_id, NULL); END;
         CREATE TEMP TRIGGER IF NOT EXISTS connect_direct_issuer_enrollment_bind
         AFTER UPDATE OF credential_id ON main.client_enrollments
         WHEN NEW.credential_id IS NOT NULL AND OLD.credential_id IS NOT NEW.credential_id
         BEGIN SELECT {CHANGE}('signed-credential', NEW.credential_id, NULL); END;
         CREATE TEMP TRIGGER IF NOT EXISTS connect_direct_issuer_delegation
         AFTER INSERT ON main.user_delegations
         BEGIN SELECT {CHANGE}('signed-credential', NEW.credential_id, NULL); END;
         CREATE TEMP TRIGGER IF NOT EXISTS connect_signed_principal_update
         AFTER UPDATE OF durable_tenant_k,durable_principal_k ON main.identities
         WHEN OLD.durable_tenant_k IS NOT NEW.durable_tenant_k
              OR OLD.durable_principal_k IS NOT NEW.durable_principal_k
         BEGIN SELECT {CHANGE}('signed-principal', OLD.id, NULL); END;"
        ))
        .map_err(|_| Error::storage())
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
                Ok(operation_loss(&old, &new))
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

// The SQL expression above emits a marker only when *all* other
// credential fields are unchanged. Neither exception grants permission.
fn operation_loss(old: &str, new: &str) -> Option<&'static str> {
    let parse = serde_json::from_str::<HashSet<String>>;
    let (Ok(old), Ok(new)) = (parse(old), parse(new)) else {
        return None;
    };
    classify(&old, &new)
}

#[cfg(any(test, feature = "test-support"))]
pub(super) fn changed_operations(old: &[String], new: &[String]) -> Option<&'static str> {
    classify(
        &old.iter().cloned().collect(),
        &new.iter().cloned().collect(),
    )
}

fn classify(old: &HashSet<String>, new: &HashSet<String>) -> Option<&'static str> {
    let sip = new.contains("sip_dial")
        && new.len() < old.len()
        && new.is_subset(old)
        && old
            .difference(new)
            .all(|op| matches!(op.as_str(), "dtmf.send" | "dtmf.receive"));
    // A live direct signal listener can also lose its last signal direction
    // temporarily while it retains its metadata-only control connection.
    let native = new.contains("dtmf.send")
        || new.contains("dtmf.receive")
        || (new.contains("conversation.get") && new.contains("conversation.subscribe"));
    match (sip, native) {
        (true, true) => Some("dtmf-and-native"),
        (true, false) => Some("dtmf-only"),
        (false, true) => Some("native-operations"),
        (false, false) => None,
    }
}

#[cfg(test)]
mod tests {
    use super::operation_loss;

    fn dtmf_only(old: &str, new: &str) -> bool {
        matches!(
            operation_loss(old, new),
            Some("dtmf-only" | "dtmf-and-native")
        )
    }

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
