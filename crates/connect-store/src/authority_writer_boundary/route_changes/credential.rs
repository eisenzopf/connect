//! Classify an exact operation loss in an existing coordinated credential
//! update. No new SQL statement or lookup of other credentials is needed.
use super::*;
use std::collections::HashSet;

const LOSS: &str = "connect_store_credential_loss_v1";

/// Keep signed metadata current even for permission extensions. These
/// notifications retire direct grants before changes become visible.
/// Physical custody may survive an operation-only change. Rebinding a
/// direct signer or changing its recipients or expiry still ends custody,
/// even in a transaction that also changes the operation list.
pub(super) fn install_signed_metadata(connection: &Connection) -> Result<()> {
    connection
        .execute_batch(&format!(
            "CREATE TEMP TRIGGER IF NOT EXISTS connect_signed_credential_update
         AFTER UPDATE OF operations,recipients,expires_at ON main.credentials
         WHEN OLD.operations IS NOT NEW.operations OR OLD.recipients IS NOT NEW.recipients
              OR OLD.expires_at IS NOT NEW.expires_at
         BEGIN SELECT {CHANGE}('signed-credential', OLD.id, NULL),
              CASE WHEN OLD.recipients IS NOT NEW.recipients OR OLD.expires_at IS NOT NEW.expires_at
                   THEN {CHANGE}('native-physical-credential', OLD.id, NULL) END; END;
         CREATE TEMP TRIGGER IF NOT EXISTS connect_direct_issuer_enrollment
         AFTER INSERT ON main.client_enrollments WHEN NEW.credential_id IS NOT NULL
         BEGIN SELECT {CHANGE}('signed-credential', NEW.credential_id, NULL),
                      {CHANGE}('native-physical-credential', NEW.credential_id, NULL); END;
         CREATE TEMP TRIGGER IF NOT EXISTS connect_direct_issuer_enrollment_bind
         AFTER UPDATE OF credential_id ON main.client_enrollments
         WHEN NEW.credential_id IS NOT NULL AND OLD.credential_id IS NOT NEW.credential_id
         BEGIN SELECT {CHANGE}('signed-credential', NEW.credential_id, NULL),
                      {CHANGE}('native-physical-credential', NEW.credential_id, NULL); END;
         CREATE TEMP TRIGGER IF NOT EXISTS connect_direct_issuer_delegation
         AFTER INSERT ON main.user_delegations
         BEGIN SELECT {CHANGE}('signed-credential', NEW.credential_id, NULL),
                      {CHANGE}('native-physical-credential', NEW.credential_id, NULL); END;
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
        && !old.contains("*")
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
    // Only the two named signal directions may change without disturbing
    // an already selected direct media route. New commands and signals
    // still use the current operation list on every change.
    let signals_only = old != new
        && !old.contains("*")
        && old
            .symmetric_difference(new)
            .all(|op| matches!(op.as_str(), "dtmf.send" | "dtmf.receive"));
    match (sip, native) {
        (true, true) => Some("dtmf-and-native"),
        (true, false) => Some("dtmf-only"),
        (false, true) if signals_only => Some("native-signals"),
        (false, true) => Some("native-operations"),
        (false, false) => None,
    }
}

#[cfg(test)]
mod tests {
    use super::operation_loss;

    #[test]
    fn only_an_operation_edit_can_leave_direct_listener_custody_unchanged() {
        use super::{install_signed_metadata, Connection, FunctionFlags, CHANGE};
        use std::sync::{Arc, Mutex};

        // Isolate the physical administration hooks. An installed journal
        // issues the equivalent changes through its own writer boundary.
        let db = Connection::open_in_memory().unwrap();
        db.execute_batch(
            "CREATE TABLE identities(id, durable_tenant_k, durable_principal_k);
             CREATE TABLE credentials(id, operations, recipients, expires_at);
             CREATE TABLE client_enrollments(credential_id);
             CREATE TABLE user_delegations(credential_id);
             INSERT INTO credentials VALUES ('listener', 'original', 'room', 300);",
        )
        .unwrap();
        let changes = Arc::new(Mutex::new(Vec::new()));
        let recorded = changes.clone();
        db.create_scalar_function(CHANGE, 3, FunctionFlags::SQLITE_UTF8, move |ctx| {
            assert_eq!(ctx.get::<String>(1)?, "listener");
            recorded.lock().unwrap().push(ctx.get::<String>(0)?);
            Ok(1i64)
        })
        .unwrap();
        install_signed_metadata(&db).unwrap();
        let observe = |sql: &str| {
            db.execute_batch(sql).unwrap();
            std::mem::take(&mut *changes.lock().unwrap())
        };
        assert_eq!(
            observe("UPDATE credentials SET operations='listener';"),
            ["signed-credential"]
        );
        for sql in [
            "UPDATE credentials SET operations='narrow', recipients='other';",
            "UPDATE credentials SET expires_at=100;",
            "INSERT INTO client_enrollments VALUES ('listener');",
            "UPDATE client_enrollments SET credential_id=NULL;
             UPDATE client_enrollments SET credential_id='listener';",
            "INSERT INTO user_delegations VALUES ('listener');",
        ] {
            let changed = observe(sql);
            assert!(changed.iter().any(|key| key == "signed-credential"));
            assert!(changed
                .iter()
                .any(|key| key == "native-physical-credential"));
        }
    }

    fn dtmf_only(old: &str, new: &str) -> bool {
        matches!(
            operation_loss(old, new),
            Some("dtmf-only" | "dtmf-and-native")
        )
    }

    #[test]
    fn native_signal_edits_cannot_mask_a_change_to_media_or_wildcard_authority() {
        let original = r#"["connection.offer","stream.subscribe","dtmf.receive","dtmf.send"]"#;
        let reduced = r#"["connection.offer","stream.subscribe","dtmf.send"]"#;
        assert_eq!(operation_loss(original, reduced), Some("native-signals"));
        assert_eq!(operation_loss(reduced, original), Some("native-signals"));
        for new in [
            r#"["connection.offer","dtmf.send"]"#,
            r#"["stream.subscribe","dtmf.send"]"#,
            r#"["*","connection.offer","stream.subscribe","dtmf.send"]"#,
        ] {
            assert_eq!(operation_loss(original, new), Some("native-operations"));
        }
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
