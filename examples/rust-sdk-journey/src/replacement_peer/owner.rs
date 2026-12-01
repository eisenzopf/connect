//! Local fixture ownership only: no service mutation or operation retry.
use super::*;
use tokio::io::AsyncReadExt;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Stop {
    command: String,
    operation_id: String,
}

fn validate(bytes: &[u8], original: &str) -> Result<()> {
    let value: Stop = serde_json::from_slice(bytes)?;
    if value.command != "stop" || value.operation_id != original {
        return Err("physical owner stop changed original operation".into());
    }
    Ok(())
}

async fn private_marker(path: std::path::PathBuf) -> Result<Option<Vec<u8>>> {
    let info = match tokio::fs::symlink_metadata(&path).await {
        Ok(info) => info,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    if !info.is_file() || info.len() > 1024 {
        return Err("physical owner marker exceeds private file bounds".into());
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if info.permissions().mode() & 0o077 != 0 {
            return Err("physical owner marker is not private".into());
        }
    }
    let mut bytes = Vec::new();
    tokio::fs::File::open(path)
        .await?
        .take(1025)
        .read_to_end(&mut bytes)
        .await?;
    if bytes.len() > 1024 {
        return Err("physical owner marker exceeds read bound".into());
    }
    Ok(Some(bytes))
}

pub(super) async fn stop(output: &std::path::Path, original: &str) -> Result<bool> {
    let Some(bytes) = private_marker(output.with_extension("owner-stop.json")).await? else {
        return Ok(false);
    };
    validate(&bytes, original)?;
    Ok(true)
}

#[derive(Deserialize, serde::Serialize, Debug, PartialEq)]
#[serde(deny_unknown_fields)]
pub(super) struct Retirement {
    original_operation_id: String,
    operation_id: String,
    record_id: String,
    connection_id: String,
}

pub(super) async fn retirement_hint(
    output: &std::path::Path,
    original: &str,
    connection: &str,
) -> Result<Option<Retirement>> {
    let Some(bytes) = private_marker(output.with_extension("owner-retirement-hint.json")).await?
    else {
        return Ok(None);
    };
    let hint: Retirement = serde_json::from_slice(&bytes)?;
    if hint.original_operation_id != original
        || hint.connection_id != connection
        || hint.operation_id == original
        || hint.record_id.is_empty()
        || hint.operation_id.is_empty()
    {
        return Err(
            "retirement hint does not name the physical owner and its successor operation".into(),
        );
    }
    Ok(Some(hint))
}

impl Retirement {
    pub(super) async fn verify(
        &self,
        client: &mut CanonicalClient,
        conversation: &str,
        session: &str,
    ) -> Result<()> {
        // The private marker only names a root. This device signs an independent
        // read; the canonical client validates and applies the terminal movement.
        let scope = CommandScope {
            conversation_id: Some(conversation.into()),
            session_id: Some(session.into()),
            connection_id: Some(self.connection_id.clone()),
            ..Default::default()
        };
        // The surrounding pump owns the original programme cutoff and keeps
        // servicing actual IO during every read and retry interval.
        let result = loop {
            match client
                .operation_get(&self.operation_id, scope.clone())
                .await
            {
                Ok(result) => break result,
                Err(error) if controls::transient_observation(&error) => {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
                Err(error) => return Err(error.into()),
            }
        };
        self.check(&serde_json::to_value(result)?)
    }

    fn check(&self, root: &Value) -> Result<()> {
        if root["operation_id"] != self.operation_id
            || root["record_id"] != self.record_id
            || root["command_type"] != "connection.replace"
            || root["state"] != "completed"
            || root["result"]["replaces"] != self.connection_id
            || root["result"]["retired_connection_ids"] != json!([self.connection_id])
        {
            return Err(
                "signed terminal receipt does not retire the original physical owner".into(),
            );
        }
        Ok(())
    }
}

pub(super) async fn ready(
    output: &std::path::Path,
    original: &str,
    connection: &str,
    streams: &[Value],
    video: bool,
) -> Result<()> {
    publish_marker(
        &output.with_extension("owner-ready.json"),
        &json!({
            "format":"connect/native-replacement-owner-ready/1", "operation_id":original,
            "connection_id":connection, "negotiated_streams":streams, "video_enabled":video,
            "decoded_media_verified":false, "operation_completed_inferred":false
        }),
    )
    .await
}

pub(crate) async fn publish_marker(path: &std::path::Path, value: &Value) -> Result<()> {
    let bytes = serde_json::to_vec(value)?;
    if bytes.len() > 65536 {
        return Err("physical owner marker exceeds bound".into());
    }
    let temporary = path.with_extension("tmp");
    let mut options = tokio::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        options.mode(0o600);
    }
    let mut file = options.open(&temporary).await?;
    file.write_all(&bytes).await?;
    file.sync_all().await?;
    drop(file);
    // Publish only a complete immutable marker; readers cannot see partial JSON.
    let linked = tokio::fs::hard_link(&temporary, path).await;
    tokio::fs::remove_file(temporary).await?;
    linked?;
    tokio::fs::File::open(path.parent().ok_or("private owner directory missing")?)
        .await?
        .sync_all()
        .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn private_owner_markers_publish_complete_bytes_and_refuse_foreign_or_oversized_stop() {
        let directory = std::env::current_dir()
            .unwrap()
            .join(".local")
            .join(format!(
                "replacement-owner-{}-{}",
                std::process::id(),
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap()
                    .as_nanos()
            ));
        tokio::fs::create_dir_all(&directory).await.unwrap();
        let output = directory.join("observation.json");
        assert!(!stop(&output, "original").await.unwrap());
        ready(
            &output,
            "original",
            "candidate",
            &[json!({"strm_id":"audio"})],
            false,
        )
        .await
        .unwrap();
        let saved: Value = serde_json::from_slice(
            &tokio::fs::read(output.with_extension("owner-ready.json"))
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(saved["operation_id"], "original");
        assert_eq!(saved["connection_id"], "candidate");
        assert_eq!(saved["negotiated_streams"], json!([{"strm_id":"audio"}]));
        assert!(ready(&output, "another", "candidate", &[], false)
            .await
            .is_err());
        let receipt = output.with_extension("owner-end-receipt.json");
        let original = json!({"operation_id":"original","completed":true});
        publish_marker(&receipt, &original).await.unwrap();
        assert!(publish_marker(&receipt, &json!({"operation_id":"foreign"}))
            .await
            .is_err());
        assert!(!receipt.with_extension("tmp").exists());
        let saved_receipt: Value =
            serde_json::from_slice(&tokio::fs::read(receipt).await.unwrap()).unwrap();
        assert_eq!(saved_receipt, original);
        let path = output.with_extension("owner-stop.json");
        let mut options = std::fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        drop(options.open(&path).unwrap());
        tokio::fs::write(&path, br#"{"command":"stop","operation_id":"original"}"#)
            .await
            .unwrap();
        assert!(stop(&output, "original").await.unwrap());
        assert!(stop(&output, "another").await.is_err());
        tokio::fs::write(&path, vec![b' '; 1025]).await.unwrap();
        assert!(stop(&output, "original").await.is_err());
        tokio::fs::remove_dir_all(directory).await.unwrap();
    }

    #[tokio::test]
    async fn retirement_hint_requires_a_separate_signed_completed_receipt_for_this_owner() {
        let directory =
            std::env::temp_dir().join(format!("connect-retirement-{}", std::process::id()));
        tokio::fs::create_dir_all(&directory).await.unwrap();
        let output = directory.join("observation.json");
        let hint = json!({"original_operation_id":"open","operation_id":"move","record_id":"record","connection_id":"old"});
        publish_marker(&output.with_extension("owner-retirement-hint.json"), &hint)
            .await
            .unwrap();
        assert!(!stop(&output, "open").await.unwrap());
        assert!(retirement_hint(&output, "other", "old").await.is_err());
        assert!(retirement_hint(&output, "open", "neighbor").await.is_err());
        let hint = retirement_hint(&output, "open", "old")
            .await
            .unwrap()
            .unwrap();
        let root = json!({"operation_id":"move","record_id":"record","command_type":"connection.replace",
            "state":"completed","result":{"replaces":"old","retired_connection_ids":["old"]}});
        hint.check(&root).unwrap();
        for (key, wrong) in [
            ("operation_id", "foreign"),
            ("record_id", "foreign"),
            ("state", "preparing"),
            ("command_type", "session.handoff"),
        ] {
            let mut invalid = root.clone();
            invalid[key] = json!(wrong);
            assert!(hint.check(&invalid).is_err());
        }
        for (key, wrong) in [
            ("replaces", json!("neighbor")),
            ("retired_connection_ids", json!(["neighbor"])),
            ("retired_connection_ids", json!(["old", "neighbor"])),
        ] {
            let mut invalid = root.clone();
            invalid["result"][key] = wrong;
            assert!(hint.check(&invalid).is_err());
        }
        tokio::fs::remove_dir_all(directory).await.unwrap();
    }

    #[test]
    fn owner_stop_is_only_for_the_exact_original_and_has_no_mutation_fields() {
        assert!(validate(
            br#"{"command":"stop","operation_id":"original"}"#,
            "original"
        )
        .is_ok());
        for bytes in [
            br#"{"command":"stop","operation_id":"another"}"#.as_slice(),
            br#"{"command":"retry","operation_id":"original"}"#,
            br#"{"command":"stop","operation_id":"original","new_operation_id":"new"}"#,
            br#"{"command":"stop","operation_id":"original""#,
        ] {
            assert!(validate(bytes, "original").is_err());
        }
    }
}
