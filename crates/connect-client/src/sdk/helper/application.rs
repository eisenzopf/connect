//! The application HTTP functions of the language packages. The helper sends
//! the caller's request once and answers with what the server said. It
//! builds, repeats, stores and completes nothing.
use super::*;
use base64::{engine::general_purpose::STANDARD, Engine};
use connect_protocol::attachments::ArtifactLink;

const CHUNK_BYTES: usize = 1024 * 1024;

// A wrong request is the caller's mistake, not a broken helper line: it is
// refused and the helper lives on.
fn refused<T>(_: T) -> Error {
    Error::local(ErrorKind::Validation)
}
fn encoded<T: serde::Serialize>(value: T) -> Result<Value> {
    serde_json::to_value(value).map_err(|_| Error::local(ErrorKind::Protocol))
}

/// One `POST /v1/operations` body, answered with the server's outcome.
pub(super) async fn execute(
    client: &Client,
    operation: Value,
    options: RequestOptions,
) -> Result<Value> {
    let operation: connect_protocol::Operation =
        serde_json::from_value(operation).map_err(refused)?;
    encoded(client.application_call(operation, options).await?)
}

#[derive(Deserialize)]
#[serde(tag = "direction", rename_all = "snake_case", deny_unknown_fields)]
enum Chunk {
    Download {
        conversation_id: ConversationId,
        artifact_id: String,
        #[serde(default)]
        link: Option<ArtifactLink>,
        offset: u64,
        limit: u32,
    },
    Upload {
        conversation_id: ConversationId,
        artifact_id: String,
        #[serde(default)]
        link: Option<ArtifactLink>,
        offset: u64,
        data: String,
        request_id: OperationId,
    },
}

/// One chunk on the raw byte routes. Base64 exists on the helper's line
/// only; the HTTP body is raw.
pub(super) async fn bytes(client: &Client, chunk: Value, options: RequestOptions) -> Result<Value> {
    match serde_json::from_value(chunk).map_err(refused)? {
        Chunk::Download {
            conversation_id,
            artifact_id,
            link,
            offset,
            limit,
        } => {
            if !(1..=CHUNK_BYTES as u32).contains(&limit) {
                return Err(refused(()));
            }
            let chunk = client
                .application_download(
                    &conversation_id,
                    &artifact_id,
                    link.as_ref(),
                    offset,
                    limit,
                    options,
                )
                .await?;
            Ok(json!({"data":STANDARD.encode(&chunk.data),"offset":chunk.offset,"eof":chunk.eof}))
        }
        Chunk::Upload {
            conversation_id,
            artifact_id,
            link,
            offset,
            data,
            request_id,
        } => {
            let data = STANDARD.decode(data).map_err(refused)?;
            if data.is_empty() || data.len() > CHUNK_BYTES {
                return Err(refused(()));
            }
            encoded(
                client
                    .application_upload(
                        &conversation_id,
                        &artifact_id,
                        link.as_ref(),
                        offset,
                        data,
                        &request_id,
                        options,
                    )
                    .await?,
            )
        }
    }
}
