//! Raw file bytes on the two byte routes: one request for one chunk.
//! The path of a link is a secret; it is never put into an error or a log.
use super::{sanitized_error, ApplicationClient, MAX_RESPONSE};
use crate::{ClientError, Result};
use connect_protocol::{Outcome, Response, PROFILE};
use tokio_util::sync::CancellationToken;

/// The largest chunk either direction carries: the largest value the server
/// accepts for its own `limits.artifact_chunk_bytes` (connect-server config).
/// A server set lower answers `invalid-request` itself.
pub(crate) const MAX_CHUNK: usize = 1024 * 1024;
/// The largest append operation: that chunk in base64, and room for the
/// operation's other fields (a link's path is at most 8,192 bytes).
pub(crate) const MAX_APPEND_INPUT: usize = MAX_CHUNK / 3 * 4 + 4 + 16 * 1024;

/// An answer that is not a response. For a request that carries a chunk, a
/// 413 without a body is the listener turning the body away at its own limit
/// before any handler: nothing was stored, and it is the server's public
/// `payload-too-large`.
pub(crate) fn unreadable(status: reqwest::StatusCode, chunk: bool) -> ClientError {
    if chunk && status == reqwest::StatusCode::PAYLOAD_TOO_LARGE {
        ClientError::Application(connect_protocol::Error::new(
            "payload-too-large",
            "Application operation was refused",
        ))
    } else {
        ClientError::Protocol
    }
}

/// One downloaded chunk with the offset and end mark the server stated.
#[derive(Clone, PartialEq, Eq)]
pub struct FileBytes {
    pub offset: u64,
    pub data: Vec<u8>,
    pub eof: bool,
}
impl std::fmt::Debug for FileBytes {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FileBytes")
            .field("offset", &self.offset)
            .field("len", &self.data.len())
            .field("eof", &self.eof)
            .finish()
    }
}

fn refusal(bytes: &[u8]) -> ClientError {
    match serde_json::from_slice::<Response>(bytes) {
        Ok(Response {
            profile,
            result: Err(error),
        }) if profile == PROFILE => sanitized_error(error),
        _ => ClientError::Protocol,
    }
}

impl ApplicationClient {
    /// `GET {path}?offset=&limit=`. `path` is a file's or a link's own path.
    pub(crate) async fn download_bytes(
        &self,
        path: &str,
        offset: u64,
        limit: u32,
        cancellation: CancellationToken,
    ) -> Result<FileBytes> {
        if limit == 0 || limit as usize > MAX_CHUNK {
            return Err(invalid());
        }
        self.transact_headers(
            reqwest::Method::GET,
            &format!("{path}?offset={offset}&limit={limit}"),
            Vec::new(),
            0,
            cancellation,
            (limit as usize).max(4096),
            ("application/json", 0),
            |status, headers, bytes| {
                if !status.is_success() {
                    return Err(refusal(bytes));
                }
                let text = |name: &str| headers.get(name).and_then(|v| v.to_str().ok());
                let stated = text("x-connect-offset").and_then(|v| v.parse::<u64>().ok());
                let eof = match text("x-connect-eof") {
                    Some("true") => true,
                    Some("false") => false,
                    _ => return Err(ClientError::Protocol),
                };
                if stated != Some(offset)
                    || text("content-type") != Some("application/octet-stream")
                    || bytes.len() > limit as usize
                {
                    return Err(ClientError::Protocol);
                }
                Ok(FileBytes {
                    offset,
                    data: bytes.to_vec(),
                    eof,
                })
            },
        )
        .await
    }
    /// `PUT {path}?request_id=&offset=` with the raw bytes as the body.
    pub(crate) async fn upload_bytes(
        &self,
        path: &str,
        request_id: &str,
        offset: u64,
        data: Vec<u8>,
        cancellation: CancellationToken,
    ) -> Result<Outcome> {
        if data.is_empty() || data.len() > MAX_CHUNK {
            return Err(invalid());
        }
        self.transact_headers(
            reqwest::Method::PUT,
            &format!("{path}?request_id={request_id}&offset={offset}"),
            data,
            0,
            cancellation,
            MAX_RESPONSE,
            ("application/octet-stream", MAX_CHUNK),
            |status, _, bytes| {
                let response: Response =
                    serde_json::from_slice(bytes).map_err(|_| unreadable(status, true))?;
                if response.profile != PROFILE {
                    return Err(ClientError::Protocol);
                }
                let result = response.result.map_err(sanitized_error)?;
                if !status.is_success() || !matches!(result, Outcome::Artifact(_)) {
                    return Err(ClientError::Protocol);
                }
                Ok(result)
            },
        )
        .await
    }
}
fn invalid() -> ClientError {
    ClientError::Application(connect_protocol::Error::new(
        "invalid-request",
        "Application input is invalid",
    ))
}
