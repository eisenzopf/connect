//! Fetching a recording and downloading a referenced record, one request each.
//!
//! `Session::fetch_recording` asks the server for a recording and hands back
//! what it answered: the record itself, or a reference with a web address.
//! `Client::download_record` reads such a reference from the record listener
//! that the configuration pins. Neither repeats a request or follows anything
//! by itself. The address of a reference holds its token: it is never put
//! into an error or a log.
use super::*;
use crate::canonical::records::decode;
pub use crate::canonical::{CanonicalRecord, CanonicalRecordSelector};
use base64::Engine;
use sha2::Digest;

/// The answer of `recording.vcon-fetch`.
#[derive(Debug)]
pub enum RecordingDelivery {
    /// The record came with the answer and matches its digest.
    Inline(CanonicalRecord),
    /// The record waits at the record listener; read it with
    /// `Client::download_record` before the reference expires.
    Url(RecordingReference),
}
/// A reference to one record. It can be read once handed to
/// `Client::download_record`; its address is not shown.
#[derive(Clone)]
pub struct RecordingReference {
    payload: Value,
    content_hash: String,
    expires_at: chrono::DateTime<chrono::Utc>,
}
impl std::fmt::Debug for RecordingReference {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RecordingReference")
            .field("expires_at", &self.expires_at)
            .finish_non_exhaustive()
    }
}
impl RecordingReference {
    /// The digest the downloaded bytes must have.
    pub fn content_hash(&self) -> &str {
        &self.content_hash
    }
    pub fn expires_at(&self) -> chrono::DateTime<chrono::Utc> {
        self.expires_at
    }
}
/// The bytes of a downloaded record with the media type the server named.
pub struct RecordBytes {
    pub media_type: String,
    pub data: Vec<u8>,
}
impl std::fmt::Debug for RecordBytes {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RecordBytes")
            .field("media_type", &self.media_type)
            .field("bytes", &self.data.len())
            .finish()
    }
}

fn valid(selector: &CanonicalRecordSelector) -> bool {
    (selector.uuid.is_some() || selector.url.is_some())
        && selector
            .uuid
            .as_ref()
            .is_none_or(|id| uuid::Uuid::parse_str(id).is_ok())
        && selector.url.as_ref().is_none_or(|s| {
            !s.is_empty()
                && s.len() <= 2048
                && !s.chars().any(|c| c.is_control() || c.is_whitespace())
        })
        && selector
            .content_hash
            .as_ref()
            .is_none_or(|s| !s.is_empty() && s.len() <= 512)
}

impl Session {
    /// `recording.vcon-fetch` for this Session: one request. `uuid` or `url`
    /// is required in the selector.
    pub async fn fetch_recording(
        &self,
        selector: CanonicalRecordSelector,
        options: RequestOptions,
    ) -> Result<RecordingDelivery> {
        let fail = |kind| Error::request(kind, None, false);
        if !valid(&selector) {
            return Err(fail(ErrorKind::Validation));
        }
        let mut body = serde_json::Map::new();
        for (name, value) in [
            ("uuid", &selector.uuid),
            ("url", &selector.url),
            ("content_hash", &selector.content_hash),
        ] {
            if let Some(value) = value {
                body.insert(name.into(), Value::String(value.clone()));
            }
        }
        let scope = OperationScope {
            conversation_id: Some(self.conversation_id().clone()),
            session_id: Some(self.id().clone()),
            connection_id: None,
        };
        let batch = self
            .client()
            .request(
                "recording.vcon-fetch",
                Value::Object(body),
                scope.command(None),
                None,
                options,
            )
            .await?;
        let mut fetched = batch
            .frames
            .iter()
            .filter(|frame| frame.kind() == "recording.vcon-fetched");
        let (Some(reply), None, 2) = (fetched.next(), fetched.next(), batch.frames.len()) else {
            return Err(fail(ErrorKind::Protocol));
        };
        let payload = &reply.original()["payload"];
        if payload["delivery"] != "url" {
            return decode(payload, &selector)
                .map(RecordingDelivery::Inline)
                .map_err(|_| fail(ErrorKind::Protocol));
        }
        let content_hash = payload["content_hash"]
            .as_str()
            .filter(|hash| {
                !hash.is_empty()
                    && hash.len() <= 512
                    && selector.content_hash.as_deref().is_none_or(|s| s == *hash)
            })
            .ok_or_else(|| fail(ErrorKind::Protocol))?
            .to_owned();
        let expires_at = serde_json::from_value(payload["expires_at"].clone())
            .map_err(|_| fail(ErrorKind::Protocol))?;
        Ok(RecordingDelivery::Url(RecordingReference {
            payload: payload.clone(),
            content_hash,
            expires_at,
        }))
    }
}

impl Client {
    /// `GET /v2/record-references/{token}` at the pinned record listener: one
    /// request with this client's credential. The bytes are handed back only
    /// if they have the digest the reference names.
    pub async fn download_record(
        &self,
        reference: &RecordingReference,
        options: RequestOptions,
    ) -> Result<RecordBytes> {
        let fail = |kind| Error::request(kind, None, false);
        options.validate().map_err(|e| fail(e.kind))?;
        if self.shared.closed.is_closed() {
            return Err(self.shared.closed.error(None, false));
        }
        if options.signal.is_cancelled() {
            return Err(fail(ErrorKind::Cancelled));
        }
        let until = tokio::time::Instant::now() + options.timeout;
        let data = tokio::select! {biased;
            _=options.signal.cancelled()=>return Err(fail(ErrorKind::Cancelled)),
            result=self.shared.records.download(&reference.payload,until)=>result,
        }
        .map_err(|e| administration::application_error(e, None))?;
        let digest = format!(
            "sha512-{}",
            base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(sha2::Sha512::digest(&data))
        );
        if digest != reference.content_hash {
            return Err(fail(ErrorKind::Protocol));
        }
        Ok(RecordBytes {
            // The download refuses any other type before it reads the body.
            media_type: "application/vcon+json".into(),
            data,
        })
    }
}
