//! The one entry for named application HTTP operations on the current client.
//!
//! One call sends one `POST /v1/operations` through the client's application
//! owner and returns the server's outcome. Nothing is repeated, kept or
//! awaited beyond that one answer. A client without an `[application]` part
//! refuses before anything is sent, as `Conversation::receipts` does.
#![allow(dead_code)] // The entries are called by the function patches that follow; this line leaves with the last of them.
use super::*;
use connect_protocol::{Operation as ApplicationCommand, Outcome};

impl Client {
    /// Execute one application operation, a change included, and return its
    /// outcome. A change is named by the request ID inside the operation:
    /// its refusals carry that ID, and an answer lost after sending says
    /// `Certainty::Uncertain`. The caller repeats under the same ID; this
    /// function never does.
    pub(crate) async fn application_call(
        &self,
        operation: ApplicationCommand,
        options: RequestOptions,
    ) -> Result<Outcome> {
        let key = application_key(&operation)?;
        let key = key.as_ref();
        options
            .validate()
            .map_err(|e| Error::request(e.kind, key, false))?;
        let application = self
            .application
            .as_ref()
            .ok_or_else(|| Error::request(ErrorKind::Unsupported, key, false))?;
        application.call(operation, key, options).await
    }
    /// A named read: one operation, one answer of the expected kind.
    pub(super) async fn application_read<T>(
        &self,
        operation: ApplicationCommand,
        options: RequestOptions,
        pick: fn(Outcome) -> Option<T>,
    ) -> Result<T> {
        pick(self.application_call(operation, options).await?)
            .ok_or_else(|| Error::request(ErrorKind::Protocol, None, false))
    }
    /// A named change: the caller's saved operation ID becomes the request
    /// ID of the one operation that is sent. Extensions do not exist here.
    pub(super) async fn application_change<T>(
        &self,
        options: MutationOptions,
        build: impl FnOnce(String) -> ApplicationCommand,
        pick: fn(Outcome) -> Option<T>,
    ) -> Result<T> {
        let operation = build(options.operation_id.as_str().into());
        let key = application_key(&operation)?;
        let key = key.as_ref();
        if options.extensions.as_ref().is_some_and(|e| !e.is_empty()) {
            return Err(Error::request(ErrorKind::Validation, key, false));
        }
        pick(self.application_call(operation, options.request).await?)
            .ok_or_else(|| Error::request(ErrorKind::Protocol, key, true))
    }
    /// One request to a named route of the application listener with the
    /// client's own application credential: the HTTP status and the raw
    /// body come back whatever the status, and the caller decodes them.
    /// `key` names a change; without it the request is a read.
    #[allow(dead_code)] // Called by the administration functions.
    pub(crate) async fn application_route(
        &self,
        method: reqwest::Method,
        path: &'static str,
        body: Vec<u8>,
        key: Option<OperationKey>,
        options: RequestOptions,
    ) -> Result<(u16, Vec<u8>)> {
        let key = key.as_ref();
        options
            .validate()
            .map_err(|e| Error::request(e.kind, key, false))?;
        let application = self
            .application
            .as_ref()
            .ok_or_else(|| Error::request(ErrorKind::Unsupported, key, false))?;
        let work = application_reads::Work::Route { method, path, body };
        match application.submit(work, key, options).await? {
            application_reads::Answer::Raw(status, bytes) => Ok((status, bytes)),
            _ => Err(Error::request(ErrorKind::Protocol, key, key.is_some())),
        }
    }
    /// Download one chunk of raw bytes on a file's byte route, or on a
    /// link's when `link` is given. One `GET`; the answer's stated offset
    /// must be the asked one.
    pub(crate) async fn application_download(
        &self,
        conversation_id: &ConversationId,
        artifact_id: &str,
        link: Option<&connect_protocol::attachments::ArtifactLink>,
        offset: u64,
        limit: u32,
        options: RequestOptions,
    ) -> Result<crate::application::FileBytes> {
        let fail = |kind| Error::request(kind, None, false);
        options.validate().map_err(|e| fail(e.kind))?;
        let application = self
            .application
            .as_ref()
            .ok_or_else(|| fail(ErrorKind::Unsupported))?;
        if limit == 0 || limit as usize > crate::application::MAX_CHUNK {
            return Err(fail(ErrorKind::Validation));
        }
        let path = byte_path(conversation_id, artifact_id, link)
            .ok_or_else(|| fail(ErrorKind::Validation))?;
        let work = application_reads::Work::Download {
            path,
            offset,
            limit,
        };
        match application.submit(work, None, options).await? {
            application_reads::Answer::Bytes(bytes) => Ok(bytes),
            _ => Err(fail(ErrorKind::Protocol)),
        }
    }
    /// Upload one chunk of raw bytes on a file's byte route, or on a link's
    /// when `link` is given. One `PUT`; `operation_id` is its `request_id`.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn application_upload(
        &self,
        conversation_id: &ConversationId,
        artifact_id: &str,
        link: Option<&connect_protocol::attachments::ArtifactLink>,
        offset: u64,
        data: Vec<u8>,
        operation_id: &OperationId,
        options: RequestOptions,
    ) -> Result<Outcome> {
        let key = OperationKey {
            operation_id: operation_id.clone(),
            command: if link.is_some() {
                "artifact_link_append"
            } else {
                "artifact_append"
            }
            .into(),
            scope: OperationScope {
                conversation_id: Some(conversation_id.clone()),
                ..Default::default()
            },
        };
        let fail = |kind| Error::request(kind, Some(&key), false);
        options.validate().map_err(|e| fail(e.kind))?;
        let application = self
            .application
            .as_ref()
            .ok_or_else(|| fail(ErrorKind::Unsupported))?;
        if data.is_empty() || data.len() > crate::application::MAX_CHUNK {
            return Err(fail(ErrorKind::Validation));
        }
        let path = byte_path(conversation_id, artifact_id, link)
            .ok_or_else(|| fail(ErrorKind::Validation))?;
        let work = application_reads::Work::Upload {
            path,
            request_id: operation_id.as_str().into(),
            offset,
            data,
        };
        match application.submit(work, Some(&key), options).await? {
            application_reads::Answer::Outcome(outcome) => Ok(outcome),
            _ => Err(Error::request(ErrorKind::Protocol, Some(&key), true)),
        }
    }
}

/// The path of a file's bytes. A link's own path is used only when it is the
/// link of this very file and its token cannot leave the path; it is a
/// secret and goes nowhere but into the one request.
fn byte_path(
    conversation_id: &ConversationId,
    artifact_id: &str,
    link: Option<&connect_protocol::attachments::ArtifactLink>,
) -> Option<String> {
    // The server's own rule for an id (connect-protocol `transitions::id`):
    // 1 to 128 of these characters. "." and ".." pass that rule but are path
    // steps: an HTTP address would drop them and the request would go to
    // another address than the one named here.
    let step = |value: &str| {
        value != "."
            && value != ".."
            && !value.is_empty()
            && value
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~'))
    };
    let id = |value: &str| step(value) && value.len() <= 128;
    if !id(artifact_id) || !id(conversation_id.as_str()) {
        return None;
    }
    let file = format!(
        "/v1/conversations/{}/artifacts/{artifact_id}",
        conversation_id.as_str()
    );
    match link {
        None => Some(file),
        Some(link) => {
            // A link's token is a signed statement of several hundred
            // characters. The server's bound is on the whole link path
            // (connect-store `artifact_links`: 8,192 bytes).
            let token = link.path.strip_prefix(&file)?.strip_prefix("/links/")?;
            (link.conversation_id == conversation_id.as_str()
                && link.artifact_id == artifact_id
                && step(token)
                && link.path.len() <= 8192)
                .then(|| link.path.clone())
        }
    }
}

/// The name of a change: its saved request ID, its operation and its
/// conversation. A read has none.
pub(super) fn application_key(operation: &ApplicationCommand) -> Result<Option<OperationKey>> {
    let Some(id) = operation.request_id() else {
        return Ok(None);
    };
    let scope = OperationScope {
        conversation_id: operation.conversation_id().and_then(|id| id.parse().ok()),
        ..Default::default()
    };
    Ok(Some(OperationKey {
        operation_id: id.parse()?,
        command: operation.name().into(),
        scope,
    }))
}

/// A read whose input cannot form a request: nothing was sent.
pub(super) fn invalid_read() -> Error {
    Error::request(ErrorKind::Validation, None, false)
}

#[cfg(test)]
mod byte_paths {
    use super::*;
    use connect_protocol::attachments::{ArtifactLink, LinkPurpose};

    fn link(artifact_id: &str, path: &str) -> ArtifactLink {
        ArtifactLink {
            conversation_id: "conv_a".into(),
            artifact_id: artifact_id.into(),
            message_id: None,
            path: path.into(),
            expires_at: 1,
            purpose: LinkPurpose::Upload,
        }
    }

    #[test]
    fn a_byte_route_is_exactly_the_named_file_or_its_own_link() {
        let cid: ConversationId = "conv_a".parse().unwrap();
        assert_eq!(
            byte_path(&cid, "art_1", None).as_deref(),
            Some("/v1/conversations/conv_a/artifacts/art_1")
        );
        let own = "/v1/conversations/conv_a/artifacts/art_1/links/tok-en_1";
        assert_eq!(
            byte_path(&cid, "art_1", Some(&link("art_1", own))).as_deref(),
            Some(own)
        );
        // A real token has several hundred characters; the server bounds
        // the whole link path at 8,192 bytes, and an id at 128.
        let stem = "/v1/conversations/conv_a/artifacts/art_1/links/";
        for (length, passes) in [(789, true), (8192, true), (8193, false)] {
            let long = format!("{stem}{}", "t".repeat(length - stem.len()));
            assert_eq!(long.len(), length);
            assert_eq!(
                byte_path(&cid, "art_1", Some(&link("art_1", &long))).is_some(),
                passes,
                "{length}"
            );
        }
        for (length, passes) in [(128, true), (129, false)] {
            assert_eq!(byte_path(&cid, &"a".repeat(length), None).is_some(), passes);
        }
        // Path steps, separators and marks never reach an address.
        for id in ["", ".", "..", "a/b", "a?b", "a#b", "a%2e", "a b", "a\\b"] {
            assert_eq!(byte_path(&cid, id, None), None, "{id:?}");
        }
        for path in [
            "/v1/conversations/conv_a/artifacts/art_1/links/.",
            "/v1/conversations/conv_a/artifacts/art_1/links/..",
            "/v1/conversations/conv_a/artifacts/art_1/links/",
            "/v1/conversations/conv_a/artifacts/art_1/links/a/b",
            "/v1/conversations/conv_a/artifacts/art_1/links/a?offset=9",
            "/v1/conversations/conv_a/artifacts/art_1/links/../../art_2",
            "/v1/conversations/conv_b/artifacts/art_1/links/token",
            "/v1/conversations/conv_a/artifacts/art_2/links/token",
            "/v1/conversations/conv_a/artifacts/art_1",
            "http://other.example/v1/conversations/conv_a/artifacts/art_1/links/token",
        ] {
            assert_eq!(
                byte_path(&cid, "art_1", Some(&link("art_1", path))),
                None,
                "{path}"
            );
        }
        // A link of another file or conversation is not this file's link.
        let mut other = link("art_2", own);
        assert_eq!(byte_path(&cid, "art_1", Some(&other)), None);
        other = link("art_1", own);
        other.conversation_id = "conv_b".into();
        assert_eq!(byte_path(&cid, "art_1", Some(&other)), None);
    }
}
